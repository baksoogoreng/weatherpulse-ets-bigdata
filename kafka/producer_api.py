import json
import time
import requests
import logging
import os
from kafka import KafkaProducer


# --- Konfigurasi Logging ---
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)


# --- Konfigurasi Project ---
KAFKA_BROKER = "localhost:9092"
TOPIC_NAME = "weather-api"

# Interval polling sesuai spesifikasi topik (cuaca tidak berubah terlalu cepat).
# Bisa dipercepat untuk demo, misalnya: POLL_SECONDS=60 python kafka/producer_api.py
POLL_SECONDS = int(os.getenv("POLL_SECONDS", "600"))


# --- 6 kota simpul logistik sesuai spesifikasi topik ---
CITIES = [
    {"kode_kota": "JKT", "kota": "Jakarta", "lat": -6.21, "lon": 106.85},
    {"kode_kota": "SBY", "kota": "Surabaya", "lat": -7.25, "lon": 112.75},
    {"kode_kota": "SMG", "kota": "Semarang", "lat": -6.99, "lon": 110.42},
    {"kode_kota": "MDN", "kota": "Medan", "lat": -3.59, "lon": 98.67},
    {"kode_kota": "MKS", "kota": "Makassar", "lat": -5.14, "lon": 119.41},
    {"kode_kota": "DPS", "kota": "Denpasar", "lat": -8.67, "lon": 115.21},
]

# Kota tambahan, aktif hanya jika EXTRA_CITIES=1 (untuk demo cakupan lebih luas).
EXTRA_CITIES = [
    {"kode_kota": "BDG", "kota": "Bandung", "lat": -6.91, "lon": 107.61},
    {"kode_kota": "YOG", "kota": "Yogyakarta", "lat": -7.79, "lon": 110.37},
    {"kode_kota": "PLM", "kota": "Palembang", "lat": -2.97, "lon": 104.75},
    {"kode_kota": "BPN", "kota": "Balikpapan", "lat": -1.26, "lon": 116.83},
    {"kode_kota": "DJJ", "kota": "Jayapura", "lat": -2.59, "lon": 140.71},
]
if os.getenv("EXTRA_CITIES") == "1":
    CITIES = CITIES + EXTRA_CITIES


def get_weather_data(city):
    """
    Mengambil data cuaca real-time dari Open-Meteo API untuk kota tertentu.
    """
    url = "https://api.open-meteo.com/v1/forecast"

    params = {
        "latitude": city["lat"],
        "longitude": city["lon"],
        "current": "temperature_2m,relative_humidity_2m,wind_speed_10m,weather_code",
        "timezone": "Asia/Jakarta"
    }

    try:
        logger.info(f"Fetching weather data for {city['kota']}...")

        response = requests.get(url, params=params, timeout=10)
        response.raise_for_status()

        data = response.json()
        current = data.get("current", {})

        temperature = current.get("temperature_2m")
        humidity = current.get("relative_humidity_2m")
        wind_speed = current.get("wind_speed_10m")

        weather_msg = {
            "kode_kota": city["kode_kota"],
            "kota": city["kota"],
            "nama_kota": city["kota"],
            "latitude": city["lat"],
            "longitude": city["lon"],
            "timestamp": current.get("time"),

            # Field standar untuk analisis Spark
            "temperature": temperature,
            "humidity": humidity,
            "wind_speed": wind_speed,

            # Field original dari Open-Meteo, tetap disimpan biar transparan
            "temperature_2m": temperature,
            "relative_humidity_2m": humidity,
            "wind_speed_10m": wind_speed,
            "weather_code": current.get("weather_code"),
            "source": "open-meteo",
            "fetched_at": time.strftime("%Y-%m-%dT%H:%M:%S"),
        }

        return weather_msg

    except requests.exceptions.RequestException as e:
        logger.error(f"API Request Error for {city['kota']}: {e}")
    except Exception as e:
        logger.error(f"Unexpected error for {city['kota']}: {e}")

    return None


def create_producer():
    """
    Membuat Kafka Producer.
    """
    return KafkaProducer(
        bootstrap_servers=[KAFKA_BROKER],
        key_serializer=lambda key: key.encode("utf-8"),
        value_serializer=lambda value: json.dumps(value, ensure_ascii=False).encode("utf-8"),
        acks="all",
        enable_idempotence=True
    )


def run_producer():
    """
    Main loop untuk menjalankan Kafka Producer.
    """
    try:
        producer = create_producer()
        logger.info(f"Connected to Kafka Broker at {KAFKA_BROKER}")

    except Exception as e:
        logger.error(f"Could not connect to Kafka: {e}")
        logger.info("Pastikan Docker Kafka sudah berjalan!")
        return

    while True:
        logger.info("=== Starting New API Polling Cycle ===")

        current_cycle_data = []

        for city in CITIES:
            weather_data = get_weather_data(city)

            if not weather_data:
                continue

            try:
                producer.send(
                    TOPIC_NAME,
                    key=city["kode_kota"],
                    value=weather_data
                )

                logger.info(
                    f"Sent {city['kode_kota']} - {city['kota']} data to Kafka"
                )

                current_cycle_data.append(weather_data)

            except Exception as e:
                logger.error(f"Failed to send {city['kota']} to Kafka: {e}")

        producer.flush()
        # Salinan untuk dashboard ditulis oleh consumer_to_hdfs.py, supaya dashboard
        # hanya menampilkan event yang benar-benar sudah melewati Kafka.

        logger.info(f"Cycle completed ({len(current_cycle_data)}/{len(CITIES)} kota). Waiting for {POLL_SECONDS} seconds...")
        time.sleep(POLL_SECONDS)


if __name__ == "__main__":
    print("=" * 50)
    print(" WEATHERPULSE - PRODUCER API CUACA ")
    print("=" * 50)
    run_producer()