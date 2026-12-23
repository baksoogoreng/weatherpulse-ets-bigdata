"""
Backfill opsional: data cuaca per jam beberapa hari terakhir -> Kafka topic `weather-api`.

Masalah yang diselesaikan: producer real-time hanya mengirim 1 pengukuran per kota
setiap 10 menit, jadi butuh berjam-jam sebelum analisis "tren suhu per jam" dan
model MLlib punya cukup data. Skrip ini mengambil data per jam dari Open-Meteo
(parameter `past_days`) dan mengirimnya lewat jalur yang sama:
Kafka -> consumer_to_hdfs.py -> HDFS -> Spark. Tidak ada yang ditulis langsung ke HDFS.

Setiap event diberi `source: "open-meteo-hourly"` supaya bisa dibedakan dari data live.

    python kafka/backfill_api.py            # 2 hari terakhir (default)
    python kafka/backfill_api.py --days 5
"""

import argparse
import json
import os
import sys
import time
from datetime import datetime

import requests
from kafka import KafkaProducer

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from producer_api import CITIES, KAFKA_BROKER, TOPIC_NAME  # noqa: E402


def fetch_hourly(city, days):
    params = {
        "latitude": city["lat"],
        "longitude": city["lon"],
        "hourly": "temperature_2m,relative_humidity_2m,wind_speed_10m,weather_code",
        "past_days": days,
        "forecast_days": 1,
        "timezone": "Asia/Jakarta",
    }
    res = requests.get("https://api.open-meteo.com/v1/forecast", params=params, timeout=20)
    res.raise_for_status()
    hourly = res.json()["hourly"]
    now = datetime.now().strftime("%Y-%m-%dT%H:%M")
    events = []
    for i, ts in enumerate(hourly["time"]):
        if ts > now:  # hanya jam yang sudah lewat, bukan prakiraan
            break
        temp = hourly["temperature_2m"][i]
        if temp is None:
            continue
        events.append({
            "kode_kota": city["kode_kota"],
            "kota": city["kota"],
            "nama_kota": city["kota"],
            "latitude": city["lat"],
            "longitude": city["lon"],
            "timestamp": ts,
            "temperature": temp,
            "humidity": hourly["relative_humidity_2m"][i],
            "wind_speed": hourly["wind_speed_10m"][i],
            "weather_code": hourly["weather_code"][i],
            "source": "open-meteo-hourly",
            "fetched_at": time.strftime("%Y-%m-%dT%H:%M:%S"),
        })
    return events


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--days", type=int, default=2, help="jumlah hari ke belakang (1-14, default 2)")
    args = parser.parse_args()
    days = max(1, min(args.days, 14))

    producer = KafkaProducer(
        bootstrap_servers=[KAFKA_BROKER],
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
        acks="all",
        enable_idempotence=True,
    )
    total = 0
    for city in CITIES:
        try:
            events = fetch_hourly(city, days)
        except requests.RequestException as exc:
            print(f"[{city['kode_kota']}] gagal: {exc}")
            continue
        for event in events:
            producer.send(TOPIC_NAME, key=city["kode_kota"], value=event)
        total += len(events)
        print(f"[{city['kode_kota']}] {len(events)} pengukuran per jam dikirim")
    producer.flush()
    print(f"Selesai: {total} event historis dikirim ke topic {TOPIC_NAME}.")


if __name__ == "__main__":
    main()
