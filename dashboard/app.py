# [RayaAhmadSyarif]: Flask dashboard — visualisasi data real-time & hasil Spark
# Membaca data dari:
#   - dashboard/data/spark_results.json  (output Spark analysis)
#   - dashboard/data/live_api.json       (snapshot terbaru dari producer_api.py)
#   - dashboard/data/live_rss.json       (snapshot terbaru dari producer_rss / consumer)
# Menyediakan endpoint JSON agar frontend bisa auto-refresh tanpa reload halaman.

import json
import os
import glob
from datetime import datetime

from flask import Flask, render_template, jsonify

# ---------------------------------------------------------------------------
# Konfigurasi
# ---------------------------------------------------------------------------
app = Flask(__name__)

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DATA_DIR = os.path.join(BASE_DIR, "data")

# File paths
SPARK_RESULTS_FILE = os.path.join(DATA_DIR, "spark_results.json")
LIVE_API_FILE = os.path.join(DATA_DIR, "live_api.json")
LIVE_RSS_FILE = os.path.join(DATA_DIR, "live_rss.json")


# ---------------------------------------------------------------------------
# Helper: Baca JSON file dengan aman
# ---------------------------------------------------------------------------
def read_json_file(filepath):
    """Baca file JSON dan kembalikan data. Return None jika file tidak ada."""
    try:
        if not os.path.exists(filepath):
            return None
        with open(filepath, "r", encoding="utf-8") as f:
            content = f.read().strip()
            if not content:
                return None
            # Coba parse sebagai JSON biasa dulu
            try:
                return json.loads(content)
            except json.JSONDecodeError:
                pass
            # Fallback: Handle JSONL format (satu JSON per baris — output Spark)
            lines = content.strip().split("\n")
            result = []
            for line in lines:
                line = line.strip()
                if line:
                    result.append(json.loads(line))
            return result
    except (json.JSONDecodeError, IOError) as e:
        print(f"Warning: gagal baca {filepath}: {e}")
        return None


def read_spark_results_dir(result_name):
    """
    Baca hasil Spark dari folder (format: folder berisi part-*.json).
    Spark menyimpan output sebagai folder dengan file part-00000-*.json.
    """
    # Coba dari spark_results.json dulu
    spark_data = read_json_file(SPARK_RESULTS_FILE)
    if spark_data and isinstance(spark_data, dict) and result_name in spark_data:
        return spark_data[result_name]

    # Coba baca dari folder lokal (output spark/analysis.py)
    local_hasil_dir = os.path.join(
        os.path.dirname(BASE_DIR), "local_data", "hasil", result_name
    )
    if os.path.isdir(local_hasil_dir):
        return _read_spark_output_folder(local_hasil_dir)

    return None


def _read_spark_output_folder(folder_path):
    """Baca semua part-*.json di dalam folder Spark output."""
    results = []
    json_files = glob.glob(os.path.join(folder_path, "part-*.json"))
    for jf in json_files:
        data = read_json_file(jf)
        if data:
            if isinstance(data, list):
                results.extend(data)
            else:
                results.append(data)
    return results if results else None


# ---------------------------------------------------------------------------
# Weather code mapping (WMO Weather interpretation codes)
# ---------------------------------------------------------------------------
WEATHER_CODES = {
    0: {"label": "Cerah", "icon": "☀️"},
    1: {"label": "Sebagian Cerah", "icon": "🌤️"},
    2: {"label": "Berawan Sebagian", "icon": "⛅"},
    3: {"label": "Berawan", "icon": "☁️"},
    45: {"label": "Berkabut", "icon": "🌫️"},
    48: {"label": "Kabut Beku", "icon": "🌫️"},
    51: {"label": "Gerimis Ringan", "icon": "🌦️"},
    53: {"label": "Gerimis Sedang", "icon": "🌦️"},
    55: {"label": "Gerimis Lebat", "icon": "🌧️"},
    61: {"label": "Hujan Ringan", "icon": "🌧️"},
    63: {"label": "Hujan Sedang", "icon": "🌧️"},
    65: {"label": "Hujan Lebat", "icon": "🌧️"},
    71: {"label": "Salju Ringan", "icon": "🌨️"},
    73: {"label": "Salju Sedang", "icon": "🌨️"},
    75: {"label": "Salju Lebat", "icon": "❄️"},
    80: {"label": "Hujan Lokal", "icon": "🌦️"},
    81: {"label": "Hujan Lokal Sedang", "icon": "🌧️"},
    82: {"label": "Hujan Lokal Lebat", "icon": "⛈️"},
    95: {"label": "Badai Petir", "icon": "⛈️"},
    96: {"label": "Badai + Hujan Es Ringan", "icon": "⛈️"},
    99: {"label": "Badai + Hujan Es Lebat", "icon": "⛈️"},
}


def get_weather_label(code):
    """Konversi WMO weather_code ke label dan icon."""
    if code is None:
        return {"label": "Tidak Diketahui", "icon": "❓"}
    info = WEATHER_CODES.get(int(code), {"label": f"Kode {code}", "icon": "🌡️"})
    return info


# ---------------------------------------------------------------------------
# Routes
# ---------------------------------------------------------------------------
@app.route("/")
def index():
    """Halaman utama dashboard."""
    return render_template("index.html")


@app.route("/api/data")
def api_all_data():
    """
    Endpoint JSON gabungan — return semua data untuk frontend.
    Frontend memanggil endpoint ini setiap 30 detik untuk auto-refresh.
    """
    # --- 1. Data Live API (cuaca terkini dari producer) ---
    live_api = read_json_file(LIVE_API_FILE)
    if live_api:
        # Tambahkan weather label ke setiap record
        if isinstance(live_api, list):
            for item in live_api:
                wc = item.get("weather_code")
                info = get_weather_label(wc)
                item["weather_label"] = info["label"]
                item["weather_icon"] = info["icon"]

    # --- 2. Data Live RSS (berita cuaca terbaru) ---
    live_rss = read_json_file(LIVE_RSS_FILE)

    # --- 3. Spark Results ---
    temperature_by_city = read_spark_results_dir("temperature_by_city")
    extreme_by_city = read_spark_results_dir("extreme_by_city")
    hourly_trend = read_spark_results_dir("hourly_temperature_trend")
    current_weather = read_spark_results_dir("current_weather")

    # Tambahkan weather label ke current_weather
    if current_weather and isinstance(current_weather, list):
        for item in current_weather:
            wc = item.get("weather_code")
            info = get_weather_label(wc)
            item["weather_label"] = info["label"]
            item["weather_icon"] = info["icon"]

    response = {
        "timestamp": datetime.now().isoformat(timespec="seconds"),
        "live_api": live_api,
        "live_rss": live_rss,
        "spark": {
            "temperature_by_city": temperature_by_city,
            "extreme_by_city": extreme_by_city,
            "hourly_temperature_trend": hourly_trend,
            "current_weather": current_weather,
        },
    }

    return jsonify(response)


@app.route("/api/live")
def api_live():
    """Endpoint khusus data live API saja (lightweight)."""
    live_api = read_json_file(LIVE_API_FILE)
    if live_api and isinstance(live_api, list):
        for item in live_api:
            wc = item.get("weather_code")
            info = get_weather_label(wc)
            item["weather_label"] = info["label"]
            item["weather_icon"] = info["icon"]
    return jsonify({"timestamp": datetime.now().isoformat(), "data": live_api})


@app.route("/api/rss")
def api_rss():
    """Endpoint khusus data RSS saja."""
    live_rss = read_json_file(LIVE_RSS_FILE)
    return jsonify({"timestamp": datetime.now().isoformat(), "data": live_rss})


@app.route("/api/spark")
def api_spark():
    """Endpoint khusus hasil Spark saja."""
    return jsonify({
        "timestamp": datetime.now().isoformat(),
        "temperature_by_city": read_spark_results_dir("temperature_by_city"),
        "extreme_by_city": read_spark_results_dir("extreme_by_city"),
        "hourly_temperature_trend": read_spark_results_dir("hourly_temperature_trend"),
        "current_weather": read_spark_results_dir("current_weather"),
    })


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------
if __name__ == "__main__":
    print("=" * 60)
    print("  WEATHERPULSE DASHBOARD")
    print("  http://localhost:5000")
    print("=" * 60)

    # Pastikan folder data ada
    os.makedirs(DATA_DIR, exist_ok=True)

    app.run(host="0.0.0.0", port=5000, debug=True)
