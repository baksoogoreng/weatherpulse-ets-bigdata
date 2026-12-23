"""
WeatherPulse — Serving Layer (Flask).

Membaca tiga file yang diperbarui pipeline:
  - dashboard/data/live_api.json      ← consumer_to_hdfs.py (event cuaca terbaru per kota dari Kafka)
  - dashboard/data/live_rss.json      ← consumer_to_hdfs.py (artikel terbaru dari Kafka)
  - dashboard/data/spark_results.json ← spark/analysis_hdfs.py (hasil analisis dari HDFS)

Frontend memanggil /api/data setiap 30 detik (auto-refresh tanpa reload halaman).
"""

import glob
import json
import os
from datetime import datetime

from flask import Flask, jsonify, render_template

app = Flask(__name__)

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DATA_DIR = os.path.join(BASE_DIR, "data")
SPARK_RESULTS_FILE = os.path.join(DATA_DIR, "spark_results.json")
LIVE_API_FILE = os.path.join(DATA_DIR, "live_api.json")
LIVE_RSS_FILE = os.path.join(DATA_DIR, "live_rss.json")
LOCAL_SPARK_DIR = os.path.join(os.path.dirname(BASE_DIR), "local_data", "hasil")

REFRESH_SECONDS = 30


# ---------------------------------------------------------------------------
# Membaca file
# ---------------------------------------------------------------------------
def read_json_file(path):
    """Baca JSON biasa atau JSON Lines (output Spark). None jika tidak ada/rusak."""
    try:
        with open(path, encoding="utf-8") as f:
            content = f.read().strip()
    except OSError:
        return None
    if not content:
        return None
    try:
        return json.loads(content)
    except json.JSONDecodeError:
        try:
            return [json.loads(line) for line in content.splitlines() if line.strip()]
        except json.JSONDecodeError as exc:
            app.logger.warning("Gagal membaca %s: %s", path, exc)
            return None


def file_age(path):
    """Waktu modifikasi file (ISO) dan umurnya dalam detik."""
    try:
        mtime = os.path.getmtime(path)
    except OSError:
        return {"updated_at": None, "age_seconds": None}
    return {
        "updated_at": datetime.fromtimestamp(mtime).isoformat(timespec="seconds"),
        "age_seconds": int(datetime.now().timestamp() - mtime),
    }


def read_spark_results():
    """spark_results.json; jika tidak ada, coba folder output spark/analysis.py (mode lokal)."""
    data = read_json_file(SPARK_RESULTS_FILE)
    if isinstance(data, dict):
        return data
    results = {}
    for name in ("temperature_by_city", "extreme_by_city", "hourly_temperature_trend", "current_weather"):
        parts = []
        for part in glob.glob(os.path.join(LOCAL_SPARK_DIR, name, "part-*.json")):
            content = read_json_file(part)
            parts.extend(content if isinstance(content, list) else [content] if content else [])
        if parts:
            results[name] = parts
    return results


# ---------------------------------------------------------------------------
# Kode cuaca WMO (dipakai Open-Meteo)
# ---------------------------------------------------------------------------
WEATHER_CODES = {
    0: ("Cerah", "clear"), 1: ("Cerah berawan", "partly"), 2: ("Berawan sebagian", "partly"),
    3: ("Berawan", "cloudy"), 45: ("Berkabut", "fog"), 48: ("Kabut tebal", "fog"),
    51: ("Gerimis ringan", "drizzle"), 53: ("Gerimis", "drizzle"), 55: ("Gerimis lebat", "drizzle"),
    61: ("Hujan ringan", "rain"), 63: ("Hujan sedang", "rain"), 65: ("Hujan lebat", "rain"),
    80: ("Hujan lokal ringan", "rain"), 81: ("Hujan lokal", "rain"), 82: ("Hujan lokal lebat", "storm"),
    95: ("Badai petir", "storm"), 96: ("Badai petir + hujan es", "storm"), 99: ("Badai petir + hujan es", "storm"),
}


def add_weather_label(records):
    for item in records or []:
        if not isinstance(item, dict):
            continue
        code = item.get("weather_code")
        try:
            label, kind = WEATHER_CODES.get(int(code), (f"Kode {code}", "cloudy"))
        except (TypeError, ValueError):
            label, kind = ("Tidak diketahui", "cloudy")
        item["weather_label"] = label
        item["weather_kind"] = kind
    return records


# ---------------------------------------------------------------------------
# Routes
# ---------------------------------------------------------------------------
@app.route("/")
def index():
    return render_template("index.html", refresh_seconds=REFRESH_SECONDS)


@app.route("/api/data")
def api_all_data():
    live_api = read_json_file(LIVE_API_FILE)
    live_rss = read_json_file(LIVE_RSS_FILE)
    spark = read_spark_results()

    add_weather_label(live_api if isinstance(live_api, list) else None)
    add_weather_label(spark.get("current_weather"))
    if isinstance(live_rss, list):
        live_rss = sorted(live_rss, key=lambda a: a.get("timestamp") or a.get("fetched_at") or "", reverse=True)

    return jsonify({
        "timestamp": datetime.now().isoformat(timespec="seconds"),
        "refresh_seconds": REFRESH_SECONDS,
        "live_api": live_api or [],
        "live_rss": live_rss or [],
        "spark": spark,
        "sources": {
            "live_api": file_age(LIVE_API_FILE),
            "live_rss": file_age(LIVE_RSS_FILE),
            "spark": file_age(SPARK_RESULTS_FILE),
        },
    })


@app.route("/api/live")
def api_live():
    return jsonify({"timestamp": datetime.now().isoformat(timespec="seconds"),
                    "data": add_weather_label(read_json_file(LIVE_API_FILE)) or []})


@app.route("/api/rss")
def api_rss():
    return jsonify({"timestamp": datetime.now().isoformat(timespec="seconds"),
                    "data": read_json_file(LIVE_RSS_FILE) or []})


@app.route("/api/spark")
def api_spark():
    return jsonify({"timestamp": datetime.now().isoformat(timespec="seconds"), **read_spark_results()})


if __name__ == "__main__":
    os.makedirs(DATA_DIR, exist_ok=True)
    port = int(os.getenv("PORT", "5000"))
    print("=" * 60 + f"\n  WEATHERPULSE DASHBOARD  ->  http://localhost:{port}\n" + "=" * 60)
    app.run(host="0.0.0.0", port=port, debug=os.getenv("FLASK_DEBUG") == "1")
