"""
WeatherPulse — Spark Processing Layer (membaca langsung dari HDFS).

Menjawab pertanyaan bisnis klien logistik:
  "Kota mana yang kondisi cuacanya paling ekstrem hari ini, dan kapan perkiraan
   terbaik untuk pengiriman?"

Analisis:
  1. Perbandingan suhu antar kota                  (DataFrame API)
  2. Deteksi kondisi ekstrem                       (Spark SQL)
  3. Tren suhu per jam / pola diurnal              (Spark SQL)
  4. Rekomendasi jendela pengiriman + status kota  (Spark SQL, turunan analisis 2 & 3)
  5. Bonus MLlib: regresi linear suhu per jam      (pyspark.ml)
  6. Ringkasan berita RSS per sumber               (DataFrame API)

Output:
  - HDFS: hdfs://namenode:8020/data/weather/hasil/<nama_analisis>/
  - Lokal: dashboard/data/spark_results.json (dibaca dashboard Flask)

Cara menjalankan (dari root repo, setelah Hadoop berjalan):
  docker run --rm --network weatherpulse-net -v "$PWD:/app" -w /app \\
    spark:3.5.8-python3 /opt/spark/bin/spark-submit spark/analysis_hdfs.py --once
"""

import argparse
import json
import math
import os
import time
from datetime import datetime, timedelta, timezone

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F


HDFS_URI = os.getenv("HDFS_URI", "hdfs://namenode:8020")
API_PATH = f"{HDFS_URI}/data/weather/api/"
RSS_PATH = f"{HDFS_URI}/data/weather/rss/"
RESULT_PATH = f"{HDFS_URI}/data/weather/hasil"
DASHBOARD_JSON = os.path.join("dashboard", "data", "spark_results.json")

# Ambang ekstrem sesuai spesifikasi topik
WIND_LIMIT = 40.0       # km/jam
HUMIDITY_LIMIT = 90.0   # %
TEMP_LIMIT = 35.0       # °C
RAIN_CODE_MIN = 51      # kode WMO >= 51: gerimis, hujan, badai

# Container Spark berjalan dalam UTC; semua waktu laporan memakai WIB.
WIB = timezone(timedelta(hours=7))


def now_wib():
    return datetime.now(WIB)


def build_spark():
    spark = (
        SparkSession.builder
        .appName("WeatherPulse Analysis (HDFS)")
        .config("spark.hadoop.fs.defaultFS", HDFS_URI)
        .config("spark.sql.session.timeZone", "Asia/Jakarta")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def rows(df):
    return [r.asDict(recursive=True) for r in df.collect()]


def banner(title):
    print("\n" + "=" * 70 + f"\n {title}\n" + "=" * 70)


# ---------------------------------------------------------------------------
# Load + cleaning
# ---------------------------------------------------------------------------
def load_weather(spark):
    raw = spark.read.json(API_PATH)
    df = (
        raw
        .withColumn("temperature", F.col("temperature").cast("double"))
        .withColumn("humidity", F.col("humidity").cast("double"))
        .withColumn("wind_speed", F.col("wind_speed").cast("double"))
        .withColumn("weather_code", F.col("weather_code").cast("int"))
        .withColumn("nama_kota", F.coalesce(F.col("nama_kota"), F.col("kota")))
        .withColumn("event_time", F.to_timestamp("timestamp"))
        .filter(F.col("kode_kota").isNotNull() & F.col("event_time").isNotNull()
                & F.col("temperature").isNotNull())
    )
    total_raw = df.count()
    # Producer yang di-restart bisa mengirim pengukuran yang sama dua kali:
    # satu pengukuran Open-Meteo = satu (kota, waktu pengukuran).
    df = df.dropDuplicates(["kode_kota", "timestamp"])
    df = (
        df
        .withColumn("hour", F.hour("event_time"))
        .withColumn("tanggal", F.to_date("event_time"))
        .withColumn("is_rain", F.col("weather_code") >= RAIN_CODE_MIN)
    )
    return df, total_raw


# ---------------------------------------------------------------------------
# Analisis 1 — DataFrame API
# ---------------------------------------------------------------------------
def analysis_temperature_by_city(df):
    return (
        df.groupBy("kode_kota", "nama_kota")
        .agg(
            F.round(F.avg("temperature"), 2).alias("avg_temperature"),
            F.round(F.max("temperature"), 2).alias("max_temperature"),
            F.round(F.min("temperature"), 2).alias("min_temperature"),
            F.round(F.max("temperature") - F.min("temperature"), 2).alias("temperature_range"),
            F.round(F.avg("humidity"), 1).alias("avg_humidity"),
            F.round(F.avg("wind_speed"), 1).alias("avg_wind_speed"),
            F.count("*").alias("event_count"),
        )
        .orderBy(F.desc("avg_temperature"))
    )


# ---------------------------------------------------------------------------
# Analisis 2 — Spark SQL
# ---------------------------------------------------------------------------
EXTREME_FLAG_SQL = f"""
    CREATE OR REPLACE TEMP VIEW weather_flagged AS
    SELECT *,
           (wind_speed > {WIND_LIMIT} OR humidity > {HUMIDITY_LIMIT} OR temperature > {TEMP_LIMIT}) AS is_extreme,
           concat_ws(', ',
               CASE WHEN wind_speed  > {WIND_LIMIT}     THEN 'angin > {WIND_LIMIT:.0f} km/j' END,
               CASE WHEN humidity    > {HUMIDITY_LIMIT} THEN 'kelembapan > {HUMIDITY_LIMIT:.0f}%' END,
               CASE WHEN temperature > {TEMP_LIMIT}     THEN 'suhu > {TEMP_LIMIT:.0f}°C' END
           ) AS extreme_reason
    FROM weather
"""

EXTREME_BY_CITY_SQL = f"""
    SELECT kode_kota,
           first(nama_kota)                                         AS nama_kota,
           SUM(CASE WHEN is_extreme THEN 1 ELSE 0 END)              AS extreme_count,
           COUNT(*)                                                 AS event_count,
           ROUND(100 * AVG(CASE WHEN is_extreme THEN 1 ELSE 0 END), 1) AS extreme_pct,
           SUM(CASE WHEN wind_speed  > {WIND_LIMIT}     THEN 1 ELSE 0 END) AS wind_events,
           SUM(CASE WHEN humidity    > {HUMIDITY_LIMIT} THEN 1 ELSE 0 END) AS humidity_events,
           SUM(CASE WHEN temperature > {TEMP_LIMIT}     THEN 1 ELSE 0 END) AS heat_events,
           ROUND(MAX(temperature), 2)                               AS max_temperature,
           ROUND(MAX(humidity), 1)                                  AS max_humidity,
           ROUND(MAX(wind_speed), 1)                                AS max_wind_speed,
           array_sort(collect_set(CASE WHEN is_extreme THEN extreme_reason END)) AS reasons
    FROM weather_flagged
    GROUP BY kode_kota
    HAVING SUM(CASE WHEN is_extreme THEN 1 ELSE 0 END) > 0
    ORDER BY extreme_count DESC, extreme_pct DESC, max_temperature DESC
"""


# ---------------------------------------------------------------------------
# Analisis 3 — Spark SQL
# ---------------------------------------------------------------------------
HOURLY_SQL = """
    SELECT hour,
           ROUND(AVG(temperature), 2)                               AS avg_temperature,
           ROUND(MAX(temperature), 2)                               AS max_temperature,
           ROUND(MIN(temperature), 2)                               AS min_temperature,
           ROUND(AVG(humidity), 1)                                  AS avg_humidity,
           SUM(CASE WHEN is_extreme THEN 1 ELSE 0 END)              AS extreme_count,
           ROUND(100 * AVG(CASE WHEN is_extreme THEN 1 ELSE 0 END), 1) AS extreme_pct,
           ROUND(100 * AVG(CASE WHEN is_rain THEN 1 ELSE 0 END), 1)    AS rain_pct,
           COUNT(*)                                                 AS event_count,
           COUNT(DISTINCT kode_kota)                                AS city_count
    FROM weather_flagged
    GROUP BY hour
    ORDER BY hour
"""


# ---------------------------------------------------------------------------
# Analisis 4 — Jendela pengiriman + status kota terkini (Spark SQL)
# ---------------------------------------------------------------------------
# Skor risiko per jam (0 = paling aman): kejadian ekstrem paling berat, lalu
# peluang hujan, lalu panas di atas 32°C. Jam dengan data terlalu sedikit diberi
# penalti supaya rekomendasi tidak hanya berdasar satu pengukuran.
DELIVERY_WINDOW_SQL = """
    SELECT hour, avg_temperature, extreme_pct, rain_pct, event_count,
           ROUND(extreme_pct * 1.0 + rain_pct * 0.6
                 + GREATEST(avg_temperature - 32, 0) * 5
                 + CASE WHEN event_count < 3 THEN 15 ELSE 0 END, 1) AS risk_score
    FROM hourly
    ORDER BY risk_score ASC, avg_temperature ASC
"""

CURRENT_WEATHER_SQL = """
    SELECT kode_kota, nama_kota, timestamp, temperature, humidity, wind_speed,
           weather_code, is_extreme, extreme_reason, is_rain,
           CASE WHEN is_extreme THEN 'EKSTREM'
                WHEN is_rain OR humidity > 85 OR wind_speed > 25 OR temperature > 33 THEN 'WASPADA'
                ELSE 'AMAN' END AS status
    FROM (
        SELECT *, ROW_NUMBER() OVER (PARTITION BY kode_kota ORDER BY event_time DESC) AS rn
        FROM weather_flagged
    )
    WHERE rn = 1
    ORDER BY kode_kota
"""


# ---------------------------------------------------------------------------
# Bonus — Spark MLlib
# ---------------------------------------------------------------------------
def mllib_temperature_model(df):
    """Regresi linear: suhu ~ jam (sin/cos, karena siklik) + kelembapan + angin."""
    from pyspark.ml.feature import VectorAssembler
    from pyspark.ml.regression import LinearRegression

    data = (
        df.select("temperature", "humidity", "wind_speed", "hour")
        .dropna()
        .withColumn("hour_sin", F.sin(2 * math.pi * F.col("hour") / 24))
        .withColumn("hour_cos", F.cos(2 * math.pi * F.col("hour") / 24))
    )
    n = data.count()
    hours = data.select("hour").distinct().count()
    if n < 30 or hours < 4:
        return {"status": "skipped",
                "reason": f"data belum cukup (butuh >=30 baris dan >=4 jam berbeda; ada {n} baris, {hours} jam)"}

    features = ["hour_sin", "hour_cos", "humidity", "wind_speed"]
    assembler = VectorAssembler(inputCols=features, outputCol="features")
    train, test = assembler.transform(data).randomSplit([0.8, 0.2], seed=42)
    if test.count() == 0:
        test = train
    model = LinearRegression(featuresCol="features", labelCol="temperature").fit(train)
    evaluation = model.evaluate(test)

    # Prakiraan profil suhu 24 jam pada kelembapan & angin rata-rata
    means = data.agg(F.avg("humidity").alias("h"), F.avg("wind_speed").alias("w")).first()
    coef = model.coefficients.toArray()
    forecast = []
    for h in range(24):
        x = [math.sin(2 * math.pi * h / 24), math.cos(2 * math.pi * h / 24), means["h"], means["w"]]
        forecast.append({"hour": h, "predicted_temperature": round(model.intercept + float(sum(c * v for c, v in zip(coef, x))), 2)})

    return {
        "status": "ok",
        "algorithm": "LinearRegression",
        "features": features,
        "coefficients": {f: round(float(c), 4) for f, c in zip(features, coef)},
        "intercept": round(float(model.intercept), 4),
        "r2": round(float(evaluation.r2), 3),
        "rmse": round(float(evaluation.rootMeanSquaredError), 3),
        "train_rows": train.count(),
        "test_rows": test.count(),
        "forecast_24h": forecast,
    }


# ---------------------------------------------------------------------------
# Ringkasan RSS
# ---------------------------------------------------------------------------
def analysis_news(spark):
    try:
        news = spark.read.json(RSS_PATH).dropDuplicates(["url_hash"])
    except Exception as exc:  # noqa: BLE001 — folder RSS bisa belum ada
        print(f"[rss] dilewati: {exc.__class__.__name__}")
        return []
    if "source" not in news.columns:
        return []
    return rows(
        news.groupBy("source")
        .agg(F.count("*").alias("article_count"), F.max("timestamp").alias("latest"))
        .orderBy(F.desc("article_count"))
    )


# ---------------------------------------------------------------------------
# Narasi interpretasi bisnis
# ---------------------------------------------------------------------------
def build_insights(temp_rows, extreme_rows, hourly_rows, window_rows, current_rows, ml):
    insights = {}

    if temp_rows:
        hot, cool = temp_rows[0], temp_rows[-1]
        widest = max(temp_rows, key=lambda r: r["temperature_range"] or 0)
        insights["temperature"] = (
            f"{hot['nama_kota']} paling panas (rata-rata {hot['avg_temperature']}°C) dan "
            f"{cool['nama_kota']} paling sejuk ({cool['avg_temperature']}°C). "
            f"Fluktuasi terbesar ada di {widest['nama_kota']} ({widest['temperature_range']}°C antara "
            f"minimum dan maksimum), jadi muatan sensitif suhu di rute itu perlu kemasan berinsulasi."
        )

    if extreme_rows:
        top = extreme_rows[0]
        dominant = max(("wind_events", "angin kencang"), ("humidity_events", "kelembapan tinggi"),
                       ("heat_events", "suhu panas"), key=lambda k: top[k[0]])[1]
        insights["extreme"] = (
            f"{top['nama_kota']} paling ekstrem: {top['extreme_count']} dari {top['event_count']} pengukuran "
            f"({top['extreme_pct']}%) melewati ambang, terutama karena {dominant}. "
            f"Total {len(extreme_rows)} kota pernah mengalami kondisi ekstrem; armada ke kota-kota ini "
            f"sebaiknya memantau peringatan BMKG sebelum berangkat."
        )
    else:
        insights["extreme"] = ("Belum ada pengukuran yang melewati ambang ekstrem "
                               "(angin > 40 km/j, kelembapan > 90%, suhu > 35°C). Semua rute aman dari sisi cuaca.")

    if hourly_rows:
        peak = max(hourly_rows, key=lambda r: r["avg_temperature"])
        low = min(hourly_rows, key=lambda r: r["avg_temperature"])
        amplitude = round(peak["avg_temperature"] - low["avg_temperature"], 2)
        diurnal = "terlihat jelas" if amplitude >= 3 else ("mulai terlihat" if amplitude >= 1 else "belum terlihat")
        insights["hourly"] = (
            f"Pola diurnal {diurnal}: suhu rata-rata tertinggi pukul {peak['hour']:02d}:00 "
            f"({peak['avg_temperature']}°C) dan terendah pukul {low['hour']:02d}:00 ({low['avg_temperature']}°C), "
            f"selisih {amplitude}°C. Data mencakup {len(hourly_rows)} dari 24 jam."
        )

    if window_rows:
        best = window_rows[:3]
        hours = ", ".join(f"{r['hour']:02d}:00" for r in best)
        insights["delivery"] = (
            f"Jam pengiriman paling aman: {hours} (skor risiko terendah "
            f"{best[0]['risk_score']}: hujan tercatat di {best[0]['rain_pct']}% pengukuran jam itu, "
            f"kondisi ekstrem {best[0]['extreme_pct']}%). Hindari jam dengan skor tertinggi."
        )

    if current_rows:
        bad = [r["nama_kota"] for r in current_rows if r["status"] == "EKSTREM"]
        warn = [r["nama_kota"] for r in current_rows if r["status"] == "WASPADA"]
        safe = [r["nama_kota"] for r in current_rows if r["status"] == "AMAN"]
        parts = []
        if bad:
            parts.append(f"tunda pengiriman ke {', '.join(bad)}")
        if warn:
            parts.append(f"waspada di {', '.join(warn)}")
        if safe:
            parts.append(f"aman ke {', '.join(safe)}")
        insights["current"] = "Kondisi terakhir: " + "; ".join(parts) + "."

    if ml.get("status") == "ok":
        insights["mllib"] = (
            f"Model regresi linear menjelaskan {ml['r2'] * 100:.0f}% variasi suhu (R²={ml['r2']}, "
            f"RMSE {ml['rmse']}°C) hanya dari jam, kelembapan, dan angin."
        )
    return insights


# ---------------------------------------------------------------------------
# Pipeline
# ---------------------------------------------------------------------------
def save_to_hdfs(name, df):
    df.coalesce(1).write.mode("overwrite").json(f"{RESULT_PATH}/{name}")


def process(spark):
    try:
        weather, total_raw = load_weather(spark)
    except Exception as exc:  # noqa: BLE001
        print(f"Gagal membaca {API_PATH}: {exc}")
        return False
    weather = weather.cache()
    total = weather.count()
    if total == 0:
        print("Belum ada data cuaca di HDFS. Jalankan producer_api.py dan consumer_to_hdfs.py dulu.")
        return False

    banner(f"DATA: {total} pengukuran unik dari {total_raw} event ({total_raw - total} duplikat dibuang)")
    weather.select("kode_kota", "timestamp", "temperature", "humidity", "wind_speed", "weather_code") \
        .orderBy(F.desc("timestamp")).show(12, truncate=False)

    weather.createOrReplaceTempView("weather")
    spark.sql(EXTREME_FLAG_SQL)

    banner("ANALISIS 1 — Perbandingan suhu antar kota (DataFrame API)")
    temperature_by_city = analysis_temperature_by_city(weather)
    temperature_by_city.show(truncate=False)

    banner("ANALISIS 2 — Deteksi kondisi ekstrem (Spark SQL)")
    extreme_by_city = spark.sql(EXTREME_BY_CITY_SQL)
    extreme_by_city.show(truncate=False)

    banner("ANALISIS 3 — Tren suhu per jam (Spark SQL)")
    hourly = spark.sql(HOURLY_SQL)
    hourly.createOrReplaceTempView("hourly")
    hourly.show(24, truncate=False)

    banner("ANALISIS 4 — Jendela pengiriman & status kota terkini (Spark SQL)")
    delivery_window = spark.sql(DELIVERY_WINDOW_SQL)
    delivery_window.show(5, truncate=False)
    current_weather = spark.sql(CURRENT_WEATHER_SQL)
    current_weather.show(truncate=False)

    banner("BONUS — Spark MLlib")
    try:
        ml = mllib_temperature_model(weather)
    except Exception as exc:  # noqa: BLE001
        ml = {"status": "error", "reason": str(exc)}
    print({k: v for k, v in ml.items() if k != "forecast_24h"})

    news_by_source = analysis_news(spark)

    for name, df in [
        ("temperature_by_city", temperature_by_city),
        ("extreme_by_city", extreme_by_city),
        ("hourly_temperature_trend", hourly),
        ("delivery_window", delivery_window),
        ("current_weather", current_weather),
    ]:
        save_to_hdfs(name, df)

    temp_rows, extreme_rows = rows(temperature_by_city), rows(extreme_by_city)
    hourly_rows, window_rows, current_rows = rows(hourly), rows(delivery_window), rows(current_weather)
    insights = build_insights(temp_rows, extreme_rows, hourly_rows, window_rows, current_rows, ml)

    banner("RINGKASAN BISNIS")
    for key, text in insights.items():
        print(f"- [{key}] {text}")

    # Pakai string timestamp asli (sudah WIB dari Open-Meteo), bukan objek waktu
    # Python yang akan dikonversi ke zona waktu container.
    span = weather.agg(F.min("timestamp").alias("a"), F.max("timestamp").alias("b")).first()
    results = {
        "meta": {
            "generated_at": now_wib().isoformat(timespec="seconds"),
            "source": API_PATH,
            "raw_events": total_raw,
            "unique_events": total,
            "duplicates_removed": total_raw - total,
            "city_count": len(temp_rows),
            "data_from": span["a"],
            "data_to": span["b"],
            "thresholds": {"wind_speed": WIND_LIMIT, "humidity": HUMIDITY_LIMIT, "temperature": TEMP_LIMIT},
        },
        "temperature_by_city": temp_rows,
        "extreme_by_city": extreme_rows,
        "hourly_temperature_trend": hourly_rows,
        "delivery_window": window_rows,
        "current_weather": current_rows,
        "mllib": ml,
        "news_by_source": news_by_source,
        "insights": insights,
    }
    os.makedirs(os.path.dirname(DASHBOARD_JSON), exist_ok=True)
    tmp = DASHBOARD_JSON + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(results, f, ensure_ascii=False, indent=2, default=str)
    os.replace(tmp, DASHBOARD_JSON)

    weather.unpersist()
    print(f"\n[ok] Hasil tersimpan di {RESULT_PATH}/ dan {DASHBOARD_JSON} ({now_wib():%H:%M:%S} WIB)")
    return True


def main():
    parser = argparse.ArgumentParser(description="WeatherPulse Spark analysis dari HDFS")
    parser.add_argument("--once", action="store_true", help="jalankan satu kali lalu keluar")
    parser.add_argument("--interval", type=int, default=120,
                        help="jeda antar siklus dalam detik untuk mode berulang (default 120)")
    args = parser.parse_args()

    spark = build_spark()
    try:
        while True:
            print(f"\n[siklus] {now_wib():%Y-%m-%d %H:%M:%S} WIB")
            process(spark)
            if args.once:
                break
            print(f"[siklus] menunggu {args.interval} detik (Ctrl+C untuk berhenti)...")
            time.sleep(args.interval)
    except KeyboardInterrupt:
        print("\nDihentikan oleh user.")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
