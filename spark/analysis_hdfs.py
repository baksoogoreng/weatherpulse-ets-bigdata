import time
import json
import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


API_PATH = "hdfs://namenode:8020/data/weather/api/*.json"
RESULT_PATH = "hdfs://namenode:8020/data/weather/hasil"


def process_data(spark):
    print("Membaca data cuaca API terbaru dari:", API_PATH)
    
    try:
        df = spark.read.json(API_PATH)
    except Exception as e:
        print("Gagal membaca data dari HDFS (mungkin belum ada data):", e)
        return

    # Jika df kosong
    if df.rdd.isEmpty():
        print("Data masih kosong di HDFS. Menunggu data masuk...")
        return

    df = (
        df
        .withColumn("temperature", F.col("temperature").cast("double"))
        .withColumn("humidity", F.col("humidity").cast("double"))
        .withColumn("wind_speed", F.col("wind_speed").cast("double"))
        .withColumn("event_time", F.to_timestamp("timestamp"))
        .withColumn("hour", F.hour("event_time"))
    )

    temperature_by_city = (
        df
        .groupBy("kode_kota", "nama_kota")
        .agg(
            F.round(F.avg("temperature"), 2).alias("avg_temperature"),
            F.round(F.max("temperature"), 2).alias("max_temperature"),
            F.round(F.min("temperature"), 2).alias("min_temperature"),
            F.count("*").alias("event_count")
        )
        .orderBy(F.desc("avg_temperature"))
    )

    weather_with_extreme_flag = (
        df
        .withColumn(
            "is_extreme",
            (F.col("wind_speed") > 40) |
            (F.col("humidity") > 90) |
            (F.col("temperature") > 35)
        )
        .withColumn(
            "extreme_reason",
            F.concat_ws(
                ", ",
                F.when(F.col("wind_speed") > 40, F.lit("wind_speed > 40 km/h")),
                F.when(F.col("humidity") > 90, F.lit("humidity > 90%")),
                F.when(F.col("temperature") > 35, F.lit("temperature > 35C"))
            )
        )
    )

    extreme_events = weather_with_extreme_flag.filter(F.col("is_extreme") == True)

    extreme_by_city = (
        extreme_events
        .groupBy("kode_kota", "nama_kota")
        .agg(
            F.count("*").alias("extreme_count"),
            F.round(F.max("temperature"), 2).alias("max_temperature"),
            F.round(F.max("humidity"), 2).alias("max_humidity"),
            F.round(F.max("wind_speed"), 2).alias("max_wind_speed"),
            F.collect_set("extreme_reason").alias("reasons")
        )
        .orderBy(F.desc("extreme_count"), F.desc("max_temperature"))
    )

    hourly_temperature_trend = (
        weather_with_extreme_flag
        .groupBy("hour")
        .agg(
            F.round(F.avg("temperature"), 2).alias("avg_temperature"),
            F.round(F.max("temperature"), 2).alias("max_temperature"),
            F.round(F.min("temperature"), 2).alias("min_temperature"),
            F.sum(F.when(F.col("is_extreme") == True, 1).otherwise(0)).alias("extreme_count"),
            F.count("*").alias("event_count")
        )
        .orderBy("hour")
    )

    current_weather = (
        weather_with_extreme_flag
        .select(
            "kode_kota",
            "nama_kota",
            "timestamp",
            "temperature",
            "humidity",
            "wind_speed",
            "weather_code",
            "is_extreme",
            "extreme_reason"
        )
        .orderBy("kode_kota")
    )

    # Tulis hasil ke HDFS
    temperature_by_city.coalesce(1).write.mode("overwrite").json(f"{RESULT_PATH}/temperature_by_city")
    extreme_by_city.coalesce(1).write.mode("overwrite").json(f"{RESULT_PATH}/extreme_by_city")
    hourly_temperature_trend.coalesce(1).write.mode("overwrite").json(f"{RESULT_PATH}/hourly_temperature_trend")
    current_weather.coalesce(1).write.mode("overwrite").json(f"{RESULT_PATH}/current_weather")

    # Collect untuk JSON dashboard
    temp_rows = [row.asDict() for row in temperature_by_city.collect()]
    extreme_rows = [row.asDict() for row in extreme_by_city.collect()]
    hour_rows = [row.asDict() for row in hourly_temperature_trend.collect()]
    current_rows = [row.asDict() for row in current_weather.collect()]
    
    os.makedirs("dashboard/data", exist_ok=True)
    spark_results = {
        "temperature_by_city": temp_rows,
        "extreme_by_city": extreme_rows,
        "hourly_temperature_trend": hour_rows,
        "current_weather": current_rows
    }
    with open("dashboard/data/spark_results.json", "w", encoding="utf-8") as f:
        json.dump(spark_results, f, ensure_ascii=False, indent=2)

    print(f"[*] Hasil analisis berhasil di-update ke dashboard/data/spark_results.json pada {time.strftime('%H:%M:%S')}")


def main():
    spark = (
        SparkSession.builder
        .appName("WeatherPulse Analysis HDFS Realtime")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    print("="*60)
    print(" MEMULAI SPARK ANALYSIS (REAL-TIME MICRO-BATCH MODE)")
    print("="*60)

    try:
        while True:
            print(f"\n[!] Siklus analitik dimulai: {time.strftime('%Y-%m-%d %H:%M:%S')}")
            process_data(spark)
            print("[!] Menunggu 60 detik sebelum siklus pemrosesan berikutnya...")
            time.sleep(60)
    except KeyboardInterrupt:
        print("\nPemrosesan real-time dihentikan oleh user.")
    finally:
        spark.stop()

if __name__ == "__main__":
    main()