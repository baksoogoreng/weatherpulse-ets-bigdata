import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


# Baca data dari lokal, bukan langsung dari HDFS.
# Ini workaround karena Spark Windows sering gagal baca block HDFS Docker datanode.
API_PATH = "local_data/api/*.json"
RESULT_PATH = "local_data/hasil"


def main():
    spark = (
        SparkSession.builder
        .appName("WeatherPulse Analysis Local")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    print("Reading weather API data from:", API_PATH)

    df = spark.read.json(API_PATH)

    df = (
        df
        .withColumn("temperature", F.col("temperature").cast("double"))
        .withColumn("humidity", F.col("humidity").cast("double"))
        .withColumn("wind_speed", F.col("wind_speed").cast("double"))
        .withColumn("event_time", F.to_timestamp("timestamp"))
        .withColumn("hour", F.hour("event_time"))
    )

    print("\n=== Raw Data ===")
    df.show(truncate=False)

    # =========================================================
    # Analisis 1:
    # Perbandingan suhu antar kota:
    # rata-rata, suhu tertinggi, suhu terendah per kota
    # =========================================================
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

    print("\n=== Analisis 1: Perbandingan Suhu Antar Kota ===")
    temperature_by_city.show(truncate=False)

    # =========================================================
    # Analisis 2:
    # Deteksi kondisi ekstrem
    # Rule:
    # wind_speed > 40 km/h OR humidity > 90% OR temperature > 35C
    # =========================================================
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

    print("\n=== Analisis 2: Deteksi Kondisi Ekstrem ===")
    extreme_by_city.show(truncate=False)

    # =========================================================
    # Analisis 3:
    # Tren suhu per jam dalam sehari:
    # rata-rata suhu semua kota per jam
    # =========================================================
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

    print("\n=== Analisis 3: Tren Suhu Per Jam ===")
    hourly_temperature_trend.show(truncate=False)

    # =========================================================
    # Current weather terbaru per kota
    # =========================================================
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

    print("\n=== Cuaca Terkini Semua Kota ===")
    current_weather.show(truncate=False)

    # =========================================================
    # Simpan hasil ke lokal
    # =========================================================
    os.makedirs(RESULT_PATH, exist_ok=True)

    temperature_by_city.coalesce(1).write.mode("overwrite").json(
        f"{RESULT_PATH}/temperature_by_city"
    )

    extreme_by_city.coalesce(1).write.mode("overwrite").json(
        f"{RESULT_PATH}/extreme_by_city"
    )

    hourly_temperature_trend.coalesce(1).write.mode("overwrite").json(
        f"{RESULT_PATH}/hourly_temperature_trend"
    )

    current_weather.coalesce(1).write.mode("overwrite").json(
        f"{RESULT_PATH}/current_weather"
    )

    # =========================================================
    # Ringkasan bisnis
    # =========================================================
    temp_rows = temperature_by_city.collect()
    extreme_rows = extreme_by_city.collect()
    hour_rows = hourly_temperature_trend.collect()

    print("\n=== Ringkasan Bisnis ===")

    if extreme_rows:
        top_extreme = extreme_rows[0]

        print(
            f"Kota paling ekstrem hari ini adalah "
            f"{top_extreme['nama_kota']} ({top_extreme['kode_kota']}) "
            f"dengan {top_extreme['extreme_count']} event ekstrem."
        )

        print(f"Alasan ekstrem: {top_extreme['reasons']}")

    else:
        hottest = temp_rows[0]

        print(
            "Tidak ada kota yang memenuhi rule ekstrem "
            "(wind_speed > 40 km/h OR humidity > 90% OR temperature > 35C)."
        )

        print(
            f"Kota dengan suhu rata-rata tertinggi adalah "
            f"{hottest['nama_kota']} ({hottest['kode_kota']}) "
            f"dengan rata-rata {hottest['avg_temperature']}C."
        )

    if hour_rows:
        safest_hour = min(
            hour_rows,
            key=lambda row: (
                row["extreme_count"],
                row["avg_temperature"]
            )
        )

        print(
            f"Perkiraan waktu pengiriman terbaik adalah sekitar jam "
            f"{int(safest_hour['hour']):02d}:00, "
            f"karena memiliki kombinasi event ekstrem paling rendah "
            f"dan suhu rata-rata relatif rendah "
            f"({safest_hour['avg_temperature']}C)."
        )

    print("\nHasil analisis disimpan ke folder lokal:")
    print(f"{RESULT_PATH}/temperature_by_city")
    print(f"{RESULT_PATH}/extreme_by_city")
    print(f"{RESULT_PATH}/hourly_temperature_trend")
    print(f"{RESULT_PATH}/current_weather")

    spark.stop()


if __name__ == "__main__":
    main()