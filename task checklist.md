# WeatherPulse ETS Big Data — Execution Checklist

## KAFKA
- `[x]` docker compose (Kafka) berjalan — kafka-broker aktif
- `[x]` kafka-topics.sh --list menampilkan 2 topic: weather-api dan weather-rss
- `[x]` producer_api.py berjalan dan output event terlihat di terminal
- `[x]` producer_rss.py berjalan dan output artikel terlihat di terminal
- `[x]` consumer_to_hdfs.py berjalan
- `[x]` kafka-consumer-groups.sh --describe menampilkan consumer group

## HDFS
- `[x]` docker compose (Hadoop) berjalan — 2 container aktif (namenode, datanode)
- `[x]` hdfs dfs -ls /data/weather/api/ menampilkan file JSON
- `[x]` hdfs dfs -ls /data/weather/rss/ menampilkan file JSON
- `[x]` Screenshot HDFS Web UI (localhost:9870)

## SPARK
- `[x]` Analisis 1 berjalan tanpa error dari HDFS
- `[x]` Analisis 2 berjalan (Spark SQL)
- `[x]` Analisis 3 berjalan
- `[x]` hdfs dfs -ls /data/weather/hasil/ menampilkan output Spark
- `[x]` dashboard/data/spark_results.json ada

## DASHBOARD
- `[x]` python dashboard/app.py berjalan
- `[x]` localhost:5000 bisa dibuka di browser
- `[x]` Panel data Spark menampilkan data nyata
- `[x]` Panel data live menampilkan event terbaru
- `[x]` Panel berita menampilkan artikel terbaru
- `[x]` Auto-refresh terbukti berjalan

## REPOSITORY
- `[x]` Semua file kode ada
- `[x]` README berisi nama anggota + kontribusi + cara menjalankan + screenshot
