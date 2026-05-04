# Laporan Proyek ETS Big Data: WeatherPulse

**Kelompok 1 — Topik 2: Monitor Cuaca 6 Kota Besar Indonesia**

---

## 1. Latar Belakang & Tujuan Proyek

**WeatherPulse** adalah sebuah sistem *Big Data Pipeline* end-to-end yang dirancang khusus untuk memecahkan masalah pemantauan kondisi cuaca yang relevan untuk industri logistik di Indonesia. Tujuan utama sistem ini adalah memantau 6 kota besar yang merupakan simpul logistik utama (Jakarta, Surabaya, Semarang, Medan, Makassar, Denpasar) secara *real-time*.

Dengan arsitektur ini, sistem mampu menjawab kebutuhan klien untuk mengetahui:
1. Kota mana yang memiliki kondisi cuaca paling ekstrem pada hari ini.
2. Prediksi tren suhu per jam untuk menentukan waktu tempuh atau pengiriman yang paling ideal dan aman.

## 2. Arsitektur Sistem

Arsitektur WeatherPulse diimplementasikan melalui empat layer pemrosesan Big Data yang terpisah:

1. **Ingestion Layer (Apache Kafka)**: Bertindak sebagai penyangga data streaming. Layer ini menggunakan dua Producer (`producer_api.py` dan `producer_rss.py`) untuk menarik suhu real-time dari API Open-Meteo setiap 10 menit dan berita dari RSS feed (Tempo & Kompas) setiap 5 menit. Data kemudian dipublikasikan ke topic `weather-api` dan `weather-rss`.
2. **Storage Layer (Hadoop HDFS)**: Berfungsi sebagai *Single Source of Truth*. Script Consumer (`consumer_to_hdfs.py`) secara pasif mendengarkan Kafka dan melakukan batching setiap 120 detik untuk menyimpan record JSON ke dalam sistem file terdistribusi HDFS (`/data/weather/api/` dan `/data/weather/rss/`).
3. **Processing Layer (Apache Spark)**: Memproses data secara batch. Melalui *PySpark* dan *Spark SQL*, layer ini melakukan ekstraksi, transformasi, dan agregasi berskala besar terhadap file-file di HDFS untuk mengekstrak anomali cuaca ekstrem dan merangkum tren fluktuasi rata-rata suhu.
4. **Serving Layer (Flask Dashboard)**: Visualisasi interaktif yang berjalan di port `5000`. Dashboard secara berkala memuat hasil agregat komputasi Spark historis dan melapisinya (overlay) dengan data _live feed_ dari Kafka untuk menyajikan kondisi terkini secara _low-latency_ kepada pengguna.

---

## 3. Panduan Cara Menjalankan Sistem

Berikut adalah instruksi teknis untuk menjalankan keseluruhan *pipeline* dari awal hingga akhir:

### A. Menghidupkan Infrastruktur Dasar (Docker)
Pastikan Docker Daemon telah berjalan, kemudian jalankan Kafka dan Hadoop Cluster:
```bash
# 1. Jalankan Kafka Broker & Zookeeper
docker compose -f docker-compose-kafka.yml up -d

# 2. Jalankan Namenode & Datanode HDFS
docker compose -f docker-compose-hadoop.yml up -d
```

### B. Memulai Pipeline Ingestion
Buka tiga terminal terpisah dan biarkan script ini terus berjalan di background:
```bash
# Terminal 1: Menarik cuaca API ke Kafka
python kafka/producer_api.py

# Terminal 2: Menarik berita RSS ke Kafka
python kafka/producer_rss.py

# Terminal 3: Memindahkan data dari Kafka ke HDFS
python kafka/consumer_to_hdfs.py
```

### C. Melakukan Analisis Batch (Spark)
Setelah menunggu beberapa menit agar data mengumpul di HDFS, jalankan Apache Spark via Docker Container untuk memproses analitik wajib:
```bash
# Untuk pengguna Windows PowerShell:
docker run --rm -it --network weatherpulse-ets-bigdata-main_default -v "${PWD}:/app" -w /app apache/spark:3.5.1 /opt/spark/bin/spark-submit spark/analysis_hdfs.py

# Untuk pengguna Linux/Mac:
docker run --rm -it --network weatherpulse-ets-bigdata-main_default -v "$(pwd):/app" -w /app apache/spark:3.5.1 /opt/spark/bin/spark-submit spark/analysis_hdfs.py
```
Output pemrosesan ini akan disimpan kembali secara persisten di HDFS (`/data/weather/hasil/`) dan di-ekspor secara terprogram ke local project file (`dashboard/data/spark_results.json`).

### D. Mengakses Visualisasi Dashboard
Jalankan server Flask lokal untuk melihat hasil pemrosesan:
```bash
python dashboard/app.py
```
Buka browser pada `http://localhost:5000`. Halaman ini akan secara otomatis melakukan auto-refresh data setiap 30 detik untuk memberikan visualisasi *live monitoring*.

---

## 4. Hasil Analisis Spark (Business Output)

Melalui pemrosesan PySpark SQL, sistem berhasil menghasilkan tiga analisis utama yang menjadi landasan wawasan (*insight*) industri logistik:

1. **Perbandingan Suhu Antar Kota**: Sistem dapat mengkalkulasikan rentang suhu (Max, Min, dan Rata-rata) dari masing-masing kota dari seluruh data *series* yang diserap.
2. **Deteksi Cuaca Ekstrem**: Jika ditemui event suhu > 35°C, kecepatan angin badai > 40 km/jam, ataupun kelembapan fatal > 90%, sistem secara mutlak akan mendeteksi indikator waspada ekstrem pada kota tersebut, sangat krusial bagi keselamatan berkendara pada rute logistik.
3. **Tren Suhu Per Jam**: Rata-rata agregat suhu bergeser seiring bertambahnya jam. Logistik dianjurkan untuk memanfaatkan tren *diurnal* terdingin atau menunda perjalanan jika pola mendekati titik panas *extreme*.
