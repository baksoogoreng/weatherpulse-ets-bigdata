# ⛅ WeatherPulse — Sistem Monitor Cuaca 6 Kota Besar Indonesia

> **Kelompok 1** · ETS Big Data · 2026

---

## 👥 Anggota Kelompok & Kontribusi

| No | Nama | NIM | Tanggung Jawab |
|----|------|-----|----------------|
| 1 | Tasya Aulia Darmawan | 5027241009 | Setup infrastruktur Docker (Hadoop & Kafka), pembuatan Kafka topics, konfigurasi HDFS, troubleshooting |
| 2 | Rayhan Agnan Kusuma | 5027241102 | `producer_api.py` — integrasi Open-Meteo API, polling data cuaca 6 kota setiap 10 menit |
| 3 | Az Zahra Tasya Adelia | 5027241087 | `producer_rss.py` + `consumer_to_hdfs.py` — parsing RSS berita cuaca, consumer pipeline ke HDFS |
| 4 | Dimas Satya Andhika | 5027241032 | `spark/analysis.py` — 3 analisis wajib Spark, interpretasi bisnis, simpan hasil ke HDFS |
| 5 | Raya Ahmad Syarif | 5027241041 | `dashboard/app.py` + `index.html` — Flask dashboard, visualisasi data real-time & hasil Spark |

---

## 🎯 Topik yang Dipilih

**WeatherPulse: Monitor Cuaca 6 Kota Besar Indonesia**

### Justifikasi

Topik ini dipilih karena relevan langsung dengan kebutuhan industri logistik yang menjadi klien dalam skenario ETS ini. Data cuaca adalah salah satu contoh paling nyata dari **data streaming berkelanjutan** — berubah setiap saat, tersedia gratis via API publik, dan memiliki dampak keputusan bisnis yang jelas.

Pertanyaan bisnis yang dijawab sistem ini:
> *"Kota mana yang kondisi cuacanya paling ekstrem hari ini, dan kapan perkiraan terbaik untuk pengiriman jalur darat?"*

Keenam kota yang dipantau — **Jakarta, Surabaya, Semarang, Medan, Makassar, dan Denpasar** — merupakan simpul logistik utama di Indonesia, sehingga data cuacanya langsung dapat digunakan untuk pengambilan keputusan pengiriman.

---

## Arsitektur Sistem

> 📌 *Diagram arsitektur visual tersedia di folder `/docs/arsitektur.png`*

---

## 🚀 Cara Menjalankan Sistem (Step-by-Step)

### Prasyarat

Pastikan sudah terinstall di komputer:
- [Docker Desktop](https://www.docker.com/products/docker-desktop/) (aktif berjalan)
- Python 3.8+
- Git

## How to Run

### 1. Clone Repository

```bash
git clone https://github.com/baksoogoreng/weatherpulse-ets-bigdata
cd weatherpulse-ets-bigdata
```

### 2. Setup Virtual Environment & Install Dependencies

Mac/Linux:

```bash
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
```

Windows PowerShell:

```powershell
python -m venv venv
venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

### 3. Jalankan Kafka

```bash
docker compose -f docker-compose-kafka.yml up -d
```

Tunggu ±30 detik, lalu cek container:

```bash
docker ps
```

Buat Kafka topic:

```bash
docker exec kafka-broker kafka-topics --create --if-not-exists --topic weather-api --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1

docker exec kafka-broker kafka-topics --create --if-not-exists --topic weather-rss --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
```

Cek topic:

```bash
docker exec kafka-broker kafka-topics --list --bootstrap-server localhost:9092
```

Output yang diharapkan:

```text
weather-api
weather-rss
```

### 4. Jalankan Hadoop

```bash
docker compose -f docker-compose-hadoop.yml up -d
```

Tunggu ±60 detik, lalu cek container:

```bash
docker ps
```

Buat direktori HDFS:

```bash
docker exec namenode hdfs dfs -mkdir -p /data/weather/api
docker exec namenode hdfs dfs -mkdir -p /data/weather/rss
docker exec namenode hdfs dfs -mkdir -p /data/weather/hasil
docker exec namenode hdfs dfs -chmod -R 777 /data/weather/hasil
```

Verifikasi direktori HDFS:

```bash
docker exec namenode hdfs dfs -ls /data/weather
```

### 5. Jalankan Producer API Cuaca

Producer API mengambil data cuaca real-time dari Open-Meteo dan mengirimkannya ke Kafka topic `weather-api`.

```bash
python kafka/producer_api.py
```

Jika sudah muncul log `Cycle completed`, hentikan producer dengan `Ctrl + C`.

Cek data di Kafka:

```bash
docker exec kafka-broker kafka-console-consumer --topic weather-api --bootstrap-server localhost:9092 --from-beginning --max-messages 6
```

### 6. Jalankan Producer RSS Cuaca

Producer RSS mengambil peringatan dini cuaca dari BMKG dan mengirimkannya ke Kafka topic `weather-rss`.

```bash
python kafka/producer_rss.py
```

Jika sudah muncul log `Cycle done`, hentikan producer dengan `Ctrl + C`.

Cek data di Kafka:

```bash
docker exec kafka-broker kafka-console-consumer --topic weather-rss --bootstrap-server localhost:9092 --from-beginning --max-messages 5
```

### 7. Jalankan Consumer Kafka ke HDFS

Consumer membaca topic `weather-api` dan `weather-rss`, lalu menyimpan data ke HDFS.

```bash
python kafka/consumer_to_hdfs.py
```

Jika consumer terlihat menunggu, jalankan producer API/RSS di terminal lain agar ada data baru.

Cek data API di HDFS:

```bash
docker exec namenode hdfs dfs -ls /data/weather/api
```

Cek data RSS di HDFS:

```bash
docker exec namenode hdfs dfs -ls /data/weather/rss
```

### 8. Jalankan Analisis Spark

Analisis Spark membaca data dari HDFS dan menghasilkan 3 analisis:

1. Perbandingan suhu antar kota
2. Deteksi kondisi ekstrem
3. Tren suhu per jam

Windows PowerShell:

```powershell
docker run --rm -it `
  --network weatherpulse-ets-bigdata_default `
  -v "${PWD}:/app" `
  -w /app `
  spark:3.5.8-python3 `
  /opt/spark/bin/spark-submit spark/analysis_hdfs.py
```

Mac/Linux:

```bash
docker run --rm -it \
  --network weatherpulse-ets-bigdata_default \
  -v "$PWD:/app" \
  -w /app \
  spark:3.5.8-python3 \
  /opt/spark/bin/spark-submit spark/analysis_hdfs.py
```

Jika berhasil, terminal akan menampilkan:

```text
=== Raw Data ===
=== Analisis 1: Perbandingan Suhu Antar Kota ===
=== Analisis 2: Deteksi Kondisi Ekstrem ===
=== Analisis 3: Tren Suhu Per Jam ===
=== Cuaca Terkini Semua Kota ===
=== Ringkasan Bisnis ===
```

### 9. Cek Hasil Analisis di HDFS

Cek folder hasil:

```bash
docker exec namenode hdfs dfs -ls /data/weather/hasil
```

Output yang diharapkan:

```text
/data/weather/hasil/current_weather
/data/weather/hasil/extreme_by_city
/data/weather/hasil/hourly_temperature_trend
/data/weather/hasil/temperature_by_city
```

Lihat hasil perbandingan suhu antar kota:

```bash
docker exec namenode hdfs dfs -cat /data/weather/hasil/temperature_by_city/*.json
```

Lihat hasil deteksi ekstrem:

```bash
docker exec namenode hdfs dfs -cat /data/weather/hasil/extreme_by_city/*.json
```

Lihat tren suhu per jam:

```bash
docker exec namenode hdfs dfs -cat /data/weather/hasil/hourly_temperature_trend/*.json
```

Lihat cuaca terkini:

```bash
docker exec namenode hdfs dfs -cat /data/weather/hasil/current_weather/*.json
```

### 10. Jalankan Dashboard (Serving Layer)

Dashboard menyajikan data cuaca real-time, berita cuaca terkini, dan hasil analisis Spark dalam antarmuka web yang interaktif.

```powershell
# Pastikan berada di root folder proyek
python dashboard/app.py
```

Buka browser di: **[http://localhost:5000](http://localhost:5000)**

---

## 🔄 Alur Eksekusi Pipeline (Urutan Terminal)

Untuk mendemonstrasikan pipeline secara utuh, gunakan minimal 4 terminal terpisah:

1.  **Terminal 1 (Dashboard)**: `python dashboard/app.py` (Biarkan menyala untuk monitoring).
2.  **Terminal 2 (Ingestion)**: `python kafka/producer_api.py` (Mengirim data ke Kafka).
3.  **Terminal 3 (Storage)**: `python kafka/consumer_to_hdfs.py` (Menyimpan stream ke HDFS).
4.  **Terminal 4 (Analytics)**: Jalankan Spark analysis (Langkah 8). Dashboard akan otomatis update grafiknya setelah Spark selesai.

---

## 🛠️ Troubleshooting

Jika Kafka topic belum muncul, jalankan ulang command create topic pada langkah 3.

Jika folder HDFS belum ada, jalankan ulang command `mkdir` pada langkah 4.

Jika hasil Spark tidak muncul di `/data/weather/hasil`, jalankan:

```bash
docker exec namenode hdfs dfs -chmod -R 777 /data/weather/hasil
```

Lalu jalankan ulang analisis Spark.

Jika Spark lokal Windows error `winutils.exe` atau gagal connect ke datanode HDFS, gunakan command Docker Spark pada langkah 8.

## 📸 Screenshot

### HDFS Web UI

![HDFS Web UI](docs/screenshot-hdfs.png)

### Kafka Consumer Output
<img width="1183" height="823" alt="Image" src="https://github.com/user-attachments/assets/2ec348f3-636a-43c7-ba07-f14f6ce653a5" />

![Kafka Output](docs/screenshot-kafka.png)

### Dashboard Berjalan
<img width="1600" height="965" alt="Image" src="https://github.com/user-attachments/assets/b654561a-2137-49f9-bc6d-1f76cade0124" />
<img width="1600" height="953" alt="Image" src="https://github.com/user-attachments/assets/60552f18-937e-42ed-afd5-a8905ed70c5f" />
<img width="1600" height="457" alt="Image" src="https://github.com/user-attachments/assets/d6733409-eb06-467d-a80c-0ca293bf659a" />

![Dashboard](docs/screenshot-dashboard.png)

---

## 💡 Tantangan & Solusi

| Tantangan | Solusi |
|-----------|--------|
| Izin tulis Spark ke HDFS (Mkdirs failed) | Menambahkan command `chmod -R 777` pada folder `/data/weather` di HDFS agar user Spark dalam container memiliki akses tulis. |
| Koneksi Spark Windows ke HDFS Docker sering *timeout* | Menggunakan Docker Spark Image (`spark:3.5.8-python3`) yang berada dalam network yang sama dengan Hadoop untuk performa yang lebih stabil. |
| Data RSS seringkali tercampur dengan berita umum | Implementasi *keyword filtering* (cuaca, hujan, banjir, dsb) pada producer untuk memastikan hanya berita relevan yang dikirim ke Kafka. |
| Port Dashboard (5000) sudah digunakan aplikasi lain | Memastikan tidak ada aplikasi Flask/Node.js lain yang berjalan di port 5000, atau mengubah port di `app.run(port=5001)`. |

---
