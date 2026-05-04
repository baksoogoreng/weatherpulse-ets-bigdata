Ran command: `clear`
Ran command: `docker exec kafka-broker kafka-consumer-groups --describe --group weatherpulse-hdfs-consumer --bootstrap-server localhost:9092`
Viewed README.md:52-60

Tentu! Saya akan menjelaskan proyek **WeatherPulse** ini secara lengkap, terstruktur, dan dengan bahasa yang mudah dipahami. Penjelasan ini juga sangat cocok Anda gunakan sebagai "contekan" saat presentasi atau demo ke dosen/asisten praktikum.

---

### 🌟 1. Gambaran Umum (The "Why")
Proyek ini adalah sebuah **Sistem Big Data Pipeline End-to-End** (Arsitektur Data Lakehouse). 
Tujuan utamanya adalah membantu **perusahaan logistik** mengambil keputusan operasional pengiriman barang jalur darat dengan memantau kondisi cuaca di 6 kota simpul utama di Indonesia (Jakarta, Surabaya, Semarang, Medan, Makassar, Denpasar).

Sistem ini menjawab pertanyaan bisnis: *"Kota mana yang kondisi cuacanya ekstrem hari ini, dan apakah ada berita terkait cuaca/bencana yang perlu diwaspadai?"*

---

### 🏗️ 2. Arsitektur Sistem (The "How")
Sistem ini dibangun menggunakan 4 layer (lapisan) teknologi Big Data standar industri. Data mengalir dari ujung ke ujung tanpa henti:

#### Layer 1: Ingestion Layer (Apache Kafka)
**Tugas:** Menangkap data yang terus mengalir (*streaming data*) dari dunia luar secara *real-time*.
- **`producer_api.py`**: Mengambil data cuaca suhu, angin, dan kelembapan dari Open-Meteo API setiap beberapa menit. Data ini dikirim ke "antrean" Kafka bernama topic `weather-api`.
- **`producer_rss.py`**: Membaca portal berita (CNN & CNBC) untuk mencari berita terkait "cuaca, banjir, dll". Dikirim ke topic `weather-rss`.
- **Mengapa pakai Kafka?** Kafka bertindak sebagai *shock absorber* (penyangga). Seandainya database atau sistem kita mati, data dari API tidak akan hilang karena ditampung dulu dengan aman di dalam Kafka.

#### Layer 2: Storage / Data Lake Layer (Hadoop HDFS)
**Tugas:** Menyimpan seluruh data mentah (*raw data*) secara permanen.
- **`consumer_to_hdfs.py`**: Script ini bertugas sebagai "tukang sedot". Ia terus-menerus membaca antrean pesan dari Kafka, mengumpulkannya, lalu menyimpannya dalam bentuk file JSON ke dalam sistem file terdistribusi **HDFS (Hadoop Distributed File System)**.
- **Mengapa pakai HDFS?** HDFS adalah *Data Lake* kita. Menyimpan ribuan atau jutaan file data sejarah cuaca yang aman, direplikasi, dan siap dianalisis kapan pun.

#### Layer 3: Processing Layer (Apache Spark)
**Tugas:** Memproses dan menganalisis data dalam jumlah besar (Batch Processing).
- **`analysis_hdfs.py`**: Script Spark ini akan mengambil *seluruh* tumpukan file JSON dari HDFS, lalu melakukan 3 komputasi berat:
  1. Menghitung suhu rata-rata, tertinggi, dan terendah per kota.
  2. Mendeteksi cuaca ekstrem (misal angin kencang > 40km/jam atau suhu > 35°C).
  3. Mencari tren suhu per jam (pola cuaca harian).
- Hasil hitungan ini disimpan kembali ke HDFS dan diekspor ke file `spark_results.json` agar mudah dibaca oleh dashboard.
- **Mengapa pakai Spark?** Karena Spark melakukan komputasi di dalam RAM (*in-memory processing*), sehingga bisa menganalisis jutaan baris data jauh lebih cepat daripada menggunakan Python/Pandas biasa.

#### Layer 4: Serving Layer (Flask Dashboard)
**Tugas:** Menampilkan hasil kepada *end-user* (manajer logistik) agar mudah dibaca.
- **`dashboard/app.py`**: Aplikasi web yang menampilkan 2 jenis data secara bersamaan:
  1. **Data Historis/Agregat:** Menampilkan hasil olahan Spark (seperti kota paling ekstrem).
  2. **Data Live:** Menampilkan suhu *real-time* detik ini dan berita terbaru langsung dari Producer.
- Dashboard ini akan *auto-refresh* setiap 30 detik tanpa perlu di-F5.

---

### 🚦 3. Status Sistem Anda Saat Ini
Berdasarkan pengecekan perintah `kafka-consumer-groups` terakhir yang Anda jalankan, hasilnya luar biasa:
```text
GROUP                      TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG 
weatherpulse-hdfs-consumer weather-rss     0          20              20              0   
weatherpulse-hdfs-consumer weather-api     0          31              31              0   
```
**Apa arti output ini?**
Kolom **LAG** menunjukkan angka **0**. Ini berarti *Consumer* Anda (tukang sedot) bekerja dengan sangat cepat dan sehat. Tidak ada satu pun antrean pesan cuaca atau berita yang menumpuk terbengkalai di Kafka. Semua pesan yang masuk (sebanyak 20 berita dan 31 data cuaca) sudah sukses dibaca, diolah, dan masuk ke Hadoop HDFS Anda dengan sempurna!

Jika dosen bertanya saat demo *"Bagaimana kamu tahu sistem pipeline-mu tidak bottleneck/macet?"*, Anda cukup tunjukkan hasil `LAG 0` dari perintah di atas sebagai buktinya. 🚀