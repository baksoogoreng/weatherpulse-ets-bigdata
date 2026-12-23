<div align="center">

# WeatherPulse

**Monitor cuaca 6 kota simpul logistik Indonesia untuk keputusan pengiriman jalur darat.**

Data cuaca dan peringatan BMKG masuk lewat Kafka, disimpan di HDFS, diolah Spark,
lalu ditampilkan di dashboard yang menjawab dua hal: kota mana yang paling ekstrem, dan jam berapa paling aman untuk mengirim.

![Python](https://img.shields.io/badge/Python-3.10+-3776AB?logo=python&logoColor=white)
![Kafka](https://img.shields.io/badge/Kafka-7.4-231F20?logo=apachekafka&logoColor=white)
![HDFS](https://img.shields.io/badge/HDFS-3.2-66CCFF?logo=apachehadoop&logoColor=black)
![Spark](https://img.shields.io/badge/Spark-3.5_SQL_+_MLlib-E25A1C?logo=apachespark&logoColor=white)
![Flask](https://img.shields.io/badge/Flask-3.1-000000?logo=flask&logoColor=white)

<img src="docs/dashboard-light.png" alt="Dashboard WeatherPulse" width="880">

</div>

## Hasil

Uji coba 23 Desember 2026 dengan data cuaca 20–23 Desember (560 pengukuran, 6 kota):

| Pertanyaan | Jawaban |
|---|---|
| Kota paling ekstrem | **Surabaya**, 58 dari 94 pengukuran (61,7%) lembapnya di atas 90% |
| Jam paling aman untuk mengirim | **10.00**, lalu 12.00 dan 11.00 |
| Pola suhu harian | Paling panas pukul 13.00 (29,8°C), paling dingin pukul 05.00 (26,0°C) |
| Status rute saat itu | Tunda ke Denpasar, Makassar, Surabaya. Waspada di Jakarta dan Semarang. Aman ke Medan |
| Prakiraan suhu (MLlib) | Regresi linear, R² 0,84, rata-rata meleset 0,64°C |

## Topik

Kelompok kami mengambil **Topik 2: WeatherPulse**. Kliennya perusahaan logistik yang perlu tahu apakah
pengiriman darat aman berdasarkan cuaca di kota yang dilewati. Kota yang dipantau adalah Jakarta, Surabaya,
Semarang, Medan, Makassar, dan Denpasar.

Kami memilih topik ini karena data cuaca terus berubah, gratis dari API publik, dan pengaruhnya ke operasional
logistik mudah dilihat: hujan lebat atau angin kencang berarti truk tertahan dan jadwal mundur.

Suatu pengukuran dianggap **ekstrem** kalau angin > 40 km/j, kelembapan > 90%, atau suhu > 35°C.

## Arsitektur

```mermaid
flowchart LR
    OM["Open-Meteo<br/>tiap 10 menit"] --> PA[producer_api.py] --> TA[["weather-api"]]
    RSS["BMKG, Tempo, CNN<br/>tiap 5 menit"] --> PR[producer_rss.py] --> TR[["weather-rss"]]
    TA & TR --> C[consumer_to_hdfs.py]
    C --> H[("HDFS<br/>/data/weather/api<br/>/data/weather/rss")]
    C --> L["live_api.json<br/>live_rss.json"]
    H --> S["Spark<br/>analysis_hdfs.py"]
    S --> HR[("HDFS<br/>/data/weather/hasil")]
    S --> R["spark_results.json"]
    L & R --> D["Dashboard Flask"]
```

| Komponen | Isi |
|---|---|
| `producer_api.py` | Mengambil suhu, kelembapan, angin, dan kode cuaca 6 kota dari Open-Meteo. Key Kafka = kode kota (`JKT`, `SBY`, ...) |
| `producer_rss.py` | Mengambil peringatan dini BMKG dan berita cuaca dari Tempo dan CNN Indonesia. Key = hash URL, artikel yang sudah dikirim tidak dikirim lagi walaupun producer di-restart |
| `consumer_to_hdfs.py` | Membaca kedua topic, menyimpan ke HDFS tiap 2 menit sebagai file JSON bernama timestamp, dan memperbarui data live untuk dashboard. Menulis langsung lewat WebHDFS |
| `analysis_hdfs.py` | Membaca semua data dari HDFS, menjalankan analisis, menyimpan hasil ke HDFS dan `spark_results.json` |
| `dashboard/app.py` | Menampilkan data live dan hasil Spark, diperbarui otomatis tiap 30 detik |
| `backfill_api.py` | Opsional. Mengirim data per jam beberapa hari terakhir lewat Kafka, supaya tren per jam sudah terisi saat demo |

Kenapa memakai ketiga teknologi ini:

| Teknologi | Alasan |
|---|---|
| Kafka | Menampung data dari producer. Kalau consumer atau HDFS sedang mati, data tetap tersimpan di Kafka dan dibaca lagi saat consumer menyala |
| HDFS | Tempat semua data mentah disimpan, jadi Spark selalu membaca dari satu sumber yang sama |
| Spark | Membaca seluruh file di HDFS sekaligus dan mengolahnya di memori, sehingga tetap cepat walaupun datanya terus bertambah |

## Analisis Spark

| | Analisis | Cara | Hasil |
|---|---|---|---|
| 1 | Perbandingan suhu antar kota | DataFrame API | Rata-rata, maks, min, rentang suhu per kota |
| 2 | Deteksi kondisi ekstrem | Spark SQL | Jumlah dan persentase kejadian per kota, beserta penyebabnya |
| 3 | Tren suhu per jam | Spark SQL | Suhu, persentase hujan, dan kejadian ekstrem untuk tiap jam |
| 4 | Jam pengiriman dan status kota | Spark SQL | Skor risiko per jam dan status terakhir tiap kota (aman, waspada, ekstrem) |
| + | Prakiraan suhu | MLlib | Regresi linear dari jam, kelembapan, dan angin |

Skor risiko per jam dihitung dari persentase kejadian ekstrem, persentase hujan, dan suhu di atas 32°C.
Makin kecil skornya, makin aman jam itu untuk berangkat. Data duplikat dibuang dulu sebelum dihitung.

Setiap analisis juga menghasilkan kesimpulan tertulis, misalnya:

> Surabaya paling ekstrem: 58 dari 94 pengukuran (61.7%) melewati ambang, terutama karena kelembapan tinggi.

Kesimpulan ini dicetak di terminal dan ditampilkan di bawah panel masing-masing di dashboard.

## Screenshot

| HDFS Web UI | Output Kafka consumer |
|---|---|
| ![HDFS Web UI](docs/screenshot-hdfs.png) | <img alt="Output Kafka consumer" src="https://github.com/user-attachments/assets/2ec348f3-636a-43c7-ba07-f14f6ce653a5" /> |

Dashboard dalam mode gelap:

<img src="docs/dashboard-dark.png" alt="Dashboard mode gelap" width="880">

## Cara menjalankan

Yang perlu disiapkan: Docker Desktop, Python 3.10+, dan koneksi internet.

**1. Install dependensi**

```bash
git clone https://github.com/baksoogoreng/weatherpulse-ets-bigdata
cd weatherpulse-ets-bigdata
python3 -m venv venv
source venv/bin/activate          # Windows: venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

**2. Nyalakan Kafka dan Hadoop**

```bash
docker compose -f docker-compose-kafka.yml -p weather-kafka up -d
docker compose -f docker-compose-hadoop.yml -p weather-hadoop up -d
```

Tunggu sekitar 30 detik, lalu buat topic:

```bash
docker exec kafka-broker kafka-topics --create --if-not-exists --topic weather-api --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
docker exec kafka-broker kafka-topics --create --if-not-exists --topic weather-rss --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
```

**3. Jalankan pipeline** di tiga terminal terpisah:

```bash
python kafka/consumer_to_hdfs.py
python kafka/producer_api.py
python kafka/producer_rss.py
```

Kalau ingin tren per jam langsung terisi, jalankan juga `python kafka/backfill_api.py --days 3`.

**4. Jalankan Spark.** Build image-nya sekali saja, karena MLlib butuh numpy yang tidak ada di image resmi:

```bash
docker build -t weatherpulse-spark spark/
docker run --rm --network weatherpulse-net -v "$PWD:/app" -w /app weatherpulse-spark \
  /opt/spark/bin/spark-submit spark/analysis_hdfs.py --once
```

Di Windows PowerShell, ganti `"$PWD:/app"` dengan `"${PWD}:/app"` dan `\` dengan `` ` ``.
Tanpa `--once`, Spark akan mengulang analisis tiap 2 menit.

**5. Buka dashboard**

```bash
python dashboard/app.py
```

Buka http://localhost:5000. Di Mac, port 5000 biasanya dipakai AirPlay, jadi jalankan
`PORT=5050 python dashboard/app.py` dan buka http://localhost:5050.

<details>
<summary><b>Perintah untuk mengecek tiap tahap</b></summary>

```bash
# isi topic
docker exec kafka-broker kafka-console-consumer --topic weather-api --bootstrap-server localhost:9092 --from-beginning --max-messages 6

# consumer group dan LAG
docker exec kafka-broker kafka-consumer-groups --bootstrap-server localhost:9092 --describe --group weatherpulse-hdfs-consumer

# file di HDFS
docker exec namenode hdfs dfs -ls -R /data/weather

# hasil Spark
docker exec namenode hdfs dfs -cat '/data/weather/hasil/extreme_by_city/*.json'
```

Pada output `--describe`, kolom `LAG` menunjukkan jumlah event yang belum diproses consumer. Angka 0 berarti
semua event sudah tersimpan ke HDFS. Selama event masih di buffer (paling lama 2 menit), LAG bisa lebih dari 0
dan akan kembali 0 setelah buffer disimpan.

HDFS Web UI ada di http://localhost:9870.

Untuk mematikan semuanya:

```bash
docker compose -f docker-compose-kafka.yml -p weather-kafka down
docker compose -f docker-compose-hadoop.yml -p weather-hadoop down
```

</details>

## Struktur folder

```text
├── docker-compose-kafka.yml
├── docker-compose-hadoop.yml
├── hadoop.env
├── kafka/
│   ├── producer_api.py
│   ├── producer_rss.py
│   ├── backfill_api.py
│   └── consumer_to_hdfs.py
├── spark/
│   ├── Dockerfile
│   ├── analysis_hdfs.py      # analisis utama, membaca dari HDFS
│   ├── analysis.py           # versi lama, membaca file lokal
│   └── analysis.ipynb
├── dashboard/
│   ├── app.py
│   ├── templates/index.html
│   └── static/               # style.css, app.js
└── docs/                     # screenshot
```

## Tantangan

| Masalah | Solusi |
|---|---|
| Spark di Windows gagal membaca HDFS di Docker | Spark dijalankan di container yang satu network dengan Hadoop |
| Consumer di laptop tidak bisa menulis ke HDFS lewat WebHDFS, karena NameNode mengarahkan upload ke alamat internal DataNode | Port DataNode dibuka dan alamatnya diarahkan ke `localhost:9864` |
| Spark gagal menulis ke `/data/weather/hasil` | Izin folder dibuka oleh consumer, dan Spark berjalan sebagai user HDFS yang sama |
| Feed RSS dari soal tidak bisa diakses (Tempo 403, Kompas 404) | Diganti gabungan BMKG, Tempo nasional, dan CNN Indonesia, dengan filter kata kunci cuaca |
| Grafik tren per jam masih kosong di awal demo | Ditambah `backfill_api.py` yang mengirim data per jam lewat Kafka |
| Container Spark memakai zona waktu UTC, sehingga jam di laporan mundur 7 jam | Waktu laporan dihitung dalam WIB |

<details>
<summary><b>Perbaikan setelah demo ETS</b></summary>

| Sebelumnya | Sekarang |
|---|---|
| Analisis belum memakai Spark SQL | Analisis 2, 3, dan 4 memakai Spark SQL |
| Belum ada kesimpulan untuk tiap analisis | Kesimpulan dibuat otomatis dan tampil di dashboard |
| Pertanyaan soal waktu pengiriman belum dijawab | Ada skor risiko per jam dan rekomendasi jam |
| Data cuaca terkini berisi semua baris, bukan data terakhir per kota | Diambil pengukuran terakhir tiap kota |
| Data duplikat ikut dihitung | Duplikat dibuang |
| Dua flush dalam detik yang sama saling menimpa file di HDFS. Saat diuji, dari 564 event hanya 260 yang tersimpan | Nama file dibuat unik, offset Kafka baru di-commit setelah data tersimpan |
| Consumer menulis lewat `docker cp` | Menulis langsung lewat library `hdfs` |
| Network di perintah Spark salah nama | Network diberi nama tetap `weatherpulse-net` |
| Producer memantau 11 kota | 6 kota sesuai soal, kota lain bisa diaktifkan dengan `EXTRA_CITIES=1` |
| Belum ada MLlib | Ada regresi linear untuk prakiraan suhu |
| Dashboard campur bahasa Inggris dan Indonesia, judul berita bisa menyisipkan HTML | Tampilan baru, teks aman, mendukung mode gelap dan layar HP |

</details>

## Keterbatasan

- Cuaca diukur per kota, sedangkan kondisi di jalan antarkota bisa berbeda.
- Hampir semua kejadian ekstrem disebabkan kelembapan > 90%, karena kota pesisir memang lembap di musim hujan.
  Untuk truk, hujan lebat dan angin lebih berpengaruh, tapi ambangnya kami ikuti dari soal.
- "Hujan" diambil dari kode cuaca, yang juga menghitung gerimis ringan. Curah hujan dalam mm belum dipakai.
- Bobot skor risiko kami tentukan sendiri, belum dicocokkan dengan data keterlambatan pengiriman.
- HDFS dan Kafka masing-masing hanya satu node.

Rencana berikutnya: memakai data curah hujan dan hembusan angin, menilai risiko per rute (misalnya
Jakarta–Semarang–Surabaya), dan menghubungkan peringatan BMKG dengan status kota.

## Tim

Kelompok 1, ETS Big Data 2026, Departemen Teknologi Informasi ITS.

| Nama | NIM | Kontribusi |
|---|---|---|
| Tasya Aulia Darmawan | 5027241009 | Setup Docker (Hadoop dan Kafka), Kafka topic, konfigurasi HDFS, troubleshooting |
| Rayhan Agnan Kusuma | 5027241102 | `producer_api.py`, integrasi Open-Meteo |
| Az Zahra Tasya Adelia | 5027241087 | `producer_rss.py` dan `consumer_to_hdfs.py` |
| Dimas Satya Andhika | 5027241032 | Analisis Spark dan kesimpulannya |
| Raya Ahmad Syarif | 5027241041 | Dashboard Flask |
