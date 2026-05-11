# Checklist Persiapan Demo ETS Big Data & Lakehouse

Dokumen ini berisi daftar tugas (checklist) persiapan demo berdasarkan file `ets-big-data-system.md` beserta panduan cara mengecek dan memverifikasi tiap itemnya. Beri tanda `[x]` pada `[ ]` jika tugas sudah selesai.

## 🟢 KAFKA (Ingestion Layer)

- [x] **`docker compose` (Kafka) berjalan — `kafka-broker` aktif**
  - *Penjelasan:* Memastikan environment Kafka sudah berjalan via Docker.
  - *Cara cek:* Jalankan `docker ps`. Pastikan container `kafka-broker` dan `zookeeper` berstatus `Up`.
- [x] **`kafka-topics.sh --list` menampilkan 2 topic `[tema]-api` dan `[tema]-rss`**
  - *Penjelasan:* Topic Kafka untuk aliran data API real-time dan RSS feed sudah berhasil dibuat. Dalam kasus proyek WeatherPulse, pastikan topic `weather-api` dan `weather-rss` muncul.
  - *Cara cek:* Jalankan perintah `docker exec kafka-broker kafka-topics --list --bootstrap-server localhost:9092`.
- [x] **`producer_api.py` berjalan dan output event terlihat di terminal**
  - *Penjelasan:* Script producer untuk menarik data dari Open-Meteo API berjalan normal secara berkala.
  - *Cara cek:* Jalankan `python kafka/producer_api.py` dan perhatikan log di terminal; pastikan ada pesan pengiriman sukses atau `Cycle completed`.
- [x] **`producer_rss.py` berjalan dan output artikel terlihat di terminal**
  - *Penjelasan:* Script producer untuk menarik data berita RSS berjalan normal tanpa error.
  - *Cara cek:* Jalankan `python kafka/producer_rss.py` dan perhatikan apakah artikel baru ter-*fetch* dan terkirim.
- [x] **`consumer_to_hdfs.py` berjalan**
  - *Penjelasan:* Consumer berhasil membaca pesan dari kedua topic Kafka tersebut dan siap memproses/menyimpannya.
  - *Cara cek:* Jalankan `python kafka/consumer_to_hdfs.py` lalu lihat log di terminal untuk memastikan tidak ada error koneksi Kafka.
- [x] **`kafka-consumer-groups.sh --describe` menampilkan consumer group**
  - *Penjelasan:* Memastikan consumer telah terdaftar dengan benar di Kafka dan tidak ada penumpukan lag (keterlambatan pesan yang belum terbaca).
  - *Cara cek:* Jalankan `docker exec kafka-broker kafka-consumer-groups --bootstrap-server localhost:9092 --describe --group <nama_group_anda>`.

## 🔵 HDFS (Storage Layer)

- [x] **`docker compose` (Hadoop) berjalan — 4 container aktif**
  - *Penjelasan:* Environment Hadoop (NameNode, DataNode, dll.) sudah running.
  - *Cara cek:* Jalankan `docker ps`. Pastikan container `namenode` dan `datanode` berstatus `Up`.
- [x] **`hdfs dfs -ls /data/[tema]/api/` menampilkan file JSON**
  - *Penjelasan:* Memastikan consumer berhasil menyimpan data mentah API ke dalam sistem HDFS di direktori yang diminta.
  - *Cara cek:* Jalankan `docker exec namenode hdfs dfs -ls /data/weather/api/`. Harusnya ada banyak file berekstensi `.json` berbasis timestamp.
- [x] **`hdfs dfs -ls /data/[tema]/rss/` menampilkan file JSON**
  - *Penjelasan:* Memastikan consumer berhasil menyimpan data mentah berita (RSS) ke direktori HDFS yang sesuai.
  - *Cara cek:* Jalankan `docker exec namenode hdfs dfs -ls /data/weather/rss/`.
- [ ] **Screenshot HDFS Web UI (`localhost:9870`) ada di README**
  - *Penjelasan:* Bukti visual/dokumentasi bahwa direktori HDFS terbentuk dengan benar untuk dicantumkan ke dalam dokumentasi kelompok.
  - *Cara cek:* Akses `http://localhost:9870` di web browser, klik menu *Utilities* > *Browse the file system*. Ambil *screenshot* dan pastikan diletakkan dalam file `README.md`.

## 🟡 SPARK (Processing Layer)

- [x] **Analisis 1 berjalan tanpa error dari HDFS**
  - *Penjelasan:* Spark berhasil menganalisis data (seperti rata-rata suhu kota) dengan cara membaca file di HDFS secara langsung, bukan dari sistem lokal.
  - *Cara cek:* Jalankan notebook `analysis.ipynb` atau script Python Spark. Pastikan alamat pembacaan data menggunakan prefix `hdfs://namenode:8020/`.
- [x] **Analisis 2 berjalan (Spark SQL)**
  - *Penjelasan:* Mengonfirmasi bahwa salah satu dari tiga analisis diimplementasikan menggunakan perintah Spark SQL.
  - *Cara cek:* Lihat kode analisis, cari blok kode yang menggunakan fungsi seperti `spark.sql("SELECT ...")` atau setara.
- [x] **Analisis 3 berjalan**
  - *Penjelasan:* Semua 3 analisis minimum (sesuai modul instruksi topik yang dipilih) dikerjakan dan berhasil.
- [x] **`hdfs dfs -ls /data/[tema]/hasil/` menampilkan output Spark**
  - *Penjelasan:* Pekerjaan (job) Spark di atas berhasil menuliskan *dataframe* hasil perhitungannya kembali ke HDFS.
  - *Cara cek:* Jalankan perintah `docker exec namenode hdfs dfs -ls /data/weather/hasil/` dan pastikan ada file atau folder output Spark.
- [x] **`dashboard/data/spark_results.json` ada**
  - *Penjelasan:* Hasil agregasi dari Spark sudah diekstrak ke dalam format JSON lokal agar dashboard (Flask) bisa membacanya tanpa koneksi langsung ke Spark.
  - *Cara cek:* Buka direktori `dashboard/data/` dan pastikan file JSON hasil analisis Spark tersebut ada dan berformat valid.

## 🔴 DASHBOARD (Serving Layer)

- [x] **`python dashboard/app.py` berjalan**
  - *Penjelasan:* Backend dashboard berbasis Flask berjalan lancar tanpa terhenti (crash).
  - *Cara cek:* Jalankan `python dashboard/app.py` (dalam *virtual environment* jika ada).
- [x] **`localhost:5000` bisa dibuka di browser**
  - *Penjelasan:* Web app dashboard bisa diakses dengan normal melalui peramban.
  - *Cara cek:* Buka browser, kunjungi URL `http://localhost:5000`.
- [x] **Panel data Spark menampilkan data nyata (bukan placeholder)**
  - *Penjelasan:* Visualisasi (seperti tabel ranking atau chart) ditarik berdasarkan data file `spark_results.json`.
  - *Cara cek:* Lakukan inspeksi nilai-nilai di dashboard dan cocokkan nilainya dengan file JSON tersebut.
- [x] **Panel data live menampilkan event terbaru**
  - *Penjelasan:* Suhu dan kondisi cuaca termutakhir harus bisa diperbarui terus-menerus mengikuti proses consumer dan producer API.
  - *Cara cek:* Pantau angka suhu real-time di UI, pastikan sinkron dengan data Kafka terbaru (`live_api.json`).
- [x] **Panel berita menampilkan artikel terbaru**
  - *Penjelasan:* Area umpan berita di dashboard menarik list judul dan tautan berita yang ter-*update* dari file JSON RSS live.
  - *Cara cek:* Pastikan sumber beritanya benar sesuai konfigurasi (seperti Tempo, Kompas, dll).
- [x] **Auto-refresh terbukti berjalan**
  - *Penjelasan:* Halaman atau antarmuka aplikasi dashboard harus memperbarui datanya setiap X detik secara otomatis lewat skrip (seperti AJAX Javascript), bukan dengan me-refresh (F5) seluruh tab.
  - *Cara cek:* Biarkan halaman web terbuka dan pantau waktu atau nilai datanya.

## 🟣 REPOSITORY & SUBMISSION (Persiapan Akhir)

- [ ] **GitHub repo public**
  - *Penjelasan:* Pastikan *repository* tidak dalam kondisi private agar dosen penguji bisa memeriksa kodenya.
  - *Cara cek:* Buka tab mode Samaran (*Incognito/Private Window*) di peramban dan tempelkan link repo Anda. Jika halaman masih terlihat berarti sudah *public*.
- [ ] **Semua file kode ada (tidak ada file yang "lupa di-push")**
  - *Penjelasan:* Semua perubahan (*commits*) ada di server utama GitHub.
  - *Cara cek:* Ketik perintah `git status` dan pastikan menunjukkan pesan *working tree clean*. Periksa *tree* folder Anda di GitHub.
- [ ] **`README.md` berisi nama anggota + kontribusi + cara menjalankan + screenshot**
  - *Penjelasan:* Bukti bahwa manajemen dokumentasi kelompok telah diselesaikan.
  - *Cara cek:* Tinjau ulang dokumen `README.md` menggunakan pratinjau markdown.
- [ ] **Link repository sudah dikirim ke LMS sebelum deadline**
  - *Penjelasan:* Semua tugas selesai; URL akhir sudah diserahkan di myITS Classroom atau platform LMS terkait.
