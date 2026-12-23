"""
Consumer: Kafka (weather-api + weather-rss) -> HDFS + salinan lokal untuk dashboard.

Alur:
  1. Membaca kedua topic dalam satu consumer group (`weatherpulse-hdfs-consumer`).
  2. Menampung event di buffer per jenis data (api / rss).
  3. Setiap FLUSH_SECONDS (atau saat buffer penuh) buffer ditulis ke HDFS sebagai
     file JSON Lines bernama timestamp: /data/weather/{api|rss}/YYYY-MM-DD_HH-MM-SS.json
  4. Setiap event juga memperbarui dashboard/data/live_api.json dan live_rss.json,
     sehingga dashboard hanya menampilkan data yang benar-benar lewat Kafka.

Penulisan ke HDFS memakai library `hdfs` (WebHDFS) secara langsung. NameNode
mengarahkan (redirect) upload ke DataNode memakai hostname internal Docker yang
tidak bisa di-resolve dari host, jadi alamat DataNode ditulis ulang ke
DATANODE_HOST (default: localhost:9864, port yang di-publish docker-compose).
Jika WebHDFS gagal, consumer jatuh kembali ke `docker cp` + `hdfs dfs -put`.
"""

import json
import os
import subprocess
import time
from collections import OrderedDict, defaultdict
from datetime import datetime
from urllib.parse import urlsplit, urlunsplit

import requests
from hdfs import InsecureClient
from kafka import KafkaConsumer


KAFKA_BROKER = os.getenv("KAFKA_BROKER", "localhost:9092")
TOPICS = ["weather-api", "weather-rss"]
GROUP_ID = "weatherpulse-hdfs-consumer"

HDFS_URL = os.getenv("HDFS_URL", "http://localhost:9870")
HDFS_USER = os.getenv("HDFS_USER", "root")
HDFS_BASE_PATH = "/data/weather"
DATANODE_HOST = os.getenv("DATANODE_HOST", "localhost:9864")

FLUSH_SECONDS = 120          # spesifikasi: simpan buffer setiap 2-5 menit
MAX_BUFFER_EVENTS = 50       # flush lebih awal jika buffer sudah besar

ROOT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DASHBOARD_DATA_DIR = os.path.join(ROOT_DIR, "dashboard", "data")
LIVE_API_FILE = os.path.join(DASHBOARD_DATA_DIR, "live_api.json")
LIVE_RSS_FILE = os.path.join(DASHBOARD_DATA_DIR, "live_rss.json")
LIVE_RSS_LIMIT = 30          # per jenis: 30 peringatan BMKG + 30 berita media
FALLBACK_TMP_DIR = os.path.join(ROOT_DIR, "tmp_hdfs_upload")


# ---------------------------------------------------------------------------
# HDFS writer
# ---------------------------------------------------------------------------
class DataNodeRedirectSession(requests.Session):
    """Session yang menulis ulang alamat DataNode (port 9864) ke DATANODE_HOST."""

    def request(self, method, url, *args, **kwargs):
        parts = urlsplit(url)
        if parts.port == 9864 and parts.netloc != DATANODE_HOST:
            url = urlunsplit(parts._replace(netloc=DATANODE_HOST))
        return super().request(method, url, *args, **kwargs)


class HdfsWriter:
    def __init__(self):
        self.client = InsecureClient(HDFS_URL, user=HDFS_USER, session=DataNodeRedirectSession())
        self.mode = "webhdfs"

    def ensure_dirs(self):
        for sub in ("api", "rss", "hasil"):
            path = f"{HDFS_BASE_PATH}/{sub}"
            try:
                self.client.makedirs(path)
            except Exception as exc:  # noqa: BLE001
                print(f"[hdfs] makedirs via WebHDFS gagal ({exc}); pakai docker exec")
                subprocess.run(["docker", "exec", "namenode", "hdfs", "dfs", "-mkdir", "-p", path], check=True)
        # Spark di container berjalan sebagai user lain, jadi folder hasil dibuka tulisnya.
        try:
            self.client.set_permission(f"{HDFS_BASE_PATH}/hasil", "777")
        except Exception:  # noqa: BLE001
            pass

    def write(self, hdfs_path, records):
        payload = "".join(json.dumps(r, ensure_ascii=False) + "\n" for r in records)
        if self.mode == "webhdfs":
            try:
                self.client.write(hdfs_path, data=payload, encoding="utf-8", overwrite=True)
                return "webhdfs"
            except Exception as exc:  # noqa: BLE001
                print(f"[hdfs] WebHDFS gagal ({exc}). Beralih ke docker cp + hdfs dfs -put.")
                self.mode = "docker"
        self._write_via_docker(hdfs_path, payload)
        return "docker"

    @staticmethod
    def _write_via_docker(hdfs_path, payload):
        os.makedirs(FALLBACK_TMP_DIR, exist_ok=True)
        filename = hdfs_path.strip("/").replace("/", "_")
        local_path = os.path.join(FALLBACK_TMP_DIR, filename)
        with open(local_path, "w", encoding="utf-8") as f:
            f.write(payload)
        container_path = f"/tmp/{filename}"
        subprocess.run(["docker", "cp", local_path, f"namenode:{container_path}"], check=True)
        subprocess.run(
            ["docker", "exec", "namenode", "hdfs", "dfs", "-put", "-f", container_path, hdfs_path],
            check=True,
        )
        os.remove(local_path)


# ---------------------------------------------------------------------------
# Salinan lokal untuk dashboard
# ---------------------------------------------------------------------------
def _atomic_write_json(path, data):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=2)
    os.replace(tmp, path)


def _load_json(path, default):
    try:
        with open(path, encoding="utf-8") as f:
            return json.load(f)
    except (OSError, json.JSONDecodeError):
        return default


class LiveSnapshot:
    """Menyimpan event terbaru per kota dan artikel terbaru untuk dashboard."""

    def __init__(self):
        self.cities = OrderedDict(
            (row.get("kode_kota"), row) for row in _load_json(LIVE_API_FILE, []) if isinstance(row, dict)
        )
        self.articles = [a for a in _load_json(LIVE_RSS_FILE, []) if isinstance(a, dict)]

    def add_api(self, event):
        # Data backfill (jam-jam lalu) tidak boleh menimpa pengukuran yang lebih baru.
        current = self.cities.get(event.get("kode_kota"))
        if current and (current.get("timestamp") or "") > (event.get("timestamp") or ""):
            return
        self.cities[event.get("kode_kota")] = event
        _atomic_write_json(LIVE_API_FILE, list(self.cities.values()))

    def add_rss(self, event):
        self.articles = [a for a in self.articles if a.get("url_hash") != event.get("url_hash")]
        self.articles.insert(0, event)
        self.articles.sort(key=lambda a: a.get("timestamp") or "", reverse=True)
        # Peringatan BMKG sangat sering; batasi per jenis supaya berita media tidak tergeser.
        alerts = [a for a in self.articles if a.get("source") == "BMKG"][:LIVE_RSS_LIMIT]
        media = [a for a in self.articles if a.get("source") != "BMKG"][:LIVE_RSS_LIMIT]
        self.articles = sorted(alerts + media, key=lambda a: a.get("timestamp") or "", reverse=True)
        _atomic_write_json(LIVE_RSS_FILE, self.articles)


# ---------------------------------------------------------------------------
# Main loop
# ---------------------------------------------------------------------------
_last_stamp = {"value": None, "seq": 0}


def unique_stamp():
    """Timestamp nama file; diberi akhiran _1, _2, ... jika flush terjadi di detik yang sama."""
    stamp = datetime.now().strftime("%Y-%m-%d_%H-%M-%S")
    if stamp == _last_stamp["value"]:
        _last_stamp["seq"] += 1
        return f"{stamp}_{_last_stamp['seq']}"
    _last_stamp.update(value=stamp, seq=0)
    return stamp


def flush_buffers(writer, buffers):
    stamp = unique_stamp()
    for data_type, records in buffers.items():
        if not records:
            continue
        hdfs_path = f"{HDFS_BASE_PATH}/{data_type}/{stamp}.json"
        via = writer.write(hdfs_path, records)
        print(f"[hdfs] {len(records):>3} record -> {hdfs_path} (via {via})")
        records.clear()


def main():
    writer = HdfsWriter()
    writer.ensure_dirs()
    snapshot = LiveSnapshot()

    consumer = KafkaConsumer(
        *TOPICS,
        bootstrap_servers=KAFKA_BROKER,
        group_id=GROUP_ID,
        auto_offset_reset="earliest",
        enable_auto_commit=False,   # offset di-commit setelah data aman di HDFS
        value_deserializer=lambda raw: json.loads(raw.decode("utf-8")),
        consumer_timeout_ms=1000,   # supaya flush berbasis waktu tetap jalan saat topic sepi
    )

    buffers = defaultdict(list)
    last_flush = time.time()
    print(f"Consumer '{GROUP_ID}' membaca {', '.join(TOPICS)} dari {KAFKA_BROKER}")

    try:
        while True:
            for message in consumer:
                event = dict(message.value)
                event["ingested_at"] = datetime.now().isoformat(timespec="seconds")
                if message.topic == "weather-api":
                    event["data_type"] = "api"
                    snapshot.add_api(event)
                    print(f"[api] {event.get('kode_kota')} {event.get('temperature')}°C "
                          f"hum {event.get('humidity')}% wind {event.get('wind_speed')} km/h")
                else:
                    event["data_type"] = "rss"
                    snapshot.add_rss(event)
                    print(f"[rss] {event.get('source')}: {event.get('title', '')[:70]}")
                buffers[event["data_type"]].append(event)

                if sum(map(len, buffers.values())) >= MAX_BUFFER_EVENTS:
                    break

            buffered = sum(map(len, buffers.values()))
            if buffered and (buffered >= MAX_BUFFER_EVENTS or time.time() - last_flush >= FLUSH_SECONDS):
                flush_buffers(writer, buffers)
                consumer.commit()
                last_flush = time.time()
    except KeyboardInterrupt:
        print("Menghentikan consumer, menyimpan sisa buffer...")
        flush_buffers(writer, buffers)
        consumer.commit()
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
