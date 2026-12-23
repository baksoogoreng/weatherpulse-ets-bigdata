"""
Producer RSS: berita cuaca -> Kafka topic `weather-rss`.

- Menggabungkan beberapa sumber sekaligus:
    * BMKG nowcast: peringatan dini cuaca resmi (tanpa filter, semuanya relevan)
    * Tempo tag cuaca (feed dari spesifikasi; saat ini sering 403, tetap dicoba)
    * Tempo nasional dan CNN Indonesia, disaring dengan kata kunci cuaca
  Feed Kompas dari spesifikasi sudah 404, jadi tidak dipakai lagi.
- Jika semua sumber utama kosong, dipakai CNBC Indonesia sebagai cadangan.
- Key Kafka = hash URL artikel (16 karakter SHA-256).
- Duplikat dicegah dengan menyimpan hash yang sudah terkirim ke file
  (`kafka/.rss_sent_hashes.json`), sehingga tetap aman walau producer di-restart.
- Setiap event memiliki field `timestamp` (ISO 8601) agar strukturnya konsisten dengan topic API.
"""

import hashlib
import html
import json
import os
import re
import time
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime

import feedparser
import requests
from kafka import KafkaProducer


KAFKA_BROKER = os.getenv("KAFKA_BROKER", "localhost:9092")
TOPIC_NAME = "weather-rss"
POLL_SECONDS = int(os.getenv("RSS_POLL_SECONDS", "300"))   # spesifikasi: setiap 5 menit

# (nama sumber, url, wajib filter kata kunci?)
FEEDS = [
    ("BMKG", "https://www.bmkg.go.id/alerts/nowcast/id", False),
    ("Tempo", "https://rss.tempo.co/tag/cuaca", False),
    ("Tempo", "https://rss.tempo.co/nasional", True),
    ("CNN Indonesia", "https://www.cnnindonesia.com/nasional/rss", True),
]
BACKUP_FEEDS = [
    ("CNBC Indonesia", "https://www.cnbcindonesia.com/news/rss", True),
]
USER_AGENT = "Mozilla/5.0 (compatible; WeatherPulse-RSS/1.0; ETS Big Data)"

KEYWORDS = [
    "cuaca", "hujan", "banjir", "angin", "badai", "bmkg", "suhu", "iklim",
    "kemarau", "panas", "petir", "gelombang", "rob", "longsor", "kabut",
    "la nina", "el nino", "siklon", "puting beliung",
]

SENT_HASHES_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), ".rss_sent_hashes.json")
MAX_REMEMBERED_HASHES = 5000


def make_url_hash(url):
    return hashlib.sha256(url.encode("utf-8")).hexdigest()[:16]


def clean_text(raw):
    text = re.sub(r"<[^>]+>", " ", raw or "")
    return re.sub(r"\s+", " ", html.unescape(text)).strip()


def first_image(entry):
    for media in entry.get("media_content", []) + entry.get("media_thumbnail", []):
        if media.get("url"):
            return media["url"]
    for link in entry.get("links", []):
        if link.get("type", "").startswith("image/"):
            return link.get("href")
    match = re.search(r'<img[^>]+src=["\']([^"\']+)["\']', entry.get("summary", ""), re.I)
    return match.group(1) if match else None


def published_iso(entry):
    raw = entry.get("published") or entry.get("updated")
    if not raw:
        return None
    try:
        dt = parsedate_to_datetime(raw)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone().isoformat(timespec="seconds")
    except (TypeError, ValueError):
        return None


def fetch_feed(source, url, needs_filter):
    try:
        response = requests.get(url, headers={"User-Agent": USER_AGENT}, timeout=15)
    except requests.RequestException as exc:
        print(f"[{source}] gagal diakses: {exc}")
        return []
    if response.status_code != 200:
        print(f"[{source}] status {response.status_code}")
        return []

    feed = feedparser.parse(response.content)
    now = datetime.now().astimezone().isoformat(timespec="seconds")
    results = []
    for entry in feed.entries:
        link = entry.get("link", "")
        title = clean_text(entry.get("title", ""))
        summary = clean_text(entry.get("summary", ""))
        if not link or not title:
            continue
        if needs_filter and not any(k in f"{title} {summary}".lower() for k in KEYWORDS):
            continue
        published = published_iso(entry)
        results.append({
            "url_hash": make_url_hash(link),
            "source": source,
            "title": title,
            "url": link,
            "summary": summary[:400],
            "image": first_image(entry),
            "published_at": published,
            "fetched_at": now,
            "timestamp": published or now,
        })
    print(f"[{source}] {len(feed.entries)} entri, {len(results)} relevan")
    return results


def load_sent_hashes():
    try:
        with open(SENT_HASHES_FILE, encoding="utf-8") as f:
            return list(json.load(f))
    except (OSError, json.JSONDecodeError):
        return []


def save_sent_hashes(hashes):
    with open(SENT_HASHES_FILE, "w", encoding="utf-8") as f:
        json.dump(hashes[-MAX_REMEMBERED_HASHES:], f)


def collect_articles():
    """Gabungkan semua sumber utama; pakai cadangan hanya jika semuanya kosong."""
    articles = [a for feed in FEEDS for a in fetch_feed(*feed)]
    if not articles:
        print("Semua sumber utama kosong, memakai feed cadangan...")
        articles = [a for feed in BACKUP_FEEDS for a in fetch_feed(*feed)]
    return articles


def main():
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BROKER,
        key_serializer=lambda key: key.encode("utf-8"),
        value_serializer=lambda value: json.dumps(value, ensure_ascii=False).encode("utf-8"),
        acks="all",
        enable_idempotence=True,
    )

    sent_order = load_sent_hashes()
    sent = set(sent_order)
    print(f"Producer RSS siap. {len(sent)} artikel sudah pernah dikirim sebelumnya.")

    while True:
        new_count = 0
        for item in collect_articles():
            if item["url_hash"] in sent:
                continue
            producer.send(TOPIC_NAME, key=item["url_hash"], value=item)
            sent.add(item["url_hash"])
            sent_order.append(item["url_hash"])
            new_count += 1
            print(f"Sent [{item['source']}] {item['title']}")

        producer.flush()
        save_sent_hashes(sent_order)

        print(f"Cycle done. New articles sent: {new_count}. Sleep {POLL_SECONDS} seconds...")
        time.sleep(POLL_SECONDS)


if __name__ == "__main__":
    main()
