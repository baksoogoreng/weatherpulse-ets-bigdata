import hashlib
import json
import time
import requests

import feedparser
from kafka import KafkaProducer


KAFKA_BROKER = "localhost:9092"
TOPIC_NAME = "weather-rss"

RSS_PRIMARY_URL = "https://rss.tempo.co/tag/cuaca"
RSS_BACKUP_URL = "https://rss.kompas.com/feed/kompas.com/sains/environment"

POLL_SECONDS = 300


def make_url_hash(url):
    return hashlib.sha256(url.encode("utf-8")).hexdigest()[:16]


def fetch_rss(url, source):
    headers = {
        "User-Agent": "Mozilla/5.0 (WeatherPulse RSS Reader)"
    }

    response = requests.get(url, headers=headers, timeout=15)

    if response.status_code != 200:
        print(f"{source} gagal. Status:", response.status_code)
        return []

    feed = feedparser.parse(response.content)
    results = []

    print(f"{source} status:", response.status_code)
    print(f"{source} entries:", len(feed.entries))

    for entry in feed.entries:
        text = (entry.get("title", "") + " " + entry.get("summary", "")).lower()
        keywords = ["cuaca", "hujan", "banjir", "angin", "badai", "bmkg",
                    "suhu", "iklim", "kemarau", "panas", "petir",
                    "gelombang", "rob", "longsor", "kabut", "la nina", "el nino"]

        if not any(keyword in text for keyword in keywords):
            continue

        link = entry.get("link", "")

        if not link:
            continue

        results.append({
            "url_hash": make_url_hash(link),
            "source": source,
            "title": entry.get("title", ""),
            "url": link,
            "summary": entry.get("summary", ""),
            "published_at": entry.get("published", ""),
            "fetched_at": time.strftime("%Y-%m-%d %H:%M:%S")
        })

    return results


def main():
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BROKER,
        key_serializer=lambda key: key.encode("utf-8"),
        value_serializer=lambda value: json.dumps(value, ensure_ascii=False).encode("utf-8")
    )

    sent_hashes = set()

    while True:
        print("Fetching RSS BMKG...")
        news = fetch_rss(RSS_PRIMARY_URL, "BMKG")

        if not news:
            print("BMKG kosong/gagal. Pakai backup Tempo...")
            news = fetch_rss(RSS_BACKUP_URL, "Tempo")

        new_count = 0

        for item in news:
            if item["url_hash"] in sent_hashes:
                continue

            producer.send(
                TOPIC_NAME,
                key=item["url_hash"],
                value=item
            )

            sent_hashes.add(item["url_hash"])
            new_count += 1

            print(f"Sent: {item['title']}")

        producer.flush()
        print(f"Cycle done. New articles sent: {new_count}")
        print(f"Sleep {POLL_SECONDS} seconds...")

        time.sleep(POLL_SECONDS)


if __name__ == "__main__":
    main()