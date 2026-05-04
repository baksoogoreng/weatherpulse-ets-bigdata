import json
import time
import os
import subprocess
from collections import defaultdict
from datetime import datetime

from hdfs import InsecureClient
from kafka import KafkaConsumer


KAFKA_BROKER = "localhost:9092"

TOPICS = ["weather-api", "weather-rss"]

HDFS_URL = "http://localhost:9870"
HDFS_USER = "root"

HDFS_BASE_PATH = "/data/weather"

FLUSH_SECONDS = 120
MAX_BUFFER_EVENTS = 10


def deserialize_json(raw):
    return json.loads(raw.decode("utf-8"))


def now_string():
    return datetime.now().strftime("%Y-%m-%d_%H-%M-%S")


def normalize_event(topic, event):
    if topic == "weather-api":
        event["data_type"] = "api"
        event["ingested_at"] = datetime.now().isoformat(timespec="seconds")
        return "api", event

    if topic == "weather-rss":
        event["data_type"] = "rss"
        event["ingested_at"] = datetime.now().isoformat(timespec="seconds")
        return "rss", event

    return None, event


def write_jsonl_to_hdfs(client, hdfs_path, records):
    payload = ""

    for record in records:
        payload += json.dumps(record, ensure_ascii=False) + "\n"

    local_dir = "tmp_hdfs_upload"
    os.makedirs(local_dir, exist_ok=True)

    local_filename = hdfs_path.strip("/").replace("/", "_")
    local_path = os.path.join(local_dir, local_filename)

    with open(local_path, "w", encoding="utf-8") as file:
        file.write(payload)

    docker_tmp_path = f"/tmp/{local_filename}"

    subprocess.run(
        ["docker", "cp", local_path, f"namenode:{docker_tmp_path}"],
        check=True
    )

    subprocess.run(
        ["docker", "exec", "namenode", "hdfs", "dfs", "-put", "-f", docker_tmp_path, hdfs_path],
        check=True
    )

    print(f"Wrote {len(records)} records to {hdfs_path}")

def flush_buffers(client, buffers):
    timestamp = now_string()

    for data_type, records in buffers.items():
        if not records:
            continue

        hdfs_path = f"{HDFS_BASE_PATH}/{data_type}/{timestamp}.json"
        write_jsonl_to_hdfs(client, hdfs_path, records)
        records.clear()


def main():
    client = InsecureClient(HDFS_URL, user=HDFS_USER)

    client.makedirs(f"{HDFS_BASE_PATH}/api")
    client.makedirs(f"{HDFS_BASE_PATH}/rss")
    client.makedirs(f"{HDFS_BASE_PATH}/hasil")

    consumer = KafkaConsumer(
        *TOPICS,
        bootstrap_servers=KAFKA_BROKER,
        group_id="weatherpulse-hdfs-consumer",
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        value_deserializer=deserialize_json,
    )

    buffers = defaultdict(list)
    last_flush = time.time()

    print("Consumer started. Reading from weather-api and weather-rss...")

    try:
        for message in consumer:
            data_type, event = normalize_event(message.topic, message.value)

            if data_type is None:
                continue

            buffers[data_type].append(event)

            total_buffered = sum(len(records) for records in buffers.values())

            print(f"Received from {message.topic}: {event}")

            if total_buffered >= MAX_BUFFER_EVENTS or time.time() - last_flush >= FLUSH_SECONDS:
                flush_buffers(client, buffers)
                last_flush = time.time()

    except KeyboardInterrupt:
        print("Stopping consumer...")
        flush_buffers(client, buffers)
        consumer.close()


if __name__ == "__main__":
    main()