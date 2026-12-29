import json
import os
import signal
import sys
from datetime import datetime, timezone
from kafka import KafkaConsumer

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
TOPICS = ["retail_orders", "retail_payments", "retail_inventory"]

BASE_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
BRONZE_DIR = os.path.join(BASE_DIR, "data", "bronze")

running = True


def handle_stop(signum, frame):
    global running
    running = False


def main():
    signal.signal(signal.SIGINT, handle_stop)
    signal.signal(signal.SIGTERM, handle_stop)

    os.makedirs(BRONZE_DIR, exist_ok=True)
    handles = {}

    for topic in TOPICS:
        topic_dir = os.path.join(BRONZE_DIR, topic)
        os.makedirs(topic_dir, exist_ok=True)
        stamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
        file_path = os.path.join(topic_dir, f"batch_{stamp}.jsonl")
        handles[topic] = open(file_path, "a", encoding="utf-8")

    consumer = KafkaConsumer(
        *TOPICS,
        bootstrap_servers=KAFKA_BOOTSTRAP,
        group_id="retail-bronze-consumer",
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        value_deserializer=lambda v: v.decode("utf-8", errors="replace"),
    )

    print(f"Bronze consumer listening on {KAFKA_BOOTSTRAP} -> {BRONZE_DIR}")
    count = 0

    try:
        while running:
            records = consumer.poll(timeout_ms=1000)
            for tp, messages in records.items():
                fh = handles[tp.topic]
                for msg in messages:
                    record = {
                        "topic": tp.topic,
                        "partition": tp.partition,
                        "offset": msg.offset,
                        "ingested_at": datetime.now(timezone.utc).isoformat(),
                        "payload": json.loads(msg.value) if msg.value.startswith("{") else msg.value,
                    }
                    fh.write(json.dumps(record) + "\n")
                    count += 1
                fh.flush()
    finally:
        consumer.close()
        for fh in handles.values():
            fh.close()
        print(f"Bronze consumer stopped. Total records written: {count}")
        sys.exit(0)


if __name__ == "__main__":
    main()