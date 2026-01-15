import argparse
import json
import os
import time
from datetime import datetime, timezone
from uuid import uuid4

from confluent_kafka import Producer


def build_event(body_size: int) -> dict:
    event_id = str(uuid4())
    doc_id = str(uuid4())
    body = "x" * body_size
    return {
        "event_id": event_id,
        "doc_id": doc_id,
        "url": f"https://example.com/{doc_id}",
        "fetched_at": datetime.now(timezone.utc).isoformat(),
        "content_type": "text/plain",
        "body": body,
        "source": "producer",
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Publish document events to Kafka")
    parser.add_argument("--messages", "--count", dest="messages", type=int, default=10)
    parser.add_argument("--body-size", type=int, default=1024)
    parser.add_argument("--bootstrap", default=os.getenv("KAFKA_BOOTSTRAP", "localhost:9092"))
    parser.add_argument("--topic", default=os.getenv("KAFKA_TOPIC", "doc-events"))
    args = parser.parse_args()

    producer = Producer({"bootstrap.servers": args.bootstrap})

    for _ in range(args.messages):
        event = build_event(args.body_size)
        producer.produce(
            args.topic,
            key=event["doc_id"].encode("utf-8"),
            value=json.dumps(event).encode("utf-8"),
        )
    producer.flush(10)
    time.sleep(0.1)
    print(f"Published {args.messages} events to {args.topic}")


if __name__ == "__main__":
    main()
