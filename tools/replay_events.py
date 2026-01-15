import argparse
import json

from confluent_kafka import Producer


def main() -> None:
    parser = argparse.ArgumentParser(description="Replay JSONL events to Kafka")
    parser.add_argument("--input", required=True)
    parser.add_argument("--bootstrap", default="localhost:9092")
    parser.add_argument("--topic", default="doc-events")
    args = parser.parse_args()

    producer = Producer({"bootstrap.servers": args.bootstrap})
    with open(args.input, "r", encoding="utf-8") as handle:
        for line in handle:
            if not line.strip():
                continue
            payload = json.loads(line)
            producer.produce(
                args.topic,
                key=payload["doc_id"].encode("utf-8"),
                value=json.dumps(payload).encode("utf-8"),
            )
    producer.flush(5)
    print("replayed events")


if __name__ == "__main__":
    main()
