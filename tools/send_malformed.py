import argparse

from confluent_kafka import Producer


def main() -> None:
    parser = argparse.ArgumentParser(description="Send malformed JSON to Kafka")
    parser.add_argument("--bootstrap", default="localhost:9092")
    parser.add_argument("--topic", default="doc-events")
    args = parser.parse_args()

    producer = Producer({"bootstrap.servers": args.bootstrap})
    producer.produce(args.topic, key=b"bad", value=b"{not-json")
    producer.flush(5)
    print("sent malformed JSON")


if __name__ == "__main__":
    main()
