import argparse
import json
import os
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, List
from uuid import uuid4

import psycopg2
from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic
from urllib.request import urlopen


PAYLOAD_PROFILES = {
    "small": 1024,
    "medium": 8192,
}


def build_event(run_id: str, body_size: int) -> dict:
    event_id = f"{run_id}-{uuid4()}"
    doc_id = str(uuid4())
    body = "x" * body_size
    return {
        "event_id": event_id,
        "doc_id": doc_id,
        "url": f"https://example.com/{doc_id}",
        "fetched_at": datetime.now(timezone.utc).isoformat(),
        "content_type": "text/plain",
        "body": body,
        "source": "benchmark",
    }


def percentile(sorted_values: List[float], pct: float) -> float:
    if not sorted_values:
        return 0.0
    index = int(round((pct / 100) * (len(sorted_values) - 1)))
    return sorted_values[index]


def wait_for_processed(
    conn,
    run_id: str,
    total: int,
    poll_interval: float,
    timeout_seconds: float,
) -> int:
    query = "SELECT COUNT(*) FROM doc_processed WHERE event_id LIKE %s"
    pattern = f"{run_id}-%"
    start = time.time()
    with conn.cursor() as cursor:
        while True:
            cursor.execute(query, (pattern,))
            count = cursor.fetchone()[0]
            if count >= total:
                return count
            if time.time() - start > timeout_seconds:
                raise TimeoutError("Timed out waiting for processing")
            time.sleep(poll_interval)


def fetch_latencies(conn, run_id: str) -> List[float]:
    query = """
        SELECT EXTRACT(EPOCH FROM (processed_at - fetched_at)) * 1000
        FROM doc_processed
        WHERE event_id LIKE %s
    """
    pattern = f"{run_id}-%"
    with conn.cursor() as cursor:
        cursor.execute(query, (pattern,))
        return [row[0] for row in cursor.fetchall() if row[0] is not None]


def ensure_topic(bootstrap: str, topic: str, partitions: int) -> None:
    admin = AdminClient({"bootstrap.servers": bootstrap})
    new_topic = NewTopic(topic, num_partitions=partitions, replication_factor=1)
    futures = admin.create_topics([new_topic])
    for _, future in futures.items():
        try:
            future.result()
        except Exception:
            pass


def scrape_metrics(metrics_url: str) -> Dict[str, float]:
    metrics: Dict[str, float] = {"duplicates": 0.0, "dlq": 0.0}
    with urlopen(metrics_url, timeout=5) as response:
        content = response.read().decode("utf-8")
    for line in content.splitlines():
        if line.startswith("docs_processed_total") and "status=\"duplicate\"" in line:
            metrics["duplicates"] = float(line.split()[-1])
        if line.startswith("docs_processed_total") and "status=\"dlq\"" in line:
            metrics["dlq"] = float(line.split()[-1])
    return metrics


def main() -> None:
    parser = argparse.ArgumentParser(description="Benchmark doc pipeline")
    bootstrap_default = os.getenv(
        "KAFKA_BOOTSTRAP_HOST",
        os.getenv("KAFKA_BOOTSTRAP", "localhost:9092"),
    )
    parser.add_argument("--messages", "--count", dest="messages", type=int, default=1000)
    parser.add_argument("--partitions", type=int, default=1)
    parser.add_argument(
        "--payload-size-bytes",
        "--payload_size_bytes",
        dest="payload_size_bytes",
        type=int,
        default=None,
    )
    parser.add_argument(
        "--payload-profile",
        "--payload_profile",
        dest="payload_profile",
        choices=sorted(PAYLOAD_PROFILES.keys()),
    )
    parser.add_argument(
        "--producer-rate",
        "--producer_rate",
        dest="producer_rate",
        type=float,
        default=None,
    )
    parser.add_argument(
        "--timeout-seconds",
        "--timeout_seconds",
        dest="timeout_seconds",
        type=float,
        default=300.0,
    )
    parser.add_argument("--output", type=str, default=None)
    parser.add_argument("--bootstrap", default=bootstrap_default)
    parser.add_argument("--topic", default="doc-events")
    parser.add_argument("--postgres-dsn", default="postgresql://docs:docs@localhost:5432/docs")
    parser.add_argument("--metrics-url", default="http://localhost:8000/metrics")
    parser.add_argument("--poll-interval", type=float, default=1.0)
    args = parser.parse_args()

    payload_size = args.payload_size_bytes
    profile = args.payload_profile
    if payload_size is None:
        payload_size = PAYLOAD_PROFILES.get(profile or "small")
    if profile is None:
        profile = "custom"

    ensure_topic(args.bootstrap, args.topic, args.partitions)
    ensure_topic(args.bootstrap, "doc-events-dlq", 1)

    baseline_metrics = scrape_metrics(args.metrics_url)

    run_id = str(uuid4())
    producer = Producer({"bootstrap.servers": args.bootstrap})
    conn = psycopg2.connect(args.postgres_dsn)
    conn.autocommit = True

    events = [build_event(run_id, payload_size) for _ in range(args.messages)]
    start = time.time()

    for index, event in enumerate(events, start=1):
        producer.produce(
            args.topic,
            key=event["doc_id"].encode("utf-8"),
            value=json.dumps(event).encode("utf-8"),
        )
        if args.producer_rate:
            time.sleep(max(0.0, (1.0 / args.producer_rate)))
        if index % 1000 == 0:
            producer.poll(0)
    producer.flush(30)

    wait_for_processed(conn, run_id, args.messages, args.poll_interval, args.timeout_seconds)
    duration = time.time() - start

    latencies = fetch_latencies(conn, run_id)
    latencies.sort()

    throughput = args.messages / duration if duration > 0 else 0.0
    p50 = percentile(latencies, 50)
    p95 = percentile(latencies, 95)

    metrics = scrape_metrics(args.metrics_url)
    dlq_delta = max(0.0, metrics.get("dlq", 0.0) - baseline_metrics.get("dlq", 0.0))
    duplicate_delta = max(
        0.0,
        metrics.get("duplicates", 0.0) - baseline_metrics.get("duplicates", 0.0),
    )
    results = {
        "messages": args.messages,
        "partitions": args.partitions,
        "payload_size_bytes": payload_size,
        "payload_profile": profile,
        "throughput_msgs_per_sec": throughput,
        "p50_latency_ms": p50,
        "p95_latency_ms": p95,
        "dlq_count": dlq_delta,
        "duplicate_count": duplicate_delta,
        "duration_seconds": duration,
        "machine_specs": "fill-me",
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }

    output_path = args.output
    if not output_path:
        timestamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
        output_path = os.path.join(
            "results", f"benchmark_{timestamp}_{profile}.json"
        )

    Path(output_path).parent.mkdir(parents=True, exist_ok=True)
    with open(output_path, "w", encoding="utf-8") as handle:
        json.dump(results, handle, indent=2)

    print(f"Messages: {args.messages}")
    print(f"Duration: {duration:.2f}s")
    print(f"Throughput: {throughput:.2f} msg/s")
    print(f"p50 latency: {p50:.2f} ms")
    print(f"p95 latency: {p95:.2f} ms")
    print(f"DLQ count: {dlq_delta:.0f}")
    print(f"Duplicate count: {duplicate_delta:.0f}")
    print(f"Results saved to: {output_path}")

    conn.close()


if __name__ == "__main__":
    main()
