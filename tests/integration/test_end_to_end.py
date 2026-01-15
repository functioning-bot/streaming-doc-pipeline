import json
import os
import time
from datetime import datetime, timezone
from uuid import uuid4

import psycopg2
from confluent_kafka import Producer
from urllib.request import urlopen


def build_events(run_id: str, count: int) -> list[dict]:
    events = []
    for idx in range(count):
        event_id = f"{run_id}-{idx}"
        doc_id = f"{run_id}-doc-{idx}"
        events.append(
            {
                "event_id": event_id,
                "doc_id": doc_id,
                "url": f"https://example.com/{doc_id}",
                "fetched_at": datetime.now(timezone.utc).isoformat(),
                "content_type": "text/plain",
                "body": "hello",
            }
        )
    return events


def wait_for_count(conn, run_id: str, expected: int, timeout: float = 60.0) -> int:
    start = time.time()
    query = "SELECT COUNT(*) FROM doc_processed WHERE event_id LIKE %s"
    pattern = f"{run_id}-%"
    with conn.cursor() as cursor:
        while True:
            cursor.execute(query, (pattern,))
            count = cursor.fetchone()[0]
            if count >= expected:
                return count
            if time.time() - start > timeout:
                raise AssertionError("Timed out waiting for processed rows")
            time.sleep(1.0)


def fetch_dlq_count(metrics_url: str) -> float:
    with urlopen(metrics_url, timeout=5) as response:
        text = response.read().decode("utf-8")
    for line in text.splitlines():
        if line.startswith("docs_processed_total") and "status=\"dlq\"" in line:
            return float(line.split()[-1])
    return 0.0


def test_end_to_end_idempotency():
    run_id = str(uuid4())
    bootstrap = os.getenv("KAFKA_BOOTSTRAP_HOST", "localhost:29092")
    postgres_dsn = os.getenv(
        "POSTGRES_DSN", "postgresql://docs:docs@localhost:5432/docs"
    )
    metrics_url = os.getenv("METRICS_URL", "http://localhost:8000/metrics")

    producer = Producer({"bootstrap.servers": bootstrap})
    conn = psycopg2.connect(postgres_dsn)
    conn.autocommit = True

    events = build_events(run_id, 100)
    dlq_before = fetch_dlq_count(metrics_url)

    for event in events:
        producer.produce(
            "doc-events",
            key=event["doc_id"].encode("utf-8"),
            value=json.dumps(event).encode("utf-8"),
        )
    producer.flush(10)

    assert wait_for_count(conn, run_id, 100) == 100

    for event in events:
        producer.produce(
            "doc-events",
            key=event["doc_id"].encode("utf-8"),
            value=json.dumps(event).encode("utf-8"),
        )
    producer.flush(10)

    time.sleep(2)
    assert wait_for_count(conn, run_id, 100) == 100

    dlq_after = fetch_dlq_count(metrics_url)
    assert dlq_after == dlq_before

    conn.close()
