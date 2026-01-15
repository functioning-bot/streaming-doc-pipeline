import hashlib
import json
import logging
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Dict, Optional
from urllib.parse import urlparse

from bs4 import BeautifulSoup
from confluent_kafka import KafkaError
from confluent_kafka.admin import AdminClient, NewTopic

from processor.config import Settings
from processor.db import DbClient
from processor.dlq import publish_to_dlq
from processor.kafka_client import create_consumer, create_producer
from processor.logging_utils import log_with_context, setup_logging
from processor.metrics import (
    DOCS_DB_WRITE_FAILURES_TOTAL,
    DOCS_DLQ_PUBLISHED_TOTAL,
    DOCS_PROCESSED_TOTAL,
    DOCS_RETRIES_TOTAL,
    DOC_PROCESSING_LATENCY_MS,
    start_metrics_server,
)
from processor.retry import backoff_for_attempt, is_transient_db_error

REQUIRED_FIELDS = {"event_id", "doc_id", "url", "fetched_at", "content_type", "body"}


class PermanentProcessingError(ValueError):
    pass


@dataclass
class ProcessedRecord:
    payload: Dict[str, Any]
    status: str
    latency_ms: Optional[float]
    attempts: int = 0


def parse_iso8601(value: str) -> datetime:
    if value.endswith("Z"):
        value = value.replace("Z", "+00:00")
    return datetime.fromisoformat(value)


def normalize_text(body: str, content_type: str) -> str:
    if content_type.lower().startswith("text/html"):
        soup = BeautifulSoup(body, "html.parser")
        return soup.get_text(" ", strip=True)
    return body


def validate_payload(payload: Dict[str, Any]) -> None:
    missing = REQUIRED_FIELDS.difference(payload.keys())
    if missing:
        raise PermanentProcessingError(f"missing_fields: {sorted(missing)}")
    if not isinstance(payload["event_id"], str) or not payload["event_id"]:
        raise PermanentProcessingError("event_id must be a string")
    if not isinstance(payload["doc_id"], str) or not payload["doc_id"]:
        raise PermanentProcessingError("doc_id must be a string")
    if not isinstance(payload["body"], str):
        raise PermanentProcessingError("body must be a string")


def build_record(payload: Dict[str, Any]) -> ProcessedRecord:
    validate_payload(payload)
    fetched_at = parse_iso8601(payload["fetched_at"])
    processed_at = datetime.now(timezone.utc)
    content_text = normalize_text(payload["body"], payload["content_type"])
    content_hash = hashlib.sha256(content_text.encode("utf-8")).hexdigest()
    domain = urlparse(payload["url"]).netloc
    latency_ms = (processed_at - fetched_at).total_seconds() * 1000

    record = {
        "event_id": payload["event_id"],
        "doc_id": payload["doc_id"],
        "url": payload["url"],
        "domain": domain,
        "fetched_at": fetched_at,
        "processed_at": processed_at,
        "content_text": content_text,
        "content_hash": content_hash,
        "content_length": len(content_text),
        "status": "success",
    }
    return ProcessedRecord(record, "success", latency_ms)


def process_message(
    db: DbClient,
    payload: Dict[str, Any],
    max_attempts: int,
) -> ProcessedRecord:
    processed = build_record(payload)
    for attempt in range(1, max_attempts + 1):
        try:
            db.connect()
            status = db.insert_doc(processed.payload)
            processed.status = status
            processed.attempts = attempt
            return processed
        except Exception as exc:
            DOCS_DB_WRITE_FAILURES_TOTAL.inc()
            if is_transient_db_error(exc) and attempt < max_attempts:
                DOCS_RETRIES_TOTAL.inc()
                time.sleep(backoff_for_attempt(attempt))
                continue
            raise
    return processed


def main() -> None:
    settings = Settings()
    logger = setup_logging(settings.log_level)
    start_metrics_server(settings.metrics_port)

    admin = AdminClient({"bootstrap.servers": settings.kafka_bootstrap})
    topics = [
        NewTopic(
            settings.kafka_topic,
            num_partitions=settings.kafka_topic_partitions,
            replication_factor=1,
        ),
        NewTopic(settings.kafka_dlq_topic, num_partitions=1, replication_factor=1),
    ]
    futures = admin.create_topics(topics)
    for _, future in futures.items():
        try:
            future.result()
        except Exception:
            pass

    consumer = create_consumer(settings.kafka_bootstrap, settings.kafka_group_id)
    producer = create_producer(settings.kafka_bootstrap)
    db = DbClient(settings.postgres_dsn)

    consumer.subscribe([settings.kafka_topic])

    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            if msg.error().code() == KafkaError._PARTITION_EOF:
                continue
            log_with_context(
                logger,
                "Kafka error",
                level=logging.ERROR,
                extra={"error_message": msg.error().str()},
            )
            continue

        raw_value = msg.value() or b""
        raw_payload = raw_value.decode("utf-8", errors="replace")
        event_id = None
        doc_id = None
        status = "dlq"
        latency_ms = None
        dlq_published = False
        attempt = 0
        error_type = None
        error_message = None

        try:
            payload = json.loads(raw_payload)
            event_id = payload.get("event_id")
            doc_id = payload.get("doc_id")
            attempt = 1
            processed = process_message(db, payload, settings.max_db_attempts)
            status = processed.status
            latency_ms = processed.latency_ms
            attempt = processed.attempts
            DOCS_PROCESSED_TOTAL.labels(status=status).inc()
            DOC_PROCESSING_LATENCY_MS.observe(latency_ms or 0.0)
            consumer.commit(msg)
        except json.JSONDecodeError as exc:
            error_type = "json_decode_error"
            error_message = str(exc)
        except PermanentProcessingError as exc:
            error_type = "validation_error"
            error_message = str(exc)
        except Exception as exc:
            error_type = type(exc).__name__
            error_message = str(exc)
            attempt = settings.max_db_attempts

        if status == "dlq":
            dlq_published = publish_to_dlq(
                producer,
                topic=settings.kafka_dlq_topic,
                raw_payload=raw_payload,
                error_type=error_type or "processing_error",
                error_message=error_message or "unknown",
                attempts=attempt or 1,
                original_topic=msg.topic(),
                partition=msg.partition(),
                offset=msg.offset(),
                original_key=(msg.key().decode("utf-8") if msg.key() else None),
            )
            if dlq_published:
                DOCS_DLQ_PUBLISHED_TOTAL.inc()
                DOCS_PROCESSED_TOTAL.labels(status="dlq").inc()
                consumer.commit(msg)

        log_with_context(
            logger,
            "Processed message",
            extra={
                "event_id": event_id,
                "doc_id": doc_id,
                "status": status,
                "topic": msg.topic(),
                "partition": msg.partition(),
                "offset": msg.offset(),
                "attempt": attempt,
                "latency_ms": latency_ms,
                "error_type": error_type,
                "error_message": error_message,
                "dlq_published": dlq_published,
            },
        )


if __name__ == "__main__":
    main()
