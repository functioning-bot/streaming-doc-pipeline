import json
from datetime import datetime, timezone
from typing import Optional

from confluent_kafka import Producer


def publish_to_dlq(
    producer: Producer,
    *,
    topic: str,
    raw_payload: str,
    error_type: str,
    error_message: str,
    attempts: int,
    original_topic: str,
    partition: int,
    offset: int,
    original_key: Optional[str] = None,
) -> bool:
    payload = {
        "original_payload": raw_payload,
        "error_type": error_type,
        "error_message": error_message,
        "failed_at": datetime.now(timezone.utc).isoformat(),
        "attempts": attempts,
        "original_topic": original_topic,
        "original_partition": partition,
        "original_offset": offset,
        "original_key": original_key,
    }
    try:
        producer.produce(
            topic,
            key=original_key,
            value=json.dumps(payload).encode("utf-8"),
        )
        producer.flush(5)
        return True
    except Exception:
        return False
