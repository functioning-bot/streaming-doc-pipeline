import pytest

from processor.main import PermanentProcessingError, validate_payload


BASE_PAYLOAD = {
    "event_id": "evt-1",
    "doc_id": "doc-1",
    "url": "https://example.com/doc-1",
    "fetched_at": "2024-01-01T00:00:00+00:00",
    "content_type": "text/plain",
    "body": "hello",
}


def test_validate_payload_missing_fields():
    payload = {"event_id": "evt-1"}
    with pytest.raises(PermanentProcessingError):
        validate_payload(payload)


def test_validate_payload_success():
    validate_payload(BASE_PAYLOAD)
