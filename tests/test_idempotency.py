from processor.db import DbClient


class StubCursor:
    def __init__(self, rowcount: int) -> None:
        self.rowcount = rowcount

    def execute(self, *_args, **_kwargs) -> None:
        return None

    def __enter__(self):
        return self

    def __exit__(self, *_exc):
        return False


class StubConnection:
    def __init__(self, rowcounts):
        self.rowcounts = list(rowcounts)
        self.closed = 0

    def cursor(self):
        rowcount = self.rowcounts.pop(0)
        return StubCursor(rowcount)


def test_insert_doc_returns_duplicate():
    db = DbClient("postgresql://example")
    db.conn = StubConnection([1, 0])

    record = {
        "event_id": "evt-1",
        "doc_id": "doc-1",
        "url": "https://example.com",
        "domain": "example.com",
        "fetched_at": None,
        "processed_at": None,
        "content_text": "hello",
        "content_hash": "hash",
        "content_length": 5,
        "status": "success",
    }

    assert db.insert_doc(record) == "success"
    assert db.insert_doc(record) == "duplicate"
