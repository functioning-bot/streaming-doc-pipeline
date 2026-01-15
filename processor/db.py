from typing import Any, Dict, Optional

import psycopg2

INSERT_SQL = """
    INSERT INTO doc_processed (
        event_id,
        doc_id,
        url,
        domain,
        fetched_at,
        processed_at,
        content_text,
        content_hash,
        content_length,
        status
    ) VALUES (
        %(event_id)s,
        %(doc_id)s,
        %(url)s,
        %(domain)s,
        %(fetched_at)s,
        %(processed_at)s,
        %(content_text)s,
        %(content_hash)s,
        %(content_length)s,
        %(status)s
    )
    ON CONFLICT (event_id) DO NOTHING
"""


class DbClient:
    def __init__(self, dsn: str) -> None:
        self.dsn = dsn
        self.conn: Optional[psycopg2.extensions.connection] = None

    def connect(self) -> None:
        if self.conn and self.conn.closed == 0:
            return
        self.conn = psycopg2.connect(self.dsn)
        self.conn.autocommit = True

    def close(self) -> None:
        if self.conn and self.conn.closed == 0:
            self.conn.close()

    def insert_doc(self, record: Dict[str, Any]) -> str:
        if not self.conn:
            raise RuntimeError("DB connection not initialized")
        with self.conn.cursor() as cursor:
            cursor.execute(INSERT_SQL, record)
            return "success" if cursor.rowcount == 1 else "duplicate"
