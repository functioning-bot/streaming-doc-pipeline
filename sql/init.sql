CREATE TABLE IF NOT EXISTS doc_processed (
  event_id TEXT PRIMARY KEY,
  doc_id TEXT NOT NULL,
  url TEXT,
  domain TEXT,
  fetched_at TIMESTAMP,
  processed_at TIMESTAMP,
  content_text TEXT,
  content_hash TEXT,
  content_length INT,
  status TEXT
);

CREATE INDEX IF NOT EXISTS idx_doc_processed_doc_id ON doc_processed (doc_id);
CREATE INDEX IF NOT EXISTS idx_doc_processed_domain ON doc_processed (domain);
