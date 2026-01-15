from prometheus_client import Counter, Histogram, start_http_server

DOCS_PROCESSED_TOTAL = Counter(
    "docs_processed_total",
    "Total documents processed",
    ["status"],
)

DOCS_DB_WRITE_FAILURES_TOTAL = Counter(
    "docs_db_write_failures_total", "Total DB write failures"
)

DOCS_DLQ_PUBLISHED_TOTAL = Counter(
    "docs_dlq_published_total", "Total DLQ messages published"
)

DOCS_RETRIES_TOTAL = Counter(
    "docs_retries_total", "Total retry attempts for document processing"
)

DOC_PROCESSING_LATENCY_MS = Histogram(
    "doc_processing_latency_ms",
    "End-to-end doc processing latency in ms",
    buckets=(1, 5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000, 10000),
)


def start_metrics_server(port: int) -> None:
    start_http_server(port)
