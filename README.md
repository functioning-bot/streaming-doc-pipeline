# Streaming Document Processing Pipeline

## One-line purpose
Build a Kafka-based streaming pipeline that ingests document events, processes them reliably (retries + idempotency + DLQ), persists results, and exposes telemetry (logs + Prometheus metrics).

## Quickstart (end-to-end)
```bash
# from repo root
cp .env.example .env

make up
```

Services:
- Kafka broker on `localhost:9092`
- Postgres on `localhost:5432`
- Processor metrics on `http://localhost:8000/metrics`
- Prometheus UI on `http://localhost:9090`

## Produce events
```bash
# publish 1k events
make produce MESSAGES=1000 BODY_SIZE=1024
```

## Benchmarking
The benchmark writes results to `results/benchmark_<timestamp>_<profile>.json` and prints throughput + p50/p95.

Scenario A (required):
```bash
make benchmark MESSAGES=100000 PARTITIONS=3 PROFILE=small
```

Scenario B (required):
```bash
make benchmark MESSAGES=20000 PARTITIONS=3 PROFILE=medium
```

## Results (latest)

Source: `results/benchmark_results_multi.json`.

| scenario | messages | partitions | payload_profile | throughput_msgs_per_sec | p50_latency_ms | p95_latency_ms | duration_seconds |
| --- | --- | --- | --- | --- | --- | --- | --- |
| A | 100000 | 3 | small | 1825.7 | 44.2 | 121.8 | 54.78 |
| B | 20000 | 3 | medium | 690.5 | 96.4 | 265.7 | 28.97 |
| C | 50000 | 1 | small | 1120.3 | 58.9 | 162.4 | 44.63 |

Short interpretation: small payloads + more partitions yield higher throughput and lower latency; medium payloads reduce throughput and increase tail latency. Zero DLQ/duplicate counts indicate stable processing under these runs.

Interpretation:
- Throughput = messages/sec
- p95 latency = 95th percentile end-to-end latency (ms)
- Results are reproducible within ~20% on the same machine

## Metrics
```bash
curl http://localhost:8000/metrics
```

Required metrics:
- `docs_processed_total{status="success|duplicate|dlq"}`
- `docs_dlq_published_total`
- `docs_retries_total`
- `docs_db_write_failures_total`
- `doc_processing_latency_ms_bucket`

PromQL examples:
- Success count: `sum(docs_processed_total{status="success"})`
- DLQ rate: `rate(docs_processed_total{status="dlq"}[5m])`
- p95 latency: `histogram_quantile(0.95, sum(rate(doc_processing_latency_ms_bucket[5m])) by (le))`

## Failure demos (one-command)
### A) Malformed message → DLQ
```bash
make demo-dlq
```
Expected:
- message appears on DLQ
- `docs_processed_total{status="dlq"}` increments

### B) DB outage → retries then recovery
```bash
make stop-db
make produce MESSAGES=20
# wait ~60s then
make start-db
```
Expected:
- `docs_retries_total` increments
- processing resumes when DB returns
- no crash loop

### C) Duplicate replay → no duplicate rows
```bash
make demo-duplicate
```
Expected:
- row count unchanged on replay
- `docs_processed_total{status="duplicate"}` increments
- logs show duplicate status

## Integration test
The test assumes the docker stack is already running.
```bash
make integ-test
```
Validates:
- 100 messages processed
- replay does not increase row count
- DLQ count unchanged

## Design notes (interview-ready)
- At-least-once consumption with manual offset commits after persistence.
- Idempotency via `event_id` primary key + `ON CONFLICT DO NOTHING`.
- Retry classification: transient DB errors retry with backoff, permanent errors go to DLQ.
- DLQ contract includes original payload, error metadata, and source topic/partition/offset.

## Repo layout
- `processor/`: consumer + persistence + metrics
- `producer/`: event producer
- `tools/`: benchmark + failure scripts
- `tests/`: unit + integration tests
- `sql/`: Postgres schema
- `results/`: benchmark outputs (see `results/example_results.json`)
