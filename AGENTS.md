# AGENTS.md

Practical guide for working on this codebase. The [README](README.md) has the why; this is the how.

---

## System at a glance

Every record flows through the same shape:

```
External feed ──► [Source]  ──► Redis stream ──► [Worker] ──► Redis stream ──► …
                                      │                              │
                                      └─► [Batcher] ──► Iceberg ◄────┘
                                                          │
                                                          └─► DuckDB / queries
```

- **Sources** read from external systems (Bluesky Jetstream) and write Pydantic records to a Redis stream.
- **Workers** read one Redis stream, transform, and write to another. Architecturally identical to a source from the pipeline's perspective.
- **Batchers** drain a Redis stream into an Iceberg table (Parquet on S3) with exactly-once semantics via atomic snapshot + cursor commit.
- **Records** are Pydantic `BaseRecord` subclasses. They carry the Arrow schema, Iceberg schema, and partition spec as `ClassVar`s — same definition drives wire format and storage format.

---

## Code layout

```
deeterflow/
  schemas/         Record types (BaseRecord, BlueskyPost, Mention, KeywordPost)
  sources/         External-feed consumers (BlueskyFirehoseSource)
  workers/         Derived-signal workers + Worker protocol + WorkerRunner
  storage/         StreamBatcher, IcebergWriter, RedisStreamWriter, StreamDepthCollector
  cli/             Typer entrypoints (ingest-bluesky, batch, run-worker)
  registry.py      STREAM_REGISTRY, WORKER_REGISTRY, SOURCE_REGISTRY
  metrics.py       setup_logging(), start_metrics_server(), setup() helper
  settings.py      pydantic-settings config (env-overridable)
tests/             pytest, testcontainers
```

Three files you'll touch most often when extending the system: `schemas/`, `workers/` (or `sources/`), and `registry.py`.

---

## How to add a new derived-signal worker

The minimal change to add a worker that takes `stream:foo` and emits `stream:bar`:

### Agent Instruction Checklist

Follow these steps exactly to add a new worker. Do not skip any files.

1. **Schema Definition**
   - **Path**: `deeterflow/schemas/<name>.py`
   - **Action**: Create a `BaseRecord` subclass with `arrow_schema`, `iceberg_schema`, and `iceberg_partition_spec`.
   - **Constraint**: `BaseRecord` uses field IDs 1–5. Start new subclass `NestedField` IDs at 6. IDs must be unique within the table schema.

2. **Worker Implementation**
   - **Path**: `deeterflow/workers/<name>.py`
   - **Action**: Create a class conforming to the `Worker` protocol. Implement `process(record: BaseRecord) -> list[BaseRecord]`.
   - **Constraint**: Define `name`, `input_stream`, `output_stream`, `input_schema`, `output_schema` as `ClassVar`.
   - **Constraint**: Deterministic `record_id` (e.g., `f"{post.record_id}/{discriminator}"`).

3. **Registration**
   - **Path**: `deeterflow/registry.py`
   - **Action**: Add to `STREAM_REGISTRY` mapping stream key to `(RecordClass, "table_name")`.
   - **Action**: Add to `WORKER_REGISTRY` mapping CLI command name to `WorkerClass`.

4. **Docker Compose Services**
   - **Path**: `docker-compose.yml`
   - **Action**: Add a worker service: `command: ["run-worker", "<name>", "--metrics-port", "9100"]`.
   - **Action**: Add a batcher service: `command: ["batch", "stream:<stream>", "--metrics-port", "9100"]`.
   - **Constraint**: Include `profiles: ["pipeline"]` and `<<: *deeterflow` anchors.

5. **Prometheus Scraping (Observability)**
   - **Path**: `ops/prometheus/prometheus.yml`
   - **Action**: Add both the worker and batcher to the `scrape_configs` under the `deeterflow` job.
   - **Pattern**:
     ```yaml
           - targets:
               - "worker-<name>:9100"
             labels:
               component: worker-<name>
     ```

6. **Alerts & Dashboards (Observability)**
   - **Path**: `ops/prometheus/rules/deeterflow-alerts.yml`
   - **Path**: `ops/grafana/provisioning/dashboards/deeterflow.json`
   - **Action**: Verify if custom alert thresholds or custom dashboard panels are needed for this specific worker logic. General throughput/lag is covered automatically by dynamic label rules.

7. **Tests**
   - **Path**: `tests/test_<name>_worker.py`
   - **Action**: Add unit tests exercising data extraction, deduplication, and edge cases.

8. **Commit**
   - **Action**: Commit with the model name in the message (e.g., `(claude-sonnet-4-20250514)`).

---

### Example implementations:

```python
# deeterflow/schemas/sentiment.py
from typing import ClassVar
import pyarrow as pa
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.transforms import HourTransform
from pyiceberg.types import FloatType, NestedField, StringType
from deeterflow.schemas.base import BaseRecord

class SentimentScore(BaseRecord):
    ticker: str
    score: float
    source_record_id: str

    arrow_schema: ClassVar[pa.Schema] = pa.schema([
        *BaseRecord.base_arrow_fields,
        pa.field("ticker", pa.string(), nullable=False),
        pa.field("score", pa.float64(), nullable=False),
        pa.field("source_record_id", pa.string(), nullable=False),
    ])
    iceberg_schema: ClassVar[Schema] = Schema(
        *BaseRecord.base_iceberg_fields,
        NestedField(6, "ticker", StringType(), required=True),
        NestedField(7, "score", FloatType(), required=True),
        NestedField(8, "source_record_id", StringType(), required=True),
    )
    iceberg_partition_spec: ClassVar[PartitionSpec] = PartitionSpec(
        PartitionField(
            source_id=BaseRecord.event_time_field_id,
            field_id=1000, transform=HourTransform(), name="event_hour",
        )
    )
```

2. **Implement the worker** — a class that satisfies the `Worker` protocol from `workers/base.py`.

```python
# deeterflow/workers/sentiment.py
from typing import ClassVar, cast
from deeterflow.schemas.base import BaseRecord
from deeterflow.schemas.mentions import Mention
from deeterflow.schemas.sentiment import SentimentScore
from deeterflow.settings import settings

class SentimentWorker:
    name: ClassVar[str] = "sentiment"
    input_stream: ClassVar[str] = "stream:mentions"
    output_stream: ClassVar[str] = "stream:sentiment"
    input_schema: ClassVar[type[BaseRecord]] = Mention
    output_schema: ClassVar[type[BaseRecord]] = SentimentScore

    def process(self, record: BaseRecord) -> list[SentimentScore]:
        m = cast(Mention, record)
        return [SentimentScore(
            record_id=f"{m.record_id}/sentiment",
            event_time=m.event_time,
            produced_by=self.name,
            code_sha=settings.code_sha,
            ticker=m.ticker,
            score=_score(m.text),
            source_record_id=m.record_id,
        )]
```

3. **Register both the output stream and the worker class in `registry.py`.**

```python
# Stream → (record class, Iceberg table name) — lets the batcher flush it
STREAM_REGISTRY: dict[str, tuple[type[BaseRecord], str]] = {
    "stream:bluesky_posts": (BlueskyPost, "bluesky_posts"),
    "stream:mentions": (Mention, "mentions"),
    "stream:sentiment": (SentimentScore, "sentiment"),  # new
}

# Worker name → class — lets `run-worker sentiment` dispatch to it
WORKER_REGISTRY: dict[str, type[Any]] = {
    "cashtag": CashtagMentionWorker,
    "sentiment": SentimentWorker,  # new
}
```

4. **Add Docker Compose services** in `docker-compose.yml` (pipeline profile):
   - A `worker-<name>` service: `command: ["run-worker", "<name>", "--metrics-port", "9100"]`
   - A `batcher-<stream>` service: `command: ["batch", "stream:<stream>", "--metrics-port", "9100"]`
   - Use the `x-deeterflow` anchor so all deeterflow processes share build, env, healthcheck, and restart policy.

5. **Add the new service to `ops/prometheus/prometheus.yml`** so its metrics are scraped.

```yaml
      - targets:
          - "worker-<name>:9100"
        labels:
          component: worker-<name>
```

6. **Update Grafana** (`ops/grafana/provisioning/dashboards/deeterflow.json`) and **Alertmanager rules** (`ops/prometheus/rules/deeterflow-alerts.yml`) if your worker needs custom alerts, or ensure existing worker panels aggregate your generic metrics cleanly.

7. **Write unit tests** following the patterns in `tests/test_cashtag_worker.py`.
8. **Commit** with the model name in the message (e.g., `(claude-sonnet-4-20250514)`).

That's it. No changes to `cli/main.py`:

```bash
uv run deeterflow run-worker sentiment
uv run deeterflow batch stream:sentiment
```

The `WorkerRunner` handles the Redis I/O, consumer group, cursor, and metrics. Your worker only owns `process()`.

### ⚠️ Gotchas

- **Iceberg field IDs must be unique and stable.** `BaseRecord` uses 1–5; always start subclass fields at 6. Don't reuse IDs after dropping a column.
- **`record_id` is deterministic.** For workers: `{source_record_id}/{discriminator}` (e.g. `{post_id}/{ticker}` or `{post_id}/{keyword}`). This makes reprocessing idempotent — re-running the same post yields the same record ids.
- **Worker is at-least-once.** Output records can be written more than once if the worker crashes between `XADD` and `XACK`. Always dedup on `record_id` in queries.
- **`stream_offset` is the standard log field for Redis cursor positions.** All log events that reference a Redis entry ID (batcher cursor, flush offset, ingest progress) use `stream_offset=`. Don't introduce `cursor=` or `last_id=`.

---

## How to add a new source

Same pattern, but reading from outside instead of from a stream:

### Agent Instruction Checklist

1. **Schema Definition** (`deeterflow/schemas/<name>.py`)
   - Create the Pydantic `BaseRecord` representing the external structured data.
2. **Source logic** (`deeterflow/sources/<name>.py`)
   - Write an async generator method `stream()` that yields records.
3. **Registry** (`deeterflow/registry.py`)
   - Add output stream to `STREAM_REGISTRY` and Source class to `SOURCE_REGISTRY`.
4. **CLI Entrypoint** (`deeterflow/cli/main.py`)
   - Provide a `@app.command()` for manual triggering.
5. **Docker Compose Container** (`docker-compose.yml`)
   - Run the new source container with `--metrics-port 9100` appended.
6. **Prometheus Scraping** (`ops/prometheus/prometheus.yml`)
   - Append to static_configs so Prometheus scrapes the source metrics.
7. **Alerts & Dashboards**
   - **Path**: `ops/prometheus/rules/deeterflow-alerts.yml` / `ops/grafana/provisioning/dashboards/deeterflow.json`
   - Add specific alerting rules if there are unique failure modes (e.g. WebSocket disconnects).
8. **Tests & Commit**
   - Add tests simulating mock payloads and commit code.

`BlueskyFirehoseSource` (`sources/bluesky.py`) is the reference implementation. It owns its own ingest counter and reconnect counter — metrics live with whoever produces the data.

---

## How to add a new batcher

Every new output stream needs a batcher to persist records to Iceberg.

### Agent Instruction Checklist

1. **Registry** (`deeterflow/registry.py`): Add stream mapping to `STREAM_REGISTRY`.
2. **Docker Service** (`docker-compose.yml`): Add new `batcher-<table>` service referencing `x-deeterflow` anchor.
3. **Prometheus Scraping** (`ops/prometheus/prometheus.yml`): Add scrape target.
4. **Dashboards/Alerts**: Verify generic `DeeterflowBatcherStalled` triggers handle the new topic gracefully since they rely on dynamic labels.

Run it: `uv run deeterflow batch stream:<stream>`

No Python code changes are needed — the generic `StreamBatcher` in `storage/` handles all streams.

---

## Adding metrics

Each component owns its own metrics, defined in its own module. Pattern:

```python
from prometheus_client import REGISTRY, CollectorRegistry, Counter

class MyComponent:
    def __init__(self, ..., registry: CollectorRegistry = REGISTRY) -> None:
        self._foo_total = Counter(
            "deeterflow_mything_foo_total", "...", ["label"], registry=registry,
        )
```

The `registry=REGISTRY` default means production uses the global registry that `start_http_server` exposes. Tests pass `CollectorRegistry()` for isolation.

⚠️ **Don't define metrics at module level** — that registers them at import time and pollutes other processes' `/metrics`.

⚠️ **CLI uses top-level imports.** Don't move imports inside command functions — Prometheus' registry is initialised lazily per instance, so importing `BlueskyFirehoseSource` at the top level doesn't pollute the worker process's `/metrics`.

---

## Running tests

```bash
uv sync --extra dev
uv run pytest tests/ -v
```

Docker must be running — integration tests spin up a Redis container via testcontainers.

| Layer | Files | What it covers |
|---|---|---|
| Unit | `test_cashtag_worker.py`, `test_keyword_worker.py` | Pure-Python extraction logic |
| Integration | `test_worker_runner.py` | Consumer group: delivery, ack, pending recovery |
| Integration | `test_batcher.py` | Redis → Iceberg → Parquet on local filesystem |

The batcher tests use a SQLite catalog and a `file://` warehouse under `tmp_path` — no MinIO needed. PyIceberg's FileIO handles local FS natively, so the test exercises the real PyArrow → Parquet → snapshot → table-properties path.

### Writing tests for new components

- Use the `redis_client` fixture (module-scoped Redis container, defined in `conftest.py`).
- Use the `metrics_registry` fixture if your component takes a `registry` param — gives a fresh `CollectorRegistry` per test so multiple instances don't collide on counter registration.
- For workers, subclass the worker class to override `input_stream`/`output_stream` to test-unique keys; don't mutate the original class's `ClassVar`s.
- Long-running loops (`run()`) go in a `daemon=True` thread with a `join(timeout=N)`. The thread is killed when the test exits.

---

## Debugging a live environment

### Container logs

```bash
# All pipeline logs
docker compose --profile pipeline --profile observability logs -f --tail=100

# One component at a time
docker compose logs -f ingest-bluesky
docker compose logs -f worker-cashtag
docker compose logs -f batcher-bluesky-posts
docker compose logs -f batcher-mentions
docker compose logs -f worker-keyword

# Search logs for errors
docker compose logs --tail=1000 | grep '\\"level\\":\\"error\\"'
```

If a container has already exited (crashed), `docker compose logs <service>` still shows its full output. Use `docker compose ps` to find exited containers.

### Metrics endpoints

Each component serves Prometheus metrics on internal port `9100`. From the host:

```bash
# Raw scrape of any component
docker compose exec ingest-bluesky curl -s http://localhost:9100/metrics | grep deeterflow
docker compose exec worker-cashtag curl -s http://localhost:9100/metrics | grep deeterflow

# Via Prometheus UI — http://localhost:9090
#   Status → Targets      — confirm scrape health
#   Graph tab             — PromQL queries
#   Alerts tab            — rule evaluation results

# Via Alertmanager UI — http://localhost:9093
#   Alerts tab shows currently firing alerts.
```

Useful PromQL:

```promql
# Ingest rate
rate(deeterflow_ingest_records_total[1m])

# Worker throughput
rate(deeterflow_worker_records_read_total[1m])
rate(deeterflow_worker_records_emitted_total[1m])

# Batcher flush rate — look for zero (stalled)
sum by (stream) (rate(deeterflow_batcher_records_flushed_total[5m]))

# Flush p95 latency
histogram_quantile(0.95, sum by (le, stream) (rate(deeterflow_batcher_flush_duration_seconds_bucket[5m])))

# Flush error count over last hour
increase(deeterflow_batcher_flush_errors_total[1h])

# Pipeline lag p50 / p95 (event_time → worker processing time)
histogram_quantile(0.50, sum by (le, worker) (rate(deeterflow_pipeline_lag_seconds_bucket[5m])))
histogram_quantile(0.95, sum by (le, worker) (rate(deeterflow_pipeline_lag_seconds_bucket[5m])))

# Stream queue depth (updated every flush / batch cycle)
deeterflow_stream_length{stream="stream:bluesky_posts"}
deeterflow_stream_pending{stream="stream:mentions", group="cashtag_mentions"}

# Process health
up{job="deeterflow"}
```

A Grafana dashboard covering all of the above is provisioned automatically at `ops/grafana/provisioning/dashboards/deeterflow.json` — available at http://localhost:3000 when running `docker compose --profile grafana`.

### Redis stream inspection

Connect to the Redis container from the host:

```bash
# Stream length (how far behind the batchers are)
redis-cli xlen stream:bluesky_posts
redis-cli xlen stream:mentions
redis-cli xlen stream:keyword_posts

# Last N entries (raw JSON)
redis-cli xrange stream:bluesky_posts - + COUNT 5
redis-cli xrange stream:mentions - + COUNT 5

# Consumer groups (pending / lagging)
redis-cli xinfo groups stream:bluesky_posts
redis-cli xinfo groups stream:mentions

# Unacknowledged messages (worker crashed mid-batch)
redis-cli xpending stream:mentions cashtag_mentions
redis-cli xpending stream:mentions cashtag_mentions - + 10
```

### Inject test data

You can push raw records into the ingest stream to exercise the pipeline:

```bash
# Record that will trigger a cashtag mention
redis-cli xadd stream:bluesky_posts \* data '{"record_id":"test/1","event_time":"2026-01-01T00:00:00+00:00","produced_by":"test","code_sha":"dev","ingested_at":"2026-01-01T00:00:00+00:00","did":"did:actor:test","rkey":"123","cid":"bafy123","text":"Buy $NVDA now","langs":["en"]}'

# Faulty record (missing fields — worker will fail validation)
redis-cli xadd stream:bluesky_posts \* data '{"bad":"json"}'
```

After injecting, verify the worker processed it:

```bash
redis-cli xlen stream:mentions   # should increase by 1 for the valid post
docker compose logs worker-cashtag --tail 10  # watch for errors on the bad one
```

### Query Iceberg data

Use the built-in `query` command. It reads S3 credentials from settings and pre-wires each registered table as a view, so SQL uses plain table names:

```bash
# Row counts
uv run deeterflow query "SELECT count(*) FROM bluesky_posts"
uv run deeterflow query "SELECT count(*) FROM mentions"
uv run deeterflow query "SELECT count(*) FROM keyword_posts"

# Top tickers by mention volume
uv run deeterflow query "SELECT ticker, count(*) AS n FROM mentions GROUP BY 1 ORDER BY 2 DESC LIMIT 10"

# Recent NVDA mentions
uv run deeterflow query "SELECT event_time, did, text FROM mentions WHERE ticker = 'NVDA' ORDER BY event_time DESC LIMIT 20"

# Recent keyword posts
uv run deeterflow query "SELECT keyword, count(*) AS n FROM keyword_posts GROUP BY 1 ORDER BY 2 DESC"

# End-to-end latency (ingested_at - event_time)
uv run deeterflow query "SELECT avg(epoch(ingested_at - event_time)) AS avg_lag_s FROM bluesky_posts"
```

The command derives the S3 endpoint, credentials, bucket, and namespace from the same settings as the rest of the pipeline, so no manual configuration is needed. MinIO console is also available at http://localhost:9001.

### List Iceberg tables

```bash
docker compose exec postgres psql -U deeterflow -d deeterflow \
  -c "SELECT table_namespace, table_name FROM iceberg_tables;"
```

### Quick smoke test

```bash
make smoke
```

### Restarting a single component

If one service is misbehaving, restart it without touching the rest:

```bash
docker compose restart worker-cashtag
docker compose logs -f worker-cashtag --tail 50
```

---

## Conventions

- **`event_time` vs `ingested_at`**: `event_time` is when the thing happened in the source system; `ingested_at` is wall-clock at our worker. Iceberg partitions on `event_time`. Use the difference to measure end-to-end latency.
- **Batcher is at-least-once.** A crash between Parquet write and snapshot commit leaves orphaned files; the table is unchanged. Records can appear in multiple snapshots after recovery — training queries must dedup on `record_id`.
- **`STREAM_REGISTRY` is the single place to register a stream.** If `batch <stream>` complains about an unknown stream, it's because the stream isn't registered. Add it. Likewise `WORKER_REGISTRY` for `run-worker` and `SOURCE_REGISTRY` for new ingest commands.
- **Consumer names are the container hostname.** `WorkerRunner` uses `socket.gethostname()` as the Redis consumer name. Two replicas on different hosts each have their own PEL, so a replica restart only recovers its own pending messages. Cross-host recovery (a replica that died on another host) requires XAUTOCLAIM — not implemented; design for single-replica per worker for now.
- **Cashtag matching is uppercase-only** by design (`[A-Z]{1,5}`). Most legitimate cashtags are uppercase; lowercase introduces too many false positives.
- **Every new service belongs in `docker-compose.yml`.** Pipeline services use the `pipeline` profile; observability services use the `observability`. Use the `x-deeterflow` anchor for deeterflow processes so they share build, env, healthcheck, and restart policy.
- **Always commit after implementing a feature or fix.** Mention the model you used in the commit message (e.g. "(claude-sonnet-4-20250514)").
- **Keyword matching is case-insensitive with word boundaries.** The `KeywordPostWorker` uses `\b...\b` regex with `re.IGNORECASE`. This avoids false positives like matching "inflation" inside "inflationary".

---

## When in doubt

- Read `BlueskyFirehoseSource` for the source pattern.
- Read `CashtagMentionWorker` for the worker pattern.
- Read `tests/test_batcher.py` for the integration-test pattern.
- Read `BaseRecord` for the record contract.

The whole codebase is small enough to skim end-to-end in 15 minutes. When something doesn't fit, the answer is usually "make it look like one of those four."