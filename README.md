# deeterflow

A real-enough streaming data infrastructure for alt-data signals, designed to be extended and maintained primarily by AI agents.

The reference signal is **per-ticker mention velocity z-score**, derived from the Bluesky firehose and joined to live prices. The signal exists to prove the infrastructure end-to-end; the infrastructure is the product.

---

## Primary goal

Build something an agent can drive. Concretely, an agent pointed at this repository should be able to do the following without human babysitting:

1. **Develop a new signal.** Add a new source or a new derived signal as a small, well-shaped change. The `Worker` contract, schemas, scaffolding CLI, and `AGENTS.md` exist to make this a one-prompt task.
2. **Answer a question about current signals.** Query historical Parquet on S3 and live state via a single typed API, so an agent can answer "what is the 5-minute mention z-score for $NVDA right now" or "show me the top movers in the last hour" without bespoke glue.
3. **Triage a data-quality bug.** Deterministic DQ checks run on every batch and emit structured anomaly events. An agent subscribes to those events and writes an incident note with upstream context, recent diffs, and likely root cause.

Everything else in this repo is in service of those three loops.

---

## Secondary properties

These fall out of the design but are not the point:

- **One pipeline, two read patterns.** Training (Parquet on S3) and inference (sub-second reads) share one schema and one code path, so offline/online features cannot drift.
- **S3 is the long-term system of record; Redis is the durable buffer in front of it.** New records live only in Redis until the batcher flushes them to S3, so Redis needs AOF/replica persistence in that window. Once flushed, any derived store (DuckDB cache, in-memory state) can be rebuilt from S3.
- **Composable signals.** A derived-signal worker is architecturally identical to an ingestion worker — one Redis stream in, one Redis stream out, same batcher to S3. Signals layer arbitrarily.
- **Lineage as a column, not a service.** Every record carries the producing worker, upstream offsets, code SHA, and event/ingest times. A `trace` CLI walks it backward.

---

## Reference signal

```
bluesky_firehose       (raw posts)
      |
      v
mentions               (cashtag extraction, per post)
      |
      v
ticker_velocity_1m     (per-ticker per-minute aggregates)
      |
      v
ticker_zscore_1m       (anomaly vs trailing 24h baseline)
```

Each arrow is a `Worker`. Each box is a Redis stream that is also being flushed to S3.

---

## Running locally

**Prerequisites:** Docker, [uv](https://docs.astral.sh/uv/)

```bash
# Start Redis (AOF) + MinIO
docker compose up -d

# Install dependencies
uv sync

# Ingest Bluesky posts into Redis (Ctrl-C to stop)
uv run deeterflow ingest-bluesky

# In a second terminal: flush Redis → Iceberg on MinIO (one process per stream)
uv run deeterflow batch stream:bluesky_posts
uv run deeterflow batch stream:mentions  # in a fourth terminal, after run-worker is producing

# In a third terminal: run the cashtag extraction worker
uv run deeterflow run-worker cashtag
```

**Verify data is flowing:**

```bash
# Count raw posts in Redis
redis-cli xlen stream:bluesky_posts

# Count extracted mentions in Redis
redis-cli xlen stream:mentions

# Inspect recent mentions
redis-cli xrange stream:mentions - + COUNT 10
```

**MinIO console:** http://localhost:9001 (user: `minioadmin`, password: `minioadmin`)

The Iceberg catalog uses a local `catalog.db` (SQLite). Parquet files land under `s3://deeterflow/` in MinIO. DuckDB can query them directly:

```python
import duckdb
con = duckdb.connect()
con.execute("INSTALL iceberg; LOAD iceberg;")
con.execute("""
    SET s3_endpoint='localhost:9000';
    SET s3_use_ssl=false;
    SET s3_url_style='path';
    SET s3_access_key_id='minioadmin';
    SET s3_secret_access_key='minioadmin';
    SET unsafe_enable_version_guessing=true;
""")
rows = con.execute("SELECT * FROM iceberg_scan('s3://deeterflow/warehouse/deeterflow/bluesky_posts') LIMIT 20").fetchall()
print(rows)
```

---

## Running tests

```bash
uv sync --extra dev
uv run pytest tests/ -v
```

The test suite has two layers:

| Layer | Files | External deps |
|---|---|---|
| Unit | `test_cashtag_worker.py` | None — pure Python |
| Integration | `test_worker_runner.py`, `test_batcher.py` | Docker (Redis via testcontainers) |

Integration tests spin up a throwaway Redis container automatically; Docker must be running. They cover:
- Worker runner: consumer group delivery, acknowledgement, and pending-entry recovery on restart
- Batcher + Iceberg writer: Redis stream → Parquet → catalog snapshot, plus offset tracking in table properties

The Iceberg path uses a SQLite catalog and a local-filesystem warehouse under `tmp_path` — no MinIO or S3 mocks needed. Production uses an S3 warehouse (MinIO in dev, real S3 in prod), but the writer itself is storage-agnostic.

---

## Non-goals

- A trading model. The pipeline ends at a feature row.
- Sentiment scoring. Cashtag extraction only; sentiment is a clean follow-up worker that consumes `mentions` and emits `mentions_scored`.
- Kafka / Kinesis / Flink. Redis Streams covers demo scale; the bus is swappable.
- Kubernetes. `docker compose` only.
- Auth, multi-tenancy, quotas, billing.
- A web UI. Dashboards are JSON endpoints; the lineage graph is rendered Mermaid in the README.
- Strict bitemporal point-in-time correctness across backfills.
- Pager / on-call integration.

---

## Known limitations

- **Point-in-time correctness is best-effort.** Event-time windowing handles the common case; arbitrary backfills that recompute history are not guaranteed bit-identical.
- **Cashtag extraction is regex-based.** A ticker-universe filter runs as a DQ step, but long-tail false positives are expected.
- **S3 batcher is at-least-once.** If the process crashes after writing a Parquet file but before committing the cursor, the next run re-reads an overlapping range and writes a new file. Records in the overlap appear in multiple files. Training queries must deduplicate on `record_id`.
- **Parallel batchers contend on the SQLite catalog.** Running two `batch` processes simultaneously (e.g. one per stream) both write to `catalog.db` on every flush. SQLite serializes writes at the file level; the default 5-second busy timeout means a collision during a flush raises `OperationalError`. With 30-second flush intervals this is unlikely but not impossible. Use staggered start times in dev; swap to a Postgres catalog for production.
- **Single-node Redis** is the throughput ceiling and a single point of failure. The swap to Kafka/Kinesis is mechanical.
- **The triage agent is non-deterministic** and advisory. Detection is deterministic.
