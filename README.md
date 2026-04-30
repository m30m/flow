# deeterflow

A real-enough streaming data infrastructure for alt-data signals, designed to be extended and maintained primarily by AI agents.

The reference signal is **per-ticker mention velocity**, derived from the Bluesky firehose. The signal exists to prove the infrastructure end-to-end; the infrastructure is the product.

---

## Primary goal

Build something an agent can drive. Concretely, an agent pointed at this repository should be able to do the following without human babysitting:

1. **Develop a new signal.** Add a new source or derived signal as a small, well-shaped change. The `Worker` contract, schemas, scaffolding CLI, and `AGENT.md` exist to make this a one-prompt task.
2. **Answer a question about current signals.** Query historical Parquet on S3 via a single CLI command, so an agent can answer "what are the top tickers by mention volume in the last hour" without bespoke glue.
3. **Triage a data-quality bug.** DQ checks run on every batch. An agent reads the structured logs, queries Iceberg for context, and identifies the root cause.

Everything else in this repo is in service of those three loops.

See [`sessions/dq-checks-backtest-2026-04-30.html`](sessions/dq-checks-backtest-2026-04-30.html) for a successful example of an agent adding data quality checks to a worker and backtesting them against existing Iceberg data.

---

## Secondary properties

- **One pipeline, two read patterns.** Training (Parquet on S3) and inference (sub-second Redis reads) share one schema and one code path, so offline/online features cannot drift.
- **S3 is the long-term system of record; Redis is the durable buffer in front of it.** Records live in Redis until the batcher flushes them to S3. Once flushed, any derived store can be rebuilt from S3.
- **Composable signals.** A derived-signal worker is architecturally identical to an ingestion worker — one Redis stream in, one Redis stream out, same batcher to S3. Signals layer arbitrarily.
- **Lineage as a column, not a service.** Every record carries the producing worker, code SHA, and event/ingest times.

---

## Architecture

```
External feed ──► [Source] ──► Redis stream ──► [Worker] ──► Redis stream ──► …
                                    │                              │
                                    └──► [Batcher] ──► Iceberg ◄──┘
                                                          │
                                                          └──► deeterflow query
```

Sources read from external feeds (Bluesky Jetstream) and write records to Redis. Workers read one stream, transform, and write to another. Batchers flush streams to Iceberg (Parquet on S3). Workers and batchers are composable — signals layer arbitrarily.

---

## Running locally

**Prerequisites:** Docker, [uv](https://docs.astral.sh/uv/)

```bash
# Start Redis, MinIO, Prometheus, and Alertmanager
docker compose --profile pipeline --profile observability up -d

# Install dependencies
uv sync

# Ingest Bluesky posts into Redis (Ctrl-C to stop)
uv run deeterflow ingest-bluesky

# In a second terminal: run the cashtag extraction worker
uv run deeterflow run-worker cashtag

# In a third terminal: flush each stream to Iceberg
uv run deeterflow batch stream:bluesky_posts
uv run deeterflow batch stream:mentions
```

**Verify data is flowing:**

```bash
# Stream depths
redis-cli xlen stream:bluesky_posts
redis-cli xlen stream:mentions

# Query Iceberg tables
uv run deeterflow query "SELECT count(*) FROM bluesky_posts"
uv run deeterflow query "SELECT ticker, count(*) AS n FROM mentions GROUP BY 1 ORDER BY 2 DESC LIMIT 10"
uv run deeterflow query "SELECT event_time, did, text FROM mentions WHERE ticker = 'NVDA' ORDER BY event_time DESC LIMIT 20"
```

**UIs:**
- MinIO console: http://localhost:9001 (user: `minioadmin`, password: `minioadmin`)
- Prometheus: http://localhost:9090
- Alertmanager: http://localhost:9093
- Grafana: http://localhost:3000 (add `--profile grafana` to the compose command)

---

## Running tests

```bash
uv sync --extra dev
uv run pytest tests/ -v
```

| Layer | Files | External deps |
|---|---|---|
| Unit | `test_cashtag_worker.py` | None |
| Integration | `test_worker_runner.py`, `test_batcher.py` | Docker (Redis via testcontainers) |

Integration tests spin up a throwaway Redis container automatically; Docker must be running. The Iceberg path uses a local filesystem warehouse under `tmp_path` — no MinIO needed.

**Alert rule tests:**

```bash
docker run --rm --entrypoint promtool \
  -v "$(pwd)/ops/prometheus:/prometheus" \
  prom/prometheus:latest test rules /prometheus/tests/deeterflow-alerts.test.yml
```

---

## Non-goals

- A trading model. The pipeline ends at a feature row.
- Sentiment scoring. Cashtag extraction only; sentiment is a clean follow-up worker that consumes `mentions` and emits `mentions_scored`.
- Kafka / Kinesis / Flink. Redis Streams covers demo scale; the bus is swappable.
- Kubernetes. `docker compose` only.
- Auth, multi-tenancy, quotas, billing.
- Strict bitemporal point-in-time correctness across backfills.

---

## Known limitations

- **Point-in-time correctness is best-effort.** Event-time windowing handles the common case; arbitrary backfills are not guaranteed bit-identical.
- **Cashtag extraction is regex-based.** Long-tail false positives are expected.
- **S3 batcher is at-least-once.** If the process crashes after writing a Parquet file but before committing the cursor, the next run re-reads an overlapping range. Training queries must deduplicate on `record_id`.
- **Single-node Redis** is the throughput ceiling and a single point of failure. The swap to Kafka/Kinesis is mechanical.
