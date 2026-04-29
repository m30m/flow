# AGENT.md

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
  schemas/         Record types (BaseRecord, BlueskyPost, Mention)
  sources/         External-feed consumers (BlueskyFirehoseSource)
  workers/         Derived-signal workers + Worker protocol + WorkerRunner
  storage/         StreamBatcher, IcebergWriter, RedisStreamWriter
  cli/             Typer entrypoints (ingest-bluesky, batch, run-worker)
  registry.py      stream key → (record class, table name)
  metrics.py       start_metrics_server() — that's it; metrics live with their owners
  settings.py      pydantic-settings config (env-overridable)
tests/             pytest, testcontainers
```

Three files you'll touch most often when extending the system: `schemas/`, `workers/` (or `sources/`), and `registry.py`.

---

## How to add a new derived-signal worker

The minimal change to add a worker that takes `stream:foo` and emits `stream:bar`:

**1. Define the output record type in `schemas/`** — must declare three `ClassVar`s.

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

**Iceberg field IDs must be unique.** `BaseRecord` uses 1–5; start subclass fields at 6. Don't reuse IDs across versions of the same schema (Iceberg uses them for column lineage).

**2. Implement the worker** — a class that satisfies the `Worker` protocol from `workers/base.py`.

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

**3. Register the output stream in `registry.py`** — so the batcher can flush it.

```python
STREAM_REGISTRY: dict[str, tuple[type[BaseRecord], str]] = {
    "stream:bluesky_posts": (BlueskyPost, "bluesky_posts"),
    "stream:mentions": (Mention, "mentions"),
    "stream:sentiment": (SentimentScore, "sentiment"),  # new
}
```

**4. Wire the CLI** — add a branch in `cli/main.py`'s `run_worker`. (Future: a worker registry.) Then:

```bash
uv run deeterflow run-worker sentiment
uv run deeterflow batch stream:sentiment
```

The `WorkerRunner` handles the Redis I/O, consumer group, cursor, and metrics. Your worker only owns `process()`.

---

## How to add a new source

Same pattern, but reading from outside instead of from a stream:

**1.** Define the record type in `schemas/` (same shape as above).
**2.** Write the source class with `name`, `output_stream`, and an async `stream()` async-generator that yields records.
**3.** Register the output stream in `registry.py`.
**4.** Add a CLI command in `cli/main.py` that constructs the source and pumps records into Redis via `RedisStreamWriter`.

`BlueskyFirehoseSource` (`sources/bluesky.py`) is the reference implementation. It owns its own ingest counter and reconnect counter — metrics live with whoever produces the data.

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

The `registry=REGISTRY` default means production uses the global registry that `start_http_server` exposes. Tests pass `CollectorRegistry()` for isolation. Don't define metrics at module level — that registers them at import time and pollutes other processes' `/metrics`.

---

## Running tests

```bash
uv sync --extra dev
uv run pytest tests/ -v
```

Docker must be running — integration tests spin up a Redis container via testcontainers.

| Layer | Files | What it covers |
|---|---|---|
| Unit | `test_cashtag_worker.py` | Pure-Python extraction logic |
| Integration | `test_worker_runner.py` | Consumer group: delivery, ack, pending recovery |
| Integration | `test_batcher.py` | Redis → Iceberg → Parquet on local filesystem |

The batcher tests use a SQLite catalog and a `file://` warehouse under `tmp_path` — no MinIO needed. PyIceberg's FileIO handles local FS natively, so the test exercises the real PyArrow → Parquet → snapshot → table-properties path.

### Writing tests for new components

- Use the `redis_client` fixture (module-scoped Redis container, defined in `conftest.py`).
- Use the `metrics_registry` fixture if your component takes a `registry` param — gives a fresh `CollectorRegistry` per test so multiple instances don't collide on counter registration.
- For workers, subclass the worker class to override `input_stream`/`output_stream` to test-unique keys; don't mutate the original class's `ClassVar`s.
- Long-running loops (`run()`) go in a `daemon=True` thread with a `join(timeout=N)`. The thread is killed when the test exits.

---

## Conventions and gotchas

- **`record_id` is a hash of provenance.** For sources: `{native_id_1}/{native_id_2}`. For workers: `{source_record_id}/{discriminator}` (e.g. `{post_id}/{ticker}`). This makes reprocessing idempotent at query time.
- **`event_time` vs `ingested_at`**: `event_time` is when the thing happened in the source system; `ingested_at` is wall-clock at our worker. Iceberg partitions on `event_time`. Use the difference to measure end-to-end latency.
- **Iceberg field IDs must be unique and stable.** `BaseRecord` uses 1–5. Always start at 6 in subclasses. Don't reuse IDs after dropping a column.
- **Batcher is at-least-once.** A crash between Parquet write and snapshot commit leaves orphaned files; the table is unchanged. Records can appear in multiple snapshots after recovery — training queries must dedup on `record_id`.
- **Worker is at-least-once.** Output records can be written more than once if the worker crashes between `XADD` and `XACK`. Same dedup discipline applies.
- **Parallel batchers contend on SQLite.** Two `batch` processes both write to `catalog.db` on every flush. With 30s flush intervals collisions are unlikely; for production use Postgres.
- **`STREAM_REGISTRY` is the single place to register a stream.** If `batch <stream>` complains about an unknown stream, it's because the stream isn't registered. Add it.
- **Cashtag matching is uppercase-only** by design (`[A-Z]{1,5}`). Most legitimate cashtags are uppercase; lowercase introduces too many false positives.
- **The CLI uses top-level imports.** Don't move them inside command functions — Prometheus' registry is initialised lazily per instance, so importing `BlueskyFirehoseSource` doesn't pollute the worker process's `/metrics`.

---

## When in doubt

- Read `BlueskyFirehoseSource` for the source pattern.
- Read `CashtagMentionWorker` for the worker pattern.
- Read `tests/test_batcher.py` for the integration-test pattern.
- Read `BaseRecord` for the record contract.

The whole codebase is small enough to skim end-to-end in 15 minutes. When something doesn't fit, the answer is usually "make it look like one of those four."
