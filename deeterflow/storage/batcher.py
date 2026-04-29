import time
from datetime import datetime

import orjson
import pyarrow as pa
import redis
import structlog
from prometheus_client import Counter, Histogram

from deeterflow.schemas.base import BaseRecord
from deeterflow.storage.iceberg_writer import IcebergWriter

log = structlog.get_logger(__name__)

# A single entry returned by XREAD: (entry_id, fields).
# Fields are str→str because the client is opened with decode_responses=True.
_StreamEntry = tuple[str, dict[str, str]]

# Prometheus metrics are global singletons — registered once on first
# StreamBatcher instantiation, reused thereafter.
_records_flushed_total: Counter | None = None
_flush_duration_seconds: Histogram | None = None
_flush_errors_total: Counter | None = None


class StreamBatcher:
    """Reads a Redis stream and commits Parquet to an Iceberg table.

    Flush triggers: flush_size records accumulated OR flush_interval
    seconds elapsed, whichever comes first.

    Exactly-once semantics: PyIceberg commits data files and the
    last_stream_offset table property in a single transaction. A crash
    between writing data files and committing the snapshot leaves
    orphaned files; the table is unchanged and the batcher re-processes
    the same batch on the next run.
    """

    def __init__(
        self,
        redis_client: redis.Redis,
        iceberg: IcebergWriter,
        stream_key: str,
        record_class: type[BaseRecord],
        flush_size: int,
        flush_interval: float,
    ) -> None:
        self._redis = redis_client
        self._iceberg = iceberg
        self._stream = stream_key
        self._schema = record_class.arrow_schema
        self._flush_size = flush_size
        self._flush_interval = flush_interval
        global _records_flushed_total, _flush_duration_seconds, _flush_errors_total
        if _records_flushed_total is None:
            _records_flushed_total = Counter(
                "deeterflow_batcher_records_flushed_total",
                "Records committed to Iceberg",
                ["stream"],
            )
            _flush_duration_seconds = Histogram(
                "deeterflow_batcher_flush_duration_seconds",
                "Wall time to commit one batch to Iceberg, in seconds",
                ["stream"],
            )
            _flush_errors_total = Counter(
                "deeterflow_batcher_flush_errors_total",
                "Iceberg commit failures",
                ["stream"],
            )
        self._records_flushed_total = _records_flushed_total
        self._flush_duration_seconds = _flush_duration_seconds
        self._flush_errors_total = _flush_errors_total

    def run(self) -> None:
        self._iceberg.setup()
        cursor = self._iceberg.cursor()
        log.info(
            "batcher_started",
            stream=self._stream,
            cursor=cursor,
            flush_size=self._flush_size,
            flush_interval=self._flush_interval,
        )
        while True:
            batch, next_cursor = self._collect_batch(cursor)
            if batch:
                try:
                    self._flush(batch, next_cursor)
                    cursor = next_cursor
                except Exception:
                    self._flush_errors_total.labels(self._stream).inc()
                    log.exception("flush_failed", count=len(batch))

    def _collect_batch(self, cursor: str) -> tuple[list[_StreamEntry], str]:
        collected: list[_StreamEntry] = []
        deadline = time.monotonic() + self._flush_interval
        while len(collected) < self._flush_size:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            block_ms = min(int(remaining * 1000), 1000)
            result = self._redis.xread(
                {self._stream: cursor},
                count=min(self._flush_size - len(collected), 200),
                block=block_ms,
            )
            if result and result[0][1]:
                entries = result[0][1]
                collected.extend(entries)
                cursor = entries[-1][0]
        return collected, cursor

    def _flush(self, batch: list[_StreamEntry], last_offset: str) -> None:
        raw_records: list[dict[str, object]] = [orjson.loads(item[1]["data"]) for item in batch]
        with self._flush_duration_seconds.labels(self._stream).time():
            self._iceberg.append(self._to_arrow(raw_records), last_offset)
        self._records_flushed_total.labels(self._stream).inc(len(batch))
        log.info("batch_flushed", count=len(batch), last_offset=last_offset)

    def _to_arrow(self, records: list[dict[str, object]]) -> pa.Table:
        for r in records:
            for field in ("event_time", "ingested_at"):
                v = r.get(field)
                if isinstance(v, str):
                    r[field] = datetime.fromisoformat(v.replace("Z", "+00:00"))
        return pa.Table.from_pylist(records, schema=self._schema)
