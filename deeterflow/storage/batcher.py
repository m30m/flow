import time
from datetime import datetime
from typing import cast

import pyarrow as pa
import redis
import structlog
from prometheus_client import REGISTRY, CollectorRegistry, Counter, Histogram

from deeterflow.schemas.base import BaseRecord
from deeterflow.storage.iceberg_writer import IcebergWriter
from deeterflow.storage.stream_depth import StreamDepthCollector
from deeterflow.validation import build_invalid_records_counter, validate_stream_entries

log = structlog.get_logger(__name__)

# A single entry returned by XREAD: (entry_id, fields).
# Fields are str→str because the client is opened with decode_responses=True.
_StreamEntry = tuple[str, dict[str, str]]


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
        registry: CollectorRegistry = REGISTRY,
    ) -> None:
        self._redis = redis_client
        self._iceberg = iceberg
        self._stream = stream_key
        self._record_class = record_class
        self._arrow_schema = record_class.arrow_schema
        self._flush_size = flush_size
        self._flush_interval = flush_interval
        self._records_flushed_total = Counter(
            "deeterflow_batcher_records_flushed_total",
            "Records committed to Iceberg",
            ["stream"],
            registry=registry,
        )
        self._flush_duration_seconds = Histogram(
            "deeterflow_batcher_flush_duration_seconds",
            "Wall time to commit one batch to Iceberg, in seconds",
            ["stream"],
            registry=registry,
        )
        self._flush_errors_total = Counter(
            "deeterflow_batcher_flush_errors_total",
            "Iceberg commit failures",
            ["stream"],
            registry=registry,
        )
        self._records_invalid_total = build_invalid_records_counter(registry)
        self._component_name = f"batcher:{stream_key}"
        self._depth = StreamDepthCollector(redis_client, stream_key, registry)

    def run(self) -> None:
        self._iceberg.setup()
        cursor = self._iceberg.cursor()
        log.info(
            "batcher_started",
            stream=self._stream,
            stream_offset=cursor,
            flush_size=self._flush_size,
            flush_interval=self._flush_interval,
        )
        while True:
            self._depth.update_length()
            batch, next_cursor = self._collect_batch(cursor)
            if batch:
                try:
                    self._flush(batch, next_cursor)
                    cursor = next_cursor
                except Exception:
                    self._flush_errors_total.labels(self._stream).inc()
                    log.exception("flush_failed", stream=self._stream, count=len(batch))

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
            if result:
                stream_entries: list[_StreamEntry] = (
                    cast(list[tuple[bytes, list[_StreamEntry]]], result)[0][1]
                )
                collected.extend(stream_entries)
                cursor = stream_entries[-1][0]
        return collected, cursor

    def _flush(self, batch: list[_StreamEntry], last_offset: str) -> None:
        valid_records: list[dict[str, object]] = []
        for _, _, raw in validate_stream_entries(
            batch,
            record_class=self._record_class,
            invalid_counter=self._records_invalid_total,
            component=self._component_name,
            stream=self._stream,
        ):
            valid_records.append(raw)

        if not valid_records:
            # Advance the Iceberg cursor without writing data so a restart
            # does not re-read the same malformed records forever.
            self._iceberg.advance_cursor(last_offset)
            log.warning("batch_empty_after_validation", count=len(batch), stream_offset=last_offset)
        else:
            with self._flush_duration_seconds.labels(self._stream).time():
                self._iceberg.append(self._to_arrow(valid_records), last_offset)
        self._records_flushed_total.labels(self._stream).inc(len(valid_records))
        log.info("batch_flushed", count=len(valid_records), stream_offset=last_offset)

    def _to_arrow(self, records: list[dict[str, object]]) -> pa.Table:
        for r in records:
            for field in ("event_time", "ingested_at"):
                v = r.get(field)
                if isinstance(v, str):
                    r[field] = datetime.fromisoformat(v.replace("Z", "+00:00"))
        return pa.Table.from_pylist(records, schema=self._arrow_schema)
