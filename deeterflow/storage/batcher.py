import json
import time
from datetime import datetime
from typing import Any

import orjson
import pyarrow as pa
import redis
import structlog

from deeterflow.storage.iceberg_writer import IcebergWriter

log = structlog.get_logger(__name__)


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
        arrow_schema: pa.Schema,
        flush_size: int,
        flush_interval: float,
    ) -> None:
        self._redis = redis_client
        self._iceberg = iceberg
        self._stream = stream_key
        self._schema = arrow_schema
        self._flush_size = flush_size
        self._flush_interval = flush_interval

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
                    log.exception("flush_failed", count=len(batch))

    def _collect_batch(self, cursor: str) -> tuple[list[tuple[Any, Any]], str]:
        collected: list[tuple[Any, Any]] = []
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

    def _flush(self, batch: list[tuple[Any, Any]], last_offset: str) -> None:
        raw_records = [orjson.loads(item[1]["data"]) for item in batch]
        self._iceberg.append(self._to_arrow(raw_records), last_offset)
        log.info("batch_flushed", count=len(batch), last_offset=last_offset)

    def _to_arrow(self, records: list[dict[str, Any]]) -> pa.Table:
        for r in records:
            r["upstream_offsets"] = json.dumps(r["upstream_offsets"])
            for field in ("event_time", "ingested_at"):
                v = r.get(field)
                if isinstance(v, str):
                    r[field] = datetime.fromisoformat(v.replace("Z", "+00:00"))
        return pa.Table.from_pylist(records, schema=self._schema)
