import asyncio
import json
from datetime import datetime
from typing import Any

import orjson
import pyarrow as pa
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
        redis_client: Any,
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

    async def run(self) -> None:
        await self._iceberg.setup()
        cursor = await asyncio.to_thread(self._iceberg.cursor)
        log.info(
            "batcher_started",
            stream=self._stream,
            cursor=cursor,
            flush_size=self._flush_size,
            flush_interval=self._flush_interval,
        )
        while True:
            batch, next_cursor = await self._collect_batch(cursor)
            if batch:
                try:
                    await self._flush(batch, next_cursor)
                    cursor = next_cursor
                except Exception:
                    log.exception("flush_failed", count=len(batch))

    async def _collect_batch(
        self, cursor: str
    ) -> tuple[list[tuple[Any, Any]], str]:
        collected: list[tuple[Any, Any]] = []
        deadline = asyncio.get_event_loop().time() + self._flush_interval
        while len(collected) < self._flush_size:
            remaining = deadline - asyncio.get_event_loop().time()
            if remaining <= 0:
                break
            block_ms = min(int(remaining * 1000), 1000)
            result = await self._redis.xread(
                {self._stream: cursor},
                count=min(self._flush_size - len(collected), 200),
                block=block_ms,
            )
            if result and result[0][1]:
                entries = result[0][1]
                collected.extend(entries)
                cursor = entries[-1][0]
        return collected, cursor

    async def _flush(self, batch: list[tuple[Any, Any]], last_offset: str) -> None:
        raw_records = [orjson.loads(item[1]["data"]) for item in batch]
        arrow_table = await asyncio.to_thread(self._to_arrow, raw_records)
        await self._iceberg.append(arrow_table, last_offset)
        log.info("batch_flushed", count=len(batch), last_offset=last_offset)

    def _to_arrow(self, records: list[dict[str, Any]]) -> pa.Table:
        for r in records:
            r["upstream_offsets"] = json.dumps(r["upstream_offsets"])
            for field in ("event_time", "ingested_at"):
                v = r.get(field)
                if isinstance(v, str):
                    r[field] = datetime.fromisoformat(v.replace("Z", "+00:00"))
        return pa.Table.from_pylist(records, schema=self._schema)
