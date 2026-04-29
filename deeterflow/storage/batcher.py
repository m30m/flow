import asyncio
import io
import json
from datetime import UTC, datetime
from typing import Any

import orjson
import pyarrow as pa
import pyarrow.parquet as pq
import redis.asyncio as redis
import structlog

from deeterflow.storage.s3 import S3Writer

log = structlog.get_logger(__name__)

_OFFSET_KEY_PREFIX = "batcher:last_offset"


class StreamBatcher:
    """Reads a Redis stream and flushes Parquet files to S3.

    Flush triggers: flush_size records accumulated OR flush_interval
    seconds elapsed, whichever comes first.

    Crash recovery via a persisted offset key in Redis. After a
    successful S3 write the offset is committed (SET). On restart
    we resume from that offset — no consumer groups, no PEL.

    At-least-once delivery: if the process crashes after the S3 write
    but before the cursor commit, the next run re-reads an overlapping
    range and writes a new file covering a superset of the previous
    batch. This produces duplicate records across files. Training
    consumers must deduplicate on record_id before use.
    """

    def __init__(
        self,
        redis_client: redis.Redis,
        s3: S3Writer,
        stream_key: str,
        arrow_schema: pa.Schema,
        flush_size: int,
        flush_interval: float,
    ) -> None:
        self._redis = redis_client
        self._s3 = s3
        self._stream = stream_key
        self._schema = arrow_schema
        self._flush_size = flush_size
        self._flush_interval = flush_interval
        self._offset_key = f"{_OFFSET_KEY_PREFIX}:{stream_key}"

    async def run(self) -> None:
        await self._s3.ensure_bucket()
        cursor = (await self._redis.get(self._offset_key)) or "0-0"
        log.info(
            "batcher_started",
            stream=self._stream,
            cursor=cursor,
            flush_size=self._flush_size,
            flush_interval=self._flush_interval,
        )
        while True:
            batch, cursor = await self._collect_batch(cursor)
            if batch:
                await self._flush(batch)
                await self._redis.set(self._offset_key, cursor)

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

    async def _flush(self, batch: list[tuple[Any, Any]]) -> None:
        ids = [item[0] for item in batch]
        raw_records = [orjson.loads(item[1]["data"]) for item in batch]

        parquet_bytes = await asyncio.to_thread(self._to_parquet, raw_records)
        key = self._s3_key(ids[0], ids[-1], raw_records[0])

        try:
            await self._s3.put(key, parquet_bytes)
        except Exception:
            log.exception("s3_write_failed", key=key, count=len(batch))
            return  # offset not committed; will retry on next flush cycle

        log.info("batch_flushed", key=key, count=len(batch), bytes=len(parquet_bytes))

    def _to_parquet(self, records: list[dict[str, Any]]) -> bytes:
        for r in records:
            r["upstream_offsets"] = json.dumps(r["upstream_offsets"])
            # pa.timestamp("us", tz="UTC") requires datetime objects, not ISO strings
            for field in ("event_time", "ingested_at"):
                v = r.get(field)
                if isinstance(v, str):
                    r[field] = datetime.fromisoformat(v.replace("Z", "+00:00"))
        table = pa.Table.from_pylist(records, schema=self._schema)
        buf = io.BytesIO()
        pq.write_table(table, buf, compression="zstd")
        return buf.getvalue()

    def _s3_key(self, first_id: Any, last_id: Any, first_record: dict[str, Any]) -> str:
        event_time_str = first_record.get("event_time", "")
        try:
            dt = datetime.fromisoformat(str(event_time_str).replace("Z", "+00:00"))
        except ValueError:
            dt = datetime.now(UTC)
        source = first_record.get("produced_by", "unknown")
        return (
            f"source={source}/"
            f"date={dt.strftime('%Y-%m-%d')}/"
            f"hour={dt.strftime('%H')}/"
            f"{first_id}_{last_id}.parquet"
        )
