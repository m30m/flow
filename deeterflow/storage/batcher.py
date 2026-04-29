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


class StreamBatcher:
    """Reads a Redis stream via consumer group, flushes Parquet to S3.

    Flush triggers: flush_size records accumulated OR flush_interval
    seconds elapsed, whichever comes first.

    S3 write must succeed before XACK. On failure, messages stay in
    the pending-entries list and are recovered via _drain_pending()
    on the next startup.
    """

    def __init__(
        self,
        redis_client: redis.Redis,
        s3: S3Writer,
        stream_key: str,
        arrow_schema: pa.Schema,
        group: str,
        consumer: str,
        bucket: str,
        flush_size: int,
        flush_interval: float,
    ) -> None:
        self._redis = redis_client
        self._s3 = s3
        self._stream = stream_key
        self._schema = arrow_schema
        self._group = group
        self._consumer = consumer
        self._bucket = bucket
        self._flush_size = flush_size
        self._flush_interval = flush_interval

    async def run(self) -> None:
        await self._s3.ensure_bucket()
        await self._ensure_group()
        await self._drain_pending()
        log.info(
            "batcher_started",
            stream=self._stream,
            group=self._group,
            flush_size=self._flush_size,
            flush_interval=self._flush_interval,
        )
        while True:
            batch = await self._collect_batch()
            if batch:
                await self._flush(batch)

    async def _ensure_group(self) -> None:
        try:
            await self._redis.xgroup_create(self._stream, self._group, id="0", mkstream=True)
            log.info("consumer_group_created", group=self._group)
        except redis.ResponseError as e:
            if "BUSYGROUP" not in str(e):
                raise

    async def _drain_pending(self) -> None:
        """Re-process messages that were delivered but not ACKed (e.g. after a crash)."""
        while True:
            result = await self._redis.xreadgroup(
                self._group, self._consumer,
                {self._stream: "0"},
                count=self._flush_size,
            )
            if not result or not result[0][1]:
                break
            batch = result[0][1]
            log.info("draining_pending", count=len(batch))
            await self._flush(batch)

    async def _collect_batch(self) -> list[tuple[Any, Any]]:
        collected: list[tuple[Any, Any]] = []
        deadline = asyncio.get_event_loop().time() + self._flush_interval
        while len(collected) < self._flush_size:
            remaining = deadline - asyncio.get_event_loop().time()
            if remaining <= 0:
                break
            block_ms = min(int(remaining * 1000), 1000)
            result = await self._redis.xreadgroup(
                self._group, self._consumer,
                {self._stream: ">"},
                count=min(self._flush_size - len(collected), 200),
                block=block_ms,
            )
            if result and result[0][1]:
                collected.extend(result[0][1])
        return collected

    async def _flush(self, batch: list[tuple[Any, Any]]) -> None:
        ids = [item[0] for item in batch]
        raw_records = [orjson.loads(item[1]["data"]) for item in batch]

        parquet_bytes = await asyncio.to_thread(self._to_parquet, raw_records)
        key = self._s3_key(ids[0], ids[-1], raw_records[0])

        try:
            await self._s3.put(key, parquet_bytes)
        except Exception:
            log.exception("s3_write_failed", key=key, count=len(batch))
            return  # leave messages in PEL for recovery on next startup

        await self._redis.xack(self._stream, self._group, *ids)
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
