import orjson
import redis.asyncio as redis

from deeterflow.schemas.base import BaseRecord


class RedisStreamWriter:
    """Append-only writer for a single Redis stream.

    Records are serialised to a single ``data`` field as JSON. MAXLEN
    is approximate (``~``) so trimming is O(1) amortised. Redis is the
    durable buffer in front of S3, not the system of record.
    """

    def __init__(self, client: redis.Redis, stream_key: str, maxlen: int) -> None:
        self._client = client
        self._stream_key = stream_key
        self._maxlen = maxlen

    async def write(self, record: BaseRecord) -> str:
        payload = orjson.dumps(record.model_dump(mode="json"))
        offset = await self._client.xadd(
            self._stream_key,
            {"data": payload},
            maxlen=self._maxlen,
            approximate=True,
        )
        return offset.decode() if isinstance(offset, bytes) else str(offset)
