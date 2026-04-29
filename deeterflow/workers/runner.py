import orjson
import redis
import structlog

from deeterflow.schemas.base import BaseRecord
from deeterflow.workers.base import Worker

log = structlog.get_logger(__name__)

_CURSOR_KEY_PREFIX = "worker:last_offset"
_BATCH_SIZE = 200
_BLOCK_MS = 1000


class WorkerRunner:
    """Drives any Worker implementation: reads input stream, calls
    process(), writes outputs, commits cursor.

    Cursor is stored as a Redis key so the worker resumes from where
    it left off after a restart. Cursor advances only after all output
    records for a batch are written — at-least-once delivery on both
    the input read and the output write.
    """

    def __init__(self, redis_client: redis.Redis, worker: Worker, maxlen: int) -> None:
        self._redis = redis_client
        self._worker = worker
        self._maxlen = maxlen
        self._cursor_key = f"{_CURSOR_KEY_PREFIX}:{worker.input_stream}:{worker.name}"

    def run(self) -> None:
        cursor: str = self._redis.get(self._cursor_key) or "0-0"
        log.info(
            "worker_started",
            worker=self._worker.name,
            input=self._worker.input_stream,
            output=self._worker.output_stream,
            cursor=cursor,
        )
        while True:
            result = self._redis.xread(
                {self._worker.input_stream: cursor},
                count=_BATCH_SIZE,
                block=_BLOCK_MS,
            )
            if not result or not result[0][1]:
                continue

            entries = result[0][1]
            emitted = 0
            for entry_id, fields in entries:
                record = self._worker.input_schema.model_validate_json(fields["data"])
                for out in self._worker.process(record):
                    self._xadd(out)
                    emitted += 1
            cursor = entries[-1][0]
            self._redis.set(self._cursor_key, cursor)

            if emitted:
                log.info(
                    "worker_batch",
                    worker=self._worker.name,
                    read=len(entries),
                    emitted=emitted,
                    cursor=cursor,
                )

    def _xadd(self, record: BaseRecord) -> None:
        payload = orjson.dumps(record.model_dump(mode="json"))
        self._redis.xadd(
            self._worker.output_stream,
            {"data": payload},
            maxlen=self._maxlen,
            approximate=True,
        )
