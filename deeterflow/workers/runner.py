import orjson
import redis
import structlog
from prometheus_client import Counter

from deeterflow.schemas.base import BaseRecord
from deeterflow.workers.base import Worker

log = structlog.get_logger(__name__)

_BATCH_SIZE = 200
_BLOCK_MS = 1000
_CONSUMER_NAME = "singleton"

# Prometheus counters are global singletons — registered once on the first
# WorkerRunner instantiation, then reused. Keeping them here avoids
# registration at import time while still allowing multiple instances.
_records_read_total: Counter | None = None
_records_emitted_total: Counter | None = None


class WorkerRunner:
    """Drives any Worker implementation: reads input stream, calls
    process(), writes outputs, acknowledges the batch.

    Offset tracking uses a Redis consumer group — the group's last-delivered
    position is the cursor. No extra Redis keys are needed.

    On startup the runner drains any unacknowledged messages from a previous
    crash (XREADGROUP with id "0") before switching to new ones (id ">"),
    giving at-least-once delivery on both the read and the write side.
    """

    def __init__(self, redis_client: redis.Redis, worker: Worker, maxlen: int) -> None:
        global _records_read_total, _records_emitted_total
        self._redis = redis_client
        self._worker = worker
        self._maxlen = maxlen
        self._group = worker.name
        if _records_read_total is None:
            _records_read_total = Counter(
                "deeterflow_worker_records_read_total",
                "Records consumed from the input stream",
                ["worker"],
            )
            _records_emitted_total = Counter(
                "deeterflow_worker_records_emitted_total",
                "Records written to the output stream",
                ["worker"],
            )
        self._records_read_total = _records_read_total
        self._records_emitted_total = _records_emitted_total

    def _ensure_group(self) -> None:
        try:
            # id="0" so a brand-new group starts from the beginning of the stream
            self._redis.xgroup_create(
                self._worker.input_stream, self._group, id="0", mkstream=True
            )
        except redis.exceptions.ResponseError as exc:
            if "BUSYGROUP" not in str(exc):
                raise

    def run(self) -> None:
        self._ensure_group()
        log.info(
            "worker_started",
            worker=self._worker.name,
            input=self._worker.input_stream,
            output=self._worker.output_stream,
            group=self._group,
        )

        # Start by re-delivering any messages pending from a previous crash.
        # Once the pending list is empty, switch to ">" for new messages.
        pending_cursor: str | None = "0"

        while True:
            read_id = pending_cursor if pending_cursor is not None else ">"
            result = self._redis.xreadgroup(
                self._group,
                _CONSUMER_NAME,
                {self._worker.input_stream: read_id},
                count=_BATCH_SIZE,
                block=None if pending_cursor is not None else _BLOCK_MS,
            )

            if not result or not result[0][1]:
                if pending_cursor is not None:
                    pending_cursor = None  # pending list drained, switch to live
                continue

            entries = result[0][1]
            emitted = 0
            for entry_id, fields in entries:
                record = self._worker.input_schema.model_validate_json(fields["data"])
                for out in self._worker.process(record):
                    self._xadd(out)
                    emitted += 1

            self._redis.xack(
                self._worker.input_stream, self._group, *[e[0] for e in entries]
            )

            self._records_read_total.labels(self._worker.name).inc(len(entries))
            self._records_emitted_total.labels(self._worker.name).inc(emitted)

            if emitted:
                log.info(
                    "worker_batch",
                    worker=self._worker.name,
                    read=len(entries),
                    emitted=emitted,
                    last_id=entries[-1][0],
                )

    def _xadd(self, record: BaseRecord) -> None:
        payload = orjson.dumps(record.model_dump(mode="json"))
        self._redis.xadd(
            self._worker.output_stream,
            {"data": payload},
            maxlen=self._maxlen,
            approximate=True,
        )
