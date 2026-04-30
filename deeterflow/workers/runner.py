import socket
from datetime import UTC, datetime
from typing import cast

import orjson
import redis
import structlog
from prometheus_client import REGISTRY, CollectorRegistry, Counter, Histogram

from deeterflow.schemas.base import BaseRecord
from deeterflow.storage.stream_depth import StreamDepthCollector
from deeterflow.validation import build_invalid_records_counter, validate_stream_entries
from deeterflow.workers.base import Worker

log = structlog.get_logger(__name__)

_BATCH_SIZE = 200
_BLOCK_MS = 1000

# Buckets cover sub-second (warm cache) through 10-minute (backfill lag).
_LAG_BUCKETS = (0.5, 1, 5, 10, 30, 60, 120, 300, 600)


class WorkerRunner:
    """Drives any Worker implementation: reads input stream, calls
    process(), writes outputs, acknowledges the batch.

    Offset tracking uses a Redis consumer group — the group's last-delivered
    position is the cursor. No extra Redis keys are needed.

    On startup the runner drains any unacknowledged messages from a previous
    crash (XREADGROUP with id "0") before switching to new ones (id ">"),
    giving at-least-once delivery on both the read and the write side.
    """

    def __init__(
        self,
        redis_client: redis.Redis,
        worker: Worker,
        maxlen: int,
        registry: CollectorRegistry = REGISTRY,
    ) -> None:
        self._redis = redis_client
        self._worker = worker
        self._maxlen = maxlen
        self._group = worker.name
        self._consumer = socket.gethostname()
        self._records_read_total = Counter(
            "deeterflow_worker_records_read_total",
            "Records consumed from the input stream",
            ["worker"],
            registry=registry,
        )
        self._records_emitted_total = Counter(
            "deeterflow_worker_records_emitted_total",
            "Records written to the output stream",
            ["worker"],
            registry=registry,
        )
        self._pipeline_lag_seconds = Histogram(
            "deeterflow_pipeline_lag_seconds",
            "Wall time from record event_time to processing in this worker, in seconds",
            ["worker"],
            buckets=_LAG_BUCKETS,
            registry=registry,
        )
        self._records_invalid_total = build_invalid_records_counter(registry)
        self._component_name = f"worker:{self._worker.name}"
        self._depth = StreamDepthCollector(redis_client, worker.input_stream, registry)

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
            consumer=self._consumer,
        )

        # Start by re-delivering any messages pending from a previous crash.
        # Once the pending list is empty, switch to ">" for new messages.
        pending_cursor: str | None = "0"

        while True:
            read_id = pending_cursor if pending_cursor is not None else ">"
            result = self._redis.xreadgroup(
                self._group,
                self._consumer,
                {self._worker.input_stream: read_id},
                count=_BATCH_SIZE,
                block=None if pending_cursor is not None else _BLOCK_MS,
            )
            result_typed = cast(
                list[tuple[bytes, list[tuple[bytes, dict[str, str]]]]], result
            ) if result else None

            self._depth.update_length()
            self._depth.update_pending(self._group)

            if not result_typed or not result_typed[0][1]:
                if pending_cursor is not None:
                    pending_cursor = None  # pending list drained, switch to live
                continue

            entries = result_typed[0][1]
            entries_typed: list[tuple[str, dict[str, str]]] = [
                (e[0].decode() if isinstance(e[0], bytes) else e[0], e[1])
                for e in entries
            ]
            emitted = 0
            now = datetime.now(UTC)
            for _entry_id, _fields, raw in validate_stream_entries(
                entries_typed,
                record_class=self._worker.input_schema,
                invalid_counter=self._records_invalid_total,
                component=self._component_name,
                stream=self._worker.input_stream,
            ):
                record = self._worker.input_schema.model_validate(raw)
                lag = (now - record.event_time).total_seconds()
                self._pipeline_lag_seconds.labels(self._worker.name).observe(lag)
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
                    stream_offset=entries[-1][0],
                )

    def _xadd(self, record: BaseRecord) -> None:
        payload = orjson.dumps(record.model_dump(mode="json"))
        self._redis.xadd(
            self._worker.output_stream,
            {"data": payload},
            maxlen=self._maxlen,
            approximate=True,
        )
