from typing import cast

import redis
from prometheus_client import REGISTRY, CollectorRegistry, Gauge


class StreamDepthCollector:
    """Exposes Redis stream length and consumer-group pending count as Gauges.

    Values are updated each time the owning component's main loop ticks, so
    they reflect the state at the last iteration rather than strictly live.
    For 30-second batcher intervals this is accurate enough for alerting on
    stuck streams and large queues.
    """

    def __init__(
        self,
        redis_client: redis.Redis,
        stream_key: str,
        registry: CollectorRegistry = REGISTRY,
    ) -> None:
        self._redis = redis_client
        self._stream = stream_key
        self._stream_length = Gauge(
            "deeterflow_stream_length",
            "Number of entries currently in the Redis stream",
            ["stream"],
            registry=registry,
        )
        self._pending_messages = Gauge(
            "deeterflow_stream_pending",
            "Number of delivered-but-unacknowledged messages for a consumer group",
            ["stream", "group"],
            registry=registry,
        )

    def update_length(self) -> None:
        self._stream_length.labels(self._stream).set(cast(int, self._redis.xlen(self._stream)))

    def update_pending(self, group: str) -> None:
        try:
            info = cast(dict[str, int], self._redis.xpending(self._stream, group))
            self._pending_messages.labels(self._stream, group).set(info["pending"])
        except redis.exceptions.ResponseError:
            pass
