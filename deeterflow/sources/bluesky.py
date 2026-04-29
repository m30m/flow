import json
from collections.abc import AsyncIterator
from datetime import UTC, datetime
from typing import Any, ClassVar

import structlog
import websockets
from prometheus_client import Counter

from deeterflow.schemas.bluesky import BlueskyPost
from deeterflow.settings import settings

log = structlog.get_logger(__name__)

_POST_COLLECTION = "app.bsky.feed.post"

_records_total: Counter | None = None
_reconnects_total: Counter | None = None


class BlueskyFirehoseSource:
    """Bluesky Jetstream consumer.

    Jetstream is the JSON-over-WebSocket projection of the AT Protocol
    firehose, server-filtered to the post collection. Skipping the raw
    firehose drops the CBOR/CAR decoding tax without losing fidelity
    for our use case (text + author + time).
    """

    name: ClassVar[str] = "bluesky_firehose"
    output_stream: ClassVar[str] = "stream:bluesky_posts"
    schema: ClassVar[type[BlueskyPost]] = BlueskyPost

    @staticmethod
    def setup_metrics() -> None:
        global _records_total, _reconnects_total
        _records_total = Counter(
            "deeterflow_ingest_records_total",
            "Posts written to the Redis stream by the ingestor",
        )
        _reconnects_total = Counter(
            "deeterflow_ingest_reconnects_total",
            "WebSocket reconnections to Jetstream",
        )

    def __init__(self, url: str | None = None) -> None:
        base = url or settings.bluesky_jetstream_url
        self._url = f"{base}?wantedCollections={_POST_COLLECTION}"

    async def stream(self) -> AsyncIterator[BlueskyPost]:
        async for ws in websockets.connect(self._url, max_size=2**20, ping_interval=20):
            try:
                async for raw in ws:
                    msg = json.loads(raw)
                    post = self._parse(msg)
                    if post is not None:
                        if _records_total is not None:
                            _records_total.inc()
                        yield post
            except websockets.ConnectionClosed:
                log.warning("jetstream_disconnected")
                if _reconnects_total is not None:
                    _reconnects_total.inc()
                continue

    def _parse(self, msg: dict[str, Any]) -> BlueskyPost | None:
        if msg.get("kind") != "commit":
            return None
        commit = msg.get("commit") or {}
        if commit.get("operation") != "create":
            return None
        if commit.get("collection") != _POST_COLLECTION:
            return None
        record = commit.get("record") or {}
        text = record.get("text")
        if not isinstance(text, str):
            return None

        did = msg["did"]
        rkey = commit["rkey"]
        time_us = msg.get("time_us")
        event_time = (
            datetime.fromtimestamp(time_us / 1_000_000, tz=UTC)
            if isinstance(time_us, int)
            else datetime.now(UTC)
        )

        return BlueskyPost(
            record_id=f"{did}/{rkey}",
            event_time=event_time,
            produced_by=self.name,
            code_sha=settings.code_sha,
            did=did,
            rkey=rkey,
            cid=str(commit.get("cid", "")),
            text=text,
            langs=list(record.get("langs") or []),
        )
