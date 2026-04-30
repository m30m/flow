"""Integration tests for WorkerRunner using a real Redis instance.

These tests verify consumer group behaviour: pending drain on restart,
at-least-once delivery, and correct output stream writes.
"""

import socket
import threading
from datetime import UTC, datetime

import orjson
import pytest
import redis
from prometheus_client import CollectorRegistry

from deeterflow.schemas.bluesky import BlueskyPost
from deeterflow.workers.cashtag import CashtagMentionWorker
from deeterflow.workers.runner import WorkerRunner


def _post_payload(text: str, record_id: str) -> str:
    post = BlueskyPost(
        record_id=record_id,
        event_time=datetime(2024, 1, 1, tzinfo=UTC),
        produced_by="test",
        code_sha="test",
        did="did:test:x",
        rkey=record_id.split("/")[-1],
        cid="cid1",
        text=text,
        langs=["en"],
    )
    return orjson.dumps(post.model_dump(mode="json")).decode()


def _make_worker(input_stream: str, output_stream: str) -> CashtagMentionWorker:
    """Subclass with test-specific stream keys; leaves the original class clean."""

    class _TestWorker(CashtagMentionWorker):
        pass

    _TestWorker.input_stream = input_stream  # type: ignore[assignment]
    _TestWorker.output_stream = output_stream  # type: ignore[assignment]
    return _TestWorker()


def _run_and_drain(
    client: redis.Redis,
    input_stream: str,
    output_stream: str,
    registry: CollectorRegistry,
    timeout: float = 3.0,
) -> None:
    worker = _make_worker(input_stream, output_stream)
    runner = WorkerRunner(client, worker, maxlen=10_000, registry=registry)
    t = threading.Thread(target=runner.run, daemon=True)
    t.start()
    t.join(timeout=timeout)


@pytest.mark.filterwarnings("ignore::pytest.PytestUnhandledThreadExceptionWarning")
def test_emits_mentions_for_known_tickers(
    redis_client: redis.Redis, metrics_registry: CollectorRegistry
) -> None:
    inp, out = "stream:t_input_1", "stream:t_output_1"
    redis_client.delete(inp, out)

    redis_client.xadd(inp, {"data": _post_payload("$NVDA to the moon", "t/r1")})
    redis_client.xadd(inp, {"data": _post_payload("no tickers here", "t/r2")})

    _run_and_drain(redis_client, inp, out, metrics_registry)

    entries = redis_client.xrange(out)
    assert len(entries) == 1
    mention = orjson.loads(entries[0][1]["data"])
    assert mention["ticker"] == "NVDA"
    assert mention["source_record_id"] == "t/r1"
    redis_client.delete(inp, out)


@pytest.mark.filterwarnings("ignore::pytest.PytestUnhandledThreadExceptionWarning")
def test_all_messages_acknowledged_after_processing(
    redis_client: redis.Redis, metrics_registry: CollectorRegistry
) -> None:
    inp, out = "stream:t_input_2", "stream:t_output_2"
    redis_client.delete(inp, out)

    redis_client.xadd(inp, {"data": _post_payload("$SPY rally", "t/r1")})
    redis_client.xadd(inp, {"data": _post_payload("$ETH breakout", "t/r2")})

    _run_and_drain(redis_client, inp, out, metrics_registry)

    info = redis_client.xinfo_groups(inp)
    assert info[0]["pending"] == 0
    redis_client.delete(inp, out)


@pytest.mark.filterwarnings("ignore::pytest.PytestUnhandledThreadExceptionWarning")
def test_pending_messages_reprocessed_on_restart(
    redis_client: redis.Redis, metrics_registry: CollectorRegistry
) -> None:
    inp, out = "stream:t_input_3", "stream:t_output_3"
    redis_client.delete(inp, out)

    redis_client.xadd(inp, {"data": _post_payload("$BTC dip", "t/r1")})
    # Simulate crash: create group and deliver to this host's consumer without acking.
    # The consumer name matches what WorkerRunner will use (socket.gethostname()).
    redis_client.xgroup_create(inp, "cashtag_mentions", id="0", mkstream=False)
    redis_client.xreadgroup("cashtag_mentions", socket.gethostname(), {inp: ">"}, count=1)

    _run_and_drain(redis_client, inp, out, metrics_registry)

    entries = redis_client.xrange(out)
    assert len(entries) == 1
    mention = orjson.loads(entries[0][1]["data"])
    assert mention["ticker"] == "BTC"
    redis_client.delete(inp, out)
