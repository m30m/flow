"""Tests for the shared stream validation utility."""

from datetime import UTC, datetime

import orjson
from prometheus_client import CollectorRegistry

from deeterflow.schemas.bluesky import BlueskyPost
from deeterflow.validation import build_invalid_records_counter, validate_stream_entries


def _entry(data_str: str, entry_id: str = "id-1") -> tuple[str, dict[str, str]]:
    return (entry_id, {"data": data_str})


def _valid_entry(text: str, record_id: str) -> str:
    """Return the JSON string for a valid BlueskyPost."""
    post = BlueskyPost(
        record_id=record_id,
        event_time=datetime(2024, 1, 1, 12, 0, tzinfo=UTC),
        produced_by="test",
        code_sha="test",
        did="did:test:x",
        rkey=record_id.split("/")[-1],
        cid="cid1",
        text=text,
        langs=["en"],
    )
    return orjson.dumps(post.model_dump(mode="json")).decode()


def test_valid_entry_is_yielded() -> None:
    entries = [_entry(_valid_entry("hello", "t/r1"), entry_id="r1")]
    results = list(validate_stream_entries(entries, BlueskyPost))
    assert len(results) == 1
    entry_id, _, raw = results[0]
    assert entry_id == "r1"
    assert raw["text"] == "hello"


def test_malformed_entry_is_skipped() -> None:
    entries = [_entry('{"bad": "json"}')]
    results = list(validate_stream_entries(entries, BlueskyPost))
    assert results == []


def test_mixed_valid_and_invalid() -> None:
    entries = [
        _entry('{"bad": "json"}', entry_id="r1"),
        _entry(_valid_entry("ok", "t/r2"), entry_id="r2"),
        _entry("not json at all", entry_id="r3"),
    ]
    results = list(validate_stream_entries(entries, BlueskyPost))
    assert len(results) == 1
    assert results[0][0] == "r2"
    assert results[0][2]["text"] == "ok"


def test_invalid_records_counter_is_incremented() -> None:
    reg = CollectorRegistry()
    counter = build_invalid_records_counter(reg)
    entries = [
        _entry('{"bad": "json"}', entry_id="r1"),
        _entry('{"also": "bad"}', entry_id="r2"),
    ]
    list(validate_stream_entries(entries, BlueskyPost, counter, "my_component", "my_stream"))
    samples = list(reg.collect())
    for sample in samples:
        for s in sample.samples:
            assert s.value == 2
            assert s.labels["component"] == "my_component"
            assert s.labels["stream"] == "my_stream"
            break
