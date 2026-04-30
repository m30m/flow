"""Integration test for StreamBatcher using a local-filesystem Iceberg catalog.

PyIceberg supports `file://` warehouses natively via FileIO, so we can exercise
the full batcher → IcebergWriter → Parquet path without MinIO or S3 mocks.
The catalog is a SQLite DB in tmp_path; the warehouse is a directory.
"""

import threading
import time
from datetime import UTC, datetime
from pathlib import Path

import orjson
import pytest
import redis
from prometheus_client import CollectorRegistry
from pyiceberg.catalog.sql import SqlCatalog

from deeterflow.schemas.bluesky import BlueskyPost
from deeterflow.storage.batcher import StreamBatcher
from deeterflow.storage.iceberg_writer import IcebergWriter


@pytest.fixture
def local_catalog(tmp_path: Path) -> SqlCatalog:
    warehouse = tmp_path / "warehouse"
    warehouse.mkdir()
    return SqlCatalog(
        "test",
        uri=f"sqlite:///{tmp_path}/catalog.db",
        warehouse=f"file://{warehouse}",
    )


def _post_payload(text: str, record_id: str) -> str:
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


@pytest.mark.filterwarnings("ignore::pytest.PytestUnhandledThreadExceptionWarning")
def test_batcher_writes_records_to_iceberg(
    redis_client: redis.Redis,
    local_catalog: SqlCatalog,
    metrics_registry: CollectorRegistry,
) -> None:
    stream = "stream:t_batcher_1"
    redis_client.delete(stream)

    redis_client.xadd(stream, {"data": _post_payload("hello world", "t/r1")})
    redis_client.xadd(stream, {"data": _post_payload("second post", "t/r2")})
    redis_client.xadd(stream, {"data": _post_payload("third post", "t/r3")})

    iceberg = IcebergWriter(
        catalog=local_catalog,
        namespace="test_ns",
        table_name="bluesky_posts",
        record_class=BlueskyPost,
    )
    batcher = StreamBatcher(
        redis_client=redis_client,
        iceberg=iceberg,
        stream_key=stream,
        record_class=BlueskyPost,
        flush_size=3,
        flush_interval=2.0,
        registry=metrics_registry,
    )

    t = threading.Thread(target=batcher.run, daemon=True)
    t.start()
    # Give the batcher time to fill its batch and commit one snapshot
    time.sleep(3)

    table = local_catalog.load_table(("test_ns", "bluesky_posts"))
    rows = table.scan().to_arrow().to_pylist()
    assert len(rows) == 3
    assert {r["text"] for r in rows} == {"hello world", "second post", "third post"}
    assert {r["record_id"] for r in rows} == {"t/r1", "t/r2", "t/r3"}
    redis_client.delete(stream)


@pytest.mark.filterwarnings("ignore::pytest.PytestUnhandledThreadExceptionWarning")
def test_batcher_records_offset_in_table_properties(
    redis_client: redis.Redis,
    local_catalog: SqlCatalog,
    metrics_registry: CollectorRegistry,
) -> None:
    stream = "stream:t_batcher_2"
    redis_client.delete(stream)

    redis_client.xadd(stream, {"data": _post_payload("x", "t/r1")})
    redis_client.xadd(stream, {"data": _post_payload("y", "t/r2")})

    iceberg = IcebergWriter(
        catalog=local_catalog,
        namespace="test_ns",
        table_name="bluesky_posts_offset",
        record_class=BlueskyPost,
    )
    batcher = StreamBatcher(
        redis_client=redis_client,
        iceberg=iceberg,
        stream_key=stream,
        record_class=BlueskyPost,
        flush_size=2,
        flush_interval=1.0,
        registry=metrics_registry,
    )
    t = threading.Thread(target=batcher.run, daemon=True)
    t.start()
    time.sleep(2)

    table = local_catalog.load_table(("test_ns", "bluesky_posts_offset"))
    # The cursor should equal the last-written entry id.
    assert table.properties.get("last_stream_offset", "0-0") != "0-0"
    redis_client.delete(stream)


@pytest.mark.filterwarnings("ignore::pytest.PytestUnhandledThreadExceptionWarning")
def test_batcher_skips_invalid_records(
    redis_client: redis.Redis,
    local_catalog: SqlCatalog,
    metrics_registry: CollectorRegistry,
) -> None:
    """Malformed records mid-stream are skipped; cursor still advances."""
    stream = "stream:t_batcher_invalid"
    redis_client.delete(stream)

    redis_client.xadd(stream, {"data": _post_payload("first", "t/r1")})
    redis_client.xadd(stream, {"data": '{"bad": "json"}'})
    redis_client.xadd(stream, {"data": _post_payload("last", "t/r3")})

    iceberg = IcebergWriter(
        catalog=local_catalog,
        namespace="test_ns",
        table_name="bluesky_posts_invalid",
        record_class=BlueskyPost,
    )
    batcher = StreamBatcher(
        redis_client=redis_client,
        iceberg=iceberg,
        stream_key=stream,
        record_class=BlueskyPost,
        flush_size=5,
        flush_interval=2.0,
        registry=metrics_registry,
    )

    t = threading.Thread(target=batcher.run, daemon=True)
    t.start()
    time.sleep(3)

    table = local_catalog.load_table(("test_ns", "bluesky_posts_invalid"))
    rows = table.scan().to_arrow().to_pylist()
    assert len(rows) == 2
    assert {r["text"] for r in rows} == {"first", "last"}
    assert table.properties.get("last_stream_offset", "0-0") != "0-0"
    redis_client.delete(stream)


@pytest.mark.filterwarnings("ignore::pytest.PytestUnhandledThreadExceptionWarning")
def test_batcher_advances_cursor_when_all_records_invalid(
    redis_client: redis.Redis,
    local_catalog: SqlCatalog,
    metrics_registry: CollectorRegistry,
) -> None:
    """Cursor advances in Iceberg even when every record in the batch is invalid."""
    stream = "stream:t_batcher_all_invalid"
    redis_client.delete(stream)

    redis_client.xadd(stream, {"data": '{"bad": "json"}'})
    redis_client.xadd(stream, {"data": '{"also_bad": true}'})

    iceberg = IcebergWriter(
        catalog=local_catalog,
        namespace="test_ns",
        table_name="bluesky_posts_all_invalid",
        record_class=BlueskyPost,
    )
    batcher = StreamBatcher(
        redis_client=redis_client,
        iceberg=iceberg,
        stream_key=stream,
        record_class=BlueskyPost,
        flush_size=2,
        flush_interval=2.0,
        registry=metrics_registry,
    )

    t = threading.Thread(target=batcher.run, daemon=True)
    t.start()
    time.sleep(3)

    table = local_catalog.load_table(("test_ns", "bluesky_posts_all_invalid"))
    rows = table.scan().to_arrow().to_pylist()
    assert len(rows) == 0
    # Cursor must advance so a restart does not re-read the malformed records.
    assert table.properties.get("last_stream_offset", "0-0") != "0-0"
    redis_client.delete(stream)
