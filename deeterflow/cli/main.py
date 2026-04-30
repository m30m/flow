import asyncio

import redis
import redis.asyncio as aioredis
import structlog
import typer

from deeterflow.metrics import setup
from deeterflow.registry import SOURCE_REGISTRY, STREAM_REGISTRY, WORKER_REGISTRY
from deeterflow.settings import settings
from deeterflow.storage.batcher import StreamBatcher
from deeterflow.storage.iceberg_writer import IcebergWriter, build_s3_catalog
from deeterflow.storage.redis_stream import RedisStreamWriter
from deeterflow.workers.runner import WorkerRunner

app = typer.Typer(no_args_is_help=True, add_completion=False)


@app.callback()
def _root() -> None:
    """deeterflow control plane."""


@app.command("ingest-bluesky")
def ingest_bluesky(
    metrics_port: int = typer.Option(
        settings.metrics_port, "--metrics-port", help="Prometheus metrics port"
    ),
) -> None:
    """Stream the Bluesky Jetstream into Redis."""
    setup(metrics_port)
    asyncio.run(_run())


async def _run() -> None:
    log = structlog.get_logger("ingest")
    source = SOURCE_REGISTRY["bluesky"]()
    client = aioredis.from_url(settings.redis_url)
    writer = RedisStreamWriter(client, source.output_stream, settings.redis_stream_maxlen)
    log.info(
        "ingest_started",
        source=source.name,
        stream=source.output_stream,
        maxlen=settings.redis_stream_maxlen,
    )
    count = 0
    last_offset = ""
    try:
        async for record in source.stream():
            last_offset = await writer.write(record)
            count += 1
            if count % 100 == 0:
                log.info("ingest_progress", count=count, stream_offset=last_offset)
    finally:
        log.info("ingest_stopped", count=count, stream_offset=last_offset)
        await client.aclose()


@app.command("batch")
def batch(
    stream: str = typer.Argument(
        help="Redis stream key to flush. Must be registered in STREAM_REGISTRY.",
    ),
    metrics_port: int = typer.Option(
        settings.metrics_port, "--metrics-port", help="Prometheus metrics port"
    ),
) -> None:
    """Flush a Redis stream to its Iceberg table on S3 (MinIO in dev)."""
    setup(metrics_port)
    if stream not in STREAM_REGISTRY:
        known = ", ".join(sorted(STREAM_REGISTRY))
        typer.echo(f"Unknown stream '{stream}'. Registered: {known}", err=True)
        raise typer.Exit(1)
    record_class, table_name = STREAM_REGISTRY[stream]
    client = redis.from_url(settings.redis_url, decode_responses=True)
    catalog = build_s3_catalog(
        catalog_uri=settings.iceberg_catalog_uri,
        bucket=settings.s3_bucket,
        s3_endpoint=settings.s3_endpoint_url,
        s3_access_key=settings.s3_access_key,
        s3_secret_key=settings.s3_secret_key,
    )
    iceberg = IcebergWriter(
        catalog=catalog,
        namespace=settings.iceberg_namespace,
        table_name=table_name,
        record_class=record_class,
    )
    batcher = StreamBatcher(
        redis_client=client,
        iceberg=iceberg,
        stream_key=stream,
        record_class=record_class,
        flush_size=settings.batcher_flush_size,
        flush_interval=settings.batcher_flush_interval,
    )
    try:
        batcher.run()
    finally:
        client.close()


@app.command("run-worker")
def run_worker(
    worker_name: str = typer.Argument(
        help="Worker to run. Registered: " + ", ".join(sorted(WORKER_REGISTRY)),
    ),
    metrics_port: int = typer.Option(
        settings.metrics_port, "--metrics-port", help="Prometheus metrics port"
    ),
) -> None:
    """Run a derived-signal worker (reads one Redis stream, writes another)."""
    setup(metrics_port)
    if worker_name not in WORKER_REGISTRY:
        known = ", ".join(sorted(WORKER_REGISTRY))
        typer.echo(f"Unknown worker: {worker_name!r}. Registered: {known}", err=True)
        raise typer.Exit(1)
    client = redis.from_url(settings.redis_url, decode_responses=True)
    worker = WORKER_REGISTRY[worker_name]()
    runner = WorkerRunner(client, worker, settings.redis_stream_maxlen)
    try:
        runner.run()
    finally:
        client.close()


@app.command("query")
def query(
    sql: str = typer.Argument(
        help="SQL to run. Registered tables are pre-wired as views: "
        + ", ".join(sorted(t for _, t in STREAM_REGISTRY.values())),
    ),
) -> None:
    """Query Iceberg tables via DuckDB. Use table names directly — no S3 paths needed.

    Examples:
      deeterflow query "SELECT count(*) FROM bluesky_posts"
      deeterflow query "SELECT ticker, count(*) FROM mentions GROUP BY 1 ORDER BY 2 DESC LIMIT 10"
      deeterflow query "SELECT * FROM mentions WHERE ticker = 'NVDA' LIMIT 20"
    """
    from urllib.parse import urlparse

    import duckdb

    parsed = urlparse(settings.s3_endpoint_url)
    endpoint = parsed.netloc
    use_ssl = str(parsed.scheme == "https").lower()

    con = duckdb.connect()
    con.execute("INSTALL iceberg")
    con.execute("LOAD iceberg")
    # Values come from settings (env/config), not user input, so f-string interpolation is safe.
    con.execute(f"SET s3_endpoint='{endpoint}'")
    con.execute(f"SET s3_use_ssl={use_ssl}")
    con.execute("SET s3_url_style='path'")
    con.execute(f"SET s3_access_key_id='{settings.s3_access_key}'")
    con.execute(f"SET s3_secret_access_key='{settings.s3_secret_key}'")
    con.execute("SET unsafe_enable_version_guessing=true")

    for _, table_name in STREAM_REGISTRY.values():
        path = f"s3://{settings.s3_bucket}/warehouse/{settings.iceberg_namespace}/{table_name}"
        con.execute(
            f"CREATE VIEW IF NOT EXISTS {table_name} AS SELECT * FROM iceberg_scan('{path}')"
        )

    con.sql(sql).show(max_width=200)


if __name__ == "__main__":
    app()
