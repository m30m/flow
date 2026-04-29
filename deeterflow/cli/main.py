import asyncio
import logging

import redis
import redis.asyncio as aioredis
import structlog
import typer

from deeterflow.metrics import start_metrics_server
from deeterflow.settings import settings

app = typer.Typer(no_args_is_help=True, add_completion=False)


@app.callback()
def _root() -> None:
    """deeterflow control plane."""


def _setup_logging() -> None:
    logging.basicConfig(level=getattr(logging, settings.log_level.upper(), logging.INFO))
    structlog.configure(
        processors=[
            structlog.contextvars.merge_contextvars,
            structlog.processors.add_log_level,
            structlog.processors.TimeStamper(fmt="iso"),
            structlog.processors.JSONRenderer(),
        ]
    )


@app.command("ingest-bluesky")
def ingest_bluesky(
    metrics_port: int = typer.Option(
        settings.metrics_port_ingest, "--metrics-port", help="Prometheus metrics port"
    ),
) -> None:
    """Stream the Bluesky Jetstream into Redis."""
    from deeterflow.sources.bluesky import BlueskyFirehoseSource
    from deeterflow.storage.redis_stream import RedisStreamWriter

    _setup_logging()
    start_metrics_server(metrics_port)

    async def _run() -> None:
        log = structlog.get_logger("ingest")
        source = BlueskyFirehoseSource()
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
                    log.info("ingest_progress", count=count, last_offset=last_offset)
        finally:
            log.info("ingest_stopped", count=count, last_offset=last_offset)
            await client.aclose()

    asyncio.run(_run())


@app.command("batch")
def batch(
    stream: str = typer.Argument(
        "stream:bluesky_posts",
        help="Redis stream key to flush. Must be registered in STREAM_REGISTRY.",
    ),
    metrics_port: int = typer.Option(
        settings.metrics_port_batcher, "--metrics-port", help="Prometheus metrics port"
    ),
) -> None:
    """Flush a Redis stream to its Iceberg table on S3 (MinIO in dev)."""
    from deeterflow.registry import STREAM_REGISTRY
    from deeterflow.storage.batcher import StreamBatcher
    from deeterflow.storage.iceberg_writer import IcebergWriter, build_catalog

    _setup_logging()
    if stream not in STREAM_REGISTRY:
        known = ", ".join(sorted(STREAM_REGISTRY))
        typer.echo(f"Unknown stream '{stream}'. Registered: {known}", err=True)
        raise typer.Exit(1)
    start_metrics_server(metrics_port)
    record_class, table_name = STREAM_REGISTRY[stream]
    client = redis.from_url(settings.redis_url, decode_responses=True)
    catalog = build_catalog(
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
        bucket=settings.s3_bucket,
        s3_endpoint=settings.s3_endpoint_url,
        s3_access_key=settings.s3_access_key,
        s3_secret_key=settings.s3_secret_key,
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
        "cashtag",
        help="Worker to run. Currently only 'cashtag' is supported.",
    ),
    metrics_port: int = typer.Option(
        settings.metrics_port_worker, "--metrics-port", help="Prometheus metrics port"
    ),
) -> None:
    """Run a derived-signal worker (reads one Redis stream, writes another)."""
    from deeterflow.workers.cashtag import CashtagMentionWorker
    from deeterflow.workers.runner import WorkerRunner

    _setup_logging()
    if worker_name != "cashtag":
        typer.echo(f"Unknown worker: {worker_name}", err=True)
        raise typer.Exit(1)
    start_metrics_server(metrics_port)
    client = redis.from_url(settings.redis_url, decode_responses=True)
    worker = CashtagMentionWorker()
    runner = WorkerRunner(client, worker, settings.redis_stream_maxlen)
    try:
        runner.run()
    finally:
        client.close()


if __name__ == "__main__":
    app()
