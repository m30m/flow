import asyncio
import logging

import redis.asyncio as redis
import structlog
import typer

from deeterflow.schemas.bluesky import BlueskyPost
from deeterflow.settings import settings
from deeterflow.sources.bluesky import BlueskyFirehoseSource
from deeterflow.storage.batcher import StreamBatcher
from deeterflow.storage.redis_stream import RedisStreamWriter
from deeterflow.storage.s3 import S3Writer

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
def ingest_bluesky() -> None:
    """Stream the Bluesky Jetstream into Redis."""
    _setup_logging()
    asyncio.run(_run())


async def _run() -> None:
    log = structlog.get_logger("ingest")
    source = BlueskyFirehoseSource()
    client = redis.from_url(settings.redis_url)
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


@app.command("batch")
def batch() -> None:
    """Flush Redis stream to Parquet on S3 (MinIO in dev)."""
    _setup_logging()
    asyncio.run(_run_batcher())


async def _run_batcher() -> None:
    client = redis.from_url(settings.redis_url, decode_responses=True)
    s3 = S3Writer(
        bucket=settings.s3_bucket,
        endpoint_url=settings.s3_endpoint_url,
        access_key=settings.s3_access_key,
        secret_key=settings.s3_secret_key,
        region=settings.s3_region,
    )
    batcher = StreamBatcher(
        redis_client=client,
        s3=s3,
        stream_key=BlueskyFirehoseSource.output_stream,
        arrow_schema=BlueskyPost.arrow_schema,
        group=settings.batcher_consumer_group,
        consumer=settings.batcher_consumer_name,
        bucket=settings.s3_bucket,
        flush_size=settings.batcher_flush_size,
        flush_interval=settings.batcher_flush_interval,
    )
    try:
        await batcher.run()
    finally:
        await client.aclose()


if __name__ == "__main__":
    app()
