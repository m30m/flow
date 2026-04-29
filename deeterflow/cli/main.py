import asyncio
import logging

import redis.asyncio as redis
import structlog
import typer

from deeterflow.settings import settings
from deeterflow.sources.bluesky import BlueskyFirehoseSource
from deeterflow.storage.redis_stream import RedisStreamWriter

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


if __name__ == "__main__":
    app()
