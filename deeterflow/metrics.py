import logging

import structlog
from prometheus_client import start_http_server

from deeterflow.settings import settings

log = structlog.get_logger(__name__)


def setup_logging() -> None:
    logging.basicConfig(level=getattr(logging, settings.log_level.upper(), logging.INFO))
    structlog.configure(
        processors=[
            structlog.contextvars.merge_contextvars,
            structlog.processors.add_log_level,
            structlog.processors.ExceptionRenderer(),
            structlog.processors.TimeStamper(fmt="iso"),
            structlog.processors.JSONRenderer(),
        ]
    )


def start_metrics_server(port: int) -> None:
    start_http_server(port)
    log.info("metrics_server_started", port=port)


def setup(port: int) -> None:
    """Configure structured logging and start the Prometheus metrics server."""
    setup_logging()
    start_metrics_server(port)
