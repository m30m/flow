import structlog
from prometheus_client import start_http_server

log = structlog.get_logger(__name__)


def start_metrics_server(port: int) -> None:
    start_http_server(port)
    log.info("metrics_server_started", port=port)
