import structlog
from prometheus_client import Counter, Histogram, start_http_server

log = structlog.get_logger(__name__)

# ingest-bluesky
ingest_records_total = Counter(
    "deeterflow_ingest_records_total",
    "Posts written to the Redis stream by the ingestor",
)
ingest_reconnects_total = Counter(
    "deeterflow_ingest_reconnects_total",
    "WebSocket reconnections to Jetstream",
)

# batch
batcher_records_flushed_total = Counter(
    "deeterflow_batcher_records_flushed_total",
    "Records committed to Iceberg",
    ["stream"],
)
batcher_flush_duration_seconds = Histogram(
    "deeterflow_batcher_flush_duration_seconds",
    "Wall time to commit one batch to Iceberg, in seconds",
    ["stream"],
)
batcher_flush_errors_total = Counter(
    "deeterflow_batcher_flush_errors_total",
    "Iceberg commit failures",
    ["stream"],
)

# run-worker
worker_records_read_total = Counter(
    "deeterflow_worker_records_read_total",
    "Records consumed from the input stream",
    ["worker"],
)
worker_records_emitted_total = Counter(
    "deeterflow_worker_records_emitted_total",
    "Records written to the output stream",
    ["worker"],
)


def start_metrics_server(port: int) -> None:
    start_http_server(port)
    log.info("metrics_server_started", port=port)
