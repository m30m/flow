from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    redis_url: str = "redis://localhost:6379/0"
    redis_stream_maxlen: int = 1_000_000

    bluesky_jetstream_url: str = "wss://jetstream2.us-east.bsky.network/subscribe"

    s3_endpoint_url: str = "http://localhost:9000"
    s3_access_key: str = "minioadmin"
    s3_secret_key: str = "minioadmin"
    s3_bucket: str = "deeterflow"
    s3_region: str = "us-east-1"

    iceberg_catalog_uri: str = "postgresql+psycopg2://deeterflow:deeterflow@localhost:5432/deeterflow"
    iceberg_namespace: str = "deeterflow"

    batcher_flush_size: int = 500
    batcher_flush_interval: float = 30.0

    code_sha: str = "dev"
    log_level: str = "INFO"

    metrics_port_ingest: int = 9101
    metrics_port_batcher: int = 9102
    metrics_port_worker: int = 9103


settings = Settings()
