from datetime import UTC, datetime

from pydantic import BaseModel, ConfigDict, Field


class BaseRecord(BaseModel):
    """Common envelope for every record flowing through the pipeline.

    Lineage fields make any row traceable to the worker, code version,
    and upstream offsets that produced it.
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    record_id: str
    event_time: datetime
    ingested_at: datetime = Field(default_factory=lambda: datetime.now(UTC))
    produced_by: str
    code_sha: str
    upstream_offsets: dict[str, str] = Field(default_factory=dict)
