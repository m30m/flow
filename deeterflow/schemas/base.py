from datetime import UTC, datetime

import pyarrow as pa
from pydantic import BaseModel, ConfigDict, Field
from pyiceberg.schema import Schema
from pyiceberg.types import NestedField, StringType, TimestamptzType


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


# Arrow and Iceberg schema fragments for the BaseRecord fields.
# Subclasses extend these to build their full storage schemas.
# upstream_offsets is intentionally excluded: source records always
# have {}, and derived records should include it in their own schemas
# with actual values.
BASE_ARROW_FIELDS: list[pa.Field] = [
    pa.field("record_id", pa.string(), nullable=False),
    pa.field("event_time", pa.timestamp("us", tz="UTC"), nullable=False),
    pa.field("ingested_at", pa.timestamp("us", tz="UTC"), nullable=False),
    pa.field("produced_by", pa.string(), nullable=False),
    pa.field("code_sha", pa.string(), nullable=False),
]

# field_id=2 is event_time; partition specs reference it by this id.
EVENT_TIME_FIELD_ID = 2

BASE_ICEBERG_FIELDS: list[NestedField] = [
    NestedField(1, "record_id", StringType(), required=True),
    NestedField(2, "event_time", TimestamptzType(), required=True),
    NestedField(3, "ingested_at", TimestamptzType(), required=True),
    NestedField(4, "produced_by", StringType(), required=True),
    NestedField(5, "code_sha", StringType(), required=True),
]
