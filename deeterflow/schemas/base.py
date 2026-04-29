from datetime import UTC, datetime
from typing import ClassVar

import pyarrow as pa
from pydantic import BaseModel, ConfigDict, Field
from pyiceberg.schema import Schema
from pyiceberg.types import NestedField, StringType, TimestamptzType


class BaseRecord(BaseModel):
    """Common envelope for every record flowing through the pipeline.

    Every record — whether from a raw source or a derived signal worker —
    carries these fields. Together they make any row traceable back to
    the exact worker, code version, and upstream stream positions that
    produced it.
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    record_id: str = Field(
        description=(
            "Globally unique, stable identifier for this record. "
            "For source records, constructed from source-native IDs "
            "(e.g. '{did}/{rkey}' for Bluesky) so that re-ingesting "
            "the same event produces the same id. "
            "For derived records, a deterministic hash of the input record ids."
        )
    )
    event_time: datetime = Field(
        description=(
            "When the underlying event occurred in the source system, "
            "as reported by that system. Always timezone-aware UTC. "
            "Used for Iceberg partitioning and all time-range queries. "
            "May differ from ingested_at due to source clock skew or "
            "processing lag."
        )
    )
    ingested_at: datetime = Field(
        default_factory=lambda: datetime.now(UTC),
        description=(
            "When this record was constructed by our worker, measured "
            "by the local clock. Always timezone-aware UTC. "
            "The delta (ingested_at - event_time) is the end-to-end "
            "latency for this record."
        ),
    )
    produced_by: str = Field(
        description=(
            "Name of the source or worker that created this record. "
            "Matches Source.name or Worker.name. "
            "Used as the 'source=' partition prefix in storage."
        )
    )
    code_sha: str = Field(
        description=(
            "Git SHA of the codebase when this record was produced. "
            "Set from settings.code_sha at worker startup (defaults to 'dev'). "
            "Lets you detect records produced by different code versions "
            "and re-process when logic changes."
        )
    )
    upstream_offsets: dict[str, str] = Field(
        default_factory=dict,
        description=(
            "Maps each input Redis stream name to the stream offset of "
            "the last message consumed to produce this record. "
            "Empty for source records (no upstream). "
            "For derived workers, enables exact replay: given a record, "
            "you can locate the precise upstream messages that produced it."
        ),
    )

    # Shared schema fragments. Subclasses extend these to build their
    # full storage schemas. upstream_offsets is excluded: source records
    # always have {}, and derived records include it in their own schemas.
    base_arrow_fields: ClassVar[list[pa.Field]] = [
        pa.field("record_id", pa.string(), nullable=False),
        pa.field("event_time", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("ingested_at", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("produced_by", pa.string(), nullable=False),
        pa.field("code_sha", pa.string(), nullable=False),
    ]

    # field_id=2 is event_time; partition specs reference it by this id.
    event_time_field_id: ClassVar[int] = 2

    base_iceberg_fields: ClassVar[list[NestedField]] = [
        NestedField(1, "record_id", StringType(), required=True),
        NestedField(2, "event_time", TimestamptzType(), required=True),
        NestedField(3, "ingested_at", TimestamptzType(), required=True),
        NestedField(4, "produced_by", StringType(), required=True),
        NestedField(5, "code_sha", StringType(), required=True),
    ]
