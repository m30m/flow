from typing import ClassVar

import pyarrow as pa
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.transforms import HourTransform
from pyiceberg.types import (
    ListType,
    NestedField,
    StringType,
    TimestamptzType,
)

from deeterflow.schemas.base import BaseRecord


class BlueskyPost(BaseRecord):
    did: str
    rkey: str
    cid: str
    text: str
    langs: list[str] = []

    # upstream_offsets stored as JSON string (map_ type is awkward in pyarrow)
    # nullable=False must match Iceberg schema required=True
    arrow_schema: ClassVar[pa.Schema] = pa.schema([
        pa.field("record_id", pa.string(), nullable=False),
        pa.field("event_time", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("ingested_at", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("produced_by", pa.string(), nullable=False),
        pa.field("code_sha", pa.string(), nullable=False),
        pa.field("upstream_offsets", pa.string(), nullable=False),
        pa.field("did", pa.string(), nullable=False),
        pa.field("rkey", pa.string(), nullable=False),
        pa.field("cid", pa.string(), nullable=False),
        pa.field("text", pa.string(), nullable=False),
        pa.field("langs", pa.list_(pa.string()), nullable=False),
    ])

    # Explicit field IDs let IcebergWriter skip the pyarrow_to_schema conversion.
    # event_time is field 2; the partition spec references it by source_id.
    iceberg_schema: ClassVar[Schema] = Schema(
        NestedField(1, "record_id", StringType(), required=True),
        NestedField(2, "event_time", TimestamptzType(), required=True),
        NestedField(3, "ingested_at", TimestamptzType(), required=True),
        NestedField(4, "produced_by", StringType(), required=True),
        NestedField(5, "code_sha", StringType(), required=True),
        NestedField(6, "upstream_offsets", StringType(), required=True),
        NestedField(7, "did", StringType(), required=True),
        NestedField(8, "rkey", StringType(), required=True),
        NestedField(9, "cid", StringType(), required=True),
        NestedField(10, "text", StringType(), required=True),
        NestedField(11, "langs", ListType(12, StringType(), element_required=False), required=True),
    )

    iceberg_partition_spec: ClassVar[PartitionSpec] = PartitionSpec(
        PartitionField(source_id=2, field_id=1000, transform=HourTransform(), name="event_hour")
    )
