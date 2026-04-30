from typing import ClassVar

import pyarrow as pa
from pydantic import Field
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.transforms import HourTransform
from pyiceberg.types import ListType, NestedField, StringType

from deeterflow.schemas.base import BaseRecord


class BlueskyPost(BaseRecord):
    did: str
    rkey: str
    cid: str
    text: str
    langs: list[str] = Field(default_factory=list)

    arrow_schema: ClassVar[pa.Schema] = pa.schema(
        [
            *BaseRecord.base_arrow_fields,
            pa.field("did", pa.string(), nullable=False),
            pa.field("rkey", pa.string(), nullable=False),
            pa.field("cid", pa.string(), nullable=False),
            pa.field("text", pa.string(), nullable=False),
            pa.field("langs", pa.list_(pa.string()), nullable=False),
        ]
    )

    iceberg_schema: ClassVar[Schema] = Schema(
        *BaseRecord.base_iceberg_fields,
        NestedField(6, "did", StringType(), required=True),
        NestedField(7, "rkey", StringType(), required=True),
        NestedField(8, "cid", StringType(), required=True),
        NestedField(9, "text", StringType(), required=True),
        NestedField(10, "langs", ListType(11, StringType(), element_required=False), required=True),
    )

    iceberg_partition_spec: ClassVar[PartitionSpec] = PartitionSpec(
        PartitionField(
            source_id=BaseRecord.event_time_field_id,
            field_id=1000,
            transform=HourTransform(),
            name="event_hour",
        )
    )
