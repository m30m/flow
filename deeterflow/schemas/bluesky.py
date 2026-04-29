from typing import ClassVar

import pyarrow as pa
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.transforms import HourTransform
from pyiceberg.types import ListType, NestedField, StringType

from deeterflow.schemas.base import (
    BASE_ARROW_FIELDS,
    BASE_ICEBERG_FIELDS,
    EVENT_TIME_FIELD_ID,
    BaseRecord,
)


class BlueskyPost(BaseRecord):
    did: str
    rkey: str
    cid: str
    text: str
    langs: list[str] = []

    arrow_schema: ClassVar[pa.Schema] = pa.schema([
        *BASE_ARROW_FIELDS,
        pa.field("did", pa.string(), nullable=False),
        pa.field("rkey", pa.string(), nullable=False),
        pa.field("cid", pa.string(), nullable=False),
        pa.field("text", pa.string(), nullable=False),
        pa.field("langs", pa.list_(pa.string()), nullable=False),
    ])

    iceberg_schema: ClassVar[Schema] = Schema(
        *BASE_ICEBERG_FIELDS,
        NestedField(6, "did", StringType(), required=True),
        NestedField(7, "rkey", StringType(), required=True),
        NestedField(8, "cid", StringType(), required=True),
        NestedField(9, "text", StringType(), required=True),
        NestedField(10, "langs", ListType(11, StringType(), element_required=False), required=True),
    )

    iceberg_partition_spec: ClassVar[PartitionSpec] = PartitionSpec(
        PartitionField(source_id=EVENT_TIME_FIELD_ID, field_id=1000, transform=HourTransform(), name="event_hour")
    )
