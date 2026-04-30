from typing import ClassVar

import pyarrow as pa
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.transforms import HourTransform
from pyiceberg.types import NestedField, StringType

from deeterflow.schemas.base import BaseRecord


class KeywordPost(BaseRecord):
    """A social post that matched one or more tracked keywords.

    One BlueskyPost produces one KeywordPost per matched keyword. The
    record_id is '{source_record_id}/{keyword}' — deterministic so that
    reprocessing the same post yields the same ids.
    """

    keyword: str
    source_record_id: str
    did: str
    text: str

    arrow_schema: ClassVar[pa.Schema] = pa.schema(
        [
            *BaseRecord.base_arrow_fields,
            pa.field("keyword", pa.string(), nullable=False),
            pa.field("source_record_id", pa.string(), nullable=False),
            pa.field("did", pa.string(), nullable=False),
            pa.field("text", pa.string(), nullable=False),
        ]
    )

    iceberg_schema: ClassVar[Schema] = Schema(
        *BaseRecord.base_iceberg_fields,
        NestedField(6, "keyword", StringType(), required=True),
        NestedField(7, "source_record_id", StringType(), required=True),
        NestedField(8, "did", StringType(), required=True),
        NestedField(9, "text", StringType(), required=True),
    )

    iceberg_partition_spec: ClassVar[PartitionSpec] = PartitionSpec(
        PartitionField(
            source_id=BaseRecord.event_time_field_id,
            field_id=1000,
            transform=HourTransform(),
            name="event_hour",
        )
    )
