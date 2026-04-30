from typing import ClassVar

import pyarrow as pa
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.transforms import HourTransform
from pyiceberg.types import NestedField, StringType

from deeterflow.schemas.base import BaseRecord


class Mention(BaseRecord):
    """A single cashtag extracted from a social post.

    One BlueskyPost produces one Mention per unique ticker found in its
    text. The record_id is '{source_record_id}/{ticker}' — deterministic
    so that reprocessing the same post yields the same mention ids.
    """

    ticker: str
    source_record_id: str
    did: str
    text: str

    arrow_schema: ClassVar[pa.Schema] = pa.schema(
        [
            *BaseRecord.base_arrow_fields,
            pa.field("ticker", pa.string(), nullable=False),
            pa.field("source_record_id", pa.string(), nullable=False),
            pa.field("did", pa.string(), nullable=False),
            pa.field("text", pa.string(), nullable=False),
        ]
    )

    iceberg_schema: ClassVar[Schema] = Schema(
        *BaseRecord.base_iceberg_fields,
        NestedField(6, "ticker", StringType(), required=True),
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
