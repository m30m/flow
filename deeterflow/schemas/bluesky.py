from typing import ClassVar

import pyarrow as pa

from deeterflow.schemas.base import BaseRecord


class BlueskyPost(BaseRecord):
    did: str
    rkey: str
    cid: str
    text: str
    langs: list[str] = []

    # upstream_offsets stored as JSON string (map_ type is awkward in pyarrow)
    arrow_schema: ClassVar[pa.Schema] = pa.schema([
        pa.field("record_id", pa.string()),
        pa.field("event_time", pa.timestamp("us", tz="UTC")),
        pa.field("ingested_at", pa.timestamp("us", tz="UTC")),
        pa.field("produced_by", pa.string()),
        pa.field("code_sha", pa.string()),
        pa.field("upstream_offsets", pa.string()),
        pa.field("did", pa.string()),
        pa.field("rkey", pa.string()),
        pa.field("cid", pa.string()),
        pa.field("text", pa.string()),
        pa.field("langs", pa.list_(pa.string())),
    ])
