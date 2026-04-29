from deeterflow.schemas.base import BaseRecord
from deeterflow.schemas.bluesky import BlueskyPost
from deeterflow.schemas.mentions import Mention

# Maps Redis stream key → (record class, Iceberg table name).
# Add a new entry here whenever a new stream is introduced.
STREAM_REGISTRY: dict[str, tuple[type[BaseRecord], str]] = {
    "stream:bluesky_posts": (BlueskyPost, "bluesky_posts"),
    "stream:mentions": (Mention, "mentions"),
}
