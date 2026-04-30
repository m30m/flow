from typing import Any

from deeterflow.schemas.base import BaseRecord
from deeterflow.schemas.bluesky import BlueskyPost
from deeterflow.schemas.keywords import KeywordPost
from deeterflow.schemas.mentions import Mention
from deeterflow.sources.bluesky import BlueskyFirehoseSource
from deeterflow.workers.cashtag import CashtagMentionWorker
from deeterflow.workers.keywords import KeywordPostWorker

# Maps Redis stream key → (record class, Iceberg table name).
# Add a new entry here whenever a new stream is introduced.
STREAM_REGISTRY: dict[str, tuple[type[BaseRecord], str]] = {
    "stream:bluesky_posts": (BlueskyPost, "bluesky_posts"),
    "stream:mentions": (Mention, "mentions"),
    "stream:keyword_posts": (KeywordPost, "keyword_posts"),
}

# Maps worker name → worker class. Add an entry here to register a new worker
# and make it available via `deeterflow run-worker <name>`.
WORKER_REGISTRY: dict[str, type[Any]] = {
    "cashtag": CashtagMentionWorker,
    "keyword": KeywordPostWorker,
}

# Maps source name → source class. Add an entry here to register a new source
# and make it available via `deeterflow ingest <name>`.
SOURCE_REGISTRY: dict[str, type[Any]] = {
    "bluesky": BlueskyFirehoseSource,
}
