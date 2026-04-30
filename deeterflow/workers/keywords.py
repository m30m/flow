import re
from typing import ClassVar, cast

from deeterflow.schemas.base import BaseRecord
from deeterflow.schemas.bluesky import BlueskyPost
from deeterflow.schemas.keywords import KeywordPost
from deeterflow.settings import settings

# Keywords to match (case-insensitive).
# Extend this set as needed.
KEYWORDS: frozenset[str] = frozenset({
    "trump",
    "inflation",
})

_KEYWORD_RE = re.compile(
    r"\b(" + "|".join(re.escape(k) for k in sorted(KEYWORDS)) + r")\b",
    re.IGNORECASE,
)


class KeywordPostWorker:
    """Extracts posts containing tracked keywords.

    Scans the text of every post for configured keywords (case-insensitive,
    word-boundary matched). One KeywordPost record is emitted per matched
    keyword per post.
    """

    name: ClassVar[str] = "keyword_posts"
    input_stream: ClassVar[str] = "stream:bluesky_posts"
    output_stream: ClassVar[str] = "stream:keyword_posts"
    input_schema: ClassVar[type[BaseRecord]] = BlueskyPost
    output_schema: ClassVar[type[BaseRecord]] = KeywordPost

    def process(self, record: BaseRecord) -> list[KeywordPost]:
        post = cast(BlueskyPost, record)
        keywords = {
            m.group(1).lower()
            for m in _KEYWORD_RE.finditer(post.text)
            if m.group(1).lower() in KEYWORDS
        }
        return [
            KeywordPost(
                record_id=f"{post.record_id}/{kw}",
                event_time=post.event_time,
                produced_by=self.name,
                code_sha=settings.code_sha,
                keyword=kw,
                source_record_id=post.record_id,
                did=post.did,
                text=post.text,
            )
            for kw in sorted(keywords)
        ]
