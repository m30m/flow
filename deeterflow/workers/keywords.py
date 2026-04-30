import re
from typing import ClassVar, cast
import numpy as np
import scipy.stats as stats
import structlog
from prometheus_client import REGISTRY, CollectorRegistry, Counter, Histogram

from deeterflow.schemas.base import BaseRecord
from deeterflow.schemas.bluesky import BlueskyPost
from deeterflow.schemas.keywords import KeywordPost
from deeterflow.settings import settings

log = structlog.get_logger()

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

    def __init__(self, registry: CollectorRegistry = REGISTRY) -> None:
        self.text_lengths: list[int] = []
        self.baseline_lengths: list[int] = []
        self.batch_size: int = 100
        self.drift_warnings = Counter(
            "deeterflow_keyword_worker_drift_warnings_total",
            "Number of times the text length distribution drifted",
            registry=registry,
        )
        self.text_len_histogram = Histogram(
            "deeterflow_keyword_worker_text_length",
            "Histogram of text length of processed posts",
            registry=registry,
        )

    def process(self, record: BaseRecord) -> list[KeywordPost]:
        post = cast(BlueskyPost, record)
        
        self.text_len_histogram.observe(len(post.text))
        self.text_lengths.append(len(post.text))
        
        if len(self.text_lengths) >= self.batch_size:
            current_batch = self.text_lengths[:]
            self.text_lengths = []
            
            if not self.baseline_lengths:
                # Set initial baseline from the first batch
                self.baseline_lengths = current_batch
            else:
                # Update baseline with exponential moving average of distribution to handle slow drift gracefully
                # Since ks_2samp needs samples, we slowly incorporate new samples into the baseline
                # using a random sampling strategy to keep the baseline size steady
                
                # Replace 10% of the baseline with samples from the current batch
                replace_count = int(self.batch_size * 0.1)
                replace_indices = np.random.choice(self.batch_size, replace_count, replace=False)
                new_samples = [current_batch[i] for i in np.random.choice(self.batch_size, replace_count, replace=False)]
                for idx, new_val in zip(replace_indices, new_samples):
                    self.baseline_lengths[idx] = new_val

                stat, p_value = stats.ks_2samp(self.baseline_lengths, current_batch)
                if p_value < 0.05:
                    # If distribution changes significantly compared to the baseline
                    log.warning("Text length distribution drifted significantly from baseline", p_value=p_value, ks_stat=stat)
                    self.drift_warnings.inc()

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
