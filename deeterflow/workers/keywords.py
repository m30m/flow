import re
from typing import ClassVar, cast

import numpy as np
import structlog
from prometheus_client import REGISTRY, CollectorRegistry, Counter, Histogram

from deeterflow.schemas.base import BaseRecord
from deeterflow.schemas.bluesky import BlueskyPost
from deeterflow.schemas.keywords import KeywordPost
from deeterflow.settings import settings

log = structlog.get_logger()

# Keywords to match (case-insensitive).
# Extend this set as needed.
KEYWORDS: frozenset[str] = frozenset(
    {
        "trump",
        "inflation",
    }
)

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
        self.ema_mean: float = 0.0
        self.ema_variance: float = 0.0
        self.decay_factor: float = 0.05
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
                self.decay_factor = 0.05  # Slow exponential moving average
                self.ema_variance = float(np.var(current_batch))
                self.ema_mean = float(np.mean(current_batch))
            else:
                # We'll use a simpler parametric EMA approach for tracking drift
                # instead of KS on random samples which is very noisy on small batches
                current_mean = float(np.mean(current_batch))
                current_var = float(np.var(current_batch))

                # Check for significant drift using z-score of current mean vs EMA
                # We use a wider threshold for naturally noisy social media data
                std_dev = np.sqrt(self.ema_variance) if self.ema_variance > 0 else 1.0
                z_score = abs(current_mean - self.ema_mean) / std_dev

                # 3.0 standard deviations is typically p < 0.003
                if z_score > 3.0 and len(self.text_lengths) == 0:  # Only count once per batch
                    log.warning(
                        "Text length distribution drifted significantly from baseline",
                        z_score=z_score,
                        current_mean=current_mean,
                        ema_mean=self.ema_mean,
                    )
                    self.drift_warnings.inc()

                # Slowly update EMA
                self.ema_mean = (
                    1 - self.decay_factor
                ) * self.ema_mean + self.decay_factor * current_mean
                # Approximate pooled variance EMA
                self.ema_variance = (
                    1 - self.decay_factor
                ) * self.ema_variance + self.decay_factor * current_var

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
