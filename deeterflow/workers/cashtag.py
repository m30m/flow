import re
from typing import ClassVar, cast

import structlog

from deeterflow.schemas.base import BaseRecord
from deeterflow.schemas.bluesky import BlueskyPost
from deeterflow.schemas.mentions import Mention
from deeterflow.settings import settings

log = structlog.get_logger(__name__)

_CASHTAG_RE = re.compile(r"\$([A-Z]{1,5})\b")

# Common equity and crypto tickers. Filters out noise like $I, $A, $THE.
# Extend this set as needed — it is a DQ concern, not a logic concern.
TICKER_UNIVERSE: frozenset[str] = frozenset(
    {
        # US large-cap equities
        "AAPL",
        "MSFT",
        "NVDA",
        "AMZN",
        "GOOG",
        "GOOGL",
        "META",
        "TSLA",
        "BRK",
        "LLY",
        "V",
        "JPM",
        "UNH",
        "XOM",
        "WMT",
        "MA",
        "JNJ",
        "PG",
        "AVGO",
        "HD",
        "CVX",
        "MRK",
        "ABBV",
        "COST",
        "AMD",
        "NFLX",
        "CRM",
        "BAC",
        "PEP",
        "KO",
        "TMO",
        "ACN",
        "ORCL",
        "MCD",
        "CSCO",
        "ABT",
        "LIN",
        "TXN",
        "NEE",
        "DHR",
        "PM",
        "INTC",
        "IBM",
        "QCOM",
        "GS",
        "RTX",
        "SPGI",
        "T",
        "CAT",
        "NOW",
        "INTU",
        "LOW",
        "GE",
        "AMGN",
        # ETFs
        "SPY",
        "QQQ",
        "IWM",
        "DIA",
        "GLD",
        "SLV",
        "TLT",
        "VIX",
        # Crypto
        "BTC",
        "ETH",
        "SOL",
        "BNB",
        "XRP",
        "ADA",
        "DOGE",
        "AVAX",
        "LINK",
        "DOT",
        "MATIC",
        "UNI",
        "LTC",
        "ATOM",
        "XLM",
    }
)


class CashtagMentionWorker:
    """Extracts cashtag mentions from Bluesky posts.

    Applies a ticker-universe filter to drop obvious noise ($I, $LOL,
    etc.). One Mention record is emitted per unique ticker per post.
    """

    name: ClassVar[str] = "cashtag_mentions"
    input_stream: ClassVar[str] = "stream:bluesky_posts"
    output_stream: ClassVar[str] = "stream:mentions"
    input_schema: ClassVar[type[BaseRecord]] = BlueskyPost
    output_schema: ClassVar[type[BaseRecord]] = Mention

    def process(self, record: BaseRecord) -> list[Mention]:
        post = cast(BlueskyPost, record)
        tickers = {
            m.group(1) for m in _CASHTAG_RE.finditer(post.text) if m.group(1) in TICKER_UNIVERSE
        }
        return [
            Mention(
                record_id=f"{post.record_id}/{ticker}",
                event_time=post.event_time,
                produced_by=self.name,
                code_sha=settings.code_sha,
                ticker=ticker,
                source_record_id=post.record_id,
                did=post.did,
                text=post.text,
            )
            for ticker in sorted(tickers)
        ]
