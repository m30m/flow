from datetime import UTC, datetime

import pytest

from deeterflow.schemas.bluesky import BlueskyPost
from deeterflow.workers.cashtag import CashtagMentionWorker


def _post(text: str, record_id: str = "did:test:x/rkey1") -> BlueskyPost:
    return BlueskyPost(
        record_id=record_id,
        event_time=datetime(2024, 1, 1, tzinfo=UTC),
        produced_by="test",
        code_sha="test",
        did="did:test:x",
        rkey="rkey1",
        cid="cid1",
        text=text,
        langs=["en"],
    )


@pytest.fixture
def worker() -> CashtagMentionWorker:
    return CashtagMentionWorker()


def test_extracts_known_tickers(worker: CashtagMentionWorker) -> None:
    mentions = worker.process(_post("Buying $NVDA and $BTC today"))
    assert [m.ticker for m in mentions] == ["BTC", "NVDA"]


def test_tickers_sorted(worker: CashtagMentionWorker) -> None:
    mentions = worker.process(_post("$SPY $AAPL $MSFT"))
    assert [m.ticker for m in mentions] == ["AAPL", "MSFT", "SPY"]


def test_filters_tickers_not_in_universe(worker: CashtagMentionWorker) -> None:
    assert worker.process(_post("$LOL $MOON $FAKE")) == []


def test_deduplicates_repeated_ticker(worker: CashtagMentionWorker) -> None:
    mentions = worker.process(_post("$NVDA then $NVDA again"))
    assert len(mentions) == 1
    assert mentions[0].ticker == "NVDA"


def test_no_tickers_returns_empty(worker: CashtagMentionWorker) -> None:
    assert worker.process(_post("nothing financial here")) == []


def test_mention_record_id_is_deterministic(worker: CashtagMentionWorker) -> None:
    post = _post("$SPY looks good", record_id="did:test:x/abc")
    mention = worker.process(post)[0]
    assert mention.record_id == "did:test:x/abc/SPY"


def test_mention_inherits_post_metadata(worker: CashtagMentionWorker) -> None:
    post = _post("$ETH", record_id="did:test:x/r1")
    mention = worker.process(post)[0]
    assert mention.source_record_id == post.record_id
    assert mention.did == post.did
    assert mention.text == post.text
    assert mention.event_time == post.event_time


def test_mixed_known_and_unknown_tickers(worker: CashtagMentionWorker) -> None:
    mentions = worker.process(_post("$AAPL is real but $FAKECOIN is not"))
    assert [m.ticker for m in mentions] == ["AAPL"]


def test_lowercase_cashtag_not_matched(worker: CashtagMentionWorker) -> None:
    assert worker.process(_post("$nvda is lowercase")) == []
