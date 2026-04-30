from datetime import UTC, datetime

import pytest

from deeterflow.schemas.bluesky import BlueskyPost
from deeterflow.workers.keywords import KeywordPostWorker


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


from prometheus_client import CollectorRegistry

@pytest.fixture
def worker(metrics_registry: CollectorRegistry) -> KeywordPostWorker:
    return KeywordPostWorker(registry=metrics_registry)


def test_extracts_trump(worker: KeywordPostWorker) -> None:
    results = worker.process(_post("Trump says tariffs are working"))
    assert [r.keyword for r in results] == ["trump"]


def test_extracts_inflation(worker: KeywordPostWorker) -> None:
    results = worker.process(_post("Inflation hits 3.5 percent"))
    assert [r.keyword for r in results] == ["inflation"]


def test_case_insensitive_matching(worker: KeywordPostWorker) -> None:
    results = worker.process(_post("TRUMP and Inflation are in the news"))
    assert sorted(r.keyword for r in results) == ["inflation", "trump"]


def test_keyword_sorted(worker: KeywordPostWorker) -> None:
    results = worker.process(_post("Trump causing inflation fears"))
    assert [r.keyword for r in results] == ["inflation", "trump"]


def test_no_keywords_returns_empty(worker: KeywordPostWorker) -> None:
    results = worker.process(_post("nothing to see here"))
    assert results == []


def test_deduplicates_same_keyword(worker: KeywordPostWorker) -> None:
    results = worker.process(_post("Trump said Trump would not comment"))
    assert len(results) == 1
    assert results[0].keyword == "trump"


def test_record_id_is_deterministic(worker: KeywordPostWorker) -> None:
    post = _post("Trump speaks", record_id="did:test:x/abc")
    result = worker.process(post)[0]
    assert result.record_id == "did:test:x/abc/trump"


def test_inherits_post_metadata(worker: KeywordPostWorker) -> None:
    post = _post("Inflation data", record_id="did:test:x/r1")
    result = worker.process(post)[0]
    assert result.source_record_id == post.record_id
    assert result.did == post.did
    assert result.text == post.text
    assert result.event_time == post.event_time


def test_word_boundary_matched(worker: KeywordPostWorker) -> None:
    # Should NOT match "inflationary" or "trumpet"
    results = worker.process(_post("inflationary pressures and trumpet music"))
    assert results == []


def test_multiple_keywords_with_noise(worker: KeywordPostWorker) -> None:
    results = worker.process(
        _post("Trump comments on inflation while the stock market rallies")
    )
    assert sorted(r.keyword for r in results) == ["inflation", "trump"]
    assert len(results) == 2
