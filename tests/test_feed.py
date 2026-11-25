from datetime import UTC, datetime

from ingest import feed
from tests.helpers import make_feed


def test_summarize_feed_reads_header_and_entity_count():
    summary = feed.summarize_feed(make_feed(timestamp=1_700_000_123, entities=3))
    assert summary == {"header_timestamp": 1_700_000_123, "entity_count": 3}


def test_build_properties_includes_hash_and_metadata():
    payload = make_feed()
    fetched_at = datetime(2026, 10, 26, 12, 0, tzinfo=UTC)
    props = feed.build_properties(payload, feed.summarize_feed(payload), fetched_at)
    assert props["feed"] == feed.FEED_NAME
    assert props["fetched_at_utc"] == "2026-10-26T12:00:00+00:00"
    assert len(props["sha256"]) == 64
    assert props["entity_count"] == 2


def test_identical_payloads_have_identical_hashes():
    now = datetime.now(UTC)
    first = feed.build_properties(make_feed(), feed.summarize_feed(make_feed()), now)
    second = feed.build_properties(make_feed(), feed.summarize_feed(make_feed()), now)
    assert first["sha256"] == second["sha256"]
