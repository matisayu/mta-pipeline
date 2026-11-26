from datetime import UTC, datetime

from ingest import poller
from ingest.feed import build_properties
from tests.helpers import make_feed


def test_poll_once_without_save_dir_only_summarizes(monkeypatch):
    payload = make_feed()
    monkeypatch.setattr(poller, "fetch_feed", lambda url, session=None: payload)
    result = poller.poll_once("http://example.invalid", session=None)
    assert result["entity_count"] == 2
    assert result["bytes"] == len(payload)


def test_save_snapshot_writes_bytes_and_index(tmp_path):
    payload = b"\x0a\x00raw"
    fetched_at = datetime(2026, 11, 19, 22, 30, 5, tzinfo=UTC)
    props = build_properties(payload, {"header_timestamp": 1, "entity_count": 2}, fetched_at)
    path = poller.save_snapshot(tmp_path, payload, props, fetched_at)
    assert path.read_bytes() == payload
    assert path.parent == tmp_path / "2026" / "11" / "19"
    assert (path.parent / "index.jsonl").read_text().count("\n") == 1
