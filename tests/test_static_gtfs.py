import hashlib
from datetime import UTC, datetime, timedelta, timezone

import pytest

from ingest import static_gtfs
from tests.helpers import FakeContainer

NOW = datetime(2026, 11, 26, 6, 0, tzinfo=UTC)


def fetcher(payloads):
    """Fake download: returns the bytes registered for the URL."""

    def fetch(url):
        value = payloads[url]
        if isinstance(value, Exception):
            raise value
        return value, {"last_modified": "Wed, 25 Nov 2026 12:00:00 GMT"}

    return fetch


def test_blob_path_uses_source_utc_date_and_hash():
    path = static_gtfs.blob_path("subway", NOW, "ab" * 32)
    assert path == f"static_gtfs/source=subway/dt=2026-11-26/{'ab' * 32}.zip"


def test_blob_path_converts_to_utc_and_rejects_naive_times():
    late_chicago = datetime(2026, 11, 25, 20, 0, tzinfo=timezone(timedelta(hours=-6)))
    assert "dt=2026-11-26" in static_gtfs.blob_path("subway", late_chicago, "00")
    with pytest.raises(ValueError):
        static_gtfs.blob_path("subway", datetime(2026, 11, 26, 6, 0), "00")


def test_new_version_is_saved_unmodified_with_metadata():
    container = FakeContainer()
    payload = b"zip bytes v1"
    path = static_gtfs.archive_one(
        container,
        "subway",
        "http://x/subway.zip",
        NOW,
        fetch=fetcher({"http://x/subway.zip": payload}),
    )
    digest = hashlib.sha256(payload).hexdigest()
    assert path == f"static_gtfs/source=subway/dt=2026-11-26/{digest}.zip"
    saved = container.blobs[path]
    assert saved["data"] == payload
    assert saved["metadata"]["sha256"] == digest
    assert saved["metadata"]["source"] == "subway"
    assert saved["metadata"]["last_modified"].startswith("Wed, 25 Nov 2026")


def test_unchanged_version_is_not_saved_again():
    container = FakeContainer()
    fetch = fetcher({"http://x/a.zip": b"same"})
    assert static_gtfs.archive_one(container, "subway", "http://x/a.zip", NOW, fetch=fetch)
    later = NOW + timedelta(hours=6)
    assert (
        static_gtfs.archive_one(container, "subway", "http://x/a.zip", later, fetch=fetch) is None
    )
    assert len(container.blobs) == 1


def test_changed_version_is_saved_beside_the_old_one():
    container = FakeContainer()
    url = "http://x/a.zip"
    static_gtfs.archive_one(container, "subway-supplemented", url, NOW, fetch=fetcher({url: b"v1"}))
    static_gtfs.archive_one(container, "subway-supplemented", url, NOW, fetch=fetcher({url: b"v2"}))
    assert len(container.blobs) == 2


def test_identical_content_under_different_sources_is_kept_separately():
    container = FakeContainer()
    fetch = fetcher({"http://x/a.zip": b"x", "http://x/b.zip": b"x"})
    assert static_gtfs.archive_one(container, "subway", "http://x/a.zip", NOW, fetch=fetch)
    assert static_gtfs.archive_one(
        container, "subway-supplemented", "http://x/b.zip", NOW, fetch=fetch
    )


def test_one_failing_source_does_not_stop_the_other(monkeypatch):
    def fake_fetch(url, timeout=120.0):
        if "supplemented" in url:
            raise ConnectionError("download failed")
        return b"regular schedule", {"last_modified": ""}

    monkeypatch.setattr(static_gtfs, "fetch_schedule", fake_fetch)
    container = FakeContainer()
    results = static_gtfs.archive_all(container, now=NOW)
    assert isinstance(results["subway-supplemented"], ConnectionError)
    assert results["subway"].startswith("static_gtfs/source=subway/")
    assert len(container.blobs) == 1
