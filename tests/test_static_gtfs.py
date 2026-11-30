import hashlib
import io
import zipfile
from datetime import UTC, datetime, timedelta, timezone

import pytest

from ingest import static_gtfs
from tests.helpers import FakeContainer

NOW = datetime(2026, 11, 26, 6, 0, tzinfo=UTC)


def fetcher(payloads):
    """Fake download from a url to bytes-or-exception map."""

    def fetch(url):
        value = payloads[url]
        if isinstance(value, Exception):
            raise value
        return value, {"last_modified": "Wed, 25 Nov 2026 12:00:00 GMT"}

    return fetch


def make_zip(files: dict, stamp=(2026, 11, 26, 6, 0, 0)) -> bytes:
    """Zip with a chosen timestamp, so identical files can produce different zip bytes."""
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        for name, data in files.items():
            archive.writestr(zipfile.ZipInfo(name, date_time=stamp), data)
    return buffer.getvalue()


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
    assert saved["metadata"]["content_sha256"] == digest
    assert saved["metadata"]["zip_sha256"] == hashlib.sha256(payload).hexdigest()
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


def test_repackaged_zip_with_the_same_files_is_not_saved_again():
    files = {"stop_times.txt": b"a,b\n1,2\n", "trips.txt": b"x\n"}
    first = make_zip(files, stamp=(2026, 11, 26, 6, 0, 0))
    second = make_zip(files, stamp=(2026, 11, 26, 7, 0, 0))
    assert first != second
    container = FakeContainer()
    url = "http://x/a.zip"
    assert static_gtfs.archive_one(
        container, "subway-supplemented", url, NOW, fetch=fetcher({url: first})
    )
    assert (
        static_gtfs.archive_one(
            container, "subway-supplemented", url, NOW, fetch=fetcher({url: second})
        )
        is None
    )
    assert len(container.blobs) == 1


def test_file_order_inside_the_zip_does_not_matter():
    forward = make_zip({"a.txt": b"1", "b.txt": b"2"})
    backward = make_zip({"b.txt": b"2", "a.txt": b"1"})
    assert static_gtfs.content_digest(forward) == static_gtfs.content_digest(backward)


def test_a_changed_file_inside_the_zip_is_saved_as_a_new_version():
    container = FakeContainer()
    url = "http://x/a.zip"
    old = make_zip({"stop_times.txt": b"old", "trips.txt": b"same"})
    new = make_zip({"stop_times.txt": b"new", "trips.txt": b"same"})
    static_gtfs.archive_one(container, "subway-supplemented", url, NOW, fetch=fetcher({url: old}))
    static_gtfs.archive_one(container, "subway-supplemented", url, NOW, fetch=fetcher({url: new}))
    assert len(container.blobs) == 2


def test_a_payload_that_is_not_a_zip_falls_back_to_a_byte_hash():
    payload = b"not a zip"
    assert static_gtfs.content_digest(payload) == hashlib.sha256(payload).hexdigest()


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
