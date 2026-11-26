from datetime import UTC, datetime, timedelta, timezone

import pytest

from ingest.lake import blob_path, to_metadata, upload_snapshot
from tests.helpers import FakeContainer

WHEN = datetime(2026, 11, 24, 20, 5, 30, tzinfo=UTC)
PROPS = {"feed": "nyct-gtfs-nqrw", "sha256": "ab" * 32, "entity_count": 2, "header_timestamp": 5}


def test_blob_path_uses_utc_hive_folders():
    path = blob_path("nyct-gtfs-nqrw", WHEN, "abcdef0123")
    assert path == "feed=nyct-gtfs-nqrw/dt=2026-11-24/hour=20/20261124T200530Z_abcdef01.pb"


def test_blob_path_converts_other_timezones_to_utc():
    chicago = timezone(timedelta(hours=-6))
    local = datetime(2026, 11, 24, 14, 5, 30, tzinfo=chicago)
    assert blob_path("f", local, "00000000") == blob_path("f", WHEN, "00000000")


def test_blob_path_rejects_naive_datetimes():
    with pytest.raises(ValueError):
        blob_path("f", datetime(2026, 11, 24, 20, 0, 0), "00000000")


def test_metadata_values_are_strings():
    assert to_metadata({"a": 1, "b": "x"}) == {"a": "1", "b": "x"}


def test_upload_saves_bytes_and_metadata():
    container = FakeContainer()
    path = upload_snapshot(container, b"raw", PROPS, WHEN)
    assert container.blobs[path]["data"] == b"raw"
    assert container.blobs[path]["metadata"]["entity_count"] == "2"


def test_upload_never_overwrites_an_existing_blob():
    container = FakeContainer()
    path = upload_snapshot(container, b"first", PROPS, WHEN)
    upload_snapshot(container, b"second", PROPS, WHEN)
    assert container.blobs[path]["data"] == b"first"
