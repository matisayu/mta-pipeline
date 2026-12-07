from datetime import datetime
from types import SimpleNamespace

from silver.fetch import date_range, fetch_schedules, fetch_snapshots


class FakeContainer:
    def __init__(self, blobs):
        self.blobs = blobs
        self.downloads = []

    def list_blobs(self, name_starts_with):
        return [
            SimpleNamespace(name=name, creation_time=datetime.fromisoformat(created))
            for name, created in self.blobs.items()
            if name.startswith(name_starts_with)
        ]

    def download_blob(self, name):
        self.downloads.append(name)
        return SimpleNamespace(readall=lambda: name.encode())


def test_date_range_is_inclusive_across_months():
    assert date_range("2026-11-30", "2026-12-01") == ["2026-11-30", "2026-12-01"]


def test_snapshots_skip_folders_and_files_already_downloaded(tmp_path):
    name = "feed=nyct-gtfs-nqrw/dt=2026-12-01/hour=00/a.pb"
    folder = "feed=nyct-gtfs-nqrw/dt=2026-12-01/hour=00"
    created = "2026-12-01T00:00:00+00:00"
    container = FakeContainer({name: created, folder: created})

    assert fetch_snapshots(container, ["2026-12-01"], tmp_path) == 1
    assert fetch_snapshots(container, ["2026-12-01"], tmp_path) == 1
    assert container.downloads == [name]
    assert (tmp_path / name).read_bytes() == name.encode()


def test_each_service_date_gets_the_last_version_archived_before_it_ended(tmp_path):
    prefix = "static_gtfs/source=subway-supplemented/"
    container = FakeContainer(
        {
            f"{prefix}dt=2026-12-01/early.zip": "2026-12-01T12:00:00+00:00",
            f"{prefix}dt=2026-12-02/late.zip": "2026-12-02T12:00:00+00:00",
        }
    )

    chosen = fetch_schedules(container, ["2026-11-30", "2026-12-01", "2026-12-02"], tmp_path)

    assert chosen == {
        "2026-12-01": f"{prefix}dt=2026-12-01/early.zip",
        "2026-12-02": f"{prefix}dt=2026-12-02/late.zip",
    }
    assert (tmp_path / "2026-12-02.zip").exists()
