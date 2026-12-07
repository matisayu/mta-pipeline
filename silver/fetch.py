"""Download a date range of bronze snapshots and the schedule version for each service date."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from datetime import date, timedelta
from pathlib import Path

from ingest.lake import make_container
from silver.schedule import pick_version

FEED = "nyct-gtfs-nqrw"
SCHEDULE_PREFIX = "static_gtfs/source=subway-supplemented/"
WORKERS = 16


def date_range(first: str, last: str) -> list[str]:
    start, end = date.fromisoformat(first), date.fromisoformat(last)
    return [(start + timedelta(days=n)).isoformat() for n in range((end - start).days + 1)]


def download(container, name: str, path: Path) -> None:
    # write then rename, so a partial file is never taken as complete
    path.parent.mkdir(parents=True, exist_ok=True)
    partial = path.with_name(path.name + ".part")
    partial.write_bytes(container.download_blob(name).readall())
    partial.replace(path)


def fetch_snapshots(container, days: list[str], out_dir: Path) -> int:
    wanted = [
        (blob.name, out_dir / blob.name)
        for day in days
        for blob in container.list_blobs(name_starts_with=f"feed={FEED}/dt={day}/")
        if blob.name.endswith(".pb")
    ]
    missing = [(name, path) for name, path in wanted if not path.exists()]
    with ThreadPoolExecutor(WORKERS) as pool:
        list(pool.map(lambda item: download(container, *item), missing))
    return len(wanted)


def fetch_schedules(container, days: list[str], out_dir: Path) -> dict[str, str]:
    versions = [
        (blob.creation_time.isoformat(), blob.name)
        for blob in container.list_blobs(name_starts_with=SCHEDULE_PREFIX)
        if blob.name.endswith(".zip")
    ]
    chosen = {}
    for day in days:
        name = pick_version(versions, day)
        if name is None:
            print(f"no schedule archived in time for {day}")
            continue
        download(container, name, out_dir / f"{day}.zip")
        chosen[day] = name
    return chosen


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("first", help="first UTC date, YYYY-MM-DD")
    parser.add_argument("last", help="last UTC date, YYYY-MM-DD")
    parser.add_argument("out_dir", type=Path)
    args = parser.parse_args()
    container = make_container()
    days = date_range(args.first, args.last)
    count = fetch_snapshots(container, days, args.out_dir / "raw")
    print(f"snapshots: {count}")
    # UTC folders start on the previous New York day, whose late trips need the day before that
    earliest = date.fromisoformat(args.first) - timedelta(days=2)
    service_days = date_range(earliest.isoformat(), args.last)
    for day, name in fetch_schedules(container, service_days, args.out_dir / "schedules").items():
        print(f"{day}: {name}")


if __name__ == "__main__":
    main()
