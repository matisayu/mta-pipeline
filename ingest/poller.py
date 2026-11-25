"""Local command line tool for the MTA feed. For checking the feed and for testing.

The real collector is the Azure Function in function_app.py, which runs in the cloud.
Use this tool to look at the live feed from your own machine:

    python -m ingest.poller --once                       # fetch once, print a summary
    python -m ingest.poller --once --save-dir data/raw   # also keep the raw bytes on disk
"""

import argparse
import json
import logging
import signal
import threading
import time
from datetime import UTC, datetime
from pathlib import Path

import requests

from ingest.feed import DEFAULT_FEED_URL, build_properties, fetch_feed, summarize_feed

log = logging.getLogger("poller")
stop_event = threading.Event()


def save_snapshot(save_dir: Path, payload: bytes, properties: dict, fetched_at: datetime) -> Path:
    """Write the raw bytes to disk and append the metadata to a daily index file."""
    day_dir = save_dir / fetched_at.strftime("%Y/%m/%d")
    day_dir.mkdir(parents=True, exist_ok=True)
    name = f"{fetched_at.strftime('%H%M%S')}_{properties['sha256'][:8]}.pb"
    final = day_dir / name
    temp = day_dir / f".{name}.tmp"
    temp.write_bytes(payload)
    temp.replace(final)
    with (day_dir / "index.jsonl").open("a") as index:
        index.write(json.dumps({**properties, "file": name}) + "\n")
    return final


def poll_once(url: str, session: requests.Session | None, save_dir: Path | None = None) -> dict:
    payload = fetch_feed(url, session=session)
    fetched_at = datetime.now(UTC)
    properties = build_properties(payload, summarize_feed(payload), fetched_at)
    if save_dir is not None:
        save_snapshot(save_dir, payload, properties, fetched_at)
    return {**properties, "bytes": len(payload)}


def run(args: argparse.Namespace) -> None:
    session = requests.Session()
    save_dir = Path(args.save_dir) if args.save_dir else None
    next_run = time.monotonic()
    while not stop_event.is_set():
        try:
            result = poll_once(args.url, session, save_dir)
            log.info(
                "saved=%s entities=%s header_ts=%s bytes=%s",
                save_dir is not None,
                result["entity_count"],
                result["header_timestamp"],
                result["bytes"],
            )
        except Exception:
            log.exception("poll failed")
        if args.once:
            break
        next_run += args.interval
        stop_event.wait(max(0.0, next_run - time.monotonic()))


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", default=DEFAULT_FEED_URL)
    parser.add_argument("--interval", type=float, default=30.0, help="Seconds between polls.")
    parser.add_argument("--once", action="store_true", help="Poll one time and exit.")
    parser.add_argument("--save-dir", help="Also write each raw snapshot to this folder.")
    return parser.parse_args()


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    signal.signal(signal.SIGINT, lambda *_: stop_event.set())
    signal.signal(signal.SIGTERM, lambda *_: stop_event.set())
    run(parse_args())


if __name__ == "__main__":
    main()
