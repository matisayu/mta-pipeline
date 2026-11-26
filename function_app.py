"""Timer functions: NQRW snapshots every 30s, static schedule archive hourly."""

import logging
import os
import time
from datetime import UTC, datetime

import azure.functions as func
import requests

from ingest.feed import DEFAULT_FEED_URL, build_properties, fetch_feed, summarize_feed
from ingest.lake import make_container, upload_snapshot
from ingest.static_gtfs import archive_all

app = func.FunctionApp()

_session = requests.Session()
_container = None


def get_container():
    """Cached per worker."""
    global _container
    if _container is None:
        _container = make_container()
    return _container


def collect_once(container, session, url: str, attempts: int = 2) -> dict:
    """Fetch with one retry, then save."""
    last_error = None
    for attempt in range(attempts):
        try:
            payload = fetch_feed(url, session=session)
            break
        except requests.RequestException as error:
            last_error = error
            if attempt + 1 < attempts:
                time.sleep(2)
    else:
        raise last_error
    fetched_at = datetime.now(UTC)
    summary = summarize_feed(payload)
    properties = build_properties(payload, summary, fetched_at)
    path = upload_snapshot(container, payload, properties, fetched_at)
    return {"path": path, "bytes": len(payload), **summary}


@app.timer_trigger(
    schedule="*/30 * * * * *",  # every 30s
    arg_name="timer",
    run_on_startup=False,
    use_monitor=False,
)
def collect_snapshot(timer: func.TimerRequest) -> None:
    url = os.environ.get("FEED_URL", DEFAULT_FEED_URL)
    try:
        result = collect_once(get_container(), _session, url)
    except Exception:
        logging.exception("snapshot_failed")
        raise
    # the freshness alert matches this prefix
    logging.info(
        "snapshot_saved path=%s entities=%s header_ts=%s bytes=%s",
        result["path"],
        result["entity_count"],
        result["header_timestamp"],
        result["bytes"],
    )


def run_static_archive(container) -> list[str]:
    """Log one line per source. Returns the failed sources."""
    failed = []
    for source, result in archive_all(container).items():
        if isinstance(result, Exception):
            logging.error("static_failed source=%s", source, exc_info=result)
            failed.append(source)
        elif result:
            logging.info("static_archived source=%s path=%s", source, result)
        else:
            logging.info("static_unchanged source=%s", source)
    return failed


@app.timer_trigger(
    schedule="0 0 * * * *",  # hourly
    arg_name="timer",
    run_on_startup=False,
    use_monitor=False,
)
def archive_static_schedule(timer: func.TimerRequest) -> None:
    failed = run_static_archive(get_container())
    if failed:
        # fail the run so it shows in App Insights
        raise RuntimeError(f"static schedule archive failed for: {', '.join(failed)}")
