"""Azure Function that saves one raw MTA snapshot to the bronze container every 30 seconds.

Runs in Azure, so your laptop does not need to be on. It signs in with the Function's
managed identity, so there are no keys or connection strings in the code.
"""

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
    """Create the bronze container client once and reuse it across runs."""
    global _container
    if _container is None:
        _container = make_container()
    return _container


def collect_once(container, session, url: str, attempts: int = 2) -> dict:
    """Fetch one snapshot (one quick retry) and save it. Returns a small summary."""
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
    schedule="*/30 * * * * *",  # six fields: second minute hour day month weekday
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
    # The freshness alert in Terraform looks for this exact word at the start of the message.
    logging.info(
        "snapshot_saved path=%s entities=%s header_ts=%s bytes=%s",
        result["path"],
        result["entity_count"],
        result["header_timestamp"],
        result["bytes"],
    )


def run_static_archive(container) -> list[str]:
    """Archive the schedule files and log one line per source. Returns the failed sources."""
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
    schedule="0 0 * * * *",  # six fields: second minute hour day month weekday (every hour)
    arg_name="timer",
    run_on_startup=False,
    use_monitor=False,
)
def archive_static_schedule(timer: func.TimerRequest) -> None:
    failed = run_static_archive(get_container())
    if failed:
        # Fail the invocation so it shows up as a failure in Application Insights.
        raise RuntimeError(f"static schedule archive failed for: {', '.join(failed)}")
