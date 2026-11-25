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
from azure.identity import DefaultAzureCredential
from azure.storage.blob import BlobServiceClient

from ingest.feed import DEFAULT_FEED_URL, build_properties, fetch_feed, summarize_feed
from ingest.lake import upload_snapshot

app = func.FunctionApp()

_session = requests.Session()
_container = None


def get_container():
    """Create the bronze container client once and reuse it across runs."""
    global _container
    if _container is None:
        service = BlobServiceClient(
            account_url=os.environ["LAKE_ACCOUNT_URL"],
            credential=DefaultAzureCredential(),
        )
        _container = service.get_container_client(os.environ.get("LAKE_CONTAINER", "bronze"))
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
