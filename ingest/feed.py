"""Fetch and describe NQRW feed snapshots. Bronze stays raw: no filtering."""

import hashlib
from datetime import datetime

import requests
from google.transit import gtfs_realtime_pb2

FEED_NAME = "nyct-gtfs-nqrw"
DEFAULT_FEED_URL = "https://api-endpoint.mta.info/Dataservice/mtagtfsfeeds/nyct%2Fgtfs-nqrw"
POLLER_VERSION = "0.2.0"


def fetch_feed(url: str, timeout: float = 10.0, session: requests.Session | None = None) -> bytes:
    """Raw feed bytes. Raises on HTTP errors."""
    getter = session.get if session else requests.get
    response = getter(url, timeout=timeout)
    response.raise_for_status()
    return response.content


def summarize_feed(payload: bytes) -> dict:
    """Header timestamp and entity count."""
    message = gtfs_realtime_pb2.FeedMessage()
    message.ParseFromString(payload)
    return {
        "header_timestamp": int(message.header.timestamp),
        "entity_count": len(message.entity),
    }


def build_properties(payload: bytes, summary: dict, fetched_at: datetime) -> dict:
    """Per-snapshot metadata."""
    return {
        "feed": FEED_NAME,
        "fetched_at_utc": fetched_at.isoformat(),
        "header_timestamp": summary["header_timestamp"],
        "entity_count": summary["entity_count"],
        "sha256": hashlib.sha256(payload).hexdigest(),
        "poller_version": POLLER_VERSION,
    }
