"""Fetch and describe one snapshot of the MTA NQRW GTFS-Realtime feed.

Rules for the bronze layer:
- Never filter or reshape the feed. The stored body is the raw protobuf bytes.
- Describe each snapshot with simple metadata so later layers can dedupe and audit.
"""

import hashlib
from datetime import datetime

import requests
from google.transit import gtfs_realtime_pb2

FEED_NAME = "nyct-gtfs-nqrw"
DEFAULT_FEED_URL = "https://api-endpoint.mta.info/Dataservice/mtagtfsfeeds/nyct%2Fgtfs-nqrw"
POLLER_VERSION = "0.2.0"


def fetch_feed(url: str, timeout: float = 10.0, session: requests.Session | None = None) -> bytes:
    """Download the raw feed bytes. Raises on any HTTP error."""
    getter = session.get if session else requests.get
    response = getter(url, timeout=timeout)
    response.raise_for_status()
    return response.content


def summarize_feed(payload: bytes) -> dict:
    """Read only what we need for metadata: the header timestamp and entity count."""
    message = gtfs_realtime_pb2.FeedMessage()
    message.ParseFromString(payload)
    return {
        "header_timestamp": int(message.header.timestamp),
        "entity_count": len(message.entity),
    }


def build_properties(payload: bytes, summary: dict, fetched_at: datetime) -> dict:
    """Metadata for one snapshot. Values are simple types."""
    return {
        "feed": FEED_NAME,
        "fetched_at_utc": fetched_at.isoformat(),
        "header_timestamp": summary["header_timestamp"],
        "entity_count": summary["entity_count"],
        "sha256": hashlib.sha256(payload).hexdigest(),
        "poller_version": POLLER_VERSION,
    }
