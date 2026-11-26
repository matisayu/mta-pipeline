"""Archive the static GTFS schedule files into the bronze container.

The schedule changes over time, and the supplemented file (planned service changes) is replaced
often. Silver needs the version that was in effect on each day, so every distinct version is saved
once, named by its SHA-256 and never overwritten. The zip is stored exactly as downloaded.

Run it once from your machine with:  python -m ingest.static_gtfs
(needs LAKE_ACCOUNT_URL set and an `az login` with write access to the lake)
"""

import hashlib
import logging
from datetime import UTC, datetime

import requests
from azure.core.exceptions import ResourceExistsError
from azure.storage.blob import ContentSettings

SOURCES = {
    "subway": "https://rrgtfsfeeds.s3.amazonaws.com/gtfs_subway.zip",
    "subway-supplemented": "https://rrgtfsfeeds.s3.amazonaws.com/gtfs_supplemented.zip",
}
PREFIX = "static_gtfs"

log = logging.getLogger("static_gtfs")


def fetch_schedule(url: str, timeout: float = 120.0) -> tuple[bytes, dict]:
    """Download one schedule zip. Returns the bytes and the headers worth keeping."""
    response = requests.get(url, timeout=timeout)
    response.raise_for_status()
    headers = {"last_modified": response.headers.get("Last-Modified", "")}
    return response.content, headers


def blob_path(source: str, fetched_at: datetime, sha256: str) -> str:
    """The date folder is the UTC date we first saw this version."""
    if fetched_at.tzinfo is None:
        raise ValueError("fetched_at must be timezone-aware")
    utc = fetched_at.astimezone(UTC)
    return f"{PREFIX}/source={source}/dt={utc:%Y-%m-%d}/{sha256}.zip"


def already_archived(container, source: str, sha256: str) -> bool:
    prefix = f"{PREFIX}/source={source}/"
    return any(blob.name.endswith(f"/{sha256}.zip") for blob in container.list_blobs(prefix))


def archive_one(container, source: str, url: str, now: datetime, fetch=None):
    """Save one source if its content is new. Returns the blob path, or None if unchanged."""
    payload, headers = (fetch or fetch_schedule)(url)
    sha256 = hashlib.sha256(payload).hexdigest()
    if already_archived(container, source, sha256):
        return None
    path = blob_path(source, now, sha256)
    try:
        container.upload_blob(
            name=path,
            data=payload,
            overwrite=False,
            metadata={
                "source": source,
                "url": url,
                "fetched_at_utc": now.isoformat(),
                "sha256": sha256,
                **headers,
            },
            content_settings=ContentSettings(content_type="application/zip"),
        )
    except ResourceExistsError:
        return None
    return path


def archive_all(container, now: datetime | None = None, sources: dict | None = None) -> dict:
    """Check every source. One failing source never stops the others.

    Returns source -> blob path (new version), None (unchanged), or the exception (failed).
    """
    now = now or datetime.now(UTC)
    results = {}
    for source, url in (sources or SOURCES).items():
        try:
            results[source] = archive_one(container, source, url, now)
        except Exception as error:  # noqa: BLE001 (isolate failures per source, reported by caller)
            results[source] = error
    return results


def main() -> None:
    from ingest.lake import make_container

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    logging.getLogger("azure").setLevel(logging.WARNING)
    for source, result in archive_all(make_container()).items():
        if isinstance(result, Exception):
            log.error("static_failed source=%s error=%s", source, result)
        elif result:
            log.info("static_archived source=%s path=%s", source, result)
        else:
            log.info("static_unchanged source=%s", source)


if __name__ == "__main__":
    main()
