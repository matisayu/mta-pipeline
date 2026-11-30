"""Archive static GTFS zips to bronze, one blob per distinct content (named by content hash)."""

import hashlib
import io
import json
import logging
import zipfile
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
    """Zip bytes and the Last-Modified header."""
    response = requests.get(url, timeout=timeout)
    response.raise_for_status()
    headers = {"last_modified": response.headers.get("Last-Modified", "")}
    return response.content, headers


def content_digest(payload: bytes) -> str:
    """Hash of the files inside the zip. The MTA rebuilds the zip hourly with identical files."""
    try:
        with zipfile.ZipFile(io.BytesIO(payload)) as archive:
            members = sorted(
                (name, hashlib.sha256(archive.read(name)).hexdigest())
                for name in archive.namelist()
            )
    except zipfile.BadZipFile:
        return hashlib.sha256(payload).hexdigest()
    return hashlib.sha256(json.dumps(members).encode()).hexdigest()


def blob_path(source: str, fetched_at: datetime, digest: str) -> str:
    """Date folder is the UTC date the version was first seen."""
    if fetched_at.tzinfo is None:
        raise ValueError("fetched_at must be timezone-aware")
    utc = fetched_at.astimezone(UTC)
    return f"{PREFIX}/source={source}/dt={utc:%Y-%m-%d}/{digest}.zip"


def already_archived(container, source: str, digest: str) -> bool:
    prefix = f"{PREFIX}/source={source}/"
    return any(blob.name.endswith(f"/{digest}.zip") for blob in container.list_blobs(prefix))


def archive_one(container, source: str, url: str, now: datetime, fetch=None):
    """Save if the contents are new. Returns the path, or None if already archived."""
    payload, headers = (fetch or fetch_schedule)(url)
    digest = content_digest(payload)
    if already_archived(container, source, digest):
        return None
    path = blob_path(source, now, digest)
    try:
        container.upload_blob(
            name=path,
            data=payload,
            overwrite=False,
            metadata={
                "source": source,
                "url": url,
                "fetched_at_utc": now.isoformat(),
                "content_sha256": digest,
                "zip_sha256": hashlib.sha256(payload).hexdigest(),
                **headers,
            },
            content_settings=ContentSettings(content_type="application/zip"),
        )
    except ResourceExistsError:
        return None
    return path


def archive_all(container, now: datetime | None = None, sources: dict | None = None) -> dict:
    """Per source: new path, None (unchanged) or the exception."""
    now = now or datetime.now(UTC)
    results = {}
    for source, url in (sources or SOURCES).items():
        try:
            results[source] = archive_one(container, source, url, now)
        except Exception as error:  # one failing source must not stop the other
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
