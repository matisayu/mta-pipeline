"""Write raw snapshots into the bronze container of the data lake.

Blobs are never overwritten. Every snapshot gets its own name, so the bronze layer is
append-only and a retry can never replace data that was already saved.
"""

import os
from datetime import UTC, datetime

from azure.core.exceptions import ResourceExistsError
from azure.identity import DefaultAzureCredential
from azure.storage.blob import BlobServiceClient, ContentSettings


def make_container():
    """Container client for the bronze container, signed in as the caller (no keys).

    In Azure this is the Function's managed identity. Locally it is your `az login`.
    """
    service = BlobServiceClient(
        account_url=os.environ["LAKE_ACCOUNT_URL"],
        credential=DefaultAzureCredential(),
    )
    return service.get_container_client(os.environ.get("LAKE_CONTAINER", "bronze"))


def blob_path(feed: str, fetched_at: datetime, sha256: str) -> str:
    """Hive-style folders (dt=, hour=) so Spark can prune by date later.

    fetched_at must be timezone-aware. It is converted to UTC for the folder names.
    """
    if fetched_at.tzinfo is None:
        raise ValueError("fetched_at must be timezone-aware")
    utc = fetched_at.astimezone(UTC)
    return f"feed={feed}/dt={utc:%Y-%m-%d}/hour={utc:%H}/{utc:%Y%m%dT%H%M%S}Z_{sha256[:8]}.pb"


def to_metadata(properties: dict) -> dict[str, str]:
    """Blob metadata must be string to string."""
    return {key: str(value) for key, value in properties.items()}


def upload_snapshot(container, payload: bytes, properties: dict, fetched_at: datetime) -> str:
    """Save one snapshot. Returns the blob path.

    If a blob with the same name already exists, the same bytes were saved a moment ago
    (same second, same hash), so this is treated as success and nothing is overwritten.
    """
    path = blob_path(properties["feed"], fetched_at, properties["sha256"])
    try:
        container.upload_blob(
            name=path,
            data=payload,
            overwrite=False,
            metadata=to_metadata(properties),
            content_settings=ContentSettings(content_type="application/x-protobuf"),
        )
    except ResourceExistsError:
        pass
    return path
