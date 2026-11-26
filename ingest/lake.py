"""Append-only writes to the bronze container."""

import os
from datetime import UTC, datetime

from azure.core.exceptions import ResourceExistsError
from azure.identity import DefaultAzureCredential
from azure.storage.blob import BlobServiceClient, ContentSettings


def make_container():
    """Bronze container client via DefaultAzureCredential."""
    service = BlobServiceClient(
        account_url=os.environ["LAKE_ACCOUNT_URL"],
        credential=DefaultAzureCredential(),
    )
    return service.get_container_client(os.environ.get("LAKE_CONTAINER", "bronze"))


def blob_path(feed: str, fetched_at: datetime, sha256: str) -> str:
    """Hive-style UTC path. fetched_at must be timezone-aware."""
    if fetched_at.tzinfo is None:
        raise ValueError("fetched_at must be timezone-aware")
    utc = fetched_at.astimezone(UTC)
    return f"feed={feed}/dt={utc:%Y-%m-%d}/hour={utc:%H}/{utc:%Y%m%dT%H%M%S}Z_{sha256[:8]}.pb"


def to_metadata(properties: dict) -> dict[str, str]:
    """Blob metadata must be str to str."""
    return {key: str(value) for key, value in properties.items()}


def upload_snapshot(container, payload: bytes, properties: dict, fetched_at: datetime) -> str:
    """Save a snapshot and return its path. An existing blob is the same bytes: skip."""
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
