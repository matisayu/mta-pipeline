"""Decode bronze snapshot files into one row per file, with predictions and vehicles nested."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from silver.decode import decode_snapshot

TRIP = "start_date: string, trip_id: string, route_id: string"
PREDICTION = (
    f"{TRIP}, direction: string, train_id: string, is_assigned: boolean, stop_id: string, "
    "predicted_arrival: long, predicted_departure: long, "
    "scheduled_track: string, actual_track: string"
)
VEHICLE = f"{TRIP}, stop_id: string, status: string, vehicle_ts: long"
SCHEMA = (
    f"header_ts long, predictions array<struct<{PREDICTION}>>, vehicles array<struct<{VEHICLE}>>"
)


def decode_bytes(content: bytes):
    # a null result marks a file that does not parse
    try:
        snapshot = decode_snapshot(bytes(content))
    except Exception:
        return None
    return snapshot.header_ts, snapshot.predictions, snapshot.vehicles


def decode_files(files: DataFrame) -> DataFrame:
    """Input is the binaryFile source: path and content."""
    decode = F.udf(decode_bytes, SCHEMA)
    fetched = F.to_timestamp(F.regexp_extract("path", r"(\d{8}T\d{6})Z_", 1), "yyyyMMdd'T'HHmmss")
    return files.select(
        F.sha2("content", 256).alias("snapshot_id"),
        fetched.alias("fetched_at"),
        decode("content").alias("snapshot"),
    ).select("snapshot_id", "fetched_at", "snapshot.*")
