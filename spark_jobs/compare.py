"""Check the Spark silver tables against the pandas pipeline on the same raw files."""

import argparse
import sys
import tempfile
from pathlib import Path

import pandas as pd
from pyspark.sql import SparkSession

from silver.pipeline import process
from spark_jobs.decode import decode_files
from spark_jobs.runs import accepted_rows, prediction_runs, snapshot_status, vehicle_runs

TABLES = {
    "silver_stop_predictions": ["start_date", "trip_id", "stop_id", "first_seen_ts"],
    "silver_vehicle_positions": ["start_date", "trip_id", "first_seen_ts"],
}


def build(spark: SparkSession, raw_dir: Path) -> dict:
    files = (
        spark.read.format("binaryFile")
        .option("pathGlobFilter", "*.pb")
        .option("recursiveFileLookup", "true")
        .load(str(raw_dir))
    )
    decoded = decode_files(files).cache()
    status = snapshot_status(decoded).cache()
    predictions, vehicles = accepted_rows(decoded, status)
    return {
        "silver_stop_predictions": prediction_runs(predictions, status),
        "silver_vehicle_positions": vehicle_runs(vehicles, status),
    }


def differences(expected: Path, actual: Path, name: str) -> str | None:
    """None when both parquet tables hold the same rows."""
    a = pd.read_parquet(expected / name)
    b = pd.read_parquet(actual / name)
    if len(a) != len(b):
        return f"{len(a)} rows expected, {len(b)} found"
    keys = TABLES[name]
    a = a.sort_values(keys, ignore_index=True)
    b = b[a.columns].sort_values(keys, ignore_index=True)
    wrong = [c for c in a.columns if not a[c].astype("string").equals(b[c].astype("string"))]
    return f"columns differ: {wrong}" if wrong else None


def compare(spark: SparkSession, raw_dir: Path, work_dir: Path) -> dict:
    expected, actual = work_dir / "pandas", work_dir / "spark"
    process(raw_dir, expected)
    for name, frame in build(spark, raw_dir).items():
        frame.write.mode("overwrite").parquet(str(actual / name))
    return {name: differences(expected, actual, name) for name in TABLES}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("raw_dir", type=Path)
    args = parser.parse_args()
    spark = (
        SparkSession.builder.master("local[*]")
        .config("spark.driver.memory", "8g")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    with tempfile.TemporaryDirectory() as work:
        outcome = compare(spark, args.raw_dir, Path(work))
    for name, problem in outcome.items():
        print(f"{name}: {problem or 'match'}")
    sys.exit(1 if any(outcome.values()) else 0)


if __name__ == "__main__":
    main()
