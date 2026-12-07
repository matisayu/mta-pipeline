"""Check the Spark silver tables against the pandas pipeline on the same raw files."""

import argparse
import sys
import tempfile
from pathlib import Path

import pandas as pd
from pandas.api.types import is_numeric_dtype
from pyspark.sql import SparkSession

from silver import run_day
from spark_jobs.arrivals import attach_schedule, infer_arrivals
from spark_jobs.decode import decode_files
from spark_jobs.runs import accepted_rows, prediction_runs, snapshot_status, vehicle_runs

TABLES = {
    "silver_stop_predictions": ["start_date", "trip_id", "stop_id", "first_seen_ts"],
    "silver_vehicle_positions": ["start_date", "trip_id", "first_seen_ts"],
}
ARRIVALS = "silver_actual_arrivals"
SORT_KEYS = {**TABLES, ARRIVALS: ["start_date", "trip_id", "stop_id", "static_trip_id"]}


def build(spark: SparkSession, raw_dir: Path, work_dir: Path) -> dict:
    files = (
        spark.read.format("binaryFile")
        .option("pathGlobFilter", "*.pb")
        .option("recursiveFileLookup", "true")
        .load(str(raw_dir))
    )
    # staged on disk, as the job does: the nested rows do not fit in memory
    staging = str(work_dir / "staging")
    decode_files(files).write.mode("overwrite").parquet(staging)
    decoded = spark.read.parquet(staging)
    status = snapshot_status(decoded).cache()
    predictions, vehicles = accepted_rows(decoded, status)
    return {
        "silver_stop_predictions": prediction_runs(predictions, status),
        "silver_vehicle_positions": vehicle_runs(vehicles, status),
    }


def same_values(a: pd.Series, b: pd.Series) -> bool:
    # a column with nulls can be integer on one side and float on the other
    if is_numeric_dtype(a) or is_numeric_dtype(b):
        return pd.to_numeric(a).astype("Float64").equals(pd.to_numeric(b).astype("Float64"))
    return a.astype("string").equals(b.astype("string"))


def differences(expected: Path, actual: Path, name: str) -> str | None:
    """None when both parquet tables hold the same rows."""
    a = pd.read_parquet(expected / name)
    b = pd.read_parquet(actual / name)
    if len(a) != len(b):
        return f"{len(a)} rows expected, {len(b)} found"
    keys = [k for k in SORT_KEYS[name] if k in a.columns]
    a = a.sort_values(keys, ignore_index=True)
    b = b[a.columns].sort_values(keys, ignore_index=True)
    wrong = [c for c in a.columns if not same_values(a[c], b[c])]
    return f"columns differ: {wrong}" if wrong else None


def compare(spark: SparkSession, raw_dir: Path, work_dir: Path, expected: Path = None) -> dict:
    """expected is an existing pandas silver folder; without one it is built here."""
    if expected is None:
        expected = work_dir / "pandas"
        run_day.run(raw_dir, expected)
    actual = work_dir / "spark"
    for name, frame in build(spark, raw_dir, work_dir).items():
        frame.write.mode("overwrite").parquet(str(actual / name))

    runs = [spark.read.parquet(str(actual / name)) for name in TABLES]
    arrivals = infer_arrivals(*runs)
    names = list(TABLES) + [ARRIVALS]
    # the schedule tables come from the same Python code on both sides
    schedule_dir = expected / "silver_schedule_stop_times"
    if schedule_dir.exists():
        arrivals = attach_schedule(arrivals, spark.read.parquet(str(schedule_dir)))
    arrivals.write.mode("overwrite").parquet(str(actual / ARRIVALS))
    return {name: differences(expected, actual, name) for name in names}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("raw_dir", type=Path)
    parser.add_argument("--expected", type=Path, help="silver folder already built by pandas")
    args = parser.parse_args()
    spark = (
        SparkSession.builder.master("local[4]")
        .config("spark.driver.memory", "12g")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "400")
        .getOrCreate()
    )
    with tempfile.TemporaryDirectory() as work:
        outcome = compare(spark, args.raw_dir, Path(work), args.expected)
    for name, problem in outcome.items():
        print(f"{name}: {problem or 'match'}")
    sys.exit(1 if any(outcome.values()) else 0)


if __name__ == "__main__":
    main()
