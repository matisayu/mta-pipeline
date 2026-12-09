"""Run every job task on local files and compare with the pandas gold tables."""

import argparse
import sys
import tempfile
from pathlib import Path

import pandas as pd
from pyspark.sql import SparkSession

from spark_jobs import gold, job
from spark_jobs.compare_gold import differences
from spark_jobs.store import LocalStore

TASKS = [
    "ingest",
    "runs",
    "schedule",
    "arrivals",
    "silver_checks",
    *gold.TABLES,
    "gold_checks",
    "monitor",
]


def run_all(spark, store, lake: Path, dates: tuple) -> None:
    for task in TASKS:
        print(f"== {task}", flush=True)
        job.run_task(spark, store, task, str(lake), dates, now=None)
        spark.catalog.clearCache()


def lake_folder(root: Path, raw_dir: Path, schedules: Path) -> Path:
    """The bronze layout, as links to the local files."""
    (root / job.FEED).symlink_to(raw_dir.resolve())
    (root / "schedules").symlink_to(schedules.resolve())
    return root


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("data_dir", type=Path, help="folder with raw, schedules and gold")
    parser.add_argument("start")
    parser.add_argument("end")
    args = parser.parse_args()
    spark = (
        SparkSession.builder.master("local[4]")
        .config("spark.driver.memory", "12g")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "400")
        .getOrCreate()
    )
    with tempfile.TemporaryDirectory() as work:
        root = Path(work) / "lake"
        root.mkdir()
        lake = lake_folder(root, args.data_dir / "raw", args.data_dir / "schedules")
        store = LocalStore(spark, Path(work) / "tables")
        run_all(spark, store, lake, (args.start, args.end))
        outcome = {
            name: differences(
                pd.read_parquet(args.data_dir / "gold" / name),
                pd.read_parquet(store.root / name),
            )
            for name in gold.TABLES
        }
    for name, problem in outcome.items():
        print(f"{name}: {problem or 'match'}")
    sys.exit(1 if any(outcome.values()) else 0)


if __name__ == "__main__":
    main()
