"""Check the Spark gold tables against the pandas gold tables."""

import argparse
import sys
import tempfile
from pathlib import Path

import pandas as pd
from pandas.api.types import is_numeric_dtype
from pyspark.sql import SparkSession

from spark_jobs.gold import build


def normalised(frame: pd.DataFrame, columns: list) -> pd.DataFrame:
    out = {}
    for name in columns:
        column = frame[name]
        if is_numeric_dtype(column):
            out[name] = pd.to_numeric(column).astype("Float64").round(6)
        else:
            out[name] = column.astype("string")
    return pd.DataFrame(out).sort_values(columns, ignore_index=True)


def differences(expected: pd.DataFrame, actual: pd.DataFrame) -> str | None:
    if len(expected) != len(actual):
        return f"{len(expected)} rows expected, {len(actual)} found"
    columns = list(expected.columns)
    missing = sorted(set(columns) - set(actual.columns))
    if missing:
        return f"columns missing: {missing}"
    a, b = normalised(expected, columns), normalised(actual, columns)
    wrong = [
        f"{c} ({(~(a[c].eq(b[c]).fillna(a[c].isna() & b[c].isna()))).sum()})"
        for c in columns
        if not a[c].equals(b[c])
    ]
    return f"columns differ: {wrong}" if wrong else None


def compare(spark: SparkSession, silver_dir: Path, expected: Path, work_dir: Path) -> dict:
    outcome = {}
    for name, frame in build(spark, silver_dir).items():
        target = str(work_dir / "spark_gold" / name)
        frame.write.mode("overwrite").parquet(target)
        outcome[name] = differences(pd.read_parquet(expected / name), pd.read_parquet(target))
    return outcome


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("silver_dir", type=Path)
    parser.add_argument("gold_dir", type=Path)
    args = parser.parse_args()
    spark = (
        SparkSession.builder.master("local[4]")
        .config("spark.driver.memory", "8g")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "16")
        .getOrCreate()
    )
    with tempfile.TemporaryDirectory() as work:
        outcome = compare(spark, args.silver_dir, args.gold_dir, Path(work))
    for name, problem in outcome.items():
        print(f"{name}: {problem or 'match'}")
    sys.exit(1 if any(outcome.values()) else 0)


if __name__ == "__main__":
    main()
