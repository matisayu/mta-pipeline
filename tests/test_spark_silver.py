import os
import shutil
import sys
from datetime import datetime
from pathlib import Path

import pandas as pd
import pytest

pytest.importorskip("pyspark")

from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from silver.schedule import (  # noqa: E402
    attach_schedule,
    read_schedule,
    schedule_stop_times,
    service_day_start,
)
from spark_jobs import monitor  # noqa: E402
from spark_jobs.arrivals import attach_schedule as spark_attach  # noqa: E402
from spark_jobs.compare import compare, same_values  # noqa: E402
from tests.helpers import make_stop_feed  # noqa: E402
from tests.test_schedule import arrival, make_zip, with_overnight_trip  # noqa: E402

HOMEBREW_JAVA = Path("/opt/homebrew/opt/openjdk@17")


@pytest.fixture(scope="module")
def spark():
    if "JAVA_HOME" not in os.environ and HOMEBREW_JAVA.exists():
        os.environ["JAVA_HOME"] = str(HOMEBREW_JAVA)
    if "JAVA_HOME" not in os.environ and not shutil.which("java"):
        pytest.skip("Java is not installed")
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYTHONPATH"] = str(Path(__file__).parents[1])
    session = (
        SparkSession.builder.master("local[2]")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    yield session
    session.stop()


def write(raw: Path, second: int, payload: bytes) -> None:
    raw.mkdir(exist_ok=True)
    (raw / f"20261201T0000{second:02d}Z_{second:08x}.pb").write_bytes(payload)


def test_spark_runs_match_the_pandas_runs(spark, tmp_path):
    raw = tmp_path / "raw"
    a, b = ("t1", "R01N", 5000), ("t2", "R01N", 6000)
    moved = ("t1", "R01N", 5030)
    write(raw, 1, make_stop_feed(1000, [a, b]))
    write(raw, 2, make_stop_feed(1030, [a, b]))
    write(raw, 3, make_stop_feed(1030, [a, b]))  # duplicate
    write(raw, 4, make_stop_feed(1060, [moved]))  # t1 changes, t2 leaves
    write(raw, 5, make_stop_feed(1000, [a]))  # out of order
    write(raw, 6, b"not a feed")
    write(raw, 7, make_stop_feed(1200, [b]))  # t2 returns after a gap, t1 leaves in it
    write(raw, 8, make_stop_feed(1230, [b, b, a]))  # shared id

    assert compare(spark, raw, tmp_path) == {
        "silver_stop_predictions": None,
        "silver_vehicle_positions": None,
        "silver_actual_arrivals": None,
    }


def test_spark_schedule_match_agrees_with_pandas(spark, tmp_path):
    tables = read_schedule(make_zip(with_overnight_trip()))
    days = ["2026-11-26", "2026-11-27"]
    schedule = pd.concat([schedule_stop_times(tables, d) for d in days], ignore_index=True)
    start = service_day_start("2026-11-27")
    rows = [
        arrival("000600_N..S20R", "R01S", start + 400),
        arrival("000600_N..S", "R01S", start + 410),
        arrival("000600_N..N20R", "R03N", start + 380),
        arrival("999999_N..S20R", "R01S", start + 400),
    ]
    arrivals = pd.DataFrame(rows)
    arrivals.to_parquet(tmp_path / "arrivals.parquet")
    schedule.to_parquet(tmp_path / "schedule.parquet")

    expected = attach_schedule(arrivals, tables)
    spark_attach(
        spark.read.parquet(str(tmp_path / "arrivals.parquet")),
        spark.read.parquet(str(tmp_path / "schedule.parquet")),
    ).write.parquet(str(tmp_path / "matched"))
    actual = pd.read_parquet(tmp_path / "matched")

    keys = ["trip_id", "stop_id"]
    expected = expected.sort_values(keys, ignore_index=True)
    actual = actual[expected.columns].sort_values(keys, ignore_index=True)
    assert list(actual["match_kind"]) == list(expected["match_kind"])
    assert all(same_values(expected[c], actual[c]) for c in expected.columns)


def test_freshness_looks_past_the_processed_window(spark):
    rows = [
        ("2026-12-08", datetime(2026, 12, 8, 23, 59)),
        ("2026-12-09", datetime(2026, 12, 9, 13, 0)),
    ]
    staged = spark.createDataFrame(rows, "fetch_date string, fetched_at timestamp")
    day_column = {
        "silver_actual_arrivals": "start_date",
        "silver_schedule_stop_times": "service_date",
        "fact_headway": "service_date",
    }

    class Store:
        def read(self, name, dates=None):
            if name == "stg_snapshots":
                return (
                    staged if dates is None else staged.filter(F.col("fetch_date").between(*dates))
                )
            return spark.createDataFrame([], f"{day_column[name]} string")

    results = monitor.health(Store(), ("2026-12-07", "2026-12-08"), datetime(2026, 12, 9, 13, 5))
    assert next(r for r in results if r["check"] == "snapshots_fresh")["status"] == "pass"
