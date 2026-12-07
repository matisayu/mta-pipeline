import os
import shutil
import sys
from pathlib import Path

import pytest

pytest.importorskip("pyspark")

from pyspark.sql import SparkSession  # noqa: E402

from spark_jobs.compare import compare  # noqa: E402
from tests.helpers import make_stop_feed  # noqa: E402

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
    }
