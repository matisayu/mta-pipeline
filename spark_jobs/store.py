"""Where the job keeps tables: Unity Catalog on Databricks, parquet folders locally."""

from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from spark_jobs.catalog import DESCRIPTIONS

DATE_COLUMNS = {
    "stg_snapshots": "fetch_date",
    "silver_snapshots": "snapshot_date",
    "silver_stop_predictions": "start_date",
    "silver_vehicle_positions": "start_date",
    "silver_actual_arrivals": "start_date",
    "silver_schedule_stop_times": "service_date",
    "dim_service_date": "service_date",
}


NO_DATE = (
    "gold_capture_quality",
    "gold_pipeline_health",
    "gold_station",
    "gold_time_bucket",
    "gold_day_type",
)


def date_column(name: str) -> str | None:
    if name in NO_DATE:
        return None
    if name.startswith(("fact_", "gold_")):
        return "service_date"
    return DATE_COLUMNS.get(name)


def between(frame: DataFrame, name: str, dates: tuple | None) -> DataFrame:
    column = date_column(name)
    if column is None or dates is None:
        return frame
    return frame.filter(F.col(column).between(*dates))


class LocalStore:
    def __init__(self, spark: SparkSession, root: Path):
        self.spark, self.root = spark, Path(root)

    def read(self, name: str, dates: tuple | None = None) -> DataFrame:
        return between(self.spark.read.parquet(str(self.root / name)), name, dates)

    def write(self, name: str, frame: DataFrame, dates: tuple | None = None) -> None:
        between(frame, name, dates).write.mode("overwrite").parquet(str(self.root / name))


class UnityStore:
    def __init__(self, spark: SparkSession, catalog: str):
        self.spark, self.catalog = spark, catalog

    def table(self, name: str) -> str:
        if name.startswith("gold_"):
            return f"{self.catalog}.gold.{name.removeprefix('gold_')}"
        if name.startswith("fact_"):
            return f"{self.catalog}.gold.{name}"
        return f"{self.catalog}.silver.{name.removeprefix('silver_')}"

    def read(self, name: str, dates: tuple | None = None) -> DataFrame:
        return between(self.spark.table(self.table(name)), name, dates)

    def write(self, name: str, frame: DataFrame, dates: tuple | None = None) -> None:
        target, column = self.table(name), date_column(name)
        writer = between(frame, name, dates).write.format("delta").mode("overwrite")
        if column and dates and self.spark.catalog.tableExists(target):
            # replaces only these dates, so a rerun gives the same table
            first, last = dates
            writer = writer.option("replaceWhere", f"{column} BETWEEN '{first}' AND '{last}'")
        writer.saveAsTable(target)
        comment = DESCRIPTIONS.get(name)
        if comment:
            self.spark.sql(f"COMMENT ON TABLE {target} IS '{comment}'")
