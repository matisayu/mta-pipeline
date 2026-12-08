"""Gold tables in Spark SQL, one file per table under sql/."""

import re
from pathlib import Path

import pandas as pd
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from gold import (
    adherence,
    gaps_bunching,
    headways,
    points,
    predictions,
    quality,
    runtimes,
    service,
)
from gold.buckets import BUCKET_EDGES, BUCKET_NAMES, NEW_YORK, RAIL_DAY_START_HOUR
from silver.runs import GAP_S

SQL_DIR = Path(__file__).parent / "sql"
SOURCES = [
    "silver_actual_arrivals",
    "silver_schedule_stop_times",
    "silver_stop_predictions",
    "silver_snapshots",
    "silver_quality_report",
    "dim_service_date",
]
# in dependency order
VIEWS = [
    "capture_bounds",
    "fact_headway",
    "headway_stats",
    "headway_compare",
    "gold_headways",
    "gold_wait_time",
    "fact_adherence",
    "gold_schedule_adherence",
    "gold_gaps_bunching",
    "fact_segment",
    "gold_run_times",
    "trip_candidates",
    "trips_paired",
    "fact_trip_service",
    "gold_service_delivered",
    "gold_capture_quality",
    "fact_prediction_error",
    "gold_prediction_accuracy",
]
TABLES = [v for v in VIEWS if v.startswith(("fact_", "gold_"))]
TRIP_COLUMNS = (
    "service_date string, rt_trip_id string, route_id string, direction string, "
    "start_ts long, n_observed long, status string, reason string"
)


def parameters(route: str) -> dict:
    return {
        "ROUTE": route,
        "HORIZONS": ", ".join(map(str, predictions.HORIZONS_MIN)),
        "GAP_S": GAP_S,
        "MAX_HEADWAY_S": headways.MAX_HEADWAY_S,
        "MIN_SAMPLE": headways.MIN_SAMPLE,
        "NEAR_GAP_S": points.NEAR_GAP_S,
        "EARLY_S": adherence.EARLY_S,
        "LATE_S": adherence.LATE_S,
        "GAP_MULTIPLE": gaps_bunching.GAP_MULTIPLE,
        "BUNCH_MULTIPLE": gaps_bunching.BUNCH_MULTIPLE,
        "MAX_SEGMENT_S": runtimes.MAX_SEGMENT_S,
        "DELIVERED_SHARE": service.DELIVERED_SHARE,
        "SNAPSHOT_INTERVAL_S": quality.SNAPSHOT_INTERVAL_S,
    }


def time_helpers(sql: str) -> str:
    """Expand new_york, time_bucket and rail_day; Spark 3.5 has no SQL functions."""
    local = f"from_utc_timestamp(timestamp_seconds({{0}}), '{NEW_YORK}')"
    cases = " ".join(
        f"WHEN hour({local}) < {edge} THEN '{name}'"
        for edge, name in zip(BUCKET_EDGES[1:], BUCKET_NAMES, strict=True)
    )
    templates = {
        "new_york": local,
        "time_bucket": f"CASE {cases} END",
        "rail_day": f"date_format({local} - INTERVAL {RAIL_DAY_START_HOUR} HOURS, 'yyyy-MM-dd')",
    }
    return re.sub(
        r"\b(new_york|time_bucket|rail_day)\(([\w.]+)\)",
        lambda m: templates[m[1]].format(m[2]),
        sql,
    )


def pair_group(rows: list) -> list:
    frame = pd.DataFrame([r.asDict() for r in rows])
    frame = frame.sort_values(["part", "key_1", "key_2"], ignore_index=True)
    names = [c.split()[0] for c in TRIP_COLUMNS.split(", ")]
    return list(service.pair_relabelled(frame)[names].itertuples(index=False, name=None))


def paired_trips(candidates: DataFrame) -> DataFrame:
    """Greedy one to one pairing, which plain SQL cannot express."""
    pair = F.udf(pair_group, f"array<struct<{TRIP_COLUMNS.replace(' ', ':').replace(',:', ',')}>>")
    grouped = candidates.groupBy("route_id", "direction").agg(
        F.collect_list(F.struct(*candidates.columns)).alias("trips")
    )
    return grouped.select(F.inline(pair("trips")))


def query(name: str) -> str:
    return (SQL_DIR / f"{name}.sql").read_text()


def depends(name: str) -> list:
    """Sources and views the SQL of a view reads."""
    if name == "trips_paired":
        return ["trip_candidates"]
    words = set(re.findall(r"\b(?:FROM|JOIN)\s+(\w+)", query(name)))
    words |= set(re.findall(r"\bFROM capture_bounds, ([\w, ]+)", query(name)))
    names = set(SOURCES) | set(VIEWS)
    if name == "gold_capture_quality":
        words |= {"silver_snapshots", "silver_actual_arrivals", "silver_quality_report"}
    return sorted((words & names) - {name})


def view(spark: SparkSession, name: str, route: str) -> DataFrame:
    if name == "trips_paired":
        return paired_trips(spark.table("trip_candidates"))
    return spark.sql(time_helpers(query(name).format(**parameters(route))))


def build_table(spark: SparkSession, name: str, read, route: str = "N") -> DataFrame:
    """One persisted table. read(name) supplies the sources and other persisted tables."""
    done = set()

    def register(item: str) -> None:
        if item in done:
            return
        done.add(item)
        if item in SOURCES or (item in TABLES and item != name):
            read(item).createOrReplaceTempView(item)
            return
        for other in depends(item):
            register(other)
        view(spark, item, route).createOrReplaceTempView(item)

    register(name)
    return spark.table(name)


def build(spark: SparkSession, silver_dir: Path, route: str = "N") -> dict:
    for name in SOURCES:
        spark.read.parquet(str(silver_dir / name)).createOrReplaceTempView(name)
    for name in VIEWS:
        view(spark, name, route).createOrReplaceTempView(name)
    return {name: spark.table(name) for name in TABLES}
