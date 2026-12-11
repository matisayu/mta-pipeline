"""One task of the pipeline per call: mta-job TASK --lake PATH."""

import argparse
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import pandas as pd
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from gold import dimensions
from silver import checks, schedule
from silver.runs import PREDICTION_KEY, VEHICLE_KEY
from spark_jobs import arrivals, gold, monitor
from spark_jobs import checks as spark_checks
from spark_jobs.decode import decode_files
from spark_jobs.runs import accepted_rows, prediction_runs, snapshot_status, vehicle_runs
from spark_jobs.store import LocalStore, UnityStore

FEED = "feed=nyct-gtfs-nqrw"
SCHEDULES = "static_gtfs/source=subway-supplemented"
CHECK_SCHEMA = "check string, status string, detail string"


def shift(day: str, days: int) -> str:
    return (date.fromisoformat(day) + timedelta(days=days)).isoformat()


def default_dates(now: datetime) -> tuple:
    """The two New York service dates that have finished."""
    yesterday = (now - timedelta(hours=10)).date() - timedelta(days=1)
    return (yesterday - timedelta(days=1)).isoformat(), yesterday.isoformat()


def padded(dates: tuple) -> tuple:
    return shift(dates[0], -1), shift(dates[1], 1)


def staged(files: DataFrame) -> DataFrame:
    return decode_files(files).withColumn("fetch_date", F.date_format("fetched_at", "yyyy-MM-dd"))


def ingest(spark, store, lake: str, checkpoint: str | None) -> None:
    source = f"{lake}/{FEED}"
    if checkpoint is None:
        reader = spark.read.format("binaryFile").option("recursiveFileLookup", "true")
        files = reader.option("pathGlobFilter", "*.pb").load(source)
        store.write("stg_snapshots", staged(files))
        return
    # Auto Loader remembers which files it has loaded
    stream = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "binaryFile")
        .option("pathGlobFilter", "*.pb")
        .load(source)
    )
    query = (
        staged(stream)
        .writeStream.option("checkpointLocation", checkpoint)
        .trigger(availableNow=True)
        .toTable(store.table("stg_snapshots"))
    )
    query.awaitTermination()


def runs(spark, store, dates: tuple) -> None:
    decoded = store.read("stg_snapshots", padded(dates))
    status = snapshot_status(decoded).cache()
    predictions, vehicles = accepted_rows(decoded, status)
    kept = (
        predictions.select("seq")
        .unionByName(vehicles.select("seq"))
        .groupBy("seq")
        .agg(F.count("*").alias("kept"))
    )
    sizes = decoded.select(
        "snapshot_id",
        "fetched_at",
        "header_ts",
        F.size("predictions").alias("prediction_rows"),
        F.size("vehicles").alias("vehicle_rows"),
    )
    snapshots = (
        status.join(sizes, ["snapshot_id", "fetched_at", "header_ts"])
        .join(kept, "seq", "left")
        .withColumn(
            "shared_id_rows",
            F.when(
                F.col("status") == "ok",
                F.col("prediction_rows") + F.col("vehicle_rows") - F.coalesce("kept", F.lit(0)),
            ),
        )
        .withColumn("snapshot_date", F.date_format("fetched_at", "yyyy-MM-dd"))
        .drop("kept", "seq")
    )
    results = []
    for name, rows, collapse, key, label in [
        ("silver_stop_predictions", predictions, prediction_runs, PREDICTION_KEY, "predictions"),
        ("silver_vehicle_positions", vehicles, vehicle_runs, VEHICLE_KEY, "vehicles"),
    ]:
        built = collapse(rows, status).cache()
        results += spark_checks.run_checks(built, list(key), rows.count(), label)
        store.write(name, built, dates)
        built.unpersist()
    store.write("silver_snapshots", snapshots, dates)
    store.write("silver_run_checks", spark.createDataFrame(results, CHECK_SCHEMA))


def schedule_files(spark, lake: str, days: list) -> dict:
    """Zip bytes by service date: <date>.zip locally, else the version archived that day."""
    root = Path(lake) / "schedules"
    if root.is_dir():
        return {d: (root / f"{d}.zip").read_bytes() for d in days if (root / f"{d}.zip").exists()}
    listing = (
        spark.read.format("binaryFile")
        .option("recursiveFileLookup", "true")
        .option("pathGlobFilter", "*.zip")
        .load(f"{lake}/{SCHEDULES}")
    )
    found = listing.select("path", F.unix_timestamp("modificationTime").alias("at")).collect()
    versions = [(datetime.fromtimestamp(r["at"], UTC).isoformat(), r["path"]) for r in found]
    chosen = {d: schedule.pick_version(versions, d) for d in days}
    content = {}
    for path in {p for p in chosen.values() if p}:
        content[path] = bytes(listing.filter(F.col("path") == path).first()["content"])
    return {d: content[p] for d, p in chosen.items() if p}


def load_schedule(spark, store, lake: str, dates: tuple, route: str = "N") -> None:
    days, day = [], shift(dates[0], -1)
    while day <= dates[1]:
        days.append(day)
        day = shift(day, 1)
    files = schedule_files(spark, lake, days)
    if not files:
        raise ValueError(f"no schedule archived for {days[0]} to {days[-1]}")
    tables = {d: schedule.read_schedule(content) for d, content in files.items()}
    stop_times = pd.concat(
        [schedule.schedule_stop_times(t, d) for d, t in tables.items()], ignore_index=True
    )
    latest = tables[max(tables)]
    order = pd.DataFrame({"parent_station": schedule.station_order(stop_times, route)})
    order["position"] = range(len(order))

    def save(name, frame, window=None):
        rows = frame.astype(object).where(frame.notna(), None).to_dict("records")
        store.write(name, spark.createDataFrame(rows, spark_schema(frame)), window)

    window = (days[0], days[-1])
    save("silver_schedule_stop_times", stop_times, window)
    info = pd.DataFrame([schedule.service_day_info(t, d) for d, t in tables.items()])
    save("dim_service_date", info, window)
    save("gold_service_date", dimensions.service_date(info), window)
    save("dim_stops", schedule.dim_stops(latest))
    save("dim_station_order", order)
    save("gold_station", dimensions.station(schedule.dim_stops(latest), order, route))
    save("gold_time_bucket", dimensions.time_bucket())
    save("gold_day_type", dimensions.day_type())


def spark_schema(frame: pd.DataFrame) -> str:
    kinds = {"i": "long", "f": "double", "b": "boolean"}
    return ", ".join(f"{c} {kinds.get(t.kind, 'string')}" for c, t in frame.dtypes.items())


def match_arrivals(store, dates: tuple) -> None:
    inferred = arrivals.infer_arrivals(
        store.read("silver_stop_predictions", dates),
        store.read("silver_vehicle_positions", dates),
    )
    matched = arrivals.attach_schedule(inferred, store.read("silver_schedule_stop_times"))
    store.write("silver_actual_arrivals", matched, dates)


def fail_on(results: list) -> None:
    for item in results:
        print(f"{item['status'].upper():5s} {item['check']}: {item['detail']}")
    failed = [r["check"] for r in results if r["status"] == "fail"]
    if failed:
        raise SystemExit(f"checks failed: {', '.join(failed)}")


def header_bounds(store, dates: tuple) -> tuple:
    """First and last snapshot silver read for these dates, padding included."""
    stats = (
        store.read("stg_snapshots", padded(dates))
        .agg(F.min("header_ts"), F.max("header_ts"))
        .first()
    )
    return int(stats[0]), int(stats[1])


def silver_checks(spark, store, dates: tuple) -> None:
    rows = store.read("silver_snapshots", dates).collect()
    snapshots = pd.DataFrame([r.asDict() for r in rows])
    for column in ["header_ts", "gap_before_s", "shared_id_rows"]:
        snapshots[column] = snapshots[column].astype("Int64")
    results = checks.snapshot_checks(snapshots)
    results += [r.asDict() for r in store.read("silver_run_checks").collect()]
    results += spark_checks.arrival_checks(
        store.read("silver_actual_arrivals", dates),
        *header_bounds(store, dates),
    )
    store.write("silver_quality_report", spark.createDataFrame(results, CHECK_SCHEMA))
    fail_on(results)


def gold_table(spark, store, name: str, dates: tuple, route: str = "N") -> None:
    def read(source):
        window = dates if source.startswith(("fact_", "gold_")) else padded(dates)
        return store.read(source, window)

    store.write(name, gold.build_table(spark, name, read, route), dates)


def gold_checks(store, dates: tuple, route: str = "N") -> None:
    pairs = store.read("fact_headway", dates)
    trips = store.read("fact_trip_service", dates)
    planned = store.read("silver_schedule_stop_times", dates).filter(F.col("route_id") == route)
    expected = planned.select("service_date", "static_trip_id").distinct().count()
    classified = trips.filter(~F.col("status").isin("unscheduled", "relabelled_live")).count()
    gaps = store.read("silver_snapshots", padded(dates)).filter(
        f"status = 'ok' AND gap_before_s > {gold.GAP_S}"
    )
    touching = (
        pairs.filter("reason = ''")
        .join(
            F.broadcast(gaps),
            (F.col("start_ts") < F.col("header_ts"))
            & (F.col("end_ts") > F.col("header_ts") - F.col("gap_before_s")),
        )
        .count()
    )
    fail_on(
        [
            checks.result(
                "no_valid_headway_touches_a_capture_gap",
                touching == 0,
                f"{touching} valid intervals overlap a gap",
            ),
            checks.result(
                "scheduled_trips_accounted_for",
                classified == expected,
                f"{classified} classified of {expected} scheduled trips",
            ),
        ]
    )


def check_health(spark, store, dates: tuple, now) -> None:
    results = monitor.health(store, dates, now)
    checked = datetime.now(UTC).isoformat() if now is None else now.isoformat()
    rows = [(checked, r["check"], r["status"], r["detail"]) for r in results]
    schema = "checked_at string, check string, status string, detail string"
    store.write("gold_pipeline_health", spark.createDataFrame(rows, schema))
    fail_on(results)


def run_task(spark, store, task: str, lake: str, dates: tuple, checkpoint=None, now=None) -> None:
    if task == "ingest":
        ingest(spark, store, lake, checkpoint)
    elif task == "runs":
        runs(spark, store, dates)
    elif task == "schedule":
        load_schedule(spark, store, lake, dates)
    elif task == "arrivals":
        match_arrivals(store, dates)
    elif task == "silver_checks":
        silver_checks(spark, store, dates)
    elif task == "gold_checks":
        gold_checks(store, dates)
    elif task == "monitor":
        check_health(spark, store, dates, now)
    elif task in gold.TABLES:
        gold_table(spark, store, task, dates)
    else:
        raise ValueError(f"unknown task {task}")


def decode_one(spark, lake: str) -> None:
    """Smallest cluster test: the runtime can decode one snapshot."""
    files = (
        spark.read.format("binaryFile")
        .option("recursiveFileLookup", "true")
        .option("pathGlobFilter", "*.pb")
        .load(f"{lake}/{FEED}")
        .limit(1)
    )
    row = decode_files(files).selectExpr("header_ts", "size(predictions) AS predictions").first()
    if row["header_ts"] is None:
        raise SystemExit("snapshot did not decode")
    print(f"decoded header {row['header_ts']} with {row['predictions']} predictions")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("task")
    parser.add_argument("--lake", required=True, help="bronze root")
    parser.add_argument("--catalog", default="mta")
    parser.add_argument("--local", type=Path, help="write parquet here instead of Unity Catalog")
    parser.add_argument("--checkpoint", help="Auto Loader checkpoint folder")
    parser.add_argument("--start", default="")
    parser.add_argument("--end", default="")
    args = parser.parse_args()

    spark = SparkSession.builder.getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    if args.task == "decode_one":
        decode_one(spark, args.lake)
        return
    first, last = default_dates(datetime.now(UTC))
    dates = (args.start or first, args.end or last)
    store = LocalStore(spark, args.local) if args.local else UnityStore(spark, args.catalog)
    run_task(spark, store, args.task, args.lake, dates, args.checkpoint, datetime.now(UTC))


if __name__ == "__main__":
    main()
