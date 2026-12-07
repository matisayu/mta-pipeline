"""The RunBuilder rules as window functions, for whole tables at once."""

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from silver.runs import (
    GAP_S,
    PREDICTION_CARRIED,
    PREDICTION_KEY,
    PREDICTION_LATEST,
    PREDICTION_VALUES,
    VEHICLE_CARRIED,
    VEHICLE_KEY,
    VEHICLE_VALUES,
)


def snapshot_status(decoded: DataFrame) -> DataFrame:
    """ok, duplicate, out_of_order or decode_error, with the order of the accepted ones."""
    # one global ordering, fine at 2,880 rows a day
    in_order = Window.orderBy("fetched_at", "snapshot_id")
    earlier = F.max("header_ts").over(in_order.rowsBetween(Window.unboundedPreceding, -1))
    rows = decoded.select("snapshot_id", "fetched_at", "header_ts").withColumn("latest", earlier)
    status = (
        F.when(F.col("header_ts").isNull(), "decode_error")
        .when(F.col("latest").isNull() | (F.col("header_ts") > F.col("latest")), "ok")
        .when(F.col("header_ts") == F.col("latest"), "duplicate")
        .otherwise("out_of_order")
    )
    rows = rows.withColumn("status", status).drop("latest")
    by_time = Window.orderBy("header_ts")
    accepted = rows.filter("status = 'ok'").select(
        "snapshot_id",
        "fetched_at",
        F.row_number().over(by_time).alias("seq"),
        (F.col("header_ts") - F.lag("header_ts").over(by_time)).alias("gap_before_s"),
    )
    return rows.join(accepted, ["snapshot_id", "fetched_at"], "left")


def accepted_rows(decoded: DataFrame, status: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Prediction and vehicle rows of accepted snapshots, without shared trip ids."""
    ok = status.filter("status = 'ok'").select("snapshot_id", "fetched_at", "seq", "gap_before_s")
    joined = decoded.join(ok, ["snapshot_id", "fetched_at"])
    common = ["seq", "header_ts", "gap_before_s"]
    predictions = joined.select(*common, F.explode("predictions").alias("r")).select(*common, "r.*")
    vehicles = joined.select(*common, F.explode("vehicles").alias("r")).select(*common, "r.*")

    trip = ["seq", "start_date", "trip_id"]
    repeated_vehicles = vehicles.groupBy(trip).count().filter("count > 1").select(trip)
    repeated_stops = predictions.groupBy(*trip, "stop_id").count().filter("count > 1").select(trip)
    shared = repeated_vehicles.union(repeated_stops).distinct()
    # trip ids can be compared with nulls in start_date
    same = [predictions[c].eqNullSafe(shared[c]) for c in trip]
    kept_predictions = predictions.join(shared, same, "left_anti")
    kept_vehicles = vehicles.join(
        shared, [vehicles[c].eqNullSafe(shared[c]) for c in trip], "left_anti"
    )
    return kept_predictions, kept_vehicles


def collapse(rows: DataFrame, status: DataFrame, key, values, latest, carried) -> DataFrame:
    """One row per unbroken stretch of identical values for a key."""
    by_key = Window.partitionBy(*key).orderBy("seq")
    changed = F.lag("seq").over(by_key).isNull() | (F.lag("seq").over(by_key) != F.col("seq") - 1)
    for column in values:
        changed = changed | ~F.col(column).eqNullSafe(F.lag(column).over(by_key))
    numbered = rows.withColumn("run", F.sum(changed.cast("int")).over(by_key))

    runs = numbered.groupBy(*key, "run").agg(
        *[F.min_by(c, "seq").alias(c) for c in values],
        *[F.max_by(c, "seq").alias(c) for c in latest],
        *[F.min_by(c, "seq").alias(c) for c in carried],
        F.min("header_ts").alias("first_seen_ts"),
        F.max("header_ts").alias("last_seen_ts"),
        F.count("*").alias("snapshot_count"),
        F.min("seq").alias("first_seq"),
        F.max("seq").alias("last_seq"),
    )
    following = F.lead("first_seq").over(Window.partitionBy(*key).orderBy("run"))
    ok = status.filter("status = 'ok'")
    last = ok.agg(F.max("seq")).first()[0]
    after = ok.select((F.col("seq") - 1).alias("last_seq"), F.col("gap_before_s").alias("gap"))
    runs = runs.withColumn("following", following).join(F.broadcast(after), "last_seq", "left")
    reason = (
        F.when(F.col("following") == F.col("last_seq") + 1, "changed")
        .when(F.col("last_seq") == last, "open")
        .when(F.col("gap") > GAP_S, "after_gap")
        .otherwise("left_feed")
    )
    return runs.withColumn("end_reason", reason).drop(
        "run", "first_seq", "last_seq", "following", "gap"
    )


def prediction_runs(rows: DataFrame, status: DataFrame) -> DataFrame:
    return collapse(
        rows, status, PREDICTION_KEY, PREDICTION_VALUES, PREDICTION_LATEST, PREDICTION_CARRIED
    )


def vehicle_runs(rows: DataFrame, status: DataFrame) -> DataFrame:
    return collapse(rows, status, VEHICLE_KEY, VEHICLE_VALUES, (), VEHICLE_CARRIED)
