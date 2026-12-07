"""Actual arrivals from the two signals, matched to the schedule."""

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from silver.arrivals import KEY, PASS_TOLERANCE_S
from silver.schedule import SCHEDULE_COLUMNS

BARE_ID = r"^\d+_\w+\.\.[NS]$"
PREFIX = r"^(\d+_\w+\.\.[NS])"


def prediction_signal(runs: DataFrame) -> DataFrame:
    """Last run per trip and stop, if the stop left the feed after its predicted time."""
    latest = Window.partitionBy(*KEY).orderBy(F.desc("first_seen_ts"))
    final = runs.dropna(subset=KEY).withColumn("n", F.row_number().over(latest)).filter("n = 1")
    final = final.filter("end_reason = 'left_feed'").withColumn(
        "prediction_ts", F.coalesce("predicted_arrival", "predicted_departure")
    )
    reached = F.col("prediction_ts") <= F.col("last_seen_ts") + PASS_TOLERANCE_S
    return final.filter(reached).select(*KEY, "route_id", "direction", "train_id", "prediction_ts")


def position_signal(vehicle_runs: DataFrame) -> DataFrame:
    stopped = vehicle_runs.filter("status = 'STOPPED_AT'").dropna(subset=KEY)
    arrival = F.coalesce("vehicle_ts", "first_seen_ts")
    return stopped.groupBy(*KEY).agg(
        F.min_by("route_id", "first_seen_ts").alias("position_route_id"),
        F.min_by(arrival, "first_seen_ts").alias("position_arrival_ts"),
        F.max("last_seen_ts").alias("position_last_stopped_ts"),
    )


def infer_arrivals(predictions: DataFrame, vehicles: DataFrame) -> DataFrame:
    merged = prediction_signal(predictions).join(position_signal(vehicles), KEY, "full")
    has_prediction = F.col("prediction_ts").isNotNull()
    has_position = F.col("position_arrival_ts").isNotNull()
    from_id = F.regexp_extract("trip_id", r"\.\.([NS])", 1)
    return merged.select(
        *KEY,
        F.coalesce("route_id", "position_route_id").alias("route_id"),
        F.coalesce("direction", F.when(from_id != "", from_id)).alias("direction"),
        "train_id",
        "prediction_ts",
        "position_arrival_ts",
        "position_last_stopped_ts",
        F.when(has_prediction & has_position, "both")
        .when(has_position, "position")
        .otherwise("prediction")
        .alias("method"),
        F.coalesce("position_arrival_ts", "prediction_ts").alias("actual_arrival_ts"),
        (F.col("prediction_ts") - F.col("position_arrival_ts")).alias(
            "prediction_minus_position_s"
        ),
        (F.col("position_last_stopped_ts") - F.col("position_arrival_ts")).alias("observed_stop_s"),
    )


def usable(schedule: DataFrame) -> DataFrame:
    """Drop real-time ids that fit more than one scheduled trip on a date."""
    trips = schedule.select("service_date", "rt_trip_id", "static_trip_id").distinct()
    repeated = trips.groupBy("service_date", "rt_trip_id").count().filter("count > 1")
    return schedule.join(repeated, ["service_date", "rt_trip_id"], "left_anti")


def match(arrivals: DataFrame, candidates: DataFrame, kind: str) -> tuple[DataFrame, DataFrame]:
    """Split arrivals into those matched on (match_date, match_id, stop_id) and the rest."""
    keys = ["match_date", "match_id", "stop_id"]
    columns = arrivals.columns
    joined = arrivals.join(candidates, keys, "left")
    found = joined.filter(F.col("static_trip_id").isNotNull())
    rest = joined.filter(F.col("static_trip_id").isNull()).select(columns)
    return found.withColumn("match_kind", F.lit(kind)), rest


def candidates(schedule: DataFrame, match_id) -> DataFrame:
    return schedule.select(
        F.col("service_date").alias("match_date"),
        match_id.alias("match_id"),
        "stop_id",
        *SCHEDULE_COLUMNS,
    )


def attach_schedule(arrivals: DataFrame, schedule: DataFrame) -> DataFrame:
    schedule = usable(schedule)
    rows = arrivals.filter("start_date IS NOT NULL")
    columns = rows.columns

    # same day, exact id
    rows = rows.withColumn("match_date", F.col("start_date")).withColumn(
        "match_id", F.col("trip_id")
    )
    same, rest = match(rows, candidates(schedule, F.col("rt_trip_id")), "same_day")

    # same day, id without its path code, when only one trip fits
    prefix = F.regexp_extract("rt_trip_id", PREFIX, 1)
    fits = (
        schedule.withColumn("prefix", prefix)
        .groupBy("service_date", "prefix")
        .agg(F.countDistinct("static_trip_id").alias("n"))
        .filter("n = 1")
        .drop("n")
    )
    single = schedule.withColumn("prefix", prefix).join(fits, ["service_date", "prefix"])
    bare = rest.filter(F.col("trip_id").rlike(BARE_ID))
    omitted, bare_rest = match(bare, candidates(single, F.col("prefix")), "path_omitted")
    rest = rest.filter(~F.col("trip_id").rlike(BARE_ID)).unionByName(bare_rest)

    # after midnight: previous service date, origin code plus 24 hours
    code = F.split("trip_id", "_", 2)
    shifted = F.concat(F.format_string("%06d", code[0].cast("int") + 144000), F.lit("_"), code[1])
    rest = rest.withColumn("match_date", F.date_sub("start_date", 1).cast("string")).withColumn(
        "match_id", shifted
    )
    previous, unmatched = match(rest, candidates(schedule, F.col("rt_trip_id")), "previous_day")

    wanted = [*columns, *SCHEDULE_COLUMNS, "match_kind"]
    for column in SCHEDULE_COLUMNS:
        unmatched = unmatched.withColumn(column, F.lit(None).cast(schedule.schema[column].dataType))
    unmatched = unmatched.withColumn("match_kind", F.lit("unmatched"))
    result = same.select(wanted)
    for part in (omitted, previous, unmatched):
        result = result.unionByName(part.select(wanted))
    return result.withColumn(
        "adherence_s", F.col("actual_arrival_ts") - F.col("scheduled_arrival_ts")
    )
