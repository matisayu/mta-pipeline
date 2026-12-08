"""The silver run and arrival checks on Spark, with the same names and wording."""

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from silver import checks
from silver.arrivals import KEY


def count_where(condition):
    return F.coalesce(F.sum(F.when(condition, 1).otherwise(0)), F.lit(0))


def run_checks(runs: DataFrame, key: list, rows_in: int, name: str) -> list[dict]:
    previous_end = F.lag("last_seen_ts").over(Window.partitionBy(*key).orderBy("first_seen_ts"))
    null_key = F.lit(False)
    for column in key:
        null_key = null_key | F.col(column).isNull()
    row = (
        runs.withColumn("previous_end", previous_end)
        .agg(
            count_where(null_key).alias("nulls"),
            count_where(F.col("first_seen_ts") > F.col("last_seen_ts")).alias("reversed"),
            count_where(F.col("first_seen_ts") <= F.col("previous_end")).alias("overlapping"),
            F.coalesce(F.sum("snapshot_count"), F.lit(0)).alias("accounted"),
        )
        .first()
    )
    return [
        checks.result(
            f"{name}_keys_not_null", row["nulls"] == 0, f"{row['nulls']} runs with a null key"
        ),
        checks.result(
            f"{name}_times_ordered",
            row["reversed"] == 0,
            f"{row['reversed']} runs end before they start",
        ),
        checks.result(
            f"{name}_runs_do_not_overlap",
            row["overlapping"] == 0,
            f"{row['overlapping']} overlapping runs",
        ),
        checks.result(
            f"{name}_rows_accounted_for",
            row["accounted"] == rows_in,
            f"{row['accounted']} rows in runs, {rows_in} rows decoded",
        ),
    ]


def arrival_checks(arrivals: DataFrame, first_ts: int, last_ts: int) -> list[dict]:
    total = arrivals.count()
    duplicated = total - arrivals.select(KEY).distinct().count()
    ts, gap = F.col("actual_arrival_ts"), F.col("prediction_minus_position_s")
    row = arrivals.agg(
        count_where((ts < first_ts - 3600) | (ts > last_ts + 300)).alias("outside"),
        F.count(gap).alias("both"),
        count_where(F.abs(gap) <= checks.MAX_SIGNAL_GAP_S).alias("close"),
    ).first()
    agree = row["close"] / row["both"] if row["both"] else 1.0
    kinds = {r["match_kind"]: r["count"] for r in arrivals.groupBy("match_kind").count().collect()}
    kinds = dict(sorted(kinds.items(), key=lambda item: -item[1]))
    matched = 1 - kinds.get("unmatched", 0) / max(total, 1)
    return [
        checks.result(
            "arrivals_unique", duplicated == 0, f"{duplicated} repeated trip and stop pairs"
        ),
        checks.result(
            "arrivals_inside_window",
            row["outside"] == 0,
            f"{row['outside']} arrivals outside the processed window",
            "warn",
        ),
        checks.result(
            "signals_agree",
            agree >= checks.MIN_SIGNAL_AGREEMENT,
            f"{agree:.1%} of arrivals have the two signals within {checks.MAX_SIGNAL_GAP_S}s",
            "warn",
        ),
        checks.result(
            "schedule_match_rate",
            matched >= checks.MIN_SCHEDULE_MATCH,
            f"{matched:.1%} of arrivals matched a scheduled stop {kinds}",
            "warn",
        ),
    ]
