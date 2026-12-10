"""Pipeline health checks on the data itself: freshness, volume, coverage."""

from datetime import date, datetime

import pandas as pd
from pyspark.sql import functions as F

from silver import checks

EXPECTED_SNAPSHOTS = 2880
MAX_AGE_S = 2 * 3600
MIN_VOLUME = 0.95
FAIL_VOLUME = 0.5
ARRIVALS_BAND = (0.7, 1.3)


def day_type(day: str) -> str:
    return ("weekday", "weekday", "weekday", "weekday", "weekday", "saturday", "sunday")[
        date.fromisoformat(day).weekday()
    ]


def typical_arrivals(day: str, history: dict) -> float:
    """Median arrivals of other days of the same type, 0 when there is no baseline."""
    peers = [n for d, n in history.items() if d != day and day_type(d) == day_type(day)]
    return float(pd.Series(peers).median()) if len(peers) >= 2 else 0.0


def evaluate(
    snapshots: dict, arrivals: dict, schedule_days: set, fact_days: set, age_s, history=None
) -> list:
    """Inputs are counts by date; age_s is the age of the newest snapshot, if known."""
    history = {**(history or {}), **arrivals}
    results = []
    if age_s is not None:
        results.append(
            checks.result(
                "snapshots_fresh",
                age_s <= MAX_AGE_S,
                f"newest snapshot is {age_s / 60:.0f} minutes old",
            )
        )
    for day, count in sorted(snapshots.items()):
        share = count / EXPECTED_SNAPSHOTS
        status = "pass" if share >= MIN_VOLUME else "fail" if share < FAIL_VOLUME else "warn"
        results.append(
            {
                "check": f"snapshots_per_day {day}",
                "status": status,
                "detail": f"{count} ({share:.0%})",
            }
        )
    for day, count in sorted(arrivals.items()):
        typical = typical_arrivals(day, history)
        inside = typical == 0 or ARRIVALS_BAND[0] <= count / typical <= ARRIVALS_BAND[1]
        results.append(
            checks.result(
                f"arrivals_per_day {day}",
                inside,
                f"{count} against a typical {typical:.0f} for a {day_type(day)}",
                "warn",
            )
        )
    for day in sorted(snapshots):
        results.append(
            checks.result(f"schedule_present {day}", day in schedule_days, "schedule loaded")
        )
        results.append(
            checks.result(f"gold_not_empty {day}", day in fact_days, "headway facts written")
        )
    return results


def counts(frame, column: str) -> dict:
    rows = frame.groupBy(column).count().collect()
    return {r[column]: r["count"] for r in rows if r[column] is not None}


def health(store, dates: tuple, now: datetime | None) -> list:
    staged = store.read("stg_snapshots", dates)
    age = None
    if now is not None:
        newest = store.read("stg_snapshots").agg(F.max("fetched_at")).first()[0]
        age = (now.replace(tzinfo=None) - newest).total_seconds() if newest else float("inf")
    return evaluate(
        counts(staged, "fetch_date"),
        counts(store.read("silver_actual_arrivals", dates), "start_date"),
        set(counts(store.read("silver_schedule_stop_times", dates), "service_date")),
        set(counts(store.read("fact_headway", dates), "service_date")),
        age,
        counts(store.read("silver_actual_arrivals"), "start_date"),
    )
