"""Run times between consecutive stops, actual against scheduled."""

import pandas as pd

from gold.headways import MIN_SAMPLE, POSITION_METHODS
from gold.points import point_reasons, stamp

MAX_SEGMENT_S = 1800
KEYS = [
    "service_date",
    "day_type",
    "is_service_change",
    "time_bucket",
    "route_id",
    "from_stop",
    "to_stop",
]


def segment_facts(arrivals, route, gaps, window, service_dates) -> pd.DataFrame:
    """Consecutive scheduled stops of a trip, both observed stopped."""
    seen = arrivals[
        arrivals["route_id"].eq(route)
        & arrivals["method"].isin(POSITION_METHODS)
        & arrivals["scheduled_arrival_ts"].notna()
    ]
    seen = seen.sort_values(["service_date", "static_trip_id", "stop_sequence"])
    trip = seen.groupby(["service_date", "static_trip_id"])
    nxt = trip[["stop_id", "stop_sequence", "actual_arrival_ts", "scheduled_arrival_ts"]].shift(-1)
    adjacent = (nxt["stop_sequence"] - seen["stop_sequence"]) == 1
    segments = pd.DataFrame(
        {
            "service_date": seen["service_date"],
            "route_id": route,
            "from_stop": seen["stop_id"],
            "to_stop": nxt["stop_id"],
            "start_ts": seen["actual_arrival_ts"],
            "end_ts": nxt["actual_arrival_ts"],
            "actual_s": nxt["actual_arrival_ts"] - seen["actual_arrival_ts"],
            "scheduled_s": nxt["scheduled_arrival_ts"] - seen["scheduled_arrival_ts"],
            "stop_id": nxt["stop_id"],
        }
    )[adjacent]
    from_reason = point_reasons(segments["start_ts"], gaps, window)
    to_reason = point_reasons(segments["end_ts"], gaps, window)
    reason = from_reason.where(from_reason != "", to_reason)
    implausible = (segments["actual_s"] <= 0) | (segments["actual_s"] > MAX_SEGMENT_S)
    reason[(reason == "") & implausible] = "implausible"
    segments["reason"] = reason
    return stamp(segments.assign(actual_arrival_ts=segments["end_ts"]), service_dates)


def summarize(facts: pd.DataFrame) -> pd.DataFrame:
    valid = facts[facts["reason"] == ""].copy()
    valid["excess_s"] = valid["actual_s"] - valid["scheduled_s"]
    grouped = valid.groupby(KEYS, dropna=False)
    out = grouped.agg(
        n=("actual_s", "count"),
        median_actual_s=("actual_s", "median"),
        median_scheduled_s=("scheduled_s", "median"),
        p90_actual_s=("actual_s", lambda s: s.quantile(0.9)),
        median_excess_s=("excess_s", "median"),
    ).reset_index()
    out["low_sample"] = out["n"] < MIN_SAMPLE
    return out
