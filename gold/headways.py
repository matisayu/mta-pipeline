"""Headways and expected wait time per platform, actual against scheduled."""

import pandas as pd

from gold.buckets import local_time, rail_day, time_bucket
from silver.runs import GAP_S

MAX_HEADWAY_S = 3 * 3600
MIN_SAMPLE = 10
POSITION_METHODS = ["position", "both"]
GROUP = ["service_date", "day_type", "is_service_change", "time_bucket", "route_id", "stop_id"]


def capture_gaps(snapshots: pd.DataFrame) -> pd.DataFrame:
    """Intervals with no snapshots, between two consecutive accepted snapshots."""
    ok = snapshots[snapshots["status"] == "ok"]
    gaps = ok[ok["gap_before_s"] > GAP_S]
    return pd.DataFrame(
        {"start": gaps["header_ts"] - gaps["gap_before_s"], "end": gaps["header_ts"]}
    )


def end_of_line(schedule: pd.DataFrame, route: str) -> set:
    """Platforms where most scheduled calls are a trip's last stop."""
    rows = schedule[schedule["route_id"] == route]
    trip = rows.groupby(["service_date", "static_trip_id"])["scheduled_arrival_ts"]
    share = rows["scheduled_arrival_ts"].eq(trip.transform("max")).groupby(rows["stop_id"]).mean()
    return set(share[share > 0.5].index)


def exclusion_reasons(
    pairs: pd.DataFrame, gaps: pd.DataFrame, window: tuple, ends: set = frozenset()
) -> pd.Series:
    """First reason a pair cannot be used, or an empty string."""
    reason = pd.Series("", index=pairs.index)
    reason[pairs["stop_id"].isin(ends)] = "end_of_line"
    for start, end in zip(gaps["start"], gaps["end"], strict=True):
        overlaps = (pairs["start_ts"] < end) & (pairs["end_ts"] > start)
        reason[overlaps & (reason == "")] = "capture_gap"
    outside = (pairs["start_ts"] < window[0]) | (pairs["end_ts"] > window[1])
    reason[outside & (reason == "")] = "outside_window"
    reason[(pairs["headway_s"] <= 0) & (reason == "")] = "non_positive"
    reason[(pairs["headway_s"] > MAX_HEADWAY_S) & (reason == "")] = "too_long"
    return reason


def with_calendar(pairs: pd.DataFrame, service_dates: pd.DataFrame) -> pd.DataFrame:
    local = local_time(pairs["end_ts"])
    pairs = pairs.assign(
        hour_local=local.dt.hour,
        time_bucket=time_bucket(local.dt.hour),
        direction=pairs["stop_id"].str[-1],
    )
    days = service_dates[["service_date", "day_type", "is_service_change"]]
    pairs = pairs.merge(days, on="service_date", how="left")
    pairs["day_type"] = pairs["day_type"].fillna("unknown")
    pairs["is_service_change"] = pairs["is_service_change"].fillna(False).astype(bool)
    return pairs


def actual_pairs(
    arrivals: pd.DataFrame, route: str, gaps, window, service_dates, ends: set = frozenset()
) -> pd.DataFrame:
    """Consecutive observed arrivals at each platform. Only arrivals seen stopped are used."""
    seen = arrivals[arrivals["route_id"].eq(route) & arrivals["method"].isin(POSITION_METHODS)]
    seen = seen.sort_values(["stop_id", "actual_arrival_ts"])
    previous = seen.groupby("stop_id")["actual_arrival_ts"].shift()
    pairs = pd.DataFrame(
        {
            "route_id": route,
            "stop_id": seen["stop_id"],
            "start_ts": previous,
            "end_ts": seen["actual_arrival_ts"],
        }
    ).dropna(subset=["start_ts"])
    pairs["headway_s"] = pairs["end_ts"] - pairs["start_ts"]
    local = local_time(pairs["end_ts"])
    stamped = seen.loc[pairs.index]
    fallback = rail_day(local)
    given = stamped["service_date"] if "service_date" in stamped else fallback
    pairs["service_date"] = given.fillna(fallback)
    pairs["source"] = "actual"
    pairs["reason"] = exclusion_reasons(pairs, gaps, window, ends)
    return with_calendar(pairs, service_dates)


def scheduled_pairs(
    schedule: pd.DataFrame, route: str, gaps, window, service_dates, ends: set = frozenset()
):
    """Consecutive scheduled arrivals at each platform on each service date."""
    rows = schedule[schedule["route_id"] == route]
    rows = rows.sort_values(["service_date", "stop_id", "scheduled_arrival_ts"])
    previous = rows.groupby(["service_date", "stop_id"])["scheduled_arrival_ts"].shift()
    pairs = pd.DataFrame(
        {
            "route_id": route,
            "stop_id": rows["stop_id"],
            "service_date": rows["service_date"],
            "start_ts": previous,
            "end_ts": rows["scheduled_arrival_ts"],
        }
    ).dropna(subset=["start_ts"])
    pairs["headway_s"] = pairs["end_ts"] - pairs["start_ts"]
    pairs["source"] = "scheduled"
    pairs["reason"] = exclusion_reasons(pairs, gaps, window, ends)
    return with_calendar(pairs, service_dates)


def expected_wait(headways: pd.Series) -> float:
    """Average wait of a rider arriving at random: sum(h squared) / (2 x sum(h))."""
    total = headways.sum()
    return float((headways**2).sum() / (2 * total)) if total else float("nan")


def summarize(valid: pd.DataFrame) -> pd.DataFrame:
    """Per group: count, mean, median, 90th percentile and expected wait of the headways."""
    grouped = valid.groupby(GROUP + ["direction"], dropna=False)["headway_s"]
    out = grouped.agg(
        n="count",
        mean_s="mean",
        median_s="median",
        p90_s=lambda s: s.quantile(0.9),
        ewt_s=expected_wait,
    )
    return out.reset_index()


def compare(pairs: pd.DataFrame) -> pd.DataFrame:
    """One row per platform, day and bucket with actual and scheduled side by side."""
    valid = pairs[pairs["reason"] == ""]
    actual = summarize(valid[valid["source"] == "actual"])
    scheduled = summarize(valid[valid["source"] == "scheduled"])
    keys = GROUP + ["direction"]
    both = actual.merge(scheduled, on=keys, how="outer", suffixes=("_actual", "_scheduled"))
    both["headway_ratio"] = both["mean_s_actual"] / both["mean_s_scheduled"]
    both["excess_wait_s"] = both["ewt_s_actual"] - both["ewt_s_scheduled"]
    both["low_sample"] = both["n_actual"].fillna(0).lt(MIN_SAMPLE) | both["n_scheduled"].fillna(
        0
    ).lt(MIN_SAMPLE)
    return both
