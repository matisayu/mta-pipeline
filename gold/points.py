"""Per-arrival helpers shared by the point-level gold tables."""

import pandas as pd

from gold.buckets import local_time, rail_day
from gold.headways import with_calendar

NEAR_GAP_S = 60


def point_reasons(ts: pd.Series, gaps: pd.DataFrame, window: tuple) -> pd.Series:
    """Reason an arrival time cannot be trusted, or an empty string."""
    reason = pd.Series("", index=ts.index)
    for start, end in zip(gaps["start"], gaps["end"], strict=True):
        near = (ts > start - NEAR_GAP_S) & (ts < end + NEAR_GAP_S)
        reason[near & (reason == "")] = "near_capture_gap"
    outside = (ts < window[0]) | (ts > window[1])
    reason[outside & (reason == "")] = "outside_window"
    return reason


def stamp(arrivals: pd.DataFrame, service_dates: pd.DataFrame) -> pd.DataFrame:
    """Add end_ts, service date, local hour, time bucket, direction and day type."""
    frame = arrivals.assign(end_ts=arrivals["actual_arrival_ts"])
    fallback = rail_day(local_time(frame["end_ts"]))
    given = frame["service_date"] if "service_date" in frame else fallback
    frame["service_date"] = given.fillna(fallback)
    return with_calendar(frame, service_dates)
