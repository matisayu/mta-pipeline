"""Service delivered: scheduled trips that ran, and trips that ran without a schedule."""

import pandas as pd

from gold.buckets import local_time, rail_day, time_bucket

DELIVERED_SHARE = 0.5
RELABEL_TOLERANCE_S = 600
SUMMARY_KEYS = [
    "service_date",
    "day_type",
    "is_service_change",
    "route_id",
    "direction",
    "time_bucket",
    "hour_local",
]


def scheduled_trips(schedule, route, gaps, window) -> pd.DataFrame:
    rows = schedule[schedule["route_id"] == route]
    trips = rows.groupby(["service_date", "static_trip_id"], as_index=False).agg(
        rt_trip_id=("rt_trip_id", "first"),
        first_ts=("scheduled_arrival_ts", "min"),
        last_ts=("scheduled_arrival_ts", "max"),
        n_stops=("stop_id", "count"),
    )
    trips["route_id"] = route
    trips["direction"] = trips["rt_trip_id"].str.extract(r"\.\.([NS])", expand=False)
    reason = pd.Series("", index=trips.index)
    for start, end in zip(gaps["start"], gaps["end"], strict=True):
        overlaps = (trips["first_ts"] < end) & (trips["last_ts"] > start)
        reason[overlaps & (reason == "")] = "capture_gap"
    outside = (trips["first_ts"] < window[0]) | (trips["last_ts"] > window[1])
    reason[outside & (reason == "")] = "outside_window"
    trips["reason"] = reason
    return trips


def pair_relabelled(trips: pd.DataFrame, tolerance_s: int = RELABEL_TOLERANCE_S) -> pd.DataFrame:
    """A missing trip and an unscheduled live trip close in time are probably one train."""
    trips = trips.copy()
    missing = trips[trips["status"] == "missing"].sort_values("start_ts")
    for i, row in missing.iterrows():
        pool = trips[
            (trips["status"] == "unscheduled")
            & (trips["direction"] == row["direction"])
            & (trips["route_id"] == row["route_id"])
            & ((trips["start_ts"] - row["start_ts"]).abs() <= tolerance_s)
        ]
        if pool.empty:
            continue
        trips.loc[i, "status"] = "likely_relabelled"
        trips.loc[(pool["start_ts"] - row["start_ts"]).abs().idxmin(), "status"] = "relabelled_live"
    return trips


def trip_service(arrivals, schedule, route, gaps, window, service_dates) -> pd.DataFrame:
    """One row per scheduled trip and per live trip with no scheduled counterpart."""
    scheduled = scheduled_trips(schedule, route, gaps, window)
    seen = arrivals[arrivals["route_id"].eq(route) & arrivals["static_trip_id"].notna()]
    observed = seen.groupby(["service_date", "static_trip_id"]).size().rename("n_observed")
    scheduled = scheduled.merge(
        observed.reset_index(), on=["service_date", "static_trip_id"], how="left"
    )
    scheduled["n_observed"] = scheduled["n_observed"].fillna(0).astype(int)
    scheduled["observed_share"] = scheduled["n_observed"] / scheduled["n_stops"]
    delivered = scheduled["observed_share"] >= DELIVERED_SHARE
    scheduled["status"] = delivered.map({True: "delivered", False: "missing"})
    scheduled.loc[scheduled["reason"] != "", "status"] = "ineligible"
    scheduled["start_ts"] = scheduled["first_ts"]

    live = arrivals[arrivals["route_id"].eq(route)]
    unmatched = live.groupby(["start_date", "trip_id"], dropna=False).agg(
        all_unmatched=("match_kind", lambda s: bool((s == "unmatched").all())),
        start_ts=("actual_arrival_ts", "min"),
        n_observed=("stop_id", "count"),
        route_id=("route_id", "first"),
    )
    extra = unmatched[unmatched["all_unmatched"]].reset_index()
    extra["rt_trip_id"] = extra["trip_id"]
    extra["direction"] = extra["trip_id"].str.extract(r"\.\.([NS])", expand=False)
    extra["service_date"] = rail_day(local_time(extra["start_ts"]))
    extra["status"] = "unscheduled"
    extra["reason"] = ""

    columns = [
        "service_date",
        "rt_trip_id",
        "route_id",
        "direction",
        "start_ts",
        "n_observed",
        "status",
        "reason",
    ]
    trips = pair_relabelled(pd.concat([scheduled[columns], extra[columns]], ignore_index=True))
    local = local_time(trips["start_ts"])
    trips["hour_local"] = local.dt.hour
    trips["time_bucket"] = time_bucket(local.dt.hour)
    days = service_dates[["service_date", "day_type", "is_service_change"]]
    trips = trips.merge(days, on="service_date", how="left")
    trips["day_type"] = trips["day_type"].fillna("unknown")
    trips["is_service_change"] = trips["is_service_change"].fillna(False).astype(bool)
    return trips


STATUSES = (
    "delivered",
    "likely_relabelled",
    "missing",
    "ineligible",
    "unscheduled",
    "relabelled_live",
)


def summarize(trips: pd.DataFrame) -> pd.DataFrame:
    counts = (
        trips.groupby(SUMMARY_KEYS + ["status"], dropna=False)
        .size()
        .unstack("status", fill_value=0)
    )
    for column in STATUSES:
        if column not in counts:
            counts[column] = 0
    out = counts.reset_index()
    out["scheduled_trips"] = out["delivered"] + out["likely_relabelled"] + out["missing"]
    eligible = out["scheduled_trips"].where(out["scheduled_trips"] > 0)
    out["delivered_ratio"] = out["delivered"] / eligible
    out["delivered_ratio_incl_relabelled"] = (
        out["delivered"] + out["likely_relabelled"]
    ) / eligible
    return out[
        SUMMARY_KEYS
        + ["scheduled_trips", *STATUSES, "delivered_ratio", "delivered_ratio_incl_relabelled"]
    ]
