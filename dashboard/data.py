"""Aggregations behind each dashboard page."""

from pathlib import Path

import pandas as pd

KINDS = ["weekday", "saturday", "sunday"]
BUCKETS = ["overnight", "morning", "midday", "afternoon", "evening"]
DIRECTIONS = {"S": "To Coney Island", "N": "To Astoria"}


def weighted_wait(rows: pd.DataFrame, by: list) -> pd.DataFrame:
    """Minutes of wait per group, weighted by trains, ignoring low sample cells."""
    rows = rows[~rows["low_sample"].astype(bool)].dropna(subset=["excess_wait_s"])
    weight = rows["n_actual"].astype(float)
    parts = rows[by].assign(weight=weight)
    columns = ["ewt_s_actual", "ewt_s_scheduled", "excess_wait_s"]
    for column in columns:
        parts[column] = rows[column].astype(float) * weight
    total = parts.groupby(by, as_index=False).sum()
    for column in columns:
        total[column] = total[column] / total["weight"] / 60
    return total.rename(
        columns={
            "ewt_s_actual": "actual",
            "ewt_s_scheduled": "scheduled",
            "excess_wait_s": "excess",
        }
    )


def station_order(schedule: pd.DataFrame, route: str) -> list:
    """Parent station ids north to south, merging every southbound pattern."""
    south = schedule[(schedule["route_id"] == route) & schedule["stop_id"].str.endswith("S")]
    south = south.sort_values(["service_date", "static_trip_id", "stop_sequence"])
    patterns = south.groupby(["service_date", "static_trip_id"])["stop_id"].agg(tuple)
    order = []
    # longest first, then each missing stop goes after the one before it
    for pattern in sorted(set(patterns), key=lambda p: (-len(p), p)):
        previous = -1
        for stop in (s[:-1] for s in pattern):
            if stop not in order:
                order.insert(previous + 1, stop)
            previous = order.index(stop)
    return order


def delivered(trips: pd.DataFrame, by: list) -> pd.DataFrame:
    columns = ["delivered", "likely_relabelled", "missing"]
    total = trips.groupby(by, as_index=False)[columns].sum()
    scheduled = total[columns].sum(axis=1)
    total["pct"] = 100 * (total["delivered"] + total["likely_relabelled"]) / scheduled
    total["strict_pct"] = 100 * total["delivered"] / scheduled
    return total


def complete_dates(snapshots: pd.DataFrame) -> list:
    """New York dates captured from the first hour to the last."""
    local = pd.to_datetime(snapshots["header_ts"].astype("int64"), unit="s", utc=True)
    local = local.dt.tz_convert("America/New_York")
    hours = local.dt.hour.groupby(local.dt.strftime("%Y-%m-%d")).nunique()
    return sorted(hours[hours >= 23].index)


def records(frame: pd.DataFrame) -> list:
    return frame.round(3).astype(object).where(frame.notna(), None).to_dict("records")


def build(silver_dir: Path, gold_dir: Path, route: str = "N") -> dict:
    def gold(name):
        return pd.read_parquet(gold_dir / name)

    def silver(name):
        return pd.read_parquet(silver_dir / name)

    snapshots = silver("silver_snapshots")
    dates = complete_dates(snapshots)
    if not dates:
        raise ValueError("no complete day of data")

    def kept(frame):
        return frame[frame["service_date"].isin(dates)]

    wait = kept(gold("gold_wait_time"))
    trips = kept(gold("gold_service_delivered"))
    gaps = kept(gold("gold_gaps_bunching"))
    runs = kept(gold("gold_run_times"))
    headways = kept(gold("fact_headway"))

    errors = kept(gold("fact_prediction_error"))
    errors = errors[errors["reason"] == ""]

    names = silver("dim_stops").set_index("stop_id")["stop_name"].to_dict()
    order = station_order(silver("silver_schedule_stop_times"), route)

    daily = weighted_wait(wait, ["service_date", "day_type"]).merge(
        delivered(trips, ["service_date"]), on="service_date"
    )
    used = headways[headways["source"] == "actual"]
    trust = used.groupby("service_date", as_index=False).agg(
        headways=("reason", "size"), excluded=("reason", lambda s: int((s != "").sum()))
    )

    kinds = {}
    for kind in [k for k in KINDS if (daily["day_type"] == k).any()]:
        w = wait[wait["day_type"] == kind]
        stations = weighted_wait(w, ["stop_id", "direction"])
        stations["parent"] = stations["stop_id"].str[:-1]
        stations = stations[stations["parent"].isin(order)]
        station_rows = []
        for parent in order:
            row = {"name": names.get(parent, parent)}
            for direction in DIRECTIONS:
                hit = stations[
                    (stations["parent"] == parent) & (stations["direction"] == direction)
                ]
                row[direction] = round(float(hit["excess"].iloc[0]), 2) if len(hit) else None
            if any(row[d] is not None for d in DIRECTIONS):
                station_rows.append(row)

        g = gaps[gaps["day_type"] == kind]
        g = g.groupby("time_bucket", as_index=False)[["n", "big_gaps", "bunched"]].sum()
        g["big_gap_pct"] = 100 * g["big_gaps"].astype(float) / g["n"].astype(float)
        g["bunched_pct"] = 100 * g["bunched"].astype(float) / g["n"].astype(float)

        r = runs[(runs["day_type"] == kind) & ~runs["low_sample"].astype(bool)].copy()
        for column in ["median_actual_s", "median_scheduled_s", "n"]:
            r[column] = r[column].astype(float)
        # average of daily medians, weighted by trips
        r["actual"] = r["median_actual_s"] * r["n"]
        r["scheduled"] = r["median_scheduled_s"] * r["n"]
        r = r.groupby(["from_stop", "to_stop"], as_index=False)[["actual", "scheduled", "n"]].sum()
        r["actual"] /= r["n"]
        r["scheduled"] /= r["n"]
        r["excess"] = r["actual"] - r["scheduled"]
        r = r.sort_values("excess", ascending=False).head(10)
        r["segment"] = [
            f"{names.get(a, a)} to {names.get(b, b)} "
            f"({a[:-1]} to {b[:-1]}, {DIRECTIONS.get(b[-1], b[-1])})"
            for a, b in zip(r["from_stop"], r["to_stop"], strict=True)
        ]

        e = errors[errors["day_type"] == kind]
        e = e.assign(error=e["error_s"].astype(float))
        accuracy = e.groupby("horizon_min", as_index=False).agg(
            n=("error", "size"),
            bias=("error", "median"),
            typical=("error", lambda s: s.abs().median()),
            within=("error", lambda s: 100 * (s.abs() <= 60).mean()),
        )

        headline = weighted_wait(w, ["route_id"]).iloc[0]
        service = delivered(trips[trips["day_type"] == kind], ["route_id"]).iloc[0]
        kinds[kind] = {
            "headline": {
                "actual": round(float(headline["actual"]), 2),
                "scheduled": round(float(headline["scheduled"]), 2),
                "excess": round(float(headline["excess"]), 2),
                "delivered_pct": round(float(service["pct"]), 1),
                "strict_pct": round(float(service["strict_pct"]), 1),
                "big_gap_pct": round(float(100 * g["big_gaps"].sum() / g["n"].sum()), 1),
            },
            "stations": station_rows,
            "gaps": records(g[["time_bucket", "big_gap_pct", "bunched_pct"]]),
            "accuracy": records(accuracy),
            "runs": records(r[["segment", "scheduled", "actual", "excess"]]),
        }

    heat = weighted_wait(wait, ["service_date", "time_bucket"])
    quality = gold("gold_capture_quality").iloc[0]
    return {
        "route": route,
        "dates": dates,
        "buckets": BUCKETS,
        "directions": DIRECTIONS,
        "daily": records(daily),
        "heat": records(heat[["service_date", "time_bucket", "excess"]]),
        "trust": records(trust),
        "quality": {
            "coverage_pct": round(100 * float(quality["coverage"]), 2),
            "match_pct": round(100 * float(quality["schedule_match_rate"]), 1),
            "longest_gap_min": round(float(quality["longest_gap_s"]) / 60, 1),
            "checks_failed": int(quality["silver_checks_failed"]),
        },
        "kinds": kinds,
    }
