"""Aggregations behind each dashboard page."""

from pathlib import Path

import pandas as pd

from silver.schedule import station_order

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


def last_stops(schedule: pd.DataFrame, route: str) -> list:
    """The usual final platform in each direction, where nobody boards."""
    rows = schedule[schedule["route_id"] == route]
    last = rows.sort_values("stop_sequence").groupby(["service_date", "static_trip_id"])
    ends = last["stop_id"].last()
    return [ends[ends.str.endswith(d)].mode().iloc[0] for d in DIRECTIONS]


def headways_by(pairs: pd.DataFrame, by: list) -> pd.DataFrame:
    """Average headway in minutes, actual beside scheduled."""
    minutes = pairs.assign(minutes=pairs["headway_s"].astype(float) / 60)
    grouped = minutes.groupby(by + ["source"])["minutes"]
    table = grouped.agg(["size", "mean", lambda s: s.quantile(0.9)])
    table.columns = ["n", "mean", "p90"]
    wide = table.unstack("source")
    wide.columns = [f"{value}_{source}" for value, source in wide.columns]
    return wide.reset_index()


def hourly(pairs: pd.DataFrame) -> dict:
    """Rows per platform and hour, plus the average platform under "all"."""
    columns = ["hour_local", "mean_actual", "mean_scheduled", "p90_actual", "n_actual"]
    table = headways_by(pairs, ["stop_id", "hour_local"]).reindex(columns=["stop_id", *columns])
    # a stray train in an hour with no scheduled service is not a headway worth showing
    days = pairs["service_date"].nunique()
    table = table[table["mean_scheduled"].notna() | (table["n_actual"] >= days)]
    out = {stop: records(rows[columns]) for stop, rows in table.groupby("stop_id")}
    # platforms the route rarely serves would swamp the average
    served = table["n_actual"] >= days
    for direction in DIRECTIONS:
        rows = table[served & table["stop_id"].str.endswith(direction)]
        average = rows.groupby("hour_local", as_index=False)[columns[1:3]].mean()
        out[f"all{direction}"] = records(average.reindex(columns=columns))
    return out


def part_day(pairs: pd.DataFrame, full_hours: int = 16) -> set:
    """Platforms with scheduled service in only part of the day."""
    planned = pairs[pairs["source"] == "scheduled"]
    counts = planned.groupby(["stop_id", "hour_local"]).size()
    hours = counts[counts >= planned["service_date"].nunique()].groupby("stop_id").size()
    return set(hours[hours < full_hours].index)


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

    schedule = silver("silver_schedule_stop_times")
    ends = last_stops(schedule, route)
    wait = wait[~wait["stop_id"].isin(ends)]
    gaps = gaps[~gaps["stop_id"].isin(ends)]
    boarding = headways[(headways["reason"] == "") & ~headways["stop_id"].isin(ends)]

    names = silver("dim_stops").set_index("stop_id")["stop_name"].to_dict()
    order = station_order(schedule, route)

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
        partial = part_day(boarding[boarding["day_type"] == kind])
        station_rows = []
        for parent in order:
            row = {"id": parent, "name": names.get(parent, parent)}
            row["partial"] = [d for d in DIRECTIONS if parent + d in partial]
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
        r["from"] = [names.get(a, a) for a in r["from_stop"]]
        r["to"] = [names.get(b, b) for b in r["to_stop"]]
        r["direction"] = [DIRECTIONS.get(b[-1], b[-1]) for b in r["to_stop"]]
        # some stations share a name across two platforms
        repeated = r.duplicated(["from", "to", "direction"], keep=False)
        r.loc[repeated, "from"] += " (platform " + r.loc[repeated, "from_stop"].str[:-1] + ")"

        e = errors[errors["day_type"] == kind]
        e = e.assign(error=e["error_s"].astype(float))
        accuracy = e.groupby("horizon_min", as_index=False).agg(
            n=("error", "size"),
            bias=("error", "median"),
            typical=("error", lambda s: s.abs().median()),
            within=("error", lambda s: 100 * (s.abs() <= 60).mean()),
            within_two=("error", lambda s: 100 * (s.abs() <= 120).mean()),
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
            "hours": hourly(boarding[boarding["day_type"] == kind]),
            "runs": records(r[["from", "to", "direction", "scheduled", "actual", "excess"]]),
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
