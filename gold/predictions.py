"""Prediction accuracy: what the feed showed some minutes before each observed arrival."""

import pandas as pd

from gold.headways import MIN_SAMPLE, POSITION_METHODS
from gold.points import point_reasons, stamp
from silver.runs import GAP_S

HORIZONS_MIN = [1, 2, 5, 10, 15, 20, 30]
TRIP_STOP = ["start_date", "trip_id", "stop_id"]
GROUP = ["service_date", "day_type", "time_bucket", "route_id", "direction", "horizon_min"]


def error_facts(arrivals, predictions, route, gaps, window, service_dates) -> pd.DataFrame:
    seen = arrivals[arrivals["route_id"].eq(route) & arrivals["method"].isin(POSITION_METHODS)]
    columns = TRIP_STOP + ["route_id", "service_date", "actual_arrival_ts"]
    asked = pd.concat(
        [seen[columns].assign(horizon_min=h) for h in HORIZONS_MIN], ignore_index=True
    )
    asked["as_of_ts"] = (asked["actual_arrival_ts"] - 60 * asked["horizon_min"]).astype("int64")
    runs = predictions[TRIP_STOP + ["predicted_arrival", "first_seen_ts", "last_seen_ts"]]
    runs = runs.dropna(subset=["predicted_arrival", "first_seen_ts"])
    runs = runs.astype({"first_seen_ts": "int64"})
    found = pd.merge_asof(
        asked.sort_values("as_of_ts"),
        runs.sort_values("first_seen_ts"),
        left_on="as_of_ts",
        right_on="first_seen_ts",
        by=TRIP_STOP,
    )
    # the run must still have been in the feed at that moment
    found = found[(found["as_of_ts"] - found["last_seen_ts"] <= GAP_S).fillna(False)]
    facts = stamp(found, service_dates)
    facts["error_s"] = facts["predicted_arrival"] - facts["actual_arrival_ts"]
    facts["reason"] = point_reasons(facts["end_ts"], gaps, window)
    keep = TRIP_STOP + GROUP + ["actual_arrival_ts", "predicted_arrival", "error_s", "reason"]
    return facts[list(dict.fromkeys(keep))].reset_index(drop=True)


def summarize(facts: pd.DataFrame) -> pd.DataFrame:
    valid = facts[facts["reason"] == ""].copy()
    valid["error_s"] = valid["error_s"].astype("float64")
    valid["abs_s"] = valid["error_s"].abs()
    out = (
        valid.groupby(GROUP, dropna=False)
        .agg(
            n=("error_s", "count"),
            median_error_s=("error_s", "median"),
            p10_error_s=("error_s", lambda s: s.quantile(0.1)),
            p90_error_s=("error_s", lambda s: s.quantile(0.9)),
            median_abs_error_s=("abs_s", "median"),
            share_within_60s=("abs_s", lambda s: float((s <= 60).mean())),
            share_within_120s=("abs_s", lambda s: float((s <= 120).mean())),
        )
        .reset_index()
    )
    out["low_sample"] = out["n"] < MIN_SAMPLE
    return out
