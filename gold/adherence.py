"""Schedule adherence on two bases, because the schedule has one time per stop."""

import pandas as pd

from gold.headways import GROUP, MIN_SAMPLE, POSITION_METHODS
from gold.points import point_reasons, stamp

EARLY_S = -60
LATE_S = 300


def adherence_facts(arrivals, route, gaps, window, service_dates) -> pd.DataFrame:
    """Observed arrivals of the route that matched a scheduled stop."""
    seen = arrivals[
        arrivals["route_id"].eq(route)
        & arrivals["method"].isin(POSITION_METHODS)
        & arrivals["scheduled_arrival_ts"].notna()
    ]
    facts = stamp(seen, service_dates)
    facts["arrival_adherence_s"] = facts["actual_arrival_ts"] - facts["scheduled_arrival_ts"]
    # the last prediction tracks the train leaving
    facts["departure_adherence_s"] = facts["prediction_ts"] - facts["scheduled_arrival_ts"]
    facts["reason"] = point_reasons(facts["end_ts"], gaps, window)
    return facts


def share(series: pd.Series, low: float, high: float) -> float:
    known = series.dropna()
    return float(known.between(low, high).mean()) if len(known) else float("nan")


def summarize(facts: pd.DataFrame) -> pd.DataFrame:
    valid = facts[facts["reason"] == ""]
    rows = []
    for key, group in valid.groupby(GROUP + ["direction"], dropna=False):
        arrival, departure = group["arrival_adherence_s"], group["departure_adherence_s"]
        rows.append(
            {
                **dict(zip(GROUP + ["direction"], key, strict=True)),
                "n": len(group),
                "median_arrival_s": arrival.median(),
                "p10_arrival_s": arrival.quantile(0.1),
                "p90_arrival_s": arrival.quantile(0.9),
                "share_early_arrival": float((arrival < EARLY_S).mean()),
                "share_on_time_arrival": share(arrival, EARLY_S, LATE_S),
                "share_late_arrival": float((arrival > LATE_S).mean()),
                "n_departure": int(departure.notna().sum()),
                "median_departure_s": departure.median(),
                "share_on_time_departure": share(departure, EARLY_S, LATE_S),
            }
        )
    out = pd.DataFrame(rows)
    out["low_sample"] = out["n"] < MIN_SAMPLE
    return out
