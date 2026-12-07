"""Data quality checks on the silver tables. A fail means the data is wrong, a warn means look."""

import pandas as pd

from silver.arrivals import KEY
from silver.runs import GAP_S

SNAPSHOT_INTERVAL_S = 30
MIN_COVERAGE = 0.95
MIN_SCHEDULE_MATCH = 0.85
MAX_SIGNAL_GAP_S = 300
MIN_SIGNAL_AGREEMENT = 0.9


def result(name: str, passed: bool, detail: str, level: str = "fail") -> dict:
    return {"check": name, "status": "pass" if passed else level, "detail": detail}


def snapshot_checks(snapshots: pd.DataFrame) -> list[dict]:
    ok = snapshots[snapshots["status"] == "ok"]
    errors = int((snapshots["status"] == "decode_error").sum())
    span = ok["header_ts"].max() - ok["header_ts"].min() if len(ok) else 0
    expected = span / SNAPSHOT_INTERVAL_S + 1
    coverage = len(ok) / expected if expected else 0.0
    gaps = ok["gap_before_s"].dropna()
    big = gaps[gaps > GAP_S]
    return [
        result("snapshots_decoded", errors == 0, f"{errors} decode errors"),
        result(
            "snapshot_coverage",
            coverage >= MIN_COVERAGE,
            f"{coverage:.1%} of expected, {len(big)} gaps over {GAP_S}s, "
            f"largest {int(big.max()) if len(big) else 0}s",
            "warn",
        ),
        result("header_ts_unique", ok["header_ts"].is_unique, "no repeated header timestamps"),
        shared_id_check(ok),
    ]


def shared_id_check(ok: pd.DataFrame) -> dict:
    rows = int(ok["shared_id_rows"].sum()) if "shared_id_rows" in ok else 0
    return result("trip_ids_unique", rows == 0, f"{rows} rows set aside for shared ids", "warn")


def run_checks(runs: pd.DataFrame, key: list[str], rows_in: int, name: str) -> list[dict]:
    nulls = int(runs[key].isna().any(axis=1).sum())
    reversed_ = int((runs["first_seen_ts"] > runs["last_seen_ts"]).sum())
    ordered = runs.sort_values(key + ["first_seen_ts"])
    previous_end = ordered.groupby(key)["last_seen_ts"].shift()
    overlapping = int((ordered["first_seen_ts"] <= previous_end).sum())
    accounted = int(runs["snapshot_count"].sum())
    return [
        result(f"{name}_keys_not_null", nulls == 0, f"{nulls} runs with a null key"),
        result(f"{name}_times_ordered", reversed_ == 0, f"{reversed_} runs end before they start"),
        result(f"{name}_runs_do_not_overlap", overlapping == 0, f"{overlapping} overlapping runs"),
        result(
            f"{name}_rows_accounted_for",
            accounted == rows_in,
            f"{accounted} rows in runs, {rows_in} rows decoded",
        ),
    ]


def arrival_checks(arrivals: pd.DataFrame, snapshots: pd.DataFrame) -> list[dict]:
    duplicated = int(arrivals.duplicated(KEY).sum())
    ok = snapshots[snapshots["status"] == "ok"]
    outside = arrivals[
        (arrivals["actual_arrival_ts"] < ok["header_ts"].min() - 3600)
        | (arrivals["actual_arrival_ts"] > ok["header_ts"].max() + 300)
    ]
    both = arrivals["prediction_minus_position_s"].dropna()
    agree = float((both.abs() <= MAX_SIGNAL_GAP_S).mean()) if len(both) else 1.0
    return [
        result("arrivals_unique", duplicated == 0, f"{duplicated} repeated trip and stop pairs"),
        result(
            "arrivals_inside_window",
            len(outside) == 0,
            f"{len(outside)} arrivals outside the processed window",
            "warn",
        ),
        result(
            "signals_agree",
            agree >= MIN_SIGNAL_AGREEMENT,
            f"{agree:.1%} of arrivals have the two signals within {MAX_SIGNAL_GAP_S}s",
            "warn",
        ),
    ]


def schedule_checks(arrivals: pd.DataFrame) -> list[dict]:
    kinds = arrivals["match_kind"].value_counts().to_dict()
    matched = 1 - kinds.get("unmatched", 0) / max(len(arrivals), 1)
    return [
        result(
            "schedule_match_rate",
            matched >= MIN_SCHEDULE_MATCH,
            f"{matched:.1%} of arrivals matched a scheduled stop {kinds}",
            "warn",
        )
    ]


def summary_rows(results: list[dict]) -> pd.DataFrame:
    return pd.DataFrame(results)
