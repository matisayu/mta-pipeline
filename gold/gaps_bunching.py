"""Gaps and bunching: actual headways far above or below the scheduled headway."""

import pandas as pd

from gold.headways import GROUP, MIN_SAMPLE

GAP_MULTIPLE = 2.0
BUNCH_MULTIPLE = 0.25


def flag_pairs(pairs: pd.DataFrame) -> pd.DataFrame:
    """Valid actual headways with the scheduled mean for the same platform, day and bucket."""
    valid = pairs[pairs["reason"] == ""]
    keys = ["service_date", "stop_id", "time_bucket"]
    scheduled = valid[valid["source"] == "scheduled"]
    reference = scheduled.groupby(keys)["headway_s"].mean().rename("scheduled_mean_s").reset_index()
    actual = valid[valid["source"] == "actual"].merge(reference, on=keys, how="inner")
    actual["big_gap"] = actual["headway_s"] > GAP_MULTIPLE * actual["scheduled_mean_s"]
    actual["bunched"] = actual["headway_s"] < BUNCH_MULTIPLE * actual["scheduled_mean_s"]
    return actual


def summarize(flagged: pd.DataFrame) -> pd.DataFrame:
    grouped = flagged.groupby(GROUP + ["direction"], dropna=False)
    out = grouped.agg(
        n=("headway_s", "count"),
        big_gaps=("big_gap", "sum"),
        bunched=("bunched", "sum"),
        scheduled_mean_s=("scheduled_mean_s", "mean"),
    ).reset_index()
    out["share_big_gaps"] = out["big_gaps"] / out["n"]
    out["share_bunched"] = out["bunched"] / out["n"]
    out["low_sample"] = out["n"] < MIN_SAMPLE
    return out
