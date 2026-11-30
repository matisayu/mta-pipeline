"""Infer actual arrivals: first STOPPED_AT report, with the prediction as the fallback."""

import argparse
from pathlib import Path

import pandas as pd

# the feed has one predicted time per stop (arrival equals departure) and it tracks departure
KEY = ["start_date", "trip_id", "stop_id"]
PASS_TOLERANCE_S = 60


def prediction_signal(runs: pd.DataFrame, tolerance_s: int = PASS_TOLERANCE_S) -> pd.DataFrame:
    """Last run per trip and stop, if the stop left the feed after its predicted time."""
    if runs.empty:
        return pd.DataFrame(columns=KEY + ["route_id", "direction", "train_id", "prediction_ts"])
    final = runs.loc[runs.groupby(KEY)["first_seen_ts"].idxmax()]
    final = final[final["end_reason"] == "left_feed"].copy()
    final["prediction_ts"] = final["predicted_arrival"].fillna(final["predicted_departure"])
    reached = final["prediction_ts"] <= final["last_seen_ts"] + tolerance_s
    return final.loc[reached, KEY + ["route_id", "direction", "train_id", "prediction_ts"]]


def position_signal(vehicle_runs: pd.DataFrame) -> pd.DataFrame:
    """First report of a trip stopped at a stop, and the last snapshot still showing it there."""
    stopped = vehicle_runs[vehicle_runs["status"] == "STOPPED_AT"]
    if stopped.empty:
        columns = KEY + ["route_id", "position_arrival_ts", "position_last_stopped_ts"]
        return pd.DataFrame(columns=columns)
    first = stopped.loc[stopped.groupby(KEY)["first_seen_ts"].idxmin()].copy()
    first["position_arrival_ts"] = first["vehicle_ts"].fillna(first["first_seen_ts"])
    last = stopped.groupby(KEY)["last_seen_ts"].max().rename("position_last_stopped_ts")
    return first.merge(last, on=KEY)[
        KEY + ["route_id", "position_arrival_ts", "position_last_stopped_ts"]
    ]


def infer_arrivals(
    predictions: pd.DataFrame, vehicles: pd.DataFrame, tolerance_s: int = PASS_TOLERANCE_S
) -> pd.DataFrame:
    predicted = prediction_signal(predictions, tolerance_s)
    observed = position_signal(vehicles)
    merged = predicted.merge(observed, on=KEY, how="outer", suffixes=("", "_position"))
    merged["route_id"] = merged["route_id"].fillna(merged.pop("route_id_position"))
    has_prediction = merged["prediction_ts"].notna()
    has_position = merged["position_arrival_ts"].notna()
    merged["method"] = "prediction"
    merged.loc[has_position, "method"] = "position"
    merged.loc[has_prediction & has_position, "method"] = "both"
    merged["actual_arrival_ts"] = merged["position_arrival_ts"].fillna(merged["prediction_ts"])
    merged["prediction_minus_position_s"] = merged["prediction_ts"] - merged["position_arrival_ts"]
    merged["observed_stop_s"] = merged["position_last_stopped_ts"] - merged["position_arrival_ts"]
    merged["direction"] = merged["direction"].fillna(
        merged["trip_id"].str.extract(r"\.\.([NS])", expand=False)
    )
    return merged


def summarize(arrivals: pd.DataFrame) -> dict:
    gap = arrivals["prediction_minus_position_s"].dropna().astype(float)
    quantiles = [0.05, 0.25, 0.5, 0.75, 0.95]
    return {
        "arrivals": len(arrivals),
        "by_method": arrivals["method"].value_counts().to_dict(),
        "prediction_minus_position_s": gap.quantile(quantiles).round(1).to_dict(),
        "observed_stop_s": arrivals["observed_stop_s"]
        .dropna()
        .quantile(quantiles)
        .round(1)
        .to_dict(),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("silver_dir", type=Path)
    args = parser.parse_args()
    predictions = pd.read_parquet(args.silver_dir / "silver_stop_predictions")
    vehicles = pd.read_parquet(args.silver_dir / "silver_vehicle_positions")
    arrivals = infer_arrivals(predictions, vehicles)
    out = args.silver_dir / "silver_actual_arrivals"
    out.mkdir(exist_ok=True)
    arrivals.to_parquet(out / "part-0000.parquet", index=False)
    for key, value in summarize(arrivals).items():
        print(f"{key}: {value}")


if __name__ == "__main__":
    main()
