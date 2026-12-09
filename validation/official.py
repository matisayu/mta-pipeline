"""Compare extra wait with the MTA's published Additional Platform Time for the same line."""

import argparse
from pathlib import Path

import pandas as pd

from dashboard.data import weighted_wait

PEAK_BUCKETS = ["morning", "afternoon"]


def official_by_period(official: pd.DataFrame, line: str) -> pd.DataFrame:
    """Passenger weighted Additional Platform Time in minutes, by month and period."""
    rows = official[official["line"] == line].copy()
    rows["num_passengers"] = rows["num_passengers"].astype(float)
    rows["apt"] = rows["additional_platform_time"].astype(float) * rows["num_passengers"]
    total = rows.groupby([rows["month"].astype(str).str[:7], "period"], as_index=False)[
        ["apt", "num_passengers"]
    ].sum()
    total["official_min"] = total["apt"] / total["num_passengers"]
    return total[["month", "period", "official_min"]]


def ours_by_period(wait: pd.DataFrame) -> pd.DataFrame:
    """Weekday morning and afternoon count as peak, everything else as off peak."""
    rows = wait.assign(period=wait["time_bucket"].isin(PEAK_BUCKETS))
    rows["period"] = rows["period"].map({True: "peak", False: "offpeak"})
    rows.loc[rows["day_type"] != "weekday", "period"] = "offpeak"
    result = weighted_wait(rows, ["period"])
    return result[["period", "excess"]].rename(columns={"excess": "ours_min"})


def compare(official: pd.DataFrame, wait: pd.DataFrame, line: str, month: str) -> pd.DataFrame:
    theirs = official_by_period(official, line)
    theirs = theirs[theirs["month"] == month]
    return theirs.merge(ours_by_period(wait), on="period", how="outer")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("official_csv", type=Path)
    parser.add_argument("gold_dir", type=Path)
    parser.add_argument("month", help="YYYY-MM of the official row to compare with")
    parser.add_argument("--line", default="N")
    args = parser.parse_args()
    wait = pd.read_parquet(args.gold_dir / "gold_wait_time")
    print(compare(pd.read_csv(args.official_csv), wait, args.line, args.month).round(2))
    print("\nOurs is not passenger weighted and covers only the captured days.")
    print("Peak hours are approximate: weekday morning and afternoon buckets.")


if __name__ == "__main__":
    main()
