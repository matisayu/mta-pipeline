"""Build the gold headway tables from a silver day and reconcile them. Exits 1 on a failure."""

import argparse
import sys
from pathlib import Path

import pandas as pd

from gold import adherence, dimensions, gaps_bunching, predictions, runtimes, service
from gold.headways import (
    GROUP,
    actual_pairs,
    capture_gaps,
    compare,
    end_of_line,
    scheduled_pairs,
)
from gold.quality import capture_quality
from silver.schedule import station_order

HEADWAY_COLUMNS = [
    "n_actual",
    "mean_s_actual",
    "median_s_actual",
    "p90_s_actual",
    "n_scheduled",
    "mean_s_scheduled",
    "median_s_scheduled",
    "p90_s_scheduled",
    "headway_ratio",
    "low_sample",
]
WAIT_COLUMNS = [
    "n_actual",
    "ewt_s_actual",
    "n_scheduled",
    "ewt_s_scheduled",
    "excess_wait_s",
    "low_sample",
]


def write_table(frame: pd.DataFrame, out_dir: Path, name: str) -> None:
    directory = out_dir / name
    directory.mkdir(parents=True, exist_ok=True)
    for old in directory.glob("part-*.parquet"):
        old.unlink()
    frame.to_parquet(directory / "part-0000.parquet", index=False)


def reconcile(pairs: pd.DataFrame, gaps: pd.DataFrame) -> list[dict]:
    """Checks that no valid interval touches a gap and that every pair is accounted for."""
    valid = pairs[pairs["reason"] == ""]
    touching = 0
    for start, end in zip(gaps["start"], gaps["end"], strict=True):
        touching += int(((valid["start_ts"] < end) & (valid["end_ts"] > start)).sum())
    excluded = pairs[pairs["reason"] != ""]
    return [
        {
            "check": "no_valid_headway_touches_a_capture_gap",
            "status": "pass" if touching == 0 else "fail",
            "detail": f"{touching} valid intervals overlap a gap",
        },
        {
            "check": "headways_accounted_for",
            "status": "pass" if len(valid) + len(excluded) == len(pairs) else "fail",
            "detail": f"{len(valid)} valid + {len(excluded)} excluded = {len(pairs)}",
        },
    ]


def reconcile_trips(trips: pd.DataFrame, schedule: pd.DataFrame, route: str) -> list[dict]:
    """Every scheduled trip is delivered, missing or ineligible, exactly once."""
    expected = schedule[schedule["route_id"] == route][["service_date", "static_trip_id"]]
    expected = len(expected.drop_duplicates())
    classified = ["delivered", "likely_relabelled", "missing", "ineligible"]
    scheduled = int(trips["status"].isin(classified).sum())
    return [
        {
            "check": "scheduled_trips_accounted_for",
            "status": "pass" if scheduled == expected else "fail",
            "detail": f"{scheduled} classified of {expected} scheduled trips",
        }
    ]


def build(silver_dir: Path, out_dir: Path, route: str = "N") -> dict:
    arrivals = pd.read_parquet(silver_dir / "silver_actual_arrivals")
    schedule = pd.read_parquet(silver_dir / "silver_schedule_stop_times")
    snapshots = pd.read_parquet(silver_dir / "silver_snapshots")
    service_dates = pd.read_parquet(silver_dir / "dim_service_date")

    ok = snapshots[snapshots["status"] == "ok"]
    window = (ok["header_ts"].min(), ok["header_ts"].max())
    gaps = capture_gaps(snapshots)
    ends = end_of_line(schedule, route)
    pairs = pd.concat(
        [
            actual_pairs(arrivals, route, gaps, window, service_dates, ends),
            scheduled_pairs(schedule, route, gaps, window, service_dates, ends),
        ],
        ignore_index=True,
    )
    both = compare(pairs)
    keys = GROUP + ["direction"]
    write_table(pairs, out_dir, "fact_headway")
    write_table(both[keys + HEADWAY_COLUMNS], out_dir, "gold_headways")
    write_table(both[keys + WAIT_COLUMNS], out_dir, "gold_wait_time")

    facts = adherence.adherence_facts(arrivals, route, gaps, window, service_dates)
    write_table(facts, out_dir, "fact_adherence")
    write_table(adherence.summarize(facts), out_dir, "gold_schedule_adherence")

    trips = service.trip_service(arrivals, schedule, route, gaps, window, service_dates)
    write_table(trips, out_dir, "fact_trip_service")
    write_table(service.summarize(trips), out_dir, "gold_service_delivered")

    flagged = gaps_bunching.flag_pairs(pairs)
    write_table(gaps_bunching.summarize(flagged), out_dir, "gold_gaps_bunching")

    segments = runtimes.segment_facts(arrivals, route, gaps, window, service_dates)
    write_table(segments, out_dir, "fact_segment")
    write_table(runtimes.summarize(segments), out_dir, "gold_run_times")

    runs = pd.read_parquet(
        silver_dir / "silver_stop_predictions",
        columns=predictions.TRIP_STOP + ["predicted_arrival", "first_seen_ts", "last_seen_ts"],
        filters=[("route_id", "==", route)],
    )
    errors = predictions.error_facts(arrivals, runs, route, gaps, window, service_dates)
    write_table(errors, out_dir, "fact_prediction_error")
    write_table(predictions.summarize(errors), out_dir, "gold_prediction_accuracy")

    order = pd.DataFrame({"parent_station": station_order(schedule, route)})
    order["position"] = range(len(order))
    stops = pd.read_parquet(silver_dir / "dim_stops")
    write_table(dimensions.station(stops, order, route), out_dir, "gold_station")
    write_table(dimensions.time_bucket(), out_dir, "gold_time_bucket")
    write_table(dimensions.day_type(), out_dir, "gold_day_type")
    write_table(dimensions.service_date(service_dates), out_dir, "gold_service_date")

    report = pd.read_parquet(silver_dir / "silver_quality_report")
    quality = capture_quality(snapshots, report, arrivals, pairs, trips)
    write_table(pd.DataFrame([quality]), out_dir, "gold_capture_quality")

    checks = reconcile(pairs, gaps) + reconcile_trips(trips, schedule, route)
    reasons = pairs.groupby(["source", "reason"]).size().rename("pairs").reset_index()
    return {
        "pairs": pairs,
        "gold": both,
        "checks": checks,
        "reasons": reasons,
        "quality": quality,
        "trips": trips,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("silver_dir", type=Path)
    parser.add_argument("out_dir", type=Path)
    parser.add_argument("--route", default="N")
    args = parser.parse_args()
    outcome = build(args.silver_dir, args.out_dir, args.route)
    print(outcome["reasons"].to_string(index=False))
    print()
    for item in outcome["checks"]:
        print(f"{item['status'].upper():5s} {item['check']}: {item['detail']}")
    sys.exit(1 if any(c["status"] == "fail" for c in outcome["checks"]) else 0)


if __name__ == "__main__":
    main()
