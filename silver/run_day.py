"""Run the silver layer over a window of snapshots and check it. Exits 1 if a check fails."""

import argparse
import sys
from pathlib import Path

import pandas as pd

from silver import checks
from silver.arrivals import infer_arrivals
from silver.pipeline import process
from silver.schedule import (
    attach_schedule,
    dim_stops,
    previous_day,
    read_schedule,
    schedule_stop_times,
    service_day_info,
)


def write_table(frame: pd.DataFrame, out_dir: Path, name: str) -> None:
    directory = out_dir / name
    directory.mkdir(parents=True, exist_ok=True)
    for old in directory.glob("part-*.parquet"):
        old.unlink()
    frame.to_parquet(directory / "part-0000.parquet", index=False)


def schedule_loader(path: Path):
    """Schedule tables by service date, from one zip or a folder of <date>.zip files."""
    cache = {}

    def load(day: str) -> dict:
        source = path / f"{day}.zip" if path.is_dir() else path
        if source not in cache:
            cache[source] = read_schedule(source.read_bytes())
        return cache[source]

    return load


def run(raw_dir: Path, out_dir: Path, schedule_zip: Path | None = None) -> dict:
    counts = process(raw_dir, out_dir)
    predictions = pd.read_parquet(out_dir / "silver_stop_predictions")
    vehicles = pd.read_parquet(out_dir / "silver_vehicle_positions")
    snapshots = pd.read_parquet(out_dir / "silver_snapshots")
    arrivals = infer_arrivals(predictions, vehicles)

    results = checks.snapshot_checks(snapshots)
    results += checks.run_checks(
        predictions,
        ["start_date", "trip_id", "stop_id"],
        counts["prediction_rows_in"],
        "predictions",
    )
    results += checks.run_checks(
        vehicles, ["start_date", "trip_id"], counts["vehicle_rows_in"], "vehicles"
    )

    if schedule_zip is not None:
        load = schedule_loader(schedule_zip)
        arrivals = attach_schedule(arrivals, load)
        days = sorted(arrivals["start_date"].dropna().unique())
        # the previous day matters for trips that run past midnight
        days = sorted({d for day in days for d in (day, previous_day(day))})
        schedule = pd.concat(
            [schedule_stop_times(load(day), day) for day in days], ignore_index=True
        )
        write_table(schedule, out_dir, "silver_schedule_stop_times")
        write_table(
            pd.DataFrame([service_day_info(load(day), day) for day in days]),
            out_dir,
            "dim_service_date",
        )
        write_table(dim_stops(load(days[-1])), out_dir, "dim_stops")

    results += checks.arrival_checks(arrivals, snapshots)
    if "match_kind" in arrivals:
        results += checks.schedule_checks(arrivals)

    write_table(arrivals, out_dir, "silver_actual_arrivals")
    report = checks.summary_rows(results)
    write_table(report, out_dir, "silver_quality_report")
    return {"counts": counts, "checks": results}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("raw_dir", type=Path)
    parser.add_argument("out_dir", type=Path)
    parser.add_argument("--schedule", type=Path, help="static GTFS zip, or a folder of <date>.zip")
    args = parser.parse_args()
    outcome = run(args.raw_dir, args.out_dir, args.schedule)
    for key, value in outcome["counts"].items():
        print(f"{key}: {value}")
    print()
    for item in outcome["checks"]:
        print(f"{item['status'].upper():5s} {item['check']}: {item['detail']}")
    failed = [c for c in outcome["checks"] if c["status"] == "fail"]
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
