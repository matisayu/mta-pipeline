"""Process bronze snapshots into the local silver tables (parquet part files per table)."""

import argparse
import hashlib
import re
import time
from collections import Counter
from datetime import UTC, datetime
from pathlib import Path

import pandas as pd

from silver.decode import decode_snapshot
from silver.runs import RunBuilder, vehicle_runs

CHUNK_ROWS = 200_000
FILE_TIME = re.compile(r"(\d{8}T\d{6})Z_")

INT_COLUMNS = {
    "silver_snapshots": [
        "header_ts",
        "prediction_rows",
        "vehicle_rows",
        "gap_before_s",
        "shared_id_rows",
    ],
    "silver_stop_predictions": [
        "predicted_arrival",
        "predicted_departure",
        "first_seen_ts",
        "last_seen_ts",
        "snapshot_count",
    ],
    "silver_vehicle_positions": ["vehicle_ts", "first_seen_ts", "last_seen_ts", "snapshot_count"],
}


class TableWriter:
    """Writes rows as numbered parquet part files, the layout Spark reads as one table."""

    def __init__(self, out_dir: Path, table: str):
        self.dir = out_dir / table
        self.dir.mkdir(parents=True, exist_ok=True)
        for old in self.dir.glob("part-*.parquet"):
            old.unlink()
        self.table = table
        self.parts = 0
        self.rows = 0

    def write(self, rows: list[dict]) -> None:
        if not rows:
            return
        frame = pd.DataFrame(rows)
        for column in INT_COLUMNS[self.table]:
            if column in frame:
                frame[column] = frame[column].astype("Int64")
        frame.to_parquet(self.dir / f"part-{self.parts:04d}.parquet", index=False)
        self.parts += 1
        self.rows += len(rows)


def fetched_at(path: Path) -> str:
    stamp = FILE_TIME.search(path.name).group(1)
    return datetime.strptime(stamp, "%Y%m%dT%H%M%S").replace(tzinfo=UTC).isoformat()


def shared_trips(snapshot) -> set:
    """Trip ids the feed gives to more than one train in the same snapshot."""
    vehicles = Counter((v["start_date"], v["trip_id"]) for v in snapshot.vehicles)
    stops = Counter((p["start_date"], p["trip_id"], p["stop_id"]) for p in snapshot.predictions)
    return {k for k, n in vehicles.items() if n > 1} | {k[:2] for k, n in stops.items() if n > 1}


def without(rows: list[dict], trips: set) -> list[dict]:
    return [r for r in rows if (r["start_date"], r["trip_id"]) not in trips]


def process(raw_dir: Path, out_dir: Path, chunk_rows: int = CHUNK_ROWS) -> dict:
    started = time.perf_counter()
    predictions, vehicles = RunBuilder(), vehicle_runs()
    snapshot_rows = []
    writers = {
        t: TableWriter(out_dir, t)
        for t in ("silver_stop_predictions", "silver_vehicle_positions", "silver_snapshots")
    }
    last_ts = None
    prediction_rows_in = vehicle_rows_in = 0

    for path in sorted(raw_dir.rglob("*.pb")):
        payload = path.read_bytes()
        row = {
            "snapshot_id": hashlib.sha256(payload).hexdigest(),
            "fetched_at": fetched_at(path),
            "header_ts": None,
            "prediction_rows": None,
            "vehicle_rows": None,
            "gap_before_s": None,
            "shared_id_rows": None,
            "status": "ok",
        }
        snapshot_rows.append(row)
        try:
            snapshot = decode_snapshot(payload)
        except Exception:
            row["status"] = "decode_error"
            continue
        row.update(
            header_ts=snapshot.header_ts,
            prediction_rows=len(snapshot.predictions),
            vehicle_rows=len(snapshot.vehicles),
        )
        shared = shared_trips(snapshot)
        kept_predictions = without(snapshot.predictions, shared)
        kept_vehicles = without(snapshot.vehicles, shared)
        row["shared_id_rows"] = (
            len(snapshot.predictions)
            - len(kept_predictions)
            + len(snapshot.vehicles)
            - len(kept_vehicles)
        )
        if not predictions.add(snapshot.header_ts, kept_predictions):
            row["status"] = "duplicate" if snapshot.header_ts == last_ts else "out_of_order"
            continue
        vehicles.add(snapshot.header_ts, kept_vehicles)
        row["gap_before_s"] = None if last_ts is None else snapshot.header_ts - last_ts
        last_ts = snapshot.header_ts
        prediction_rows_in += len(kept_predictions)
        vehicle_rows_in += len(kept_vehicles)
        if len(predictions.done) >= chunk_rows:
            writers["silver_stop_predictions"].write(predictions.drain())
        if len(vehicles.done) >= chunk_rows:
            writers["silver_vehicle_positions"].write(vehicles.drain())

    writers["silver_stop_predictions"].write(predictions.finish())
    writers["silver_vehicle_positions"].write(vehicles.finish())
    writers["silver_snapshots"].write(snapshot_rows)
    status = pd.Series([r["status"] for r in snapshot_rows]).value_counts().to_dict()
    return {
        "snapshots": status,
        "prediction_rows_in": prediction_rows_in,
        "prediction_runs": writers["silver_stop_predictions"].rows,
        "vehicle_rows_in": vehicle_rows_in,
        "vehicle_runs": writers["silver_vehicle_positions"].rows,
        "seconds": round(time.perf_counter() - started, 1),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("raw_dir", type=Path)
    parser.add_argument("out_dir", type=Path)
    args = parser.parse_args()
    for key, value in process(args.raw_dir, args.out_dir).items():
        print(f"{key}: {value}")


if __name__ == "__main__":
    main()
