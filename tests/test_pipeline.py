import shutil
from pathlib import Path

import pandas as pd

from silver.decode import Snapshot
from silver.pipeline import fetched_at, process, shared_trips, without

FIXTURES = Path(__file__).parent / "fixtures"


def make_raw(tmp_path: Path) -> Path:
    raw = tmp_path / "raw"
    raw.mkdir()
    shutil.copy(FIXTURES / "snapshot_a.pb", raw / "20261127T150000Z_aaaaaaaa.pb")
    shutil.copy(FIXTURES / "snapshot_b.pb", raw / "20261127T150030Z_bbbbbbbb.pb")
    shutil.copy(FIXTURES / "snapshot_b.pb", raw / "20261127T150100Z_cccccccc.pb")
    (raw / "20261127T150130Z_dddddddd.pb").write_bytes(b"\xff\xfenot a feed")
    return raw


def table(out: Path, name: str) -> pd.DataFrame:
    return pd.read_parquet(out / name)


def test_fetched_at_comes_from_the_file_name():
    assert fetched_at(Path("x/20261127T150030Z_ab12cd34.pb")) == "2026-11-27T15:00:30+00:00"


def test_snapshot_statuses_cover_ok_duplicate_and_decode_error(tmp_path):
    out = tmp_path / "silver"
    summary = process(make_raw(tmp_path), out)
    assert summary["snapshots"] == {"ok": 2, "duplicate": 1, "decode_error": 1}
    snapshots = table(out, "silver_snapshots")
    assert list(snapshots["status"]) == ["ok", "ok", "duplicate", "decode_error"]
    assert snapshots["gap_before_s"].iloc[1] == 30
    assert pd.isna(snapshots["gap_before_s"].iloc[0])


def test_every_accepted_prediction_belongs_to_exactly_one_run(tmp_path):
    out = tmp_path / "silver"
    summary = process(make_raw(tmp_path), out)
    runs = table(out, "silver_stop_predictions")
    assert runs["snapshot_count"].sum() == summary["prediction_rows_in"]
    assert len(runs) == summary["prediction_runs"] < summary["prediction_rows_in"]


def test_vehicle_runs_are_written(tmp_path):
    out = tmp_path / "silver"
    summary = process(make_raw(tmp_path), out)
    runs = table(out, "silver_vehicle_positions")
    assert runs["snapshot_count"].sum() == summary["vehicle_rows_in"]
    assert set(runs["status"]) <= {"STOPPED_AT", "IN_TRANSIT_TO", "INCOMING_AT"}


def test_small_chunks_write_several_part_files_with_the_same_rows(tmp_path):
    raw = make_raw(tmp_path)
    one, many = tmp_path / "one", tmp_path / "many"
    process(raw, one)
    process(raw, many, chunk_rows=500)
    parts = list((many / "silver_stop_predictions").glob("part-*.parquet"))
    assert len(parts) > 1
    assert len(table(one, "silver_stop_predictions")) == len(table(many, "silver_stop_predictions"))


def test_rerunning_replaces_old_part_files(tmp_path):
    out = tmp_path / "silver"
    raw = make_raw(tmp_path)
    process(raw, out, chunk_rows=500)
    process(raw, out)
    assert len(list((out / "silver_stop_predictions").glob("part-*.parquet"))) == 1


def test_a_trip_id_used_by_two_trains_is_set_aside():
    vehicle = {"start_date": "2026-12-03", "trip_id": "shared", "stop_id": "R23S"}
    other = {**vehicle, "trip_id": "alone"}
    snapshot = Snapshot(1, [], [vehicle, {**vehicle, "stop_id": "Q01S"}, other])
    shared = shared_trips(snapshot)
    assert shared == {("2026-12-03", "shared")}
    assert without(snapshot.vehicles, shared) == [other]
