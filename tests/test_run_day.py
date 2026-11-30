import shutil
from pathlib import Path

import pandas as pd

from silver.run_day import run

FIXTURES = Path(__file__).parent / "fixtures"


def make_raw(tmp_path: Path) -> Path:
    raw = tmp_path / "raw"
    raw.mkdir()
    shutil.copy(FIXTURES / "snapshot_a.pb", raw / "20261127T150000Z_aaaaaaaa.pb")
    shutil.copy(FIXTURES / "snapshot_b.pb", raw / "20261127T150030Z_bbbbbbbb.pb")
    return raw


def test_a_day_without_a_schedule_writes_every_table_and_no_check_fails(tmp_path):
    out = tmp_path / "silver"
    outcome = run(make_raw(tmp_path), out)
    assert not [c for c in outcome["checks"] if c["status"] == "fail"]
    for table in (
        "silver_snapshots",
        "silver_stop_predictions",
        "silver_vehicle_positions",
        "silver_actual_arrivals",
        "silver_quality_report",
    ):
        assert list((out / table).glob("part-*.parquet")), table


def test_the_quality_report_is_stored_with_the_data(tmp_path):
    out = tmp_path / "silver"
    outcome = run(make_raw(tmp_path), out)
    report = pd.read_parquet(out / "silver_quality_report")
    assert list(report["check"]) == [c["check"] for c in outcome["checks"]]
    assert set(report.columns) == {"check", "status", "detail"}


def test_rerunning_the_same_day_gives_the_same_report(tmp_path):
    out = tmp_path / "silver"
    raw = make_raw(tmp_path)
    first = run(raw, out)["checks"]
    second = run(raw, out)["checks"]
    assert first == second
