from pathlib import Path

import pytest

pytest.importorskip("airflow")

from airflow.models import DagBag  # noqa: E402

DAGS = Path(__file__).parents[1] / "orchestration" / "dags"


def bag():
    return DagBag(dag_folder=str(DAGS), include_examples=False)


def test_dags_import_cleanly():
    assert bag().import_errors == {}


def test_daily_runs_at_six_and_backfill_takes_dates():
    dags = bag().dags
    assert dags["mta_daily"].schedule_interval == "0 6 * * *"
    assert dags["mta_backfill"].schedule_interval is None
    assert set(dags["mta_backfill"].params) == {"start", "end"}
    task = dags["mta_backfill"].get_task("run_pipeline")
    assert task.json["job_name"] == "daily_pipeline"
    assert dags["mta_daily"].max_active_runs == 1
