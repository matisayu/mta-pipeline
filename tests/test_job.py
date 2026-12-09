from datetime import UTC, datetime

import pytest

pytest.importorskip("pyspark")

from silver import fetch  # noqa: E402
from spark_jobs import bundle, gold  # noqa: E402
from spark_jobs.job import SCHEDULES, default_dates, padded  # noqa: E402
from spark_jobs.store import UnityStore, date_column  # noqa: E402


def test_job_file_is_current():
    assert bundle.TARGET.read_text() == bundle.render()


def test_every_table_is_a_task_that_runs_after_its_inputs():
    graph = bundle.task_graph()
    order = list(graph)
    assert set(gold.TABLES) <= set(graph)
    assert all(order.index(other) < order.index(name) for name in graph for other in graph[name])
    assert graph["gold_headways"] == ["fact_headway"]
    assert graph["gold_capture_quality"] == ["fact_headway", "fact_trip_service"]


def test_schedule_folder_is_where_the_collector_writes():
    assert f"{SCHEDULES}/" == fetch.SCHEDULE_PREFIX


def test_default_dates_are_the_last_two_finished_days():
    six_in_new_york = datetime(2026, 12, 8, 11, 0, tzinfo=UTC)
    assert default_dates(six_in_new_york) == ("2026-12-06", "2026-12-07")
    assert padded(("2026-12-06", "2026-12-07")) == ("2026-12-05", "2026-12-08")


def test_unity_names_and_date_columns():
    store = UnityStore(None, "mta")
    assert store.table("silver_stop_predictions") == "mta.silver.stop_predictions"
    assert store.table("gold_wait_time") == "mta.gold.wait_time"
    assert store.table("fact_headway") == "mta.gold.fact_headway"
    assert date_column("gold_capture_quality") is None
    assert date_column("dim_stops") is None
