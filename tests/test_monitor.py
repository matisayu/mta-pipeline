from spark_jobs import catalog, gold, lineage, monitor
from spark_jobs.store import date_column


def status(results, name):
    return next(r["status"] for r in results if r["check"] == name)


def test_health_flags_stale_thin_and_missing_data():
    results = monitor.evaluate(
        snapshots={"2026-12-05": 2880, "2026-12-06": 2000, "2026-12-07": 800},
        arrivals={"2026-12-05": 30000, "2026-12-06": 29000, "2026-12-07": 12000},
        schedule_days={"2026-12-05", "2026-12-06"},
        fact_days={"2026-12-05", "2026-12-06", "2026-12-07"},
        age_s=3 * 3600,
        history={"2026-12-01": 34000, "2026-12-02": 33000, "2026-12-03": 34500},
    )
    assert status(results, "snapshots_fresh") == "fail"
    assert status(results, "snapshots_per_day 2026-12-05") == "pass"
    assert status(results, "snapshots_per_day 2026-12-06") == "warn"
    assert status(results, "snapshots_per_day 2026-12-07") == "fail"
    assert status(results, "arrivals_per_day 2026-12-07") == "warn"
    assert status(results, "schedule_present 2026-12-07") == "fail"
    assert status(results, "gold_not_empty 2026-12-07") == "pass"


def test_arrivals_are_compared_with_days_of_the_same_type():
    history = {"2026-12-05": 24000, "2026-12-06": 23000, "2026-12-07": 34000, "2026-12-08": 33500}
    history |= {"2026-12-09": 34500, "2026-12-12": 24500}
    weekend = {"2026-12-12": 24500}
    weekday = {"2026-12-09": 34500}
    for day in (weekend, weekday):
        results = monitor.evaluate({}, day, set(), set(), None, history)
        assert status(results, f"arrivals_per_day {next(iter(day))}") == "pass"


def test_freshness_is_skipped_without_a_clock():
    results = monitor.evaluate(
        {"2026-12-07": 2880}, {"2026-12-07": 1}, {"2026-12-07"}, {"2026-12-07"}, None
    )
    assert all(r["check"] != "snapshots_fresh" for r in results)


def test_every_table_has_a_description_and_the_lineage_is_current():
    missing = [t for t in gold.TABLES if t not in catalog.DESCRIPTIONS]
    assert missing == []
    assert lineage.TARGET.read_text() == lineage.render()
    assert date_column("gold_pipeline_health") is None
