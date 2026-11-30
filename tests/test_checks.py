import pandas as pd

from silver import checks

KEY = ["start_date", "trip_id", "stop_id"]


def status(results, name):
    return next(r["status"] for r in results if r["check"] == name)


def snapshots(n=10, errors=0):
    rows = [
        {"status": "ok", "header_ts": 1000 + 30 * i, "gap_before_s": None if i == 0 else 30}
        for i in range(n)
    ]
    rows += [{"status": "decode_error", "header_ts": None, "gap_before_s": None}] * errors
    return pd.DataFrame(rows)


def run(trip="t", stop="s", first=0, last=30, count=2):
    return {
        "start_date": "2026-11-27",
        "trip_id": trip,
        "stop_id": stop,
        "first_seen_ts": first,
        "last_seen_ts": last,
        "snapshot_count": count,
    }


def test_clean_snapshots_pass():
    results = checks.snapshot_checks(snapshots())
    assert {r["status"] for r in results} == {"pass"}


def test_a_decode_error_fails():
    assert status(checks.snapshot_checks(snapshots(errors=1)), "snapshots_decoded") == "fail"


def test_missing_snapshots_lower_the_coverage_to_a_warning():
    frame = snapshots(10)
    frame = frame.drop(index=[3, 4, 5, 6]).reset_index(drop=True)
    frame.loc[3, "gap_before_s"] = 150
    results = checks.snapshot_checks(frame)
    assert status(results, "snapshot_coverage") == "warn"


def test_clean_runs_pass_every_check():
    runs = pd.DataFrame([run(first=0, last=30), run(first=60, last=90)])
    results = checks.run_checks(runs, KEY, rows_in=4, name="predictions")
    assert {r["status"] for r in results} == {"pass"}


def test_overlapping_runs_fail():
    runs = pd.DataFrame([run(first=0, last=60), run(first=30, last=90)])
    results = checks.run_checks(runs, KEY, rows_in=4, name="predictions")
    assert status(results, "predictions_runs_do_not_overlap") == "fail"


def test_rows_missing_from_the_runs_fail():
    runs = pd.DataFrame([run(count=2)])
    results = checks.run_checks(runs, KEY, rows_in=3, name="predictions")
    assert status(results, "predictions_rows_accounted_for") == "fail"


def test_a_run_that_ends_before_it_starts_fails():
    runs = pd.DataFrame([run(first=60, last=30)])
    results = checks.run_checks(runs, KEY, rows_in=2, name="predictions")
    assert status(results, "predictions_times_ordered") == "fail"


def test_a_null_key_fails():
    runs = pd.DataFrame([{**run(), "trip_id": None}])
    results = checks.run_checks(runs, KEY, rows_in=2, name="predictions")
    assert status(results, "predictions_keys_not_null") == "fail"


def arrivals(rows):
    return pd.DataFrame(rows)


def arrival(trip="t", stop="s", actual=1100, gap=2.0):
    return {
        "start_date": "2026-11-27",
        "trip_id": trip,
        "stop_id": stop,
        "actual_arrival_ts": actual,
        "prediction_minus_position_s": gap,
    }


def test_duplicate_arrivals_fail():
    results = checks.arrival_checks(arrivals([arrival(), arrival()]), snapshots())
    assert status(results, "arrivals_unique") == "fail"


def test_arrivals_far_outside_the_window_warn():
    results = checks.arrival_checks(arrivals([arrival(actual=999_999)]), snapshots())
    assert status(results, "arrivals_inside_window") == "warn"


def test_signals_that_disagree_widely_warn():
    rows = [arrival(stop=str(i), gap=900.0) for i in range(5)]
    assert status(checks.arrival_checks(arrivals(rows), snapshots()), "signals_agree") == "warn"


def test_a_low_schedule_match_rate_warns():
    rows = pd.DataFrame({"match_kind": ["same_day", "unmatched", "unmatched", "unmatched"]})
    assert status(checks.schedule_checks(rows), "schedule_match_rate") == "warn"
    good = pd.DataFrame({"match_kind": ["same_day"] * 9 + ["previous_day"]})
    assert status(checks.schedule_checks(good), "schedule_match_rate") == "pass"
