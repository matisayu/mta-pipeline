import pandas as pd

from dashboard.data import delivered, weighted_wait
from dashboard.preview import render
from silver.schedule import station_order


def test_wait_is_weighted_by_trains_and_skips_low_samples():
    rows = pd.DataFrame(
        {
            "day": ["a", "a", "a"],
            "n_actual": [10, 30, 2],
            "ewt_s_actual": [600.0, 360.0, 9000.0],
            "ewt_s_scheduled": [300.0, 300.0, 300.0],
            "excess_wait_s": [300.0, 60.0, 8700.0],
            "low_sample": [False, False, True],
        }
    )
    out = weighted_wait(rows, ["day"]).iloc[0]
    assert out["excess"] == 2.0
    assert out["actual"] == 7.0


def test_delivered_percentages():
    trips = pd.DataFrame(
        {"route_id": ["N"], "delivered": [8], "likely_relabelled": [1], "missing": [1]}
    )
    out = delivered(trips, ["route_id"]).iloc[0]
    assert (out["strict_pct"], out["pct"]) == (80.0, 90.0)


def test_render_cannot_close_the_script_tag():
    assert "</script><b>" not in render({"name": "</script><b>"})


def test_station_order_merges_a_branching_pattern():
    rows = [("t1", i, s) for i, s in enumerate(["AS", "BS", "CS", "DS"])]
    rows += [("t2", i, s) for i, s in enumerate(["AS", "XS", "DS"])]
    schedule = pd.DataFrame(rows, columns=["static_trip_id", "stop_sequence", "stop_id"])
    schedule["service_date"], schedule["route_id"] = "2026-11-30", "N"
    assert station_order(schedule, "N") == ["A", "X", "B", "C", "D"]
