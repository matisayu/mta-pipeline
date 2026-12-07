from datetime import UTC, datetime

import numpy as np
import pandas as pd

from gold import adherence, gaps_bunching, runtimes, service
from gold.points import point_reasons
from gold.quality import capture_quality

DAY = "2026-11-27"
DAYS = pd.DataFrame([{"service_date": DAY, "day_type": "weekday", "is_service_change": False}])
NO_GAPS = pd.DataFrame({"start": [], "end": []})
BASE = int(datetime(2026, 11, 27, 15, 0, tzinfo=UTC).timestamp())
OPEN = (0, 10**10)


def test_point_reasons_flag_arrivals_near_a_gap_and_outside_the_window():
    gaps = pd.DataFrame({"start": [BASE], "end": [BASE + 100]})
    ts = pd.Series([BASE - 30, BASE + 50, BASE + 400, BASE - 10_000])
    reasons = point_reasons(ts, gaps, (BASE - 5000, BASE + 5000))
    assert list(reasons) == ["near_capture_gap", "near_capture_gap", "", "outside_window"]


def arrival_row(stop, actual, scheduled, prediction=None, route="N", method="both"):
    return {
        "route_id": route,
        "stop_id": stop,
        "method": method,
        "actual_arrival_ts": actual,
        "scheduled_arrival_ts": scheduled,
        "prediction_ts": prediction,
        "service_date": DAY,
    }


def test_adherence_reports_arrival_and_departure_bases():
    rows = [
        arrival_row("A", BASE + 0, BASE + 100, prediction=BASE + 130),
        arrival_row("A", BASE + 600, BASE + 600, prediction=BASE + 700),
        arrival_row("A", BASE + 1200, BASE + 800, prediction=None),
        arrival_row("A", BASE + 1800, BASE + 1780, method="prediction"),
        arrival_row("A", BASE + 2400, BASE + 2400, route="Q"),
    ]
    facts = adherence.adherence_facts(pd.DataFrame(rows), "N", NO_GAPS, OPEN, DAYS)
    assert len(facts) == 3
    assert list(facts["arrival_adherence_s"]) == [-100, 0, 400]
    summary = adherence.summarize(facts).iloc[0]
    assert summary["n"] == 3
    assert summary["median_arrival_s"] == 0
    assert summary["share_early_arrival"] == 1 / 3
    assert summary["share_late_arrival"] == 1 / 3
    assert summary["n_departure"] == 2
    assert summary["median_departure_s"] == 65


def test_adherence_excludes_arrivals_near_a_capture_gap():
    gaps = pd.DataFrame({"start": [BASE + 590], "end": [BASE + 700]})
    rows = [arrival_row("A", BASE, BASE), arrival_row("A", BASE + 600, BASE + 600)]
    facts = adherence.adherence_facts(pd.DataFrame(rows), "N", gaps, OPEN, DAYS)
    assert list(facts["reason"]) == ["", "near_capture_gap"]
    assert adherence.summarize(facts)["n"].iloc[0] == 1


def headway_pair(source, headway, stop="A", bucket="midday"):
    return {
        "source": source,
        "reason": "",
        "headway_s": headway,
        "service_date": DAY,
        "day_type": "weekday",
        "is_service_change": False,
        "time_bucket": bucket,
        "route_id": "N",
        "stop_id": stop,
        "direction": stop[-1],
    }


def test_gaps_and_bunching_use_the_scheduled_headway_as_the_reference():
    pairs = pd.DataFrame(
        [headway_pair("scheduled", 600)] * 3
        + [headway_pair("actual", h) for h in (600, 1300, 100, 600)]
    )
    flagged = gaps_bunching.flag_pairs(pairs)
    assert list(flagged["big_gap"]) == [False, True, False, False]
    assert list(flagged["bunched"]) == [False, False, True, False]
    summary = gaps_bunching.summarize(flagged).iloc[0]
    assert summary["n"] == 4
    assert summary["share_big_gaps"] == 0.25
    assert summary["share_bunched"] == 0.25
    assert summary["scheduled_mean_s"] == 600


def test_actual_headways_without_a_scheduled_reference_are_left_out():
    pairs = pd.DataFrame([headway_pair("actual", 600, stop="B")])
    assert gaps_bunching.flag_pairs(pairs).empty


def schedule_trip(trip, rt, start, stops=4, service_date=DAY):
    return pd.DataFrame(
        {
            "service_date": service_date,
            "static_trip_id": trip,
            "rt_trip_id": rt,
            "route_id": "N",
            "stop_id": [f"S{i}" for i in range(stops)],
            "scheduled_arrival_ts": [start + 120 * i for i in range(stops)],
        }
    )


def live_rows(trip, start, stops, static=None, kind="same_day", day=DAY):
    return pd.DataFrame(
        {
            "route_id": "N",
            "start_date": day,
            "trip_id": trip,
            "static_trip_id": static,
            "service_date": DAY,
            "match_kind": kind,
            "stop_id": [f"S{i}" for i in range(stops)],
            "actual_arrival_ts": [start + 120 * i for i in range(stops)],
        }
    )


def test_trip_service_separates_delivered_missing_ineligible_and_unscheduled():
    schedule = pd.concat(
        [
            schedule_trip("T1", "000100_N..N20R", BASE),
            schedule_trip("T2", "000200_N..N20R", BASE + 3600),
            schedule_trip("T3", "000300_N..S20R", BASE - 90_000),
        ]
    )
    arrivals = pd.concat(
        [
            live_rows("000100_N..N20R", BASE, 4, static="T1"),
            live_rows("999999_N..S20R", BASE + 7200, 4, static=None, kind="unmatched"),
        ]
    )
    window = (BASE - 1000, BASE + 20_000)
    trips = service.trip_service(arrivals, schedule, "N", NO_GAPS, window, DAYS)
    status = dict(zip(trips["rt_trip_id"], trips["status"], strict=True))
    assert status == {
        "000100_N..N20R": "delivered",
        "000200_N..N20R": "missing",
        "000300_N..S20R": "ineligible",
        "999999_N..S20R": "unscheduled",
    }


def test_a_missing_trip_with_a_close_unscheduled_live_trip_is_likely_relabelled():
    schedule = schedule_trip("T2", "000200_N..N20R", BASE)
    arrivals = live_rows("888888_N..N20R", BASE + 200, 4, static=None, kind="unmatched")
    trips = service.trip_service(arrivals, schedule, "N", NO_GAPS, OPEN, DAYS)
    status = dict(zip(trips["rt_trip_id"], trips["status"], strict=True))
    assert status == {"000200_N..N20R": "likely_relabelled", "888888_N..N20R": "relabelled_live"}


def test_a_live_trip_in_the_other_direction_is_not_paired():
    schedule = schedule_trip("T2", "000200_N..N20R", BASE)
    arrivals = live_rows("888888_N..S20R", BASE + 200, 4, static=None, kind="unmatched")
    trips = service.trip_service(arrivals, schedule, "N", NO_GAPS, OPEN, DAYS)
    assert set(trips["status"]) == {"missing", "unscheduled"}


def test_service_summary_ratios():
    schedule = pd.concat(
        [
            schedule_trip("T1", "000100_N..N20R", BASE),
            schedule_trip("T2", "000200_N..N20R", BASE + 900),
            schedule_trip("T3", "000300_N..N20R", BASE + 1800),
            schedule_trip("T4", "000400_N..N20R", BASE + 2700),
        ]
    )
    arrivals = pd.concat(
        [
            live_rows("000100_N..N20R", BASE, 4, static="T1"),
            live_rows("000200_N..N20R", BASE + 900, 4, static="T2"),
            live_rows("777777_N..N20R", BASE + 1850, 4, static=None, kind="unmatched"),
        ]
    )
    trips = service.trip_service(arrivals, schedule, "N", NO_GAPS, OPEN, DAYS)
    row = service.summarize(trips).iloc[0]
    assert row["scheduled_trips"] == 4
    assert row["delivered"] == 2
    assert row["likely_relabelled"] == 1
    assert row["missing"] == 1
    assert row["delivered_ratio"] == 0.5
    assert row["delivered_ratio_incl_relabelled"] == 0.75


def test_the_same_unscheduled_id_on_two_days_is_two_trips():
    trip = "888888_N..N20R"
    arrivals = pd.concat(
        [
            live_rows(trip, BASE, 4, kind="unmatched"),
            live_rows(trip, BASE + 86_400, 4, kind="unmatched", day="next"),
        ]
    )
    schedule = schedule_trip("T1", "000100_N..N20R", BASE)
    trips = service.trip_service(arrivals, schedule, "N", NO_GAPS, OPEN, DAYS)
    assert (trips["rt_trip_id"] == trip).sum() == 2


def segment_arrivals(trip, rows):
    return pd.DataFrame(
        [
            {
                "route_id": "N",
                "method": "both",
                "static_trip_id": trip,
                "service_date": DAY,
                "stop_id": stop,
                "stop_sequence": seq,
                "actual_arrival_ts": actual,
                "scheduled_arrival_ts": scheduled,
            }
            for stop, seq, actual, scheduled in rows
        ]
    )


def test_run_times_use_adjacent_stops_only():
    arrivals = segment_arrivals(
        "T1",
        [("A", 1, BASE, BASE), ("B", 2, BASE + 120, BASE + 120), ("D", 4, BASE + 900, BASE + 360)],
    )
    facts = runtimes.segment_facts(arrivals, "N", NO_GAPS, OPEN, DAYS)
    assert list(zip(facts["from_stop"], facts["to_stop"], strict=True)) == [("A", "B")]
    assert list(facts["actual_s"]) == [120]


def test_run_times_report_excess_over_the_schedule():
    rows = []
    for i in range(3):
        start = BASE + 3600 * i
        rows += segment_arrivals(
            f"T{i}", [("A", 1, start, start), ("B", 2, start + 150, start + 120)]
        ).to_dict("records")
    facts = runtimes.segment_facts(pd.DataFrame(rows), "N", NO_GAPS, OPEN, DAYS)
    summary = runtimes.summarize(facts).iloc[0]
    assert summary["n"] == 3
    assert summary["median_actual_s"] == 150
    assert summary["median_scheduled_s"] == 120
    assert summary["median_excess_s"] == 30
    assert summary["low_sample"]


def test_implausible_run_times_and_gap_segments_are_excluded():
    gaps = pd.DataFrame({"start": [BASE + 3000], "end": [BASE + 3100]})
    arrivals = pd.concat(
        [
            segment_arrivals(
                "T1", [("A", 1, BASE, BASE), ("B", 2, BASE + 3000 - 50 + 2000, BASE + 120)]
            ),
            segment_arrivals(
                "T2", [("A", 1, BASE + 2900, BASE), ("B", 2, BASE + 3050, BASE + 120)]
            ),
        ]
    )
    facts = runtimes.segment_facts(arrivals, "N", gaps, OPEN, DAYS)
    assert sorted(facts["reason"]) == ["implausible", "near_capture_gap"]


def test_capture_quality_summarises_the_window():
    snapshots = pd.DataFrame(
        {
            "status": ["ok", "ok", "ok"],
            "header_ts": [BASE, BASE + 30, BASE + 400],
            "gap_before_s": [np.nan, 30, 370],
        }
    )
    arrivals = pd.DataFrame(
        {
            "method": ["both", "prediction", "position"],
            "match_kind": ["same_day", "unmatched", "same_day"],
        }
    )
    pairs = pd.DataFrame({"source": ["actual", "actual"], "reason": ["", "capture_gap"]})
    trips = pd.DataFrame({"status": ["delivered", "missing", "unscheduled"]})
    report = pd.DataFrame({"status": ["pass", "warn", "fail"]})
    row = capture_quality(snapshots, report, arrivals, pairs, trips)
    assert row["snapshots_ok"] == 3
    assert row["gaps_over_threshold"] == 1
    assert row["longest_gap_s"] == 370
    assert row["arrivals_prediction_only"] == 1
    assert row["schedule_match_rate"] == 2 / 3
    assert row["headways_valid"] == 1
    assert row["headways_excluded_capture_gap"] == 1
    assert row["trips_delivered"] == 1 and row["trips_unscheduled"] == 1
    assert row["silver_checks_failed"] == 1 and row["silver_checks_warned"] == 1
    assert row["coverage"] <= 1.0
