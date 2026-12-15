from datetime import UTC, datetime

import pandas as pd

from gold.buckets import local_time, rail_day, time_bucket
from gold.headways import (
    MIN_SAMPLE,
    actual_pairs,
    capture_gaps,
    compare,
    end_of_line,
    expected_wait,
    scheduled_pairs,
)

DAY = "2026-11-27"
DAYS = pd.DataFrame([{"service_date": DAY, "day_type": "weekday", "is_service_change": True}])
NO_GAPS = pd.DataFrame({"start": [], "end": []})
OPEN_WINDOW = (0, 10**10)


def epoch(hour, minute=0, day=27, month=11, year=2026, second=0):
    from zoneinfo import ZoneInfo

    local = datetime(year, month, day, hour, minute, second, tzinfo=ZoneInfo("America/New_York"))
    return int(local.astimezone(UTC).timestamp())


def arrival(stop, ts, method="position", route="N", service_date=None):
    row = {"stop_id": stop, "actual_arrival_ts": ts, "method": method, "route_id": route}
    if service_date:
        row["service_date"] = service_date
    return row


def pairs_for(rows, gaps=NO_GAPS, window=OPEN_WINDOW):
    return actual_pairs(pd.DataFrame(rows), "N", gaps, window, DAYS)


def test_expected_wait_matches_a_hand_computed_case():
    assert expected_wait(pd.Series([300, 300, 600])) == (90000 + 90000 + 360000) / (2 * 1200)


def test_even_headways_wait_half_the_headway():
    assert expected_wait(pd.Series([600, 600, 600])) == 300


def test_bunching_raises_the_expected_wait_at_the_same_average_headway():
    even = expected_wait(pd.Series([300, 300]))
    bunched = expected_wait(pd.Series([100, 500]))
    assert bunched > even
    assert round(bunched - even, 1) == round((10000 + 250000) / 1200 - 150, 1)


def test_buckets_cover_the_day_without_gaps():
    hours = pd.Series(range(24))
    names = time_bucket(hours)
    assert names.iloc[0] == "overnight" and names.iloc[5] == "overnight"
    assert names.iloc[6] == "morning" and names.iloc[9] == "morning"
    assert names.iloc[10] == "midday" and names.iloc[14] == "midday"
    assert names.iloc[15] == "afternoon" and names.iloc[19] == "afternoon"
    assert names.iloc[20] == "evening" and names.iloc[23] == "evening"


def test_local_hour_follows_new_york_time_including_daylight_saving():
    winter = local_time(pd.Series([epoch(10, 0)])).dt.hour.iloc[0]
    summer = local_time(pd.Series([epoch(10, 0, day=15, month=3, year=2027)])).dt.hour.iloc[0]
    after_spring_forward = local_time(pd.Series([epoch(3, 0, day=14, month=3, year=2027)]))
    assert winter == 10 and summer == 10
    assert after_spring_forward.dt.hour.iloc[0] == 3


def test_rail_day_puts_after_midnight_arrivals_on_the_previous_day():
    local = local_time(pd.Series([epoch(0, 30), epoch(3, 59), epoch(4, 0)]))
    assert list(rail_day(local)) == ["2026-11-26", "2026-11-26", "2026-11-27"]


def test_capture_gaps_come_from_snapshot_gaps():
    snapshots = pd.DataFrame(
        {
            "status": ["ok", "ok", "ok", "duplicate"],
            "header_ts": [1000, 1030, 2350, 2350],
            "gap_before_s": [None, 30, 1320, None],
        }
    )
    gaps = capture_gaps(snapshots)
    assert list(gaps["start"]) == [1030]
    assert list(gaps["end"]) == [2350]


def test_actual_pairs_use_only_observed_arrivals_of_the_route():
    base = epoch(10)
    rows = [
        arrival("R01N", base),
        arrival("R01N", base + 600),
        arrival("R01N", base + 900, method="prediction"),
        arrival("R01N", base + 1200, route="Q"),
        arrival("R01N", base + 1200),
        arrival("R01S", base),
    ]
    pairs = pairs_for(rows)
    assert list(pairs["headway_s"]) == [600, 600]
    assert set(pairs["reason"]) == {""}
    assert set(pairs["time_bucket"]) == {"midday"}
    assert set(pairs["direction"]) == {"N"}
    assert set(pairs["day_type"]) == {"weekday"}


def test_a_pair_overlapping_a_capture_gap_is_excluded_with_a_reason():
    base = epoch(10)
    gaps = pd.DataFrame({"start": [base + 100], "end": [base + 200]})
    pairs = pairs_for(
        [arrival("R01N", base), arrival("R01N", base + 600), arrival("R01N", base + 1200)], gaps
    )
    assert list(pairs["reason"]) == ["capture_gap", ""]


def test_too_long_and_non_positive_intervals_are_excluded():
    base = epoch(10)
    pairs = pairs_for([arrival("A", base), arrival("A", base), arrival("A", base + 4 * 3600)])
    assert list(pairs["reason"]) == ["non_positive", "too_long"]


def test_pairs_outside_the_captured_window_are_excluded():
    base = epoch(10)
    pairs = pairs_for(
        [arrival("A", base), arrival("A", base + 600)], window=(base + 100, base + 900)
    )
    assert list(pairs["reason"]) == ["outside_window"]


def test_an_arrival_with_a_service_date_keeps_it_over_the_rail_day():
    base = epoch(0, 30)
    pairs = pairs_for(
        [
            arrival("A", base, service_date="2026-11-26"),
            arrival("A", base + 600, service_date="2026-11-26"),
        ]
    )
    assert set(pairs["service_date"]) == {"2026-11-26"}
    assert set(pairs["day_type"]) == {"unknown"}


def schedule_rows(stop, times, route="N"):
    return pd.DataFrame(
        {
            "service_date": DAY,
            "route_id": route,
            "stop_id": stop,
            "scheduled_arrival_ts": times,
        }
    )


def test_scheduled_pairs_use_the_same_exclusions_as_actual_pairs():
    base = epoch(10)
    gaps = pd.DataFrame({"start": [base + 100], "end": [base + 200]})
    schedule = schedule_rows("R01N", [base, base + 600, base + 1200])
    pairs = scheduled_pairs(schedule, "N", gaps, OPEN_WINDOW, DAYS)
    assert list(pairs["reason"]) == ["capture_gap", ""]
    assert set(pairs["source"]) == {"scheduled"}


def test_compare_reports_excess_wait_and_flags_small_samples():
    base = epoch(10)
    even = [base + 600 * i for i in range(MIN_SAMPLE + 2)]
    bunched = [base]
    for i in range(MIN_SAMPLE + 1):
        bunched.append(bunched[-1] + (200 if i % 2 == 0 else 1000))
    actual = pairs_for([arrival("A", ts) for ts in bunched])
    scheduled = scheduled_pairs(schedule_rows("A", even), "N", NO_GAPS, OPEN_WINDOW, DAYS)
    result = compare(pd.concat([actual, scheduled], ignore_index=True))
    assert len(result) == 1
    row = result.iloc[0]
    assert row["n_actual"] == MIN_SAMPLE + 1
    assert row["ewt_s_scheduled"] == 300
    assert row["excess_wait_s"] > 0
    assert not row["low_sample"]


def test_a_bucket_with_few_headways_is_flagged_low_sample():
    base = epoch(10)
    actual = pairs_for([arrival("A", base), arrival("A", base + 600)])
    scheduled = scheduled_pairs(
        schedule_rows("A", [base, base + 600]), "N", NO_GAPS, OPEN_WINDOW, DAYS
    )
    result = compare(pd.concat([actual, scheduled], ignore_index=True))
    assert result["low_sample"].all()


def test_platforms_where_trips_end_are_excluded():
    schedule = pd.DataFrame(
        [
            {
                "route_id": "N",
                "service_date": DAY,
                "static_trip_id": trip,
                "stop_id": stop,
                "scheduled_arrival_ts": epoch(9, minute),
            }
            for trip, stop, minute in [
                ("a", "R03N", 0),
                ("a", "R01N", 2),
                ("b", "R03N", 10),
                ("b", "R01N", 12),
            ]
        ]
    )
    ends = end_of_line(schedule, "N")
    assert ends == {"R01N"}
    pairs = scheduled_pairs(schedule, "N", NO_GAPS, OPEN_WINDOW, DAYS, ends)
    assert dict(zip(pairs["stop_id"], pairs["reason"], strict=True)) == {
        "R01N": "end_of_line",
        "R03N": "",
    }
