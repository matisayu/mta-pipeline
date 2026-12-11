import pandas as pd

from gold.run_gold import build as pandas_gold
from tests.test_gold_tables import BASE, DAY
from tests.test_spark_silver import spark  # noqa: F401

from spark_jobs.compare_gold import compare  # isort: skip

STOPS = ["R01N", "R03N", "R04N"]


def schedule_rows():
    rows = []
    for trip in range(14):
        for seq, stop in enumerate(STOPS, start=1):
            at = BASE + 600 * trip + 120 * seq
            rows.append(
                {
                    "service_date": DAY,
                    "rt_trip_id": f"{trip:06d}_N..N20R",
                    "static_trip_id": f"T{trip:02d}",
                    "route_id": "N",
                    "stop_id": stop,
                    "stop_sequence": seq,
                    "scheduled_arrival_ts": at,
                    "scheduled_departure_ts": at,
                    "schedule_version": "v1",
                }
            )
    return pd.DataFrame(rows)


def arrival_rows(schedule):
    rows = []
    for item in schedule.to_dict("records"):
        trip = int(item["static_trip_id"][1:])
        if trip == 4:  # never ran
            continue
        relabelled = trip == 6
        actual = item["scheduled_arrival_ts"] + 40 * (trip % 5) + 7 * item["stop_sequence"]
        rows.append(
            {
                "start_date": "20261127",
                "trip_id": "999999_N..N20R" if relabelled else item["rt_trip_id"],
                "stop_id": item["stop_id"],
                "route_id": "N",
                "direction": "N",
                "train_id": "x",
                "prediction_ts": None if trip == 2 else actual + 45,
                "position_arrival_ts": actual,
                "position_last_stopped_ts": actual + 30,
                "method": "prediction" if trip == 8 else "both",
                "actual_arrival_ts": actual,
                "prediction_minus_position_s": 45,
                "observed_stop_s": 30,
                "static_trip_id": None if relabelled else item["static_trip_id"],
                "service_date": None if relabelled else DAY,
                "stop_sequence": None if relabelled else item["stop_sequence"],
                "scheduled_arrival_ts": None if relabelled else item["scheduled_arrival_ts"],
                "scheduled_departure_ts": None if relabelled else item["scheduled_arrival_ts"],
                "schedule_version": None if relabelled else "v1",
                "match_kind": "unmatched" if relabelled else "same_day",
                "adherence_s": None if relabelled else actual - item["scheduled_arrival_ts"],
            }
        )
    return pd.DataFrame(rows)


def prediction_rows(arrivals):
    rows = []
    for item in arrivals.to_dict("records"):
        actual = item["actual_arrival_ts"]
        for start, end, error in [(-1900, -700, 200), (-670, -200, 90), (-170, -100, 20)]:
            rows.append(
                {
                    "start_date": item["start_date"],
                    "trip_id": item["trip_id"],
                    "stop_id": item["stop_id"],
                    "route_id": "N",
                    "predicted_arrival": actual + error,
                    "first_seen_ts": actual + start,
                    "last_seen_ts": actual + end,
                }
            )
    return pd.DataFrame(rows)


def write_silver(directory):
    schedule = schedule_rows()
    # one 400 second capture gap
    times = [BASE + 30 * i for i in range(300) if not 100 < i < 114]
    snapshots = pd.DataFrame({"header_ts": times, "status": "ok"})
    snapshots["gap_before_s"] = snapshots["header_ts"].diff().astype("Int64")
    tables_arrivals = arrival_rows(schedule)
    tables = {
        "silver_actual_arrivals": tables_arrivals,
        "silver_schedule_stop_times": schedule,
        "silver_snapshots": snapshots,
        "silver_stop_predictions": prediction_rows(tables_arrivals),
        "silver_quality_report": pd.DataFrame({"check": ["a"], "status": ["warn"]}),
        "dim_stops": pd.DataFrame(
            {
                "stop_id": ["R01", *STOPS],
                "stop_name": "Station",
                "stop_lat": 40.0,
                "stop_lon": -73.0,
                "parent_station": ["", "R01", "R03", "R04"],
            }
        ),
        "dim_service_date": pd.DataFrame(
            [{"service_date": DAY, "day_type": "weekday", "is_service_change": False}]
        ),
    }
    for name, frame in tables.items():
        (directory / name).mkdir(parents=True)
        frame.to_parquet(directory / name / "part-0000.parquet", index=False)


def test_spark_gold_matches_the_pandas_gold(spark, tmp_path):  # noqa: F811
    silver, expected = tmp_path / "silver", tmp_path / "gold"
    write_silver(silver)
    outcome = pandas_gold(silver, expected)
    statuses = set(outcome["trips"]["status"])
    assert {"delivered", "ineligible", "likely_relabelled", "missing"} <= statuses

    problems = compare(spark, silver, expected, tmp_path)
    assert {name: p for name, p in problems.items() if p} == {}
