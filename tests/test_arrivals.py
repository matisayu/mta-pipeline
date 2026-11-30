import pandas as pd

from silver.arrivals import infer_arrivals, position_signal, prediction_signal, summarize


def prediction_run(trip, stop, arrival, first, last, end, departure=None):
    return {
        "start_date": "2026-11-27",
        "trip_id": trip,
        "stop_id": stop,
        "route_id": "N",
        "direction": None,
        "train_id": "1N 0001 A/B",
        "predicted_arrival": arrival,
        "predicted_departure": departure,
        "first_seen_ts": first,
        "last_seen_ts": last,
        "end_reason": end,
    }


def vehicle_run(trip, stop, status, first, vehicle_ts, last=None):
    return {
        "start_date": "2026-11-27",
        "trip_id": trip,
        "stop_id": stop,
        "route_id": "N",
        "status": status,
        "first_seen_ts": first,
        "last_seen_ts": first if last is None else last,
        "vehicle_ts": vehicle_ts,
    }


def frame(rows):
    return pd.DataFrame(rows)


def test_prediction_counts_when_the_stop_left_after_its_predicted_time():
    runs = frame([prediction_run("t..N", "a", 100, 70, 130, "left_feed")])
    result = prediction_signal(runs)
    assert list(result["prediction_ts"]) == [100]


def test_the_last_run_is_the_one_used():
    runs = frame(
        [
            prediction_run("t..N", "a", 90, 0, 60, "changed"),
            prediction_run("t..N", "a", 100, 90, 130, "left_feed"),
        ]
    )
    assert list(prediction_signal(runs)["prediction_ts"]) == [100]


def test_stops_still_open_or_after_a_gap_are_not_arrivals():
    runs = frame(
        [
            prediction_run("t..N", "open", 100, 70, 130, "open"),
            prediction_run("t..N", "gap", 100, 70, 130, "after_gap"),
        ]
    )
    assert prediction_signal(runs).empty


def test_a_stop_that_left_before_its_predicted_time_is_not_an_arrival():
    runs = frame([prediction_run("t..N", "a", 500, 70, 130, "left_feed")])
    assert prediction_signal(runs).empty


def test_departure_is_used_when_there_is_no_arrival():
    runs = frame([prediction_run("t..N", "last", None, 70, 130, "left_feed", departure=120)])
    assert list(prediction_signal(runs)["prediction_ts"]) == [120]


def test_position_uses_the_first_stopped_observation():
    runs = frame(
        [
            vehicle_run("t..N", "a", "IN_TRANSIT_TO", 40, 38),
            vehicle_run("t..N", "a", "STOPPED_AT", 100, 98),
            vehicle_run("t..N", "a", "STOPPED_AT", 160, 158),
        ]
    )
    assert list(position_signal(runs)["position_arrival_ts"]) == [98]


def test_position_keeps_when_the_stop_period_ended():
    runs = frame(
        [
            vehicle_run("t..N", "a", "STOPPED_AT", 100, 98, last=190),
            vehicle_run("t..N", "a", "IN_TRANSIT_TO", 220, 218),
        ]
    )
    result = position_signal(runs)
    assert list(result["position_last_stopped_ts"]) == [190]


def test_methods_and_prediction_minus_position():
    predictions = frame(
        [
            prediction_run("t..N", "both", 100, 70, 130, "left_feed"),
            prediction_run("t..N", "pred", 200, 170, 230, "left_feed"),
        ]
    )
    vehicles = frame(
        [
            vehicle_run("t..N", "both", "STOPPED_AT", 100, 98),
            vehicle_run("t..N", "pos", "STOPPED_AT", 300, 297),
        ]
    )
    arrivals = infer_arrivals(predictions, vehicles).set_index("stop_id")
    assert arrivals.loc["both", "method"] == "both"
    assert arrivals.loc["both", "actual_arrival_ts"] == 98
    assert arrivals.loc["both", "prediction_minus_position_s"] == 2
    assert arrivals.loc["pred", "method"] == "prediction"
    assert arrivals.loc["pred", "actual_arrival_ts"] == 200
    assert arrivals.loc["pos", "method"] == "position"
    assert arrivals.loc["pos", "actual_arrival_ts"] == 297
    assert arrivals.loc["pos", "route_id"] == "N"


def test_direction_falls_back_to_the_trip_id():
    predictions = frame([prediction_run("000100_N..S20R", "a", 100, 70, 130, "left_feed")])
    vehicles = frame([vehicle_run("000100_N..S20R", "a", "STOPPED_AT", 100, 98)])
    assert infer_arrivals(predictions, vehicles).loc[0, "direction"] == "S"


def test_observed_stop_time_comes_from_the_stopped_period():
    predictions = frame([prediction_run("t..N", "a", 160, 70, 175, "left_feed")])
    vehicles = frame([vehicle_run("t..N", "a", "STOPPED_AT", 100, 98, last=190)])
    arrivals = infer_arrivals(predictions, vehicles)
    assert arrivals.loc[0, "observed_stop_s"] == 92
    assert arrivals.loc[0, "prediction_minus_position_s"] == 62


def test_summary_reports_both_signals():
    predictions = frame([prediction_run("t..N", "a", 100, 70, 130, "left_feed")])
    vehicles = frame([vehicle_run("t..N", "a", "STOPPED_AT", 100, 98)])
    summary = summarize(infer_arrivals(predictions, vehicles))
    assert summary["by_method"] == {"both": 1}
    assert summary["prediction_minus_position_s"][0.5] == 2.0
