from pathlib import Path

from silver.decode import decode_snapshot
from silver.runs import RunBuilder

FIXTURES = Path(__file__).parent / "fixtures"


def row(trip="t1", stop="s1", arrival=100, departure=100, actual_track=None):
    return {
        "start_date": "2026-11-27",
        "trip_id": trip,
        "stop_id": stop,
        "route_id": "N",
        "direction": "N",
        "train_id": "1N 0001 A/B",
        "is_assigned": True,
        "predicted_arrival": arrival,
        "predicted_departure": departure,
        "scheduled_track": None,
        "actual_track": actual_track,
    }


def test_unchanged_predictions_form_one_run():
    builder = RunBuilder()
    for ts in (1000, 1030, 1060):
        builder.add(ts, [row()])
    (run,) = builder.finish()
    assert (run["first_seen_ts"], run["last_seen_ts"], run["snapshot_count"]) == (1000, 1060, 3)
    assert run["end_reason"] == "open"


def test_a_changed_prediction_starts_a_new_run():
    builder = RunBuilder()
    builder.add(1000, [row(arrival=100)])
    builder.add(1030, [row(arrival=100)])
    builder.add(1060, [row(arrival=130)])
    first, second = builder.finish()
    assert (first["last_seen_ts"], first["end_reason"]) == (1030, "changed")
    assert (second["first_seen_ts"], second["predicted_arrival"]) == (1060, 130)


def test_a_stop_leaving_the_feed_closes_its_run():
    builder = RunBuilder()
    builder.add(1000, [row(stop="s1"), row(stop="s2")])
    builder.add(1030, [row(stop="s2")])
    runs = {r["stop_id"]: r for r in builder.finish()}
    assert (runs["s1"]["end_reason"], runs["s1"]["last_seen_ts"]) == ("left_feed", 1000)
    assert runs["s2"]["end_reason"] == "open"


def test_a_stop_missing_after_a_gap_is_not_treated_as_passed():
    builder = RunBuilder()
    builder.add(1000, [row()])
    builder.add(1300, [])
    (run,) = builder.finish()
    assert run["end_reason"] == "after_gap"


def test_values_unchanged_across_a_gap_continue_the_same_run():
    builder = RunBuilder()
    builder.add(1000, [row()])
    builder.add(1300, [row()])
    (run,) = builder.finish()
    assert run["snapshot_count"] == 2


def test_duplicate_and_out_of_order_snapshots_are_ignored():
    builder = RunBuilder()
    assert builder.add(1000, [row()])
    assert not builder.add(1000, [row(arrival=999)])
    assert not builder.add(990, [row(arrival=999)])
    (run,) = builder.finish()
    assert (run["predicted_arrival"], run["snapshot_count"]) == (100, 1)


def test_track_updates_without_starting_a_new_run():
    builder = RunBuilder()
    builder.add(1000, [row(actual_track=None)])
    builder.add(1030, [row(actual_track="A1")])
    (run,) = builder.finish()
    assert run["actual_track"] == "A1"


def test_trips_are_tracked_independently():
    builder = RunBuilder()
    builder.add(1000, [row(trip="a", arrival=100), row(trip="b", arrival=200)])
    builder.add(1030, [row(trip="a", arrival=100), row(trip="b", arrival=230)])
    runs = builder.finish()
    assert len(runs) == 3


def test_every_prediction_belongs_to_exactly_one_run_on_real_snapshots():
    a = decode_snapshot((FIXTURES / "snapshot_a.pb").read_bytes())
    b = decode_snapshot((FIXTURES / "snapshot_b.pb").read_bytes())
    builder = RunBuilder()
    builder.add(a.header_ts, a.predictions)
    builder.add(b.header_ts, b.predictions)
    runs = builder.finish()
    assert sum(r["snapshot_count"] for r in runs) == len(a.predictions) + len(b.predictions)
    assert len(runs) < len(a.predictions) + len(b.predictions)
