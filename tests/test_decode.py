import re
from pathlib import Path

from google.transit import gtfs_realtime_pb2 as gtfs

from ingest import nyct_subway_pb2 as nyct
from silver.decode import decode_snapshot, iso_date

FIXTURES = Path(__file__).parent / "fixtures"


def make_snapshot(direction=None, assigned=None, extension=True) -> bytes:
    message = gtfs.FeedMessage()
    message.header.gtfs_realtime_version = "2.0"
    message.header.timestamp = 1000
    entity = message.entity.add()
    entity.id = "1"
    update = entity.trip_update
    update.trip.trip_id = "000100_N..N20R"
    update.trip.route_id = "N"
    update.trip.start_date = "20261127"
    if extension:
        ext = update.trip.Extensions[nyct.nyct_trip_descriptor]
        ext.train_id = "1N 0001 A/B"
        if direction is not None:
            ext.direction = direction
        if assigned is not None:
            ext.is_assigned = assigned
    stop = update.stop_time_update.add()
    stop.stop_id = "N01N"
    stop.arrival.time = 1100
    stop.departure.time = 1130
    stop.Extensions[nyct.nyct_stop_time_update].actual_track = "A1"
    last = update.stop_time_update.add()
    last.stop_id = "N02N"
    last.departure.time = 1200
    vehicle = message.entity.add()
    vehicle.id = "2"
    vehicle.vehicle.trip.trip_id = "000100_N..N20R"
    vehicle.vehicle.trip.route_id = "N"
    vehicle.vehicle.trip.start_date = "20261127"
    vehicle.vehicle.stop_id = "N01N"
    vehicle.vehicle.current_status = gtfs.VehiclePosition.STOPPED_AT
    vehicle.vehicle.timestamp = 1090
    return message.SerializeToString()


def test_iso_date():
    assert iso_date("20261127") == "2026-11-27"
    assert iso_date("") is None


def test_decodes_times_tracks_and_trip_fields():
    snapshot = decode_snapshot(
        make_snapshot(direction=nyct.NyctTripDescriptor.SOUTH, assigned=True)
    )
    assert snapshot.header_ts == 1000
    first = snapshot.predictions[0]
    assert first["start_date"] == "2026-11-27"
    assert first["trip_id"] == "000100_N..N20R"
    assert first["stop_id"] == "N01N"
    assert first["predicted_arrival"] == 1100
    assert first["predicted_departure"] == 1130
    assert first["actual_track"] == "A1"
    assert first["scheduled_track"] is None
    assert first["train_id"] == "1N 0001 A/B"
    assert first["direction"] == "S"
    assert first["is_assigned"] is True


def test_missing_direction_means_north():
    assert decode_snapshot(make_snapshot()).predictions[0]["direction"] == "N"


def test_missing_is_assigned_means_false():
    assert decode_snapshot(make_snapshot()).predictions[0]["is_assigned"] is False


def test_trip_without_the_extension_has_no_direction_or_train_id():
    row = decode_snapshot(make_snapshot(extension=False)).predictions[0]
    assert row["direction"] is None
    assert row["train_id"] is None
    assert row["is_assigned"] is None


def test_stop_without_an_arrival_keeps_the_departure():
    last = decode_snapshot(make_snapshot()).predictions[1]
    assert last["predicted_arrival"] is None
    assert last["predicted_departure"] == 1200


def test_vehicle_row():
    vehicle = decode_snapshot(make_snapshot()).vehicles[0]
    assert vehicle == {
        "start_date": "2026-11-27",
        "trip_id": "000100_N..N20R",
        "route_id": "N",
        "stop_id": "N01N",
        "status": "STOPPED_AT",
        "vehicle_ts": 1090,
    }


def real(name: str):
    return decode_snapshot((FIXTURES / name).read_bytes())


def test_real_snapshots_are_30_seconds_apart():
    assert real("snapshot_b.pb").header_ts - real("snapshot_a.pb").header_ts == 30


def test_real_snapshot_direction_matches_the_trip_id():
    predictions = real("snapshot_a.pb").predictions
    assert predictions
    for row in predictions:
        letter = re.search(r"\.\.([NS])", row["trip_id"]).group(1)
        assert row["direction"] == letter


def test_real_snapshot_rows_are_complete():
    snapshot = real("snapshot_a.pb")
    assert {row["route_id"] for row in snapshot.predictions} <= {"N", "Q", "R", "W"}
    assert all(row["train_id"] for row in snapshot.predictions)
    assert all(row["stop_id"] for row in snapshot.predictions)
    assert snapshot.vehicles
    assert {v["status"] for v in snapshot.vehicles} <= {
        "STOPPED_AT",
        "IN_TRANSIT_TO",
        "INCOMING_AT",
    }
