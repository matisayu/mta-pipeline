"""Decode a raw NQRW snapshot, including the MTA extension fields, into plain rows."""

from typing import NamedTuple

from google.transit import gtfs_realtime_pb2 as gtfs

from ingest import nyct_subway_pb2 as nyct

DIRECTIONS = {
    nyct.NyctTripDescriptor.NORTH: "N",
    nyct.NyctTripDescriptor.EAST: "E",
    nyct.NyctTripDescriptor.SOUTH: "S",
    nyct.NyctTripDescriptor.WEST: "W",
}


class Snapshot(NamedTuple):
    header_ts: int
    predictions: list[dict]
    vehicles: list[dict]


def iso_date(yyyymmdd: str) -> str | None:
    if len(yyyymmdd) != 8:
        return None
    return f"{yyyymmdd[:4]}-{yyyymmdd[4:6]}-{yyyymmdd[6:]}"


def trip_fields(trip) -> dict:
    row = {
        "start_date": iso_date(trip.start_date),
        "trip_id": trip.trip_id,
        "route_id": trip.route_id,
        "direction": None,
        "train_id": None,
        "is_assigned": None,
    }
    if trip.HasExtension(nyct.nyct_trip_descriptor):
        ext = trip.Extensions[nyct.nyct_trip_descriptor]
        # the feed omits default values: no direction means NORTH, no is_assigned means false
        row["direction"] = DIRECTIONS[ext.direction]
        row["train_id"] = ext.train_id or None
        row["is_assigned"] = ext.is_assigned
    return row


def event_time(stop, field: str) -> int | None:
    if not stop.HasField(field):
        return None
    event = getattr(stop, field)
    return event.time if event.HasField("time") else None


def decode_snapshot(payload: bytes) -> Snapshot:
    message = gtfs.FeedMessage()
    message.ParseFromString(payload)
    predictions, vehicles = [], []
    for entity in message.entity:
        if entity.HasField("trip_update"):
            update = entity.trip_update
            trip = trip_fields(update.trip)
            for stop in update.stop_time_update:
                ext = stop.Extensions[nyct.nyct_stop_time_update]
                predictions.append(
                    {
                        **trip,
                        "stop_id": stop.stop_id,
                        "predicted_arrival": event_time(stop, "arrival"),
                        "predicted_departure": event_time(stop, "departure"),
                        "scheduled_track": ext.scheduled_track or None,
                        "actual_track": ext.actual_track or None,
                    }
                )
        if entity.HasField("vehicle"):
            vehicle = entity.vehicle
            trip = trip_fields(vehicle.trip)
            vehicles.append(
                {
                    "start_date": trip["start_date"],
                    "trip_id": trip["trip_id"],
                    "route_id": trip["route_id"],
                    "stop_id": vehicle.stop_id or None,
                    "status": gtfs.VehiclePosition.VehicleStopStatus.Name(vehicle.current_status),
                    "vehicle_ts": vehicle.timestamp if vehicle.HasField("timestamp") else None,
                }
            )
    return Snapshot(int(message.header.timestamp), predictions, vehicles)
