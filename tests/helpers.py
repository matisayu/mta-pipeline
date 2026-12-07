from google.transit import gtfs_realtime_pb2


def make_feed(timestamp: int = 1_700_000_000, entities: int = 2) -> bytes:
    message = gtfs_realtime_pb2.FeedMessage()
    message.header.gtfs_realtime_version = "2.0"
    message.header.timestamp = timestamp
    for i in range(entities):
        entity = message.entity.add()
        entity.id = str(i)
    return message.SerializeToString()


class FakeContainer:
    """In-memory stand-in for an Azure container client."""

    def __init__(self):
        self.blobs = {}

    def upload_blob(self, name, data, overwrite, metadata, content_settings):
        from azure.core.exceptions import ResourceExistsError

        if name in self.blobs and not overwrite:
            raise ResourceExistsError("exists")
        self.blobs[name] = {"data": data, "metadata": metadata}

    def list_blobs(self, name_starts_with=None):
        from types import SimpleNamespace

        prefix = name_starts_with or ""
        return [SimpleNamespace(name=name) for name in self.blobs if name.startswith(prefix)]


def make_stop_feed(timestamp: int, trips: list[tuple[str, str, int]]) -> bytes:
    """A feed with one prediction and one vehicle per (trip id, stop id, arrival)."""
    message = gtfs_realtime_pb2.FeedMessage()
    message.header.gtfs_realtime_version = "2.0"
    message.header.timestamp = timestamp
    for i, (trip_id, stop_id, arrival) in enumerate(trips):
        update = message.entity.add(id=f"u{i}").trip_update
        update.trip.trip_id, update.trip.route_id = trip_id, "N"
        update.trip.start_date = "20261201"
        stop = update.stop_time_update.add(stop_id=stop_id)
        stop.arrival.time = arrival
        vehicle = message.entity.add(id=f"v{i}").vehicle
        vehicle.trip.CopyFrom(update.trip)
        vehicle.stop_id, vehicle.current_status = stop_id, 1
    return message.SerializeToString()
