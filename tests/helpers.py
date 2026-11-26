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
    """Stands in for an Azure container client. Records uploads, refuses overwrites."""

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
