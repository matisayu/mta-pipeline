def test_gtfs_bindings_import():
    from google.transit import gtfs_realtime_pb2

    assert gtfs_realtime_pb2.FeedMessage is not None
