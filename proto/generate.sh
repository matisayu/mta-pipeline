#!/usr/bin/env bash
# Regenerate ingest/nyct_subway_pb2.py from proto/nyct-subway.proto.
# Old protoc (25) on purpose: its output loads on protobuf runtimes from 4.25 up.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
WORK="$(mktemp -d)"
trap 'rm -rf "$WORK"' EXIT

python3 -m venv "$WORK/venv"
"$WORK/venv/bin/pip" install -q grpcio-tools==1.62.3
curl -sSL -o "$WORK/gtfs-realtime.proto" \
  https://raw.githubusercontent.com/google/transit/master/gtfs-realtime/proto/gtfs-realtime.proto
cp "$ROOT/proto/nyct-subway.proto" "$WORK/"

mkdir "$WORK/out"
(cd "$WORK" && ./venv/bin/python -m grpc_tools.protoc -I. --python_out=out nyct-subway.proto 2>/dev/null)

# the bindings package exposes gtfs-realtime under google.transit
sed 's/^import gtfs_realtime_pb2 as gtfs__realtime__pb2$/from google.transit import gtfs_realtime_pb2 as gtfs__realtime__pb2/' \
  "$WORK/out/nyct_subway_pb2.py" > "$ROOT/ingest/nyct_subway_pb2.py"
echo "wrote ingest/nyct_subway_pb2.py"
