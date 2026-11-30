"""Collapse per-snapshot rows into runs of identical values."""

GAP_S = 45

PREDICTION_KEY = ("start_date", "trip_id", "stop_id")
PREDICTION_VALUES = ("predicted_arrival", "predicted_departure")
PREDICTION_LATEST = ("scheduled_track", "actual_track")
PREDICTION_CARRIED = ("route_id", "direction", "train_id", "is_assigned")

VEHICLE_KEY = ("start_date", "trip_id")
VEHICLE_VALUES = ("stop_id", "status")
VEHICLE_CARRIED = ("route_id", "vehicle_ts")


class RunBuilder:
    """Feed snapshots in time order. Latest fields follow new rows, carried ones keep the first."""

    def __init__(
        self,
        key=PREDICTION_KEY,
        values=PREDICTION_VALUES,
        latest=PREDICTION_LATEST,
        carried=PREDICTION_CARRIED,
        gap_s: int = GAP_S,
    ):
        self.key, self.values, self.latest, self.carried = key, values, latest, carried
        self.gap_s = gap_s
        self.prev_ts = None
        self.open = {}
        self.done = []

    def add(self, header_ts: int, rows: list[dict]) -> bool:
        """Returns False for a duplicate or out-of-order snapshot, which is ignored."""
        if self.prev_ts is not None and header_ts <= self.prev_ts:
            return False
        gap = self.prev_ts is not None and header_ts - self.prev_ts > self.gap_s
        seen = set()
        for row in rows:
            key = tuple(row[k] for k in self.key)
            seen.add(key)
            current = self.open.get(key)
            if current and all(current[v] == row[v] for v in self.values):
                current["last_seen_ts"] = header_ts
                current["snapshot_count"] += 1
                for field in self.latest:
                    current[field] = row[field]
                continue
            if current:
                self._close(key, "changed")
            fields = self.key + self.values + self.latest + self.carried
            self.open[key] = {
                **{k: row[k] for k in fields},
                "first_seen_ts": header_ts,
                "last_seen_ts": header_ts,
                "snapshot_count": 1,
            }
        for key in [k for k in self.open if k not in seen]:
            self._close(key, "after_gap" if gap else "left_feed")
        self.prev_ts = header_ts
        return True

    def finish(self) -> list[dict]:
        for key in list(self.open):
            self._close(key, "open")
        return self.drain()

    def drain(self) -> list[dict]:
        """Hand over finished runs and forget them, so memory stays flat on long inputs."""
        done, self.done = self.done, []
        return done

    def _close(self, key, reason: str) -> None:
        run = self.open.pop(key)
        run["end_reason"] = reason
        self.done.append(run)


def vehicle_runs() -> RunBuilder:
    return RunBuilder(VEHICLE_KEY, VEHICLE_VALUES, (), VEHICLE_CARRIED)
