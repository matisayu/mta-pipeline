"""Collapse per-snapshot predictions into runs of identical values."""

GAP_S = 45

KEY = ("start_date", "trip_id", "stop_id")
VALUES = ("predicted_arrival", "predicted_departure")
LATEST = ("scheduled_track", "actual_track")
CARRIED = ("route_id", "direction", "train_id", "is_assigned")


class RunBuilder:
    """Feed snapshots in time order. A run ends on a value change or when the stop leaves."""

    def __init__(self, gap_s: int = GAP_S):
        self.gap_s = gap_s
        self.prev_ts = None
        self.open = {}
        self.done = []

    def add(self, header_ts: int, predictions: list[dict]) -> bool:
        """Returns False for a duplicate or out-of-order snapshot, which is ignored."""
        if self.prev_ts is not None and header_ts <= self.prev_ts:
            return False
        gap = self.prev_ts is not None and header_ts - self.prev_ts > self.gap_s
        seen = set()
        for row in predictions:
            key = tuple(row[k] for k in KEY)
            seen.add(key)
            current = self.open.get(key)
            if current and all(current[v] == row[v] for v in VALUES):
                current["last_seen_ts"] = header_ts
                current["snapshot_count"] += 1
                for field in LATEST:
                    current[field] = row[field]
                continue
            if current:
                self._close(key, "changed")
            self.open[key] = {
                **{k: row[k] for k in KEY + VALUES + LATEST + CARRIED},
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
        return self.done

    def _close(self, key, reason: str) -> None:
        run = self.open.pop(key)
        run["end_reason"] = reason
        self.done.append(run)
