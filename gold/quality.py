"""How complete and trustworthy the data behind the gold tables is, one row per window."""

from datetime import UTC, datetime

from gold.headways import POSITION_METHODS, capture_gaps
from silver.runs import GAP_S

SNAPSHOT_INTERVAL_S = 30


def capture_quality(snapshots, report, arrivals, pairs, trips) -> dict:
    ok = snapshots[snapshots["status"] == "ok"]
    start, end = int(ok["header_ts"].min()), int(ok["header_ts"].max())
    expected = (end - start) / SNAPSHOT_INTERVAL_S + 1
    gaps = capture_gaps(snapshots)
    lengths = gaps["end"] - gaps["start"]
    actual = pairs[pairs["source"] == "actual"]
    excluded = actual["reason"].value_counts()
    return {
        "window_start_utc": datetime.fromtimestamp(start, UTC).isoformat(),
        "window_end_utc": datetime.fromtimestamp(end, UTC).isoformat(),
        "snapshots_total": len(snapshots),
        "snapshots_ok": len(ok),
        "snapshots_duplicate": int((snapshots["status"] == "duplicate").sum()),
        "snapshots_decode_error": int((snapshots["status"] == "decode_error").sum()),
        "coverage": min(1.0, len(ok) / expected),
        "gaps_over_threshold": len(gaps),
        "longest_gap_s": int(lengths.max()) if len(lengths) else 0,
        "gap_threshold_s": GAP_S,
        "arrivals_total": len(arrivals),
        "arrivals_observed": int(arrivals["method"].isin(POSITION_METHODS).sum()),
        "arrivals_prediction_only": int((arrivals["method"] == "prediction").sum()),
        "schedule_match_rate": float((arrivals["match_kind"] != "unmatched").mean()),
        "headways_valid": int((actual["reason"] == "").sum()),
        "headways_excluded_capture_gap": int(excluded.get("capture_gap", 0)),
        "headways_excluded_outside_window": int(excluded.get("outside_window", 0)),
        "headways_excluded_too_long": int(excluded.get("too_long", 0)),
        "trips_delivered": int((trips["status"] == "delivered").sum()),
        "trips_missing": int((trips["status"] == "missing").sum()),
        "trips_likely_relabelled": int((trips["status"] == "likely_relabelled").sum()),
        "trips_unscheduled": int((trips["status"] == "unscheduled").sum()),
        "silver_checks_failed": int((report["status"] == "fail").sum()),
        "silver_checks_warned": int((report["status"] == "warn").sum()),
    }
