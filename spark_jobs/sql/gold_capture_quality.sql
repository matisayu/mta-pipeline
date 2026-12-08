WITH snapshots AS (
  SELECT
    count(*) AS snapshots_total,
    count_if(status = 'ok') AS snapshots_ok,
    count_if(status = 'duplicate') AS snapshots_duplicate,
    count_if(status = 'decode_error') AS snapshots_decode_error
  FROM silver_snapshots
),
arrivals AS (
  SELECT
    count(*) AS arrivals_total,
    count_if(method IN ('position', 'both')) AS arrivals_observed,
    count_if(method = 'prediction') AS arrivals_prediction_only,
    avg(CAST(match_kind <> 'unmatched' AS INT)) AS schedule_match_rate
  FROM silver_actual_arrivals
),
headways AS (
  SELECT
    count_if(reason = '') AS headways_valid,
    count_if(reason = 'capture_gap') AS headways_excluded_capture_gap,
    count_if(reason = 'outside_window') AS headways_excluded_outside_window,
    count_if(reason = 'too_long') AS headways_excluded_too_long
  FROM fact_headway
  WHERE source = 'actual'
),
trips AS (
  SELECT
    count_if(status = 'delivered') AS trips_delivered,
    count_if(status = 'missing') AS trips_missing,
    count_if(status = 'likely_relabelled') AS trips_likely_relabelled,
    count_if(status = 'unscheduled') AS trips_unscheduled
  FROM fact_trip_service
),
report AS (
  SELECT
    count_if(status = 'fail') AS silver_checks_failed,
    count_if(status = 'warn') AS silver_checks_warned
  FROM silver_quality_report
)
SELECT
  date_format(timestamp_seconds(window_start), "yyyy-MM-dd'T'HH:mm:ssxxx") AS window_start_utc,
  date_format(timestamp_seconds(window_end), "yyyy-MM-dd'T'HH:mm:ssxxx") AS window_end_utc,
  snapshots.*,
  least(1.0D, snapshots_ok / ((window_end - window_start) / {SNAPSHOT_INTERVAL_S} + 1)) AS coverage,
  size(gaps) AS gaps_over_threshold,
  coalesce(array_max(transform(gaps, g -> g.gap_end - g.gap_start)), 0) AS longest_gap_s,
  {GAP_S} AS gap_threshold_s,
  arrivals.*,
  headways.*,
  trips.*,
  report.*
FROM capture_bounds, snapshots, arrivals, headways, trips, report
