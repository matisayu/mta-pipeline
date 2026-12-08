WITH asked AS (
  SELECT
    start_date, trip_id, stop_id, route_id,
    coalesce(service_date, rail_day(actual_arrival_ts)) AS service_date,
    actual_arrival_ts,
    horizon_min,
    actual_arrival_ts - 60 * horizon_min AS as_of_ts
  FROM silver_actual_arrivals
  LATERAL VIEW explode(array({HORIZONS})) h AS horizon_min
  WHERE route_id = '{ROUTE}' AND method IN ('position', 'both')
),
found AS (
  SELECT
    a.start_date, a.trip_id, a.stop_id, a.route_id, a.service_date, a.actual_arrival_ts,
    a.horizon_min, a.as_of_ts,
    max_by(struct(p.predicted_arrival, p.last_seen_ts), p.first_seen_ts) AS run
  FROM asked a
  JOIN silver_stop_predictions p
    ON a.start_date = p.start_date AND a.trip_id = p.trip_id AND a.stop_id = p.stop_id
    AND p.first_seen_ts <= a.as_of_ts AND p.predicted_arrival IS NOT NULL
  GROUP BY ALL
)
SELECT
  f.start_date, f.trip_id, f.stop_id, f.service_date,
  coalesce(d.day_type, 'unknown') AS day_type,
  time_bucket(f.actual_arrival_ts) AS time_bucket,
  f.route_id,
  right(f.stop_id, 1) AS direction,
  f.horizon_min,
  f.actual_arrival_ts,
  f.run.predicted_arrival AS predicted_arrival,
  f.run.predicted_arrival - f.actual_arrival_ts AS error_s,
  CASE
    WHEN exists(b.gaps, g -> f.actual_arrival_ts > g.gap_start - {NEAR_GAP_S}
      AND f.actual_arrival_ts < g.gap_end + {NEAR_GAP_S}) THEN 'near_capture_gap'
    WHEN f.actual_arrival_ts < b.window_start OR f.actual_arrival_ts > b.window_end
      THEN 'outside_window'
    ELSE ''
  END AS reason
FROM found f
CROSS JOIN capture_bounds b
LEFT JOIN dim_service_date d ON f.service_date = d.service_date
-- the run must still have been in the feed at that moment
WHERE f.as_of_ts - f.run.last_seen_ts <= {GAP_S}
