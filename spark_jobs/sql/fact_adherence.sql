WITH seen AS (
  SELECT
    start_date, trip_id, stop_id, route_id, train_id, prediction_ts, position_arrival_ts,
    position_last_stopped_ts, method, actual_arrival_ts, prediction_minus_position_s,
    observed_stop_s, static_trip_id, stop_sequence, scheduled_arrival_ts,
    scheduled_departure_ts, schedule_version, match_kind, adherence_s,
    coalesce(service_date, rail_day(actual_arrival_ts)) AS service_date,
    actual_arrival_ts AS end_ts
  FROM silver_actual_arrivals
  WHERE route_id = '{ROUTE}' AND method IN ('position', 'both')
    AND scheduled_arrival_ts IS NOT NULL
)
SELECT
  s.*,
  right(s.stop_id, 1) AS direction,
  hour(new_york(s.end_ts)) AS hour_local,
  time_bucket(s.end_ts) AS time_bucket,
  coalesce(d.day_type, 'unknown') AS day_type,
  coalesce(d.is_service_change, false) AS is_service_change,
  s.actual_arrival_ts - s.scheduled_arrival_ts AS arrival_adherence_s,
  -- the last prediction tracks the train leaving
  s.prediction_ts - s.scheduled_arrival_ts AS departure_adherence_s,
  CASE
    WHEN exists(b.gaps,
      g -> s.end_ts > g.gap_start - {NEAR_GAP_S} AND s.end_ts < g.gap_end + {NEAR_GAP_S})
      THEN 'near_capture_gap'
    WHEN s.end_ts < b.window_start OR s.end_ts > b.window_end THEN 'outside_window'
    ELSE ''
  END AS reason
FROM seen s
CROSS JOIN capture_bounds b
LEFT JOIN dim_service_date d ON s.service_date = d.service_date
