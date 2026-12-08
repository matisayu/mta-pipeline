SELECT
  t.service_date, t.rt_trip_id, t.route_id, t.direction, t.start_ts, t.n_observed,
  t.status, t.reason,
  hour(new_york(t.start_ts)) AS hour_local,
  time_bucket(t.start_ts) AS time_bucket,
  coalesce(d.day_type, 'unknown') AS day_type,
  coalesce(d.is_service_change, false) AS is_service_change
FROM trips_paired t
LEFT JOIN dim_service_date d ON t.service_date = d.service_date
