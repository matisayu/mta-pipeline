SELECT
  service_date, day_type, is_service_change, time_bucket, route_id, stop_id, direction,
  n_actual, ewt_s_actual, n_scheduled, ewt_s_scheduled, excess_wait_s, low_sample
FROM headway_compare
