SELECT
  service_date, day_type, is_service_change, time_bucket, route_id, stop_id, direction,
  n_actual, mean_s_actual, median_s_actual, p90_s_actual,
  n_scheduled, mean_s_scheduled, median_s_scheduled, p90_s_scheduled,
  headway_ratio, low_sample
FROM headway_compare
