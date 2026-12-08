SELECT
  service_date, day_type, is_service_change, time_bucket, route_id, from_stop, to_stop,
  count(actual_s) AS n,
  percentile(actual_s, 0.5) AS median_actual_s,
  percentile(scheduled_s, 0.5) AS median_scheduled_s,
  percentile(actual_s, 0.9) AS p90_actual_s,
  percentile(actual_s - scheduled_s, 0.5) AS median_excess_s,
  count(actual_s) < {MIN_SAMPLE} AS low_sample
FROM fact_segment
WHERE reason = ''
GROUP BY service_date, day_type, is_service_change, time_bucket, route_id, from_stop, to_stop
