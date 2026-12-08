SELECT
  service_date, day_type, time_bucket, route_id, direction, horizon_min,
  count(error_s) AS n,
  percentile(error_s, 0.5) AS median_error_s,
  percentile(error_s, 0.1) AS p10_error_s,
  percentile(error_s, 0.9) AS p90_error_s,
  percentile(abs(error_s), 0.5) AS median_abs_error_s,
  avg(CAST(abs(error_s) <= 60 AS INT)) AS share_within_60s,
  avg(CAST(abs(error_s) <= 120 AS INT)) AS share_within_120s,
  count(error_s) < {MIN_SAMPLE} AS low_sample
FROM fact_prediction_error
WHERE reason = ''
GROUP BY service_date, day_type, time_bucket, route_id, direction, horizon_min
