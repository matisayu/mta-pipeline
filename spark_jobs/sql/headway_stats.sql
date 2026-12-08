SELECT
  service_date, day_type, is_service_change, time_bucket, route_id, stop_id, direction, source,
  count(headway_s) AS n,
  avg(headway_s) AS mean_s,
  percentile(headway_s, 0.5) AS median_s,
  percentile(headway_s, 0.9) AS p90_s,
  sum(headway_s * headway_s) / (2 * sum(headway_s)) AS ewt_s
FROM fact_headway
WHERE reason = ''
GROUP BY ALL
