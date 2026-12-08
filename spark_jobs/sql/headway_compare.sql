WITH a AS (SELECT * FROM headway_stats WHERE source = 'actual'),
s AS (SELECT * FROM headway_stats WHERE source = 'scheduled')
SELECT
  service_date, day_type, is_service_change, time_bucket, route_id, stop_id, direction,
  a.n AS n_actual,
  a.mean_s AS mean_s_actual,
  a.median_s AS median_s_actual,
  a.p90_s AS p90_s_actual,
  a.ewt_s AS ewt_s_actual,
  s.n AS n_scheduled,
  s.mean_s AS mean_s_scheduled,
  s.median_s AS median_s_scheduled,
  s.p90_s AS p90_s_scheduled,
  s.ewt_s AS ewt_s_scheduled,
  a.mean_s / s.mean_s AS headway_ratio,
  a.ewt_s - s.ewt_s AS excess_wait_s,
  coalesce(a.n, 0) < {MIN_SAMPLE} OR coalesce(s.n, 0) < {MIN_SAMPLE} AS low_sample
FROM a
FULL OUTER JOIN s
  USING (service_date, day_type, is_service_change, time_bucket, route_id, stop_id, direction)
