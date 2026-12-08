WITH reference AS (
  SELECT service_date, stop_id, time_bucket, avg(headway_s) AS scheduled_mean_s
  FROM fact_headway
  WHERE reason = '' AND source = 'scheduled'
  GROUP BY service_date, stop_id, time_bucket
),
flagged AS (
  SELECT
    f.*,
    r.scheduled_mean_s,
    f.headway_s > {GAP_MULTIPLE} * r.scheduled_mean_s AS big_gap,
    f.headway_s < {BUNCH_MULTIPLE} * r.scheduled_mean_s AS bunched
  FROM fact_headway f
  JOIN reference r USING (service_date, stop_id, time_bucket)
  WHERE f.reason = '' AND f.source = 'actual'
)
SELECT
  service_date, day_type, is_service_change, time_bucket, route_id, stop_id, direction,
  count(headway_s) AS n,
  count_if(big_gap) AS big_gaps,
  count_if(bunched) AS bunched,
  avg(scheduled_mean_s) AS scheduled_mean_s,
  count_if(big_gap) / count(headway_s) AS share_big_gaps,
  count_if(bunched) / count(headway_s) AS share_bunched,
  count(headway_s) < {MIN_SAMPLE} AS low_sample
FROM flagged
GROUP BY service_date, day_type, is_service_change, time_bucket, route_id, stop_id, direction
