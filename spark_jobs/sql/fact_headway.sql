WITH actual AS (
  SELECT
    stop_id,
    lag(actual_arrival_ts) OVER (
      PARTITION BY stop_id ORDER BY actual_arrival_ts, start_date, trip_id
    ) AS start_ts,
    actual_arrival_ts AS end_ts,
    coalesce(service_date, rail_day(actual_arrival_ts)) AS service_date,
    'actual' AS source
  FROM silver_actual_arrivals
  WHERE route_id = '{ROUTE}' AND method IN ('position', 'both')
),
scheduled AS (
  SELECT
    stop_id,
    lag(scheduled_arrival_ts) OVER (
      PARTITION BY service_date, stop_id ORDER BY scheduled_arrival_ts, static_trip_id
    ) AS start_ts,
    scheduled_arrival_ts AS end_ts,
    service_date,
    'scheduled' AS source
  FROM silver_schedule_stop_times
  WHERE route_id = '{ROUTE}'
),
line_ends AS (
  SELECT stop_id
  FROM (
    SELECT
      stop_id,
      scheduled_arrival_ts = max(scheduled_arrival_ts) OVER (
        PARTITION BY service_date, static_trip_id
      ) AS is_last
    FROM silver_schedule_stop_times
    WHERE route_id = '{ROUTE}'
  )
  GROUP BY stop_id
  HAVING avg(cast(is_last AS int)) > 0.5
),
pairs AS (
  SELECT *, end_ts - start_ts AS headway_s
  FROM (SELECT * FROM actual UNION ALL SELECT * FROM scheduled)
  WHERE start_ts IS NOT NULL
)
SELECT
  '{ROUTE}' AS route_id,
  p.stop_id,
  p.start_ts,
  p.end_ts,
  p.headway_s,
  p.service_date,
  p.source,
  CASE
    WHEN e.stop_id IS NOT NULL THEN 'end_of_line'
    WHEN exists(b.gaps, g -> p.start_ts < g.gap_end AND p.end_ts > g.gap_start) THEN 'capture_gap'
    WHEN p.start_ts < b.window_start OR p.end_ts > b.window_end THEN 'outside_window'
    WHEN p.headway_s <= 0 THEN 'non_positive'
    WHEN p.headway_s > {MAX_HEADWAY_S} THEN 'too_long'
    ELSE ''
  END AS reason,
  hour(new_york(p.end_ts)) AS hour_local,
  time_bucket(p.end_ts) AS time_bucket,
  right(p.stop_id, 1) AS direction,
  coalesce(d.day_type, 'unknown') AS day_type,
  coalesce(d.is_service_change, false) AS is_service_change
FROM pairs p
CROSS JOIN capture_bounds b
LEFT JOIN dim_service_date d ON p.service_date = d.service_date
LEFT JOIN line_ends e ON p.stop_id = e.stop_id
