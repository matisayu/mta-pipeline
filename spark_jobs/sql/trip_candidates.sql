WITH planned AS (
  SELECT
    service_date,
    static_trip_id,
    min_by(rt_trip_id, stop_sequence) AS rt_trip_id,
    min(scheduled_arrival_ts) AS first_ts,
    max(scheduled_arrival_ts) AS last_ts,
    count(stop_id) AS n_stops
  FROM silver_schedule_stop_times
  WHERE route_id = '{ROUTE}'
  GROUP BY service_date, static_trip_id
),
observed AS (
  SELECT service_date, static_trip_id, count(*) AS n_observed
  FROM silver_actual_arrivals
  WHERE route_id = '{ROUTE}' AND static_trip_id IS NOT NULL
  GROUP BY service_date, static_trip_id
),
scheduled AS (
  SELECT
    p.*,
    coalesce(o.n_observed, 0) AS n_observed,
    CASE
      WHEN exists(b.gaps, g -> p.first_ts < g.gap_end AND p.last_ts > g.gap_start)
        THEN 'capture_gap'
      WHEN p.first_ts < b.window_start OR p.last_ts > b.window_end THEN 'outside_window'
      ELSE ''
    END AS reason
  FROM planned p
  CROSS JOIN capture_bounds b
  LEFT JOIN observed o USING (service_date, static_trip_id)
),
unscheduled AS (
  SELECT
    start_date,
    trip_id,
    min(actual_arrival_ts) AS start_ts,
    count(stop_id) AS n_observed
  FROM silver_actual_arrivals
  WHERE route_id = '{ROUTE}'
  GROUP BY start_date, trip_id
  HAVING bool_and(match_kind = 'unmatched')
)
SELECT
  service_date,
  rt_trip_id,
  '{ROUTE}' AS route_id,
  nullif(regexp_extract(rt_trip_id, r'\.\.([NS])', 1), '') AS direction,
  first_ts AS start_ts,
  n_observed,
  CASE
    WHEN reason <> '' THEN 'ineligible'
    WHEN n_observed / n_stops >= {DELIVERED_SHARE} THEN 'delivered'
    ELSE 'missing'
  END AS status,
  reason,
  0 AS part,
  service_date AS key_1,
  static_trip_id AS key_2
FROM scheduled
UNION ALL
SELECT
  rail_day(start_ts),
  trip_id,
  '{ROUTE}',
  nullif(regexp_extract(trip_id, r'\.\.([NS])', 1), ''),
  start_ts,
  n_observed,
  'unscheduled',
  '',
  1,
  start_date,
  trip_id
FROM unscheduled
