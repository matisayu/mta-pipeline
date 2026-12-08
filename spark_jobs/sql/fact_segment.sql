WITH seen AS (
  SELECT
    service_date,
    stop_id AS from_stop,
    stop_sequence,
    actual_arrival_ts AS start_ts,
    scheduled_arrival_ts,
    lead(struct(stop_id, stop_sequence, actual_arrival_ts, scheduled_arrival_ts)) OVER (
      PARTITION BY service_date, static_trip_id ORDER BY stop_sequence, start_date, trip_id
    ) AS nxt
  FROM silver_actual_arrivals
  WHERE route_id = '{ROUTE}' AND method IN ('position', 'both')
    AND scheduled_arrival_ts IS NOT NULL
),
segments AS (
  SELECT
    service_date,
    from_stop,
    nxt.stop_id AS to_stop,
    start_ts,
    nxt.actual_arrival_ts AS end_ts,
    nxt.actual_arrival_ts - start_ts AS actual_s,
    nxt.scheduled_arrival_ts - scheduled_arrival_ts AS scheduled_s
  FROM seen
  WHERE nxt.stop_sequence - stop_sequence = 1
),
checked AS (
  SELECT
    s.*,
    CASE
      WHEN exists(b.gaps,
        g -> s.start_ts > g.gap_start - {NEAR_GAP_S} AND s.start_ts < g.gap_end + {NEAR_GAP_S})
        THEN 'near_capture_gap'
      WHEN s.start_ts < b.window_start OR s.start_ts > b.window_end THEN 'outside_window'
      WHEN exists(b.gaps,
        g -> s.end_ts > g.gap_start - {NEAR_GAP_S} AND s.end_ts < g.gap_end + {NEAR_GAP_S})
        THEN 'near_capture_gap'
      WHEN s.end_ts < b.window_start OR s.end_ts > b.window_end THEN 'outside_window'
      WHEN s.actual_s <= 0 OR s.actual_s > {MAX_SEGMENT_S} THEN 'implausible'
      ELSE ''
    END AS reason
  FROM segments s
  CROSS JOIN capture_bounds b
)
SELECT
  c.service_date,
  '{ROUTE}' AS route_id,
  c.from_stop,
  c.to_stop,
  c.start_ts,
  c.end_ts,
  c.actual_s,
  c.scheduled_s,
  c.to_stop AS stop_id,
  c.reason,
  c.end_ts AS actual_arrival_ts,
  hour(new_york(c.end_ts)) AS hour_local,
  time_bucket(c.end_ts) AS time_bucket,
  right(c.to_stop, 1) AS direction,
  coalesce(d.day_type, 'unknown') AS day_type,
  coalesce(d.is_service_change, false) AS is_service_change
FROM checked c
LEFT JOIN dim_service_date d ON c.service_date = d.service_date
