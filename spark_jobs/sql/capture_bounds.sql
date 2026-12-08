SELECT
  coalesce(
    collect_list(CASE WHEN gap_before_s > {GAP_S}
      THEN struct(header_ts - gap_before_s AS gap_start, header_ts AS gap_end) END),
    array()
  ) AS gaps,
  min(header_ts) AS window_start,
  max(header_ts) AS window_end
FROM silver_snapshots
WHERE status = 'ok'
