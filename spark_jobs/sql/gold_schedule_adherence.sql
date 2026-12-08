SELECT
  service_date, day_type, is_service_change, time_bucket, route_id, stop_id, direction,
  count(*) AS n,
  percentile(arrival_adherence_s, 0.5) AS median_arrival_s,
  percentile(arrival_adherence_s, 0.1) AS p10_arrival_s,
  percentile(arrival_adherence_s, 0.9) AS p90_arrival_s,
  avg(CAST(arrival_adherence_s < {EARLY_S} AS INT)) AS share_early_arrival,
  avg(CAST(arrival_adherence_s BETWEEN {EARLY_S} AND {LATE_S} AS INT)) AS share_on_time_arrival,
  avg(CAST(arrival_adherence_s > {LATE_S} AS INT)) AS share_late_arrival,
  count(departure_adherence_s) AS n_departure,
  percentile(departure_adherence_s, 0.5) AS median_departure_s,
  avg(CAST(departure_adherence_s BETWEEN {EARLY_S} AND {LATE_S} AS INT)) AS share_on_time_departure,
  count(*) < {MIN_SAMPLE} AS low_sample
FROM fact_adherence
WHERE reason = ''
GROUP BY service_date, day_type, is_service_change, time_bucket, route_id, stop_id, direction
