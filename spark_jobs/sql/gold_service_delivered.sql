WITH counts AS (
  SELECT
    service_date, day_type, is_service_change, route_id, direction, time_bucket, hour_local,
    count_if(status = 'delivered') AS delivered,
    count_if(status = 'likely_relabelled') AS likely_relabelled,
    count_if(status = 'missing') AS missing,
    count_if(status = 'ineligible') AS ineligible,
    count_if(status = 'unscheduled') AS unscheduled,
    count_if(status = 'relabelled_live') AS relabelled_live
  FROM fact_trip_service
  GROUP BY service_date, day_type, is_service_change, route_id, direction, time_bucket, hour_local
)
SELECT
  *,
  delivered + likely_relabelled + missing AS scheduled_trips,
  delivered / nullif(delivered + likely_relabelled + missing, 0) AS delivered_ratio,
  (delivered + likely_relabelled) / nullif(delivered + likely_relabelled + missing, 0)
    AS delivered_ratio_incl_relabelled
FROM counts
