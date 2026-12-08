-- ============================================================================
-- gold_vendor_performance — Unity Catalog materialized view definition
-- (hyrloop_prod.hyrloop_gold.gold_vendor_performance).
-- The pipeline gold stage creates/refreshes this MV via CREATE OR REFRESH
-- from this exact file; it is also runnable standalone.
--
-- Business rules (identical to the PySpark implementation):
--   * tickets with no assignee are reported as vendor 'unassigned'
--     (documented workload bucket, never dropped — it is NOT a vendor and
--     must be excluded from vendor rankings);
--   * CHRONOLOGICALLY VALID RESOLUTION (canonical rule, used for every
--     resolved count and rate): resolved_at_ts AND created_at_ts present,
--     resolved_at_ts >= created_at_ts, resolution_hours present.  Resolved-
--     before-created source anomalies are excluded from resolved counts and
--     rates; they remain in workload and cost metrics;
--   * total_valid_cost sums ONLY parsed, non-negative costs; missing,
--     invalid and negative costs contribute NOTHING and are reported as
--     separate counts — never treated as zero;
--   * SLA compliance is evaluated only on resolved tickets with a usable
--     sla_hours (sla_valid); unresolved tickets are never counted as
--     failures.
-- ============================================================================

WITH base AS (
  SELECT
    COALESCE(assigned_to_clean, 'unassigned') AS vendor,
    (resolved_at_ts IS NOT NULL AND created_at_ts IS NOT NULL
     AND resolved_at_ts >= created_at_ts
     AND resolution_hours IS NOT NULL) AS is_valid_resolution,
    resolution_hours,
    sla_hours_num,
    sla_valid,
    cost_usd
  FROM hyrloop_prod.hyrloop_silver.tickets_silver
  WHERE is_primary_record
)
SELECT
  vendor,
  COUNT(*)                                                        AS tickets_assigned,
  SUM(CASE WHEN is_valid_resolution THEN 1 ELSE 0 END)            AS resolved_tickets,
  ROUND(AVG(resolution_hours), 4)                                 AS avg_resolution_hours,
  ROUND(SUM(CASE WHEN cost_usd IS NOT NULL AND cost_usd >= 0
                 THEN cost_usd END), 2)                           AS total_valid_cost,
  SUM(CASE WHEN cost_usd IS NOT NULL AND cost_usd >= 0
           THEN 1 ELSE 0 END)                                     AS valid_cost_ticket_count,
  SUM(CASE WHEN cost_usd < 0 THEN 1 ELSE 0 END)                   AS negative_cost_ticket_count,
  SUM(CASE WHEN cost_usd IS NULL THEN 1 ELSE 0 END)               AS missing_or_invalid_cost_ticket_count,
  SUM(CASE WHEN is_valid_resolution AND sla_valid
           THEN 1 ELSE 0 END)                                     AS sla_evaluated_count,
  SUM(CASE WHEN is_valid_resolution AND sla_valid
            AND resolution_hours <= sla_hours_num
           THEN 1 ELSE 0 END)                                     AS sla_compliant_count,
  ROUND(SUM(CASE WHEN is_valid_resolution THEN 1 ELSE 0 END)
        / NULLIF(COUNT(*), 0), 4)                                 AS resolution_rate,
  ROUND(SUM(CASE WHEN is_valid_resolution AND sla_valid
                  AND resolution_hours <= sla_hours_num THEN 1 ELSE 0 END)
        / NULLIF(SUM(CASE WHEN is_valid_resolution AND sla_valid
                           THEN 1 ELSE 0 END), 0), 4)             AS sla_compliance_rate
FROM base
GROUP BY vendor
ORDER BY tickets_assigned DESC;
