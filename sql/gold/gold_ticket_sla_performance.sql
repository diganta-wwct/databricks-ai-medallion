-- ============================================================================
-- gold_ticket_sla_performance — Unity Catalog materialized view definition
-- (hyrloop_prod.hyrloop_gold.gold_ticket_sla_performance).
-- The pipeline gold stage creates/refreshes this MV via CREATE OR REFRESH
-- from this exact file; it is also runnable standalone.
--
-- Business rules (identical to the PySpark implementation):
--   * only primary (non-duplicate) Silver records are counted;
--   * SLA compliance is evaluated ONLY on resolved tickets with a usable
--     sla_hours (sla_valid); unresolved tickets are NEVER counted as
--     breaches — they appear in volume/resolution metrics only;
--   * CHRONOLOGICALLY VALID RESOLUTION (canonical rule, used for resolved
--     volume and every rate): resolved_at_ts AND created_at_ts present,
--     resolved_at_ts >= created_at_ts, resolution_hours present.  Resolved-
--     before-created source anomalies are excluded from resolved volume and
--     never enter the SLA evaluated denominator;
--   * rates are guarded against divide-by-zero.
--
-- Adjust the silver table identifier to your deployment (config/envs/dev.yaml
-- or prod.yaml); the pipeline gold stage creates/refreshes this MV with
-- CREATE OR REFRESH MATERIALIZED VIEW from this exact file.
-- ============================================================================

WITH base AS (
  SELECT
    COALESCE(priority_norm, 'unknown') AS priority_bucket,
    COALESCE(category_norm,  'unknown') AS category_bucket,
    (resolved_at_ts IS NOT NULL AND created_at_ts IS NOT NULL
     AND resolved_at_ts >= created_at_ts
     AND resolution_hours IS NOT NULL) AS is_valid_resolution,
    resolution_hours,
    sla_hours_num,
    sla_valid
  FROM hyrloop_prod.hyrloop_silver.tickets_silver
  WHERE is_primary_record
),
slices AS (
  SELECT 'overall'  AS dimension, 'all'           AS dimension_value, b.* FROM base b
  UNION ALL
  SELECT 'priority' AS dimension, priority_bucket  AS dimension_value, b.* FROM base b
  UNION ALL
  SELECT 'category' AS dimension, category_bucket  AS dimension_value, b.* FROM base b
)
SELECT
  dimension,
  dimension_value,
  COUNT(*)                                                        AS ticket_volume,
  SUM(CASE WHEN is_valid_resolution THEN 1 ELSE 0 END)            AS resolved_volume,
  ROUND(AVG(resolution_hours), 4)                                 AS avg_resolution_hours,
  SUM(CASE WHEN is_valid_resolution AND sla_valid
           THEN 1 ELSE 0 END)                                     AS sla_evaluated_count,
  SUM(CASE WHEN is_valid_resolution AND sla_valid
            AND resolution_hours <= sla_hours_num
           THEN 1 ELSE 0 END)                                     AS sla_compliant_count,
  SUM(CASE WHEN is_valid_resolution AND sla_valid
            AND resolution_hours  > sla_hours_num
           THEN 1 ELSE 0 END)                                     AS sla_breach_count,
  ROUND(
    SUM(CASE WHEN is_valid_resolution AND sla_valid
             AND resolution_hours <= sla_hours_num THEN 1 ELSE 0 END)
    / NULLIF(SUM(CASE WHEN is_valid_resolution AND sla_valid
                      THEN 1 ELSE 0 END), 0), 4)                  AS sla_compliance_rate,
  ROUND(100.0 *
    SUM(CASE WHEN is_valid_resolution AND sla_valid
             AND resolution_hours  > sla_hours_num THEN 1 ELSE 0 END)
    / NULLIF(SUM(CASE WHEN is_valid_resolution AND sla_valid
                      THEN 1 ELSE 0 END), 0), 4)                  AS sla_breach_pct
FROM slices
GROUP BY dimension, dimension_value;
