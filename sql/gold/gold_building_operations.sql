-- ============================================================================
-- gold_building_operations — Unity Catalog materialized view definition
-- (hyrloop_prod.hyrloop_gold.gold_building_operations).
-- The pipeline gold stage creates/refreshes this MV via CREATE OR REFRESH
-- from this exact file; it is also runnable standalone.
--
-- Business rules (identical to the PySpark implementation):
--   * placeholder/missing buildings are excluded (flagged in Silver as
--     placeholder_building — they cannot be attributed to a location);
--   * CHRONOLOGICALLY VALID RESOLUTION (canonical rule): resolved_at_ts AND
--     created_at_ts present, resolved_at_ts >= created_at_ts,
--     resolution_hours present — resolved volume counts only these; the
--     underlying Silver records (incl. invalid chronology) are never
--     dropped and still count in ticket volume;
--   * open backlog = tickets whose canonical status is open-like
--     (open / in progress / escalated / pending vendor);
--   * recurring categories = top-3 canonical category families by volume;
--   * operational hotspot = ticket volume at or above the 80th percentile
--     of buildings (relative threshold, no hardcoded absolutes).
-- ============================================================================

WITH base AS (
  SELECT
    building_clean,
    COALESCE(category_norm, 'unknown') AS category_bucket,
    status_norm,
    (resolved_at_ts IS NOT NULL AND created_at_ts IS NOT NULL
     AND resolved_at_ts >= created_at_ts
     AND resolution_hours IS NOT NULL) AS is_valid_resolution,
    resolution_hours
  FROM hyrloop_prod.hyrloop_silver.tickets_silver
  WHERE is_primary_record
    AND building_clean IS NOT NULL
),
volume AS (
  SELECT
    building_clean AS building,
    COUNT(*)                                                        AS ticket_volume,
    SUM(CASE WHEN is_valid_resolution THEN 1 ELSE 0 END)            AS resolved_volume,
    ROUND(AVG(resolution_hours), 4)                                 AS avg_resolution_hours,
    SUM(CASE WHEN status_norm IN ('open','in progress','escalated','pending vendor')
             THEN 1 ELSE 0 END)                                     AS open_ticket_backlog
  FROM base
  GROUP BY building_clean
),
ranked_categories AS (
  SELECT
    building_clean,
    category_bucket,
    COUNT(*) AS category_count,
    ROW_NUMBER() OVER (
      PARTITION BY building_clean ORDER BY COUNT(*) DESC, category_bucket
    ) AS rn
  FROM base
  GROUP BY building_clean, category_bucket
),
recurring AS (
  SELECT
    building_clean,
    COLLECT_LIST(STRUCT(category_bucket AS category,
                         category_count AS ticket_count)) AS recurring_categories
  FROM ranked_categories
  WHERE rn <= 3
  GROUP BY building_clean
),
hotspot_threshold AS (
  SELECT PERCENTILE_CONT(0.80) WITHIN GROUP (ORDER BY ticket_volume) AS threshold
  FROM volume
)
SELECT
  v.building,
  v.ticket_volume,
  v.resolved_volume,
  v.avg_resolution_hours,
  v.open_ticket_backlog,
  r.recurring_categories[0].category      AS top_recurring_category,
  r.recurring_categories[0].ticket_count  AS top_recurring_category_count,
  r.recurring_categories,
  v.ticket_volume >= h.threshold         AS is_operational_hotspot
FROM volume v
JOIN recurring           r ON r.building_clean = v.building
CROSS JOIN hotspot_threshold h
ORDER BY v.ticket_volume DESC;
