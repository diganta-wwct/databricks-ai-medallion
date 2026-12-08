"""Gold models (spec §5) — aggregated business views rebuilt from Silver.

Shared business definitions (documented, deliberately conservative):

* Only primary, non-quarantined Silver records are aggregated (duplicate
  business keys are excluded, so reruns and replays never double-count).
* SLA compliance is evaluated ONLY on tickets with a valid resolution
  (resolved_at parsed, resolved >= created) AND a usable sla_hours
  (sla_valid: not missing/invalid/-1/0/999/>336h).  Unresolved tickets are
  NEVER counted as SLA failures (spec §5) — they appear in ticket volume and
  open-backlog metrics only.
* CHRONOLOGICALLY VALID RESOLUTION (canonical rule for every resolved count
  and rate): resolved_at_ts and created_at_ts present,
  resolved_at_ts >= created_at_ts, resolution_hours present.  Silver keeps
  resolved-before-created source anomalies with resolution_hours NULL; they
  are excluded from resolved counts/rates everywhere but remain in ticket
  volume, backlog and cost metrics.
* 'total valid cost' sums cost_usd where present, parseable and >= 0;
  missing, invalid and negative costs contribute nothing and are reported
  as separate counts — never treated as zero (spec §5).
* Deployment topology: on Databricks/Unity Catalog the Gold layer consists
  of MATERIALIZED VIEWS in the gold schema (definitions in sql/gold/*.sql,
  refreshed via CREATE OR REFRESH on every gold-stage run, so the view text
  and the documented SQL stay one artifact).  Local Docker builds plain
  Delta tables from the same PySpark builders (no MV support outside
  Databricks) — full atomic rebuilds, idempotent by construction.
"""
from __future__ import annotations

from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from ..common.config import Config
from ..common.logging_setup import get_logger
from ..common.spark_utils import overwrite_delta, read_delta
from .silver import load_silver_for_gold


def _safe_ratio(numerator: Column, denominator: Column) -> Column:
    """numerator/denominator guarded against divide-by-zero (ANSI-safe)."""
    return F.when(denominator > 0, F.round(numerator / denominator, 4))


def _is_valid_resolution() -> Column:
    """Chronologically valid resolution — the canonical Gold rule: resolved_at_ts
    and created_at_ts present, resolved_at_ts >= created_at_ts, resolution_hours
    present.  Silver nulls resolution_hours for resolved-before-created
    anomalies, so this predicate excludes them from every resolved count/rate."""
    return (
        F.col("resolved_at_ts").isNotNull()
        & F.col("created_at_ts").isNotNull()
        & (F.col("resolved_at_ts") >= F.col("created_at_ts"))
        & F.col("resolution_hours").isNotNull()
    )


def _sla_frame(df: DataFrame, dimension: str, value_expr: Column) -> DataFrame:
    """One gold_ticket_sla_performance slice for a given dimension."""
    evaluated = _is_valid_resolution() & F.col("sla_valid")
    compliant = evaluated & (F.col("resolution_hours") <= F.col("sla_hours_num"))
    agg = df.groupBy(
        F.lit(dimension).alias("dimension"),
        value_expr.alias("dimension_value"),
    ).agg(
        F.count(F.lit(1)).alias("ticket_volume"),
        F.sum(F.when(_is_valid_resolution(), 1).otherwise(0)).alias("resolved_volume"),
        F.round(F.avg("resolution_hours"), 4).alias("avg_resolution_hours"),
        F.sum(F.when(evaluated, 1).otherwise(0)).alias("sla_evaluated_count"),
        F.sum(F.when(compliant, 1).otherwise(0)).alias("sla_compliant_count"),
    )
    return (
        agg.withColumn("sla_breach_count", F.col("sla_evaluated_count") - F.col("sla_compliant_count"))
        .withColumn("sla_compliance_rate", _safe_ratio(F.col("sla_compliant_count"), F.col("sla_evaluated_count")))
        .withColumn("sla_breach_pct", _safe_ratio(100.0 * F.col("sla_breach_count"), F.col("sla_evaluated_count")))
    )


def build_gold_ticket_sla_performance(spark: SparkSession, cfg: Config, silver: DataFrame) -> DataFrame:
    """A. Ticket volume, resolution duration and SLA performance by overall /
    priority / category dimension."""
    buckets = silver.select(
        "*",
        F.coalesce(F.col("priority_norm"), F.lit("unknown")).alias("priority_bucket"),
        F.coalesce(F.col("category_norm"), F.lit("unknown")).alias("category_bucket"),
    )
    overall = _sla_frame(buckets, "overall", F.lit("all"))
    by_priority = _sla_frame(buckets, "priority", F.col("priority_bucket"))
    by_category = _sla_frame(buckets, "category", F.col("category_bucket"))
    return overall.unionByName(by_priority).unionByName(by_category)


def build_gold_building_operations(spark: SparkSession, cfg: Config, silver: DataFrame) -> DataFrame:
    """B. Building-wise volume, recurring categories, resolution, backlog and
    hotspots.  Rows with placeholder buildings are flagged in Silver
    (placeholder_building) and excluded here — they cannot be attributed to a
    real location and are counted in the returned metrics."""
    open_statuses = [s.lower() for s in (cfg.get("gold.open_backlog_statuses") or [])]
    base = silver.where(F.col("building_clean").isNotNull())
    excluded_placeholder = silver.where(F.col("building_clean").isNull()).count()

    volume = base.groupBy("building_clean").agg(
        F.count(F.lit(1)).alias("ticket_volume"),
        F.sum(F.when(_is_valid_resolution(), 1).otherwise(0)).alias("resolved_volume"),
        F.round(F.avg("resolution_hours"), 4).alias("avg_resolution_hours"),
        F.sum(F.when(F.col("status_norm").isin(open_statuses), 1).otherwise(0)).alias("open_ticket_backlog"),
    )

    category_counts = base.groupBy("building_clean", F.coalesce(F.col("category_norm"), F.lit("unknown")).alias("category_bucket")).agg(
        F.count(F.lit(1)).alias("category_count")
    )
    ranked = Window.partitionBy("building_clean").orderBy(F.desc("category_count"), F.col("category_bucket"))
    recurring = (
        category_counts.withColumn("__rn", F.row_number().over(ranked))
        .where(F.col("__rn") <= 3)
        .groupBy("building_clean")
        .agg(
            F.collect_list(
                F.struct(
                    F.col("category_bucket").alias("category"),
                    F.col("category_count").alias("ticket_count"),
                )
            ).alias("recurring_categories")
        )
    )

    quantile = float(cfg.get("gold.hotspot.volume_quantile", 0.80))
    threshold_row = volume.agg(F.percentile_approx("ticket_volume", F.lit(quantile)).alias("threshold")).first()
    threshold = int(threshold_row["threshold"] or 0)

    out = (
        volume.join(recurring, "building_clean", "left")
        .withColumn("top_recurring_category", F.col("recurring_categories").getItem(0).getField("category"))
        .withColumn("top_recurring_category_count", F.col("recurring_categories").getItem(0).getField("ticket_count"))
        .withColumn("is_operational_hotspot", F.col("ticket_volume") >= F.lit(threshold))
    )
    return (
        out.select(
            F.col("building_clean").alias("building"),
            "ticket_volume", "resolved_volume", "avg_resolution_hours", "open_ticket_backlog",
            "top_recurring_category", "top_recurring_category_count", "recurring_categories",
            "is_operational_hotspot",
        )
        .withColumn("placeholder_building_rows_excluded", F.lit(excluded_placeholder))
    )


def build_gold_vendor_performance(spark: SparkSession, cfg: Config, silver: DataFrame) -> DataFrame:
    """C. Vendor workload, resolution performance and valid-cost totals.
    Tickets with no assignee are reported as vendor 'unassigned' (documented
    bucket, not dropped) — 30% of rows have no assignee in the real data."""
    valid_cost = F.col("cost_usd").isNotNull() & (F.col("cost_usd") >= 0)
    sla_evaluated = _is_valid_resolution() & F.col("sla_valid")
    sla_compliant = sla_evaluated & (F.col("resolution_hours") <= F.col("sla_hours_num"))

    agg = silver.groupBy(
        F.coalesce(F.col("assigned_to_clean"), F.lit("unassigned")).alias("vendor"),
    ).agg(
        F.count(F.lit(1)).alias("tickets_assigned"),
        F.sum(F.when(_is_valid_resolution(), 1).otherwise(0)).alias("resolved_tickets"),
        F.round(F.avg("resolution_hours"), 4).alias("avg_resolution_hours"),
        F.round(F.sum(F.when(valid_cost, F.col("cost_usd"))), 2).alias("total_valid_cost"),
        F.sum(F.when(valid_cost, 1).otherwise(0)).alias("valid_cost_ticket_count"),
        F.sum(F.when(F.col("cost_usd") < 0, 1).otherwise(0)).alias("negative_cost_ticket_count"),
        F.sum(F.when(F.col("cost_usd").isNull(), 1).otherwise(0)).alias("missing_or_invalid_cost_ticket_count"),
        F.sum(F.when(sla_evaluated, 1).otherwise(0)).alias("sla_evaluated_count"),
        F.sum(F.when(sla_compliant, 1).otherwise(0)).alias("sla_compliant_count"),
    )
    return (
        agg.withColumn("resolution_rate", _safe_ratio(F.col("resolved_tickets"), F.col("tickets_assigned")))
        .withColumn("sla_compliance_rate", _safe_ratio(F.col("sla_compliant_count"), F.col("sla_evaluated_count")))
    )


# Gold layer as Unity Catalog materialized views: the sql/gold/*.sql files are
# the single source of truth for the view definition (metric name kept stable
# for audit-history continuity with the previous table-based implementation).
GOLD_VIEWS = {
    "gold_sla": ("gold_ticket_sla_performance.sql", "gold_ticket_sla_performance_rows"),
    "gold_building": ("gold_building_operations.sql", "gold_building_operations_rows"),
    "gold_vendor": ("gold_vendor_performance.sql", "gold_vendor_performance_rows"),
}
SILVER_REFERENCE_TOKEN = "hyrloop_prod.hyrloop_silver.tickets_silver"


def refresh_gold_materialized_views(spark: SparkSession, cfg: Config) -> dict:
    """CREATE OR REFRESH the Gold materialized views from sql/gold/*.sql.

    The definitions reference the Silver semantic model directly (querying
    tickets_silver where is_primary_record), so Gold always reflects the
    documented SQL.  The shipped Silver reference is substituted with the
    active deployment's Silver table when they differ (no-op here)."""
    log = get_logger("gold")
    metrics: dict = {}
    silver_table = cfg.path("silver")
    for key, (filename, metric) in GOLD_VIEWS.items():
        definition = (cfg.repo_root / "sql" / "gold" / filename).read_text(
            encoding="utf-8"
        ).strip().rstrip(";")
        if silver_table != SILVER_REFERENCE_TOKEN:
            definition = definition.replace(SILVER_REFERENCE_TOKEN, silver_table)
        target = cfg.path(key)
        log.info("Refreshing materialized view %s", target)
        spark.sql(f"CREATE OR REFRESH MATERIALIZED VIEW {target} AS {definition}")
        metrics[metric] = int(spark.table(target).count())
    return metrics


def build_gold(spark: SparkSession, cfg: Config) -> dict:
    """Build the Gold layer: materialized views on Databricks/UC deployments,
    plain Delta tables locally, + audit metrics."""
    log = get_logger("gold")

    if cfg.get("databricks.mode"):
        metrics = refresh_gold_materialized_views(spark, cfg)
    else:
        silver = load_silver_for_gold(spark, cfg)

        sla = build_gold_ticket_sla_performance(spark, cfg, silver)
        building = build_gold_building_operations(spark, cfg, silver)
        vendor = build_gold_vendor_performance(spark, cfg, silver)

        overwrite_delta(sla, cfg.path("gold_sla"))
        overwrite_delta(building, cfg.path("gold_building"))
        overwrite_delta(vendor, cfg.path("gold_vendor"))

        metrics = {
            "gold_ticket_sla_performance_rows": int(sla.count()),
            "gold_building_operations_rows": int(building.count()),
            "gold_vendor_performance_rows": int(vendor.count()),
        }
    log.info("Gold metrics: %s", metrics)
    return metrics
