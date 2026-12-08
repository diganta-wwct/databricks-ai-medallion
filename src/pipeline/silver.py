"""Silver transformations (spec §4) — deterministic PySpark, rule-driven.

Every transformation is registered and justified in src/quality/rules.py.
Original raw values are ALWAYS preserved: typed/normalized variants are NEW
columns; problematic rows gain quality_flags / rejection_reasons and unsafe
rows are quarantined — never silently deleted or overwritten.

Derived columns (beyond raw + bronze metadata):
  ticket_id_clean, building_clean, assigned_to_clean,
  created_at_ts + created_at_format, resolved_at_ts + resolved_at_format,
  category_norm, priority_norm, status_norm,
  cost_usd (decimal(12,2)), sla_hours_num, sla_valid,
  resolution_hours, is_primary_record, is_duplicate_business_key,
  quality_flags (array<string>); quarantine adds rejection_reasons.
"""
from __future__ import annotations

from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from ..common.config import Config
from ..common.logging_setup import get_logger
from ..common.spark_utils import merge_delta, read_delta, safe_parse_timestamp, with_safe_cast

# Keyword -> canonical category family, checked in order (first match wins).
# These are schema-level groupings of the 116 raw variants observed in the
# real data — NOT distribution assumptions.  Unmatched values are flagged
# (category_unmapped), never coerced into 'Other'.
CATEGORY_PATTERNS: list[tuple[str, str]] = [
    (r"fire|sprinkler|alarm|extinguish|smoke", "fire_safety"),
    (r"\bpest\b|pesticid|extermin|wasp|insect|rodent|vermin", "pest_control"),
    (r"plumb|water|leak|pipe|restroom|toilet|sink|drain|sewage", "plumbing"),
    (r"secur|badge|access control|cctv|surveillance|theft|vandal", "security"),
    (r"clean|housekeep|janitor|sanit|waste|trash|garbage", "cleaning_janitorial"),
    (r"elev|escalat|\blift\b|vertical transport", "elevator_vertical_transport"),
    (r"electr|power|breaker|wiring|\blight\b|generator|ups|battery", "electrical"),
    (r"network|wifi|\bit\b|connect|server|internet|telecom", "it_network"),
    (r"hvac|heat|cool|ventil|temperat|thermostat|boiler|chiller", "hvac"),
    (r"mainten|general|misc|facilit", "general_maintenance"),
]

PREP_COLUMNS = [
    "ticket_id", "created_at", "resolved_at", "category", "priority",
    "status", "building", "assigned_to", "cost", "sla_hours",
]


def _null_like(col: Column, tokens: list[str]) -> Column:
    """True when the value is NULL, blank, or a placeholder token (R002)."""
    lowered = F.lower(F.trim(col))
    expr = col.isNull() | (F.trim(col) == "") | lowered.isNull()
    words = [t for t in tokens if t]
    if words:
        expr = expr | lowered.isin(words)
    return expr


def _category_norm_expr(prep: Column) -> Column:
    """R007: canonical category family via ordered keyword patterns."""
    cleaned = F.regexp_replace(F.regexp_replace(F.lower(prep), r"[^a-z0-9 ]+", " "), r"\s+", " ")
    expr: Column | None = None
    for pattern, canon in CATEGORY_PATTERNS:
        cond = cleaned.rlike(pattern)
        expr = F.when(cond, F.lit(canon)) if expr is None else expr.when(cond, F.lit(canon))
    return expr  # null when nothing matched (flagged, not coerced)


def transform_silver_dataframe(spark: SparkSession, cfg: Config, bronze: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Bronze -> (silver_df, quarantine_df).  Pure function: no writes here."""
    tokens = [t.lower() for t in (cfg.get("silver.null_tokens") or [])]
    formats = cfg.get("silver.timestamp_formats") or []
    epoch_pattern = cfg.get("silver.epoch_pattern", r"^\d{10}$")
    priority_aliases = cfg.get("silver.priority.aliases") or {}
    status_canonical = [s.lower() for s in (cfg.get("silver.status.canonical") or [])]
    cost_strip = cfg.get("silver.cost.strip_pattern", "[$\u20ac\u00a3, ]")
    sla_sentinels = [float(v) for v in (cfg.get("silver.sla.sentinel_values") or [])]
    sla_max = float(cfg.get("silver.sla.max_plausible_hours", 336))

    df = bronze

    # ---- R001/R002: trimmed, non-placeholder prep columns ----------------
    for name in PREP_COLUMNS:
        df = df.withColumn(
            f"{name}__prep",
            F.when(~_null_like(F.col(name), tokens), F.trim(F.col(name))),
        )

    # ---- R003/R004: timestamps with provenance of the matched format -----
    for base in ("created_at", "resolved_at"):
        prep = F.col(f"{base}__prep")
        df = df.withColumn(
            f"{base}__epoch",
            F.when(prep.rlike(epoch_pattern), F.to_timestamp(F.from_unixtime(prep.cast("long")))),
        )
        for i, fmt in enumerate(formats):
            df = df.withColumn(f"{base}__f{i}", safe_parse_timestamp(spark, prep, [fmt]))
        df = df.withColumn(
            f"{base}_ts",
            F.coalesce(F.col(f"{base}__epoch"), *[F.col(f"{base}__f{i}") for i in range(len(formats))]),
        )
        which = F.when(F.col(f"{base}__epoch").isNotNull(), F.lit("epoch_seconds"))
        for i, fmt in enumerate(formats):
            which = which.when(F.col(f"{base}__f{i}").isNotNull(), F.lit(fmt))
        df = df.withColumn(f"{base}_format", which)

    # ---- R005/R006/R007: canonical normalizations -------------------------
    priority_expr: Column | None = None
    for alias, canon in sorted(priority_aliases.items()):
        cond = F.lower(F.col("priority__prep")) == F.lit(alias)
        priority_expr = F.when(cond, F.lit(canon)) if priority_expr is None else priority_expr.when(cond, F.lit(canon))
    df = df.withColumn("priority_norm", priority_expr)

    status_norm = F.lower(F.regexp_replace(F.trim(F.col("status__prep")), r"\s+", " "))
    df = df.withColumn(
        "status_norm",
        F.when(status_norm.isin(status_canonical), status_norm),
    )
    df = df.withColumn("category_norm", _category_norm_expr(F.col("category__prep")))

    # ---- R008/R009/R010: cost -> decimal(12,2), never zero-filled ---------
    df = df.withColumn("cost__stripped", F.regexp_replace(F.col("cost__prep"), cost_strip, ""))
    df = with_safe_cast(df, "cost__stripped", "cost_usd", "decimal(12,2)", spark)

    # ---- R011: SLA numeric + sentinel/implausibility gating ---------------
    df = with_safe_cast(df, "sla_hours__prep", "sla_hours_num", "double", spark)
    sla_num = F.col("sla_hours_num")
    df = df.withColumn(
        "sla_valid",
        sla_num.isNotNull()
        & ~sla_num.isin(*sla_sentinels)
        & (sla_num <= sla_max)
        & (sla_num > 0),
    )

    # ---- R012: invalid date sequences, resolution hours -------------------
    invalid_seq = (
        F.col("created_at_ts").isNotNull()
        & F.col("resolved_at_ts").isNotNull()
        & (F.col("resolved_at_ts") < F.col("created_at_ts"))
    )
    df = df.withColumn(
        "resolution_hours",
        F.when(
            F.col("created_at_ts").isNotNull()
            & F.col("resolved_at_ts").isNotNull()
            & ~invalid_seq,
            (F.unix_timestamp("resolved_at_ts") - F.unix_timestamp("created_at_ts")) / 3600.0,
        ),
    )

    # ---- R013: mandatory attributes (quarantine candidates) ---------------
    missing_ticket_id = _null_like(F.col("ticket_id"), tokens)
    missing_created_at = _null_like(F.col("created_at"), tokens)
    created_unparseable = F.col("created_at__prep").isNotNull() & F.col("created_at_ts").isNull()
    nonstandard_id = F.col("ticket_id__prep").isNotNull() & ~F.col("ticket_id__prep").rlike(r"^TKT-\d+$")

    # ---- R014: duplicate business keys -------------------------------------
    dup_window = Window.partitionBy("ticket_id__prep").orderBy(
        F.col("ingested_at").desc(), F.col("row_hash")
    )
    df = df.withColumn("__rn", F.row_number().over(dup_window))
    is_primary = F.when(F.col("ticket_id__prep").isNull(), F.lit(True)).otherwise(
        F.col("__rn") == 1
    )
    is_duplicate = F.col("ticket_id__prep").isNotNull() & (F.col("__rn") > 1)
    df = df.withColumn("is_primary_record", is_primary)
    df = df.withColumn("is_duplicate_business_key", is_duplicate)

    # ---- quality flags (R002..R014 outcomes, one array<string>) ------------
    flag_conditions = [
        ("missing_ticket_id", missing_ticket_id),
        ("missing_created_at", missing_created_at),
        ("created_at_unparseable", created_unparseable),
        ("ticket_id_nonstandard", nonstandard_id),
        ("unresolved", F.col("resolved_at__prep").isNull()),
        ("invalid_date_sequence", invalid_seq),
        ("category_unmapped", F.col("category__prep").isNotNull() & F.col("category_norm").isNull()),
        ("priority_missing", F.col("priority__prep").isNull()),
        ("priority_unmapped", F.col("priority__prep").isNotNull() & F.col("priority_norm").isNull()),
        ("status_unmapped", F.col("status__prep").isNotNull() & F.col("status_norm").isNull()),
        ("cost_missing", F.col("cost__prep").isNull()),
        ("cost_invalid", F.col("cost__prep").isNotNull() & F.col("cost_usd").isNull()),
        ("cost_negative", F.col("cost_usd") < 0),
        ("sla_missing", F.col("sla_hours__prep").isNull()),
        ("sla_invalid", F.col("sla_hours__prep").isNotNull() & F.col("sla_hours_num").isNull()),
        ("sla_sentinel", sla_num.isNotNull() & sla_num.isin(*sla_sentinels)),
        ("sla_implausible", sla_num.isNotNull() & (sla_num > sla_max)),
        ("duplicate_business_key", is_duplicate),
        ("placeholder_building", F.col("building__prep").isNull()),
    ]
    flags_array = F.array(*[F.when(cond, F.lit(name)) for name, cond in flag_conditions])
    df = df.withColumn("quality_flags", F.filter(flags_array, lambda x: x.isNotNull()))

    # ---- R015: quarantine on critical rules (never delete) -----------------
    quarantined = missing_ticket_id | missing_created_at | created_unparseable
    rejection_reasons = F.filter(
        F.array(
            F.when(missing_ticket_id, F.lit("missing_ticket_id")),
            F.when(missing_created_at, F.lit("missing_created_at")),
            F.when(created_unparseable, F.lit("created_at_unparseable")),
        ),
        lambda x: x.isNotNull(),
    )
    df = df.withColumn("is_quarantined", quarantined).withColumn("rejection_reasons", rejection_reasons)

    # ---- final projections ---------------------------------------------------
    intermediates = (
        [f"{n}__prep" for n in PREP_COLUMNS]
        + [f"{b}__epoch" for b in ("created_at", "resolved_at")]
        + [f"{b}__f{i}" for b in ("created_at", "resolved_at") for i in range(len(formats))]
        + ["cost__stripped", "__rn"]
    )
    base_cols = [
        F.col(c) for c in bronze.columns
    ] + [
        F.col("ticket_id__prep").alias("ticket_id_clean"),
        F.col("building__prep").alias("building_clean"),
        F.col("assigned_to__prep").alias("assigned_to_clean"),
        "created_at_ts", "created_at_format", "resolved_at_ts", "resolved_at_format",
        "category_norm", "priority_norm", "status_norm", "cost_usd",
        "sla_hours_num", "sla_valid", "resolution_hours",
        "is_primary_record", "is_duplicate_business_key", "quality_flags",
        "is_quarantined", "rejection_reasons",
    ]
    projected = df.select(*base_cols)

    silver_df = projected.where(~F.col("is_quarantined")).drop("is_quarantined", "rejection_reasons")
    quarantine_df = projected.where(F.col("is_quarantined"))
    return silver_df, quarantine_df


def transform_silver(spark: SparkSession, cfg: Config) -> dict:
    """Full Silver stage: read Bronze, transform, MERGE both outputs (idempotent
    on row_hash), and return audit metrics with per-flag frequencies."""
    log = get_logger("silver")
    bronze = read_delta(spark, cfg.path("bronze"))
    input_count = bronze.count()

    silver_df, quarantine_df = transform_silver_dataframe(spark, cfg, bronze)

    merge_delta(spark, silver_df, cfg.path("silver"), "row_hash")
    merge_delta(spark, quarantine_df, cfg.path("quarantine"), "row_hash")

    output_count = silver_df.count()
    quarantined_count = quarantine_df.count()

    # flag frequency — one aggregation for observability
    flag_names = [
        "missing_ticket_id", "missing_created_at", "created_at_unparseable",
        "ticket_id_nonstandard", "invalid_date_sequence", "category_unmapped",
        "priority_missing", "priority_unmapped", "status_unmapped",
        "cost_missing", "cost_invalid", "cost_negative", "sla_missing",
        "sla_invalid", "sla_sentinel", "sla_implausible",
        "duplicate_business_key", "placeholder_building",
    ]
    flag_counts = silver_df.agg(
        *[F.sum(F.when(F.array_contains(F.col("quality_flags"), F.lit(f)), 1).otherwise(0)).alias(f) for f in flag_names]
    ).first()

    metrics = {
        "input_count": input_count,
        "output_count": output_count,
        "quarantined_count": quarantined_count,
        "flag_counts": {f: int(flag_counts[f] or 0) for f in flag_names},
    }
    log.info("Silver metrics: in=%s out=%s quarantined=%s", input_count, output_count, quarantined_count)
    return metrics


def load_silver_for_gold(spark: SparkSession, cfg: Config) -> DataFrame:
    """Primary, non-quarantined records — the only rows Gold aggregates."""
    return read_delta(spark, cfg.path("silver")).where(F.col("is_primary_record"))
