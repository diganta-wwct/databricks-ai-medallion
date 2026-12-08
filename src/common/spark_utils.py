"""Spark session management and Delta Lake I/O helpers.

Runtime matrix (verified against the target platforms):

  Databricks — reuse the existing notebook/job session; configured targets are
    Unity Catalog tables (catalog.schema.table) written via saveAsTable /
    DeltaTable.forName.  ANSI mode is typically ON, so plain to_timestamp()/
    cast() THROW on malformed input; Databricks provides try_to_timestamp /
    try_cast, which the safe-parse helpers below use so bad input becomes NULL.

  Local/Docker — build a Spark 3.5 + Delta 3.2 session with ANSI mode OFF
    (config/envs/local.yaml).  OSS Spark 3.5 does not ship try_to_timestamp /
    try_cast; with ANSI off, to_timestamp()/cast() return NULL on malformed
    input, which gives identical null-safe semantics without those functions.
"""
from __future__ import annotations

import os
from typing import Sequence

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from .config import Config, is_uc_table

# spark-session id -> whether try_* functions must be used (ANSI on, DBR)
_CAPABILITY_CACHE: dict[int, bool] = {}


def is_databricks() -> bool:
    """True when running inside a Databricks runtime."""
    return os.environ.get("DATABRICKS_RUNTIME_VERSION") is not None


def get_spark(cfg: Config | None = None) -> SparkSession:
    """Return the Databricks session, or build a local Spark+Delta session."""
    if is_databricks():
        return SparkSession.getActiveSession() or SparkSession.builder.getOrCreate()

    from delta import configure_spark_with_delta_pip

    app_name = cfg.get("app.name", "medallion") if cfg else "medallion"
    ansi = bool(cfg.get("spark.ansi_enabled", False)) if cfg else False
    timezone = (cfg.get("app.timezone") if cfg else "UTC") or "UTC"

    builder = (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.session.timeZone", timezone)
        .config("spark.sql.ansi.enabled", str(ansi).lower())
    )
    return configure_spark_with_delta_pip(builder).getOrCreate()


def use_try_functions(spark: SparkSession) -> bool:
    """Decide (once per session) whether parsing must go through try_*.

    ANSI OFF  -> plain to_timestamp()/cast() are already null-safe.
    ANSI ON   -> Databricks provides try_to_timestamp/try_cast; probe once and
                 fail fast with guidance if they are unexpectedly missing.
    """
    key = id(spark)
    if key in _CAPABILITY_CACHE:
        return _CAPABILITY_CACHE[key]
    ansi = str(spark.conf.get("spark.sql.ansi.enabled", "false")).lower() == "true"
    if not ansi:
        _CAPABILITY_CACHE[key] = False
        return False
    try:
        spark.sql("SELECT try_to_timestamp('2024-01-01', 'yyyy-MM-dd')").collect()
        _CAPABILITY_CACHE[key] = True
    except Exception as exc:  # pragma: no cover - Databricks-specific path
        raise RuntimeError(
            "spark.sql.ansi.enabled=true but try_to_timestamp is unavailable. "
            "Run on Databricks, or set spark.ansi_enabled=false in the local overlay."
        ) from exc
    return _CAPABILITY_CACHE[key]


def safe_parse_timestamp(spark: SparkSession, col: F.Column, formats: Sequence[str]) -> F.Column:
    """Coalesce over known datetime formats; unparseable input -> NULL."""
    if use_try_functions(spark):
        parsers = [F.try_to_timestamp(col, F.lit(f)) for f in formats]
    else:
        parsers = [F.to_timestamp(col, F.lit(f)) for f in formats]
    return F.coalesce(*parsers)


def with_safe_cast(
    df: DataFrame, input_col: str, output_col: str, to_type: str, spark: SparkSession
) -> DataFrame:
    """Column-level safe cast: output = try_cast(input AS to_type) on
    Databricks, or a plain (null-safe under ANSI-off) cast locally.  Requires
    input_col to be a real column name (it is referenced inside an expr)."""
    if use_try_functions(spark):
        return df.withColumn(output_col, F.expr(f"try_cast({input_col} AS {to_type})"))
    return df.withColumn(output_col, F.col(input_col).cast(to_type))


# ----------------------------------------------------------------------------
# Delta I/O — filesystem paths OR Unity Catalog table names, config-driven
# ----------------------------------------------------------------------------

def read_delta(spark: SparkSession, target: str) -> DataFrame:
    if is_uc_table(target):
        return spark.table(target)
    return spark.read.format("delta").load(target)


def delta_target_exists(spark: SparkSession, target: str) -> bool:
    """Eager existence check.

    NOTE: under Spark Connect (Databricks serverless / DBR Connect),
    spark.table()/spark.read.load() build plans LAZILY — a DataFrame for a
    missing table is constructed without error and only fails at execution.
    delta_target_exists must therefore force a metadata lookup:
    spark.catalog.tableExists (eager catalog RPC), falling back to an eager
    schema read on runtimes without it.  Verified against serverless, where
    the lazy check made merge_delta skip table creation and fail with
    DELTA_MISSING_DELTA_TABLE.
    """
    if is_uc_table(target):
        try:
            return bool(spark.catalog.tableExists(target))
        except Exception:
            pass  # fall through to the eager schema probe
        try:
            spark.table(target).schema  # forces server-side resolution
            return True
        except Exception:
            return False
    try:
        spark.read.format("delta").load(target).schema  # eager in classic Spark
        return True
    except Exception:
        return False


def _write_new_table(df: DataFrame, target: str) -> None:
    if is_uc_table(target):
        df.write.format("delta").mode("overwrite").saveAsTable(target)
    else:
        df.write.format("delta").mode("overwrite").save(target)


def _delta_table(spark: SparkSession, target: str):
    try:
        from delta import DeltaTable
    except ImportError:  # older DBR layouts expose it under delta.tables
        from delta.tables import DeltaTable  # type: ignore
    if is_uc_table(target):
        return DeltaTable.forName(spark, target)
    return DeltaTable.forPath(spark, target)


def merge_delta(
    spark: SparkSession,
    df: DataFrame,
    target: str,
    keys: str | Sequence[str],
) -> str:
    """Idempotent MERGE (update-all on match, insert-all otherwise).

    Returns 'created' when the target did not exist, else 'merged'.  Re-running
    with the same key values converges to the same table contents — the basis
    of Bronze/Silver/classification idempotency.
    """
    key_list = [keys] if isinstance(keys, str) else list(keys)
    if not key_list:
        raise ValueError("merge_delta requires at least one key column")
    if not delta_target_exists(spark, target):
        _write_new_table(df, target)
        return "created"
    condition = " AND ".join(f"t.{k} = s.{k}" for k in key_list)
    (
        _delta_table(spark, target)
        .alias("t")
        .merge(df.alias("s"), condition)
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )
    return "merged"


def overwrite_delta(df: DataFrame, target: str) -> None:
    """Atomic full-table rebuild.

    Used by the Gold aggregations: they are complete recomputations over
    Silver, so a MERGE could leave stale dimension keys behind when rows are
    re-normalized or reclassified — an overwrite can never double-count and
    is idempotent by construction.
    """
    if is_uc_table(target):
        df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(target)
    else:
        df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(target)


def warm_local_spark() -> None:
    """Build + stop a local session (Docker BUILD step): resolves the Delta
    jar into the image's ivy cache so container RUNTIME needs no network."""
    spark = get_spark()
    spark.range(1).count()
    spark.stop()
