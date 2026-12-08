"""Bronze profiler (spec §6.1) — the Data Quality Agent's ONLY input.

Deterministic Spark aggregations: row/column counts, null-like rates
(including literal placeholder tokens), approximate cardinality, string
lengths, numeric-castable fractions and top values for low-cardinality
columns.  No LLM is involved in profiling (spec §16: no unnecessary LLM calls
for deterministic operations).
"""
from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Sequence

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from ..common.logging_setup import get_logger
from ..common.spark_utils import merge_delta, use_try_functions

DEFAULT_NULL_TOKENS = ["", "null", "n/a", "na", "none", "unknown", "???"]
LOW_CARDINALITY_LIMIT = 60   # only fetch top values for columns at/below this
TOP_VALUES_COUNT = 8


def _castable(spark: SparkSession, col_name: str) -> F.Column:
    """try_cast(x AS double) on Databricks; null-safe cast locally (ANSI off)."""
    if use_try_functions(spark):
        return F.expr(f"try_cast({col_name} AS double)")
    return F.col(col_name).cast("double")


def profile_dataframe(
    spark: SparkSession,
    df: DataFrame,
    null_tokens: Sequence[str] = DEFAULT_NULL_TOKENS,
) -> dict:
    """Profile a Bronze DataFrame into a plain-dict report (JSON-serialisable)."""
    log = get_logger("profiler")
    columns = df.columns
    row_count = df.count()
    if row_count == 0:
        return {
            "generated_at": datetime.now(timezone.utc).isoformat(),
            "row_count": 0,
            "column_count": len(columns),
            "columns": [],
        }

    tokens = [t.lower() for t in null_tokens if t != ""]
    aggs = []
    for name in columns:
        col = F.col(name)
        lowered = F.lower(F.trim(col))
        null_like = col.isNull() | lowered.isNull() | (F.trim(col) == "")
        if tokens:
            null_like = null_like | lowered.isin(tokens)
        aggs += [
            F.sum(F.when(col.isNotNull(), 1).otherwise(0)).alias(f"{name}__non_null"),
            F.sum(F.when(null_like, 1).otherwise(0)).alias(f"{name}__null_like"),
            F.approx_count_distinct(col).alias(f"{name}__distinct"),
            F.max(F.length(col)).alias(f"{name}__max_len"),
            F.sum(F.when(_castable(spark, name).isNotNull(), 1).otherwise(0)).alias(
                f"{name}__numeric"
            ),
        ]
    stats = df.agg(*aggs).first()

    low_card_cols = [
        name for name in columns if stats[f"{name}__distinct"] <= LOW_CARDINALITY_LIMIT
    ]
    top_values: dict[str, list] = {}
    for name in low_card_cols:
        rows = (
            df.where(F.col(name).isNotNull())
            .groupBy(F.col(name).alias("value"))
            .count()
            .orderBy(F.desc("count"))
            .limit(TOP_VALUES_COUNT)
            .collect()
        )
        top_values[name] = [[r["value"], r["count"]] for r in rows]

    profile = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "row_count": row_count,
        "column_count": len(columns),
        "columns": [
            {
                "name": name,
                "non_null": stats[f"{name}__non_null"],
                "null_like_count": stats[f"{name}__null_like"],
                "null_like_rate": round(stats[f"{name}__null_like"] / row_count, 4),
                "distinct": stats[f"{name}__distinct"],
                "max_length": stats[f"{name}__max_len"],
                "numeric_castable_count": stats[f"{name}__numeric"],
                "top_values": top_values.get(name, []),
            }
            for name in columns
        ],
    }
    log.info("Profiled %d rows x %d columns", row_count, len(columns))
    return profile


def save_profile(profile: dict, artifacts_dir: str | Path, run_id: str) -> Path:
    """Persist the profile JSON next to agent artifacts (auditable input)."""
    out_dir = Path(artifacts_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    path = out_dir / f"bronze_profile_{run_id}.json"
    path.write_text(json.dumps(profile, indent=2, default=str), encoding="utf-8")
    return path


_PROFILE_TABLE_SCHEMA = T.StructType([
    T.StructField("run_id", T.StringType(), False),
    T.StructField("generated_at", T.StringType(), False),
    T.StructField("row_count", T.LongType(), False),
    T.StructField("column_name", T.StringType(), False),
    T.StructField("non_null", T.LongType(), True),
    T.StructField("null_like_count", T.LongType(), True),
    T.StructField("null_like_rate", T.DoubleType(), True),
    T.StructField("distinct_count", T.LongType(), True),
    T.StructField("max_length", T.LongType(), True),
    T.StructField("numeric_castable_count", T.LongType(), True),
    T.StructField("top_values", T.StringType(), True),  # JSON array
])


def save_profile_table(spark: SparkSession, profile: dict, target: str, run_id: str) -> str:
    """Persist the profile as a Delta table (one row per column) so profiling
    lives in the silver layer and is queryable in SQL, not just as JSON.

    MERGE on (run_id, column_name): re-running the same run_id converges
    without duplicating; every new run appends a fresh snapshot (history).
    """
    rows = [
        {
            "run_id": run_id,
            "generated_at": profile["generated_at"],
            "row_count": profile["row_count"],
            "column_name": c["name"],
            "non_null": c["non_null"],
            "null_like_count": c["null_like_count"],
            "null_like_rate": c["null_like_rate"],
            "distinct_count": c["distinct"],
            "max_length": c["max_length"],
            "numeric_castable_count": c["numeric_castable_count"],
            "top_values": json.dumps(c["top_values"], default=str),
        }
        for c in profile["columns"]
    ]
    df = spark.createDataFrame(rows, schema=_PROFILE_TABLE_SCHEMA)
    return merge_delta(spark, df, target, ["run_id", "column_name"])
