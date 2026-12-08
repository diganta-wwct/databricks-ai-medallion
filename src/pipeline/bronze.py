"""Bronze ingestion (spec §3).

Immutable raw copy of the CSV:
* schema-on-read, every column loaded as a raw string — values are preserved
  byte-for-byte (including trailing spaces, '$1,234.56', 'N/A', '???');
* nothing destructive happens here — no casting, no filtering, no dropping;
* added columns: source_file, ingested_at, ingestion_batch_id, row_hash;
* merge/dedup key is row_hash (SHA-256 of the FULL row), never ticket_id:
  placeholder ids (N/A, NULL, bare numbers) are shared by unrelated tickets;
* ingestion_batch_id is deterministic (file name + file CONTENT hash): the same
  unchanged file re-merges as a no-op; a file with appended late-arriving rows
  yields a new batch id and only its new row_hashes merge in;
* idempotent via Delta MERGE on row_hash — safe to rerun any number of times;
* malformed CSV handling: PERMISSIVE mode + multiLine, so short rows keep
  their parseable fields with NULLs for the rest, quoted embedded newlines
  and commas survive, and blank/collapsed lines are counted as
  possibly_malformed_rows in the audit metrics instead of being dropped.
"""
from __future__ import annotations

from pathlib import Path

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from ..common.config import Config
from ..common.ids import UNIT_SEP, deterministic_batch_id, sha256_file
from ..common.logging_setup import get_logger
from ..common.spark_utils import delta_target_exists, merge_delta, read_delta

DEFAULT_CSV_OPTIONS = {
    "header": "true",
    "inferSchema": "false",   # everything stays a raw string (immutable copy)
    "mode": "PERMISSIVE",     # malformed rows survive, never dropped
    "multiLine": "true",      # quoted descriptions contain embedded newlines
    "encoding": "UTF-8",
}


def _row_hash_expr(df: DataFrame) -> Column:
    """SHA-256 over every ORIGINAL column name + value, sorted by column name,
    joined with the \x1f unit separator — matches the Python reference in
    src/common/ids.py (verified by the test suite).  Bronze-added metadata
    columns (source_file, ingested_at, ingestion_batch_id) are excluded so
    the hash depends only on raw content."""
    original = sorted(c for c in df.columns if c not in {"source_file", "ingested_at", "ingestion_batch_id"})
    parts = [
        F.concat(F.lit(name), F.lit(UNIT_SEP), F.coalesce(F.col(name), F.lit("")))
        for name in original
    ]
    return F.sha2(F.concat_ws(UNIT_SEP, *parts), 256)


def build_bronze_dataframe(spark: SparkSession, cfg: Config, source: str, batch_id: str) -> DataFrame:
    """Read the CSV schema-on-read and add Bronze metadata columns."""
    options = dict(DEFAULT_CSV_OPTIONS)
    options.update({k: str(v) for k, v in (cfg.get("bronze.csv_options") or {}).items()})

    reader = spark.read.format("csv")
    for key, value in options.items():
        reader = reader.option(key, value)
    df = reader.load(source)

    df = (
        df.withColumn("source_file", F.lit(Path(source).name))
        .withColumn("ingested_at", F.current_timestamp())
        .withColumn("ingestion_batch_id", F.lit(batch_id))
        .withColumn("row_hash", _row_hash_expr(df))
    )
    return df


def ingest_bronze(
    spark: SparkSession,
    cfg: Config,
    *,
    source_path: str | None = None,
) -> dict:
    """Ingest the raw CSV into Bronze.  Idempotent: rerunning with the same
    file content changes nothing; returns audit metrics."""
    log = get_logger("bronze")
    source = source_path or cfg.raw_csv()

    if not is_databricks_source(source) and not Path(source).exists():
        raise FileNotFoundError(
            f"Raw CSV not found at {source!r}. Fetch it with scripts/fetch_raw_data.py "
            "or generate a synthetic one with scripts/generate_synthetic_data.py."
        )

    content_hash = sha256_file(source)
    batch_id = deterministic_batch_id(Path(source).name, content_hash)
    log.info("Bronze batch_id=%s (deterministic from file content)", batch_id)

    df = build_bronze_dataframe(spark, cfg, source, batch_id)
    input_count = df.count()
    distinct_hash_count = df.dropDuplicates(["row_hash"]).count()

    # byte-identical duplicate raw rows share a row_hash and merge to one —
    # documented, deliberate behaviour (the raw file is untouched)
    status = merge_delta(spark, df, cfg.path("bronze"), "row_hash")

    bronze = read_delta(spark, cfg.path("bronze"))
    output_count = bronze.count()
    original_columns = [c for c in bronze.columns if c not in {
        "source_file", "ingested_at", "ingestion_batch_id", "row_hash"}]
    # Rows where every original column is NULL are collapsed/blank lines —
    # counted in audit metrics, never dropped (PERMISSIVE mode keeps them).
    all_null = " AND ".join(f"`{c}` IS NULL" for c in original_columns)
    possibly_malformed = bronze.where(all_null).count()

    metrics = {
        "source": source,
        "batch_id": batch_id,
        "content_hash": content_hash,
        "target_status": status,
        "input_count": input_count,
        "distinct_row_hashes": distinct_hash_count,
        "output_count": output_count,
        "exact_duplicate_rows_collapsed": input_count - distinct_hash_count,
        "possibly_malformed_rows": possibly_malformed,
    }
    log.info("Bronze metrics: %s", metrics)
    return metrics


def is_databricks_source(source: str) -> bool:
    """Volume paths exist in the cluster FS, not necessarily driver-local
    (checked via Spark at read time, not os.path)."""
    return source.startswith(("/Volumes/", "dbfs:/"))
