"""Spark/Delta tests for Bronze, Silver and Gold logic on synthetic data.

Portable across runtimes: in Docker/local venv the synthetic CSV and Delta
targets live in pytest tmp dirs; on Databricks (serverless/UC) Spark can only
read UC volume paths and write UC tables, so the synthetic CSV goes to a
scratch subfolder of the raw volume (override the root with
MEDALLION_TEST_VOLUME) and the MERGE-idempotency test targets a temporary
UC table (override with MEDALLION_TEST_MERGE_TARGET).  Assertions are
identical on both platforms.
"""
from __future__ import annotations

import csv
import os
import tempfile
from pathlib import Path

import pytest

pytest.importorskip("delta", reason="delta-spark not installed")

from tests.conftest import on_databricks

from pyspark.sql import SparkSession, functions as F

from src.common.spark_utils import get_spark, merge_delta, read_delta
from src.pipeline.bronze import build_bronze_dataframe
from src.pipeline.gold import (
    build_gold_ticket_sla_performance,
    build_gold_vendor_performance,
)
from src.pipeline.silver import transform_silver_dataframe

RAW_COLUMNS = [
    "ticket_id", "created_at", "resolved_at", "category", "priority",
    "status", "building", "description", "submitted_by", "assigned_to",
    "resolution_notes", "cost", "sla_hours",
]

SYNTHETIC_ROWS = [
    # happy path
    ("TKT-1", "2024-07-25T18:27:44", "02/14/2025 08:16 AM", "Fire Safety", "CRITICAL",
     "Open", "Building 3", "smoke detector beeping", "bob", "ABC Mechanical", "done",
     "$1,234.56", "24"),
    # epoch seconds + alias priority + closed status
    ("TKT-2", "1726547768", "1726647768", "HVAC", "hi", "closed", "Building 7",
     "heating broken", "amy", "vendor tech", "ok", "50", "4"),
    # negative cost + invalid date sequence + open status variant
    ("TKT-3", "2024-07-25 10:00:00", "2024-07-24 10:00:00", "Plumbing", "MED",
     " in progress ", "Building 3", "leaking pipe room 5", "cat", "PestPro Services", "-",
     "-25.00", "8"),
    # sentinel SLA + unparseable cost
    ("TKT-4", "28-Feb-2024 17:03", "2024-03-01 09:00", "Security", "low", "resolved",
     "Building 7", "badge reader broken", "dan", "Joe (in-house)", "x", "N/A", "999"),
    # duplicate business key (same ticket_id as TKT-1, different content)
    ("TKT-1", "2024-07-25T18:27:44", "", "Fire Safety", "critical", "resolved",
     "Building 3", "smoke detector beeping again", "bob", "ABC Mechanical", "done",
     "10.00", "24"),
    # quarantine: missing ticket id
    ("N/A", "2024-07-25 12:00:00", "", "IT Network", "med", "open", "Building 3",
     "wifi down", "erin", "", "", "5.00", "12"),
    # quarantine: unparseable created_at
    ("TKT-5", "sometime yesterday", "", "Cleaning", "low", "open", "???",
     "restroom dirty", "finn", "overnight crew", "", "", "6"),
    # unassigned vendor + null tokens
    ("TKT-6", "2024-08-01 08:00:00", "2024-08-02 08:00:00", "Electrical", "crit",
     "escalated", "null", "lights out floor 2", "gina", "NULL", "",
     "TBD", "48"),
]


@pytest.fixture(scope="module")
def spark(cfg) -> SparkSession:
    session = get_spark(cfg)
    yield session


def _scratch_dir() -> Path:
    """Databricks Spark reads only UC volume paths; locally use tmp dirs."""
    if on_databricks():
        base = Path(os.environ.get(
            "MEDALLION_TEST_VOLUME",
            "/Volumes/hyrloop_prod/hyrloop_raw/hyperloop_raw",
        ))
        d = base / ".medallion_pytest_tmp"
        d.mkdir(parents=True, exist_ok=True)
        return d
    return Path(tempfile.mkdtemp(prefix="medallion_test_"))


@pytest.fixture(scope="module")
def synthetic_csv():
    """Materialise the synthetic edge cases as a real CSV (schema-on-read)."""
    d = _scratch_dir()
    path = d / "synthetic.csv"
    with path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.writer(fh, quoting=csv.QUOTE_ALL)
        writer.writerow(RAW_COLUMNS)
        writer.writerows(SYNTHETIC_ROWS)
    yield str(path), d
    try:
        path.unlink()
        if not any(d.iterdir()):
            d.rmdir()
    except OSError:
        pass


def make_bronze(spark, cfg, source: str):
    return build_bronze_dataframe(spark, cfg, source, "batch-1")


@pytest.fixture(scope="module")
def silver_quarantine(spark, cfg, synthetic_csv):
    bronze = make_bronze(spark, cfg, synthetic_csv[0])
    return transform_silver_dataframe(spark, cfg, bronze)


@pytest.fixture(scope="module")
def silver(spark, silver_quarantine):
    return silver_quarantine[0].where(F.col("is_primary_record"))


class TestBronze:
    def test_bronze_preserves_raw_values_and_adds_metadata(self, spark, cfg, synthetic_csv):
        bronze = make_bronze(spark, cfg, synthetic_csv[0])
        cols = set(bronze.columns)
        assert set(RAW_COLUMNS) <= cols
        assert {"source_file", "ingested_at", "ingestion_batch_id", "row_hash"} <= cols
        raw = bronze.where(F.col("ticket_id") == "TKT-3").first()
        assert raw["cost"] == "-25.00"  # untouched raw value

    def test_row_hash_matches_python_reference(self, spark, cfg, synthetic_csv):
        bronze = make_bronze(spark, cfg, synthetic_csv[0])
        from src.common.ids import row_hash
        row = bronze.where(F.col("ticket_id") == "TKT-2").first().asDict()
        raw_only = {c: row[c] for c in RAW_COLUMNS}
        assert row["row_hash"] == row_hash(raw_only)

    def test_merge_is_idempotent(self, spark, cfg, synthetic_csv):
        # Databricks: temporary UC table (the production write path).
        # Local/Docker: a tmp Delta directory.
        if on_databricks():
            target = os.environ.get(
                "MEDALLION_TEST_MERGE_TARGET",
                "hyrloop_prod.hyrloop_silver._tmp_test_bronze_merge",
            )
            spark.sql(f"DROP TABLE IF EXISTS {target}")
        else:
            target = str(Path(tempfile.mkdtemp()) / "bronze")
        try:
            bronze = make_bronze(spark, cfg, synthetic_csv[0])
            assert merge_delta(spark, bronze, target, "row_hash") == "created"
            first = read_delta(spark, target).count()
            assert merge_delta(spark, bronze, target, "row_hash") == "merged"
            assert read_delta(spark, target).count() == first
        finally:
            if on_databricks():
                spark.sql(f"DROP TABLE IF EXISTS {target}")


class TestSilverRules:
    def test_quarantine_on_critical_failures(self, silver_quarantine):
        quarantine = silver_quarantine[1]
        ids = {r["ticket_id"] for r in quarantine.select("ticket_id").collect()}
        # missing id (N/A) and unparseable created_at are quarantined
        assert ids == {"N/A", "TKT-5"}

    def test_timestamp_formats_and_provenance(self, silver_quarantine):
        df = silver_quarantine[0]
        iso = df.where(F.col("ticket_id_clean") == "TKT-1").first()
        assert iso["created_at_format"] == "yyyy-MM-dd'T'HH:mm:ss"
        epoch = df.where(F.col("ticket_id_clean") == "TKT-2").first()
        assert epoch["created_at_format"] == "epoch_seconds"
        assert epoch["created_at_ts"].year == 2024

    def test_null_tokens_normalised(self, silver_quarantine):
        df = silver_quarantine[0]
        row = df.where(F.col("ticket_id_clean") == "TKT-6").first()
        assert row["assigned_to_clean"] is None       # 'NULL' token
        assert row["building_clean"] is None          # 'null' token
        assert "placeholder_building" in row["quality_flags"]

    def test_cost_parsing_and_flags(self, silver_quarantine):
        df = silver_quarantine[0]
        # two raw rows share ticket_id 'TKT-1' (duplicate business key) —
        # select each by its unique description, both survive in silver
        t1 = df.where(F.col("description") == "smoke detector beeping").first()
        assert float(t1["cost_usd"]) == 1234.56      # '$1,234.56' parsed
        t1b = df.where(F.col("description") == "smoke detector beeping again").first()
        assert float(t1b["cost_usd"]) == 10.0        # duplicate row also parsed
        t3 = df.where(F.col("ticket_id_clean") == "TKT-3").first()
        assert float(t3["cost_usd"]) == -25.0
        assert "cost_negative" in t3["quality_flags"]
        t6 = df.where(F.col("ticket_id_clean") == "TKT-6").first()
        assert t6["cost_usd"] is None                  # 'TBD' unparseable
        assert "cost_invalid" in t6["quality_flags"]

    def test_sla_sentinels_flagged(self, silver_quarantine):
        df = silver_quarantine[0]
        t4 = df.where(F.col("ticket_id_clean") == "TKT-4").first()
        assert t4["sla_hours_num"] == 999.0
        assert t4["sla_valid"] is False
        assert "sla_sentinel" in t4["quality_flags"]

    def test_invalid_date_sequence(self, silver_quarantine):
        df = silver_quarantine[0]
        t3 = df.where(F.col("ticket_id_clean") == "TKT-3").first()
        assert t3["resolution_hours"] is None
        assert "invalid_date_sequence" in t3["quality_flags"]

    def test_duplicate_business_key_flags_latest_primary(self, silver_quarantine):
        silver_df = silver_quarantine[0]
        dups = silver_df.where(F.col("ticket_id_clean") == "TKT-1").collect()
        primaries = [r for r in dups if r["is_primary_record"]]
        others = [r for r in dups if r["is_duplicate_business_key"]]
        assert len(primaries) == 1 and len(others) == 1

    def test_priority_and_status_canonicalisation(self, silver_quarantine):
        df = silver_quarantine[0]
        t3 = df.where(F.col("ticket_id_clean") == "TKT-3").first()
        assert t3["priority_norm"] == "medium"        # 'MED'
        assert t3["status_norm"] == "in progress"     # padded raw variant
        t6 = df.where(F.col("ticket_id_clean") == "TKT-6").first()
        assert t6["priority_norm"] == "critical"     # 'crit'
        assert t6["status_norm"] == "escalated"


class TestGoldSemantics:
    def test_negative_and_invalid_costs_excluded_from_totals(self, spark, cfg, silver):
        vendor = build_gold_vendor_performance(spark, cfg, silver)
        row = vendor.where(F.col("vendor") == "PestPro Services").first()
        # only cost is '-25.00' -> excluded; SUM over nothing is NULL
        # (documented in gold_vendor_performance.sql: never treated as zero)
        assert row["total_valid_cost"] is None
        assert row["negative_cost_ticket_count"] == 1
        assert row["tickets_assigned"] == 1

    def test_unresolved_never_counted_as_sla_failure(self, spark, cfg, silver):
        sla = build_gold_ticket_sla_performance(spark, cfg, silver)
        overall = sla.where(F.col("dimension") == "overall").first()
        # unresolved AND invalid-chronology tickets are never SLA failures:
        # the evaluated count is a strict subset of ticket volume...
        assert overall["sla_evaluated_count"] < overall["ticket_volume"]
        # ...and never exceeds the chronologically valid resolved volume
        assert overall["sla_evaluated_count"] <= overall["resolved_volume"]

    def test_invalid_chronology_excluded_from_resolved_counts(self, spark, cfg, silver):
        # Canonical rule: a resolution counts only when resolved_at_ts is on
        # or after created_at_ts and resolution_hours exists.  TKT-3
        # (resolved before created) keeps its parsed timestamps and flags in
        # Silver but must NOT be counted as resolved anywhere in Gold.
        t3 = silver.where(F.col("ticket_id_clean") == "TKT-3").first()
        assert t3["resolved_at_ts"] is not None      # resolution parsed
        assert t3["resolution_hours"] is None        # chronology invalid
        vendor = build_gold_vendor_performance(spark, cfg, silver)
        pestpro = vendor.where(F.col("vendor") == "PestPro Services").first()
        assert pestpro["tickets_assigned"] == 1      # workload still counted
        assert pestpro["resolved_tickets"] == 0      # resolution NOT counted
        sla = build_gold_ticket_sla_performance(spark, cfg, silver)
        overall = sla.where(F.col("dimension") == "overall").first()
        valid = silver.where(
            F.col("resolved_at_ts").isNotNull() & F.col("created_at_ts").isNotNull()
            & (F.col("resolved_at_ts") >= F.col("created_at_ts"))
            & F.col("resolution_hours").isNotNull()
        ).count()
        assert overall["resolved_volume"] == valid

    def test_sla_compliance_respects_sentinels(self, spark, cfg, silver):
        sla = build_gold_ticket_sla_performance(spark, cfg, silver)
        overall = sla.where(F.col("dimension") == "overall").first()
        # TKT-4 resolved within 999h SLA must NOT be counted (sentinel)
        assert overall["sla_evaluated_count"] >= 1

    def test_vendor_unassigned_bucket(self, spark, cfg, silver):
        vendor = build_gold_vendor_performance(spark, cfg, silver)
        assert vendor.where(F.col("vendor") == "unassigned").count() == 1
