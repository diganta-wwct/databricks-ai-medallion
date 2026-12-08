"""Validation driver for the gold metric correction (canonical resolution rule).

Runs on Databricks serverless (runAsset or notebook %run).  Steps:
  1. refresh the three gold materialized views via the pipeline gold stage
     (CREATE OR REFRESH from sql/gold/*.sql) — twice, proving idempotency;
  2. re-apply the Unity Catalog metadata comments (refresh-safe order);
  3. run the reconciliation checks (silver vs gold, valid-resolution counts,
     rate algebra, SLA-denominator equivalence, comment preservation);
  4. run the full pytest suite (pure + Spark) with fresh module imports.

Bronze and Silver are never modified: gold MVs are full rebuilds from their
definitions, so repeated refreshes cannot double-count by construction.
"""
from __future__ import annotations

import contextlib
import io
import os
import sys
from argparse import Namespace

REPO = os.environ.get(
    "MEDALLION_REPO_ROOT",
    "/Workspace/Users/digantapurkait@gmail.com/hyperloop/databricks-ai-medallion",
)
os.environ["MEDALLION_REPO_ROOT"] = REPO
os.environ["MEDALLION_ENV"] = "dev"
os.environ.pop("OPENAI_API_KEY", None)
sys.path.insert(0, REPO)
os.chdir(REPO)
sys.dont_write_bytecode = True

for k in [k for k in list(sys.modules) if k.startswith(("src", "tests")) or k.endswith("conftest")]:
    del sys.modules[k]

S = "hyrloop_prod.hyrloop_silver"
G = "hyrloop_prod.hyrloop_gold"
TABLES = ["gold_ticket_sla_performance", "gold_building_operations", "gold_vendor_performance"]


def q(sql: str):
    return spark.sql(sql).collect()


def snap():
    return {t: spark.table(f"{G}.{t}").count() for t in TABLES}


# ---------------------------------------------------------------- 1. refresh x2
from src.pipeline.orchestrator import run_pipeline  # noqa: E402

args = Namespace(command="run", env="dev", source=None, stages="gold",
                 skip_agents=False, approve_pending=False, log_level="WARNING")

rc1 = run_pipeline(args)
s1 = snap()
rc2 = run_pipeline(args)
s2 = snap()
print(f"[refresh] run1 exit={rc1} rows={s1}")
print(f"[refresh] run2 exit={rc2} rows={s2}")
print(f"[refresh] idempotent: {s1 == s2}")

# ------------------------------------------------- 2. UC metadata comments
CANON = ("Chronologically valid resolution: resolved_at_ts and created_at_ts "
         "present, resolved_at_ts >= created_at_ts, resolution_hours present.")
COMMENTS = [
    f"COMMENT ON TABLE {G}.gold_vendor_performance IS 'Vendor-level performance: workload, resolution rate and speed, valid-cost totals (negative/missing/invalid costs counted separately, never as zero), and SLA compliance. Tickets with no assignee are bucketed as vendor unassigned — a workload bucket, NOT a vendor: exclude it from vendor rankings. Resolved counts and rates use only chronologically valid resolutions ({CANON}); resolved-before-created source anomalies are excluded from resolved counts and rates but remain in workload and cost metrics.'",
    f"COMMENT ON COLUMN {G}.gold_vendor_performance.resolved_tickets IS '{CANON} Excludes resolved-before-created source anomalies; those records stay in workload and cost metrics.'",
    f"COMMENT ON COLUMN {G}.gold_vendor_performance.resolution_rate IS 'Valid resolved tickets divided by all tickets assigned to the vendor. Denominator includes unresolved and invalid-chronology tickets (full workload).'",
    f"COMMENT ON COLUMN {G}.gold_vendor_performance.avg_resolution_hours IS 'Mean hours from creation to resolution over chronologically valid resolutions only; the distribution is long-tailed — report the median alongside this mean.'",
    f"COMMENT ON COLUMN {G}.gold_vendor_performance.sla_evaluated_count IS 'Tickets eligible for SLA evaluation: chronologically valid resolution AND usable sla_hours (sla_valid). Unresolved and invalid-chronology tickets never enter the SLA denominator.'",
    f"COMMENT ON TABLE {G}.gold_ticket_sla_performance IS 'Business-ready SLA performance by slice (overall, priority, category): volumes, resolution duration, SLA evaluated/compliant/breach counts and rates. SLA is evaluated only on chronologically valid resolutions ({CANON}) with a usable sla_hours; unresolved tickets are never counted as SLA breaches and resolved-before-created anomalies are excluded from resolved volume and the SLA denominator.'",
    f"COMMENT ON COLUMN {G}.gold_ticket_sla_performance.resolved_volume IS '{CANON} Excludes resolved-before-created source anomalies.'",
    f"COMMENT ON COLUMN {G}.gold_ticket_sla_performance.avg_resolution_hours IS 'Mean hours from creation to resolution over chronologically valid resolutions only; the distribution is long-tailed — report the median alongside this mean.'",
    f"COMMENT ON COLUMN {G}.gold_ticket_sla_performance.sla_evaluated_count IS 'Tickets eligible for SLA evaluation: chronologically valid resolution AND usable sla_hours (sla_valid). Unresolved and invalid-chronology tickets never enter the SLA denominator.'",
    f"COMMENT ON TABLE {G}.gold_building_operations IS 'Building-level operations: volume, resolution, open backlog, top-3 recurring issue categories and an operational-hotspot flag (ticket volume at or above the 80th percentile of buildings). Tickets with a missing or unusable building are excluded from building attribution. Resolved volume counts only chronologically valid resolutions ({CANON}); invalid-chronology records stay in Silver and still count in ticket volume.'",
    f"COMMENT ON COLUMN {G}.gold_building_operations.resolved_volume IS '{CANON} Excludes resolved-before-created source anomalies; those records still count in ticket volume.'",
    f"COMMENT ON COLUMN {G}.gold_building_operations.avg_resolution_hours IS 'Mean hours from creation to resolution over chronologically valid resolutions only; the distribution is long-tailed — report the median alongside this mean.'",
    f"COMMENT ON COLUMN {S}.tickets_silver.resolution_hours IS 'Hours from creation to resolution; NULL for unresolved or invalid resolutions (including resolved-before-created anomalies, which remain in the data with their timestamps).'",
]
for c in COMMENTS:
    spark.sql(c)
print(f"[comments] applied {len(COMMENTS)} statements")

# --------------------------------------------------------- 3. reconciliation
silver_primary = q(f"SELECT COUNT(*) n FROM {S}.tickets_silver WHERE is_primary_record")[0]["n"]
silver_any_resolved = q(f"SELECT COUNT(*) n FROM {S}.tickets_silver WHERE is_primary_record AND resolved_at_ts IS NOT NULL")[0]["n"]
silver_valid = q(f"""SELECT COUNT(*) n FROM {S}.tickets_silver WHERE is_primary_record
  AND resolved_at_ts IS NOT NULL AND created_at_ts IS NOT NULL
  AND resolved_at_ts >= created_at_ts AND resolution_hours IS NOT NULL""")[0]["n"]
silver_invalid = q(f"""SELECT COUNT(*) n FROM {S}.tickets_silver WHERE is_primary_record
  AND resolved_at_ts IS NOT NULL AND resolved_at_ts < created_at_ts""")[0]["n"]
old_sla_eval = q(f"SELECT COUNT(*) n FROM {S}.tickets_silver WHERE is_primary_record AND resolution_hours IS NOT NULL AND sla_valid")[0]["n"]
new_sla_eval = q(f"""SELECT COUNT(*) n FROM {S}.tickets_silver WHERE is_primary_record
  AND resolved_at_ts IS NOT NULL AND created_at_ts IS NOT NULL
  AND resolved_at_ts >= created_at_ts AND resolution_hours IS NOT NULL AND sla_valid""")[0]["n"]
print(f"[silver] primary={silver_primary} any_resolved={silver_any_resolved} valid_resolved={silver_valid} invalid_chronology={silver_invalid}")
print(f"[sla denominator] old_expr={old_sla_eval} canonical={new_sla_eval} (equal => SLA metrics unchanged)")

vr = q(f"SELECT SUM(tickets_assigned) assigned, SUM(resolved_tickets) resolved, SUM(CASE WHEN vendor='unassigned' THEN tickets_assigned ELSE 0 END) unassigned_wl FROM {G}.gold_vendor_performance")[0]
sla_o = q(f"SELECT ticket_volume, resolved_volume, sla_evaluated_count, sla_compliant_count, sla_breach_count, sla_compliance_rate FROM {G}.gold_ticket_sla_performance WHERE dimension='overall'")[0]
bld = q(f"SELECT SUM(ticket_volume) tv, SUM(resolved_volume) rv FROM {G}.gold_building_operations")[0]
print(f"[gold vendor] assigned={vr['assigned']} valid_resolved={vr['resolved']} unassigned_workload={vr['unassigned_wl']}")
print(f"[gold sla overall] volume={sla_o['ticket_volume']} resolved={sla_o['resolved_volume']} evaluated={sla_o['sla_evaluated_count']} compliant={sla_o['sla_compliant_count']} breach={sla_o['sla_breach_count']} rate={sla_o['sla_compliance_rate']}")
print(f"[gold building] volume={bld['tv']} valid_resolved={bld['rv']}")

rows = q(f"SELECT vendor, tickets_assigned, resolved_tickets, resolution_rate, avg_resolution_hours FROM {G}.gold_vendor_performance ORDER BY tickets_assigned DESC")
print("[vendor table after correction]")
for r in rows:
    print(f"  {r['vendor']:>20}  assigned={r['tickets_assigned']:>5}  valid_resolved={r['resolved_tickets']:>5}  rate={r['resolution_rate']}  avg_h={r['avg_resolution_hours']}")

comments_ok = q(f"""SELECT COUNT(*) n FROM system.information_schema.tables
  WHERE table_catalog='hyrloop_prod' AND table_schema='hyrloop_gold'
  AND table_name IN ('gold_vendor_performance','gold_ticket_sla_performance','gold_building_operations')
  AND comment IS NOT NULL""")[0]["n"]

checks = {
    "silver primary record count unchanged (10250)": silver_primary == 10250,
    "invalid chronology count = 1866 (preserved in silver)": silver_invalid == 1866,
    "any_resolved - valid_resolved == 1866 (exclusion proven)": (silver_any_resolved - silver_valid) == 1866,
    "gold vendor population == silver primary": vr["assigned"] == silver_primary,
    "gold vendor valid resolved == silver valid (all 3 MVs consistent)": vr["resolved"] == silver_valid,
    "unassigned workload kept separate (3092)": vr["unassigned_wl"] == 3092,
    "SLA overall volume == silver primary": sla_o["ticket_volume"] == silver_primary,
    "SLA overall resolved == silver valid": sla_o["resolved_volume"] == silver_valid,
    "SLA evaluated denominator unchanged (old==canonical)": old_sla_eval == new_sla_eval,
    "building volume == silver primary": bld["tv"] == silver_primary,
    "building valid resolved == silver valid": bld["rv"] == silver_valid,
    "MV row counts identical across both refreshes": s1 == s2,
    "all 3 gold MV table comments present after refresh": comments_ok == 3,
}
for r in rows:
    checks[f"rate algebra: {r['vendor']}"] = r["resolution_rate"] == round(r["resolved_tickets"] / r["tickets_assigned"], 4)
un_row = next((r for r in rows if r["vendor"] == "unassigned"), None)
checks["unassigned row identifiable (workload bucket)"] = un_row is not None
checks["unassigned not fastest-by-valid-rate vs top vendor"] = (
    un_row is None or un_row["avg_resolution_hours"] is None
    or un_row["resolution_rate"] < max(r["resolution_rate"] for r in rows if r["vendor"] != "unassigned")
)

for name, ok in checks.items():
    print(f"[check] {'PASS' if ok else 'FAIL'}  {name}")
print(f"[summary] {sum(bool(v) for v in checks.values())}/{len(checks)} checks passed")

# ------------------------------------------------------------- 4. pytest suite
import pytest  # noqa: E402

buf = io.StringIO()
with contextlib.redirect_stdout(buf), contextlib.redirect_stderr(buf):
    prc = pytest.main(["tests/", "-q", "--no-header", "--color=no", "--tb=short",
                       "-rf", "-p", "no:cacheprovider"])
lines = [ln for ln in buf.getvalue().splitlines() if ln.strip()]
print(f"[pytest] exit={prc} -> {lines[-1] if lines else 'no output'}")
print("[pytest] ---- full tail (last 80 lines) ----")
for ln in lines[-80:]:
    print(ln)
