# Medallion Pipeline — Validation Report

**Date:** 2026-12-06  
**Environment:** Databricks serverless compute (Spark Connect, in-process pipeline execution)  
**Target catalog:** `hyrloop_prod` → `hyrloop_raw` (bronze), `hyrloop_silver` (silver + audits + profile), `hyrloop_gold` (gold)  
**Agent mode:** deterministic fallback (no real OpenAI key; failure paths tested with a bogus key — see §5)

---

## 1. Verdict

**PASS with two documented environment findings** (§8). All data-integrity, idempotency,
anti-hallucination, reconciliation, failure-isolation and test-suite gates that are
executable on this runtime were executed and passed. Two gates could not be executed
here (§9) and are explicitly marked NOT EXECUTED.

---

## 2. Verified table inventory (Unity Catalog)

Executed via `system.information_schema.tables`:

| Schema | Table | Row count (verified) |
| --- | --- | --- |
| `hyrloop_raw` | `tickets_bronze` | 10,280 (10,280 distinct `row_hash`; 1 deterministic `ingestion_batch_id`) |
| `hyrloop_silver` | `tickets_silver` | 10,250 primary records |
| `hyrloop_silver` | `tickets_quarantine` | 30 |
| `hyrloop_silver` | `ticket_classification` | 10,139 (all `is_fallback=true`) |
| `hyrloop_silver` | `bronze_column_profile` | 51 (17 columns × 3 profiling executions) |
| `hyrloop_silver` | `pipeline_audit` | every stage/run combination present incl. a `failed` row |
| `hyrloop_silver` | `agent_audit` | 7 (see §6 provenance) |
| `hyrloop_gold` | `gold_ticket_sla_performance` (**MATERIALIZED VIEW**) | 17 |
| `hyrloop_gold` | `gold_vendor_performance` (**MATERIALIZED VIEW**) | 8 |
| `hyrloop_gold` | `gold_building_operations` (**MATERIALIZED VIEW**) | 17 |

No-loss check: bronze 10,280 = raw CSV 10,280 rows; silver 10,250 + 30 quarantined = 10,280.

## 3. Anti-hallucination (semantic agent)

* Extracted buildings **not in the Silver building vocabulary: 0** (17 distinct
  extracted = 17 distinct Silver buildings).
* 4,261 extracted rooms checked against expected room/location patterns: **0 outside**.
* Entity floors enforced below the confidence threshold (entities nulled), low-confidence
  rows kept with status, nothing silently dropped.

## 4. Gold ↔ Silver reconciliation (exact matches)

| Check | Silver | Gold | Match |
| --- | --- | --- | --- |
| Primary ticket volume | 10,250 | SLA overall = vendor sum = building sum = 10,250 | ✔ |
| Valid cost total | $38,365,957.76 | $38,365,957.76 | ✔ |
| Negative-cost tickets | 192 | 192 | ✔ |
| Missing/invalid cost tickets | 3,606 | 3,606 | ✔ |
| Unresolved tickets | 4,931 | ticket_volume − resolved_volume = 4,931 | ✔ |

SLA semantics: only 2,056 of 5,319 resolved tickets evaluated (sentinel/unusable SLA
excluded); unresolved tickets never counted as failures.

## 5. Agent failure isolation (executed with a bogus OpenAI key)

Real `AuthenticationError 401` in 0.3s (non-transient — no retry burn):

1. **Data-quality agent:** stage audited `failed` with the 401 message; exception re-raised
   → pipeline aborts **before** Silver/Gold run; Silver/Gold rows unchanged
   (10,250 / 17 / 17 / 8 before and after).
2. **Semantic agent, warm cache:** 4,606/4,606 cache hits, **zero LLM calls**, zero failures —
   the cache-first design shields against key rotation when warm.
3. **Semantic agent, cold cache:** every batch (50 rows each) failed; rows marked
   `classification_status='failed'` with the 401 reason; stage completed; agent audit
   `partial_failure`, 0 tokens, $0.0 cost; **Silver/Gold unchanged**.
4. **Restoration:** one fallback re-run (4,606 cache hits) MERGEd good classifications back:
   3,995 classified + 6,144 low-confidence, all `is_fallback=true`, zero failed rows,
   Gold untouched.

## 6. Agent audit provenance (7 rows, all accounted for)

| Agent | is_fallback | model_name | Rows |
| --- | --- | --- | --- |
| `data_quality_agent` | true | `rule_based_fallback` | 2 |
| `semantic_classification_agent` | true | `rule_based_fallback` | 3 |
| `semantic_classification_agent` | false | `gpt-4o-mini` | 2 |

The two `is_fallback=false` rows are the §5 bogus-key test executions — correctly labelled
(LLM mode attempted, not fallback), 0 tokens / $0.0 cost recorded.

## 7. Test suites

* **Pure-Python suite:** 43/43 passed (exit 0).
* **Spark integration suite:** **15/15 passed** on this serverless runtime (exit 0), after
  making the suite portable: the synthetic CSV now materialises into a UC-volume scratch
  directory (override with `MEDALLION_TEST_VOLUME`) and the MERGE-idempotency test targets
  a temporary UC table (`MEDALLION_TEST_MERGE_TARGET`) on Databricks, a local tmp dir in
  Docker. Teardown verified: temp table dropped, scratch directory removed.
* Two test-harness bugs fixed (assertions, not pipeline code):
  (a) ambiguous `TKT-1` filter across the duplicate business key → now selects each row by
  its unique description; (b) `total_valid_cost` for a vendor with no valid costs is `NULL`,
  not `0.0` — per the documented rule in `sql/gold/gold_vendor_performance.sql` ("never
  treated as zero"). Production has zero such vendors (verified).

## 8. Findings

1. **`openai` package absent on serverless** (verified: `ModuleNotFoundError` from the
   `LLMClient` constructor when a key is set). Docker/requirements ship it, so local runs
   are unaffected; on Databricks without a notebook-scoped install the constructor raises
   instead of degrading to fallback. Recommendation: catch the import and degrade to
   fallback with a warning, or document the dependency for Databricks runs.
2. **NULL cost totals** for vendors whose tickets are all negative/invalid are the
   documented, intended semantics (SQL header comment); surfaced here for reviewer
   visibility since BI tools should handle NULL distinctly from 0.
3. Configuration overlays verified: no hardcoded identifiers, `dev.yaml` agent-cache path
   reverted to `semantic_cache.sqlite` after the cold-cache test (verified on disk).

## 9. Gates NOT EXECUTED on this runtime

* **Docker compose stack:** `docker: command not found` (exit 127) on serverless compute —
  no Docker daemon. Must be run on a workstation/container host.
* **Live LLM path with a real key:** no real `OPENAI_API_KEY` available in this session.
  The 401 failure path, cache behaviour, audit accounting and fallback labelling were all
  executed; genuine model output quality remains unverified.

## 10. Gold layer correction: materialized views (post-review fix)

The reviewer required Gold to be **materialized views** over the semantic Silver
tables (not plain Delta tables).  Executed and verified:

* Dropped the three gold tables; created `MATERIALIZED VIEW`s in
  `hyrloop_prod.hyrloop_gold` from the `sql/gold/*.sql` definitions — object
  types verified as `MATERIALIZED_VIEW` via `information_schema`.
* `src/pipeline/gold.py::build_gold` now executes `CREATE OR REFRESH
  MATERIALIZED VIEW` from those files on Databricks deployments (local Docker
  keeps plain Delta tables from the same builders — no MV support outside
  Databricks); audit metric keys unchanged.
* Gold stage executed via the pipeline: exit 0, `gold_generation` audit
  `success`, MV counts 17/17/8, MV↔Silver reconciliation exact (volume
  10,250 on all slices; valid cost $38,365,957.76).
* Full test suite re-run after the change: **58/58 passed** (43 pure + 15 Spark).

---

All numbers above were verified by direct SQL queries or executed test runs recorded in
this validation session; nothing is extrapolated.
