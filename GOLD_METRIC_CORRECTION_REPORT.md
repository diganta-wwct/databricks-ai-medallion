# Gold Metric Correction & Genie Alignment Report

**Date:** 2026-08-20 (correction applied post-validation audit)
**Scope:** Targeted correction of a confirmed semantic inconsistency in the three Gold
materialized views — no Bronze/Silver changes, no architecture changes, no source
records deleted.

## 0. Executive summary

A read-only audit confirmed that **1,866 primary Silver records have
`resolved_at_ts` earlier than `created_at_ts`** (chronologically impossible
resolutions). Silver already nulls their `resolution_hours` (0 negative durations
exist), but Gold counted them in resolved volumes, resolved counts and resolution
rates — while its duration metrics silently excluded them. The result was a
~1.5× overstatement of every resolution rate (reported 50–54% vs. true 31.7–37.1%)
and an internally inconsistent Gold layer.

The fix establishes one **canonical resolution rule**, applies it in all three
Gold MV definitions and their PySpark twins, refreshes the MVs (twice, proving
idempotency), re-grounds Unity Catalog metadata and the Genie agent, and passes
all reconciliation checks (23/23), the full test suite (59/59) and all five Genie
validation benchmarks (5/5 at score 100).

## 1. Canonical resolution rule

> A ticket qualifies as a **chronologically valid resolution** only when:
> `resolved_at_ts IS NOT NULL AND created_at_ts IS NOT NULL`
> `AND resolved_at_ts >= created_at_ts AND resolution_hours IS NOT NULL`

This single definition is now used consistently across `gold_vendor_performance`,
`gold_ticket_sla_performance` and `gold_building_operations`. Silver is untouched:
all 1,866 anomaly records remain with their timestamps, quality flags
(`invalid_date_sequence`) and quarantine semantics; valid durations are unchanged.

## 2. Before and after metrics

### 2.1 Vendor performance (`gold_vendor_performance`)

| vendor | assigned | resolved (before) | resolved (after, valid) | rate before | rate after | avg_resolution_hours |
|---|---:|---:|---:|---:|---:|---:|
| unassigned* | 3,092 | 1,609 | 1,038 | 52.0% | 33.6% | 4,900.2 (unchanged) |
| maintenance team | 1,076 | 555 | 348 | 51.6% | 32.3% | 5,195.4 (unchanged) |
| vendor tech | 1,046 | 527 | 349 | 50.4% | 33.4% | 5,207.5 (unchanged) |
| ABC Mechanical | 1,037 | 561 | 367 | 54.1% | 35.4% | 5,021.9 (unchanged) |
| overnight crew | 1,006 | 523 | 344 | 52.0% | 34.2% | 5,169.2 (unchanged) |
| PestPro Services | 1,001 | 509 | 322 | 50.9% | 32.2% | 5,240.3 (unchanged) |
| Joe (in-house) | 997 | 499 | 316 | 50.1% | 31.7% | 5,175.0 (unchanged) |
| CityWide Electric | 995 | 536 | 369 | 53.9% | **37.1%** | 5,259.6 (unchanged) |

\* The `unassigned` row is a **workload bucket, not a vendor** — it is kept
separately identifiable (3,092 assigned tickets) and excluded from vendor rankings
(enforced via MV comments + agent instructions).

- Valid-resolved totals: **5,319 → 3,453** (exactly 5,319 − 1,866 = 3,453; all
  1,866 invalid-chronology records excluded).
- Average resolution hours are **unchanged** — they were always computed over
  non-null durations only; gold averages still match Silver valid-only averages
  to the decimal.
- Ranking by valid rate: **CityWide Electric (37.1%) > ABC Mechanical (35.4%) >
  overnight crew (34.2%)** — the pre-correction ranking by inflated rates was
  different (ABC first, CityWide second).
- Vendor speed (medians, hours, valid resolutions only): maintenance team 4,691 ·
  vendor tech 4,718 · ABC 4,746 · PestPro 4,820 · overnight crew 4,829 ·
  CityWide 4,965 · Joe 5,051 — spread is noise on a distribution where every
  vendor's median is ~195 days; no vendor meaningfully outperforms on speed.

### 2.2 SLA performance (`gold_ticket_sla_performance`, overall slice)

| metric | before | after |
|---|---:|---:|
| ticket_volume | 10,250 | 10,250 (unchanged) |
| resolved_volume | 5,319 | **3,453** |
| sla_evaluated_count | 2,056 | 2,056 (unchanged) |
| sla_compliant_count | 8 | 8 (unchanged) |
| sla_breach_count | 2,048 | 2,048 (unchanged) |
| sla_compliance_rate | 0.39% | 0.39% (unchanged) |

SLA metrics did not move: the previous SLA eligibility expression
(`resolution_hours IS NOT NULL AND sla_valid`) is exactly equivalent to the
canonical rule on this data (verified: both denominators = 2,056), so the
correction only makes the predicate explicit and documented. Unresolved tickets
were never SLA failures and remain excluded; invalid-chronology records never
entered the evaluated denominator.

### 2.3 Building operations (`gold_building_operations`)

- `ticket_volume` per building: **unchanged** (total 10,250; invalid-chronology
  records still count in volume and backlog by design).
- `resolved_volume`: total **5,319 → 3,453**; new leaders by valid resolved
  volume: Remote Site Beta 238, Building 3 217, Data Center 1 215.
- `open_ticket_backlog`, recurring categories, hotspot flag: unchanged.

## 3. SQL and code changes (minimal, targeted)

All changes replace the old predicate (`resolved_at_ts IS NOT NULL` /
`resolution_hours IS NOT NULL AND sla_valid`) with an explicit computed flag in
the MV base CTE and a shared helper in Python:

- `sql/gold/gold_vendor_performance.sql` — `is_valid_resolution` flag;
  `resolved_tickets`, `resolution_rate` numerator, `sla_evaluated_count`,
  `sla_compliant_count`, `sla_compliance_rate` now use it. Cost columns, workload
  counts and averages untouched. Header documents the canonical rule and the
  unassigned-not-a-vendor rule.
- `sql/gold/gold_ticket_sla_performance.sql` — same flag; `resolved_volume` and
  all SLA count/rate expressions use it (results unchanged, predicate now
  explicit). Stale `CREATE TABLE` header note replaced with the MV refresh path.
- `sql/gold/gold_building_operations.sql` — same flag; `resolved_volume` uses
  it. Volume, backlog, recurring categories and hotspot logic untouched.
- `src/pipeline/gold.py` — new `_is_valid_resolution()` helper (canonical
  predicate); `build_gold_vendor_performance` (resolved_tickets, sla_evaluated),
  `_sla_frame`/`build_gold_ticket_sla_performance` (resolved_volume, evaluated)
  and `build_gold_building_operations` (resolved_volume) updated identically;
  module docstring documents the rule.
- `tests/test_pipeline_spark.py` — `test_unresolved_never_counted_as_sla_failure`
  re-asserted under the corrected semantics (the old assertion relied on the
  invalid-chronology ticket inflating resolved volume); added
  `test_invalid_chronology_excluded_from_resolved_counts` (PestPro's TKT-3:
  workload counted, resolution not; SLA resolved volume == canonical count).
- `sql/catalog_comments.sql` — 13 COMMENT statements updated to mirror the live
  catalog (below); `scripts/validate_gold_correction.py` added as the
  reproducible validation driver.

Bronze, Silver transforms, agents, orchestrator and job wiring: **no changes**.

## 4. Materialized view refresh results

- Refresh executed through the production gold stage (`run_pipeline(stages="gold")`),
  which applies `CREATE OR REFRESH MATERIALIZED VIEW` from the edited
  `sql/gold/*.sql` — the same path as every pipeline run.
- Ran **twice back-to-back**: identical row counts both times
  (vendor 8, SLA 17, building 17) → **no double counting; refresh is idempotent**
  (full rebuild semantics).
- No tables dropped; permissions untouched; MV comments verified present after
  refresh (all 3 gold tables have comments in `system.information_schema`).
- Audit lineage: the refreshes appear in `pipeline_audit` as normal gold-stage
  runs.

## 5. Reconciliation evidence (23/23 checks passed)

1. **Silver unchanged:** 10,250 primary records; 1,866 invalid-chronology records
   preserved with flags; 5,319 parsed resolutions; valid resolutions = 3,453.
2. **Exclusion proven:** 5,319 − 3,453 = 1,866 exactly — every invalid-chronology
   record excluded from valid resolved counts.
3. **Population reconciliation:** vendor MV `tickets_assigned` = 10,250; SLA MV
   overall `ticket_volume` = 10,250; building MV `ticket_volume` = 10,250 — all
   equal Silver primary count.
4. **Valid resolved reconciliation:** all three MVs agree at 3,453 and equal the
   Silver-side canonical count.
5. **Rate algebra:** for every vendor row, `resolution_rate == round(resolved /
   tickets_assigned, 4)` (8/8 rows).
6. **Unassigned:** row present and identifiable (3,092 workload tickets), never
   the top performer among rows, excluded from vendor rankings by instruction.
7. **Averages unchanged:** vendor `avg_resolution_hours` identical to pre-change
   values (e.g. ABC 5,021.867, CityWide 5,259.562) and equal to Silver valid-only
   averages.
8. **SLA consistency:** old vs canonical SLA denominators both 2,056 → SLA
   metrics unchanged; overall compliance 8/2,056 = 0.39%.
9. **Idempotency:** two consecutive refreshes → identical row counts and metrics.
10. **Test suite:** **59/59 passed** (58 pre-existing — with the one
    old-semantics assertion updated — plus the new canonical-rule regression
    test).

## 6. Unity Catalog metadata updates

13 COMMENT statements re-applied live and mirrored in `sql/catalog_comments.sql`
(existing useful descriptions retained):

- **Canonical rule** documented on every resolved-count column
  (`resolved_tickets`, both `resolved_volume` columns) and in all three MV
  table comments.
- **Resolution-rate numerator/denominator** on `resolution_rate` (valid resolved
  ÷ all assigned; denominator includes unresolved and invalid-chronology
  workload).
- **Unassigned treatment** in the vendor table comment (workload bucket, not a
  vendor, excluded from rankings).
- **Invalid-chronology treatment** in all three table comments and
  `tickets_silver.resolution_hours` (NULL for anomalies; records retained).
- **Mean vs median** guidance on all three `avg_resolution_hours` columns
  (long-tailed distribution; report the median alongside the mean).

## 7. Genie agent instruction changes (room: Hyperloop Ticket Operations Agent)

Added a canonical measurement-rules block to the agent instructions:

1. **Never rank unassigned tickets as vendors** — the `unassigned` row is a
   workload bucket; report it separately if relevant.
2. **Use only chronologically valid resolutions** for resolved counts and
   resolution rates; exclude invalid-chronology records from resolved counts.
3. **Report median and average resolution duration together** (long tail).
4. **Distinguish workload, resolution count and resolution rate** — never mix
   the three.
5. **Explain the denominator for every percentage** (resolution rate ÷ assigned;
   SLA compliance ÷ evaluated only).

Five benchmark questions with expected SQL were authored and run against the
agent (agent mode): **5/5 passed, score 100, no manual review**. Generated SQL
inspected for each:

- *"Highest valid resolution rate"* → queried the corrected MV with
  `WHERE vendor != 'unassigned'`; answered CityWide Electric 37.1% (369/995) and
  explained the chronologically-valid numerator in prose.
- *"Lowest median resolution time"* → went beyond the benchmark: computed
  `PERCENTILE_CONT(0.5)` from Silver **with the canonical
  `resolved_at_ts >= created_at_ts` filter**, excluded unassigned, and reported
  mean alongside median with an explicit long-tail caveat. Winner: maintenance
  team at 4,691h; noted the ~360h spread across vendors is not meaningful.
- *"Percentage of invalid resolution chronology"* → 1,866 / 10,250 =
  **18.2%**, correctly describing these as source anomalies excluded from
  resolved counts but retained in workload/cost metrics.
- *"Largest valid resolved building volume"* → corrected building MV; Remote
  Site Beta 238, Building 3 217, Data Center 1 215.
- *"Overall SLA compliance rate"* → **0.39% (8 of 2,056 evaluated)**, 2,048
  breaches, with the evaluated-only denominator stated.

## 8. Remaining limitations

- **The 18.2% invalid-chronology anomaly rate is a source-data defect.** The
  correction excludes these records from resolution metrics, but the root cause
  (resolved timestamps before creation in the source CSV) can only be fixed at
  the source system. Until then, resolution rates are computed on the ~82% of
  tickets with usable timestamps and should be read as such.
- **Resolution durations remain genuinely long-tailed** (median ≈ 4,700h ≈ 195
  days; P90 ≈ 10,000h; 96% exceed 336h). Vendor speed comparisons on mean are
  not meaningful; the agent is instructed to lead with the median, but human
  consumers should know this too.
- **SLA compliance of 0.39% is real, not a bug** — it reflects months-long
  actual resolutions against SLA windows of ≤336h. Only 2,056 of 10,250 tickets
  are even SLA-evaluable; investigate SLA definitions at the business level if
  this figure is unexpected.
- **The unassigned bucket (3,092 tickets, ~30% of workload)** has no assignee in
  source data. Its valid resolution rate (33.6%) sits mid-pack after the
  correction; it remains a data-completeness concern rather than a vendor
  performance signal.
- **Genie grounding depends on comments + instructions staying aligned with the
  MV definitions** — `sql/catalog_comments.sql` and the benchmark set (5
  questions) are the regression harness for that alignment; extend them before
  any future Gold semantic change.

## 9. Reproducibility

- Validation driver: `scripts/validate_gold_correction.py` (refresh ×2, comment
  re-application, 23 reconciliation checks, full pytest suite) — run on serverless
  via the workspace.
- Comment statements: `sql/catalog_comments.sql` (idempotent).
- MV definitions: `sql/gold/*.sql` (single source of truth, refreshed by the
  pipeline gold stage and the Lakeflow job's gold task).
