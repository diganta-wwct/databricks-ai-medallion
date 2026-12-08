# AI-Assisted Medallion Pipeline — Hyperloop Ticket Operations

## 1. Project Overview

This project implements a production-minded medallion architecture (Bronze → Silver → Gold) for a raw operational support-ticket dataset of ~10,280 rows × 13 columns, ingested as-is from an immutable source CSV. Deterministic PySpark/Delta code does all cleaning, typing and aggregation; two AI agents advise and enrich under strict validation and human-approval control, never executing anything themselves. On Databricks, the pipeline runs against Unity Catalog with the Gold layer as three materialized views, orchestrated by a 5-task Lakeflow job, and a Genie conversational agent serves the curated Gold/Silver tables to business users. The submission includes a full validation trail: 59/59 tests, exact Gold↔Silver reconciliation, idempotency proofs, and an audited semantic correction of the Gold resolution metrics.

## 2. Architecture

```mermaid
flowchart LR
    CSV[("raw_tickets.csv<br/>(UC volume — immutable)")] --> B[("Bronze<br/>tickets_bronze (Delta)")]
    B --> P["profiler"] --> DQ["AI Agent 1<br/>Data Quality & Schema<br/>(advisory, validated, approval-gated)"]
    DQ -->|approved rules| S[("Silver<br/>tickets_silver + quarantine<br/>(deterministic cleaning)")]
    S --> SA["AI Agent 2<br/>Semantic Classification<br/>(batched, cached)"]
    SA --> CL[("ticket_classification<br/>(joined by row_hash)")]
    S --> G[("Gold (materialized views)<br/>SLA · buildings · vendors")]
    G --> GENIE["Genie agent<br/>(conversational BI)"]
    B & S & G & DQ & SA -.-> AUD[("pipeline_audit · agent_audit")]
```

* **Bronze** — immutable, schema-on-read copy of the raw CSV; every row hashed (`row_hash`) and MERGE-deduplicated; never modified.
* **Silver** — deterministic, rule-driven cleaning (`src/quality/rules.py`, 15 registered rules): multi-format timestamps, canonical categories/priorities/statuses, typed costs, quality flags; unsafe rows quarantined, never deleted.
* **Gold** — three materialized views (Databricks) / Delta tables (local) rebuilt from primary Silver records: SLA performance, building operations, vendor performance.
* **Agents** — Data Quality (advisory, after Bronze profiling) and Semantic Classification (after Silver), both audited per execution.
* **Genie** — conversational interface over the three Gold MVs plus Silver tables, grounded by Unity Catalog comments and measurement rules.

## 3. AI Agent Assessment

| Agent | Purpose | Runs | Input → Output | Actual usefulness | Limitations / prefer deterministic |
|---|---|---|---|---|---|
| **Data Quality & Schema** | Reviews the Bronze profiling report; recommends Silver cleaning rules and schema changes | After Bronze profiling, before Silver | Profile JSON → validated recommendation list (Pydantic + allowlist + column-existence checks; approval gate `auto`/`manual`) | Advisory triage of messy-column findings (null rates, sentinels, format mixes) is faster than manually inspecting profiles; every suggestion is evidence-bound to the profile. No time measurements taken | Never executes; deterministic rule registry + tests enforce everything; a rule-based fallback produces labelled recommendations without an LLM |
| **Semantic Classification** | Extracts issue type/subtype, building/room entities and confidence from free-text descriptions | After Silver; MERGEs into `ticket_classification` on `row_hash` | `{id, description}` batches → typed, confidence-scored labels | Classifying 10,139 free-text descriptions into typed categories replaces reading every ticket manually (no per-ticket manual baseline was measured); warm reruns serve 4,606/4,606 descriptions from cache with zero LLM calls | Deterministic keyword fallback exists and was the mode actually used in the recorded Databricks runs (`is_fallback=true` labelled everywhere); genuine LLM output quality is unverified (see §8) |

**Representative samples** (grounded in the prompt contracts in `src/prompts/templates.py` and the test fixtures):

*Data Quality Agent* — input: profiling report fragment (`"cost": null_like_rate 0.20, numeric_castable 60/100`) → accepted output: `{"rule_id": "T-001", "target_column": "cost", "issue": "mixed formats", "suggested_transformation": "parse_cost_decimal", "severity": "warning", "business_rationale": "Unparseable costs must not enter vendor totals as zeros."}`. A suggestion like `"DROP TABLE tickets"` is rejected with an allowlist reason and kept in `rejected_recommendations`.

*Semantic Agent* — input: `"smoke detector beeping in Building 3"` → output: `{"issue_type": "fire_safety", "issue_subtype": "smoke_detector", "extracted_building": "Building 3", "extracted_room": null, "classification_confidence": 0.93, "classification_reason": "Text explicitly mentions a smoke detector and Building 3."}` (prompt worked example; the deterministic fallback maps the same text to `fire_safety`, test-verified). Entities below the 0.75 confidence floor are nulled — the agent never invents buildings.

**Prompt engineering**: both prompts demand strict JSON matching an explicit schema, enumerate allowed values, forbid inventing entities/executing code, and require evidence-citing reasons; outputs are validated after the call with Pydantic, allowlist and column-existence checks — LLM output is never trusted raw.

## 4. Scale Considerations — 100x (1M+ / 10M+ rows, daily incremental loads)

* **Incremental ingestion & checkpointing** — `ingestion_batch_id` (SHA-256 of filename + content) and per-row `row_hash` MERGEs already make reruns no-ops; at scale this becomes the checkpoint: only new content hashes produce new batches and only new rows merge. Bronze stays append-only.
* **Distributed processing & partitioning** — Silver/Gold already run as Spark jobs; at 100x, partition Delta by ingest date (and optionally building), size files into the 100MB–1GB range with optimized writes, and run Bronze→Silver as daily incremental (read new batch only) instead of full recompute.
* **LLM batching & caching** — classification is already batched (`batch_size`) with a SQLite cache keyed by description hash; at scale move the cache to a Delta/UC table and classify only *new or changed* descriptions — the 4,606/4,606 warm-cache rerun proves unchanged records cost zero calls.
* **Avoiding re-classification** — `description_hash` MERGE means edits to ticket text, not reprocessing, drive classification volume; late-arriving rows only pay for themselves.
* **Cost controls & model selection** — per-run token/cost accounting is already in `agent_audit`; keep the cheap model default, cap batch size, keep the rate limiter/backoff, and route by confidence (only low-confidence rows to human review).
* **Late-arriving data & backfills** — quarantine + quality flags make replayable corrections first-class; MVs refresh incrementally (`CREATE OR REFRESH`), so a backfilled Silver rebuilds Gold without drops.
* **Monitoring & approval gates** — `pipeline_audit`/`agent_audit` tables and the `manual` approval policy (`--approve-pending`) are the production hooks; at scale, alert on stage failures and fallback-rate spikes.

## 5. How to Run

**Prerequisites**: Docker (or Python 3.11+ venv); on Databricks: workspace repo access to the `hyrloop_prod` catalog. The raw dataset is **not committed** (see `data/README.md`): fetch it from the UC volume, or generate a synthetic equivalent.

Setup (once) — verified against `docker-compose.yml`:

```bash
cp .env.example .env        # OPENAI_API_KEY optional — without it both agents run labelled deterministic fallback
python scripts/generate_synthetic_data.py --rows 10000 --out data/raw_tickets.csv
                            # or fetch the real CSV from the UC volume — see data/README.md
docker compose build
```

1. **Primary command — run the complete project:**

   ```bash
   docker compose run --rm pipeline
   ```

   One container run executes the full pipeline (Bronze → profiling → DQ agent → Silver → semantic agent → Gold) and exits.

2. **Separate test command:**

   ```bash
   docker compose run --rm tests
   ```

3. **Expected result:** the primary command logs stage-by-stage input/output/rejected counts and writes Delta tables to `data/processed/`, agent artifacts to `artifacts/` and per-run audit rows — all volume-mounted, surviving container teardown. The test command runs the pytest suite (`59 passed` on the last executed run). The compose file defines no `up` workflow: its two services are independent one-shot commands, so `run --rm` (as documented in the file's header) is the correct form.

Local mode writes filesystem Delta (`config/envs/local.yaml`); on Databricks the same code targets Unity Catalog via `dev.yaml`, the notebooks in `databricks_notebooks/` run all stages, and the 5-task serverless job "AI-Assisted Medallion Pipeline" orchestrates it (verified).

**Honesty note**: the Docker commands above are verified against `docker-compose.yml` / `Dockerfile.py` (service names, env, volumes) but were **not executed for this submission** — no Docker daemon was available in the validating environment (`VALIDATION_REPORT.md` §9). All pipeline, test and reconciliation evidence in §6 comes from executed Databricks serverless runs. Live LLM mode is likewise unexecuted with a real key; the 401-failure, cache and fallback paths were executed with a bogus key.

## 6. Validation

* **Tests: 59/59 passed** (executed on Databricks serverless, this submission): 43 pure-Python (config, ids, rule registry, agent validation gates, cache, LLM client) + 16 Spark integration (Bronze hash/MERGE idempotency, every Silver rule on synthetic edge cases, Gold canonical semantics).
* **End-to-end (executed)**: Bronze 10,280 = raw CSV 10,280 (no loss); Silver 10,250 primary + 30 quarantined (10,280); classification 10,139; Gold MVs 17/17/8 rows; Gold↔Silver cost reconciliation exact ($38,365,957.76; 192 negative, 3,606 missing/invalid costs).
* **Idempotency (executed)**: full-pipeline reruns change no counts; `ingestion_batch_id` stable; cache 4,606/4,606 hits, zero LLM calls; two consecutive MV refreshes produce identical rows.
* **Agent failure isolation (executed, bogus key)**: 401s are audited, never corrupt data; warm-cache run unaffected; cold-cache failures mark rows `failed` and leave Silver/Gold untouched.
* **Gold metric correction (executed)**: 1,866 chronologically invalid resolutions (18.2% of primary) excluded from resolved counts/rates; valid resolved 3,453; 23/23 reconciliation checks; **5/5 Genie benchmark questions scored 100/100** against the corrected models. Details: `GOLD_METRIC_CORRECTION_REPORT.md`.

## 7. Project Structure

```
├── src/pipeline/          # bronze.py · silver.py · gold.py · orchestrator.py (stage entry)
├── src/agents/            # data_quality_agent · semantic_agent · llm_client · cache
├── src/prompts/           # templates.py — versioned prompt contracts for both agents
├── src/quality/           # rules.py (15-rule registry) · profiler.py
├── src/common/            # config · ids (hashes) · spark_utils · audit · logging
├── config/                # config.yaml + envs/{local,dev,prod}.yaml
├── sql/gold/              # the three Gold MV definitions (single source of truth)
├── sql/catalog_comments.sql   # Unity Catalog grounding comments (idempotent)
├── databricks_notebooks/  # 01 run pipeline · 02 agent artifacts/audits · 03 gold analysis
├── scripts/               # fetch_raw_data · generate_synthetic_data · databricks_job_run · validate_gold_correction
├── tests/                 # pure-Python + Spark integration suites
├── docker-compose.yml · Dockerfile.py · requirements.txt · .env.example
├── VALIDATION_REPORT.md · GOLD_METRIC_CORRECTION_REPORT.md · architecture.mmd
```

## 8. Limitations

* **Source timestamp anomalies** — 1,866 of 10,250 primary tickets (18.2%) resolve before they were created; preserved in Silver with flags, excluded from all Gold resolution counts by the canonical rule, but the root cause is upstream data entry.
* **Long-tailed resolution durations** — median ≈ 4,700h (~195 days), P90 ≈ 10,000h; means are misleading, so median+mean are reported together.
* **Real SLA compliance is 0.39%** (8 of 2,056 SLA-evaluable tickets) — months-long actual resolutions against ≤336h SLA windows; a business-definition question, not a pipeline bug.
* **30% of tickets are unassigned** — a workload-completeness gap; the `unassigned` bucket is reported separately, never ranked as a vendor.
* **Unverified execution modes** — local Docker execution and live-LLM output quality (see §5); serverless quirks documented in `VALIDATION_REPORT.md` (dependency pinning, MV comment syntax).
