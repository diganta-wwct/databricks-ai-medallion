-- ============================================================================
-- Unity Catalog metadata for the Hyperloop Ticket Operations Intelligence
-- Agent (Genie). Table and column comments are the primary grounding the
-- agent uses alongside its instructions, so they carry the business rules
-- (SLA evaluation scope, cost semantics, backlog definition, dedup keys).
--
-- Idempotent: every statement overwrites, re-run freely after schema changes.
-- NOTE: materialized views accept COMMENT ON TABLE (the MATERIALIZED VIEW
-- keyword form is not valid syntax) — verified on this workspace.
-- ============================================================================

-- ---- schemas ---------------------------------------------------------------
COMMENT ON SCHEMA hyrloop_prod.hyrloop_raw IS 'Bronze layer: immutable raw ticket ingestion exactly as received from the source CSV.';
COMMENT ON SCHEMA hyrloop_prod.hyrloop_silver IS 'Silver layer: semantic data model of hyperloop support tickets — cleaned records, quarantine, semantic classification, column profiling and run/agent audits.';
COMMENT ON SCHEMA hyrloop_prod.hyrloop_gold IS 'Gold layer: three materialized views with aggregated business dashboard data (SLA performance, building operations, vendor performance).';

-- ---- gold: materialized views ---------------------------------------------
COMMENT ON TABLE hyrloop_prod.hyrloop_gold.gold_ticket_sla_performance IS 'Business-ready SLA performance by slice (overall, priority, category): volumes, resolution duration, SLA evaluated/compliant/breach counts and rates. SLA is evaluated only on chronologically valid resolutions (resolved_at_ts and created_at_ts present, resolved_at_ts >= created_at_ts, resolution_hours present) with a usable sla_hours; unresolved tickets are never counted as SLA breaches and resolved-before-created anomalies are excluded from resolved volume and the SLA denominator.';
COMMENT ON COLUMN hyrloop_prod.hyrloop_gold.gold_ticket_sla_performance.dimension IS 'Analysis slice: overall (single row), priority, or category.';
COMMENT ON COLUMN hyrloop_prod.hyrloop_gold.gold_ticket_sla_performance.dimension_value IS 'Slice value: all for overall, normalized priority or normalized category family; unknown when missing in source.';
COMMENT ON COLUMN hyrloop_prod.hyrloop_gold.gold_ticket_sla_performance.ticket_volume IS 'Total tickets in the slice (includes unresolved tickets).';
COMMENT ON COLUMN hyrloop_prod.hyrloop_gold.gold_ticket_sla_performance.resolved_volume IS 'Chronologically valid resolution: resolved_at_ts and created_at_ts present, resolved_at_ts >= created_at_ts, resolution_hours present. Excludes resolved-before-created source anomalies.';
COMMENT ON COLUMN hyrloop_prod.hyrloop_gold.gold_ticket_sla_performance.avg_resolution_hours IS 'Mean hours from creation to resolution over chronologically valid resolutions only; the distribution is long-tailed — report the median alongside this mean.';
COMMENT ON COLUMN hyrloop_prod.hyrloop_gold.gold_ticket_sla_performance.sla_evaluated_count IS 'Tickets eligible for SLA evaluation: chronologically valid resolution AND usable sla_hours (sla_valid). Unresolved and invalid-chronology tickets never enter the SLA denominator.';
COMMENT ON COLUMN hyrloop_prod.hyrloop_gold.gold_ticket_sla_performance.sla_compliant_count IS 'Evaluated tickets resolved within their SLA hours.';
COMMENT ON COLUMN hyrloop_prod.hyrloop_gold.gold_ticket_sla_performance.sla_breach_count IS 'Evaluated tickets resolved beyond their SLA hours (evaluated minus compliant).';
COMMENT ON COLUMN hyrloop_prod.hyrloop_gold.gold_ticket_sla_performance.sla_compliance_rate IS 'Compliant divided by evaluated, 4 decimals; NULL when no tickets were evaluated.';
COMMENT ON COLUMN hyrloop_prod.hyrloop_gold.gold_ticket_sla_performance.sla_breach_pct IS 'Breach percentage of evaluated tickets, 2 decimals; NULL when no tickets were evaluated.';

COMMENT ON TABLE hyrloop_prod.hyrloop_gold.gold_building_operations IS 'Building-level operations: volume, resolution, open backlog, top-3 recurring issue categories and an operational-hotspot flag (ticket volume at or above the 80th percentile of buildings). Tickets with a missing or unusable building are excluded from building attribution. Resolved volume counts only chronologically valid resolutions (resolved_at_ts and created_at_ts present, resolved_at_ts >= created_at_ts, resolution_hours present); invalid-chronology records stay in Silver and still count in ticket volume.';
COMMENT ON COLUMN hyrloop_prod.hyrloop_gold.gold_building_operations.building IS 'Canonical building name (building_clean from Silver).';
COMMENT ON COLUMN hyrloop_prod.hyrloop_gold.gold_building_operations.ticket_volume IS 'Total tickets attributed to this building.';
COMMENT ON COLUMN hyrloop_prod.hyrloop_gold.gold_building_operations.resolved_volume IS 'Chronologically valid resolution: resolved_at_ts and created_at_ts present, resolved_at_ts >= created_at_ts, resolution_hours present. Excludes resolved-before-created source anomalies; those records still count in ticket volume.';
COMMENT ON COLUMN hyrloop_prod.hyrloop_gold.gold_building_operations.avg_resolution_hours IS 'Mean hours from creation to resolution over chronologically valid resolutions only; the distribution is long-tailed — report the median alongside this mean.';
COMMENT ON COLUMN hyrloop_prod.hyrloop_gold.gold_building_operations.open_ticket_backlog IS 'Tickets whose canonical status is open-like: open, in progress, escalated or pending vendor.';
COMMENT ON COLUMN hyrloop_prod.hyrloop_gold.gold_building_operations.top_recurring_category IS 'Highest-volume canonical category family for the building.';
COMMENT ON COLUMN hyrloop_prod.hyrloop_gold.gold_building_operations.top_recurring_category_count IS 'Ticket count of the top recurring category.';
COMMENT ON COLUMN hyrloop_prod.hyrloop_gold.gold_building_operations.recurring_categories IS 'Array of structs {category, ticket_count}: top-3 canonical category families by volume.';
COMMENT ON COLUMN hyrloop_prod.hyrloop_gold.gold_building_operations.is_operational_hotspot IS 'TRUE when ticket volume is at or above the 80th percentile of all buildings (relative threshold, no absolute cutoff).';

COMMENT ON TABLE hyrloop_prod.hyrloop_gold.gold_vendor_performance IS 'Vendor-level performance: workload, resolution rate and speed, valid-cost totals (negative/missing/invalid costs counted separately, never as zero), and SLA compliance. Tickets with no assignee are bucketed as vendor unassigned — a workload bucket, NOT a vendor: exclude it from vendor rankings. Resolved counts and rates use only chronologically valid resolutions (resolved_at_ts and created_at_ts present, resolved_at_ts >= created_at_ts, resolution_hours present); resolved-before-created source anomalies are excluded from resolved counts and rates but remain in workload and cost metrics.';
COMMENT ON COLUMN hyrloop_prod.hyrloop_gold.gold_vendor_performance.vendor IS 'Canonical assignee (assigned_to_clean); unassigned when the ticket has no assignee.';
COMMENT ON COLUMN hyrloop_prod.hyrloop_gold.gold_vendor_performance.tickets_assigned IS 'Total tickets assigned to the vendor.';
COMMENT ON COLUMN hyrloop_prod.hyrloop_gold.gold_vendor_performance.resolved_tickets IS 'Chronologically valid resolution: resolved_at_ts and created_at_ts present, resolved_at_ts >= created_at_ts, resolution_hours present. Excludes resolved-before-created source anomalies; those records stay in workload and cost metrics.';
COMMENT ON COLUMN hyrloop_prod.hyrloop_gold.gold_vendor_performance.avg_resolution_hours IS 'Mean hours from creation to resolution over chronologically valid resolutions only; the distribution is long-tailed — report the median alongside this mean.';
COMMENT ON COLUMN hyrloop_prod.hyrloop_gold.gold_vendor_performance.total_valid_cost IS 'Sum of cost over tickets with present, parseable, non-negative cost; NULL when the vendor has no valid costs (missing cost is never treated as zero).';
COMMENT ON COLUMN hyrloop_prod.hyrloop_gold.gold_vendor_performance.valid_cost_ticket_count IS 'Tickets contributing to total_valid_cost.';
COMMENT ON COLUMN hyrloop_prod.hyrloop_gold.gold_vendor_performance.negative_cost_ticket_count IS 'Tickets with negative cost, excluded from totals and reported separately.';
COMMENT ON COLUMN hyrloop_prod.hyrloop_gold.gold_vendor_performance.missing_or_invalid_cost_ticket_count IS 'Tickets with missing or unparseable cost, excluded from totals and reported separately.';
COMMENT ON COLUMN hyrloop_prod.hyrloop_gold.gold_vendor_performance.sla_evaluated_count IS 'Tickets eligible for SLA evaluation: chronologically valid resolution AND usable sla_hours (sla_valid). Unresolved and invalid-chronology tickets never enter the SLA denominator.';
COMMENT ON COLUMN hyrloop_prod.hyrloop_gold.gold_vendor_performance.sla_compliant_count IS 'Evaluated tickets resolved within SLA.';
COMMENT ON COLUMN hyrloop_prod.hyrloop_gold.gold_vendor_performance.resolution_rate IS 'Valid resolved tickets divided by all tickets assigned to the vendor. Denominator includes unresolved and invalid-chronology tickets (full workload).';
COMMENT ON COLUMN hyrloop_prod.hyrloop_gold.gold_vendor_performance.sla_compliance_rate IS 'Compliant divided by evaluated tickets; NULL when none were evaluated.';

-- ---- silver: semantic model ----------------------------------------------
COMMENT ON TABLE hyrloop_prod.hyrloop_silver.tickets_silver IS 'Semantic model of hyperloop support tickets: original raw columns plus cleaned and normalized fields (ticket ids, buildings, assignees, timestamps parsed from 8 source formats, canonical category/priority/status), typed cost and SLA hours, resolution duration, deduplication and quality flags. Only primary, non-quarantined records (is_primary_record); quarantined rows live in tickets_quarantine.';
COMMENT ON COLUMN hyrloop_prod.hyrloop_silver.tickets_silver.row_hash IS 'SHA-256 of all source columns: the merge and deduplication key (never ticket id alone).';
COMMENT ON COLUMN hyrloop_prod.hyrloop_silver.tickets_silver.ticket_id_clean IS 'Normalized ticket identifier used as the business key.';
COMMENT ON COLUMN hyrloop_prod.hyrloop_silver.tickets_silver.building_clean IS 'Canonical building name; NULL when missing or unusable (row excluded from building analytics).';
COMMENT ON COLUMN hyrloop_prod.hyrloop_silver.tickets_silver.assigned_to_clean IS 'Canonical assignee/vendor; NULL when the ticket is unassigned.';
COMMENT ON COLUMN hyrloop_prod.hyrloop_silver.tickets_silver.created_at_ts IS 'Creation timestamp; the parse format used is recorded in created_at_format.';
COMMENT ON COLUMN hyrloop_prod.hyrloop_silver.tickets_silver.resolved_at_ts IS 'Resolution timestamp; NULL when unresolved or unparseable; the parse format is recorded in resolved_at_format.';
COMMENT ON COLUMN hyrloop_prod.hyrloop_silver.tickets_silver.category_norm IS 'Canonical category family, normalized from 116 raw category variants.';
COMMENT ON COLUMN hyrloop_prod.hyrloop_silver.tickets_silver.priority_norm IS 'Canonical priority bucket.';
COMMENT ON COLUMN hyrloop_prod.hyrloop_silver.tickets_silver.status_norm IS 'Canonical status; the open-like values (open, in progress, escalated, pending vendor) define the open backlog.';
COMMENT ON COLUMN hyrloop_prod.hyrloop_silver.tickets_silver.cost_usd IS 'Cost parsed to DECIMAL USD; NULL when missing or unparseable; negative values are kept but excluded from valid-cost totals.';
COMMENT ON COLUMN hyrloop_prod.hyrloop_silver.tickets_silver.sla_hours_num IS 'SLA hours parsed to numeric; sentinel values (-1, 0, 999) and values above 336h are unusable.';
COMMENT ON COLUMN hyrloop_prod.hyrloop_silver.tickets_silver.sla_valid IS 'TRUE when sla_hours_num is usable for SLA evaluation.';
COMMENT ON COLUMN hyrloop_prod.hyrloop_silver.tickets_silver.resolution_hours IS 'Hours from creation to resolution; NULL for unresolved or invalid resolutions (including resolved-before-created anomalies, which remain in the data with their timestamps).';
COMMENT ON COLUMN hyrloop_prod.hyrloop_silver.tickets_silver.is_primary_record IS 'TRUE for the record kept when duplicate business keys collapse; only primary records are aggregated into Gold.';
COMMENT ON COLUMN hyrloop_prod.hyrloop_silver.tickets_silver.is_duplicate_business_key IS 'TRUE when another record shares the same business key.';
COMMENT ON COLUMN hyrloop_prod.hyrloop_silver.tickets_silver.quality_flags IS 'Array of data-quality issue codes raised for this row.';

-- ---- silver: AI classification -------------------------------------------
COMMENT ON TABLE hyrloop_prod.hyrloop_silver.ticket_classification IS 'AI-assisted semantic classification of ticket descriptions: issue type/subtype, extracted building and room entities with confidence, per-row status and provenance (model or deterministic fallback). Joins to tickets_silver on row_hash.';
COMMENT ON COLUMN hyrloop_prod.hyrloop_silver.ticket_classification.description_hash IS 'SHA-256 of the normalized description: the classification cache and merge key.';
COMMENT ON COLUMN hyrloop_prod.hyrloop_silver.ticket_classification.issue_type IS 'High-level issue type inferred from the ticket description.';
COMMENT ON COLUMN hyrloop_prod.hyrloop_silver.ticket_classification.issue_subtype IS 'Finer-grained issue subtype.';
COMMENT ON COLUMN hyrloop_prod.hyrloop_silver.ticket_classification.extracted_building IS 'Building entity recognized in the description; NULL below the confidence floor.';
COMMENT ON COLUMN hyrloop_prod.hyrloop_silver.ticket_classification.extracted_room IS 'Room or location entity recognized in the description; NULL below the confidence floor.';
COMMENT ON COLUMN hyrloop_prod.hyrloop_silver.ticket_classification.classification_confidence IS 'Confidence of the classification, 0 to 1.';
COMMENT ON COLUMN hyrloop_prod.hyrloop_silver.ticket_classification.classification_reason IS 'Rationale or signal behind the assigned label.';
COMMENT ON COLUMN hyrloop_prod.hyrloop_silver.ticket_classification.classification_status IS 'Per-row outcome of the classification attempt (success, low-confidence, failed).';
COMMENT ON COLUMN hyrloop_prod.hyrloop_silver.ticket_classification.failure_reason IS 'Reason the row failed classification, when applicable.';
COMMENT ON COLUMN hyrloop_prod.hyrloop_silver.ticket_classification.model_name IS 'Model that produced the label, or the fallback identifier when is_fallback is TRUE.';
COMMENT ON COLUMN hyrloop_prod.hyrloop_silver.ticket_classification.is_fallback IS 'TRUE when the deterministic keyword fallback produced the label instead of the LLM.';

-- ---- remaining tables ------------------------------------------------------
COMMENT ON TABLE hyrloop_prod.hyrloop_raw.tickets_bronze IS 'Immutable bronze-layer ingestion of the source CSV as-is: all 13 source columns plus ingestion metadata, MERGE-deduplicated on row_hash.';
COMMENT ON TABLE hyrloop_prod.hyrloop_silver.tickets_quarantine IS 'Records rejected by Silver validation, with cleaning results and rejection reasons preserved for review.';
COMMENT ON TABLE hyrloop_prod.hyrloop_silver.bronze_column_profile IS 'Column-level profiling of the bronze table per run (null-like rates, distinct counts, top values); input to the data-quality agent.';
COMMENT ON TABLE hyrloop_prod.hyrloop_silver.pipeline_audit IS 'Per-stage execution audit of every pipeline run: run and batch ids, stage, timing, input/output/rejected counts, status and errors.';
COMMENT ON TABLE hyrloop_prod.hyrloop_silver.agent_audit IS 'Per-execution audit of the AI agents (semantic classification, data quality): model, token usage, estimated cost, latency, fallback flag, status and errors.';