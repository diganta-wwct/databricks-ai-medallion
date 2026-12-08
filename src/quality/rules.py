"""Documented cleaning-rule registry (spec §4, §6, §16).

Every Silver transformation is registered here with its business
justification.  The registry is the single source of truth used by:

* src/pipeline/silver.py — applies the rules;
* the Data Quality Agent — its recommendation validation may only accept
  transformations present in this registry (allowlist), so an LLM can never
  invent a destructive or out-of-scope transformation;
* the README cleaning-rules section and the test suite.

Findings cited in the justifications were verified on the real dataset
during Phase-1 profiling (see README §3 Dataset profiling).
"""
from __future__ import annotations

from typing import Any


def _rule(
    rule_id: str,
    transformation: str,
    target: list[str],
    severity: str,
    description: str,
    justification: str,
) -> dict[str, Any]:
    return {
        "rule_id": rule_id,
        "transformation": transformation,
        "target_columns": target,
        "severity": severity,
        "description": description,
        "business_justification": justification,
    }


RULES: list[dict[str, Any]] = [
    _rule(
        "R001", "trim_whitespace", ["ticket_id"], "warning",
        "Trim whitespace around ticket ids; keep the raw value untouched in Bronze.",
        "Real data contains ids like 'TKT-3960 ' (trailing space). Untrimmed, the same ticket "
        "becomes two distinct business keys, silently splitting volume across Gold dimensions.",
    ),
    _rule(
        "R002", "map_null_tokens", ["ticket_id", "created_at", "resolved_at", "category",
                                     "priority", "status", "building", "description",
                                     "submitted_by", "assigned_to", "resolution_notes",
                                     "cost", "sla_hours"], "warning",
        "Treat literal placeholder strings ('', 'null', 'N/A', 'none', 'unknown', '???') as NULL.",
        "The source encodes missingness inconsistently (empty, 'NULL', 'null', 'N/A', '???'). "
        "Normalising them to NULL gives one accurate missing-value metric and prevents "
 "placeholder buildings like '???' appearing as business dimensions in Gold.",
    ),
    _rule(
        "R003", "parse_timestamp_multi_format", ["created_at", "resolved_at"], "critical",
        "Parse timestamps by trying each observed format in order; unparseable -> NULL + flag.",
        "created_at/resolved_at arrive in 8 formats (ISO-T, ISO-space, US AM/PM, US date-only, "
 "month-first dashes, day-month-name, ISO date-only, epoch seconds). A single-format parse "
 "would silently NULL ~52% of created_at values and break every duration/SLA metric.",
    ),
    _rule(
        "R004", "parse_epoch_seconds", ["created_at", "resolved_at"], "critical",
        "10-digit numeric strings are epoch seconds (verified range 2023-12-31..2025-06-28).",
        "501 created_at and 231 resolved_at rows are epoch seconds; without this rule those "
 "tickets lose their timestamps and drop out of all SLA analytics.",
    ),
    _rule(
        "R005", "map_priority_canonical", ["priority"], "warning",
        "Map priority aliases (hi/high, crit/critical, med/medium, lo/low, 'urgent!!!', 'ASAP') "
        "to the 4 canonical levels; unmappable -> NULL + flag.",
        "21 raw variants ('CRITICAL', 'crit', 'MED', 'urgent!!!', '???') would fragment the "
 "Gold priority dimension into meaningless slivers; 10.5% of priorities are missing and are "
 "reported as their own 'unknown' bucket rather than being dropped.",
    ),
    _rule(
        "R006", "map_status_canonical", ["status"], "warning",
        "Map status to canonical open/in-progress/escalated/pending-vendor/resolved/closed; "
        "unknown -> NULL + flag.",
        "Status drives the open-backlog metric; treating 'unknown'/'???'/literal 'NULL' as "
 "genuine statuses would inflate backlog with phantom tickets.",
    ),
    _rule(
        "R007", "map_category_canonical", ["category"], "warning",
        "Canonicalise 116 raw category variants to ~12 canonical families via keyword matching; "
        "unmatched -> NULL + flag (never forced into 'Other').",
        "'Fire Safety', 'fire safety', 'Fire/Safety', 'Sprinkler' are one operational family; "
 "without folding, recurring-issue analysis in Gold is meaningless. Unmatched values are "
 "flagged, not coerced, so new categories surface instead of hiding in 'Other'.",
    ),
    _rule(
        "R008", "parse_cost_decimal", ["cost"], "warning",
        "Strip currency symbols/separators ('$1,234.56' -> 1234.56), cast to decimal(12,2); "
        "unparseable -> NULL + flag. Missing is NEVER assumed to be zero.",
        "25.6% of costs are blank and more are 'N/A'/'TBD'/'error' or '$'-prefixed. Assuming "
 "zero would fabricate vendor totals; only values that parse are ever summed.",
    ),
    _rule(
        "R009", "flag_negative_cost", ["cost"], "warning",
        "Negative costs are flagged invalid_cost and excluded from Gold sums; the row survives.",
        "195 rows carry negative costs (refunds vs. data-entry errors are indistinguishable "
 "without business context). Excluding them from totals is conservative and reversible; "
 "dropping the rows would not be.",
    ),
    _rule(
        "R010", "flag_invalid_cost", ["cost"], "info",
        "Sentinel values ('N/A', 'TBD', 'error', literal 'null') and unparseable costs -> NULL "
        "+ flag invalid_cost.",
        "Distinguishes 'no cost recorded yet' (TBD) from 'no cost applicable', both of which "
 "must stay out of vendor cost totals without being reported as zero spending.",
    ),
    _rule(
        "R011", "sla_sentinel_values", ["sla_hours"], "warning",
        "SLA sentinels (-1, 0, 999) and implausible values (>336h) are flagged and excluded "
        "from SLA compliance math; the row survives.",
        "-1/0 are not usable SLAs; 999 appears in 557 rows — reading it literally as a 41-day "
 "SLA would make breaches mathematically impossible for those tickets.",
    ),
    _rule(
        "R012", "flag_invalid_date_sequence", ["created_at", "resolved_at"], "warning",
        "resolved_at earlier than created_at -> flag invalid_date_sequence; both timestamps "
        "kept, resolution_hours NULL.",
        "1,208 rows resolve before they were created (data-entry or timezone artifacts). Their "
 "durations are meaningless and would drag avg resolution negative, but the rows may still "
 "be valid tickets for volume metrics.",
    ),
    _rule(
        "R013", "flag_missing_mandatory", ["ticket_id", "created_at"], "critical",
        "Missing/placeholder ticket_id or unparseable/missing created_at -> quarantine.",
        "A ticket without an id cannot be deduplicated or tracked across Gold models; without "
 "a creation timestamp it cannot enter any time-bounded metric. Both make the row unsafe "
 "to process — but it is quarantined, never deleted (spec §4).",
    ),
    _rule(
        "R014", "dedupe_business_key_flag", ["ticket_id"], "warning",
        "On duplicate business keys keep the most recently ingested record as primary; "
        "earlier copies stay in Silver flagged is_duplicate_business_key and are excluded "
        "from Gold.",
        "Duplicate ids can arrive as genuine re-submissions or ingestion replays. Keeping the "
 "latest and flagging the rest prevents double-counted volume/cost while preserving the "
 "full audit trail for investigation.",
    ),
    _rule(
        "R015", "quarantine_on_critical", ["*"], "critical",
        "Rows failing any critical rule are routed to tickets_quarantine with their rejection "
        "reasons; Silver keeps only processable rows. Nothing is ever deleted.",
        "Separating unsafe rows keeps Gold aggregates trustworthy while guaranteeing no data "
 "loss — quarantined rows can be fixed and replayed later.",
    ),
]

# Rules whose failure makes a row unsafe to process (-> quarantine)
CRITICAL_RULE_IDS = {"R003", "R013", "R015"}

RULES_BY_ID = {r["rule_id"]: r for r in RULES}


def rules_as_dicts() -> list[dict[str, Any]]:
    """Deep-copyable registry view for prompts/README/tests."""
    return [dict(r) for r in RULES]


def allowlist_transformations() -> list[str]:
    """Transformation tokens an agent recommendation may reference."""
    return sorted({r["transformation"] for r in RULES})


def rules_for_prompt() -> str:
    """Compact rendering of the registry for the Data Quality Agent prompt."""
    lines = []
    for r in RULES:
        lines.append(
            f"- {r['rule_id']} [{r['transformation']}] ({r['severity']}) "
            f"targets={','.join(r['target_columns'])}: {r['description']}"
        )
    return "\n".join(lines)
