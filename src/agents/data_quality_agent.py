"""AI Agent 1: Data Quality & Schema Agent (spec §6).

Input: the Bronze profiling report (from src/quality/profiler.py).
Output: Pydantic-validated RECOMMENDATIONS ONLY — the agent never executes
generated SQL or Python.  Every recommendation must pass:

1. schema validation (Pydantic models below),
2. allowed-transformation check (union of the config allowlist and the
   transformation tokens in src/quality/rules.py),
3. target-column existence check against the profile,
4. the approval policy: 'auto' proceeds with the validated set; 'manual'
   writes the report to artifacts/ and the orchestrator halts (exit code 2)
   until re-run with --approve-pending.

Items failing validation are kept in rejected_recommendations with their
rejection reason — nothing is silently dropped (spec §16).

FALLBACK MODE (no OPENAI_API_KEY): a deterministic recommender derived from
the profile statistics produces the same structured report with
is_fallback=true and model_name='rule_based_fallback'.  Fallback output is
NEVER presented as AI-generated.
"""
from __future__ import annotations

import json
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Literal

from pydantic import BaseModel, Field, ValidationError

from ..common.config import Config
from ..common.logging_setup import get_logger
from ..prompts.templates import DQ_SYSTEM_PROMPT, dq_user_prompt
from ..quality.rules import allowlist_transformations, rules_for_prompt
from .llm_client import LLMClient


class Recommendation(BaseModel):
    rule_id: str
    target_column: str
    issue: str
    suggested_transformation: str
    severity: Literal["critical", "warning", "info"]
    business_rationale: str = Field(min_length=10)


class SchemaChange(BaseModel):
    column: str
    change_type: Literal["add_column", "retype_column", "exclude_from_gold"]
    rationale: str


class RejectedRecommendation(BaseModel):
    raw: dict
    rejection_reason: str


class DQReport(BaseModel):
    agent_name: str = "data_quality_agent"
    model_name: str
    is_fallback: bool
    generated_at: str
    overall_assessment: str
    recommendations: list[Recommendation]
    schema_changes: list[SchemaChange]
    rejected_recommendations: list[RejectedRecommendation]
    execution_metadata: dict = {}

MANDATORY_COLUMNS = {"ticket_id", "created_at"}


class DataQualityAgent:
    """Advises on data quality; never executes anything."""

    def __init__(self, cfg: Config, llm: LLMClient | None = None):
        self.cfg = cfg
        self.llm = llm or LLMClient(cfg)
        self.log = get_logger("dq_agent")
        self.allowlist = sorted(
            set(allowlist_transformations()) | set(cfg.get("agents.approval.allowlist") or [])
        )

    # ------------------------------------------------------------------
    def run(self, profile: dict) -> DQReport:
        """Analyse the profile and return a validated report."""
        profile_columns = {c["name"] for c in profile.get("columns", [])}
        execution_id = uuid.uuid4().hex

        if self.llm.enabled:
            payload, usage = self._llm_recommendations(profile)
            is_fallback, model = False, self.llm.model
            metadata = {
                "execution_id": execution_id,
                "prompt_tokens": usage.prompt_tokens,
                "completion_tokens": usage.completion_tokens,
                "latency_ms": usage.latency_ms,
            }
        else:
            payload = self._fallback_recommendations(profile)
            is_fallback, model = True, "rule_based_fallback"
            metadata = {"execution_id": execution_id, "note": "deterministic fallback mode — not AI-generated"}

        accepted, rejected = self._validate(
            payload.get("recommendations") or [], profile_columns
        )
        schema_changes, schema_rejected = self._validate_schema_changes(
            payload.get("schema_changes") or [], profile_columns
        )
        rejected.extend(schema_rejected)

        report = DQReport(
            model_name=model,
            is_fallback=is_fallback,
            generated_at=datetime.now(timezone.utc).isoformat(),
            overall_assessment=payload.get("overall_assessment") or "",
            recommendations=accepted,
            schema_changes=schema_changes,
            rejected_recommendations=rejected,
            execution_metadata=metadata,
        )
        if rejected:
            self.log.warning(
                "%d recommendation(s) rejected by validation (schema/allowlist/column checks)",
                len(rejected),
            )
        return report

    # ------------------------------------------------------------------
    def _llm_recommendations(self, profile: dict) -> tuple[dict, "object"]:
        user = dq_user_prompt(
            json.dumps(profile, default=str),
            self.allowlist,
            rules_for_prompt(),
        )
        data, usage = self.llm.chat_json(DQ_SYSTEM_PROMPT, user)
        return data if isinstance(data, dict) else {"recommendations": data}, usage

    # ------------------------------------------------------------------
    def _fallback_recommendations(self, profile: dict) -> dict:
        """Deterministic recommender — profile-statistics driven, allowlist-safe."""
        threshold = float(self.cfg.get("agents.data_quality.high_null_rate_threshold", 0.30))
        high_card = int(self.cfg.get("agents.data_quality.high_cardinality_threshold", 100))
        recs: list[dict] = []
        notes: list[str] = []
        n = 0
        for col in profile.get("columns", []):
            name = col["name"]
            n += 1
            if col["null_like_rate"] > threshold:
                recs.append({
                    "rule_id": f"FBQ-{n:03d}",
                    "target_column": name,
                    "issue": f"null-like rate {col['null_like_rate']:.1%} exceeds {threshold:.0%}",
                    "suggested_transformation": "map_null_tokens",
                    "severity": "critical" if name in MANDATORY_COLUMNS else "warning",
                    "business_rationale": (
                        "Placeholder-encoded missingness (empty/'NULL'/'N/A'/'???') must be normalised to "
                        "NULL so missing-value metrics are accurate and Gold dimensions are not polluted "
                        "by phantom values."
                        if name not in MANDATORY_COLUMNS else
                        "Mandatory attribute with heavy missingness: rows failing this must be "
                        "quarantined, not deleted, since Gold keys depend on it."
                    ),
                })
            non_null = col["non_null"] or 0
            castable = col["numeric_castable_count"] or 0
            if 0 < castable < non_null:
                recs.append({
                    "rule_id": f"FBQ-{n:03d}",
                    "target_column": name,
                    "issue": f"mixed numeric/non-numeric values ({non_null - castable} of {non_null} non-numeric)",
                    "suggested_transformation": (
                        "sla_sentinel_values" if name == "sla_hours" else
                        "parse_timestamp_multi_format" if name in ("created_at", "resolved_at") else
                        "parse_cost_decimal"
                    ),
                    "severity": "warning",
                    "business_rationale": (
                        "A numeric column with unparseable values indicates mixed formats or sentinels; "
                        "safe parsing must return NULL instead of failing, and unusable values must "
                        "be excluded from downstream aggregates rather than assumed zero."
                    ),
                })
            if col["distinct"] > high_card and name in ("description", "resolution_notes"):
                notes.append(f"{name} has high cardinality ({col['distinct']} distinct) — free text.")
        return {
            "overall_assessment": (
                "Deterministic profile-driven assessment (fallback mode, not AI): "
                + "; ".join(notes[:5])
                + ". Recommendations above are derived purely from profiling statistics."
            ),
            "recommendations": recs,
            "schema_changes": [],
        }

    # ------------------------------------------------------------------
    def _validate(
        self, raw_items: list, profile_columns: set[str]
    ) -> tuple[list[Recommendation], list[RejectedRecommendation]]:
        accepted: list[Recommendation] = []
        rejected: list[RejectedRecommendation] = []
        for raw in raw_items:
            if not isinstance(raw, dict):
                rejected.append(RejectedRecommendation(raw={"item": str(raw)}, rejection_reason="not a JSON object"))
                continue
            try:
                rec = Recommendation.model_validate(raw)
            except ValidationError as exc:
                rejected.append(RejectedRecommendation(raw=raw, rejection_reason=f"schema validation failed: {exc.errors()[0]['msg']}"))
                continue
            if rec.target_column not in profile_columns | {"*"}:
                rejected.append(RejectedRecommendation(raw=raw, rejection_reason=f"target column {rec.target_column!r} not in profile"))
                continue
            if rec.suggested_transformation not in self.allowlist:
                rejected.append(RejectedRecommendation(raw=raw, rejection_reason=f"transformation {rec.suggested_transformation!r} not in allowlist"))
                continue
            accepted.append(rec)
        return accepted, rejected

    def _validate_schema_changes(
        self, raw_items: list, profile_columns: set[str]
    ) -> tuple[list[SchemaChange], list[RejectedRecommendation]]:
        accepted: list[SchemaChange] = []
        rejected: list[RejectedRecommendation] = []
        for raw in raw_items:
            if not isinstance(raw, dict):
                rejected.append(RejectedRecommendation(raw={"item": str(raw)}, rejection_reason="not a JSON object"))
                continue
            try:
                change = SchemaChange.model_validate(raw)
            except ValidationError as exc:
                rejected.append(RejectedRecommendation(raw=raw, rejection_reason=f"schema validation failed: {exc.errors()[0]['msg']}"))
                continue
            if change.change_type in ("retype_column", "exclude_from_gold") and change.column not in profile_columns:
                rejected.append(RejectedRecommendation(raw=raw, rejection_reason=f"column {change.column!r} not in profile"))
                continue
            accepted.append(change)
        return accepted, rejected


def save_report(report: DQReport, artifacts_dir: str | Path, run_id: str) -> Path:
    """Persist the DQ report JSON (recommendations + execution metadata)."""
    out = Path(artifacts_dir)
    out.mkdir(parents=True, exist_ok=True)
    path = out / f"dq_agent_report_{run_id}.json"
    path.write_text(report.model_dump_json(indent=2), encoding="utf-8")
    return path
