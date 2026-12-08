"""Pure-Python tests for the Data Quality & Schema Agent: validation gates,
allowlist enforcement, fallback recommender.  The agent never executes code.
"""
from __future__ import annotations

import json

from src.agents.data_quality_agent import (
    DataQualityAgent,
    Recommendation,
    save_report,
)


def make_agent(cfg) -> DataQualityAgent:
    return DataQualityAgent(cfg)  # no OPENAI_API_KEY in the test env -> fallback


class TestValidationGates:
    def test_valid_recommendation_accepted(self, cfg, sample_profile):
        agent = make_agent(cfg)
        accepted, rejected = agent._validate(
            [{
                "rule_id": "T-001", "target_column": "cost", "issue": "mixed formats",
                "suggested_transformation": "parse_cost_decimal",
                "severity": "warning",
                "business_rationale": "Unparseable costs must not enter vendor totals as zeros.",
            }],
            {c["name"] for c in sample_profile["columns"]},
        )
        assert len(accepted) == 1 and not rejected
        assert isinstance(accepted[0], Recommendation)

    def test_transformation_outside_allowlist_rejected(self, cfg, sample_profile):
        agent = make_agent(cfg)
        accepted, rejected = agent._validate(
            [{
                "rule_id": "T-002", "target_column": "cost", "issue": "x",
                "suggested_transformation": "DROP TABLE tickets",  # adversarial
                "severity": "info", "business_rationale": "because I said so, trust me.",
            }],
            {c["name"] for c in sample_profile["columns"]},
        )
        assert not accepted and len(rejected) == 1
        assert "allowlist" in rejected[0].rejection_reason

    def test_unknown_target_column_rejected(self, cfg, sample_profile):
        agent = make_agent(cfg)
        accepted, rejected = agent._validate(
            [{
                "rule_id": "T-003", "target_column": "password_hash", "issue": "x",
                "suggested_transformation": "map_null_tokens", "severity": "info",
                "business_rationale": "Hallucinated column must not pass validation.",
            }],
            {c["name"] for c in sample_profile["columns"]},
        )
        assert not accepted and len(rejected) == 1
        assert "not in profile" in rejected[0].rejection_reason

    def test_schema_invalid_severity_rejected(self, cfg, sample_profile):
        agent = make_agent(cfg)
        accepted, rejected = agent._validate(
            [{
                "rule_id": "T-004", "target_column": "cost", "issue": "x",
                "suggested_transformation": "parse_cost_decimal",
                "severity": "catastrophic",  # not in the contract
                "business_rationale": "Invalid enum value must be rejected.",
            }],
            {c["name"] for c in sample_profile["columns"]},
        )
        assert not accepted and len(rejected) == 1

    def test_wildcard_target_allowed_for_registry_rules(self, cfg, sample_profile):
        agent = make_agent(cfg)
        accepted, _ = agent._validate(
            [{
                "rule_id": "T-005", "target_column": "*", "issue": "critical failures",
                "suggested_transformation": "quarantine_on_critical", "severity": "critical",
                "business_rationale": "Critical rows must be quarantined, never deleted.",
            }],
            {c["name"] for c in sample_profile["columns"]},
        )
        assert len(accepted) == 1


class TestFallbackRecommender:
    def test_fallback_report_is_labelled_and_allowlist_safe(self, cfg, sample_profile):
        agent = make_agent(cfg)
        report = agent.run(sample_profile)
        assert report.is_fallback is True
        assert report.model_name == "rule_based_fallback"
        assert report.recommendations, "fallback recommender must produce findings"
        for rec in report.recommendations:
            assert rec.suggested_transformation in agent.allowlist
            assert rec.business_rationale  # every recommendation carries a reason

    def test_fallback_flags_high_null_rate_columns(self, cfg, sample_profile):
        agent = make_agent(cfg)
        payload = agent._fallback_recommendations(sample_profile)
        targets = {r["target_column"] for r in payload["recommendations"]}
        assert "cost" in targets  # 20% null-like in the synthetic profile


class TestReportArtifact:
    def test_save_report_roundtrip(self, cfg, sample_profile, tmp_path):
        agent = make_agent(cfg)
        report = agent.run(sample_profile)
        path = save_report(report, tmp_path, "run123")
        data = json.loads(path.read_text(encoding="utf-8"))
        assert data["agent_name"] == "data_quality_agent"
        assert data["is_fallback"] is True
