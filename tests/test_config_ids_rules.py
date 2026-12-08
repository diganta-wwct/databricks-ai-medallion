"""Pure-Python tests: configuration, deterministic ids, rule registry."""
from __future__ import annotations

from pathlib import Path

import pytest

from src.common.config import is_uc_table, load_config
from src.common.ids import (
    UNIT_SEP,
    description_hash,
    deterministic_batch_id,
    normalize_description,
    row_hash,
)
from src.quality.rules import (
    CRITICAL_RULE_IDS,
    RULES,
    RULES_BY_ID,
    allowlist_transformations,
    rules_as_dicts,
    rules_for_prompt,
)

REPO_ROOT = Path(__file__).resolve().parents[1]


class TestConfig:
    def test_uc_table_detection(self):
        assert is_uc_table("hyrloop_dev.medallion.tickets_bronze")
        assert not is_uc_table("data/processed/bronze")
        assert not is_uc_table("data/processed/a.b/c")

    def test_local_config_paths_anchor_to_repo_root(self, cfg):
        bronze = cfg.path("bronze")
        assert bronze.startswith(str(REPO_ROOT))
        assert bronze.endswith("data/processed/bronze/tickets_bronze")

    def test_env_overlay_deep_merges(self, cfg):
        # local.yaml must not clobber the shared defaults, only overlay them
        assert cfg.get("silver.sla.sentinel_values") == [-1, 0, 999]

    def test_get_dotted_default(self, cfg):
        assert cfg.get("does.not.exist", "fallback") == "fallback"
        with pytest.raises(KeyError):
            cfg.require("does.not.exist")


class TestIds:
    def test_row_hash_is_deterministic(self):
        row = {"a": "1", "b": "2"}
        assert row_hash(row) == row_hash(dict(row))

    def test_row_hash_covers_every_column(self):
        row = {"a": "1", "b": "2"}
        changed = dict(row, b="3")
        assert row_hash(row) != row_hash(changed)

    def test_row_hash_treats_missing_as_empty_string(self):
        assert row_hash({"a": "1", "b": None}) == row_hash({"a": "1", "b": ""})

    def test_row_hash_is_key_order_independent(self):
        # dict ordering must not leak into the hash
        import collections
        ordered = collections.OrderedDict([("b", "2"), ("a", "1")])
        assert row_hash(ordered) == row_hash({"a": "1", "b": "2"})

    def test_description_hash_normalization(self):
        assert description_hash("Smoke  Detector BUILDING 3") == description_hash("smoke detector Building 3")
        assert description_hash(None) == description_hash("")
        assert normalize_description("  a\t b  c ") == "a b c"

    def test_batch_id_stable_and_content_sensitive(self):
        first = deterministic_batch_id("file.csv", "hash1")
        assert first == deterministic_batch_id("file.csv", "hash1")
        assert first != deterministic_batch_id("file.csv", "hash2")
        assert first != deterministic_batch_id("other.csv", "hash1")

    def test_unit_sep_is_not_printable_ascii(self):
        # must never collide with realistic CSV content
        assert ord(UNIT_SEP) == 0x1F


class TestRulesRegistry:
    def test_rule_ids_unique(self):
        ids = [r["rule_id"] for r in RULES]
        assert len(ids) == len(set(ids))

    def test_every_rule_has_business_justification(self):
        for rule in RULES:
            assert len(rule["business_justification"]) > 30, rule["rule_id"]

    def test_allowlist_covers_config_allowlist(self, cfg):
        """The committed config allowlist must be a subset of the registry."""
        registry = set(allowlist_transformations())
        configured = set(cfg.get("agents.approval.allowlist") or [])
        assert configured <= registry, sorted(configured - registry)

    def test_critical_rules_exist(self):
        assert {"R013", "R015"} <= CRITICAL_RULE_IDS
        assert set(RULES_BY_ID) == {r["rule_id"] for r in RULES}

    def test_registry_views(self):
        assert len(rules_as_dicts()) == len(RULES)
        assert "R001" in rules_for_prompt()
