"""Pure-Python tests for the Semantic Classification Agent: fallback
classifier, confidence/entity floors, per-item validation, cache reuse."""
from __future__ import annotations

from src.agents.cache import ResultCache
from src.agents.semantic_agent import SemanticClassificationAgent, description_hash

BUILDINGS = ["Building 3", "Building 7"]


def make_agent(cfg, tmp_path) -> SemanticClassificationAgent:
    return SemanticClassificationAgent(cfg, cache=ResultCache(tmp_path / "cache.sqlite"))


class TestFallbackClassifier:
    def test_issue_type_families(self, cfg, tmp_path):
        agent = make_agent(cfg, tmp_path)
        cases = {
            "smoke detector beeping": "fire_safety",
            "leaking pipe under the sink": "plumbing",
            "wasp nest near entrance": "pest_control",
            "elevator stuck between floors": "elevator_vertical_transport",
            "wifi keeps dropping": "it_network",
            "heating not working in office": "hvac",
        }
        for text, expected in cases.items():
            result = agent._fallback_classify(text, [])
            assert result["issue_type"] == expected, text
            assert result["is_fallback"] is True

    def test_building_extracted_only_when_explicit(self, cfg, tmp_path):
        agent = make_agent(cfg, tmp_path)
        hit = agent._fallback_classify("fire alarm test in Building 3", BUILDINGS)
        miss = agent._fallback_classify("fire alarm test somewhere", BUILDINGS)
        assert hit["extracted_building"] == "Building 3"
        assert miss["extracted_building"] is None  # never invented

    def test_room_extraction(self, cfg, tmp_path):
        agent = make_agent(cfg, tmp_path)
        result = agent._fallback_classify("restroom on floor 12 needs cleaning", BUILDINGS)
        assert result["extracted_room"] is not None


class TestValidatedResult:
    def test_entity_floor_nulls_entities(self, cfg, tmp_path):
        agent = make_agent(cfg, tmp_path)  # entity floor 0.75 from config
        raw = {
            "issue_type": "fire_safety", "issue_subtype": "smoke_detector",
            "extracted_building": "Building 3", "extracted_room": "room 5",
            "classification_confidence": 0.5,
            "classification_reason": "mentions smoke detector",
        }
        fields, status = agent._validated_result(raw)
        assert fields["extracted_building"] is None  # below entity floor
        assert fields["extracted_room"] is None
        assert status == "low_confidence"  # below min_confidence too

    def test_confident_result_kept(self, cfg, tmp_path):
        agent = make_agent(cfg, tmp_path)
        raw = {
            "issue_type": "fire_safety", "issue_subtype": "smoke_detector",
            "extracted_building": "Building 3", "extracted_room": None,
            "classification_confidence": 0.9,
            "classification_reason": "explicit smoke detector mention",
        }
        fields, status = agent._validated_result(raw)
        assert status == "classified"
        assert fields["extracted_building"] == "Building 3"

    def test_invalid_item_marked_failed_not_raised(self, cfg, tmp_path):
        agent = make_agent(cfg, tmp_path)
        fields, status = agent._validated_result({"issue_type": 42})  # schema-violating
        assert status == "failed"
        assert fields["classification_status"] == "failed"


class TestCacheReuse:
    def test_second_run_hits_cache_exclusively(self, cfg, tmp_path):
        agent = make_agent(cfg, tmp_path)
        texts = ["smoke detector beeping Building 3", "wifi outage in lobby"]

        first_results, first = agent.classify_descriptions(texts, BUILDINGS)
        assert first["cache_hits"] == 0
        assert first["input_count"] == 2

        agent2 = make_agent(cfg, tmp_path)  # same sqlite file, new process stand-in
        second_results, second = agent2.classify_descriptions(texts, BUILDINGS)
        assert second["cache_hits"] == 2       # nothing re-classified
        assert second_results == first_results  # identical answers

    def test_cache_key_ignores_case_and_spacing(self, cfg, tmp_path):
        # cosmetic edits must NOT trigger re-classification
        _, first = make_agent(cfg, tmp_path).classify_descriptions(["smoke detector beeping"], [])
        assert first["cache_hits"] == 0
        _, second = make_agent(cfg, tmp_path).classify_descriptions(["  SMOKE   Detector  Beeping "], [])
        assert second["cache_hits"] == 1

    def test_result_cache_roundtrip(self, tmp_path):
        cache = ResultCache(tmp_path / "c.sqlite")
        cache.put("k", {"a": 1})
        assert cache.get("k") == {"a": 1}
        assert cache.get("missing") is None
        assert len(cache) == 1
