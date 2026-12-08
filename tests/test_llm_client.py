"""Pure-Python tests for the shared LLM client: fallback detection, lenient
JSON parsing, rate limiting, usage/cost accounting.  No network is touched."""
from __future__ import annotations

import time

import pytest

from src.agents.llm_client import (
    LLMClient,
    LLMUnavailable,
    LLMUsage,
    RateLimiter,
    _loads_lenient,
)


def make_client(cfg) -> LLMClient:
    return LLMClient(cfg)  # no OPENAI_API_KEY in the test env


class TestFallbackMode:
    def test_disabled_without_api_key(self, cfg):
        client = make_client(cfg)
        assert client.enabled is False
        assert client._client is None

    def test_chat_json_raises_llmunavailable(self, cfg):
        client = make_client(cfg)
        with pytest.raises(LLMUnavailable):
            client.chat_json("system", "user")


class TestLenientJsonParsing:
    def test_plain_json(self):
        assert _loads_lenient('{"a": 1}') == {"a": 1}

    def test_fenced_json(self):
        fenced = "```json\n{\"a\": 1}\n```"
        assert _loads_lenient(fenced) == {"a": 1}

    def test_blank_preface(self):
        assert _loads_lenient(' \n [1, 2] ') == [1, 2]

    def test_invalid_json_raises(self):
        with pytest.raises(Exception):
            _loads_lenient("not json at all")


class TestRateLimiter:
    def test_min_interval_enforced(self):
        limiter = RateLimiter(requests_per_minute=600)  # 100ms interval
        start = time.monotonic()
        limiter.wait()
        limiter.wait()  # second call must sleep ~100ms
        elapsed = time.monotonic() - start
        assert elapsed >= 0.09

    def test_no_wait_when_idle(self):
        limiter = RateLimiter(requests_per_minute=6000)
        limiter._last = time.monotonic() - 1.0
        start = time.monotonic()
        limiter.wait()
        assert time.monotonic() - start < 0.05


class TestUsageAccounting:
    def test_usage_fields_default_model_tracking(self):
        usage = LLMUsage(prompt_tokens=100, completion_tokens=50, model="gpt-4o-mini")
        assert usage.prompt_tokens + usage.completion_tokens == 150
        assert usage.model == "gpt-4o-mini"

    def test_estimated_cost_uses_config_prices(self, cfg):
        usage = LLMUsage(prompt_tokens=1_000_000, completion_tokens=1_000_000)
        # config.yaml prices: 0.15 in / 0.60 out per 1M tokens
        expected = 0.15 + 0.60
        assert abs(usage.estimated_cost(cfg) - expected) < 1e-9
