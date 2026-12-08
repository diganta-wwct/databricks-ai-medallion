"""Shared LLM client (spec §6/§7/§16) — the ONLY module that talks to OpenAI.

Behaviour:
* timeout per call, retries with exponential backoff + jitter on transient
  errors only (rate limit, timeout, connection, 5xx); non-transient errors
  (auth, bad request) fail fast;
* client-side rate limiting (requests_per_minute);
* JSON response mode with a lenient parser (tolerates code fences);
* token usage + cost estimation from the configured price table;
* FALLBACK MODE: with no OPENAI_API_KEY, `enabled` is False and callers run
  their deterministic fallback paths — outputs are labelled is_fallback=true
  and are never presented as AI-generated.
"""
from __future__ import annotations

import json
import os
import random
import time
from dataclasses import dataclass
from typing import Any

from ..common.config import Config
from ..common.logging_setup import get_logger


class LLMUnavailable(RuntimeError):
    """LLM mode was requested but no API key is configured."""


@dataclass
class LLMUsage:
    prompt_tokens: int = 0
    completion_tokens: int = 0
    model: str = ""
    latency_ms: int = 0

    def estimated_cost(self, cfg: Config) -> float:
        price_in = float(cfg.get("agents.llm.price_per_1m_input_tokens", 0.0))
        price_out = float(cfg.get("agents.llm.price_per_1m_output_tokens", 0.0))
        return self.prompt_tokens * price_in / 1e6 + self.completion_tokens * price_out / 1e6


class RateLimiter:
    """Min-interval limiter derived from requests_per_minute."""

    def __init__(self, requests_per_minute: int):
        self._min_interval = 60.0 / max(1, requests_per_minute)
        self._last = 0.0

    def wait(self) -> None:
        now = time.monotonic()
        wait_for = self._last + self._min_interval - now
        if wait_for > 0:
            time.sleep(wait_for)
        self._last = time.monotonic()


def _loads_lenient(content: str) -> Any:
    """Parse JSON; tolerate accidental markdown code fences."""
    text = (content or "").strip()
    if text.startswith("```"):
        text = text.split("\n", 1)[1] if "\n" in text else text.strip("`")
        text = text.rsplit("```", 1)[0]
    return json.loads(text)


class LLMClient:
    """Thin, hardened wrapper over the OpenAI chat API."""

    def __init__(self, cfg: Config, api_key: str | None = None):
        self.cfg = cfg
        self.log = get_logger("llm")
        key = api_key or os.environ.get("OPENAI_API_KEY")
        self.enabled = bool(key)
        self.model = cfg.get("agents.llm.model", "gpt-4o-mini")
        self.max_retries = int(cfg.get("agents.llm.max_retries", 4))
        self.base_backoff = float(cfg.get("agents.llm.backoff_base_seconds", 1.5))
        self.rate_limiter = RateLimiter(int(cfg.get("agents.llm.requests_per_minute", 100)))
        self.total_usage = LLMUsage(model=self.model)
        self._client = None
        if self.enabled:
            from openai import OpenAI
            self._client = OpenAI(api_key=key, timeout=float(cfg.get("agents.llm.timeout_seconds", 60)))

    # ------------------------------------------------------------------
    def chat_json(self, system: str, user: str) -> tuple[Any, LLMUsage]:
        """One chat call; returns (parsed_json, usage). Raises on final failure."""
        if not self.enabled:
            raise LLMUnavailable("OPENAI_API_KEY is not set — use fallback mode")

        from openai import (
            APIConnectionError,
            APITimeoutError,
            InternalServerError,
            RateLimitError,
        )
        transient = (APIConnectionError, APITimeoutError, InternalServerError, RateLimitError)

        start = time.monotonic()
        last_exc: Exception | None = None
        for attempt in range(self.max_retries + 1):
            self.rate_limiter.wait()
            try:
                response = self._client.chat.completions.create(
                    model=self.model,
                    temperature=float(self.cfg.get("agents.llm.temperature", 0.0)),
                    max_tokens=int(self.cfg.get("agents.llm.max_output_tokens", 4096)),
                    response_format={"type": "json_object"},
                    messages=[
                        {"role": "system", "content": system},
                        {"role": "user", "content": user},
                    ],
                )
                usage = LLMUsage(
                    prompt_tokens=response.usage.prompt_tokens,
                    completion_tokens=response.usage.completion_tokens,
                    model=self.model,
                    latency_ms=int((time.monotonic() - start) * 1000),
                )
                self.total_usage.prompt_tokens += usage.prompt_tokens
                self.total_usage.completion_tokens += usage.completion_tokens
                return _loads_lenient(response.choices[0].message.content), usage
            except transient as exc:
                last_exc = exc
                sleep_for = self.base_backoff * (2 ** attempt) + random.uniform(0, 1.0)
                self.log.warning(
                    "LLM transient error (%s); retry %d/%d in %.1fs",
                    type(exc).__name__, attempt + 1, self.max_retries, sleep_for,
                )
                time.sleep(sleep_for)
        raise last_exc  # type: ignore[misc]
