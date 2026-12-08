"""AI Agent 2: Semantic Classification Agent (spec §7).

Processes free-text ticket descriptions into:
  issue_type, issue_subtype, extracted_building, extracted_room,
  classification_confidence, classification_reason.

Robustness contract:
* batch processing with configurable batch_size;
* cache keyed by SHA-256 of the NORMALIZED description (SQLite, persistent)
  — unchanged descriptions are never re-classified by the LLM;
* retry/timeout/rate-limit handled by the shared LLM client;
* confidence thresholds: below min_confidence the row is kept but flagged
  low_confidence; below entity_confidence_floor extracted_building/
  extracted_room are nulled — the agent never invents entities;
* per-batch and per-item error handling: failures mark rows status='failed'
  and NEVER abort the pipeline;
* usage + cost tracking in the returned metrics (written to the agent audit
  table by the orchestrator);
* FALLBACK MODE (no API key): deterministic keyword classifier labelled
  is_fallback=true — explicitly NOT AI-generated.
"""
from __future__ import annotations

import hashlib
import re
import time
import uuid

from pydantic import BaseModel, Field, ValidationError
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from ..common.config import Config
from ..common.logging_setup import get_logger
from ..common.spark_utils import merge_delta
from ..pipeline.silver import CATEGORY_PATTERNS
from ..prompts.templates import SEMANTIC_SYSTEM_PROMPT, semantic_user_prompt
from .cache import ResultCache
from .llm_client import LLMClient

ROOM_RE = re.compile(r"\b(?:room|rm|floor|level|suite|unit)\s*#?\s*([0-9]+[a-z]?|[a-z][0-9]*)", re.IGNORECASE)


def description_hash(text: str) -> str:
    """Cache key: SHA-256 of the normalized (lowercase, whitespace-collapsed)
    description — mirrors the Spark-side expression in run_on_silver."""
    normalized = re.sub(r"\s+", " ", (text or "").strip().lower())
    return hashlib.sha256(normalized.encode("utf-8")).hexdigest()


class ClassificationResult(BaseModel):
    """Strict per-ticket contract; validated AFTER the LLM call."""
    issue_type: str
    issue_subtype: str | None = None
    extracted_building: str | None = None
    extracted_room: str | None = None
    classification_confidence: float = Field(ge=0.0, le=1.0)
    classification_reason: str


class SemanticClassificationAgent:
    def __init__(self, cfg: Config, llm: LLMClient | None = None, cache: ResultCache | None = None):
        self.cfg = cfg
        self.llm = llm or LLMClient(cfg)
        # NOTE: `is not None`, not truthiness — ResultCache defines __len__,
        # so a brand-new EMPTY cache is falsy and `cache or ...` would silently
        # swap it for the default shared cache (bug found by the test suite).
        self.cache = cache if cache is not None else ResultCache(cfg.path("agent_cache"))
        self.log = get_logger("semantic_agent")
        self.batch_size = int(cfg.get("agents.semantic.batch_size", 50))
        self.min_confidence = float(cfg.get("agents.semantic.min_confidence", 0.60))
        self.entity_floor = float(cfg.get("agents.semantic.entity_confidence_floor", 0.75))
        self.max_chars = int(cfg.get("agents.semantic.max_description_chars", 2000))

    # ------------------------------------------------------------------
    def classify_descriptions(
        self, descriptions: list[str], building_vocab: list[str]
    ) -> tuple[dict[str, dict], dict]:
        """Classify distinct normalized descriptions.

        Returns ({description_hash: result_fields}, metrics).  result_fields
        always carries classification_status in {classified, low_confidence,
        failed, skipped} and is_fallback/model_name for audit."""
        execution_id = uuid.uuid4().hex
        start = time.monotonic()
        results: dict[str, dict] = {}
        metrics = {
            "execution_id": execution_id,
            "input_count": len(descriptions),
            "cache_hits": 0,
            "llm_calls": 0,
            "classified": 0,
            "low_confidence": 0,
            "failed": 0,
            "prompt_tokens": 0,
            "completion_tokens": 0,
            "model_name": self.llm.model if self.llm.enabled else "rule_based_fallback",
            "is_fallback": not self.llm.enabled,
        }

        pending: list[tuple[str, str]] = []  # (description_hash, normalized text)
        for text in descriptions:
            key = description_hash(text)
            cached = self.cache.get(key)
            if cached is not None:
                results[key] = cached
                metrics["cache_hits"] += 1
            else:
                pending.append((key, text))

        if not self.llm.enabled:
            for key, text in pending:
                results[key] = self._fallback_classify(text, building_vocab)
                if results[key]["classification_status"] == "low_confidence":
                    metrics["low_confidence"] += 1
                else:
                    metrics["classified"] += 1
                self.cache.put(key, results[key])
        else:
            for i in range(0, len(pending), self.batch_size):
                batch = pending[i:i + self.batch_size]
                items = [
                    {"id": idx, "description": text[: self.max_chars]}
                    for idx, (_, text) in enumerate(batch)
                ]
                try:
                    data, usage = self.llm.chat_json(
                        SEMANTIC_SYSTEM_PROMPT, semantic_user_prompt(items)
                    )
                    metrics["llm_calls"] += 1
                    metrics["prompt_tokens"] += usage.prompt_tokens
                    metrics["completion_tokens"] += usage.completion_tokens
                    raw_results = data.get("results") if isinstance(data, dict) else data
                    if not isinstance(raw_results, list) or len(raw_results) != len(batch):
                        raise ValueError(
                            f"expected {len(batch)} results in order, got "
                            f"{len(raw_results) if isinstance(raw_results, list) else type(raw_results)}"
                        )
                    for (key, _), raw in zip(batch, raw_results):
                        result, status = self._validated_result(raw)
                        if status == "low_confidence":
                            metrics["low_confidence"] += 1
                        elif status == "failed":
                            metrics["failed"] += 1
                        else:
                            metrics["classified"] += 1
                            self.cache.put(key, result)  # only confident results cached
                        results[key] = result
                except Exception as exc:  # batch failure -> recover, mark rows failed
                    self.log.warning("LLM batch failed (%s); marking %d rows failed", exc, len(batch))
                    for key, _ in batch:
                        results[key] = {
                            "issue_type": None, "issue_subtype": None,
                            "extracted_building": None, "extracted_room": None,
                            "classification_confidence": None,
                            "classification_reason": None,
                            "classification_status": "failed",
                            "failure_reason": str(exc)[:300],
                            "model_name": self.llm.model, "is_fallback": False,
                        }
                    metrics["failed"] += len(batch)

        metrics["latency_ms"] = int((time.monotonic() - start) * 1000)
        metrics["output_count"] = len(results)
        metrics["cache_size"] = len(self.cache)
        return results, metrics

    # ------------------------------------------------------------------
    def _validated_result(self, raw: dict) -> tuple[dict, str]:
        """Validate one LLM item; apply confidence/entity floors."""
        try:
            parsed = ClassificationResult.model_validate(raw)
        except ValidationError as exc:
            return {
                "issue_type": None, "issue_subtype": None,
                "extracted_building": None, "extracted_room": None,
                "classification_confidence": None,
                "classification_reason": None,
                "classification_status": "failed",
                "failure_reason": f"schema validation failed: {exc.errors()[0]['msg']}",
                "model_name": self.llm.model, "is_fallback": False,
            }, "failed"
        fields = parsed.model_dump()
        if fields["classification_confidence"] < self.entity_floor:
            fields["extracted_building"] = None
            fields["extracted_room"] = None
        status = (
            "low_confidence"
            if fields["classification_confidence"] < self.min_confidence
            else "classified"
        )
        fields.update({
            "classification_status": status,
            "model_name": self.llm.model,
            "is_fallback": False,
        })
        return fields, status

    # ------------------------------------------------------------------
    def _fallback_classify(self, text: str, building_vocab: list[str]) -> dict:
        """Deterministic keyword classifier — explicitly NOT AI."""
        lowered = text.lower()
        issue_type, hit = "other", False
        for pattern, canon in CATEGORY_PATTERNS:
            if re.search(pattern, lowered):
                issue_type, hit = canon, True
                break
        building = None
        for candidate in building_vocab:  # longest explicit match wins
            if candidate and re.search(re.escape(candidate.lower()), lowered):
                building = candidate
                break
        room_match = ROOM_RE.search(text)
        confidence = (0.55 if hit else 0.3) + (0.15 if building else 0.0)
        return {
            "issue_type": issue_type,
            "issue_subtype": None,
            "extracted_building": building,
            "extracted_room": room_match.group(0) if room_match else None,
            "classification_confidence": round(confidence, 2),
            "classification_reason": "deterministic keyword fallback (not AI): pattern match on description text",
            "classification_status": "low_confidence" if confidence < self.min_confidence else "classified",
            "model_name": "rule_based_fallback",
            "is_fallback": True,
        }

    # ------------------------------------------------------------------
    def run_on_silver(self, spark: SparkSession, cfg: Config, silver: DataFrame) -> dict:
        """Full stage: classify Silver descriptions, MERGE the classification
        table on row_hash (idempotent), return metrics."""
        norm_expr = F.regexp_replace(F.trim(F.lower(F.coalesce(F.col("description"), F.lit("")))), r"\s+", " ")
        base = silver.select(
            "row_hash",
            F.sha2(norm_expr, 256).alias("description_hash"),
            F.length(F.trim(F.col("description"))).alias("desc_len"),
            F.col("description"),
        ).where(F.col("desc_len") > 0)

        distinct_rows = (
            base.select("description_hash", norm_expr.alias("normalized")).distinct().collect()
        )
        descriptions = [r["normalized"] for r in distinct_rows]
        building_vocab = sorted(
            [
                r["building_clean"]
                for r in silver.where(F.col("building_clean").isNotNull())
                .select("building_clean").distinct().collect()
            ]
        )

        results, metrics = self.classify_descriptions(descriptions, building_vocab)

        schema = T.StructType([
            T.StructField("description_hash", T.StringType()),
            T.StructField("issue_type", T.StringType()),
            T.StructField("issue_subtype", T.StringType()),
            T.StructField("extracted_building", T.StringType()),
            T.StructField("extracted_room", T.StringType()),
            T.StructField("classification_confidence", T.DoubleType()),
            T.StructField("classification_reason", T.StringType()),
            T.StructField("classification_status", T.StringType()),
            T.StructField("failure_reason", T.StringType()),
            T.StructField("model_name", T.StringType()),
            T.StructField("is_fallback", T.BooleanType()),
        ])
        rows = [
            (
                key, r.get("issue_type"), r.get("issue_subtype"),
                r.get("extracted_building"), r.get("extracted_room"),
                r.get("classification_confidence"), r.get("classification_reason"),
                r.get("classification_status"), r.get("failure_reason"),
                r.get("model_name"), r.get("is_fallback"),
            )
            for key, r in results.items()
        ]
        results_df = spark.createDataFrame(rows, schema)

        out = (
            base.select("row_hash", "description_hash")
            .join(results_df, "description_hash", "inner")
            .withColumn("classified_at", F.current_timestamp())
            .drop("description")
        )
        merge_delta(spark, out, cfg.path("classification"), "row_hash")

        metrics["rows_written"] = int(out.count())
        self.log.info(
            "Semantic agent: %d distinct descriptions (%d cache hits, %d classified, "
            "%d low-confidence, %d failed)",
            metrics["input_count"], metrics["cache_hits"], metrics["classified"],
            metrics["low_confidence"], metrics["failed"],
        )
        return metrics
