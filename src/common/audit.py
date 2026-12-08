"""Audit tables (spec §10).

pipeline_audit — one row per (run_id, pipeline_stage).  MERGE on that key
  pair: re-running a stage inside the same run_id overwrites its row instead
  of duplicating history.
agent_audit — one row per agent execution, MERGE on execution_id, with model,
  latency, token usage and estimated cost.  Fallback executions are recorded
  with is_fallback=true — never presented as AI.
"""
from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Iterator

from pyspark.sql import SparkSession
from pyspark.sql import types as T

from .logging_setup import get_logger
from .spark_utils import merge_delta

PIPELINE_AUDIT_SCHEMA = T.StructType(
    [
        T.StructField("run_id", T.StringType(), nullable=False),
        T.StructField("batch_id", T.StringType()),
        T.StructField("pipeline_stage", T.StringType(), nullable=False),
        T.StructField("start_time", T.TimestampType()),
        T.StructField("end_time", T.TimestampType()),
        T.StructField("input_count", T.LongType()),
        T.StructField("output_count", T.LongType()),
        T.StructField("rejected_count", T.LongType()),
        T.StructField("status", T.StringType()),
        T.StructField("error_message", T.StringType()),
    ]
)

AGENT_AUDIT_SCHEMA = T.StructType(
    [
        T.StructField("agent_name", T.StringType(), nullable=False),
        T.StructField("execution_id", T.StringType(), nullable=False),
        T.StructField("input_count", T.LongType()),
        T.StructField("output_count", T.LongType()),
        T.StructField("model_name", T.StringType()),
        T.StructField("latency_ms", T.LongType()),
        T.StructField("prompt_tokens", T.LongType()),
        T.StructField("completion_tokens", T.LongType()),
        T.StructField("total_tokens", T.LongType()),
        T.StructField("estimated_cost", T.DoubleType()),
        T.StructField("execution_status", T.StringType()),
        T.StructField("is_fallback", T.BooleanType()),
        T.StructField("run_id", T.StringType()),
        T.StructField("executed_at", T.TimestampType()),
        T.StructField("error_message", T.StringType()),
    ]
)


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


@dataclass
class StageMetrics:
    """Mutable holder a stage fills in; written to the audit table on exit."""

    input_count: int | None = None
    output_count: int | None = None
    rejected_count: int | None = None
    status: str = "success"
    error_message: str | None = None


class PipelineAuditor:
    def __init__(self, spark: SparkSession, target: str, run_id: str, enabled: bool = True):
        self.spark = spark
        self.target = target
        self.run_id = run_id
        self.enabled = enabled
        self.log = get_logger("audit")

    @contextmanager
    def stage(self, stage: str, batch_id: str = "") -> Iterator[StageMetrics]:
        """`with auditor.stage('bronze', batch_id) as m:` — set m.* inside.

        On exception the row is still written with status='failed' and the
        error re-raised, so failures are auditable, never silent."""
        metrics = StageMetrics()
        start = _utcnow()
        try:
            yield metrics
        except Exception as exc:
            metrics.status = "failed"
            metrics.error_message = f"{type(exc).__name__}: {exc}"[:4000]
            self._write(stage, batch_id, start, metrics)
            raise
        self._write(stage, batch_id, start, metrics)

    def _write(self, stage: str, batch_id: str, start: datetime, m: StageMetrics) -> None:
        if not self.enabled:
            return
        row = [
            (
                self.run_id,
                batch_id,
                stage,
                start,
                _utcnow(),
                m.input_count,
                m.output_count,
                m.rejected_count,
                m.status,
                m.error_message,
            )
        ]
        df = self.spark.createDataFrame(row, PIPELINE_AUDIT_SCHEMA)
        merge_delta(self.spark, df, self.target, ["run_id", "pipeline_stage"])


@dataclass
class AgentExecution:
    """One agent run's audit record (spec §10, agent audit table)."""

    agent_name: str
    execution_id: str
    model_name: str
    input_count: int = 0
    output_count: int = 0
    latency_ms: int = 0
    prompt_tokens: int = 0
    completion_tokens: int = 0
    estimated_cost: float = 0.0
    execution_status: str = "success"
    is_fallback: bool = False
    run_id: str = ""
    error_message: str | None = None

    @property
    def total_tokens(self) -> int:
        return self.prompt_tokens + self.completion_tokens


class AgentAuditor:
    def __init__(self, spark: SparkSession, target: str, run_id: str, enabled: bool = True):
        self.spark = spark
        self.target = target
        self.run_id = run_id
        self.enabled = enabled

    def record(self, ex: AgentExecution) -> None:
        if not self.enabled:
            return
        row = [
            (
                ex.agent_name,
                ex.execution_id,
                ex.input_count,
                ex.output_count,
                ex.model_name,
                ex.latency_ms,
                ex.prompt_tokens,
                ex.completion_tokens,
                ex.total_tokens,
                ex.estimated_cost,
                ex.execution_status,
                ex.is_fallback,
                ex.run_id,
                _utcnow(),
                ex.error_message,
            )
        ]
        df = self.spark.createDataFrame(row, AGENT_AUDIT_SCHEMA)
        merge_delta(self.spark, df, self.target, ["execution_id"])
