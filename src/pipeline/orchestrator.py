"""Pipeline orchestration (spec §8) — the single entry point.

Stage order: bronze → bronze profiling → DQ agent → approval gate → silver →
semantic agent → gold, every stage audited into pipeline_audit / agent_audit.

CLI (local, Docker, or as a job/notebook entrypoint):
  python -m src.pipeline.orchestrator run                     # full pipeline
  python -m src.pipeline.orchestrator run --env dev           # overlay
  python -m src.pipeline.orchestrator run --stages bronze,silver
  python -m src.pipeline.orchestrator run --skip-agents        # deterministic-only
  python -m src.pipeline.orchestrator run --approve-pending    # after manual gate

Exit codes: 0 success · 2 approval pending (manual policy) · 1 failure.
Idempotency: Bronze/Silver/classification MERGE on stable keys, Gold is a
full rebuild — rerunning any stage converges to the same content.
"""
from __future__ import annotations

import argparse
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

from ..agents.data_quality_agent import DataQualityAgent, save_report as save_dq_report
from ..agents.semantic_agent import SemanticClassificationAgent
from ..common.audit import AgentAuditor, AgentExecution, PipelineAuditor
from ..common.config import load_config, llm_enabled
from ..common.ids import new_run_id
from ..common.logging_setup import configure_logging, get_logger
from ..common.spark_utils import get_spark, read_delta
from ..pipeline.bronze import ingest_bronze
from ..pipeline.gold import build_gold
from ..pipeline.silver import load_silver_for_gold, transform_silver
from ..quality.profiler import profile_dataframe, save_profile, save_profile_table

PENDING_FILE = "pending_approval.json"
ALL_STAGES = ["bronze", "profile", "dq_agent", "silver", "semantic_agent", "gold"]


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="medallion", description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    run = sub.add_parser("run", help="Run the pipeline")
    run.add_argument("--env", default=None, help="environment overlay (local|dev|prod)")
    run.add_argument("--source", default=None, help="override raw CSV path for this run")
    run.add_argument("--stages", default=",".join(ALL_STAGES), help=f"comma-separated subset of {ALL_STAGES}")
    run.add_argument("--skip-agents", action="store_true", help="skip both AI agent stages")
    run.add_argument("--approve-pending", action="store_true", help="proceed past the manual approval gate")
    run.add_argument("--log-level", default=None)
    return parser


def _load_latest_profile(artifacts_dir: str) -> dict:
    """Recover the most recent persisted profile (for runs of dq_agent alone)."""
    candidates = sorted(Path(artifacts_dir).glob("bronze_profile_*.json"))
    if not candidates:
        raise FileNotFoundError("no bronze profile artifact found — run the profile stage first")
    return json.loads(candidates[-1].read_text(encoding="utf-8"))


def _token_cost(cfg, prompt_tokens: int, completion_tokens: int) -> float:
    price_in = float(cfg.get("agents.llm.price_per_1m_input_tokens", 0.0))
    price_out = float(cfg.get("agents.llm.price_per_1m_output_tokens", 0.0))
    return prompt_tokens * price_in / 1e6 + completion_tokens * price_out / 1e6


def run_pipeline(args: argparse.Namespace) -> int:
    cfg = load_config(args.env)
    configure_logging(args.log_level or cfg.get("app.log_level", "INFO"), cfg.repo_root / "logs")
    log = get_logger("orchestrator")
    run_id = new_run_id()
    log.info("=== run_id=%s env=%s llm_mode=%s ===", run_id, cfg.env, "llm" if llm_enabled() else "fallback")

    stages = [s.strip() for s in args.stages.split(",") if s.strip()]
    if args.skip_agents:
        stages = [s for s in stages if not s.endswith("_agent")]
    unknown = [s for s in stages if s not in ALL_STAGES]
    if unknown:
        log.error("Unknown stages %s (valid: %s)", unknown, ALL_STAGES)
        return 1
    if "dq_agent" in stages and "profile" not in stages:
        stages.insert(stages.index("dq_agent"), "profile")  # dq needs the profile

    spark = get_spark(cfg)
    audit_enabled = bool(cfg.get("audit.enabled", True))
    auditor = PipelineAuditor(spark, cfg.path("pipeline_audit"), run_id, audit_enabled)
    agent_auditor = AgentAuditor(spark, cfg.path("agent_audit"), run_id, audit_enabled)

    batch_id = ""
    silver_count: int | None = None

    # ------------------------------------------------------------------ 1. Bronze
    if "bronze" in stages:
        with auditor.stage("bronze_ingestion", batch_id) as m:
            metrics = ingest_bronze(spark, cfg, source_path=args.source)
            m.input_count = metrics["input_count"]
            m.output_count = metrics["output_count"]
            m.rejected_count = metrics["possibly_malformed_rows"]
        batch_id = metrics["batch_id"]

    # ------------------------------------------------------------------ 2. Profile
    profile: dict | None = None
    if "profile" in stages:
        with auditor.stage("bronze_profiling", batch_id) as m:
            bronze_df = read_delta(spark, cfg.path("bronze"))
            profile = profile_dataframe(spark, bronze_df, null_tokens=cfg.get("silver.null_tokens"))
            path = save_profile(profile, cfg.path("artifacts"), run_id)
            profile_target = cfg.get("paths.profile_table")
            if profile_target:  # persist profiling into the silver layer
                status = save_profile_table(spark, profile, profile_target, run_id)
                log.info("Profile table %s (%s)", profile_target, status)
            m.input_count = profile["row_count"]
            m.output_count = profile["column_count"]
        log.info("Profile saved to %s", path)

    # ------------------------------------------------------------------ 3. DQ agent
    if "dq_agent" in stages:
        if profile is None:
            profile = _load_latest_profile(cfg.path("artifacts"))
        with auditor.stage("dq_agent", batch_id) as m:
            dq = DataQualityAgent(cfg)
            report = dq.run(profile)
            report_path = save_dq_report(report, cfg.path("artifacts"), run_id)
            meta = report.execution_metadata
            agent_auditor.record(
                AgentExecution(
                    agent_name="data_quality_agent",
                    execution_id=meta["execution_id"],
                    model_name=report.model_name,
                    input_count=1,
                    output_count=len(report.recommendations),
                    latency_ms=int(meta.get("latency_ms", 0) or 0),
                    prompt_tokens=int(meta.get("prompt_tokens", 0) or 0),
                    completion_tokens=int(meta.get("completion_tokens", 0) or 0),
                    estimated_cost=_token_cost(
                        cfg, int(meta.get("prompt_tokens", 0) or 0), int(meta.get("completion_tokens", 0) or 0)
                    ),
                    execution_status="success",
                    is_fallback=report.is_fallback,
                    run_id=run_id,
                )
            )
            m.input_count = 1
            m.output_count = len(report.recommendations)
            m.rejected_count = len(report.rejected_recommendations)
        log.info(
            "DQ agent: %d accepted / %d rejected recommendations (fallback=%s) -> %s",
            len(report.recommendations), len(report.rejected_recommendations), report.is_fallback, report_path,
        )

        # approval gate
        policy = cfg.get("agents.approval.policy", "auto")
        if policy == "manual" and not args.approve_pending:
            pending = Path(cfg.path("artifacts")) / PENDING_FILE
            pending.parent.mkdir(parents=True, exist_ok=True)
            pending.write_text(
                json.dumps(
                    {
                        "run_id": run_id,
                        "policy": policy,
                        "created_at": datetime.now(timezone.utc).isoformat(),
                        "report": report.model_dump(),
                    },
                    indent=2,
                    default=str,
                ),
                encoding="utf-8",
            )
            log.warning(
                "Approval policy=manual: recommendations written to %s. "
                "Re-run with --approve-pending to continue. Exiting with code 2.",
                pending,
            )
            return 2
        if policy == "manual" and args.approve_pending:
            pending = Path(cfg.path("artifacts")) / PENDING_FILE
            if pending.exists():
                approved = pending.with_name(f"approved_{run_id}.json")
                pending.rename(approved)
                log.info("Pending recommendations approved -> archived to %s", approved)
            else:
                log.info("--approve-pending given; no pending file found (fresh run report above is authoritative)")

    # ------------------------------------------------------------------ 4. Silver
    if "silver" in stages:
        with auditor.stage("silver_transformation", batch_id) as m:
            silver_metrics = transform_silver(spark, cfg)
            silver_count = silver_metrics["output_count"]
            m.input_count = silver_metrics["input_count"]
            m.output_count = silver_metrics["output_count"]
            m.rejected_count = silver_metrics["quarantined_count"]

    # ------------------------------------------------------------------ 5. Semantic agent
    if "semantic_agent" in stages:
        with auditor.stage("semantic_agent", batch_id) as m:
            silver_df = load_silver_for_gold(spark, cfg)
            agent = SemanticClassificationAgent(cfg)
            sem = agent.run_on_silver(spark, cfg, silver_df)
            agent_auditor.record(
                AgentExecution(
                    agent_name="semantic_classification_agent",
                    execution_id=sem["execution_id"],
                    model_name=sem["model_name"],
                    input_count=sem["input_count"],
                    output_count=sem["rows_written"],
                    latency_ms=sem["latency_ms"],
                    prompt_tokens=sem["prompt_tokens"],
                    completion_tokens=sem["completion_tokens"],
                    estimated_cost=_token_cost(cfg, sem["prompt_tokens"], sem["completion_tokens"]),
                    execution_status="partial_failure" if sem["failed"] else "success",
                    is_fallback=sem["is_fallback"],
                    run_id=run_id,
                )
            )
            m.input_count = sem["input_count"]
            m.output_count = sem["rows_written"]
            m.rejected_count = sem["failed"]

    # ------------------------------------------------------------------ 6. Gold
    if "gold" in stages:
        with auditor.stage("gold_generation", batch_id) as m:
            if silver_count is None:
                silver_count = load_silver_for_gold(spark, cfg).count()
            gold_metrics = build_gold(spark, cfg)
            m.input_count = silver_count
            m.output_count = sum(
                gold_metrics[k] for k in (
                    "gold_ticket_sla_performance_rows",
                    "gold_building_operations_rows",
                    "gold_vendor_performance_rows",
                )
            )

    log.info("=== run_id=%s complete (stages: %s) ===", run_id, ", ".join(stages))
    return 0


def main(argv: list[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    try:
        return run_pipeline(args)
    except Exception:
        log = get_logger("orchestrator")
        log.exception("Pipeline failed")
        return 1


if __name__ == "__main__":
    sys.exit(main())
