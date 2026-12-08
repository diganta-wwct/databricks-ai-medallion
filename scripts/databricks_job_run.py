"""Databricks Lakeflow Job entry point for the AI-assisted medallion pipeline.

A spark_python_task driver is uploaded to compute WITHOUT the surrounding
repo, so the repo is imported directly from its workspace path (serverless
compute mounts /Workspace).  Task parameters are forwarded verbatim to the
orchestrator CLI (src/pipeline/orchestrator.py) — e.g. task parameters:

    ["run", "--env", "dev", "--stages", "bronze,silver"]

Exit codes match the CLI: 0 success · 2 approval pending · 1 failure.
"""
from __future__ import annotations

import os
import sys

# Repo location on the Databricks deployment (config/envs/*.yaml drives the
# catalog layout).  Overridable via MEDALLION_REPO_ROOT for other workspaces.
WORKSPACE_REPO = os.environ.get(
    "MEDALLION_REPO_ROOT",
    "/Workspace/Users/digantapurkait@gmail.com/hyperloop/databricks-ai-medallion",
)

sys.path.insert(0, WORKSPACE_REPO)
os.chdir(WORKSPACE_REPO)

from src.pipeline.orchestrator import main  # noqa: E402  (needs sys.path first)

if __name__ == "__main__":
    # NOTE: do NOT sys.exit(0) on success — on serverless the driver runs
    # inside an IPython-style shell where a raised SystemExit (even code 0)
    # is reported as a task failure.  Return normally on 0; raise only for
    # nonzero exit codes (1 failure / 2 approval pending) so the task fails
    # visibly.
    _rc = main(sys.argv[1:])
    if _rc != 0:
        raise SystemExit(_rc)