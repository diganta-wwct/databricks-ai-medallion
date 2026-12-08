"""Shared pytest fixtures.

Pure-Python tests run everywhere (including Databricks).  Spark tests are
skipped automatically when running on Databricks — the local-mode fixtures
write Delta to driver-local tmp paths, which serverless/UC clusters do not
support; run them with `docker compose run --rm tests` or a local venv.
"""
from __future__ import annotations

import os
import sys
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

# Force tests to anchor at THIS repo regardless of any ambient
# MEDALLION_REPO_ROOT (e.g. leaked from an interactive session) — test paths
# must be deterministic.
os.environ["MEDALLION_REPO_ROOT"] = str(REPO_ROOT)
os.environ.pop("OPENAI_API_KEY", None)  # deterministic fallback everywhere

from src.common.config import Config, load_config  # noqa: E402


def on_databricks() -> bool:
    return os.environ.get("DATABRICKS_RUNTIME_VERSION") is not None


@pytest.fixture(scope="session")
def cfg() -> Config:
    return load_config("local")


@pytest.fixture()
def sample_profile() -> dict:
    """Minimal Bronze-style profiling report used by agent tests."""
    return {
        "generated_at": "2026-01-01T00:00:00+00:00",
        "row_count": 100,
        "column_count": 3,
        "columns": [
            {
                "name": "ticket_id", "non_null": 100, "null_like_count": 4,
                "null_like_rate": 0.04, "distinct": 96, "max_length": 12,
                "numeric_castable_count": 0, "top_values": [],
            },
            {
                "name": "cost", "non_null": 80, "null_like_count": 20,
                "null_like_rate": 0.20, "distinct": 70, "max_length": 10,
                "numeric_castable_count": 60, "top_values": [],
            },
            {
                "name": "description", "non_null": 100, "null_like_count": 0,
                "null_like_rate": 0.0, "distinct": 99, "max_length": 200,
                "numeric_castable_count": 0, "top_values": [],
            },
        ],
    }
