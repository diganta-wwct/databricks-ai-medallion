"""Configuration loader.

Layering:
  1. config/config.yaml            — defaults (committed)
  2. config/envs/<MEDALLION_ENV>.yaml — environment overlay (committed)
  3. environment variables          — secrets and runtime overrides ONLY
     (.env is loaded by docker compose; OPENAI_API_KEY never lives in yaml)
"""
from __future__ import annotations

import os
import re
from copy import deepcopy
from pathlib import Path
from typing import Any

import yaml

DEFAULT_ENV = "local"

# catalog.schema.table (Unity Catalog) vs filesystem path / relative path
UC_TABLE_RE = re.compile(
    r"^[A-Za-z0-9_][A-Za-z0-9_\-]*\.[A-Za-z0-9_][A-Za-z0-9_\-]*\.[A-Za-z0-9_][A-Za-z0-9_\-]*$"
)


def is_uc_table(name: str) -> bool:
    """True when the configured target is a Unity Catalog table name."""
    return bool(UC_TABLE_RE.match(str(name)))


def llm_enabled() -> bool:
    """LLM mode is on iff an API key is present in the environment."""
    return bool(os.environ.get("OPENAI_API_KEY"))


def _deep_merge(base: dict, overlay: dict) -> dict:
    out = deepcopy(base)
    for key, value in (overlay or {}).items():
        if isinstance(value, dict) and isinstance(out.get(key), dict):
            out[key] = _deep_merge(out[key], value)
        else:
            out[key] = deepcopy(value)
    return out


def find_repo_root() -> Path:
    """Repo root = MEDALLION_REPO_ROOT if set, else derived from this file
    (which lives at <repo>/src/common/config.py)."""
    env_root = os.environ.get("MEDALLION_REPO_ROOT")
    if env_root:
        return Path(env_root).expanduser().resolve()
    return Path(__file__).resolve().parents[2]


class Config:
    """Read-only view over the merged config with dotted-path access."""

    def __init__(self, data: dict, repo_root: Path, env: str):
        self._data = data
        self.repo_root = repo_root
        self.env = env

    def get(self, dotted: str, default: Any = None) -> Any:
        node: Any = self._data
        for part in dotted.split("."):
            if not isinstance(node, dict) or part not in node:
                return default
            node = node[part]
        return node

    def require(self, dotted: str) -> Any:
        value = self.get(dotted)
        if value is None:
            raise KeyError(f"Missing required config key: {dotted}")
        return value

    def raw(self) -> dict:
        return self._data

    def path(self, key: str) -> str:
        """Resolve paths.<key>: relative paths anchor to the repo root;
        absolute paths and UC table names pass through unchanged."""
        value = self.get(f"paths.{key}")
        if value is None:
            raise KeyError(f"paths.{key} is not configured")
        if os.path.isabs(value) or is_uc_table(value):
            return value
        return str(self.repo_root / value)

    def raw_csv(self) -> str:
        """Raw source location: UC volume on Databricks, local CSV otherwise."""
        if self.get("databricks.mode"):
            return self.require("databricks.raw_source")
        return self.path("raw_csv")

    def __repr__(self) -> str:  # pragma: no cover - debug aid
        return f"Config(env={self.env!r}, root={self.repo_root!r})"


def load_config(env: str | None = None, config_path: str | None = None) -> Config:
    """Load config.yaml, deep-merge the environment overlay, return Config."""
    env = (env or os.environ.get("MEDALLION_ENV") or DEFAULT_ENV).lower()
    root = find_repo_root()
    base_file = Path(config_path) if config_path else root / "config" / "config.yaml"
    data = yaml.safe_load(base_file.read_text(encoding="utf-8")) or {}
    overlay_file = root / "config" / "envs" / f"{env}.yaml"
    if overlay_file.exists():
        data = _deep_merge(data, yaml.safe_load(overlay_file.read_text(encoding="utf-8")) or {})
    return Config(data, root, env)
