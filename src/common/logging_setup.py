"""Centralised logging: console always, logs/pipeline.log when configured."""
from __future__ import annotations

import logging
import os
import sys
from pathlib import Path

_FORMAT = "%(asctime)s | %(levelname)-7s | %(name)s | %(message)s"
_ROOT_NAME = "medallion"


def configure_logging(level: str | None = None, log_dir: str | Path | None = None) -> logging.Logger:
    """Idempotent root-logger setup; call once from the orchestrator."""
    root = logging.getLogger(_ROOT_NAME)
    if root.handlers:
        return root
    root.setLevel((level or os.environ.get("MEDALLION_LOG_LEVEL", "INFO")).upper())
    formatter = logging.Formatter(_FORMAT)

    console = logging.StreamHandler(sys.stdout)
    console.setFormatter(formatter)
    root.addHandler(console)

    if log_dir:
        Path(log_dir).mkdir(parents=True, exist_ok=True)
        file_handler = logging.FileHandler(Path(log_dir) / "pipeline.log", encoding="utf-8")
        file_handler.setFormatter(formatter)
        root.addHandler(file_handler)

    root.propagate = False
    return root


def get_logger(name: str) -> logging.Logger:
    """Child logger under the medallion root (propagates to its handlers)."""
    configure_logging()  # no-op once configured
    return logging.getLogger(f"{_ROOT_NAME}.{name}")
