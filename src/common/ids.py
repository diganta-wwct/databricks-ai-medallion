"""Deterministic id and hash helpers.

Design notes:
* row_hash — SHA-256 over the FULL raw row: every original column name and
  value, sorted by column name, joined with the \x1f unit separator.  It is
  deliberately NOT keyed on ticket_id (placeholder ids like N/A are shared
  by unrelated tickets).  The Python reference implementation here is used
  by the test suite to verify the Spark-side expression.
* ingestion_batch_id — SHA-256(source file name + file content hash), so the
  same unchanged file always yields the same batch id (idempotent
  reprocessing), while a file with appended late-arriving rows yields a new
  batch id and only its new row_hashes merge in.
* run_id — uuid4 per pipeline invocation; correlation key in audits only.
"""
from __future__ import annotations

import hashlib
import uuid
from pathlib import Path

UNIT_SEP = "\x1f"


def sha256_text(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def row_hash(row: dict) -> str:
    """Python reference for the Bronze row_hash (sorted col name + value)."""
    parts = [
        f"{name}{UNIT_SEP}{'' if row.get(name) is None else str(row.get(name))}"
        for name in sorted(row)
    ]
    return sha256_text(UNIT_SEP.join(parts))


def normalize_description(text: str | None) -> str:
    """Cache-key normalisation for free text: lowercase, collapse whitespace."""
    return " ".join((text or "").lower().split())


def description_hash(text: str | None) -> str:
    return sha256_text(normalize_description(text))


def sha256_file(path: str | Path, chunk_size: int = 1 << 20) -> str:
    """Streaming content hash of a file (never loads it into memory)."""
    digest = hashlib.sha256()
    with open(path, "rb") as fh:
        while chunk := fh.read(chunk_size):
            digest.update(chunk)
    return digest.hexdigest()


def deterministic_batch_id(source_name: str, content_hash: str) -> str:
    """Stable batch id for a given file CONTENT (rerun → same id)."""
    return sha256_text(f"{source_name}{UNIT_SEP}{content_hash}")[:16]


def new_run_id() -> str:
    return uuid.uuid4().hex
