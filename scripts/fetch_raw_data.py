#!/usr/bin/env python3
"""Copy the raw ticket CSV from its source location into the repo's data/ folder.

The SOURCE is read-only — this script never modifies the raw file. It refuses
to overwrite an existing destination unless --force is passed (protects
against accidentally re-copying over a dataset under investigation).

Works in two modes:
  * On Databricks (source is a /Volumes/... Unity Catalog volume path):
    uses dbutils.fs to copy into the workspace checkout of this repo.
  * Locally: a plain file copy (source may be any local path).

Usage:
  python scripts/fetch_raw_data.py \
      --source "/Volumes/hyrloop_prod/hyrloop_raw/hyperloop_raw/Raw Ticket_DE.csv" \
      --dest data/raw_tickets.csv
"""
from __future__ import annotations

import argparse
import shutil
import sys
from pathlib import Path

EXPECTED_COLUMNS = [
    "ticket_id", "created_at", "resolved_at", "category", "priority",
    "status", "building", "description", "submitted_by", "assigned_to",
    "resolution_notes", "cost", "sla_hours",
]


def validate_header(csv_path: Path) -> list[str]:
    """Read the first line and return the column names; fail loudly on mismatch."""
    with open(csv_path, "r", encoding="utf-8-sig") as fh:
        header = [c.strip() for c in fh.readline().split(",")]
    if header != EXPECTED_COLUMNS:
        sys.exit(
            f"FATAL: header mismatch.\n  expected: {EXPECTED_COLUMNS}\n  got:      {header}"
        )
    return header


def copy_from_volume(source: str, dest: Path) -> None:
    """Copy a UC-volume file to a local path using dbutils (Databricks driver)."""
    dbfs_source = source.replace("/Volumes/", "dbfs:/Volumes/", 1)
    dest.parent.mkdir(parents=True, exist_ok=True)
    # noqa explains the late import: dbutils only exists on a Databricks driver.
    dbutils.fs.cp(dbfs_source, f"file:{dest.resolve()}")  # noqa: F821


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", required=True, help="Source CSV path (UC volume path on Databricks, or local path)")
    parser.add_argument("--dest", default="data/raw_tickets.csv", help="Destination path inside the repo")
    parser.add_argument("--force", action="store_true", help="Overwrite an existing destination")
    args = parser.parse_args()

    dest = Path(args.dest)
    if dest.exists() and not args.force:
        sys.exit(f"FATAL: {dest} already exists — pass --force to overwrite.")

    if args.source.startswith("/Volumes/"):
        copy_from_volume(args.source, dest)
    else:
        shutil.copyfile(args.source, dest)

    header = validate_header(dest)
    rows = sum(1 for _ in open(dest, "r", encoding="utf-8-sig")) - 1
    print(f"Copied {rows:,} data rows with {len(header)} columns to {dest}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
