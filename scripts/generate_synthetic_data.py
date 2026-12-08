#!/usr/bin/env python3
"""Generate a synthetic raw ticket CSV that reproduces the *observed* quality
issues of the real dataset, so the local Docker pipeline is fully runnable
without access to the private Unity Catalog volume.

Messiness reproduced (proportions mimic the Phase-1 profile of the real file):
  * ticket_id: trailing spaces, N/A / NULL / bare-number placeholders
  * created_at / resolved_at: all 8 observed formats (ISO-T, ISO-space,
    US AM/PM, US date-only, month-first dashes, day-month-name, ISO date-only,
    epoch seconds) plus NULL / ??? junk
  * category / priority / status: casing + abbreviation variants, urgent!!!,
    ASAP, literal "null" strings
  * cost: $-prefixed, negative values, N/A / TBD / error / null sentinels,
    blanks
  * sla_hours: -1, 0, 999 sentinels, N/A
  * resolved_at earlier than created_at (invalid sequences)
  * duplicate business keys (same ticket_id twice with different payloads)

Usage:
  python scripts/generate_synthetic_data.py --rows 10000 --out data/raw_tickets.csv
"""
from __future__ import annotations

import argparse
import csv
import random
from datetime import datetime, timedelta
from pathlib import Path

COLUMNS = [
    "ticket_id", "created_at", "resolved_at", "category", "priority",
    "status", "building", "description", "submitted_by", "assigned_to",
    "resolution_notes", "cost", "sla_hours",
]

CATEGORIES = [
    "Fire Safety", "fire safety", "Fire/Safety", "Sprinkler", "Fire Alarm",
    "Pest", "pest control", "Pest Control", "Exterminator",
    "PLUMBING", "Plumbing", "plumbing", "Water/Plumbing", "water issue",
    "SECURITY", "Security", "security", "Access Control", "Badge/Access",
    "Housekeeping", "janitorial", "Janitorial", "CLEANING", "Cleaning", "cleaning",
    "ELEVATOR", "Elevator", "elevator", "Lift", "Vertical Transport",
    "electrical", "Electrical Systems", "Power", "power issue",
    "IT/Network", "Network", "WiFi", "Connectivity",
    "General Maintenance", "general maintenance", "Maintenance", "Misc", "Other",
]
PRIORITIES = ["critical", "CRITICAL", "Critical", "crit", "urgent!!!", "ASAP",
              "high", "High", "HIGH", "hi",
              "medium", "Medium", "med", "MED", "Normal",
              "low", "LOW", "Low", "lo", "null", "???"]
STATUSES = ["Open", "In Progress", "Pending Vendor", "Escalated",
            "Resolved", "Closed", "NULL", "unknown", "???"]
BUILDINGS = ["HQ Floor 1", "HQ Floor 2", "HQ Floor 3", "Tower A", "Tower B",
             "Building 3", "Building 7", "Main Office", "Data Center 1",
             "Remote Site Alpha", "Remote Site Beta", "Warehouse North",
             "Warehouse South", "Annex East", "Annex West", "Cafeteria Block",
             "Parking Garage", "???", "unknown", "test building"]
PEOPLE = ["Chris Taylor", "Emily Brown", "jane doe", "John Smith", "john smith",
          "M. Johnson", "michael johnson", "Sarah Williams", "test", "admin"]
ASSIGNEES = ["maintenance team", "vendor tech", "ABC Mechanical", "overnight crew",
             "PestPro Services", "Joe (in-house)", "CityWide Electric"]
ISSUE_TEXTS = [
    "Breaker keeps tripping in server room {room}. Critical — affects production systems.",
    "smoke detector beeping {building}",
    "Emergency exit sign burnt out, {building} {room} floor east stairwell.",
    "Restrooms on {room} floor haven't been serviced today.",
    "Temperature control issue in conference room {room}.",
    "Wasp nest forming on {building} exterior, near entrance.",
    "Fire alarm triggered in {building}, {room} floor. No visible fire.",
    "WiFi dropping intermittently across {building}.",
    "Elevator making grinding noises, {building}.",
    "Leaking pipe under sink, {building} room {room}.",
]
NOTES = ["Fixed immediately", "Replaced faulty part", "Vendor dispatched",
         "Work scheduled for next week", "Monitoring the fix", ""]


def fmt_created(dt: datetime, r: random.Random) -> str:
    """Render a datetime in one of the 8 observed raw formats (or junk)."""
    choice = r.random()
    if choice < 0.04:
        return r.choice(["NULL", "???"])
    if choice < 0.05:
        return str(int(dt.timestamp()))                       # epoch seconds
    if choice < 0.30:
        return dt.strftime("%Y-%m-%dT%H:%M:%S")
    if choice < 0.50:
        return dt.strftime("%Y-%m-%d %H:%M:%S")
    if choice < 0.65:
        return dt.strftime("%m/%d/%Y %I:%M %p")
    if choice < 0.75:
        return dt.strftime("%m/%d/%Y")
    if choice < 0.85:
        return dt.strftime("%m-%d-%Y %H:%M:%S")
    if choice < 0.95:
        return dt.strftime("%d-%b-%Y %H:%M")
    return dt.strftime("%Y-%m-%d")


def fmt_cost(r: random.Random) -> str:
    value = round(r.uniform(10, 5000), 2)
    choice = r.random()
    if choice < 0.10:
        return ""                        # blank
    if choice < 0.14:
        return r.choice(["NULL", "N/A", "TBD", "error"])
    if choice < 0.20:
        return f"${value:,.2f}"          # currency prefix
    if choice < 0.24:
        return f"-{value:.2f}"           # negative — flagged in Silver
    return f"{value:.2f}"


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rows", type=int, default=10000)
    parser.add_argument("--out", default="data/raw_tickets.csv")
    parser.add_argument("--seed", type=int, default=42, help="Deterministic seed")
    args = parser.parse_args()

    r = random.Random(args.seed)
    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)

    with open(out, "w", newline="", encoding="utf-8") as fh:
        writer = csv.writer(fh, quoting=csv.QUOTE_MINIMAL)
        writer.writerow(COLUMNS)
        for i in range(args.rows):
            tid = f"TKT-{1000 + i}"
            if r.random() < 0.002:
                tid = r.choice(["N/A", "NULL", str(r.randint(1, 99))])
            elif r.random() < 0.05:
                tid = f"TKT-{1000 + i} "          # trailing space

            created = datetime(2024, 1, 1) + timedelta(days=r.randint(0, 540),
                                                       minutes=r.randint(0, 1439))
            if r.random() < 0.52:                  # ~half unresolved
                resolved_raw = ""
            else:
                delta = timedelta(hours=r.uniform(-48, 200))  # includes invalid sequences
                resolved_raw = fmt_created(created + delta, r)

            building = r.choice(BUILDINGS)
            desc = r.choice(ISSUE_TEXTS).format(building=building, room=r.randint(1, 40))

            sla = r.choice(["4", "8", "24", "48", "72", "0", "-1", "999", "N/A"])
            writer.writerow([
                tid, fmt_created(created, r), resolved_raw,
                r.choice(CATEGORIES), r.choice(PRIORITIES), r.choice(STATUSES),
                building, desc if r.random() > 0.01 else "",
                r.choice(PEOPLE),
                r.choice(ASSIGNEES) if r.random() > 0.30 else "",
                r.choice(NOTES), fmt_cost(r), sla,
            ])

        # Deliberate duplicate business key: identical ticket_id, different payload.
        writer.writerow([
            "TKT-1000", fmt_created(created, r), "",
            "PLUMBING", "high", "Open", building, "Duplicate of TKT-1000 with edits.",
            "John Smith", "ABC Mechanical", "", "99.99", "24",
        ])

    print(f"Wrote {args.rows + 1:,} rows to {out}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
