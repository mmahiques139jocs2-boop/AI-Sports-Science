#!/usr/bin/env python3
"""One-time, validated migration from data/studies.csv to 5-year gzip partitions."""
import csv
import gzip
import hashlib
import json
from collections import defaultdict
from pathlib import Path

DATA = Path("data")
SOURCE = DATA / "studies.csv"
OUT = DATA / "studies"
MARKER = OUT / ".migration_complete"

def partition_for(row):
    raw = str(row.get("year", "") or "").strip()
    try:
        year = int(raw[:4])
        if not 0 <= year <= 9999:
            raise ValueError
        start = (year // 5) * 5
        return f"{start:04d}-{start + 4:04d}"
    except (TypeError, ValueError):
        return "unknown"

def main():
    if not SOURCE.exists():
        raise SystemExit(f"Missing source backup: {SOURCE}")
    OUT.mkdir(parents=True, exist_ok=True)

    with SOURCE.open("r", encoding="utf-8-sig", newline="") as f:
        reader = csv.DictReader(f)
        fields = reader.fieldnames
        if not fields or "year" not in fields:
            raise SystemExit("Source CSV has no valid header/year column.")
        groups = defaultdict(list)
        seen = set()
        total = 0
        for row in reader:
            key = (row.get("dedupe_key") or "").strip()
            if key:
                if key in seen:
                    raise SystemExit(f"Duplicate dedupe_key in backup: {key}")
                seen.add(key)
            groups[partition_for(row)].append(row)
            total += 1

    if total == 0:
        raise SystemExit("Source CSV is empty; refusing to mark migration complete.")

    # Write temporary files first. The original CSV is never modified.
    written = []
    for name, rows in sorted(groups.items()):
        target = OUT / f"{name}.csv.gz"
        temp = OUT / f".{name}.csv.gz.tmp"
        with gzip.open(temp, "wt", encoding="utf-8", newline="", compresslevel=6) as f:
            writer = csv.DictWriter(f, fieldnames=fields)
            writer.writeheader()
            writer.writerows(rows)
        written.append((temp, target, len(rows)))

    # Validate all temporary archives before replacing any target.
    checked = 0
    checked_keys = set()
    for temp, _, expected in written:
        with gzip.open(temp, "rt", encoding="utf-8", newline="") as f:
            reader = csv.DictReader(f)
            rows = list(reader)
        if len(rows) != expected:
            raise SystemExit(f"Validation failed for {temp.name}: {len(rows)} != {expected}")
        for row in rows:
            key = (row.get("dedupe_key") or "").strip()
            if key:
                if key in checked_keys:
                    raise SystemExit(f"Duplicate key across partitions: {key}")
                checked_keys.add(key)
        checked += len(rows)

    if checked != total or (seen and checked_keys != seen):
        raise SystemExit(f"Global validation failed: source={total}, output={checked}")

    for temp, target, _ in written:
        temp.replace(target)

    # Marker is written last, only after every archive passed validation.
    summary = {
        "status": "completed",
        "source": str(SOURCE),
        "rows": total,
        "unique_dedupe_keys": len(seen),
        "partitions": {target.name: count for _, target, count in written},
        "source_sha256": hashlib.sha256(SOURCE.read_bytes()).hexdigest()
    }
    MARKER.write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(summary, indent=2))

if __name__ == "__main__":
    main()
