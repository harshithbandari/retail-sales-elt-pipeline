"""CLI: run python -m retail_elt --start YYYY-MM-DD --days N."""
import argparse
import csv
from datetime import date, timedelta
import json
from pathlib import Path
import sqlite3

from .source import generate
from .local import connect, ingest, quality_checks, report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--start", default="2026-01-01", type=date.fromisoformat)
    parser.add_argument("--days", default=3, type=int)
    parser.add_argument("--workdir", default=Path("work"), type=Path)
    args = parser.parse_args()
    if args.days < 1:
        parser.error("--days must be positive")
    root = args.workdir
    with connect(root / "warehouse.sqlite") as connection:
        outcomes = {}
        for offset in range(args.days):
            day = (args.start + timedelta(days=offset)).isoformat()
            generate(day, root / "source")
            outcomes[day] = ingest(connection, day, root / "source")
        checks = quality_checks(connection)
        rows = report(connection)
        root.mkdir(parents=True, exist_ok=True)
        (root / "quality.json").write_text(json.dumps(checks, indent=2) + "\n")
        with (root / "daily_kpis.csv").open("w", newline="") as output:
            writer = csv.DictWriter(output, fieldnames=list(rows[0]))
            writer.writeheader()
            writer.writerows(rows)
        print(json.dumps({"load_outcomes": outcomes, **checks}, indent=2))
        if not all(checks["checks"].values()):
            raise SystemExit(1)


if __name__ == "__main__":
    main()
