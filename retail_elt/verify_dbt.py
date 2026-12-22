"""Reconcile a fresh local dbt demo against the source generator."""
import argparse
from datetime import date, timedelta
from pathlib import Path
import json

from retail_elt.source import make_batch, SOURCES


def main():
    import duckdb

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--start", type=date.fromisoformat, default=date(2026, 1, 1))
    parser.add_argument("--days", type=int, default=4)
    parser.add_argument("--database", type=Path, default=Path("work/retail.duckdb"))
    args = parser.parse_args()
    if args.days < 1:
        parser.error("--days must be positive")
    expected_counts = {name: 0 for name in SOURCES}
    expected_rows = []
    for i in range(args.days):
        day = args.start + timedelta(days=i)
        batch = make_batch(day.isoformat())
        for name, rows in batch.items():
            expected_counts[name] += len(rows)
        gross = sum(s["quantity"] * s["unit_price_cents"] for s in batch["sales"])
        refund = sum(r["refund_cents"] for r in batch["returns"])
        stock = sum(s["on_hand"] for s in batch["inventory"])
        expected_rows.append((day,len(batch["sales"]),len(batch["returns"]),gross,refund,gross-refund,stock))
    with duckdb.connect(str(args.database), read_only=True) as db:
        actual_counts = {name:db.execute(f"select count(*) from analytics.fact_{name}").fetchone()[0] for name in SOURCES}
        raw_counts = {name:db.execute(f"select count(*) from raw.{name}").fetchone()[0] for name in SOURCES}
        actual_rows = db.execute("select * from analytics.daily_kpis order by date_key").fetchall()
    if actual_counts != expected_counts or raw_counts != expected_counts:
        raise AssertionError("Fact, raw, and expected row counts differ")
    if actual_rows != expected_rows:
        raise AssertionError("Actual KPI rows differ from expected rows")
    print(json.dumps({"fact_counts":actual_counts,"raw_counts":raw_counts,
                      "daily_kpi_reconciliation":f"{args.days}/{args.days} dates match generator exactly",
                      "source_rows_expected":expected_counts}, indent=2))


if __name__ == "__main__":
    main()
