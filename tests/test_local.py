import json
from pathlib import Path
import sqlite3
import tempfile
import unittest

from retail_elt.source import generate, make_batch
from retail_elt.local import connect, ingest, report, quality_checks


class LocalPipelineTest(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.conn = connect(self.root / "warehouse.sqlite")
        self.addCleanup(self.conn.close)
        self.day = "2026-01-01"

    def load(self, day):
        generate(day, self.root)
        return ingest(self.conn, day, self.root)

    def test_daily_increment_and_replay(self):
        self.assertEqual(self.load(self.day), "loaded")
        self.assertEqual(self.load(self.day), "skipped unchanged batch")
        self.assertEqual(self.load("2026-01-02"), "loaded")
        checks = quality_checks(self.conn)
        self.assertEqual(checks["fact_rows"]["sales"], 240)
        self.assertEqual(checks["fact_rows"]["inventory"], 30)
        self.assertEqual(checks["batches"], 2)
        self.assertTrue(all(checks["checks"].values()))

    def test_report_matches_source(self):
        self.load(self.day)
        batch = make_batch(self.day)
        gross = sum(s["quantity"] * s["unit_price_cents"] for s in batch["sales"])
        refunds = sum(r["refund_cents"] for r in batch["returns"])
        row = report(self.conn)[0]
        self.assertEqual(row["gross_cents"], gross)
        self.assertEqual(row["refund_cents"], refunds)
        self.assertEqual(row["net_cents"], gross - refunds)
        self.assertEqual(row["day_end_on_hand"], sum(i["on_hand"] for i in batch["inventory"]))

    def test_immutable_partition(self):
        self.load(self.day)
        file = self.root / "sales" / f"date={self.day}" / "batch.jsonl"
        with file.open("a") as f:
            f.write(file.read_text().splitlines()[0] + "\n")
        with self.assertRaisesRegex(ValueError, "immutable"):
            ingest(self.conn, self.day, self.root)
        self.assertEqual(quality_checks(self.conn)["fact_rows"]["sales"], 120)

    def test_duplicate_rolls_back_all_tables(self):
        files = generate(self.day, self.root)
        with files["sales"].open("a") as f:
            f.write(files["sales"].read_text().splitlines()[0] + "\n")
        with self.assertRaises(sqlite3.IntegrityError):
            ingest(self.conn, self.day, self.root)
        self.assertEqual(quality_checks(self.conn)["fact_rows"]["sales"], 0)
        self.assertEqual(self.conn.execute("SELECT count(*) FROM raw_events").fetchone()[0], 0)

    def test_orphan_return_rolls_back(self):
        files = generate(self.day, self.root)
        rows = [json.loads(x) for x in files["returns"].read_text().splitlines()]
        rows[0]["sale_id"] = "missing"
        files["returns"].write_text("".join(json.dumps(r) + "\n" for r in rows))
        with self.assertRaisesRegex(ValueError, "missing sale"):
            ingest(self.conn, self.day, self.root)
        self.assertEqual(quality_checks(self.conn)["batches"], 0)

    def test_bad_inventory_rolls_back(self):
        files = generate(self.day, self.root)
        rows = [json.loads(x) for x in files["inventory"].read_text().splitlines()]
        rows[0]["on_hand"] = -1
        files["inventory"].write_text("".join(json.dumps(r) + "\n" for r in rows))
        with self.assertRaises(ValueError):
            ingest(self.conn, self.day, self.root)
        self.assertEqual(quality_checks(self.conn)["batches"], 0)

if __name__ == "__main__":
    unittest.main()
