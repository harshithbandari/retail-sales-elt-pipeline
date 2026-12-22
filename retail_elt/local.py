"""SQLite implementation of the raw-to-star ELT flow; no cloud accounts needed."""
from datetime import date
from pathlib import Path
import hashlib
import json
import sqlite3

from .source import SOURCES

SCHEMA = """
CREATE TABLE IF NOT EXISTS batches(
  batch_date TEXT PRIMARY KEY, manifest_sha256 TEXT NOT NULL,
  sales_rows INTEGER NOT NULL, return_rows INTEGER NOT NULL, inventory_rows INTEGER NOT NULL,
  loaded_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE TABLE IF NOT EXISTS raw_events(
  batch_date TEXT NOT NULL, source TEXT NOT NULL CHECK(source IN ('sales','returns','inventory')),
  line_no INTEGER NOT NULL, payload TEXT NOT NULL, PRIMARY KEY(batch_date, source, line_no)
);
CREATE TABLE IF NOT EXISTS dim_date(date_key TEXT PRIMARY KEY, year INTEGER NOT NULL, month INTEGER NOT NULL, day INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS dim_product(product_id TEXT PRIMARY KEY, product_name TEXT NOT NULL, category TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS dim_store(store_id TEXT PRIMARY KEY, city TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS fact_sales(
  sale_id TEXT PRIMARY KEY, date_key TEXT NOT NULL REFERENCES dim_date(date_key),
  product_id TEXT NOT NULL REFERENCES dim_product(product_id), store_id TEXT NOT NULL REFERENCES dim_store(store_id),
  quantity INTEGER NOT NULL CHECK(quantity > 0), unit_price_cents INTEGER NOT NULL CHECK(unit_price_cents >= 0),
  gross_cents INTEGER NOT NULL CHECK(gross_cents = quantity * unit_price_cents)
);
CREATE TABLE IF NOT EXISTS fact_returns(
  return_id TEXT PRIMARY KEY, sale_id TEXT NOT NULL REFERENCES fact_sales(sale_id), date_key TEXT NOT NULL REFERENCES dim_date(date_key),
  product_id TEXT NOT NULL REFERENCES dim_product(product_id), store_id TEXT NOT NULL REFERENCES dim_store(store_id),
  quantity INTEGER NOT NULL CHECK(quantity > 0), refund_cents INTEGER NOT NULL CHECK(refund_cents >= 0)
);
CREATE TABLE IF NOT EXISTS fact_inventory(
  snapshot_id TEXT PRIMARY KEY, date_key TEXT NOT NULL REFERENCES dim_date(date_key),
  product_id TEXT NOT NULL REFERENCES dim_product(product_id), store_id TEXT NOT NULL REFERENCES dim_store(store_id),
  on_hand INTEGER NOT NULL CHECK(on_hand >= 0), UNIQUE(date_key, product_id, store_id)
);
CREATE INDEX IF NOT EXISTS sales_by_day ON fact_sales(date_key);
CREATE INDEX IF NOT EXISTS returns_by_day ON fact_returns(date_key);
CREATE INDEX IF NOT EXISTS inventory_by_day ON fact_inventory(date_key);
"""
# Aggregate each fact separately; prevents sales and returns from multiplying each other.
REPORT = """
WITH sales AS (
 SELECT date_key, count(*) AS sales_lines, sum(gross_cents) AS gross_cents FROM fact_sales GROUP BY 1
), returns AS (
 SELECT date_key, count(*) AS return_lines, sum(refund_cents) AS refund_cents FROM fact_returns GROUP BY 1
), inventory AS (
 SELECT date_key, sum(on_hand) AS day_end_on_hand FROM fact_inventory GROUP BY 1
)
SELECT s.date_key, s.sales_lines, coalesce(r.return_lines,0) AS return_lines, s.gross_cents,
       coalesce(r.refund_cents,0) AS refund_cents,
       s.gross_cents-coalesce(r.refund_cents,0) AS net_cents, i.day_end_on_hand
FROM sales s LEFT JOIN returns r USING(date_key) LEFT JOIN inventory i USING(date_key) ORDER BY 1
"""


def connect(db_path: Path) -> sqlite3.Connection:
    db_path.parent.mkdir(parents=True, exist_ok=True)
    connection = sqlite3.connect(db_path)
    connection.execute("PRAGMA foreign_keys=ON")
    connection.executescript(SCHEMA)
    return connection


def integer(row, key, minimum=0):
    value = row[key]
    if isinstance(value, bool) or not isinstance(value, int) or value < minimum:
        raise ValueError(f"{key} must be integer >= {minimum}")
    return value


def nonempty(row, *keys):
    for key in keys:
        value = row[key]
        if not isinstance(value, str) or not value.strip():
            raise ValueError(f"{key} must be nonempty string")


def dimension(connection, row):
    nonempty(row, "product_id", "product_name", "category", "store_id", "city")
    connection.execute(
        "INSERT INTO dim_product VALUES(?,?,?) ON CONFLICT(product_id) DO UPDATE SET product_name=excluded.product_name,category=excluded.category",
        tuple(row[x] for x in ("product_id", "product_name", "category")),
    )
    connection.execute(
        "INSERT INTO dim_store VALUES(?,?) ON CONFLICT(store_id) DO UPDATE SET city=excluded.city",
        tuple(row[x] for x in ("store_id", "city")),
    )


def ingest(connection: sqlite3.Connection, day: str, source_root: Path) -> str:
    """Load one date atomically; replays of an unchanged partition are no-ops."""
    d = date.fromisoformat(day)
    payloads, manifest = {}, hashlib.sha256()
    for entity in SOURCES:
        raw = (source_root / entity / f"date={day}" / "batch.jsonl").read_bytes()
        manifest.update(entity.encode() + b"\0" + hashlib.sha256(raw).digest())
        payloads[entity] = [json.loads(line) for line in raw.splitlines()]
    checksum = manifest.hexdigest()
    with connection:
        connection.execute("BEGIN IMMEDIATE")
        prev = connection.execute("SELECT manifest_sha256 FROM batches WHERE batch_date=?", (day,)).fetchone()
        if prev:
            if prev[0] != checksum:
                raise ValueError("Partition content changed; immutable batch cannot be replayed")
            return "skipped unchanged batch"
        connection.execute("INSERT OR IGNORE INTO dim_date VALUES(?,?,?,?)", (day, d.year, d.month, d.day))
        for entity, rows in payloads.items():
            for line_no, row in enumerate(rows,1):
                if not isinstance(row, dict) or row.get("date") != day:
                    raise ValueError("Source row does not match partition date")
                connection.execute("INSERT INTO raw_events VALUES(?,?,?,?)", (day, entity, line_no, json.dumps(row, sort_keys=True)))
                if entity == "sales":
                    nonempty(row, "sale_id")
                    dimension(connection, row)
                    qty, price = integer(row, "quantity", 1), integer(row, "unit_price_cents")
                    connection.execute("INSERT INTO fact_sales VALUES(?,?,?,?,?,?,?)",
                                       (row["sale_id"],day,row["product_id"],row["store_id"],qty,price,qty*price))
                elif entity == "returns":
                    nonempty(row, "sale_id", "return_id")
                    qty, refund = integer(row, "quantity", 1), integer(row, "refund_cents")
                    sale = connection.execute("SELECT product_id,store_id,quantity,unit_price_cents,date_key FROM fact_sales WHERE sale_id=?", (row["sale_id"],)).fetchone()
                    if sale is None:
                        raise ValueError("Return references missing sale")
                    prior = connection.execute("SELECT coalesce(sum(quantity),0) FROM fact_returns WHERE sale_id=?", (row["sale_id"],)).fetchone()[0]
                    if qty + prior > sale[2] or refund != qty*sale[3] or day < sale[4]:
                        raise ValueError("Return quantity, date or refund invalid")
                    connection.execute("INSERT INTO fact_returns VALUES(?,?,?,?,?,?,?)",
                                       (row["return_id"],row["sale_id"],day,sale[0],sale[1],qty,refund))
                else:
                    nonempty(row, "snapshot_id")
                    dimension(connection, row)
                    stock = integer(row, "on_hand")
                    connection.execute("INSERT INTO fact_inventory VALUES(?,?,?,?,?)",
                                       (row["snapshot_id"],day,row["product_id"],row["store_id"],stock))
        connection.execute("INSERT INTO batches(batch_date,manifest_sha256,sales_rows,return_rows,inventory_rows) VALUES(?,?,?,?,?)",
                           (day,checksum,*(len(payloads[x]) for x in SOURCES)))
    return "loaded"


def quality_checks(connection: sqlite3.Connection) -> dict:
    violations = connection.execute("PRAGMA foreign_key_check").fetchall()
    counts = dict(connection.execute("SELECT source,count(*) FROM raw_events GROUP BY source"))
    warehouse = {
        source: connection.execute(f"SELECT count(*) FROM fact_{source}").fetchone()[0]
        for source in SOURCES
    }
    reconciliation = all(counts.get(source, 0) == count for source, count in warehouse.items())
    checks = {
        "referential_integrity": not violations,
        "source_to_fact_reconciliation": reconciliation,
        "nonnegative_net_sales": connection.execute(f"SELECT count(*) FROM ({REPORT}) WHERE net_cents < 0").fetchone()[0] == 0,
    }
    return {"checks": checks, "fact_rows": warehouse, "raw_rows": counts,
            "batches": connection.execute("SELECT count(*) FROM batches").fetchone()[0]}


def report(connection):
    cursor = connection.execute(REPORT)
    keys = [col[0] for col in cursor.description]
    return [dict(zip(keys,row)) for row in cursor.fetchall()]
