"""Generate deterministic, entirely synthetic retail events as partitioned JSONL."""
from datetime import date
from pathlib import Path
import json
import random

PRODUCTS = [
    ("P001", "Coffee", "Grocery", 1299),
    ("P002", "Tea", "Grocery", 799),
    ("P003", "Travel mug", "Home", 1699),
    ("P004", "Notebook", "Office", 499),
    ("P005", "Backpack", "Accessories", 4599),
]
STORES = [("S01", "Chicago"), ("S02", "Dallas"), ("S03", "Boston")]
SOURCES = ("sales", "returns", "inventory")


def make_batch(day: str) -> dict:
    d = date.fromisoformat(day)
    rng = random.Random(d.toordinal())
    sales = []
    returns = []
    inventory = []
    for i in range(120):
        p_id, product, category, price = rng.choice(PRODUCTS)
        s_id, city = rng.choice(STORES)
        qty = rng.randint(1, 4)
        sale = {
            "sale_id": f"{day}-{i:04d}", "date": day, "product_id": p_id,
            "product_name": product, "category": category, "store_id": s_id,
            "city": city, "quantity": qty, "unit_price_cents": price,
        }
        sales.append(sale)
        if rng.random() < 0.10:
            returns.append({
                "return_id": "R-" + sale["sale_id"], "sale_id": sale["sale_id"],
                "date": day, "quantity": rng.randint(1, qty),
                "refund_cents": 0,
            })
            returns[-1]["refund_cents"] = returns[-1]["quantity"] * price
    for p_id, product, category, _ in PRODUCTS:
        for s_id, city in STORES:
            inventory.append({
                "snapshot_id": f"{day}-{s_id}-{p_id}", "date": day,
                "product_id": p_id, "product_name": product, "category": category,
                "store_id": s_id, "city": city, "on_hand": rng.randint(10, 180),
            })
    return {"sales": sales, "returns": returns, "inventory": inventory}


def generate(day: str, root: Path) -> dict[str, Path]:
    """One immutable source file per entity/day, suitable for S3 upload."""
    result = {}
    for entity, rows in make_batch(day).items():
        path = root / entity / f"date={day}" / "batch.jsonl"
        path.parent.mkdir(parents=True, exist_ok=True)
        content = "".join(json.dumps(row, sort_keys=True, separators=(",", ":")) + "\n" for row in rows)
        if path.exists() and path.read_text() != content:
            raise ValueError(f"Would overwrite modified source partition: {path}")
        path.write_text(content)
        result[entity] = path
    return result
