"""Load the same raw JSONL source into DuckDB, then run dbt build separately."""
import argparse
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
import hashlib

from .source import generate, SOURCES


def main():
    import duckdb

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--start", type=date.fromisoformat, default=date(2026, 1, 1))
    parser.add_argument("--days", type=int, default=3)
    parser.add_argument("--workdir", type=Path, default=Path("work"))
    args = parser.parse_args()
    if args.days < 1:
        parser.error("--days must be positive")
    args.workdir.mkdir(exist_ok=True, parents=True)
    path = args.workdir / "retail.duckdb"
    with duckdb.connect(str(path)) as db:
        db.execute("create schema if not exists raw")
        db.execute("create table if not exists raw.load_manifest(source_filename varchar primary key, sha256 varchar not null)")
        for entity in SOURCES:
            db.execute(f"create table if not exists raw.{entity}(payload json, source_filename varchar, source_row bigint, loaded_at timestamp)")
        for i in range(args.days):
            day = (args.start + timedelta(days=i)).isoformat()
            files = generate(day, args.workdir / "source")
            db.begin()
            try:
                for entity, file in files.items():
                    filename = file.relative_to(args.workdir / "source").as_posix()
                    digest = hashlib.sha256(file.read_bytes()).hexdigest()
                    previous = db.execute("select sha256 from raw.load_manifest where source_filename=?", [filename]).fetchone()
                    if previous:
                        if previous[0] != digest:
                            raise ValueError(f"Immutable raw file changed: {filename}")
                        continue
                    rows = file.read_text().splitlines()
                    db.executemany(f"insert into raw.{entity} values(?::json,?,?,?)",
                                   [(row, filename, number, datetime.now(timezone.utc).replace(tzinfo=None))
                                    for number,row in enumerate(rows,1)])
                    db.execute("insert into raw.load_manifest values (?,?)",[filename, digest])
                db.commit()
            except Exception:
                db.rollback()
                raise
    print(f"Raw DuckDB ready: {path}")


if __name__ == "__main__":
    main()
