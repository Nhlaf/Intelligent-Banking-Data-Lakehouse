from __future__ import annotations

import argparse
import json
from pathlib import Path

import duckdb


def main() -> None:
    parser = argparse.ArgumentParser(description="Verify the lakehouse publication")
    parser.add_argument("--data-root", type=Path, default=Path("data"))
    args = parser.parse_args()
    manifest_path = args.data_root / "exports" / "manifest.json"
    db_path = args.data_root / "exports" / "banking.duckdb"
    if not manifest_path.exists() or not db_path.exists():
        raise SystemExit("Verification failed: published snapshot or manifest is missing")
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    con = duckdb.connect(str(db_path), read_only=True)
    try:
        for table in ["fact_transactions", "fact_loan_snapshot", "mart_daily_transactions", "mart_channel_usage", "mart_loan_summary"]:
            count = con.execute(f'Select count(*) from "{table}"').fetchone()[0]
            print(f"{table}: {count}")
    finally:
        con.close()
    print(json.dumps(manifest, indent=2))


if __name__ == "__main__":
    main()
