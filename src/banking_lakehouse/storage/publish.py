from __future__ import annotations

import hashlib
import json
import os
import shutil
from datetime import datetime, timezone
from pathlib import Path

import duckdb
from pyspark.sql import SparkSession


def publish_snapshot(spark: SparkSession, data_root: Path) -> dict:
    gold = data_root / "gold"
    exports = data_root / "exports"
    exports.mkdir(parents=True, exist_ok=True)
    timestamp = datetime.now(timezone.utc)
    snapshot_id = timestamp.strftime("%Y%m%dT%H%M%SZ")
    snapshot = exports / f"snapshot_{snapshot_id}"

    counts = {}
    temp_snapshot = exports / f".snapshot_{snapshot_id}.tmp"
    if temp_snapshot.exists():
        shutil.rmtree(temp_snapshot)
    temp_snapshot.mkdir(parents=True)

    try:
        for table_path in sorted(gold.iterdir()):
            if not table_path.is_dir() or not table_path.joinpath("_delta_log").exists():
                continue
            df = spark.read.format("delta").load(str(table_path.resolve()))
            count = df.count()
            df.write.mode("overwrite").parquet(str((temp_snapshot / table_path.name).resolve()))
            counts[table_path.name] = count

        db_temp = exports / f".banking_{snapshot_id}.duckdb"
        if db_temp.exists():
            db_temp.unlink()
        con = duckdb.connect(str(db_temp))
        try:
            for name in counts:
                parquet = (temp_snapshot / name).resolve()
                con.execute(f'CREATE TABLE "{name}" AS SELECT * FROM read_parquet(?)', [str(parquet)])
        finally:
            con.close()

        temp_snapshot.rename(snapshot)
        os.replace(db_temp, exports / "banking.duckdb")
        manifest = {
            "snapshot_id": snapshot_id,
            "published_at": timestamp.isoformat(),
            "counts": counts,
            "database": str((exports / "banking.duckdb").resolve()),
        }
        manifest_bytes = json.dumps(manifest, sort_keys=True).encode("utf-8")
        manifest["manifest_hash"] = hashlib.sha256(manifest_bytes).hexdigest()
        manifest_temp = exports / ".manifest.json.tmp"
        manifest_temp.write_text(json.dumps(manifest, indent=2), encoding="utf-8")
        os.replace(manifest_temp, exports / "manifest.json")
        return manifest
    except Exception:
        if temp_snapshot.exists():
            shutil.rmtree(temp_snapshot)
        raise
