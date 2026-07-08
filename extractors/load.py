"""Load raw Parquet into DuckDB. Idempotent per year (delete + insert)."""
from pathlib import Path

import duckdb

DB_PATH = "/opt/pulso/data/pulso.duckdb"
RAW_DIR = Path("/opt/pulso/data/raw")


def load_parquet_to_duckdb(ds: str) -> dict:
    year = int(ds[:4])
    parquet = RAW_DIR / f"morbidity_{year}.parquet"
    if not parquet.exists():
        return {"year": year, "status": "nothing_to_load"}

    con = duckdb.connect(DB_PATH)
    con.execute("CREATE SCHEMA IF NOT EXISTS raw")
    con.execute(
        """
        CREATE TABLE IF NOT EXISTS raw.morbidity (
            disease VARCHAR, region VARCHAR, case_count DOUBLE, report_year INTEGER
        )
        """
    )
    con.execute("DELETE FROM raw.morbidity WHERE report_year = ?", [year])
    con.execute(
        "INSERT INTO raw.morbidity SELECT disease, region, case_count, report_year FROM read_parquet(?)",
        [str(parquet)],
    )
    rows = con.execute(
        "SELECT count(*) FROM raw.morbidity WHERE report_year = ?", [year]
    ).fetchone()[0]
    con.close()
    return {"year": year, "status": "ok", "rows": rows}
