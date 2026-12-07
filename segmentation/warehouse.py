"""DuckDB warehouse: raw -> staging -> mart.

All table access goes through these functions, so the storage layer can later
be swapped (e.g. for Iceberg) without touching the rest of the pipeline.
"""
import re
from contextlib import contextmanager
from pathlib import Path

import duckdb
import pandas as pd

from segmentation.config import SQL_DIR

_IDENTIFIER = re.compile(r"^[a-z_][a-z0-9_]*$")


def _check_name(name: str) -> str:
    for part in name.split("."):
        if not _IDENTIFIER.match(part):
            raise ValueError(f"invalid table name: {name!r}")
    return name


@contextmanager
def connect(path: Path):
    path.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(path))
    try:
        yield con
    finally:
        con.close()


def load_raw(con, raw_dir: Path) -> dict[str, int]:
    """Load every parquet file of raw_dir as raw.<file name>. Returns row counts."""
    files = sorted(raw_dir.glob("*.parquet"))
    if not files:
        raise FileNotFoundError(f"no parquet file in {raw_dir}")
    con.execute("CREATE SCHEMA IF NOT EXISTS raw")
    counts = {}
    for file in files:
        table = _check_name(f"raw.{file.stem}")
        path = str(file).replace("'", "''")
        con.execute(f"CREATE OR REPLACE TABLE {table} AS SELECT * FROM read_parquet('{path}')")
        columns = {c for (c, *_) in con.execute(f"DESCRIBE {table}").fetchall()}
        if "extracted_at" not in columns:   # files from before the stamp: unknown age (fails freshness)
            con.execute(f"ALTER TABLE {table} ADD COLUMN extracted_at TIMESTAMP")
        counts[table] = con.execute(f"SELECT count(*) FROM {table}").fetchone()[0]
    return counts


def raw_customer_tables(con) -> list[str]:
    rows = con.execute(
        "SELECT table_name FROM information_schema.tables "
        "WHERE table_schema = 'raw' AND table_name LIKE 'customers_%' ORDER BY table_name"
    ).fetchall()
    return [f"raw.{name}" for (name,) in rows]


def run_sql_file(con, name: str, **params: str) -> None:
    con.execute((SQL_DIR / name).read_text().format(**params))


def build_staging(con) -> None:
    tables = raw_customer_tables(con)
    if not tables:
        raise RuntimeError("no raw.customers_* table: run load_raw first")
    raw_union = "\n    UNION ALL BY NAME\n    ".join(f"SELECT * FROM {_check_name(t)}" for t in tables)
    run_sql_file(con, "staging_customers.sql", raw_union=raw_union)


def build_mart(con) -> None:
    run_sql_file(con, "mart_customer_features.sql")


def read_table(con, name: str) -> pd.DataFrame:
    return con.execute(f"SELECT * FROM {_check_name(name)}").df()


def export_parquet(con, name: str, path: str | Path) -> None:
    """Write table `name` to a parquet file (parent folders are created)."""
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    quoted = str(path).replace("'", "''")
    con.execute(f"COPY {_check_name(name)} TO '{quoted}' (FORMAT parquet)")


def load_parquet_dir(con, name: str, directory: str | Path) -> int:
    """Create or replace table `name` from the parquet files of a directory
    (e.g. the output of a Spark job). Returns the row count."""
    _check_name(name)
    quoted = str(directory).replace("'", "''")
    con.execute(f"CREATE OR REPLACE TABLE {name} AS SELECT * FROM read_parquet('{quoted}/*.parquet')")
    return con.execute(f"SELECT count(*) FROM {name}").fetchone()[0]


def write_table(con, name: str, df: pd.DataFrame) -> None:
    """Create or replace table `name` (schema.table) with the content of df."""
    _check_name(name)
    if "." in name:
        con.execute(f"CREATE SCHEMA IF NOT EXISTS {name.split('.')[0]}")
    con.register("_df_to_write", df)
    try:
        con.execute(f"CREATE OR REPLACE TABLE {name} AS SELECT * FROM _df_to_write")
    finally:
        con.unregister("_df_to_write")
