import subprocess
import tempfile
from datetime import datetime, timedelta, timezone
from pathlib import Path

import yaml

from segmentation.config import FAKELAKE_CONFIGS, find_fakelake


# Columns scaled by `drift`: customers spend more and order more often.
DRIFTED_COLUMNS = ("annual_spend", "orders_per_year")


def apply_drift(spec: dict, drift: float) -> dict:
    """Multiply the [min, max] range of DRIFTED_COLUMNS by (1 + drift)."""
    for column in spec["columns"]:
        if column["name"] in DRIFTED_COLUMNS:
            for bound in ("min", "max"):
                value = column[bound] * (1 + drift)
                column[bound] = value if isinstance(column[bound], float) else int(round(value))
    return spec


# Columns the schema faults may touch (they go into SQL: only these names are accepted).
SOURCE_COLUMNS = ("email", "annual_spend", "orders_per_year", "age", "days_since_last_order")
NUMERIC_COLUMNS = SOURCE_COLUMNS[1:]


def stamp_extraction(path: Path, extracted_at: datetime, keep_fraction: float = 1.0,
                     drop_column: str | None = None, text_column: str | None = None,
                     duplicate_fraction: float = 0.0) -> None:
    """Add `extracted_at` (when the source was extracted, UTC) to every row of a parquet
    file, then apply the source faults, if any:

    keep_fraction < 1    keep only that share of the rows (fixed-seed sample): partial load
    drop_column          the column is missing from the file: schema change upstream
    text_column          the numbers are written as text with a decimal comma ("1234,5"): wrong type
    duplicate_fraction   that share of the rows is sent twice: duplicate records
    """
    import duckdb

    for name, value, allowed in (("drop_column", drop_column, SOURCE_COLUMNS),
                                 ("text_column", text_column, NUMERIC_COLUMNS)):
        if value is not None and value not in allowed:
            raise ValueError(f"{name}={value!r}: expected one of {allowed}")
    if not 0 <= duplicate_fraction <= 1:
        raise ValueError(f"duplicate_fraction={duplicate_fraction}: expected 0 <= duplicate_fraction <= 1")

    src = str(path).replace("'", "''")
    tmp = path.with_suffix(".tmp.parquet")
    sample = f"USING SAMPLE {keep_fraction * 100:.4f}% (bernoulli, 42)" if keep_fraction < 1 else ""
    columns = "*"
    if drop_column:
        columns += f" EXCLUDE ({drop_column})"
    if text_column:
        columns += f" REPLACE (replace(CAST({text_column} AS VARCHAR), '.', ',') AS {text_column})"
    query = (f"WITH loaded AS (SELECT {columns}, TIMESTAMP '{extracted_at:%Y-%m-%d %H:%M:%S}' AS extracted_at "
             f"FROM read_parquet('{src}') {sample}) SELECT * FROM loaded")
    if duplicate_fraction:
        query += f" UNION ALL SELECT * FROM loaded USING SAMPLE {duplicate_fraction * 100:.4f}% (bernoulli, 7)"
    with duckdb.connect() as con:
        con.execute(f"COPY ({query}) TO '{str(tmp).replace(chr(39), chr(39) * 2)}' (FORMAT parquet)")
    tmp.replace(path)


def generate(raw_dir: Path, configs_dir: Path = FAKELAKE_CONFIGS, rows: int | None = None,
             fakelake_bin: str | None = None, drift: float = 0.0, age_hours: float = 0.0,
             keep_fraction: float = 1.0, segment: str | None = None, drop_column: str | None = None,
             text_column: str | None = None, duplicate_fraction: float = 0.0) -> list[Path]:
    """Run Fakelake on every *.yaml in configs_dir and write the parquet files to raw_dir.

    `rows` overrides info.rows in every config (used by tests for small datasets).
    `drift` > 0 simulates a data drift (see apply_drift), e.g. 0.3 = +30%.
    Every row gets `extracted_at` = now (UTC). Faults, for the freshness and volume
    checks: `age_hours` makes the extraction that old (stale data), `keep_fraction` < 1
    keeps only that share of the rows (a partial load). Schema and duplicate faults:
    `drop_column`, `text_column`, `duplicate_fraction` (see stamp_extraction).
    All of them apply to every segment, or only to `segment` (e.g. "premium").
    """
    if not 0 < keep_fraction <= 1:
        raise ValueError(f"keep_fraction={keep_fraction}: expected 0 < keep_fraction <= 1")
    extracted_at = datetime.now(timezone.utc).replace(tzinfo=None) - timedelta(hours=age_hours)
    configs = sorted(configs_dir.glob("*.yaml"))
    if not configs:
        raise FileNotFoundError(f"no Fakelake config in {configs_dir}")
    fakelake_bin = fakelake_bin or find_fakelake()
    raw_dir.mkdir(parents=True, exist_ok=True)

    outputs = []
    with tempfile.TemporaryDirectory() as tmp:
        for config in configs:
            spec = yaml.safe_load(config.read_text())
            if rows is not None or drift:
                if rows is not None:
                    spec["info"]["rows"] = rows
                if drift:
                    apply_drift(spec, drift)
                config = Path(tmp) / config.name
                config.write_text(yaml.safe_dump(spec))

            output = raw_dir / f"{spec['info']['output_name']}.parquet"
            output.unlink(missing_ok=True)
            # Fakelake writes into the current directory.
            result = subprocess.run([fakelake_bin, "generate", str(config)], cwd=raw_dir,
                                    capture_output=True, text=True)
            if result.returncode != 0 or not output.exists():
                raise RuntimeError(f"fakelake failed on {config.name}: {result.stderr.strip()}")
            partial = segment is None or output.stem == f"customers_{segment}"
            if partial:
                stamp_extraction(output, extracted_at, keep_fraction, drop_column, text_column,
                                 duplicate_fraction)
            else:
                stamp_extraction(output, extracted_at)
            outputs.append(output)
    return outputs
