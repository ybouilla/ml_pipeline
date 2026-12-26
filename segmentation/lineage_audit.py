"""Audit what the pipeline really wrote against the inventory (governance/sensitive_data.yml).

    python -m segmentation.lineage_audit          # audits lake/ ; exit 1 on a problem

Run by the DAG's last task (audit_lineage), on the real lake, after every run. Two kinds
of problem:

- untracked: a table, a parquet output or a column that the inventory does not declare.
  Lineage (Marquez) and deletion requests rely on the inventory: undeclared data is data
  nobody knows to protect or delete.
- leaked: email addresses (direct identifiers) where the policy forbids them, found by
  scanning the values, whatever the column is called; also in the HTML/JSON reports.
  The inventory's own policy check only sees the column names it declares.

Problems only name datasets, columns and counts, never a value: the audit result is
safe to log, alert on and show to an agent.
"""
from __future__ import annotations

import json
import re
import sys
from pathlib import Path

import duckdb

from segmentation import governance
from segmentation.config import Paths, default_paths

EMAIL = r"[A-Za-z0-9._%+-]+@[A-Za-z0-9-]+(\.[A-Za-z0-9-]+)*\.[A-Za-z]{2,}"
REPORT_SUFFIXES = (".html", ".json")
RESULT_FILE = "lineage_audit.json"


def _sql_str(value) -> str:
    return "'" + str(value).replace("'", "''") + "'"


# ---------- what the run wrote ----------

def warehouse_tables(paths: Paths) -> list[str]:
    if not paths.warehouse.exists():
        return []
    with duckdb.connect(str(paths.warehouse), read_only=True) as con:
        return sorted(f"{s}.{t}" for s, t in con.execute(
            "SELECT table_schema, table_name FROM information_schema.tables").fetchall())


def parquet_outputs(paths: Paths, declared: set[str]) -> dict[str, list[Path]]:
    """lake parquet files by dataset name: the file, or its folder when the folder is the
    declared dataset (Spark writes folders of part files: lake/clusters/insights)."""
    found: dict[str, list[Path]] = {}
    for f in sorted(paths.lake_dir.rglob("*.parquet")):
        rel = "lake/" + f.relative_to(paths.lake_dir).as_posix()
        folder = "lake/" + f.parent.relative_to(paths.lake_dir).as_posix()
        name = folder if folder in declared and rel not in declared else rel
        found.setdefault(name, []).append(f)
    return found


def _source(paths: Paths, name: str, files: list[Path] | None = None) -> str | None:
    """A DuckDB FROM clause for a dataset, or None if this run did not write it."""
    if "/" not in name:                                   # a warehouse table
        return name if name in warehouse_tables(paths) else None
    if files is None:
        path = paths.reference if name.startswith("drift_reference/") else paths.lake_dir / name.removeprefix("lake/")
        files = sorted(path.glob("*.parquet")) if path.is_dir() else ([path] if path.exists() else [])
    if not files:
        return None
    return "read_parquet([" + ", ".join(_sql_str(f) for f in files) + "], union_by_name = true)"


def columns(con, source: str) -> dict[str, str]:
    """column -> DuckDB type."""
    return {name: str(typ) for name, typ, *_ in con.execute(f"DESCRIBE SELECT * FROM {source}").fetchall()}


def email_counts(con, source: str) -> dict[str, int]:
    """Text columns holding email addresses, and how many rows each."""
    text = [c for c, t in columns(con, source).items() if t == "VARCHAR"]
    if not text:
        return {}
    counts = con.execute("SELECT " + ", ".join(
        f'count(*) FILTER (WHERE regexp_matches("{c}", {_sql_str(EMAIL)}))' for c in text)
        + f" FROM {source}").fetchone()
    return {c: n for c, n in zip(text, counts) if n}


# ---------- the audit ----------

def audit(paths: Paths | None = None, inventory: dict | None = None) -> dict:
    """{"untracked": [...], "leaked": [...], "checked": n}: one line per problem."""
    paths = paths or default_paths()
    inventory = inventory or governance.load_inventory()
    declared = {d["name"]: d for d in governance.datasets(inventory)}
    allowed_layers = set(inventory.get("policy", {}).get("direct_identifier", []))
    untracked, leaked, checked = [], [], 0

    files = parquet_outputs(paths, set(declared))
    outputs = {**{t: None for t in warehouse_tables(paths)}, **files}
    if "drift_reference/customer_features.parquet" in declared:
        outputs["drift_reference/customer_features.parquet"] = None

    with duckdb.connect(str(paths.warehouse), read_only=True) if paths.warehouse.exists() \
            else duckdb.connect() as con:
        for name, part_files in sorted(outputs.items()):
            source = _source(paths, name, part_files)
            if source is None:
                continue
            checked += 1
            entry = declared.get(name)
            actual = columns(con, source)
            if entry is None:
                untracked.append(f"{name}: not declared in the inventory ({len(actual)} columns)")
            else:
                extra = sorted(set(actual) - set(entry["columns"]))
                if extra:
                    untracked.append(f"{name}: undeclared column(s) {extra}")
            if entry is None or entry["layer"] not in allowed_layers:
                for column, n in email_counts(con, source).items():
                    layer = entry["layer"] if entry else "undeclared"
                    leaked.append(f"{name}.{column}: {n} email address(es) in layer {layer!r} "
                                  f"(direct identifiers are allowed only in {sorted(allowed_layers)})")

    for report in sorted(p for p in paths.lake_dir.rglob("*") if p.suffix in REPORT_SUFFIXES):
        if report.name == RESULT_FILE:
            continue
        # bundled JavaScript libraries carry their authors' addresses in /* license */
        # comments; the charts' data is never in a comment
        text = re.sub(r"/\*.*?\*/", "", report.read_text(errors="ignore"), flags=re.S)
        n = sum(1 for _ in re.finditer(EMAIL, text))
        if n:
            leaked.append(f"lake/{report.relative_to(paths.lake_dir).as_posix()}: {n} email address(es) in a report")

    return {"untracked": untracked, "leaked": leaked, "checked": checked}


def run_audit(paths: Paths | None = None) -> dict:
    """Audit, write lake/reports/lineage_audit.json, return the result (+ "success")."""
    paths = paths or default_paths()
    result = audit(paths)
    result["success"] = not (result["untracked"] or result["leaked"])
    paths.reports_dir.mkdir(parents=True, exist_ok=True)
    (paths.reports_dir / RESULT_FILE).write_text(json.dumps(result, indent=2))
    return result


if __name__ == "__main__":
    result = run_audit()
    print(json.dumps(result, indent=2))
    sys.exit(0 if result["success"] else 1)
