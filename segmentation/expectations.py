"""Freshness and volume checks of staging.customers, with Great Expectations.

Runs in its own venv (.venv-gx, see config.gx_python): GX's pins conflict with Airflow's.
The DAG task check_freshness_volume calls run_checks(); so can the command line:

    .venv-gx/bin/python -m segmentation.expectations            # checks lake/warehouse.duckdb

Two expectation suites, validated by one checkpoint:

- `staging_customers` on the customers themselves:
    freshness: the newest `extracted_at` is at most MAX_DATA_AGE_HOURS old, none is missing
    volume:    row count within +-VOLUME_TOLERANCE of the median of recent passing runs
               (at least 1 row while fewer than VOLUME_MIN_RUNS runs are known),
               customer_id unique, the same segments as last time
- `segment_volumes` on one row per segment (rows today, low, high bounds): every segment
  within its own bounds. A total can look normal while one segment collapses.

Every run appends its counts to monitoring.volume_history (in the warehouse): the baseline
of the next runs. Only runs that passed count in the baseline, so a bad load does not
shift it. Results: a JSON summary (lake/reports/data_quality/last_result.json) and the
GX Data Docs (lake/reports/data_quality/data_docs/index.html).
"""
from __future__ import annotations

import json
import sys
from datetime import datetime, timezone
from pathlib import Path

import duckdb
import pandas as pd

if __package__ in (None, ""):          # run as a file: make `segmentation` importable
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from segmentation.config import (MAX_DATA_AGE_HOURS, VOLUME_HISTORY_RUNS, VOLUME_MIN_RUNS,  # noqa: E402
                                 VOLUME_TOLERANCE, default_paths)

HISTORY = "monitoring.volume_history"
RESULT_FILE = "last_result.json"


def _utcnow() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


# ---------- inputs ----------

def read_inputs(con) -> tuple[pd.DataFrame, pd.DataFrame]:
    """staging.customers (the columns the checks need) and the volume history."""
    customers = con.execute("SELECT customer_id, segment, extracted_at FROM staging.customers").df()
    con.execute("CREATE SCHEMA IF NOT EXISTS monitoring")
    con.execute(f"""CREATE TABLE IF NOT EXISTS {HISTORY} (
        run_id VARCHAR, checked_at TIMESTAMP, segment VARCHAR, row_count BIGINT, passed BOOLEAN)""")
    history = con.execute(f"SELECT * FROM {HISTORY}").df()
    return customers, history


def volume_baseline(history: pd.DataFrame, run_id: str, runs: int = VOLUME_HISTORY_RUNS,
                    min_runs: int = VOLUME_MIN_RUNS) -> tuple[pd.Series | None, list[str]]:
    """Median rows per segment over the last `runs` passing runs (not this one), and the
    segments of the last passing run. (None, segments) while fewer than `min_runs` exist."""
    passed = history[history["passed"] & (history["run_id"] != run_id)]
    if passed.empty:
        return None, []
    order = passed.groupby("run_id")["checked_at"].max().sort_values()
    last_segments = sorted(passed.loc[passed["run_id"] == order.index[-1], "segment"])
    recent = order.index[-runs:]
    if len(recent) < min_runs:
        return None, last_segments
    per_run = passed[passed["run_id"].isin(recent)].pivot_table(
        index="run_id", columns="segment", values="row_count", aggfunc="sum", fill_value=0)
    return per_run.median(), last_segments


def segment_volumes(customers: pd.DataFrame, baseline: pd.Series, tolerance: float) -> pd.DataFrame:
    """One row per segment seen today or in the baseline: rows today, low and high bounds."""
    today = customers["segment"].value_counts()
    segments = sorted(set(today.index) | set(baseline.index))
    rows = today.reindex(segments, fill_value=0)
    median = baseline.reindex(segments, fill_value=0)
    return pd.DataFrame({"segment": segments, "row_count": rows.values,
                         "low": (median * (1 - tolerance)).values,
                         "high": (median * (1 + tolerance)).values})


# ---------- Great Expectations ----------

def build_suites(gx, n_baseline: float | None, last_segments: list[str], max_age_hours: float,
                 tolerance: float) -> tuple:
    E = gx.expectations
    customers = gx.ExpectationSuite(name="staging_customers")
    customers.add_expectation(E.ExpectColumnValuesToNotBeNull(column="extracted_at"))
    # freshness: the smallest age is the newest extraction
    customers.add_expectation(E.ExpectColumnMinToBeBetween(column="data_age_hours", max_value=max_age_hours))
    customers.add_expectation(E.ExpectColumnValuesToBeUnique(column="customer_id"))
    if n_baseline is None:
        customers.add_expectation(E.ExpectTableRowCountToBeBetween(min_value=1))
    else:
        customers.add_expectation(E.ExpectTableRowCountToBeBetween(
            min_value=int(n_baseline * (1 - tolerance)), max_value=int(n_baseline * (1 + tolerance) + 1)))
    if last_segments:
        customers.add_expectation(E.ExpectColumnDistinctValuesToEqualSet(column="segment",
                                                                         value_set=last_segments))
    volumes = gx.ExpectationSuite(name="segment_volumes")
    volumes.add_expectation(E.ExpectColumnPairValuesAToBeGreaterThanB(
        column_A="row_count", column_B="low", or_equal=True))
    volumes.add_expectation(E.ExpectColumnPairValuesAToBeGreaterThanB(
        column_A="high", column_B="row_count", or_equal=True))
    return customers, volumes


def new_context(gx, docs_dir: Path):
    """An in-memory GX context (suites are rebuilt each run from the baseline) that
    writes its Data Docs into docs_dir. GX needs it before any suite is built."""
    context = gx.get_context(mode="ephemeral")
    context.add_data_docs_site(site_name="local", site_config={
        "class_name": "SiteBuilder",
        "store_backend": {"class_name": "TupleFilesystemStoreBackend", "base_directory": str(docs_dir)},
        "site_index_builder": {"class_name": "DefaultSiteIndexBuilder"}})
    return context


def validate(gx, context, customers: pd.DataFrame, volumes: pd.DataFrame | None, suites: tuple):
    """Validate both suites through one checkpoint, which updates the Data Docs."""
    source = context.data_sources.add_pandas("staging")
    batches = [(source.add_dataframe_asset("customers"), suites[0], customers)]
    if volumes is not None:
        batches.append((source.add_dataframe_asset("segment_volumes"), suites[1], volumes))

    # one checkpoint per suite: each batch is its own dataframe (batch_parameters)
    results = {}
    for asset, suite, df in batches:
        context.suites.add(suite)
        definition = context.validation_definitions.add(gx.ValidationDefinition(
            name=suite.name, data=asset.add_batch_definition_whole_dataframe(suite.name), suite=suite))
        checkpoint = context.checkpoints.add(gx.Checkpoint(
            name=f"{suite.name}_checkpoint", validation_definitions=[definition],
            actions=[gx.checkpoint.UpdateDataDocsAction(name="data_docs")]))
        run = checkpoint.run(batch_parameters={"dataframe": df})
        results.update({suite.name: r for r in run.run_results.values()})
    return results


def describe(results: dict) -> tuple[list[dict], list[str]]:
    """Every expectation as a dict, and one readable line per failed one."""
    rows, failed = [], []
    for suite, validation in results.items():
        for r in validation.results:
            cfg = r.expectation_config
            kwargs = {k: v for k, v in cfg.kwargs.items() if k not in ("batch_id",)}
            observed = (r.result or {}).get("observed_value")
            unexpected = (r.result or {}).get("partial_unexpected_list")
            row = {"suite": suite, "expectation": cfg.type, "kwargs": kwargs,
                   "success": bool(r.success), "observed": observed}
            rows.append(row)
            if not r.success:
                failed.append(f"{suite}: {cfg.type} {json.dumps(kwargs, default=str)} "
                              f"observed {observed if observed is not None else unexpected}")
    return rows, failed


# ---------- entry point ----------

def run_checks(warehouse: str | Path, report_dir: str | Path, run_id: str, now: datetime | None = None,
               max_age_hours: float = MAX_DATA_AGE_HOURS, tolerance: float = VOLUME_TOLERANCE) -> dict:
    """Check staging.customers, record its volumes, write the summary and Data Docs.
    Returns the summary; summary["success"] is False when an expectation failed."""
    import great_expectations as gx

    now = now or _utcnow()
    report_dir = Path(report_dir)
    report_dir.mkdir(parents=True, exist_ok=True)
    with duckdb.connect(str(warehouse)) as con:
        customers, history = read_inputs(con)
        baseline, last_segments = volume_baseline(history, run_id)
        customers["data_age_hours"] = (now - customers["extracted_at"]).dt.total_seconds() / 3600
        volumes = None if baseline is None else segment_volumes(customers, baseline, tolerance)
        context = new_context(gx, report_dir / "data_docs")
        suites = build_suites(gx, None if baseline is None else float(baseline.sum()), last_segments,
                              max_age_hours, tolerance)
        results = validate(gx, context, customers, volumes, suites)
        expectations, failed = describe(results)
        if volumes is not None and any(f.startswith("segment_volumes") for f in failed):
            # GX reports the failing (row_count, low) pairs, not the segment: name it
            out = volumes[(volumes["row_count"] < volumes["low"]) | (volumes["row_count"] > volumes["high"])]
            failed = [f for f in failed if not f.startswith("segment_volumes")] + [
                f"segment_volumes: {r.segment} has {r.row_count} rows, expected {r.low:.0f} to {r.high:.0f}"
                for r in out.itertuples()]

        newest = customers["extracted_at"].max()
        summary = {
            "run_id": run_id, "checked_at": now.isoformat(timespec="seconds"), "success": not failed,
            "rows": int(len(customers)),
            "data_age_hours": None if pd.isna(newest) else round((now - newest).total_seconds() / 3600, 2),
            "max_age_hours": max_age_hours,
            "expected_rows": None if baseline is None else
            [int(baseline.sum() * (1 - tolerance)), int(baseline.sum() * (1 + tolerance) + 1)],
            "segments": {} if volumes is None else
            {r.segment: {"rows": int(r.row_count), "low": round(r.low, 1), "high": round(r.high, 1)}
             for r in volumes.itertuples()},
            "failed": failed, "expectations": expectations,
            "data_docs": str(report_dir / "data_docs" / "index.html"),
        }
        # this run's volumes: the baseline of the next ones (only if they passed)
        con.execute(f"DELETE FROM {HISTORY} WHERE run_id = ?", [run_id])
        counts = customers["segment"].value_counts()
        con.executemany(f"INSERT INTO {HISTORY} VALUES (?, ?, ?, ?, ?)",
                        [[run_id, now, s, int(n), not failed] for s, n in counts.items()])
    (report_dir / RESULT_FILE).write_text(json.dumps(summary, indent=2, default=str))
    return summary


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--run-id", default=f"manual__{_utcnow():%Y-%m-%dT%H:%M:%S}")
    args = parser.parse_args()
    paths = default_paths()
    result = run_checks(paths.warehouse, paths.reports_dir / "data_quality", args.run_id)
    print(json.dumps({k: v for k, v in result.items() if k != "expectations"}, indent=2, default=str))
    sys.exit(0 if result["success"] else 1)
