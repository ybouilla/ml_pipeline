"""The sensitive data inventory (governance/sensitive_data.yml) matches what the
pipeline really writes, and its policy holds.

The end-to-end part runs the pipeline on small data (skipped without the fakelake
binary); the Spark outputs are checked only when .venv-spark and Java exist.
"""
import os
import shutil
import sys
from pathlib import Path

import duckdb
import pandas as pd
import pytest

from segmentation import governance, pipeline
from segmentation.config import Paths, drift_reference, find_fakelake, spark_python

SPARK_OUTPUTS = {"lake/clusters/insights", "mart.customer_insights"}


def has_spark() -> bool:
    return Path(spark_python()).exists() and bool(os.environ.get("JAVA_HOME") or shutil.which("java"))


# ---------- the inventory itself ----------

def test_policy_holds():
    assert governance.policy_violations() == []


def test_policy_catches_an_email_in_the_mart():
    inventory = governance.load_inventory()
    leaky = {**inventory, "datasets": inventory["datasets"] + [
        {"namespace": "duckdb://warehouse", "name": "mart.leak", "layer": "mart",
         "columns": {"email": "direct_identifier"}}]}
    assert governance.policy_violations(leaky) == [
        "mart.leak.email: direct_identifier not allowed in layer 'mart' (only ['raw', 'staging'])"]


def test_every_class_is_described_and_tagged_with_a_marquez_tag():
    for name, spec in governance.load_inventory()["classes"].items():
        assert spec["description"], name
        assert spec.get("marquez_tag") in {None, "PII", "SENSITIVE"}, name   # tags Marquez ships


def test_segment_datasets_are_expanded():
    names = {d["name"] for d in governance.datasets()}
    assert {"raw.customers_premium", "raw.customers_lapsed",
            "lake/raw/customers_young_frequent.parquet"} <= names
    assert not any("{segment}" in n for n in names)


def test_every_dataset_says_where_its_copies_live():
    for d in governance.datasets():
        assert d.get("stored_in"), d["name"]


def test_lineage_is_empty_without_openlineage(monkeypatch):
    monkeypatch.setitem(sys.modules, "openlineage.client.run", None)   # import fails
    assert governance.lineage("staging.customers") == []


def test_unknown_dataset_is_refused():
    with pytest.raises(KeyError, match="declare it there first"):
        governance.find("mart.not_declared")


# ---------- the real outputs match the inventory ----------

@pytest.fixture(scope="module")
def run(tmp_path_factory):
    try:
        find_fakelake()
    except FileNotFoundError:
        pytest.skip("fakelake binary not found (set FAKELAKE_BIN)")
    lake = tmp_path_factory.mktemp("lake")
    paths = Paths(lake, reference=lake / "unused_reference.parquet")
    pipeline.run_all(paths, rows=200, log_to_mlflow=False, check_drift=False,
                     process_clusters=has_spark(), k_range=range(2, 6))
    return paths


def actual_columns(paths: Paths, dataset: dict) -> list[str] | None:
    """Columns of a dataset as written by the run (None if this run did not write it)."""
    name = dataset["name"]
    if dataset["namespace"].startswith("duckdb://"):
        schema, table = name.split(".")
        with duckdb.connect(str(paths.warehouse), read_only=True) as con:
            rows = con.execute("SELECT column_name FROM information_schema.columns "
                               "WHERE table_schema = ? AND table_name = ? ORDER BY ordinal_position",
                               [schema, table]).fetchall()
        return [r[0] for r in rows] or None
    if name == "drift_reference/customer_features.parquet":
        path = drift_reference()           # the versioned reference, outside the test lake
    else:
        path = paths.lake_dir / name.removeprefix("lake/")
    if path.is_dir():
        files = sorted(path.glob("*.parquet"))
        return list(pd.read_parquet(files[0]).columns) if files else None
    return list(pd.read_parquet(path).columns) if path.exists() else None


@pytest.mark.parametrize("dataset", governance.datasets(), ids=lambda d: d["name"])
def test_declared_columns_match_the_real_ones(run, dataset):
    columns = actual_columns(run, dataset)
    if columns is None:
        if dataset["name"] in SPARK_OUTPUTS and not has_spark():
            pytest.skip("Spark venv or Java missing: no Spark outputs")
        if dataset["name"].startswith("drift_reference/"):
            pytest.skip("drift reference not pulled (`dvc pull`)")
        pytest.fail(f"{dataset['name']} was not written by the pipeline")
    assert sorted(columns) == sorted(dataset["columns"]), (
        f"{dataset['name']}: undeclared {sorted(set(columns) - set(dataset['columns']))}, "
        f"stale {sorted(set(dataset['columns']) - set(columns))}")


def test_no_undeclared_table(run):
    declared = {d["name"] for d in governance.datasets() if d["namespace"].startswith("duckdb://")}
    with duckdb.connect(str(run.warehouse), read_only=True) as con:
        tables = {f"{s}.{t}" for s, t in con.execute(
            "SELECT table_schema, table_name FROM information_schema.tables").fetchall()}
    assert tables - declared == set()


def test_no_undeclared_parquet_output(run):
    declared = {d["name"] for d in governance.datasets() if d["namespace"].startswith("file://")}
    written = set()
    for f in run.lake_dir.rglob("*.parquet"):
        rel = "lake/" + f.relative_to(run.lake_dir).as_posix()
        written.add(rel if rel in declared else "lake/" + f.parent.relative_to(run.lake_dir).as_posix())
    assert written - declared == set()
