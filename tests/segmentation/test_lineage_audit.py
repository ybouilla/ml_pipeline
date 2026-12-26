"""Lineage audit (segmentation/lineage_audit.py): untracked outputs and leaked emails are
found in what the pipeline really wrote, and the result never quotes an email."""
import json

import duckdb
import pandas as pd
import pytest

from segmentation import lineage_audit, pipeline
from segmentation.config import Paths, find_fakelake

EMAIL = "jane.doe@example.com"


@pytest.fixture
def paths(tmp_path):
    """A lake with one declared table and one declared export, both clean."""
    paths = Paths(tmp_path / "lake", reference=tmp_path / "none.parquet")
    paths.lake_dir.mkdir()
    customers = pd.DataFrame({"customer_id": [1, 2], "cluster": [0, 1], "annual_spend": [10.0, 20.0],
                              "orders_per_year": [1, 2], "age": [30, 40], "days_since_last_order": [5, 6]})
    with duckdb.connect(str(paths.warehouse)) as con:
        con.execute("CREATE SCHEMA mart")
        con.execute("CREATE TABLE mart.clustered_customers AS SELECT * FROM customers")
    (paths.lake_dir / "clusters").mkdir()
    customers.to_parquet(paths.lake_dir / "clusters" / "customers.parquet")
    return paths


def test_a_clean_lake_passes(paths):
    assert lineage_audit.audit(paths) == {"untracked": [], "leaked": [], "checked": 2}


def test_an_undeclared_table_with_emails_is_untracked_and_leaked(paths):
    with duckdb.connect(str(paths.warehouse)) as con:
        con.execute("CREATE SCHEMA scratch")
        con.execute(f"CREATE TABLE scratch.copy AS SELECT 1 AS id, '{EMAIL}' AS whatever")
    result = lineage_audit.audit(paths)
    assert result["untracked"] == ["scratch.copy: not declared in the inventory (2 columns)"]
    assert result["leaked"] == ["scratch.copy.whatever: 1 email address(es) in layer 'undeclared' "
                                "(direct identifiers are allowed only in ['raw', 'staging'])"]


def test_a_renamed_email_column_in_an_export_is_found_by_its_values(paths):
    path = paths.lake_dir / "clusters" / "customers.parquet"
    pd.read_parquet(path).assign(contact=[EMAIL, "not an email"]).to_parquet(path)
    result = lineage_audit.audit(paths)
    assert result["untracked"] == ["lake/clusters/customers.parquet: undeclared column(s) ['contact']"]
    assert result["leaked"] == ["lake/clusters/customers.parquet.contact: 1 email address(es) in layer 'export' "
                                "(direct identifiers are allowed only in ['raw', 'staging'])"]


def test_an_undeclared_parquet_file_is_named(paths):
    (paths.lake_dir / "drift").mkdir()
    pd.DataFrame({"x": [1]}).to_parquet(paths.lake_dir / "drift" / "old.parquet")
    assert lineage_audit.audit(paths)["untracked"] == ["lake/drift/old.parquet: not declared in the inventory (1 columns)"]


def test_emails_in_a_report_are_leaks_but_not_in_license_comments(paths):
    reports = paths.lake_dir / "reports"
    reports.mkdir()
    (reports / "ok.html").write_text(f"<script>/*! lib\n * Copyright Someone <{EMAIL}> */ var data = [1, 2];</script>")
    assert lineage_audit.audit(paths)["leaked"] == []
    (reports / "leak.html").write_text(f'<script>var data = ["{EMAIL}"];</script>')
    assert lineage_audit.audit(paths)["leaked"] == ["lake/reports/leak.html: 1 email address(es) in a report"]


def test_the_result_never_quotes_an_email(paths):
    with duckdb.connect(str(paths.warehouse)) as con:
        con.execute("CREATE SCHEMA scratch")
        con.execute(f"CREATE TABLE scratch.copy AS SELECT '{EMAIL}' AS email")
    result = lineage_audit.run_audit(paths)
    assert not result["success"]
    written = (paths.reports_dir / lineage_audit.RESULT_FILE).read_text()
    assert "@" not in written and json.loads(written)["leaked"]


def test_lineage_faults_are_checked():
    with pytest.raises(ValueError, match="lineage_fault"):
        pipeline.step_export_clusters(Paths(".", reference=None), lineage_fault="nope")


# ---------- the faults, through the real pipeline steps ----------

@pytest.fixture(scope="module")
def clean_run(tmp_path_factory):
    """generate -> staging -> features -> clusters -> export, on small data, no MLflow."""
    try:
        find_fakelake()
    except FileNotFoundError:
        pytest.skip("fakelake binary not found (set FAKELAKE_BIN)")

    def run(lineage_fault=None):
        lake = tmp_path_factory.mktemp("lake")
        paths = Paths(lake, reference=lake / "none.parquet")
        pipeline.step_generate(paths, rows=100)
        pipeline.step_load(paths)
        pipeline.step_staging_and_quality(paths, lineage_fault)
        pipeline.step_features(paths)
        pipeline.step_train(paths, log_to_mlflow=False, k_range=range(2, 6))
        pipeline.step_export_clusters(paths, lineage_fault)
        return lineage_audit.audit(paths)
    return run


def test_a_clean_run_passes_the_audit(clean_run):
    result = clean_run()
    assert result["untracked"] == [] and result["leaked"] == []


def test_untracked_copy_is_caught(clean_run):
    result = clean_run("untracked_copy")
    assert result["untracked"] == ["scratch.customers_debug: not declared in the inventory (8 columns)"]
    assert [l.split(":")[0] for l in result["leaked"]] == ["scratch.customers_debug.email"]


def test_email_in_export_is_caught(clean_run):
    result = clean_run("email_in_export")
    assert result["untracked"] == ["lake/clusters/customers.parquet: undeclared column(s) ['contact']"]
    assert [l.split(":")[0] for l in result["leaked"]] == ["lake/clusters/customers.parquet.contact"]
