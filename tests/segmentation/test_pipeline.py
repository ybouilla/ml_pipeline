"""End-to-end run on small Fakelake data (skipped if the fakelake binary is missing)."""
from pathlib import Path

import pytest

from segmentation import pipeline, warehouse
from segmentation.config import Paths, find_fakelake


@pytest.fixture(scope="module")
def run(tmp_path_factory):
    try:
        find_fakelake()
    except FileNotFoundError:
        pytest.skip("fakelake binary not found (set FAKELAKE_BIN)")
    lake = tmp_path_factory.mktemp("lake")
    paths = Paths(lake, reference=lake / "reference.parquet")
    metrics = pipeline.run_all(paths, rows=400, log_to_mlflow=False, check_drift=False,
                               process_clusters=False, k_range=range(2, 7))
    return paths, metrics


def test_reports_and_drift_snapshots_are_written(run):
    paths, _ = run
    assert (paths.reports_dir / "segmentation_report.html").stat().st_size > 0
    assert Path(paths.drift_files["current_path"]).exists()
    # the reference is versioned with DVC: a run never creates or replaces it
    assert not Path(paths.drift_files["reference_path"]).exists()


def test_recovers_the_fakelake_segments(run):
    _, metrics = run
    assert metrics["n_clusters"] == 4
    assert metrics["adjusted_rand_index"] > 0.9


def test_all_layers_are_built(run):
    paths, _ = run
    with warehouse.connect(paths.warehouse) as con:
        tables = {f"{s}.{t}" for s, t in con.execute(
            "SELECT table_schema, table_name FROM information_schema.tables").fetchall()}
    assert {"raw.customers_premium", "raw.customers_occasional", "raw.customers_young_frequent",
            "raw.customers_lapsed", "staging.customers", "mart.customer_features",
            "mart.customer_clusters", "mart.cluster_profiles"} <= tables


def test_every_customer_with_features_gets_a_cluster(run):
    paths, _ = run
    with warehouse.connect(paths.warehouse) as con:
        missing = con.execute(
            "SELECT count(*) FROM mart.customer_features f "
            "LEFT JOIN mart.customer_clusters c USING (customer_id) WHERE c.cluster IS NULL"
        ).fetchone()[0]
        n_profiles = con.execute(
            "SELECT count(*) FROM mart.cluster_profiles WHERE cluster != -1").fetchone()[0]
    assert missing == 0
    assert n_profiles == 4   # -1 (DBSCAN noise) gets its own profile row if present


def test_metrics_are_json_serializable(run):
    import json

    _, metrics = run
    json.dumps(metrics)   # goes to Airflow XCom
