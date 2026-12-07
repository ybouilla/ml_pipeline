"""Lineage of the customer_segmentation DAG: what each task declares it reads and
writes, as datasets of governance/sensitive_data.yml (sent to Marquez)."""
import pytest

pytest.importorskip("openlineage.client.run", reason="OpenLineage provider not installed")

from segmentation import governance  # noqa: E402

SEGMENTS = governance.segments()
RAW_FILES = {f"lake/raw/customers_{s}.parquet" for s in SEGMENTS}
RAW_TABLES = {f"raw.customers_{s}" for s in SEGMENTS}

EXPECTED = {   # task_id: (inlets, outlets)
    "generate_data": (set(), RAW_FILES),
    "load_raw": (RAW_FILES, RAW_TABLES),
    "staging_and_quality": (RAW_TABLES, {"staging.customers"}),
    "check_freshness_volume": ({"staging.customers"}, {"monitoring.volume_history"}),
    "emit_quality_metrics": (set(), set()),
    "build_features": ({"staging.customers"}, {"mart.customer_features", "lake/drift/current.parquet"}),
    "score_clusters": ({"mart.customer_features", "staging.customers"},
                         {"mart.customer_clusters", "mart.cluster_profiles"}),
    "detect_drift": ({"lake/drift/current.parquet", "drift_reference/customer_features.parquet"}, set()),
    "export_clusters": ({"mart.customer_clusters", "mart.customer_features"},
                        {"mart.clustered_customers", "lake/clusters/customers.parquet"}),
    "process_clusters": ({"lake/clusters/customers.parquet"}, {"lake/clusters/insights"}),
    "load_cluster_results": ({"lake/clusters/insights", "mart.clustered_customers"},
                             {"mart.customer_insights"}),
    "report_insights": ({"mart.customer_insights", "mart.clustered_customers"}, set()),
    "emit_metrics": (set(), set()),
    "log_reports": (set(), set()),
}


@pytest.fixture(scope="module")
def dag(dagbag):
    return dagbag.dags["customer_segmentation"]


def test_every_task_has_expected_lineage(dag):
    assert set(dag.task_ids) == set(EXPECTED)


@pytest.mark.parametrize("task_id", sorted(EXPECTED))
def test_task_lineage(dag, task_id):
    task = dag.get_task(task_id)
    inlets, outlets = EXPECTED[task_id]
    assert {d.name for d in task.inlets} == inlets
    assert {d.name for d in task.outlets} == outlets


def test_lineage_datasets_carry_the_sensitivity_classes(dag):
    (staging,) = dag.get_task("staging_and_quality").outlets
    fields = {f.name: f.description for f in staging.facets["schema"].fields}
    assert fields["email"] == "direct_identifier [PII]"
    assert fields["customer_id"] == "pseudonymous_id [SENSITIVE]"
    assert staging.facets["sensitiveData"].layer == "staging"
    assert staging.namespace == "duckdb://warehouse"
