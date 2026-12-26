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
    "audit_lineage": (set(), set()),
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


EXTERNAL = {"drift_reference/customer_features.parquet"}   # versioned with DVC, not written by a run


def test_every_inventory_dataset_has_exactly_one_producer(dag):
    """A dataset no task declares writing has no upstream in Marquez: its lineage is lost."""
    producers = {}
    for task in dag.tasks:
        for d in task.outlets:
            producers.setdefault(d.name, []).append(task.task_id)
    declared = {d["name"] for d in governance.datasets()} - EXTERNAL
    assert {n for n in declared if n not in producers} == set(), "declared but written by no task"
    assert {n: t for n, t in producers.items() if len(t) > 1} == {}, "written by several tasks"


def test_every_input_comes_from_a_task_or_outside(dag):
    produced = {d.name for t in dag.tasks for d in t.outlets} | EXTERNAL
    read = {d.name for t in dag.tasks for d in t.inlets}
    assert read - produced == set(), "read but never written: a gap in the lineage graph"


def test_lineage_datasets_carry_the_sensitivity_classes(dag):
    (staging,) = dag.get_task("staging_and_quality").outlets
    fields = {f.name: f.description for f in staging.facets["schema"].fields}
    assert fields["email"] == "direct_identifier [PII]"
    assert fields["customer_id"] == "pseudonymous_id [SENSITIVE]"
    assert staging.facets["sensitiveData"].layer == "staging"
    assert staging.namespace == "duckdb://warehouse"
