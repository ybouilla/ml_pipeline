"""SPARK_BACKEND=databricks swaps process_clusters for a PythonOperator, with the same lineage."""
from airflow.models import DagBag
from airflow.operators.python import PythonOperator

from tests.dags.conftest import DAGS_FOLDER


def test_databricks_backend_keeps_the_task_and_its_lineage(monkeypatch, dagbag):
    monkeypatch.setenv("SPARK_BACKEND", "databricks")
    dag = DagBag(dag_folder=str(DAGS_FOLDER), include_examples=False).dags["customer_segmentation"]
    local = dagbag.dags["customer_segmentation"]

    task = dag.get_task("process_clusters")
    assert isinstance(task, PythonOperator)
    assert task.python_callable.__name__ == "process_clusters_on_databricks"
    assert set(dag.task_ids) == set(local.task_ids) | {"publish_dashboard"}
    assert dag.get_task("publish_dashboard").upstream_task_ids == {"load_cluster_results", "detect_drift"}
    assert "publish_dashboard" not in local.task_ids
    assert task.upstream_task_ids == {"export_clusters"}
    assert task.downstream_task_ids == {"load_cluster_results"}
    original = local.get_task("process_clusters")
    assert [d.name for d in task.inlets] == [d.name for d in original.inlets]
    assert [d.name for d in task.outlets] == [d.name for d in original.outlets]
