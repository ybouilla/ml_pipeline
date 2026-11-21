def test_segmentation_dag_is_loaded(dagbag):
    assert "customer_segmentation" in dagbag.dag_ids


def test_segmentation_dag_task_order(dagbag):
    dag = dagbag.dags["customer_segmentation"]
    chain = ["generate_data", "load_raw", "staging_and_quality", "build_features"]
    downstream = {
        **{up: {down} for up, down in zip(chain, chain[1:])},
        "build_features": {"train_clustering", "detect_drift"},
        "train_clustering": {"emit_metrics", "log_reports", "export_clusters"},
        "detect_drift": {"emit_metrics", "log_reports"},
        "export_clusters": {"process_clusters"},
        "process_clusters": {"load_cluster_results"},
        "load_cluster_results": {"report_insights"},
        "report_insights": set(),
        "emit_metrics": set(),
        "log_reports": set(),
    }

    assert set(dag.task_ids) == set(downstream)
    for task_id, expected in downstream.items():
        assert dag.get_task(task_id).downstream_task_ids == expected


def test_drift_runs_in_the_evidently_venv(dagbag):
    task = dagbag.dags["customer_segmentation"].get_task("detect_drift")
    assert task.python.endswith(".venv-evidently/bin/python")


def test_cluster_processing_runs_in_the_spark_venv(dagbag):
    task = dagbag.dags["customer_segmentation"].get_task("process_clusters")
    assert task.python.endswith(".venv-spark/bin/python")


def test_drift_param_defaults_to_no_drift(dagbag):
    assert dagbag.dags["customer_segmentation"].params["drift"] == 0.0


def test_segmentation_dag_single_active_run(dagbag):
    # DuckDB has a single writer: two overlapping runs would fail on the lock
    assert dagbag.dags["customer_segmentation"].max_active_runs == 1
