def test_segmentation_dag_is_loaded(dagbag):
    assert "customer_segmentation" in dagbag.dag_ids


def test_segmentation_dag_task_order(dagbag):
    dag = dagbag.dags["customer_segmentation"]
    chain = ["generate_data", "load_raw", "staging_and_quality", "check_freshness_volume", "build_features"]
    downstream = {
        **{up: {down} for up, down in zip(chain, chain[1:])},
        "check_freshness_volume": {"build_features", "emit_quality_metrics"},
        "emit_quality_metrics": {"audit_lineage"},
        "build_features": {"score_clusters", "detect_drift"},
        "score_clusters": {"emit_metrics", "log_reports", "export_clusters"},
        "detect_drift": {"emit_metrics", "log_reports"},
        "export_clusters": {"process_clusters"},
        "process_clusters": {"load_cluster_results"},
        "load_cluster_results": {"report_insights"},
        "report_insights": {"audit_lineage"},
        "emit_metrics": {"audit_lineage"},
        "log_reports": {"audit_lineage"},
        "audit_lineage": set(),
    }

    assert set(dag.task_ids) == set(downstream)
    for task_id, expected in downstream.items():
        assert dag.get_task(task_id).downstream_task_ids == expected


def test_lineage_audit_runs_last_even_after_a_failure(dagbag):
    dag = dagbag.dags["customer_segmentation"]
    audit = dag.get_task("audit_lineage")
    assert audit.trigger_rule == "all_done" and audit.retries == 0
    assert [t.task_id for t in dag.tasks if not t.downstream_list] == ["audit_lineage"]


def test_drift_runs_in_the_evidently_venv(dagbag):
    task = dagbag.dags["customer_segmentation"].get_task("detect_drift")
    assert task.python.endswith(".venv-evidently/bin/python")


def test_cluster_processing_runs_in_the_spark_venv(dagbag):
    task = dagbag.dags["customer_segmentation"].get_task("process_clusters")
    assert task.python.endswith(".venv-spark/bin/python")


def test_freshness_volume_runs_in_the_gx_venv_and_gates_the_features(dagbag):
    dag = dagbag.dags["customer_segmentation"]
    check = dag.get_task("check_freshness_volume")
    assert check.python.endswith(".venv-gx/bin/python") and check.retries == 0
    assert dag.get_task("build_features").trigger_rule == "all_success"
    assert dag.get_task("emit_quality_metrics").trigger_rule == "all_done"   # metrics even on failure


def test_fault_params_default_to_a_clean_run(dagbag):
    params = dagbag.dags["customer_segmentation"].params
    assert (params["age_hours"], params["keep_fraction"], params["partial_segment"]) == (0.0, 1.0, "")


def test_drift_param_defaults_to_no_drift(dagbag):
    assert dagbag.dags["customer_segmentation"].params["drift"] == 0.0


def test_segmentation_dag_single_active_run(dagbag):
    # DuckDB has a single writer: two overlapping runs would fail on the lock
    assert dagbag.dags["customer_segmentation"].max_active_runs == 1
