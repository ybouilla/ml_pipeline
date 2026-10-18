def test_segmentation_dag_is_loaded(dagbag):
    assert "customer_segmentation" in dagbag.dag_ids


def test_segmentation_dag_runs_steps_in_order(dagbag):
    dag = dagbag.dags["customer_segmentation"]
    order = ["generate_data", "load_raw", "staging_and_quality", "build_features",
             "train_clustering", "emit_metrics"]

    assert set(dag.task_ids) == set(order)
    for upstream, downstream in zip(order, order[1:]):
        assert dag.get_task(upstream).downstream_task_ids == {downstream}


def test_segmentation_dag_single_active_run(dagbag):
    # DuckDB has a single writer: two overlapping runs would fail on the lock
    assert dagbag.dags["customer_segmentation"].max_active_runs == 1
