"""retrain_segmentation (every 3 days) and rollback_segmentation (manual)."""
from datetime import timedelta


class FakeTI:
    def __init__(self, xcoms):
        self.xcoms = xcoms

    def xcom_pull(self, task_ids):
        return self.xcoms[task_ids]


def test_retrain_runs_every_3_days(dagbag):
    dag = dagbag.dags["retrain_segmentation"]
    assert dag.schedule_interval == timedelta(days=3)
    assert dag.catchup is False and dag.max_active_runs == 1


def test_retrain_promotes_only_after_the_comparison(dagbag):
    dag = dagbag.dags["retrain_segmentation"]
    chain = ["train_challenger", "compare_models", "should_promote", "promote_challenger"]
    assert set(dag.task_ids) == set(chain)
    for upstream, downstream in zip(chain, chain[1:]):
        assert dag.get_task(upstream).downstream_task_ids == {downstream}
    assert dag.get_task("should_promote").task_type == "ShortCircuitOperator"


def test_should_promote_follows_the_decision(dagbag):
    gate = dagbag.dags["retrain_segmentation"].get_task("should_promote").python_callable
    assert gate(FakeTI({"compare_models": {"promote": True, "reason": "better"}})) is True
    assert gate(FakeTI({"compare_models": {"promote": False, "reason": "not better"}})) is False


def test_retrain_reads_the_snapshot_not_the_warehouse(dagbag):
    names = {d.name for d in dagbag.dags["retrain_segmentation"].get_task("train_challenger").inlets}
    assert "lake/drift/current.parquet" in names
    assert not any(n.startswith(("mart.", "staging.", "raw.")) for n in names)


def test_rollback_is_manual_and_defaults_to_previous(dagbag):
    dag = dagbag.dags["rollback_segmentation"]
    assert dag.schedule_interval is None
    assert dag.params["version"] is None
    assert dag.task_ids == ["rollback"]


def test_rollback_passes_the_version(dagbag, monkeypatch):
    from segmentation import registry

    calls = []
    monkeypatch.setattr(registry, "rollback", lambda v=None: calls.append(v) or {"champion": v or 1, "previous": 2})
    task = dagbag.dags["rollback_segmentation"].get_task("rollback")
    task.python_callable({"version": 3})
    task.python_callable({"version": None})
    assert calls == [3, None]


def test_daily_dag_scores_instead_of_training(dagbag):
    dag = dagbag.dags["customer_segmentation"]
    assert "score_clusters" in dag.task_ids and "train_clustering" not in dag.task_ids
