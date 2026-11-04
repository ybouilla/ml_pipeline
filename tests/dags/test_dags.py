import pytest


def test_no_import_errors(dagbag):
    assert dagbag.import_errors == {}, f"DAG import errors: {dagbag.import_errors}"


def test_expected_dags_are_loaded(dagbag):
    assert {"minimal_dag", "failing_dag"} <= set(dagbag.dag_ids)


def test_minimal_dag_structure(dagbag):
    dag = dagbag.dags["minimal_dag"]

    assert set(dag.task_ids) == {"start_task", "hello_task", "end_task"}
    assert dag.get_task("start_task").downstream_task_ids == {"hello_task"}
    assert dag.get_task("hello_task").downstream_task_ids == {"end_task"}
    assert dag.get_task("end_task").downstream_task_ids == set()


def test_minimal_dag_schedule(dagbag):
    dag = dagbag.dags["minimal_dag"]

    assert dag.schedule_interval == "@daily"
    assert dag.catchup is False


def test_minimal_dag_tasks_run(dagbag, capsys):
    dag = dagbag.dags["minimal_dag"]

    for task_id in ("start_task", "hello_task", "end_task"):
        dag.get_task(task_id).python_callable()

    assert capsys.readouterr().out.splitlines() == ["Start", "Hello from Airflow!", "End"]


def test_failing_dag_is_manual_only(dagbag):
    # Must never run on a schedule: it exists only to test alerting.
    assert dagbag.dags["failing_dag"].schedule_interval is None


def test_failing_dag_task_fails_without_retry(dagbag):
    task = dagbag.dags["failing_dag"].get_task("boom_task")

    assert task.retries == 0
    with pytest.raises(ValueError, match="boom"):
        task.python_callable()
