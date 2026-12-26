"""The fault command: its parameters exist in the DAGs, and blind runs give nothing away."""
import copy
import json
import subprocess

import pytest

from segmentation import faults


@pytest.fixture
def runs(monkeypatch, tmp_path):
    """Record the commands instead of calling airflow."""
    calls = []
    monkeypatch.setenv("FAULTS_ANSWERS", str(tmp_path / "answers.jsonl"))
    monkeypatch.setattr(faults.subprocess, "run", lambda cmd, **k: calls.append(cmd)
                        or subprocess.CompletedProcess(cmd, 0, "", ""))
    return calls


@pytest.mark.parametrize("name", sorted(faults.FAULTS))
def test_faults_match_the_dag_params(dagbag, name):
    fault = faults.FAULTS[name]
    params = copy.deepcopy(dagbag.dags[fault.dag_id].params)     # resolve() stores the value
    assert set(fault.conf) <= set(params)
    for key, value in fault.conf.items():
        params.get_param(key).resolve(value)          # raises if the DAG would refuse it


def test_trigger_passes_the_conf_and_records_the_answer(runs):
    faults.main(["trigger", "segment"])
    (cmd,) = runs
    assert json.loads(cmd[cmd.index("--conf") + 1]) == {"keep_fraction": 0.4, "partial_segment": "premium"}
    assert faults.reveal()["fault"] == "segment"
    assert faults.reveal()["run_id"] == cmd[cmd.index("--run-id") + 1]


def test_docker_runs_in_the_scheduler(runs):
    faults.main(["trigger", "stale", "--docker"])
    assert runs[0][:5] == ["docker", "compose", "exec", "-T", "airflow-scheduler"]


def test_baseline_is_clean_runs(runs):
    faults.main(["baseline"])
    assert len(runs) == faults.VOLUME_MIN_RUNS and not any("--conf" in cmd for cmd in runs)


@pytest.mark.parametrize("name", faults.BLIND)
def test_random_does_not_name_the_fault(runs, monkeypatch, capsys, name):
    monkeypatch.setattr(faults.random, "choice", lambda options: name)
    faults.main(["random"])
    out = "".join(capsys.readouterr()).replace(faults.DAG_ID, "")      # "segment" is in the DAG name
    assert name not in out and "baseline" not in out
    assert faults.reveal()["fault"] == name


def test_dry_run_starts_and_records_nothing(runs, capsys):
    faults.main(["trigger", "stale", "--dry-run"])
    assert runs == [] and not faults.answers_file().exists()
    assert "age_hours" in capsys.readouterr().out


def test_a_failed_trigger_is_not_recorded(runs, monkeypatch):
    monkeypatch.setattr(faults.subprocess, "run",
                        lambda cmd, **k: subprocess.CompletedProcess(cmd, 1, "", "DagNotFound"))
    with pytest.raises(SystemExit, match="DagNotFound"):
        faults.main(["trigger", "stale"])
    assert not faults.answers_file().exists()
