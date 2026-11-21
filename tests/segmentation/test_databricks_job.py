"""The Databricks backend of process_clusters, with a mocked workspace client.

A real run against your workspace: DATABRICKS_TESTS=1 pytest tests/segmentation/test_databricks_job.py
(credentials from the environment or docker/airflow/.env; uses your Free Edition quota).
"""
import io
import os
from types import SimpleNamespace
from unittest.mock import MagicMock

import numpy as np
import pandas as pd
import pytest

from segmentation import cluster_processing, databricks_job
from segmentation.config import FEATURES, spark_backend


def customers(n=50, seed=0):
    rng = np.random.default_rng(seed)
    df = pd.DataFrame({f: rng.uniform(1, 100, n) for f in FEATURES})
    df["customer_id"] = range(n)
    df["cluster"] = 0
    return df


# ---------- backend switch ----------

def test_backend_defaults_to_local(monkeypatch):
    monkeypatch.delenv("SPARK_BACKEND", raising=False)
    assert spark_backend() == "local"


def test_unknown_backend_is_refused(monkeypatch):
    monkeypatch.setenv("SPARK_BACKEND", "emr")
    with pytest.raises(ValueError, match="expected one of"):
        spark_backend()


# ---------- the generated job script ----------

def test_job_script_runs_the_same_process_cluster():
    namespace = {"__name__": "cluster_job"}    # not __main__: main() is not called
    exec(compile(databricks_job.job_script(), "cluster_job.py", "exec"), namespace)
    df = customers()
    pd.testing.assert_frame_equal(namespace["process_cluster"](df), cluster_processing.process_cluster(df))
    assert namespace["SCHEMA"] == cluster_processing.SCHEMA


# ---------- credentials ----------

def test_credentials_come_from_the_env_file(tmp_path, monkeypatch):
    monkeypatch.delenv("DATABRICKS_HOST", raising=False)
    monkeypatch.setenv("DATABRICKS_TOKEN", "from-environment")
    env = tmp_path / ".env"
    env.write_text("# comment\nexport DATABRICKS_HOST='https://example.cloud.databricks.com'\n"
                   "DATABRICKS_TOKEN=from-file\nOTHER_SECRET=x\n")
    databricks_job.load_credentials(env)
    assert os.environ["DATABRICKS_HOST"] == "https://example.cloud.databricks.com"
    assert os.environ["DATABRICKS_TOKEN"] == "from-environment"   # the environment wins
    assert "OTHER_SECRET" not in os.environ


# ---------- run(), with a mocked workspace ----------

@pytest.fixture
def workspace(monkeypatch):
    pytest.importorskip("databricks.sdk")
    w = MagicMock()
    w.current_user.me.return_value = SimpleNamespace(user_name="someone@example.com")
    result = customers(4).assign(spend_percentile=0.5, atypicality=1.0)[
        ["customer_id", "cluster", "spend_percentile", "atypicality"]]
    buffer = io.BytesIO()
    result.to_parquet(buffer)
    w.files.list_directory_contents.return_value = [
        SimpleNamespace(name="_SUCCESS", path="/Volumes/x/_SUCCESS", is_directory=False),
        SimpleNamespace(name="part-0.parquet", path="/Volumes/x/part-0.parquet", is_directory=False)]
    w.files.download.return_value = SimpleNamespace(contents=io.BytesIO(buffer.getvalue()))
    w.jobs.submit_and_wait.return_value = SimpleNamespace(
        run_id=7, run_page_url="https://example/run/7",
        state=SimpleNamespace(result_state=SimpleNamespace(value="SUCCESS"), state_message=""))
    monkeypatch.setattr(databricks_job, "client", lambda: w)
    return w


def test_run_uploads_submits_and_downloads(workspace, tmp_path):
    source = tmp_path / "customers.parquet"
    customers().to_parquet(source)
    out = tmp_path / "insights"
    out.mkdir()
    (out / "stale.parquet").write_bytes(b"old run")

    info = databricks_job.run(str(source), str(out))

    volume = databricks_job.volume_dir()
    assert workspace.files.upload.call_args.args[0] == f"{volume}/customers.parquet"
    task = workspace.jobs.submit_and_wait.call_args.kwargs["tasks"][0]
    assert task.spark_python_task.parameters == [f"{volume}/customers.parquet", f"{volume}/insights",
                                                 databricks_job.TABLE]
    assert task.spark_python_task.python_file == "/Workspace/Users/someone@example.com/ml_pipelines/cluster_job.py"
    assert [p.name for p in out.iterdir()] == ["part-0.parquet"]   # stale file removed, _SUCCESS skipped
    assert len(pd.read_parquet(out)) == 4
    assert info["run_id"] == 7 and info["files"] == 1


def test_failed_run_raises(workspace, tmp_path):
    workspace.jobs.submit_and_wait.return_value.state = SimpleNamespace(
        result_state=SimpleNamespace(value="FAILED"), state_message="boom")
    source = tmp_path / "customers.parquet"
    customers().to_parquet(source)
    with pytest.raises(RuntimeError, match="boom"):
        databricks_job.run(str(source), str(tmp_path / "insights"))


# ---------- a real run (opt-in) ----------

@pytest.mark.skipif(os.environ.get("DATABRICKS_TESTS") != "1", reason="set DATABRICKS_TESTS=1 to run on Databricks")
def test_real_run_matches_local_processing(tmp_path):
    df = customers(200)
    df["cluster"] = np.arange(200) % 3
    source = tmp_path / "customers.parquet"
    df.to_parquet(source)
    databricks_job.run(str(source), str(tmp_path / "insights"))
    remote = pd.read_parquet(tmp_path / "insights").sort_values("customer_id").reset_index(drop=True)
    local = (pd.concat([cluster_processing.process_cluster(g) for _, g in df.groupby("cluster")])
             .sort_values("customer_id").reset_index(drop=True))
    pd.testing.assert_frame_equal(remote, local, check_dtype=False)
