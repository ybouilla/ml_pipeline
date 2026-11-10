"""Functional test: send Airflow-style statsd lines to a real statsd_exporter
running monitoring/statsd_mapping.yml and check the Prometheus output.

The exporter binary is taken from $STATSD_EXPORTER, or from the local
statsd_exporter-*/ folder; the test is skipped if neither exists.
"""
import os
import re
import shutil
import socket
import subprocess
import time
import urllib.request
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
MAPPING = ROOT / "monitoring" / "statsd_mapping.yml"


def find_exporter():
    if os.environ.get("STATSD_EXPORTER"):
        return os.environ["STATSD_EXPORTER"]
    local = sorted(ROOT.glob("statsd_exporter-*/statsd_exporter"))
    return str(local[-1]) if local else shutil.which("statsd_exporter")


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@pytest.fixture(scope="module")
def metrics():
    exporter = find_exporter()
    if not exporter:
        pytest.skip("statsd_exporter binary not found")

    statsd_port, web_port = free_port(), free_port()
    proc = subprocess.Popen(
        [
            exporter,
            f"--statsd.mapping-config={MAPPING}",
            f"--statsd.listen-tcp=127.0.0.1:{statsd_port}",
            f"--statsd.listen-udp=127.0.0.1:{statsd_port}",
            f"--web.listen-address=127.0.0.1:{web_port}",
        ],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    try:
        url = f"http://127.0.0.1:{web_port}/metrics"
        for _ in range(50):
            try:
                urllib.request.urlopen(url, timeout=1)
                break
            except OSError:
                time.sleep(0.1)

        lines = [
            "airflow.dagrun.duration.success.minimal_dag:1234|ms",
            "airflow.dagrun.duration.failed.failing_dag:500|ms",
            "airflow.ti.finish.minimal_dag.hello_task.success:1|c",
            "airflow.dag.minimal_dag.hello_task.duration:250|ms",
            "airflow.local_task_job.task_exit.42.minimal_dag.hello_task.0:1|c",
            "airflow.operator_successes_PythonOperator:1|c",
            "airflow.pool.open_slots.default_pool:128|g",
            "airflow.dag_processing.last_run.seconds_ago.minimal_airflow:3|g",
            "airflow.segmentation.drift_share:0.5|g",
            "airflow.segmentation.drift.annual_spend:0.42|g",
            "airflow.segmentation.insights.missing:0|g",
            "airflow.dag.customer_segmentation.process_clusters.duration:9000|ms",
            "airflow.scheduler_heartbeat:1|c",
        ]
        with socket.create_connection(("127.0.0.1", statsd_port)) as s:
            s.sendall(("\n".join(lines) + "\n").encode())

        for _ in range(50):
            body = urllib.request.urlopen(url, timeout=1).read().decode()
            if "airflow_scheduler_heartbeat" in body:
                return body
            time.sleep(0.1)
        pytest.fail("metrics never appeared on the exporter")
    finally:
        proc.terminate()
        proc.wait(timeout=5)


def has_series(body, name, **labels):
    """True if `name` has a series with (at least) these labels."""
    for line in body.splitlines():
        m = re.match(rf"^{name}\{{(.*)\}} ", line)
        if m:
            found = dict(re.findall(r'(\w+)="([^"]*)"', m.group(1)))
            if labels.items() <= found.items():
                return True
    return False


@pytest.mark.parametrize(
    "name, labels",
    [
        ("airflow_dagrun_duration_count", {"dag_id": "minimal_dag", "state": "success"}),
        ("airflow_dagrun_duration_count", {"dag_id": "failing_dag", "state": "failed"}),
        ("airflow_ti_finish", {"dag_id": "minimal_dag", "task_id": "hello_task", "state": "success"}),
        ("airflow_task_duration_count", {"dag_id": "minimal_dag", "task_id": "hello_task"}),
        ("airflow_task_exit", {"dag_id": "minimal_dag", "task_id": "hello_task", "return_code": "0"}),
        ("airflow_operator_successes", {"operator": "PythonOperator"}),
        ("airflow_pool_open_slots", {"pool": "default_pool"}),
        ("airflow_dag_processing_last_run_seconds_ago", {"dag_file": "minimal_airflow"}),
        ("airflow_segmentation_feature_drift", {"feature": "annual_spend"}),
    ],
)
def test_metric_is_mapped_to_labels(metrics, name, labels):
    assert has_series(metrics, name, **labels)


def test_durations_are_histograms_in_seconds(metrics):
    assert 'airflow_dagrun_duration_bucket{dag_id="minimal_dag",state="success",le="5"} 1' in metrics
    assert re.search(r'airflow_dagrun_duration_sum\{dag_id="minimal_dag",state="success"\} 1\.234\b', metrics)


def test_job_id_is_dropped(metrics):
    # job_id is unique per run: keeping it would create unbounded series.
    assert "job_id" not in metrics
    assert "airflow_local_task_job_task_exit_42" not in metrics


def test_unmapped_metric_keeps_default_name(metrics):
    assert re.search(r"^airflow_scheduler_heartbeat 1$", metrics, re.M)
    # the drift_share gauge must not be caught by the per-feature drift rule
    assert re.search(r"^airflow_segmentation_drift_share 0\.5$", metrics, re.M)
    # Spark results check (load_cluster_results): read by SegmentationInsightsIncomplete
    assert re.search(r"^airflow_segmentation_insights_missing 0$", metrics, re.M)


def test_spark_task_duration_has_the_bucket_read_by_spark_job_slow(metrics):
    assert has_series(metrics, "airflow_task_duration_bucket",
                      dag_id="customer_segmentation", task_id="process_clusters", le="600")
