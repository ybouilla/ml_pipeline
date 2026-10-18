"""Customer segmentation: Fakelake -> DuckDB (raw -> staging -> mart) -> auto-clustering.

The logic lives in the `segmentation` package (repo root); this DAG only
orchestrates it. Heavy imports (duckdb, sklearn, mlflow) happen inside the
tasks, so parsing this file stays fast.
"""
import sys
from datetime import datetime
from pathlib import Path

from airflow import DAG
from airflow.operators.python import PythonOperator

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))


def _paths():
    from segmentation.config import default_paths
    return default_paths()


def generate_data():
    from segmentation.pipeline import step_generate
    return step_generate(_paths())


def load_raw():
    from segmentation.pipeline import step_load
    return step_load(_paths())


def staging_and_quality():
    from segmentation.pipeline import step_staging_and_quality
    step_staging_and_quality(_paths())


def build_features():
    from segmentation.pipeline import step_features
    return step_features(_paths())


def train_clustering():
    from segmentation.pipeline import step_train
    return step_train(_paths())   # metrics dict -> XCom


def emit_metrics(ti):
    """Send the clustering quality to statsd -> Prometheus (airflow_segmentation_*)."""
    from airflow.stats import Stats

    metrics = ti.xcom_pull(task_ids="train_clustering")
    for name in ("silhouette", "adjusted_rand_index", "davies_bouldin", "n_clusters",
                 "noise_fraction", "n_customers"):
        if metrics.get(name) is not None:
            Stats.gauge(f"segmentation.{name}", metrics[name])


with DAG(
    dag_id="customer_segmentation",
    start_date=datetime(2024, 1, 1),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,          # DuckDB allows a single writer
    default_args={"retries": 1},
    tags=["segmentation", "duckdb", "mlflow"],
    doc_md=__doc__,
) as dag:
    tasks = [
        PythonOperator(task_id="generate_data", python_callable=generate_data),
        PythonOperator(task_id="load_raw", python_callable=load_raw),
        PythonOperator(task_id="staging_and_quality", python_callable=staging_and_quality),
        PythonOperator(task_id="build_features", python_callable=build_features),
        PythonOperator(task_id="train_clustering", python_callable=train_clustering),
        PythonOperator(task_id="emit_metrics", python_callable=emit_metrics),
    ]
    for upstream, downstream in zip(tasks, tasks[1:]):
        upstream >> downstream
