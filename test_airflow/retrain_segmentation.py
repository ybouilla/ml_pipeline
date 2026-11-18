"""Retrain the segmentation model every 3 days, and promote it only if it is better.

train_challenger -> compare_models -> should_promote -> promote_challenger

- train_challenger: the 48-trial model search on the last daily snapshot
  (lake/drift/current.parquet), logged to MLflow and registered as a new version of
  `customer_segmentation`, its cluster numbers matched to the champion's (closest centers).
- compare_models: challenger and champion scored on the same data; the decision and both
  scores are logged to the challenger's MLflow run.
- should_promote: stops here (promote_challenger skipped) unless the challenger beats the
  champion by registry.MIN_GAIN, above the quality floor.
- promote_challenger: alias `champion` -> challenger, `previous` -> old champion. The next
  customer_segmentation run scores with it. Roll back with the rollback_segmentation DAG.

No DuckDB: it reads parquet, so it can run while the daily DAG holds the warehouse.
Run it now: airflow dags trigger retrain_segmentation
"""
import sys
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.operators.python import PythonOperator, ShortCircuitOperator

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from segmentation.config import default_paths  # noqa: E402 (standard library only)
from segmentation.governance import lineage  # noqa: E402 (standard library + PyYAML)


def train_challenger():
    from segmentation.pipeline import step_train_challenger
    return step_train_challenger(default_paths())   # version, run id -> XCom


def compare_models(ti):
    from segmentation.pipeline import step_compare
    return step_compare(default_paths(), ti.xcom_pull(task_ids="train_challenger")["version"])


def should_promote(ti) -> bool:
    decision = ti.xcom_pull(task_ids="compare_models")
    print(f"{'promote' if decision['promote'] else 'keep the champion'}: {decision['reason']}")
    return decision["promote"]


def promote_challenger(ti):
    from airflow.stats import Stats
    from segmentation import registry

    version = ti.xcom_pull(task_ids="train_challenger")["version"]
    result = registry.promote(version, ti.xcom_pull(task_ids="compare_models")["reason"])
    Stats.gauge("segmentation.model.champion_version", result["champion"])
    Stats.incr("segmentation.model.promotions")
    return result


SNAPSHOT = lineage("lake/drift/current.parquet", "lake/raw/customers_{segment}.parquet")

with DAG(
    dag_id="retrain_segmentation",
    start_date=datetime(2024, 1, 1),
    schedule=timedelta(days=3),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1},
    tags=["segmentation", "mlflow", "retraining"],
    doc_md=__doc__,
) as dag:
    (PythonOperator(task_id="train_challenger", python_callable=train_challenger, inlets=SNAPSHOT)
     >> PythonOperator(task_id="compare_models", python_callable=compare_models, inlets=SNAPSHOT)
     >> ShortCircuitOperator(task_id="should_promote", python_callable=should_promote)
     >> PythonOperator(task_id="promote_challenger", python_callable=promote_challenger))
