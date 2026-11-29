"""Roll the segmentation model back (manual only).

Moves the `champion` alias of the MLflow model `customer_segmentation` to the version
given in the run's `version` parameter, or to `previous` if none; the replaced champion
becomes `previous`, so a second rollback undoes the first. Nothing is deleted or
retrained, and cluster numbers stay the same (matched by closest centers when each
version was registered). The next customer_segmentation run scores with that version.

    airflow dags trigger rollback_segmentation                       # back to `previous`
    airflow dags trigger rollback_segmentation --conf '{"version": 2}'

Same thing without Airflow: python -m segmentation.registry rollback [version]
"""
import sys
from datetime import datetime
from pathlib import Path

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.python import PythonOperator

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))


def rollback(params):
    from airflow.stats import Stats
    from segmentation import registry

    version = params.get("version")
    result = registry.rollback(int(version) if version is not None else None)
    Stats.gauge("segmentation.model.champion_version", result["champion"])
    Stats.incr("segmentation.model.rollbacks")
    print(f"champion: version {result['champion']} (previous: {result['previous']})")
    return result


with DAG(
    dag_id="rollback_segmentation",
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    params={"version": Param(None, type=["null", "integer"], minimum=1,
                             description="version to make the champion (empty: `previous`)")},
    tags=["segmentation", "mlflow", "retraining"],
    doc_md=__doc__,
) as dag:
    PythonOperator(task_id="rollback", python_callable=rollback)
