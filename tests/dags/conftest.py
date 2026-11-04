import os
import tempfile
from pathlib import Path

import pytest

DAGS_FOLDER = Path(__file__).resolve().parents[2] / "test_airflow"

# Isolated Airflow home + SQLite, so tests never touch ~/airflow or Postgres.
# Must be set before airflow is imported.
_airflow_home = tempfile.mkdtemp(prefix="airflow_test_")
os.environ.setdefault("AIRFLOW_HOME", _airflow_home)
os.environ.setdefault(
    "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN",
    f"sqlite:///{os.environ['AIRFLOW_HOME']}/airflow.db",
)
os.environ["AIRFLOW__CORE__LOAD_EXAMPLES"] = "False"
os.environ["AIRFLOW__CORE__DAGS_FOLDER"] = str(DAGS_FOLDER)
os.environ["AIRFLOW__METRICS__STATSD_ON"] = "False"


@pytest.fixture(scope="session")
def dagbag():
    from airflow.models import DagBag

    return DagBag(dag_folder=str(DAGS_FOLDER), include_examples=False)
