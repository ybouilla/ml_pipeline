from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime

# DAG that always fails, to test the AirflowTaskFailed / AirflowDagRunFailed alerts.
# Only runs when triggered manually: airflow dags trigger failing_dag

def fail():
    raise ValueError("boom: intentional failure to test alerting")

dag = DAG(
    dag_id="failing_dag",
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
)

boom = PythonOperator(
    task_id="boom_task",
    python_callable=fail,
    retries=0,
    dag=dag,
)
