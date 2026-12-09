# 4. Install

All Python packages go in one conda env (here `airflow_env`, Python 3.11), except Evidently which has its own venv.

* **Airflow** (with its constraint file, otherwise pip picks incompatible versions)
```shell
AIRFLOW_VERSION=2.9.3
PYTHON_VERSION=3.11

# [statsd]   -> statsd client Airflow uses to emit metrics
# [postgres] -> postgres provider + psycopg2-binary (metadata DB)
pip install "apache-airflow[statsd,postgres]==${AIRFLOW_VERSION}" \
  --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"

pip install kubernetes # install dpd
pip install graphviz
```
or, equivalently, with the `requirements.txt` (also installs mlflow and scikit-learn):
```shell
pip install -r requirements.txt \
  --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"
```
* **MLflow, scikit-learn**: `pip install mlflow` and `conda install scikit-learn` if not installed with `requirements.txt`.
* **DuckDB**: `pip install duckdb` (pandas, pyarrow and plotly are already there).
* **Fakelake** (Linux binary, no checksum published by the project: the hash below is the one used in CI)
```shell
mkdir -p fakelake-1.7.2 && cd fakelake-1.7.2
wget -O fakelake.tar.gz https://github.com/soma-smart/Fakelake/releases/download/v1.7.2/fakelake-x86_64-unknown-linux-musl.tar.gz
echo "5f252657f075c968ef5685694c4df80ba80ee0bc6a95356f220ae07805be6407  fakelake.tar.gz" | sha256sum -c -
tar xzf fakelake.tar.gz && ./fakelake --version && cd ..
```
* **Evidently** in its own venv: pip cannot fit it next to Airflow 2.9.3's pins (and it pulls ~40 packages). The DAG runs the drift task with that interpreter (`@task.external_python`); override its path with `EVIDENTLY_PYTHON`. ~1 GB.
```shell
# from the airflow env, so the Python version matches (external_python pickles the task's arguments)
python -m venv .venv-evidently
.venv-evidently/bin/pip install --no-cache-dir -r requirements-evidently.txt
```
`requirements-evidently.txt` pins every package (`pip freeze` of a working venv): evidently 0.7.23 fails at import with pandas ≥ 3.1 (`ImportError: infer_dtype_from_object`). To upgrade, install the new versions in `.venv-evidently`, run `pytest tests/segmentation/test_drift.py`, then regenerate the file with `pip freeze`.
* **Great Expectations** in its own venv as well, for the freshness and volume checks (see [Data quality](data_quality.md)); override its path with `GX_PYTHON`. Its `duckdb` must be the same version as Airflow's: both open `lake/warehouse.duckdb`.
```shell
python -m venv .venv-gx
.venv-gx/bin/pip install --no-cache-dir -r requirements-gx.txt
```
* **DVC** (versions the drift reference, see [7. Drift detection](drift.md)), as a standalone tool so its dependencies stay out of the Airflow environment. The remote is a local folder, set in `.dvc/config.local` (not committed): set one on each machine, or a shared one (`dvc remote add -d storage s3://...`) in `.dvc/config`.
```shell
uv tool install dvc            # or: pipx install dvc
dvc remote add --local -d localstore ~/dvc-storage/ml_pipelines
dvc pull                       # drift_reference/customer_features.parquet
```
The repo turns off DVC's anonymous usage reporting (`core.analytics = false` in `.dvc/config`).
* **Spark** in its own venv, plus Java 17. It runs in local mode (`local[*]`), so there is no cluster to start. The DAG runs the job with that interpreter (`@task.external_python`); override its path with `SPARK_PYTHON`.
```shell
sudo apt install openjdk-17-jre-headless
# from the airflow env, so the Python version matches (external_python pickles the task's arguments)
python -m venv .venv-spark
.venv-spark/bin/pip install --no-cache-dir -r requirements-spark.txt
```
* **PostgreSQL** (Airflow metadata DB)
```shell
sudo apt update
sudo apt install postgresql postgresql-contrib
sudo service postgresql start     # * Starting PostgreSQL 12 database server
sudo -u postgres psql
```
```sql
CREATE DATABASE airflow;
CREATE USER airflow WITH PASSWORD 'airflow';
GRANT ALL PRIVILEGES ON DATABASE airflow TO airflow;
\q
```
then in `$AIRFLOW_HOME/airflow.cfg`, and `airflow db migrate`:
```ini
[database]
sql_alchemy_conn = postgresql+psycopg2://airflow:airflow@localhost/airflow
```
* **Monitoring binaries** (statsd_exporter, Prometheus, Alertmanager, Grafana): see [8. Monitoring](monitoring.md) and [9. Alerts](alerts.md).
