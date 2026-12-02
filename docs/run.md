# 5. Run the pipeline

### 5.1 From the command line (no Airflow needed)

```shell
python -m segmentation.pipeline                 # full run, logs to MLflow (experiment customer_segmentation)
python -m segmentation.pipeline --rows 500 --no-mlflow
python -m segmentation.pipeline --drift 0.3     # simulated drift
python -m segmentation.pipeline --no-spark      # skip the per-cluster Spark job
```

### 5.2 Airflow configuration

**Set Airflow's DAG folder (important)**
```shell
export AIRFLOW__CORE__DAGS_FOLDER=/path/to/ml_pipelines/test_airflow
```
then check the path. If this runs without error, you are good to go:
```shell
ls $(airflow config get-value core dags_folder)
```

**Start Airflow** (terminal #1)
```shell
sudo service postgresql start  # needed for airflow
airflow db migrate
airflow scheduler
```

![airflow_img](images/airflow_ui.png)
### 5.3 The `customer_segmentation` DAG

`test_airflow/customer_segmentation.py`, `@daily`, one active run at a time (DuckDB has a single writer):
```shell
airflow dags unpause customer_segmentation
airflow dags trigger customer_segmentation
airflow dags trigger customer_segmentation --conf '{"drift": 0.3}'
```
```
generate_data → load_raw → staging_and_quality → build_features ┬→ score_clusters ┬→ emit_metrics
                                                                └→ detect_drift   ┴→ log_reports

score_clusters → export_clusters → process_clusters (Spark) → load_cluster_results → report_insights
```
`process_clusters` runs `process_cluster` of `segmentation/cluster_processing.py` once per cluster (`groupBy("cluster").applyInPandas(...)`): change that function and `SCHEMA` to process the clusters differently. Spark only reads and writes parquet in `lake/clusters/`, never DuckDB (single writer). A cluster is handled by one task and must fit in its memory. Cluster numbers stay the same across retrains and rollbacks (matched by closest centers, see 6.3), but a business name per cluster ("premium"...) still needs a cluster → segment mapping.

`score_clusters` uses the champion model of the MLflow registry; training, promotion and rollback are separate DAGs (see [6.3](reports-mlflow.md#63-model-registry-retraining-promotion-and-rollback)).

`emit_metrics` sends `segmentation.silhouette`, `segmentation.adjusted_rand_index`, `segmentation.drift_share`... to statsd, visible in Prometheus as `airflow_segmentation_*` (per-feature drift: `airflow_segmentation_feature_drift{feature=...}`).

Other DAGs in `test_airflow/`: `minimal_airflow.py` (`minimal_dag`, a hello-world DAG) and `failing_dag.py` (always fails, used to test the alerts).

### 5.4 Useful Airflow commands

| What | Command |
| ---- | ------- |
| list the runs of a DAG | `airflow dags list-runs -d minimal_dag` |
| list the tasks of a DAG | `airflow tasks list minimal_dag` |
| run one task without the scheduler | `airflow tasks test minimal_dag start_task 2024-01-01` |
| trigger a full DAG run | `airflow dags trigger minimal_dag` |
| unpause a DAG (new DAGs are paused) | `airflow dags unpause minimal_dag` |
| take code changes into account | `airflow dags reserialize` |
| backfill | `airflow dags backfill my_pipeline 2024-01-01 2024-01-10 --max-active-runs 5` |
| view the DAG structure | `airflow dags show <dag_id>` |
| restart/reset a DAG's tasks | `airflow tasks clear <dag_id>` |
| delete a DAG's entries | `airflow dags delete minimal_dag` |
| stop Airflow | `pkill -f airflow` |

### 5.5 What to start for everything to run

- PostgreSQL + `airflow scheduler`
- statsd_exporter
- Prometheus
- Alertmanager (optional, for Discord alerts from Prometheus and Loki)
- Loki + Alloy (optional, for the logs in Grafana, see [10.3](logging.md#103-run-loki-and-alloy-locally))
- Grafana

or all of it at once with Docker (next section).

### 5.6 Run everything with Docker compose

One image per service, in `docker/<service>/Dockerfile` (build context = repo root, see `.dockerignore`), and `docker-compose.yml` to run them together:

| Service | Image | Port | Notes |
| ------- | ----- | ---- | ----- |
| `postgres` | `postgres:16.4` (official, no Dockerfile) | – | Airflow metadata DB |
| `airflow-init` | `docker/airflow` | – | one-shot: `db migrate` + creates the UI user, then exits |
| `airflow-webserver` | `docker/airflow` | [8080](http://localhost:8080) | Airflow UI |
| `airflow-scheduler` | `docker/airflow` | – | runs the DAGs (LocalExecutor) |
| `mlflow` | `docker/mlflow` | [5000](http://localhost:5000) | tracking server, SQLite + artifacts in a volume |
| `statsd-exporter` | `docker/statsd-exporter` | [9102](http://localhost:9102/metrics) | `monitoring/statsd_mapping.yml` |
| `prometheus` | `docker/prometheus` | [9090](http://localhost:9090) | `docker/prometheus/prometheus.yml` + `monitoring/rules.yml` |
| `alertmanager` | `docker/alertmanager` | [9093](http://localhost:9093) | `monitoring/alertmanager.yml` |
| `loki` | `docker/loki` | [3100](http://localhost:3100/ready) | Airflow logs + LogQL alert rules (see [10. Logging](logging.md)) |
| `alloy` | `docker/alloy` | [12345](http://localhost:12345) | reads the `airflow-logs` volume (read-only), pushes to Loki |
| `grafana` | `docker/grafana` | [3000](http://localhost:3000) | provisioning (Prometheus + Loki) + dashboards from the repo |
| `marquez-api` | `marquezproject/marquez:0.50.0` | [5002](http://localhost:5002/api/v1/namespaces) (admin 5003) | lineage of every task run, sent by Airflow's OpenLineage provider |
| `marquez-web` | `marquezproject/marquez-web:0.50.0` | [3001](http://localhost:3001) | Marquez UI: lineage graph, datasets and the class of each column |
| `marquez-db` | `postgres:14.15` | - | Marquez's database |

The Airflow image adds to `apache/airflow:2.9.3-python3.11`: the Python packages of `docker/airflow/requirements.txt`, the Fakelake binary (checksum verified), the Evidently venv, the Spark venv with Java 17, and the `segmentation/` + `test_airflow/` code. Rebuild it after changing the code (`docker compose up -d --build`).

```shell
# once: the Discord webhook is a compose secret, shared by Alertmanager and Grafana
# (an empty file works: everything starts, only the Discord messages fail)
mkdir -p monitoring/secrets && touch monitoring/secrets/discord_webhook

dvc pull                            # the drift reference, copied into the Airflow image
docker compose up -d --build        # first build: several minutes, ~4 GB of images
docker compose ps
docker compose exec airflow-scheduler airflow dags unpause customer_segmentation
docker compose exec airflow-scheduler airflow dags trigger customer_segmentation --conf '{"drift": 0.3}'
docker compose logs -f airflow-scheduler
docker compose down                 # add -v to also delete the volumes (DB, lake, MLflow runs...)
```
Stop the locally started services first (same ports). Logins (Airflow `admin`/`admin`, Grafana `admin`/`admin`, Postgres password `airflow`) can be changed in a `.env` file next to `docker-compose.yml`: `AIRFLOW_USER`, `AIRFLOW_PASSWORD`, `GRAFANA_USER`, `GRAFANA_PASSWORD`, `POSTGRES_PASSWORD`, `AIRFLOW_SECRET_KEY`.

Differences with the local setup:
- configs pointing to `localhost` use the compose service names instead (`statsd-exporter`, `prometheus`, `alertmanager`, `mlflow`, `loki`): `docker/prometheus/prometheus.yml` is a copy of the local one, the other files are patched at build time (`sed` in the Dockerfiles)
- MLflow runs through its tracking server (`MLFLOW_TRACKING_URI=http://mlflow:5000`), which stores the artifacts itself
- the lake (`lake/`: parquet, DuckDB, reports) is the `lake` volume: `docker compose cp airflow-scheduler:/opt/ml_pipelines/lake/reports .` to get the reports out, or open them in MLflow

### 5.7 Run the Spark step on Databricks

`process_clusters` can run as a serverless job on Databricks (Free Edition works) instead of local Spark. Same logic and same results: on the 13,705 customers, local Spark and Databricks give identical `spend_percentile` and `atypicality`.

```
export_clusters ─▶ upload customers.parquet to the volume /Volumes/workspace/ml_pipelines/clusters
process_clusters ─▶ one-time serverless run of a script generated from cluster_processing.process_cluster
                 ─▶ download insights/*.parquet to lake/clusters/insights ─▶ load_cluster_results (unchanged)
```

1. In your workspace: Settings → Developer → Access tokens → generate a token.
2. In `docker/airflow/.env` (gitignored, never baked into an image):
   ```
   DATABRICKS_HOST=https://<your-workspace>.cloud.databricks.com
   DATABRICKS_TOKEN=<token>
   ```
3. Check, then run with the Databricks backend (read when the DAG is parsed: restart the scheduler after a change):
   ```shell
   python -m segmentation.databricks_job check      # authentication, creates schema + volume if missing
   export SPARK_BACKEND=databricks                  # default: local
   python -m segmentation.pipeline                  # or the DAG; Docker: SPARK_BACKEND=databricks docker compose up -d
   ```

- Created in the workspace when missing: schema `workspace.ml_pipelines`, volume `clusters`, the job script in `/Users/<you>/ml_pipelines/cluster_job.py`. The results are also written to the table `workspace.ml_pipelines.customer_insights`, so Unity Catalog shows their lineage. Override the catalog and schema with `DATABRICKS_CATALOG`, `DATABRICKS_SCHEMA`.
- Runs with `databricks-sdk` in Airflow's environment (installed with MLflow): no Databricks provider, no pyspark or Java locally. The task returns the run id and its page URL (XCom).
- About 40-70 s per run, mostly serverless startup: slower than local Spark at this size. The point is the platform (Unity Catalog, cluster-free Spark), not speed.
- Free Edition: serverless only, at most 5 concurrent tasks, a daily compute quota (exceeding it stops compute for the day), and **no commercial use**. The customers' data leaves your machine: the inventory (`governance/sensitive_data.yml`) lists the volume and the table as storage locations.
- Tests: `tests/segmentation/test_databricks_job.py` uses a mocked workspace; a real run is opt-in: `DATABRICKS_TESTS=1 pytest tests/segmentation/test_databricks_job.py`.

![img_databrick](images/databricks2.png)

### 5.8 Customer segments dashboard on Databricks

With the Databricks backend, the DAG ends with `publish_dashboard`, which feeds an AI/BI dashboard, **ML Pipelines · Customer segments**, in `/Users/<you>/ml_pipelines`. The dashboard is defined in the repo, `databricks/segments_dashboard.lvdash.json`, and deployed through the API.

| Page | Widgets |
| ---- | ------- |
| **Segments** (latest run) | customers, segments, atypical customers (count and %), champion model version · customers and average spend per segment · segment profiles (averages of the 4 features, average atypicality) · spend percentile vs atypicality, one point per customer · atypical customers per segment · the 25 most atypical customers · top 10% spenders of each segment |
| **Over time** (one point per run) | customers, atypical customers and average spend per segment · drift share · table of runs (model version, silhouette, ARI, drift share) |

*Atypical*: atypicality above 2, a feature more than 2 robust deviations from its cluster's median. The average spend percentile is left out on purpose: it is a rank inside each cluster, about 0.5 everywhere.

Tables, in `workspace.ml_pipelines` (written with the SQL warehouse, no extra Spark job):

| Table | Written by | Content |
| ----- | ---------- | ------- |
| `customer_insights` | the Databricks job | `spend_percentile`, `atypicality` per customer (latest run) |
| `clustered_customers` | `publish_dashboard` | features + cluster per customer (latest run, replaced) |
| `segment_history` | `publish_dashboard` | per run and segment: size, atypical customers, averages (**appended**) |
| `run_metrics` | `publish_dashboard` | per run: model version, customers, segments, silhouette, ARI, drift share (**appended**) |

```shell
python -m segmentation.databricks_dashboard deploy    # create or update + publish the dashboard (after editing the JSON)
python -m segmentation.databricks_dashboard publish   # feed the tables from the last local run, without the DAG
python -m segmentation.databricks_dashboard check     # run every dashboard query on the warehouse (row counts)
```

- The SQL warehouse is the first of the workspace (`DATABRICKS_WAREHOUSE_ID` to choose). Every publish and every dashboard refresh runs SQL on it: on Free Edition, this counts toward the daily quota, so keep refreshes daily.
- Tests: `tests/segmentation/test_databricks_dashboard.py` checks the definition (datasets, fields, grid without overlap) and the SQL that `publish` sends, with a fake warehouse.
