# ML Pipelines
![mlflow](https://img.shields.io/badge/mlflow-%23d9ead3.svg?style=for-the-badge&logo=numpy&logoColor=blue)
![Apache Airflow](https://img.shields.io/badge/Apache%20Airflow-017CEE?style=for-the-badge&logo=Apache%20Airflow&logoColor=white)
![Prometheus](https://img.shields.io/badge/Prometheus-E6522C?style=for-the-badge&logo=Prometheus&logoColor=white)
![Grafana](https://img.shields.io/badge/grafana-%23F46800.svg?style=for-the-badge&logo=grafana&logoColor=white)
![Static Badge](https://img.shields.io/badge/under_progress-blue)
*Project still ongoing ...*

This project features a simple ML pipeline, using :
* mlflow, 
* airflow
* logging and monitoring functionalities.

## Install 

* **MLflow**
```shell
# in a conda env
pip install mlflow
conda install scikit-learn
``` 
* **airflow**

```shell
AIRFLOW_VERSION=2.9.3
PYTHON_VERSION=3.10

# [statsd]   -> statsd client Airflow uses to emit metrics
# [postgres] -> postgres provider + psycopg2-binary (metadata DB)
pip install "apache-airflow[statsd,postgres]==${AIRFLOW_VERSION}" \
  --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"

pip install kubernetes # install dpd
pip install graphviz
```
or, equivalently, with the `requirements.txt`:
```shell
pip install -r requirements.txt \
  --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"
```

* **statsd_exporter and prometheus**
statsd_exporter is needed to turn Airflow's statsd metrics into Prometheus metrics:
first get the release (`linux-amd64`) from [https://github.com/prometheus/statsd_exporter/releases](https://github.com/prometheus/statsd_exporter/releases).
second extract file from archive `tar xvfz <name-of-archive>` 

you should be able to run:

```shell
./<name-of-archive>/statsd_exporter \
  --statsd.mapping-config=monitoring/statsd_mapping.yml \
  --statsd.listen-udp=:8125 --web.listen-address=:9102
```

**for prometheus**
```shell
PROM_VERSION="3.12.0"
wget https://github.com/prometheus/prometheus/releases/download/v${PROM_VERSION}/prometheus-${PROM_VERSION}.linux-amd64.tar.gz
wget https://github.com/prometheus/prometheus/releases/download/v${PROM_VERSION}/sha256sums.txt

grep "prometheus-${PROM_VERSION}.linux-amd64.tar.gz" sha256sums.txt | sha256sum -c -
tar xvfz prometheus-${PROM_VERSION}.linux-amd64.tar.gz
```
* **Grafana**

```shell
sudo apt install grafana
```

##  A. MLflow 

### A.1. Use mlflow ui 

```shell
mlflow ui
```

### A.2 clean exp 

use the script/commands
```shell
pkill -f mlflow
rm -rf ./mlruns
```

### A.3. Use mlflow test

*coming soon*

# B. Apache airflow
### B1. apache airflow configuration

**setting airflow 's dag folder - important**
set path folder
```shell
export AIRFLOW__CORE__DAGS_FOLDER=/path/to/your/folder
```
then check if the path is ok. if this runs without error, then you are good to go:
```shell
 ls $(airflow config get-value core dags_folder)
```

### B.2 Start airflow
Type in your terminal (terminal #1)
```shell
sudo service postgresql start  # needed for airflow
airflow scheduler
```
### B.2 Running a task with airflow 
The airflow DAG process is stored into : `./test_airflow/minimal_airflow.py`
Use to access the id runs.

Open another terminal (terminal #2) and run: 
```shell
airflow db migrate
airflow dags list-runs -d minimal_dag 
airflow dags trigger minimal_dag
airflow tasks list minimal_dag # this outputs the pipeline
``` 

* check runs

+ test dag
```shell
airflow tasks test minimal_dag start_task 2024-01-01
```

* trigger full dag

```shell
airflow dags trigger minimal_dag
```
* sometimes tasks are paused: to unpaused them, run
```shell
airflow dags unpause minimal_dag
```

* take into account changes in the code
```shell
airflow dags reserialize
```

* backfill
```shell
airflow dags backfill my_pipeline 2024-01-01 2024-01-10 --max-active-runs 5
```
* view dag structure
airflow dags show <dag_id>

* restart/reset a dag
airflow tasks clear <dag_id>

### Stop airflow
```shell
pkill -f airflow
```
remove minimal_dag 's entries
```shell
airflow dags  delete minimal_dag
```
### Apache Airflow: C.3. metrics, monitoring and logging
####  C.3.1 Monitoring
+ using statsd, prometheus

Pipeline: `Airflow --(statsd, UDP :8125)--> statsd_exporter --(:9102/metrics)--> Prometheus (:9090) --> Grafana (:3000)`

Monitoring files:

| File | Role |
| ---- | ---- |
| `monitoring/statsd_mapping.yml` | turns Airflow's dotted metric names into Prometheus metrics with `dag_id` / `task_id` / `state` / `pool` labels |
| `monitoring/rules.yml` | Prometheus alerting rules |
| `prometheus-3.12.0.linux-amd64/prometheus.yml` | scrape config (loads `rules.yml`) |

**Enable metrics in Airflow** (`$AIRFLOW_HOME/airflow.cfg`)
```ini
[metrics]
statsd_on = True
statsd_host = 127.0.0.1
statsd_port = 8125
statsd_prefix = airflow
```
or with env vars:
```shell
export AIRFLOW__METRICS__STATSD_ON=True
export AIRFLOW__METRICS__STATSD_HOST=127.0.0.1
export AIRFLOW__METRICS__STATSD_PORT=8125
export AIRFLOW__METRICS__STATSD_PREFIX=airflow
```
check with `airflow config get-value metrics statsd_on`. Restart the scheduler after a change.

How to run?

**start statsd_exporter**
in a new terminal (#3)
```shell
./statsd_exporter-0.29.0.linux-386/statsd_exporter \
  --statsd.mapping-config=monitoring/statsd_mapping.yml \
  --statsd.listen-udp=:8125 --web.listen-address=:9102
```
check the mapping file without starting the exporter:
```shell
./statsd_exporter-0.29.0.linux-386/statsd_exporter --statsd.mapping-config=monitoring/statsd_mapping.yml --check-config
```

then reach [http://localhost:9102/metrics](http://localhost:9102/metrics) or 
```shell
curl http://localhost:9102/metrics | grep ^airflow_
```
**Start Prometheus**
in a new terminal (#4)
```shell
PROM_VERSION="3.12.0"
./prometheus-${PROM_VERSION}.linux-amd64/promtool check config ./prometheus-${PROM_VERSION}.linux-amd64/prometheus.yml # also checks rules.yml
./prometheus-${PROM_VERSION}.linux-amd64/prometheus --config.file=./prometheus-${PROM_VERSION}.linux-amd64/prometheus.yml
```

then reach [http://localhost:9090](http://localhost:9090). Targets: [/targets](http://localhost:9090/targets), alerts: [/alerts](http://localhost:9090/alerts).

**Useful queries** (Prometheus UI or Grafana panels)

| What | Query |
| ---- | ----- |
| Scheduler alive (should be > 0) | `rate(airflow_scheduler_heartbeat[1m])` |
| Task failures per DAG / task (last hour) | `sum by (dag_id, task_id) (increase(airflow_ti_finish{state="failed"}[1h]))` |
| Task outcomes by state (last hour) | `sum by (state) (increase(airflow_ti_finish{dag_id!=""}[1h]))` |
| DAG run success / failure count (last day) | `sum by (dag_id, state) (increase(airflow_dagrun_duration_count[1d]))` |
| Average DAG run duration (s) | `sum by (dag_id) (rate(airflow_dagrun_duration_sum{state="success"}[1h])) / sum by (dag_id) (rate(airflow_dagrun_duration_count{state="success"}[1h]))` |
| p95 DAG run duration (s) | `histogram_quantile(0.95, sum by (dag_id, le) (rate(airflow_dagrun_duration_bucket{state="success"}[1h])))` |
| p95 task duration (s) | `histogram_quantile(0.95, sum by (dag_id, task_id, le) (rate(airflow_task_duration_bucket{dag_id!=""}[1h])))` |
| Scheduling delay (s) | `histogram_quantile(0.95, sum by (dag_id, le) (rate(airflow_dagrun_schedule_delay_bucket[1h])))` |
| Executor saturation | `airflow_executor_open_slots`, `airflow_executor_queued_tasks`, `airflow_executor_running_tasks` |
| Pool usage | `airflow_pool_running_slots`, `airflow_pool_open_slots`, `airflow_pool_starving_tasks` |
| DAG import errors | `airflow_dag_processing_import_errors` |
| Total DAG parse time (s) | `airflow_dag_processing_total_parse_time` |
| Seconds since each DAG file was parsed | `airflow_dag_processing_last_run_seconds_ago` |

Airflow 2.9 also emits `ti_finish`, `task_duration` and `operator_successes` without any labels (a total over all DAGs). Filter with `{dag_id!=""}` to avoid counting those twice.

Metrics only show up after Airflow has emitted them once. statsd_exporter keeps them in memory, so restarting it clears them until the next DAG run. For example, `ti_finish{state="failed"}` appears after the first failed task.

**Alerts** (`monitoring/rules.yml`)

| Alert | Fires when |
| ----- | ---------- |
| `StatsdExporterDown` | Prometheus cannot scrape statsd_exporter for 1 min |
| `AirflowSchedulerDown` | no scheduler heartbeat for 2 min |
| `AirflowDagImportErrors` | at least one DAG file fails to import for 5 min |
| `AirflowDagFileStale` | a DAG file has not been parsed for over 10 min |
| `AirflowExecutorSaturated` | executor has had no free slots for 10 min |
| `AirflowDagRunFailed` | a DAG run failed in the last 15 min |
| `AirflowTaskFailed` | a task failed in the last 15 min |
| `AirflowDagRunSlow` | p95 run duration over 1h is more than twice the p95 over 1d |

check the rules: `./prometheus-3.12.0.linux-amd64/promtool check rules monitoring/rules.yml`.
Alerts are visible on [/alerts](http://localhost:9090/alerts).

####  C.3.2 Sending alerts to Discord

Two independent paths, both sending to the same Discord channel:

```
Option A:  Prometheus (monitoring/rules.yml) ──▶ Alertmanager :9093 ──▶ Discord   "[Alertmanager] ..."
Option B:  Grafana (provisioning/alerting/rules.yml) ──────────────────▶ Discord   "[Grafana] ..."
```

Option B mirrors 3 of the Prometheus rules (scheduler down, task failed, import errors), so with both running these alerts arrive twice, once with each prefix. Stop one of them if you only want one message.

**1. Discord webhook (once)**

In Discord: channel settings → Integrations → Webhooks → New Webhook → Copy Webhook URL. Store it outside git:
```shell
mkdir -p monitoring/secrets
echo 'https://discord.com/api/webhooks/...' > monitoring/secrets/discord_webhook
chmod 600 monitoring/secrets/discord_webhook
```
`monitoring/secrets/` is in `.gitignore`. Never commit the URL: anyone with it can post in your channel.

**2. Option A: Alertmanager**

install (already done for 0.34.1):
```shell
AM_VERSION="0.34.1"
wget https://github.com/prometheus/alertmanager/releases/download/v${AM_VERSION}/alertmanager-${AM_VERSION}.linux-amd64.tar.gz
wget -O am_sha256sums.txt https://github.com/prometheus/alertmanager/releases/download/v${AM_VERSION}/sha256sums.txt
grep "alertmanager-${AM_VERSION}.linux-amd64.tar.gz" am_sha256sums.txt | sha256sum -c -
tar xvfz alertmanager-${AM_VERSION}.linux-amd64.tar.gz
```
run it (new terminal):
```shell
./alertmanager-0.34.1.linux-amd64/amtool check-config monitoring/alertmanager.yml
./alertmanager-0.34.1.linux-amd64/alertmanager --config.file=monitoring/alertmanager.yml --storage.path=alertmanager_data
```
UI: [http://localhost:9093](http://localhost:9093). Prometheus already sends to it (`alerting:` in `prometheus.yml`); restart Prometheus after changing that file.

Behaviour (`monitoring/alertmanager.yml`):
- alerts are grouped by `alertname` + `dag_id`, re-sent every 4h while firing, and a "resolved" message is sent when they stop
- `severity="info"` alerts (`AirflowDagRunSlow`) are not sent
- if `StatsdExporterDown` fires, `AirflowSchedulerDown` / `AirflowDagFileStale` are muted (same root cause)

test the Discord delivery without Airflow:
```shell
./alertmanager-0.34.1.linux-amd64/amtool alert add TestAlert severity=warning --annotation=summary="test from amtool" --alertmanager.url=http://localhost:9093
```
mute an alert while working on something: Alertmanager UI → New Silence (or `amtool silence add alertname=AirflowSchedulerDown --duration=1h --comment=maintenance --alertmanager.url=http://localhost:9093`).

**3. Option B: Grafana alerting**

Files in `monitoring/grafana/provisioning/`:

| File | Role |
| ---- | ---- |
| `datasources/prometheus.yml` | Prometheus datasource with fixed uid `prometheus-airflow` (used by the rules) |
| `alerting/contact_points.yml` | Discord contact point, URL read from `DISCORD_WEBHOOK_URL` |
| `alerting/policies.yml` | sends every Grafana alert to Discord |
| `alerting/rules.yml` | `AirflowSchedulerDown`, `AirflowTaskFailed`, `AirflowDagImportErrors` |

start Grafana with the provisioning folder and the webhook (replaces the command in "Monitoring through Grafana"):
```shell
sudo DISCORD_WEBHOOK_URL="$(cat monitoring/secrets/discord_webhook)" \
     GF_PATHS_PROVISIONING="$(pwd)/monitoring/grafana/provisioning" \
     grafana-server --homepath /usr/share/grafana --config /etc/grafana/grafana.ini
```
then in Grafana: Alerting → Alert rules (folder *Airflow*) and Alerting → Contact points → discord → **Test**. Provisioned items are read-only in the UI: edit the YAML files and restart Grafana.

**4. Test the alerts end to end**

| Alert | How to trigger | Fires after |
| ----- | -------------- | ----------- |
| `AirflowTaskFailed`, `AirflowDagRunFailed` | `airflow dags unpause failing_dag && airflow dags trigger failing_dag` (`test_airflow/failing_dag.py` always fails) | ~1 min |
| `AirflowSchedulerDown` | stop `airflow scheduler` | ~3 min |
| `StatsdExporterDown` | stop statsd_exporter | ~1-2 min |
| `AirflowDagImportErrors` | add a file with a syntax error to the DAG folder | ~6 min |

Restore the scheduler/exporter/DAG file afterwards: a "resolved" message follows.

####  C.3.3 Tests and CI

`.github/workflows/build_test.yml` runs on pushes to `dev`/`master` and on PRs to `master`, with two jobs:

| Job | What it checks |
| --- | -------------- |
| `monitoring` | `promtool check config` (+ rules), `promtool test rules monitoring/tests/rules_test.yml` (alert unit tests), `amtool check-config`, statsd mapping `--check-config`, then `pytest tests/monitoring`: YAML/JSON validity, no Discord webhook committed, Grafana rules reference the provisioned datasource, and a live statsd_exporter test that checks Airflow metrics get the right labels |
| `dags` | installs Airflow 2.9.3 with its constraints, then `pytest tests/dags`: no import errors, DAG structure and schedules, task callables (`failing_dag` must fail, without retries) |

run locally (from the repo root, in the airflow env, with `pip install pytest`):
```shell
./prometheus-3.12.0.linux-amd64/promtool test rules monitoring/tests/rules_test.yml
pytest            # tests/dags + tests/monitoring (statsd test uses ./statsd_exporter-*/)
```
The DAG tests use a temporary `AIRFLOW_HOME` and SQLite, so they never touch `~/airflow` or Postgres.

####  C.4. Apache Airflow Logging

+ access the logs 
logs are located at `$AIRFLOWHOME/logs/scheduler`


recap:

for everything to run, you should lunch at least:
- airflow scheduler
- statds
- prometheus
- alertmanager (optional, for Discord alerts from Prometheus)
- grafana

### Monitoring through Grafana

In another terminal (terminal #5), lunch grafana by entering:
```shell
sudo grafana-server   --homepath /usr/share/grafana   --config /etc/grafana/grafana.ini
```

then reach [http://localhost:3000](http://localhost:3000)

You should expect from grafana the following dashboard

![screenshot_grafana_metrics](./imgs/pipeline_monitoringv2.png)



# D. Customer segmentation pipeline (Fakelake → DuckDB → auto-clustering)

```
Fakelake (YAML → parquet)  →  DuckDB warehouse  →  auto-clustering  →  DuckDB mart.customer_clusters
segmentation/fakelake/*.yaml   raw → staging → mart  │     ↓ MLflow (params, metrics, all trials, model, Plotly report)
                                                     │     ↓ statsd → Prometheus → Grafana (airflow_segmentation_*)
                                                     └→ drift check (Evidently, own venv) vs reference snapshot
```

### D.1 Install

* **Fakelake** (Linux binary, no checksum published by the project: the hash below is the one used in CI)
```shell
mkdir -p fakelake-1.7.2 && cd fakelake-1.7.2
wget -O fakelake.tar.gz https://github.com/soma-smart/Fakelake/releases/download/v1.7.2/fakelake-x86_64-unknown-linux-musl.tar.gz
echo "5f252657f075c968ef5685694c4df80ba80ee0bc6a95356f220ae07805be6407  fakelake.tar.gz" | sha256sum -c -
tar xzf fakelake.tar.gz && ./fakelake --version && cd ..
```
* **DuckDB** in the airflow env: `pip install duckdb` (scikit-learn, pandas, pyarrow, plotly and mlflow are already there)
* **Evidently** in its own venv: pip cannot fit it next to Airflow 2.9.3's pins (and it pulls ~40 packages). The DAG runs the drift task with that interpreter (`@task.external_python`); override its path with `EVIDENTLY_PYTHON`. ~1 GB.
```shell
# from the airflow env, so the Python version matches (external_python pickles the task's arguments)
python -m venv .venv-evidently
.venv-evidently/bin/pip install --no-cache-dir "evidently==0.7.*" pandas pyarrow
```

### D.2 Data: one Fakelake config per customer segment

Inside one Fakelake config, columns are independent uniform draws: there is no structure to cluster. So each segment (`premium`, `occasional`, `young_frequent`, `lapsed`) is its own config in `segmentation/fakelake/` with its own value ranges, and a constant `segment` column with the ground truth. It is never used as a feature, only to evaluate the clustering (adjusted Rand index).

To simulate **drift**, pass `--drift 0.3` (CLI) or `{"drift": 0.3}` (DAG conf): `annual_spend` and `orders_per_year` ranges are multiplied by 1.3 in every segment (see D.7).

### D.3 Warehouse layers (`lake/warehouse.duckdb`)

| Table | Built by | Content |
| ----- | -------- | ------- |
| `raw.customers_*` | `warehouse.load_raw` | one table per parquet file, as generated |
| `staging.customers` | `sql/staging_customers.sql` | union of all segments, typed, one row per `customer_id` |
| `mart.customer_features` | `sql/mart_customer_features.sql` | clustering features, rows with a missing feature dropped |
| `mart.customer_clusters` | `train.run_segmentation` | cluster of each customer + algorithm + MLflow run id |
| `mart.cluster_profiles` | `sql/mart_cluster_profiles.sql` | size and average features per cluster |

Data quality checks (`segmentation/quality.py`) run on staging and stop the pipeline on: duplicated ids, rows lost in de-duplication, more than 5% nulls, values out of range.

explore the warehouse:
```shell
python -c "import duckdb; print(duckdb.connect('lake/warehouse.duckdb', read_only=True).sql('SELECT * FROM mart.cluster_profiles'))"
```

### D.4 Auto-clustering (`segmentation/autocluster.py`)

Tries 2 scalers (standard, robust) × {KMeans, Gaussian mixture, Birch} for k = 2…8, plus DBSCAN with 3 `eps` values (48 trials), and keeps the trial with the best **score = silhouette × (1 − noise fraction)**. The penalty prevents DBSCAN from "winning" by labelling hard points as noise. Every trial is logged to MLflow (`trials.json`).

Current result: GMM, robust scaler, k = 4, silhouette 0.62, **ARI 1.0** (the 4 Fakelake segments are recovered exactly).

Lessons learnt while building it:
- `avg_basket = spend / orders` is in the mart but **not** a clustering feature: its heavy tail (900 € in 1 order) split segments artificially (ARI 0.89 with it).
- The silhouette does not know the truth: with overlapping segments it preferred k = 3 (merging `lapsed` and `occasional`). Always check the ARI when ground truth exists.

### D.5 Run

```shell
python -m segmentation.pipeline                 # full run, logs to MLflow (experiment customer_segmentation)
python -m segmentation.pipeline --rows 500 --no-mlflow
python -m segmentation.pipeline --drift 0.3     # simulated drift
```
or with Airflow: DAG `customer_segmentation` (`test_airflow/customer_segmentation.py`), `@daily`, one active run at a time (DuckDB has a single writer):
```shell
airflow dags unpause customer_segmentation
airflow dags trigger customer_segmentation
airflow dags trigger customer_segmentation --conf '{"drift": 0.3}'
```
```
generate_data → load_raw → staging_and_quality → build_features ┬→ train_clustering ┬→ emit_metrics
                                                                └→ detect_drift     ┴→ log_reports
```
`emit_metrics` sends `segmentation.silhouette`, `segmentation.adjusted_rand_index`, `segmentation.drift_share`... to statsd, visible in Prometheus as `airflow_segmentation_*` (per-feature drift: `airflow_segmentation_feature_drift{feature=...}`).

MLflow: `mlflow ui` from the repo root, experiment *customer_segmentation*. Each run has both reports under *Artifacts → reports/*.

### D.6 Reports

| Report | Tool | Where | Content |
| ------ | ---- | ----- | ------- |
| `segmentation_report.html` | Plotly (`segmentation/report.py`) | `lake/reports/` + MLflow | customers in 2D (PCA) by cluster, cluster × true segment counts (what the ARI summarises), cluster profiles, feature distributions per cluster, score of every trial of the search |
| `drift_report.html` | Evidently (`segmentation/drift.py`) | `lake/drift/` + MLflow | distribution of each feature, current vs reference, with its drift score |

Both are standalone HTML files (JS embedded), they open offline.

### D.7 Drift detection and alert

`build_features` exports `mart.customer_features` to `lake/drift/current.parquet`; the first export is also copied to `reference.parquet`, the baseline every later run is compared with. To re-baseline: `rm lake/drift/reference.parquet`.

Per feature, Evidently computes the Wasserstein distance (normed by the reference std) between reference and current: a feature drifts above **0.1**; the dataset drifts when **≥ 50%** of the features drift. Prometheus alert `SegmentationDataDrift` (`monitoring/rules.yml`) fires on `airflow_segmentation_drift_share >= 0.5` and goes to Discord through Alertmanager; `SegmentationQualityLow` fires when the silhouette drops under 0.4.

With `--drift 0.3`: spend 0.30, orders 0.34, age and recency 0 → drift share 0.5, alert fires. The clustering still finds the 4 segments (ARI 1.0): the drift moves all segments together, so it shows in the drift check, not in the clustering metrics.

### D.8 Tests

`tests/segmentation/`: auto-clustering on synthetic blobs, warehouse layers and quality checks on small parquet files, report content, drift detection (skipped without `.venv-evidently`), and an end-to-end run on 400 rows per segment (requires the fakelake binary, `FAKELAKE_BIN` or `./fakelake-*/`). Run in CI by the `segmentation` job.

#### TODO: in mlflow; remove pickle

airflow commands


####  TODO: build agent ai
idea: build a ai agent that is lightweight enough

| Component    | Choice                       |
| ------------ | ---------------------------- |
| Model        | Qwen 2.5 0.5B (Q4)           |
| Runtime      | llama.cpp   / pydentic                 |
| Agent Logic  | Custom Python                |
| Tool Calls   | Function dispatch dictionary |
| Memory       | SQLite                       |
| Vector Store | None initially               |

## Troubleshooting

to reset grafana password enter:
sudo grafana-cli --homepath /usr/share/grafana --config /etc/grafana/grafana.ini admin reset-admin-password 

see : https://github.com/soma-smart/Fakelake

---------------------------------------------------------

install posgtgresql
sudo apt update
sudo apt install postgresql postgresql-contrib
then
sudo service postgresql start
output:  * Starting PostgreSQL 12 database server   

sudo -u postgres psql
CREATE DATABASE airflow;
CREATE USER airflow WITH PASSWORD 'airflow';
GRANT ALL PRIVILEGES ON DATABASE airflow TO airflow;
then exit
\q 

change in airflow config file
[database]
sql_alchemy_conn = postgresql+psycopg2://airflow:airflow@localhost/airflow
ie with
username = airflow
password = airflow
db name = airflow

airflow db migrate

download prometheus

PROM_VERSION="3.12.0"
wget https://github.com/prometheus/prometheus/releases/download/v${PROM_VERSION}/prometheus-${PROM_VERSION}.linux-amd64.tar.gz
wget https://github.com/prometheus/prometheus/releases/download/v${PROM_VERSION}/sha256sums.txt

grep "prometheus-${PROM_VERSION}.linux-amd64.tar.gz" sha256sums.txt | sha256sum -c -
tar xvfz prometheus-${PROM_VERSION}.linux-amd64.tar.gz

run prometheus
./prometheus-${PROM_VERSION}.linux-amd64/prometheus --config.file=./prometheus-${PROM_VERSION}.linux-amd64/prometheus.yml


# prometheus
access the UI: http://localhost:9090
command to enter in the UI:

see the **Useful queries** table in section C.3.1.
grafana
install grafana
```shell
sudo apt install grafana
```
lunch grafana
```shell
sudo grafana-server   --homepath /usr/share/grafana   --config /etc/grafana/grafana.ini
```
reach grafana : http://localhost:3000

user : admin
password = airflow

#### TODO: display logs

workflow: Airflow Workers/Scheduler
          ↓
      Log files
          ↓
       Promtail
          ↓
         Loki
          ↓
       Grafana
