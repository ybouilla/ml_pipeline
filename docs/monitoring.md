# 8. Monitoring: statsd, Prometheus, Grafana

Pipeline: `Airflow --(statsd, UDP :8125)--> statsd_exporter --(:9102/metrics)--> Prometheus (:9090) --> Grafana (:3000)`

| File | Role |
| ---- | ---- |
| `monitoring/statsd_mapping.yml` | turns Airflow's dotted metric names into Prometheus metrics with `dag_id` / `task_id` / `state` / `pool` / `feature` labels |
| `monitoring/rules.yml` | Prometheus alerting rules |
| `prometheus-3.12.0.linux-amd64/prometheus.yml` | scrape config (loads `rules.yml`) |
| `grafana_dashboards/` | Grafana dashboards (JSON): pipeline metrics, Airflow logs, Spark cluster processing |

### 8.1 Enable metrics in Airflow

In `$AIRFLOW_HOME/airflow.cfg`:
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

### 8.2 statsd_exporter

statsd_exporter turns Airflow's statsd metrics into Prometheus metrics. Install: get the `linux-amd64` release from [https://github.com/prometheus/statsd_exporter/releases](https://github.com/prometheus/statsd_exporter/releases), then `tar xvfz <name-of-archive>`.

Run it (terminal #2):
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

### 8.3 Prometheus

Install:
```shell
PROM_VERSION="3.12.0"
wget https://github.com/prometheus/prometheus/releases/download/v${PROM_VERSION}/prometheus-${PROM_VERSION}.linux-amd64.tar.gz
wget https://github.com/prometheus/prometheus/releases/download/v${PROM_VERSION}/sha256sums.txt

grep "prometheus-${PROM_VERSION}.linux-amd64.tar.gz" sha256sums.txt | sha256sum -c -
tar xvfz prometheus-${PROM_VERSION}.linux-amd64.tar.gz
```
Run it (terminal #3):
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
| Clustering quality (last run) | `airflow_segmentation_silhouette`, `airflow_segmentation_adjusted_rand_index`, `airflow_segmentation_n_clusters` |
| Data drift (last run) | `airflow_segmentation_drift_share`, `airflow_segmentation_feature_drift` |
| Spark results check (last run, set by `load_cluster_results`) | `airflow_segmentation_insights_customers`, `_clusters`, `_left_out`, `_missing` (0 when every clustered customer outside the noise has exactly one row), `_max_atypicality` |
| Spark job duration (s) | `airflow_task_duration_sum{task_id="process_clusters"}` / `airflow_task_duration_count{task_id="process_clusters"}` |

Airflow 2.9 also emits `ti_finish`, `task_duration` and `operator_successes` without any labels (a total over all DAGs). Filter with `{dag_id!=""}` to avoid counting those twice.

Metrics only show up after Airflow has emitted them once. statsd_exporter keeps them in memory, so restarting it clears them until the next DAG run. For example, `ti_finish{state="failed"}` appears after the first failed task.

### 8.4 Grafana

Install and run (terminal #4):
```shell
sudo apt install grafana
sudo grafana-server --homepath /usr/share/grafana --config /etc/grafana/grafana.ini
```
then reach [http://localhost:3000](http://localhost:3000) (user `admin`, password `airflow`; to reset it, see [Troubleshooting](troubleshooting.md)). To also get the Grafana alerts, start it with the provisioning folder instead (see [9.3](alerts.md#93-option-b-grafana-alerting)).

You should expect from Grafana the following dashboard:

![screenshot_grafana_metrics](images/pipeline_monitoringv2.png)

### 8.5 Alert rules (`monitoring/rules.yml`)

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
| `SegmentationDataDrift` | the last segmentation run had ≥ 50% of its features drifting |
| `SegmentationQualityLow` | the last segmentation run had a silhouette under 0.4 |
| `SegmentationInsightsIncomplete` | the last Spark run lost or duplicated customers (`airflow_segmentation_insights_missing != 0`) |
| `SparkJobSlow` | a `process_clusters` run took over 10 min in the last hour (usually a few seconds) |

A failed Spark job is caught by `AirflowTaskFailed` (`task_id="process_clusters"`). Dashboard `grafana_dashboards/spark_cluster_processing.json` (folder *Airflow* with Docker compose): results check, durations and outcomes of the 4 Spark tasks, Spark log lines per level.

Check the rules: `./prometheus-3.12.0.linux-amd64/promtool check rules monitoring/rules.yml`. Alerts are visible on [/alerts](http://localhost:9090/alerts).
