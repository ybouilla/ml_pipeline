# 10. Logging

### 10.1 Where Airflow writes its logs

| Where | What | How |
| ----- | ---- | --- |
| Airflow UI ([8080](http://localhost:8080)) | log of each task attempt | DAG → Grid → click a task → **Logs** |
| `$AIRFLOW_HOME/logs/dag_id=<d>/run_id=<r>/task_id=<t>/attempt=<n>.log` | task logs, one file per attempt | `tail -F $AIRFLOW_HOME/logs/dag_id=*/run_id=*/task_id=*/attempt=*.log` |
| `$AIRFLOW_HOME/logs/scheduler/<date>/<dag file>.log`, `logs/dag_processor_manager/` | DAG file parsing (import errors) | |
| terminal / `docker compose logs -f airflow-scheduler` | scheduler process output | |

### 10.2 Logs in Grafana: Alloy → Loki

In a nutshell, **Alloy** is the collector, **Loki** is the logging database.
```
Airflow log files ──▶ Grafana Alloy :12345 ──▶ Loki :3100 ──▶ Grafana (Explore, "Airflow logs" dashboard)
                     (labels from the path)        └──▶ LogQL alert rules ──▶ Alertmanager ──▶ Discord
```

| File | Role |
| ---- | ---- |
| `monitoring/alloy/config.alloy` | which files to read, labels, Airflow line parsing |
| `monitoring/loki/loki.yml` | Loki single binary, filesystem storage, 30-day retention, ruler → Alertmanager |
| `monitoring/loki/rules/fake/airflow_logs.yml` | LogQL alert rules (`fake` = Loki's tenant when auth is disabled) |
| `monitoring/grafana/provisioning/datasources/loki.yml` | Loki datasource (uid `loki-airflow`) |
| `grafana_dashboards/airflow_logs.json` | dashboard: ERROR/WARNING lines per task, data quality failures, searchable task logs, DAG parsing errors |
| `grafana_dashboards/spark_cluster_processing.json` | dashboard: Spark results check and task durations (Prometheus), Spark log lines per level (Loki) |

What Alloy does with each line:
- labels: `job` (`airflow-tasks` / `airflow-dag-processing`), `dag_id`, `task_id`, `level` (`INFO`, `WARNING`, `ERROR`), `dag_file` for parsing logs
- `spark_level` (`INFO`, `WARN`, `ERROR`...) on Spark's lines only: Spark logs through Airflow's subprocess output, so all its lines have `level="INFO"` (`[...] {process_utils.py:191} INFO - 26/11/10 23:10:09 WARN Utils: ...`)
- `run_id` and `attempt` are **structured metadata**, not labels: they change at every run, and one label value per run would create one Loki stream per run
- a traceback is kept in the same entry as the `ERROR` line that logged it (multiline stage)
- the timestamp is the one written by Airflow, not the reading time. Lines older than 30 days (the retention) are rejected by Loki: expect `timestamp too old` errors in Loki's output on the first start, when Alloy reads old files

Example queries (Grafana → Explore → *Loki (airflow logs)*):

| What | LogQL |
| ---- | ----- |
| errors of the segmentation DAG | `{job="airflow-tasks", dag_id="customer_segmentation", level="ERROR"}` |
| one run | `{job="airflow-tasks", dag_id="customer_segmentation"} \| run_id="scheduled__2026-10-24T00:00:00+00:00"` |
| search a text | `{job="airflow-tasks"} \|= "DataQualityError"` |
| ERROR lines per task over time | `sum by (dag_id, task_id) (count_over_time({job="airflow-tasks", level="ERROR"}[1h]))` |
| DAG import problems | `{job="airflow-dag-processing", level=~"ERROR\|WARNING"}` |
| Spark warnings and errors | `{job="airflow-tasks", task_id="process_clusters", spark_level=~"WARN\|ERROR"}` |

**Log alerts** (Loki ruler, sent to the same Alertmanager as Prometheus' alerts):

| Alert | Fires when |
| ----- | ---------- |
| `SegmentationDataQualityFailed` | a task logged a `DataQualityError` (`segmentation/quality.py`) in the last 15 min |
| `SparkErrorLogs` | Spark logged `ERROR` or `FATAL` lines in the last 15 min (`spark_level`), also when the task succeeded |
| `AirflowTaskErrorLogs` | a task logged `ERROR` lines in the last 15 min (severity `info`: Alertmanager UI only, not Discord, since `AirflowTaskFailed` already covers failures) |

### 10.3 Run Loki and Alloy locally

Install (Linux binaries, checksums verified):
```shell
for x in "loki 3.7.8" "alloy 1.20.1"; do set -- $x
  mkdir -p $1-$2 && (cd $1-$2 \
    && wget -q https://github.com/grafana/$1/releases/download/v$2/$1-linux-amd64.zip \
    && wget -q https://github.com/grafana/$1/releases/download/v$2/SHA256SUMS \
    && grep " $1-linux-amd64.zip\$" SHA256SUMS | sha256sum -c - \
    && unzip -q $1-linux-amd64.zip && rm $1-linux-amd64.zip)
done
```
(~730 MB unzipped, Alloy alone ~570 MB.)

Run Loki (terminal #6), then Alloy (terminal #7):
```shell
LOKI_DATA_DIR=./loki_data LOKI_RULES_DIR=monitoring/loki/rules ALERTMANAGER_URL=http://localhost:9093 \
  ./loki-3.7.8/loki-linux-amd64 -config.file=monitoring/loki/loki.yml -config.expand-env=true
```
```shell
AIRFLOW_LOGS=$AIRFLOW_HOME/logs ./alloy-1.20.1/alloy-linux-amd64 run monitoring/alloy/config.alloy --storage.path=alloy_data
```
Check: Loki [http://localhost:3100/ready](http://localhost:3100/ready), loaded alert rules [/prometheus/api/v1/rules](http://localhost:3100/prometheus/api/v1/rules); Alloy UI (pipeline graph, files being read) [http://localhost:12345](http://localhost:12345). Validate the configs:
```shell
./loki-3.7.8/loki-linux-amd64 -config.file=monitoring/loki/loki.yml -config.expand-env=true -verify-config
./alloy-1.20.1/alloy-linux-amd64 fmt monitoring/alloy/config.alloy > /dev/null
```
Restart Grafana with the provisioning folder (see [9.3](alerts.md#93-option-b-grafana-alerting)) to get the Loki datasource; import `grafana_dashboards/airflow_logs.json` and `grafana_dashboards/spark_cluster_processing.json` (Dashboards → New → Import). With Docker compose, both are provisioned automatically.
