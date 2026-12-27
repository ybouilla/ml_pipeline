# 9. Alerts to Discord

Two independent paths, both sending to the same Discord channel:

```
Option A:  Prometheus (monitoring/rules.yml) ──▶ Alertmanager :9093 ──▶ Discord   "[Alertmanager] ..."
Option B:  Grafana (provisioning/alerting/rules.yml) ──────────────────▶ Discord   "[Grafana] ..."
```

Option B mirrors 3 of the Prometheus rules (scheduler down, task failed, import errors), so with both running these alerts arrive twice, once with each prefix. Stop one of them if you only want one message.

### 9.1 Discord webhook (once)

In Discord: channel settings → Integrations → Webhooks → New Webhook → Copy Webhook URL. Store it outside git:
```shell
mkdir -p monitoring/secrets
echo 'https://discord.com/api/webhooks/...' > monitoring/secrets/discord_webhook
chmod 600 monitoring/secrets/discord_webhook
```
`monitoring/secrets/` is in `.gitignore`. Never commit the URL: anyone with it can post in your channel.

### 9.2 Option A: Alertmanager

Install (already done for 0.34.1):
```shell
AM_VERSION="0.34.1"
wget https://github.com/prometheus/alertmanager/releases/download/v${AM_VERSION}/alertmanager-${AM_VERSION}.linux-amd64.tar.gz
wget -O am_sha256sums.txt https://github.com/prometheus/alertmanager/releases/download/v${AM_VERSION}/sha256sums.txt
grep "alertmanager-${AM_VERSION}.linux-amd64.tar.gz" am_sha256sums.txt | sha256sum -c -
tar xvfz alertmanager-${AM_VERSION}.linux-amd64.tar.gz
```
Run it (terminal #5):
```shell
./alertmanager-0.34.1.linux-amd64/amtool check-config monitoring/alertmanager.yml
./alertmanager-0.34.1.linux-amd64/alertmanager --config.file=monitoring/alertmanager.yml --storage.path=alertmanager_data
```
UI: [http://localhost:9093](http://localhost:9093). Prometheus already sends to it (`alerting:` in `prometheus.yml`); restart Prometheus after changing that file.

Behaviour (`monitoring/alertmanager.yml`):
- alerts are grouped by `alertname` + `dag_id`, re-sent every 4h while firing, and a "resolved" message is sent when they stop
- `severity="info"` alerts (`AirflowDagRunSlow`) are not sent
- if `StatsdExporterDown` fires, `AirflowSchedulerDown` / `AirflowDagFileStale` are muted (same root cause)

Test the Discord delivery without Airflow:
```shell
./alertmanager-0.34.1.linux-amd64/amtool alert add TestAlert severity=warning --annotation=summary="test from amtool" --alertmanager.url=http://localhost:9093
```
Mute an alert while working on something: Alertmanager UI → New Silence (or `amtool silence add alertname=AirflowSchedulerDown --duration=1h --comment=maintenance --alertmanager.url=http://localhost:9093`).

**Video showcase**:

![alerting_demo](./images/alert_manager_data_pipeline.gif)
### 9.3 Option B: Grafana alerting

Files in `monitoring/grafana/provisioning/`:

| File | Role |
| ---- | ---- |
| `datasources/prometheus.yml` | Prometheus datasource with fixed uid `prometheus-airflow` (used by the rules) |
| `alerting/contact_points.yml` | Discord contact point, URL read from `DISCORD_WEBHOOK_URL` |
| `alerting/policies.yml` | sends every Grafana alert to Discord |
| `alerting/rules.yml` | `AirflowSchedulerDown`, `AirflowTaskFailed`, `AirflowDagImportErrors` |

Start Grafana with the provisioning folder and the webhook (replaces the command in [8.4](monitoring.md#84-grafana)):
```shell
sudo DISCORD_WEBHOOK_URL="$(cat monitoring/secrets/discord_webhook)" \
     GF_PATHS_PROVISIONING="$(pwd)/monitoring/grafana/provisioning" \
     grafana-server --homepath /usr/share/grafana --config /etc/grafana/grafana.ini
```
then in Grafana: Alerting → Alert rules (folder *Airflow*) and Alerting → Contact points → discord → **Test**. Provisioned items are read-only in the UI: edit the YAML files and restart Grafana.

### 9.4 Test the alerts end to end

| Alert | How to trigger | Fires after |
| ----- | -------------- | ----------- |
| `AirflowTaskFailed`, `AirflowDagRunFailed` | `airflow dags unpause failing_dag && airflow dags trigger failing_dag` (`airflow/failing_dag.py` always fails) | ~1 min |
| `AirflowSchedulerDown` | stop `airflow scheduler` | ~3 min |
| `StatsdExporterDown` | stop statsd_exporter | ~1-2 min |
| `AirflowDagImportErrors` | add a file with a syntax error to the DAG folder | ~6 min |
| `SegmentationDataDrift` | `airflow dags trigger customer_segmentation --conf '{"drift": 0.3}'` | at the end of the run |
| `SegmentationDataQualityFailed` (Loki) | make a quality check fail, e.g. set `"age": (18, 50)` in `RANGES` of `segmentation/quality.py`, then trigger `customer_segmentation` | ~1-2 min after the failure |

Restore the scheduler/exporter/DAG file afterwards (for the drift, trigger a normal run): a "resolved" message follows.
