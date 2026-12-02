# 12. Tests and CI

`.github/workflows/build_test.yml` runs on pushes to `dev`/`master` and on PRs to `master`, with four jobs:

| Job | What it checks |
| --- | -------------- |
| `segmentation` | downloads Fakelake, builds the Evidently and Spark venvs, then `pytest tests/segmentation`: auto-clustering on synthetic blobs, warehouse layers and quality checks on small parquet files, report content, drift detection, per-cluster processing, an end-to-end run on 400 rows per segment, model quality on full-size data (floors, stability, invariance), and the sensitive data inventory against the real outputs |
| `monitoring` | `promtool check config` (+ rules), `promtool test rules monitoring/tests/rules_test.yml` (alert unit tests), `amtool check-config`, statsd mapping `--check-config`, then `pytest tests/monitoring`: YAML/JSON validity, no Discord webhook committed, Grafana rules reference the provisioned datasource, and a live statsd_exporter test that checks Airflow metrics get the right labels |
| `dags` | installs Airflow 2.9.3 (+ OpenLineage provider) with its constraints, then `pytest tests/dags`: no import errors, DAG structure and schedules, task callables (`failing_dag` must fail, without retries), the lineage of each task |
| `docker` | `docker compose config`, builds every image, starts the stack, checks each service's health endpoint, that Loki loaded its alert rules, that the DAGs import inside the Airflow image, and that a task's lineage reaches Marquez with the column classes |

Run locally (from the repo root, in the airflow env, with `pip install pytest`):
```shell
./prometheus-3.12.0.linux-amd64/promtool test rules monitoring/tests/rules_test.yml
pytest            # tests/segmentation + tests/dags + tests/monitoring
```
- the end-to-end and model quality tests need the fakelake binary (`FAKELAKE_BIN` or `./fakelake-*/`), the drift tests need `.venv-evidently`, the Spark test needs `.venv-spark` and Java, the Databricks tests need `databricks-sdk` (a real run only with `DATABRICKS_TESTS=1`), and the statsd test uses `./statsd_exporter-*/`; each is skipped if missing
- the DAG tests use a temporary `AIRFLOW_HOME` and SQLite, so they never touch `~/airflow` or Postgres
