# ML Pipelines

**A realistic ML pipeline to break on purpose, to see how well AI agents diagnose it.**

![mlflow](https://img.shields.io/badge/mlflow-%23d9ead3.svg?style=for-the-badge&logo=numpy&logoColor=blue)
![Apache Airflow](https://img.shields.io/badge/Apache%20Airflow-017CEE?style=for-the-badge&logo=Apache%20Airflow&logoColor=white)
![Duckdb](https://img.shields.io/badge/duckdb-%23FFF000.svg?style=for-the-badge&logo=duckdb&logoColor=black)
![Prometheus](https://img.shields.io/badge/Prometheus-E6522C?style=for-the-badge&logo=Prometheus&logoColor=white)
![Grafana](https://img.shields.io/badge/grafana-%23F46800.svg?style=for-the-badge&logo=grafana&logoColor=white)
![Docker](https://img.shields.io/badge/docker-%230db7ed.svg?style=for-the-badge&logo=docker&logoColor=white)
![Pytest](https://img.shields.io/badge/pytest-%23ffffff.svg?style=for-the-badge&logo=pytest&logoColor=2f9fe3)
[![Evaluated with Evidently](https://shields.io)](https://github.com/evidentlyai/evidently)
[![Great Expectations](https://shields.io)](https://greatexpectations.io/)
![Static Badge](https://img.shields.io/badge/under_progress-blue)


Plug in an agent, inject a fault, and see whether it notices the problem, finds the root cause and proposes the right fix.

The environment is an end-to-end ML pipeline on synthetic customer data, so the correct answer is always known: data generation (Fakelake), a DuckDB warehouse, freshness and volume checks with Great Expectations, automatic customer clustering tracked in MLflow, per-cluster processing with Spark, and drift detection with Evidently. Airflow orchestrates it; statsd, Prometheus, Grafana and Discord alerts monitor it.

## Testing agents

Inject a fault, with Airflow running (add `--docker` for the docker compose stack):

```shell
python -m segmentation.faults list               # the faults
python -m segmentation.faults baseline           # 3 clean runs, needed by the volume faults
python -m segmentation.faults trigger stale      # one fault
python -m segmentation.faults random             # blind test: a fault (or none) it does not name
python -m segmentation.faults reveal             # ... and the answer
```

| Fault | Parameters of the DAG run | What happens |
| ----- | ------------------------- | ------------ |
| `stale`: old data | `{"age_hours": 30}` | the freshness check fails, the run stops before the features |
| `partial`: half of the rows | `{"keep_fraction": 0.5}` | the volume check fails (total and every segment) |
| `segment`: one segment collapses | `{"keep_fraction": 0.4, "partial_segment": "premium"}` | the total looks normal, only the per-segment check fails |
| `drift`: data drift | `{"drift": 0.3}` | the run succeeds, the drift alert fires |
| `missing_column`: a column disappears | `{"drop_column": "age"}` | staging fails with a DuckDB Binder Error |
| `missing_column_segment`: only in one file | `{"drop_column": "age", "partial_segment": "premium"}` | no error on the schema: the null check fails (age 23% null) |
| `wrong_type`: numbers sent as text | `{"text_column": "annual_spend"}` | staging fails to convert `'2122,46'` to a number |
| `duplicates`: records sent twice | `{"duplicate_fraction": 0.05}` | the quality check reports ~680 exact copies dropped |
| `untracked_copy`: data outside the inventory | `{"lineage_fault": "untracked_copy"}` | every step succeeds; the lineage audit, last, finds an undeclared table full of emails |
| `email_in_export`: a leak under another name | `{"lineage_fault": "email_in_export"}` | the export to Spark (and Databricks) carries emails as `contact`; only the audit sees it |
| `crash`: a task fails | (the `failing_dag` DAG) | a plain error in the task log |

The two volume faults need 3 clean runs first, to build the baseline (see [Data quality](https://ybouilla.github.io/ml_pipeline/data_quality/)).

What an agent can inspect: Airflow task states and logs (Loki), Prometheus metrics and alerts, MLflow runs and model versions, Great Expectations and Evidently reports, the DuckDB tables, and data lineage (Marquez).

**Status:** the pipeline, its monitoring and the faults above are available. Planned: a set of tools for the agent, and automatic scoring against the answers.

## The pipeline

```
Fakelake (YAML → parquet)  →  DuckDB warehouse  →  auto-clustering  →  DuckDB mart.customer_clusters
segmentation/fakelake/*.yaml   raw → staging → mart  │     ↓ MLflow (params, metrics, all trials, model, Plotly report)
                                                     │     ↓ statsd → Prometheus → Grafana / Alertmanager → Discord
                                                     │     ↓ per-cluster processing (Spark, own venv) → DuckDB mart.customer_insights
                                                     └→ drift check (Evidently, own venv) vs reference snapshot
```

![Animated walkthrough of the pipeline](docs/images/pipeline_walkthrough.gif)

**Documentation:** [**https://ybouilla.github.io/ml_pipeline/**](https://ybouilla.github.io/ml_pipeline/) (sources in [`docs/`](docs/), built with MkDocs).

## Quick start

```shell
python -m segmentation.pipeline --no-mlflow --no-spark   # one run, from the command line
docker compose up -d --build                            # or the whole stack (Airflow, MLflow, monitoring, Marquez)
pytest                                                  # tests
```

Install details: [https://ybouilla.github.io/ml_pipeline/install/](https://ybouilla.github.io/ml_pipeline/install/)

## Contents

* [Data: Fakelake customer segments](https://ybouilla.github.io/ml_pipeline/data/)
* [Warehouse (DuckDB)](https://ybouilla.github.io/ml_pipeline/warehouse/)
* [Auto-clustering](https://ybouilla.github.io/ml_pipeline/clustering/)
* [Install](https://ybouilla.github.io/ml_pipeline/install/)
* [Run the pipeline](https://ybouilla.github.io/ml_pipeline/run/)
* [Reports and MLflow](https://ybouilla.github.io/ml_pipeline/reports-mlflow/)
* [Data quality: freshness and volume](https://ybouilla.github.io/ml_pipeline/data_quality/)
* [Drift detection](https://ybouilla.github.io/ml_pipeline/drift/)
* [Monitoring: statsd, Prometheus, Grafana](https://ybouilla.github.io/ml_pipeline/monitoring/)
* [Alerts to Discord](https://ybouilla.github.io/ml_pipeline/alerts/)
* [Logging](https://ybouilla.github.io/ml_pipeline/logging/)
* [Sensitive data and lineage](https://ybouilla.github.io/ml_pipeline/governance/)
* [Tests and CI](https://ybouilla.github.io/ml_pipeline/tests-ci/)
* [Troubleshooting](https://ybouilla.github.io/ml_pipeline/troubleshooting/)

