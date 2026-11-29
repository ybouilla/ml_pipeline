# ML Pipelines
![mlflow](https://img.shields.io/badge/mlflow-%23d9ead3.svg?style=for-the-badge&logo=numpy&logoColor=blue)
![Apache Airflow](https://img.shields.io/badge/Apache%20Airflow-017CEE?style=for-the-badge&logo=Apache%20Airflow&logoColor=white)
![Duckdb](https://img.shields.io/badge/duckdb-%23FFF000.svg?style=for-the-badge&logo=duckdb&logoColor=black)
![Prometheus](https://img.shields.io/badge/Prometheus-E6522C?style=for-the-badge&logo=Prometheus&logoColor=white)
![Grafana](https://img.shields.io/badge/grafana-%23F46800.svg?style=for-the-badge&logo=grafana&logoColor=white)
![Docker](https://img.shields.io/badge/docker-%230db7ed.svg?style=for-the-badge&logo=docker&logoColor=white)
![Pytest](https://img.shields.io/badge/pytest-%23ffffff.svg?style=for-the-badge&logo=pytest&logoColor=2f9fe3)
![Static Badge](https://img.shields.io/badge/under_progress-blue)
*Project still ongoing ...*

An end-to-end ML pipeline on synthetic customer data: data generation (Fakelake), a DuckDB warehouse, automatic customer clustering tracked in MLflow, per-cluster processing with Spark, drift detection with Evidently, orchestrated by Airflow and monitored with statsd, Prometheus, Grafana and Discord alerts.

```
Fakelake (YAML → parquet)  →  DuckDB warehouse  →  auto-clustering  →  DuckDB mart.customer_clusters
segmentation/fakelake/*.yaml   raw → staging → mart  │     ↓ MLflow (params, metrics, all trials, model, Plotly report)
                                                     │     ↓ statsd → Prometheus → Grafana / Alertmanager → Discord
                                                     │     ↓ per-cluster processing (Spark, own venv) → DuckDB mart.customer_insights
                                                     └→ drift check (Evidently, own venv) vs reference snapshot
```

![Animated walkthrough of the pipeline](docs/images/pipeline_walkthrough.gif)

**Documentation: [https://ybouilla.github.io/ml_pipeline/](https://ybouilla.github.io/ml_pipeline/)** (sources in [`docs/`](docs/), built with MkDocs).

## Quick start

```shell
python -m segmentation.pipeline --no-mlflow --no-spark   # one run, from the command line
docker compose up -d --build                            # or the whole stack (Airflow, MLflow, monitoring, Marquez)
pytest                                                  # tests
```
Install details: [https://ybouilla.github.io/ml_pipeline/install/](https://ybouilla.github.io/ml_pipeline/install/)

## Contents

- [Data: Fakelake customer segments](https://ybouilla.github.io/ml_pipeline/data/)
- [Warehouse (DuckDB)](https://ybouilla.github.io/ml_pipeline/warehouse/)
- [Auto-clustering](https://ybouilla.github.io/ml_pipeline/clustering/)
- [Install](https://ybouilla.github.io/ml_pipeline/install/)
- [Run the pipeline](https://ybouilla.github.io/ml_pipeline/run/)
- [Reports and MLflow](https://ybouilla.github.io/ml_pipeline/reports-mlflow/)
- [Drift detection](https://ybouilla.github.io/ml_pipeline/drift/)
- [Monitoring: statsd, Prometheus, Grafana](https://ybouilla.github.io/ml_pipeline/monitoring/)
- [Alerts to Discord](https://ybouilla.github.io/ml_pipeline/alerts/)
- [Logging](https://ybouilla.github.io/ml_pipeline/logging/)
- [Sensitive data and lineage](https://ybouilla.github.io/ml_pipeline/governance/)
- [Tests and CI](https://ybouilla.github.io/ml_pipeline/tests-ci/)
- [Troubleshooting](https://ybouilla.github.io/ml_pipeline/troubleshooting/)
