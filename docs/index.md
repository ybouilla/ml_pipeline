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

# Below an illustration of the whole pipeline:

![Animated walkthrough of the pipeline: data generation, DuckDB warehouse, auto-clustering, drift check, per-cluster Spark processing and monitoring](images/pipeline_walkthrough.gif)

---
