# 6. Reports and MLflow

### 6.1 Reports

| Report | Tool | Where | Content |
| ------ | ---- | ----- | ------- |
| `segmentation_report.html` | Plotly (`segmentation/report.py`) | `lake/reports/` + MLflow | customers in 2D (PCA) by cluster, cluster × true segment counts (what the ARI summarises), cluster profiles, feature distributions per cluster, score of every trial of the search |
| `cluster_insights_report.html` | Plotly (`segmentation/report.py`) | `lake/reports/` + MLflow | results of the Spark job: annual spend by percentile inside each cluster, atypicality per cluster, the 5 most atypical customers of each cluster |
| `drift_report.html` | Evidently (`segmentation/drift.py`) | `lake/drift/` + MLflow | distribution of each feature, current vs reference, with its drift score |

All are standalone HTML files (JS embedded), they open offline. The files in `lake/` are overwritten by each run; MLflow keeps them for every run. From WSL, open one in the Windows browser with:
```shell
explorer.exe "$(wslpath -w lake/reports/segmentation_report.html)"
```

![evidently](images/evidently_interface.gif)

Machine learning Monitoring is mainly done using wasserstein distance between previous and current distribution.

### 6.2 MLflow

The pipeline logs to `mlflow.db` (SQLite) at the repo root, artifacts in `mlruns/`. Start the UI from the repo root:
```shell
mlflow ui --backend-store-uri sqlite:///mlflow.db
```
then [http://localhost:5000](http://localhost:5000), experiment *customer_segmentation*: params, metrics, all trials, the model, and both reports under *Artifacts → reports/*.

Clean the experiments:
```shell
pkill -f mlflow
rm -rf ./mlruns ./mlflow.db
```
`test_mlflow.py` is a standalone MLflow example script (it trains and registers a model when run, so it is not collected by pytest).

### 6.3 Model registry: retraining, promotion and rollback

The daily DAG does not train: it scores customers with the **champion**, a version of the registered MLflow model `customer_segmentation` (`segmentation/registry.py`). Models are trained by a second DAG and rolled back by a third.

| DAG | Schedule | What it does |
| --- | -------- | ------------ |
| `customer_segmentation` | `@daily` | `score_clusters` assigns clusters with the champion and logs a *scoring* run (champion's silhouette, ARI... on today's data). The first run, with no champion yet, trains one and promotes it |
| `retrain_segmentation` | every 3 days | `train_challenger` (48-trial search on the last snapshot, `lake/drift/current.parquet`, registered as a new version) → `compare_models` (challenger and champion on the same data) → `should_promote` → `promote_challenger` |
| `rollback_segmentation` | manual | moves `champion` back to `previous`, or to the version given in `--conf '{"version": N}'` |

- **Aliases**: `champion` is in production, `previous` is the champion before the last change. Promotion and rollback only move aliases: nothing is deleted or retrained, and a second rollback undoes the first.
- **Promotion rule** (`registry.decide`): the challenger must score above the quality floor (silhouette ≥ 0.4, as the `SegmentationQualityLow` alert) and beat the champion's score, silhouette × (1 − noise), by more than 0.01 on the same data. The decision, its reason and both models' metrics are logged to the challenger's MLflow run (tags `promotion_decision`, `promotion_reason`). On unchanged data, the challenger finds the same clusters and the champion stays.
- **Cluster numbers stay stable**: a new version numbers its clusters like the champion's, matched by closest centers (one-to-one, in units of each feature's standard deviation). Cluster 2 stays the same group of customers across retrains and rollbacks; a cluster with no counterpart gets a new number. Centers and mapping are in each training run (`registry/centers.json`).
- **DBSCAN** has no `predict`: as champion, it assigns new customers to the closest cluster center.
- `retrain_segmentation` reads parquet, never DuckDB, so it can run while the daily DAG holds the warehouse.
- `mart.customer_clusters` records which version scored each row (`model_version`); Prometheus gets `airflow_segmentation_model_version` (daily), `airflow_segmentation_model_champion_version`, `airflow_segmentation_model_promotions` and `airflow_segmentation_model_rollbacks`.

```shell
airflow dags trigger retrain_segmentation                              # retrain now
airflow dags trigger rollback_segmentation                             # back to `previous`
airflow dags trigger rollback_segmentation --conf '{"version": 2}'     # to version 2
python -m segmentation.registry status                                 # same without Airflow
python -m segmentation.registry promote 3
python -m segmentation.registry rollback
```
In the MLflow UI: *Models → customer_segmentation* lists the versions, their aliases and promotion tags.

The CLI run (`python -m segmentation.pipeline`) still trains directly, without the registry (`model_version` empty).
