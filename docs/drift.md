# 7. Drift detection

`build_features` exports `mart.customer_features` to `lake/drift/current.parquet`, compared with the **reference** `drift_reference/customer_features.parquet`. The reference is a file chosen on purpose and versioned with [DVC](https://dvc.org): git keeps a small pointer (`customer_features.parquet.dvc`, with the file's md5), the data lives in the DVC remote. A run never creates or replaces it, so deleting `lake/` cannot turn a drifted run into the baseline. When the file is missing, `detect_drift` fails with `drift reference not found`.

The current reference is a clean run (`drift = 0`, 13,705 customers).

| What | Command |
| ---- | ------- |
| get the reference (after a clone, or before `docker compose build`) | `dvc pull` |
| see it (rows, md5, feature means) | `python -m segmentation.reference show` |
| make the last run's snapshot the new reference (runs `dvc add`) | `python -m segmentation.reference promote` |
| ... or another snapshot | `python -m segmentation.reference promote --from path/to/features.parquet` |
| then version it | `git add drift_reference/customer_features.parquet.dvc && git commit -m "drift reference: <why>"`, `git tag reference-2026-11`, `dvc push` |
| compare with an older reference | `git checkout reference-2026-11 -- drift_reference/customer_features.parquet.dvc && dvc checkout`, run the DAG, then `git checkout HEAD -- drift_reference/ && dvc checkout` |

Only promote a run you trust: from then on, every run is compared with it. `DRIFT_REFERENCE` points to another file without touching the versioned one. `tests/segmentation/test_reference.py` checks that the reference file matches the md5 in its `.dvc` pointer (a file replaced by hand, without `dvc add`, fails).

Per feature, Evidently computes the Wasserstein distance (normed by the reference std) between reference and current: a feature drifts above **0.1**; the dataset drifts when **≥ 50%** of the features drift. Prometheus alert `SegmentationDataDrift` (`monitoring/rules.yml`) fires on `airflow_segmentation_drift_share >= 0.5` and goes to Discord through Alertmanager; `SegmentationQualityLow` fires when the silhouette drops under 0.4.

With `--drift 0.3`: spend 0.30, orders 0.34, age and recency 0 → drift share 0.5, alert fires. The clustering still finds the 4 segments (ARI 1.0): the drift moves all segments together, so it shows in the drift check, not in the clustering metrics.


## Production model lifecyvle. Corrective actions: how one should act in case of detected data drift (human control necessary)

1. Data drift scenario: the champion serves, drift arrives, the challenger is trained, both are compared, the challenger is promoted, and then the rollback puts version 1 back.
2. No-drift scenario: the real run of 18 Nov, where the champion was kept, followed by the manual promotion and the rollback. Since no data drift was detected, the champion model remained in production while a new challenger was trained. The challenger was then manually promoted, followed by a rollback to the previous model version.

Below, this animation explains how model is replaced using model registry (MLflow), using **promotion** and **rollback**. 

![prod_model_lifecycle](images/champion_rollback.gif)
