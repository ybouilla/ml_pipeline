import hashlib
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
from sklearn.metrics import adjusted_rand_score

from segmentation import warehouse
from segmentation.autocluster import auto_cluster
from segmentation.config import FEATURES, default_mlflow_uri, mlflow_artifact_root
from segmentation.report import build_report

EXPERIMENT = "customer_segmentation"


def data_fingerprint(df: pd.DataFrame) -> str:
    """Short hash of the training data, logged to MLflow to know what a model was trained on."""
    return hashlib.sha256(pd.util.hash_pandas_object(df, index=False).values.tobytes()).hexdigest()[:16]


TRAINING_QUERY = ("SELECT f.*, s.segment FROM mart.customer_features f "
                  "JOIN staging.customers s USING (customer_id) ORDER BY customer_id")


def run_segmentation(con, *, log_to_mlflow: bool = True, mlflow_uri: str | None = None,
                     report_path: Path | None = None, **search_kwargs) -> dict:
    """Cluster mart.customer_features, write mart.customer_clusters and
    mart.cluster_profiles, log the search and the Plotly report to MLflow
    (and to report_path if given). Returns the metrics."""
    data = con.execute(TRAINING_QUERY).df()
    result, out = train_model(data, log_to_mlflow=log_to_mlflow, mlflow_uri=mlflow_uri,
                              report_path=report_path, **search_kwargs)
    predictions = pd.DataFrame({
        "customer_id": data["customer_id"],
        "cluster": result.labels,
        "algorithm": result.best.algorithm,
        "mlflow_run_id": out["mlflow_run_id"],
        # not registered: the CLI run trains without the registry
        "model_version": pd.array([None] * len(data), dtype="Int64"),
        "scored_at": datetime.now(timezone.utc),
    })
    warehouse.write_table(con, "mart.customer_clusters", predictions)
    warehouse.run_sql_file(con, "mart_cluster_profiles.sql")
    return out


def train_model(data: pd.DataFrame, *, log_to_mlflow: bool = True, mlflow_uri: str | None = None,
                report_path: Path | None = None, **search_kwargs):
    """Model search on `data` (FEATURES + segment), logged to MLflow with its report.
    Returns (SearchResult, metrics dict with algorithm, scaler and mlflow_run_id).
    Writes nothing to DuckDB: the retrain DAG uses it while the daily DAG holds the lock."""
    X = data[FEATURES].to_numpy()
    result = auto_cluster(X, **search_kwargs)
    best = result.best

    metrics = {
        "n_customers": len(data),
        "n_clusters": best.n_clusters,
        "noise_fraction": best.noise_fraction,
        "score": best.score,
        "silhouette": best.silhouette,
        "davies_bouldin": best.davies_bouldin,
        "calinski_harabasz": best.calinski_harabasz,
        # agreement with the true Fakelake segments (1 = perfect, ~0 = random)
        "adjusted_rand_index": adjusted_rand_score(data["segment"], result.labels),
        "n_trials": len(result.trials),
    }
    # plain Python numbers (not numpy): the dict goes to Airflow XCom as JSON
    metrics = {k: v if v is None or isinstance(v, int) else float(v) for k, v in metrics.items()}

    report_html = build_report(data, result.labels, result.model.named_steps["scaler"].transform(X),
                               result.trials_frame(), {**metrics, "algorithm": best.algorithm,
                                                       "scaler": best.scaler})
    if report_path is not None:
        report_path.parent.mkdir(parents=True, exist_ok=True)
        report_path.write_text(report_html)

    run_id = model_uri = None
    if log_to_mlflow:
        run_id, model_uri = _log_to_mlflow(result, metrics, data, report_html, mlflow_uri or default_mlflow_uri())
    return result, {**metrics, "algorithm": best.algorithm, "scaler": best.scaler,
                    "mlflow_run_id": run_id, "model_uri": model_uri}


def ensure_experiment(uri: str, name: str = EXPERIMENT) -> None:
    """Create the MLflow experiment if needed and make it the active one."""
    import mlflow

    mlflow.set_tracking_uri(uri)
    if mlflow.get_experiment_by_name(name) is None:
        if uri.startswith(("http://", "https://")):
            # tracking server (docker compose): it stores the artifacts itself
            mlflow.create_experiment(name)
        else:
            # explicit artifact location: the default (./mlruns) depends on the current
            # directory, which is a temporary folder for Airflow tasks
            mlflow.create_experiment(name, artifact_location=mlflow_artifact_root().as_uri())
    mlflow.set_experiment(name)


def log_drift_to_mlflow(run_id: str, drift: dict, uri: str | None = None) -> None:
    """Add the drift metrics (drift.compute_drift output) and the Evidently
    report to an existing run."""
    import mlflow

    mlflow.set_tracking_uri(uri or default_mlflow_uri())
    with mlflow.start_run(run_id=run_id):
        mlflow.log_metrics({"drift_share": drift["drift_share"],
                            **{f"drift.{col}": v for col, v in drift["columns"].items()}})
        mlflow.log_artifact(drift["html_path"], artifact_path="reports")


def log_report_to_mlflow(run_id: str, path: Path, uri: str | None = None) -> None:
    """Add an HTML report to an existing run."""
    import mlflow

    mlflow.set_tracking_uri(uri or default_mlflow_uri())
    with mlflow.start_run(run_id=run_id):
        mlflow.log_artifact(str(path), artifact_path="reports")


def _log_to_mlflow(result, metrics, data, report_html, uri) -> str:
    import mlflow  # imported lazily: not needed when MLflow logging is off (tests, CI)
    import mlflow.sklearn

    ensure_experiment(uri)
    with mlflow.start_run(tags={"run_type": "training"}) as run:
        best = result.best
        mlflow.log_params({"algorithm": best.algorithm, "scaler": best.scaler,
                           **{f"model.{k}": v for k, v in best.params.items()},
                           "features": ",".join(FEATURES),
                           "data_fingerprint": data_fingerprint(data[["customer_id", *FEATURES]])})
        mlflow.log_metrics(metrics)
        mlflow.log_table(result.trials_frame(), artifact_file="trials.json")
        mlflow.log_text(report_html, "reports/segmentation_report.html")
        # MLflow 3 stores the model as its own entity (models:/m-...), not under runs:/<id>/model
        info = mlflow.sklearn.log_model(result.model, name="model")
        mlflow.set_tag("model_uri", info.model_uri)
        return run.info.run_id, info.model_uri
