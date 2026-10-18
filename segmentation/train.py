import hashlib
from datetime import datetime, timezone

import pandas as pd
from sklearn.metrics import adjusted_rand_score

from segmentation import warehouse
from segmentation.autocluster import auto_cluster
from segmentation.config import FEATURES, REPO_ROOT, default_mlflow_uri

EXPERIMENT = "customer_segmentation"


def data_fingerprint(df: pd.DataFrame) -> str:
    """Short hash of the training data, logged to MLflow to know what a model was trained on."""
    return hashlib.sha256(pd.util.hash_pandas_object(df, index=False).values.tobytes()).hexdigest()[:16]


def run_segmentation(con, *, log_to_mlflow: bool = True, mlflow_uri: str | None = None,
                     **search_kwargs) -> dict:
    """Cluster mart.customer_features, write mart.customer_clusters and
    mart.cluster_profiles, log the search to MLflow. Returns the metrics."""
    data = con.execute(
        "SELECT f.*, s.segment FROM mart.customer_features f "
        "JOIN staging.customers s USING (customer_id) ORDER BY customer_id"
    ).df()
    result = auto_cluster(data[FEATURES].to_numpy(), **search_kwargs)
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

    run_id = None
    if log_to_mlflow:
        run_id = _log_to_mlflow(result, metrics, data, mlflow_uri or default_mlflow_uri())

    predictions = pd.DataFrame({
        "customer_id": data["customer_id"],
        "cluster": result.labels,
        "algorithm": best.algorithm,
        "mlflow_run_id": run_id,
        "scored_at": datetime.now(timezone.utc),
    })
    warehouse.write_table(con, "mart.customer_clusters", predictions)
    warehouse.run_sql_file(con, "mart_cluster_profiles.sql")
    return {**metrics, "algorithm": best.algorithm, "scaler": best.scaler, "mlflow_run_id": run_id}


def _log_to_mlflow(result, metrics, data, uri) -> str:
    import mlflow  # imported lazily: not needed when MLflow logging is off (tests, CI)
    import mlflow.sklearn

    mlflow.set_tracking_uri(uri)
    if mlflow.get_experiment_by_name(EXPERIMENT) is None:
        # explicit artifact location: the default (./mlruns) depends on the current
        # directory, which is a temporary folder for Airflow tasks
        mlflow.create_experiment(EXPERIMENT, artifact_location=(REPO_ROOT / "mlruns").as_uri())
    mlflow.set_experiment(EXPERIMENT)
    with mlflow.start_run() as run:
        best = result.best
        mlflow.log_params({"algorithm": best.algorithm, "scaler": best.scaler,
                           **{f"model.{k}": v for k, v in best.params.items()},
                           "features": ",".join(FEATURES),
                           "data_fingerprint": data_fingerprint(data[["customer_id", *FEATURES]])})
        mlflow.log_metrics(metrics)
        mlflow.log_table(result.trials_frame(), artifact_file="trials.json")
        mlflow.sklearn.log_model(result.model, name="model")
        return run.info.run_id
