"""MLflow model registry: champion, challenger, promotion and rollback.

The registered model `customer_segmentation` has numbered versions (one per retrain)
and two aliases:
  champion   the version the daily DAG scores customers with
  previous   the champion before the last promotion or rollback (rollback target)

Cluster numbers: each model numbers its clusters its own way. When a version is
registered, its clusters are matched to the champion's by closest centers
(Hungarian assignment on standardised feature units), so cluster 2 stays the same
group of customers across retrains and rollbacks. A cluster with no counterpart
gets a new number. The centers and this mapping are logged with the run
(registry/centers.json).

    python -m segmentation.registry status
    python -m segmentation.registry promote 3      # make version 3 the champion
    python -m segmentation.registry rollback       # back to `previous` (or: rollback 2)
"""
import argparse
import json
from dataclasses import dataclass
from datetime import datetime, timezone

import numpy as np
import pandas as pd
from sklearn.metrics import adjusted_rand_score, davies_bouldin_score, silhouette_score

from segmentation.config import FEATURES, default_mlflow_uri

MODEL_NAME = "customer_segmentation"
CHAMPION, PREVIOUS = "champion", "previous"
CENTERS_FILE = "registry/centers.json"
MIN_GAIN = 0.01          # a challenger must beat the champion's score by this much
MIN_SILHOUETTE = 0.4     # floor for any model in production (same as SegmentationQualityLow)


# ---------- centers and cluster numbers ----------

def cluster_centers(X: np.ndarray, labels: np.ndarray) -> dict[int, list[float]]:
    """Mean of each cluster in feature units (noise, -1, excluded)."""
    return {int(c): X[labels == c].mean(axis=0).tolist() for c in sorted(set(labels.tolist())) if c != -1}


def align_labels(new: dict[int, list[float]], reference: dict[int, list[float]],
                 scale: np.ndarray) -> dict[int, int]:
    """Number the clusters of `new` like the closest clusters of `reference`.
    One-to-one (Hungarian assignment) on distances in units of `scale` (feature stds);
    clusters left over get numbers the reference does not use."""
    from scipy.optimize import linear_sum_assignment

    if not reference:
        return {c: c for c in new}
    new_ids, ref_ids = sorted(new), sorted(reference)
    a = np.array([new[c] for c in new_ids]) / scale
    b = np.array([reference[c] for c in ref_ids]) / scale
    cost = np.linalg.norm(a[:, None, :] - b[None, :, :], axis=2)
    rows, cols = linear_sum_assignment(cost)
    mapping = {new_ids[r]: ref_ids[c] for r, c in zip(rows, cols)}
    next_id = max(ref_ids) + 1
    for c in new_ids:
        if c not in mapping:
            mapping[c], next_id = next_id, next_id + 1
    return mapping


@dataclass
class ModelVersion:
    """A registered version, ready to score: model + its cluster numbering."""
    version: int
    run_id: str
    model: object                   # sklearn Pipeline (scaler + clustering model)
    centers: dict[int, list[float]]  # raw cluster -> center, feature units
    label_map: dict[int, int]       # raw cluster -> cluster number used everywhere
    algorithm: str

    def predict(self, X: np.ndarray) -> np.ndarray:
        """Cluster number of each row. Models without predict (DBSCAN) assign the
        closest center, in the model's scaled space."""
        scaler, estimator = self.model.named_steps["scaler"], self.model.named_steps["model"]
        Xs = scaler.transform(X)
        if hasattr(estimator, "predict"):
            raw = estimator.predict(Xs)
        else:
            ids = sorted(self.centers)
            centers = scaler.transform(np.array([self.centers[c] for c in ids]))
            raw = np.array(ids)[np.linalg.norm(Xs[:, None, :] - centers[None, :, :], axis=2).argmin(axis=1)]
        # a raw cluster missing from the map was too small at training (autocluster
        # min_cluster_share): its customers are noise, like DBSCAN's
        return np.array([self.label_map.get(int(c), -1) if c != -1 else -1 for c in raw])


# ---------- MLflow access ----------

def _client(uri: str | None = None):
    import mlflow
    from mlflow import MlflowClient

    mlflow.set_tracking_uri(uri or default_mlflow_uri())
    return MlflowClient()


def get_version(alias_or_version, uri: str | None = None) -> ModelVersion | None:
    """Load a version by alias ('champion', 'previous') or number; None if it does not exist."""
    import mlflow
    import mlflow.sklearn
    from mlflow.exceptions import MlflowException

    client = _client(uri)
    try:
        mv = (client.get_model_version(MODEL_NAME, str(alias_or_version)) if str(alias_or_version).isdigit()
              else client.get_model_version_by_alias(MODEL_NAME, alias_or_version))
    except MlflowException:
        return None
    run_id = mv.tags.get("training_run_id") or mv.run_id
    meta = mlflow.artifacts.load_dict(f"runs:/{run_id}/{CENTERS_FILE}")
    return ModelVersion(
        version=int(mv.version), run_id=run_id,
        model=mlflow.sklearn.load_model(f"models:/{MODEL_NAME}/{mv.version}"),
        centers={int(k): v for k, v in meta["centers"].items()},
        label_map={int(k): v for k, v in meta["label_map"].items()},
        algorithm=meta.get("algorithm", ""),
    )


def register(run_id: str, model_uri: str, X: np.ndarray, labels: np.ndarray, algorithm: str,
             uri: str | None = None) -> int:
    """Register the model logged by training run `run_id` (at `model_uri`) as a new version,
    with its cluster numbers matched to the current champion's. Returns the version number."""
    import mlflow

    client = _client(uri)
    champion = get_version(CHAMPION, uri)
    centers = cluster_centers(X, labels)
    reference = {champion.label_map[c]: v for c, v in champion.centers.items()} if champion else {}
    label_map = align_labels(centers, reference, X.std(axis=0) + 1e-9)
    with mlflow.start_run(run_id=run_id):
        mlflow.log_dict({"centers": centers, "label_map": label_map, "algorithm": algorithm,
                         "aligned_to_version": champion.version if champion else None,
                         "features": FEATURES}, CENTERS_FILE)
    mv = mlflow.register_model(model_uri, MODEL_NAME,
                               tags={"algorithm": algorithm, "training_run_id": run_id,
                                     "aligned_to_version": str(champion.version if champion else "")})
    return int(mv.version)


# ---------- evaluation and decisions ----------

def evaluate(model: ModelVersion, X: np.ndarray, segments=None, sample_size: int = 2000) -> dict:
    """Quality of a version on data X (plain floats: Airflow XCom)."""
    labels = model.predict(X)
    clustered = labels != -1
    n_clusters = len(set(labels[clustered].tolist()))
    out = {"version": model.version, "algorithm": model.algorithm, "n_customers": int(len(X)),
           "n_clusters": n_clusters, "noise_fraction": float(1 - clustered.mean()),
           "silhouette": None, "davies_bouldin": None, "score": None, "adjusted_rand_index": None}
    if n_clusters >= 2:
        Xs, yc = model.model.named_steps["scaler"].transform(X[clustered]), labels[clustered]
        out["silhouette"] = float(silhouette_score(Xs, yc, sample_size=min(sample_size, len(yc)), random_state=0))
        out["davies_bouldin"] = float(davies_bouldin_score(Xs, yc))
        out["score"] = out["silhouette"] * (1 - out["noise_fraction"])
    if segments is not None:
        out["adjusted_rand_index"] = float(adjusted_rand_score(segments, labels))
    return out


def decide(challenger: dict, champion: dict | None) -> tuple[bool, str]:
    """Promote the challenger? Same score as the search (silhouette x (1 - noise)),
    computed for both models on the same data."""
    if challenger["score"] is None or challenger["silhouette"] < MIN_SILHOUETTE:
        return False, f"challenger below the quality floor (silhouette {challenger['silhouette']})"
    if champion is None:
        return True, "first model"
    if champion["score"] is None or champion["silhouette"] < MIN_SILHOUETTE:
        return True, f"champion below the quality floor (silhouette {champion['silhouette']})"
    gain = challenger["score"] - champion["score"]
    if gain > MIN_GAIN:
        return True, f"score {challenger['score']:.3f} > champion {champion['score']:.3f} (+{gain:.3f})"
    return False, f"score {challenger['score']:.3f} not above champion {champion['score']:.3f} + {MIN_GAIN}"


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def promote(version: int, reason: str, uri: str | None = None) -> dict:
    """champion -> `version`; the old champion becomes `previous`."""
    client = _client(uri)
    old = get_version(CHAMPION, uri)
    if old and old.version == version:
        return {"champion": version, "previous": _alias_version(client, PREVIOUS), "changed": False}
    client.set_registered_model_alias(MODEL_NAME, CHAMPION, str(version))
    if old:
        client.set_registered_model_alias(MODEL_NAME, PREVIOUS, str(old.version))
    client.set_model_version_tag(MODEL_NAME, str(version), "promoted_at", _now())
    client.set_model_version_tag(MODEL_NAME, str(version), "promotion_reason", reason)
    return {"champion": version, "previous": old.version if old else None, "changed": True}


def rollback(version: int | None = None, uri: str | None = None) -> dict:
    """champion -> `version` (default: `previous`); the replaced champion becomes `previous`,
    so a second rollback undoes the first."""
    client = _client(uri)
    target = version if version is not None else _alias_version(client, PREVIOUS)
    if target is None:
        raise ValueError("no `previous` version to roll back to: pass a version number")
    if get_version(target, uri) is None:
        raise ValueError(f"{MODEL_NAME} has no version {target}")
    result = promote(int(target), f"rollback ({_now()})", uri)
    client.set_model_version_tag(MODEL_NAME, str(target), "rolled_back_at", _now())
    return result


def _alias_version(client, alias: str) -> int | None:
    try:
        return int(client.get_model_version_by_alias(MODEL_NAME, alias).version)
    except Exception:
        return None


def status(uri: str | None = None) -> dict:
    client = _client(uri)
    try:
        versions = client.search_model_versions(f"name='{MODEL_NAME}'")
    except Exception:
        versions = []
    return {"champion": _alias_version(client, CHAMPION), "previous": _alias_version(client, PREVIOUS),
            "versions": sorted(
                ({"version": int(v.version), "algorithm": v.tags.get("algorithm"),
                  "promoted_at": v.tags.get("promoted_at"), "reason": v.tags.get("promotion_reason")}
                 for v in versions), key=lambda v: v["version"])}


def features_frame(df: pd.DataFrame) -> np.ndarray:
    return df[FEATURES].to_numpy(dtype=float)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("status")
    p = sub.add_parser("promote")
    p.add_argument("version", type=int)
    r = sub.add_parser("rollback")
    r.add_argument("version", type=int, nargs="?")
    args = parser.parse_args()
    if args.command == "status":
        out = status()
    elif args.command == "promote":
        out = promote(args.version, "manual promotion")
    else:
        out = rollback(args.version)
    print(json.dumps(out, indent=2))


if __name__ == "__main__":
    main()
