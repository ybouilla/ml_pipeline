"""Model registry: cluster numbering by closest centers, promotion decisions,
promote / rollback with a throwaway MLflow (SQLite in a temporary folder)."""
import numpy as np
import pandas as pd
import pytest

pytest.importorskip("mlflow")

from sklearn.cluster import DBSCAN  # noqa: E402
from sklearn.pipeline import Pipeline  # noqa: E402
from sklearn.preprocessing import StandardScaler  # noqa: E402

from segmentation import pipeline, registry  # noqa: E402
from segmentation.config import FEATURES, Paths, find_fakelake  # noqa: E402
from segmentation.train import train_model  # noqa: E402


@pytest.fixture
def mlflow_env(tmp_path, monkeypatch):
    """Every MLflow call of the test goes to a temporary SQLite store and artifact folder."""
    monkeypatch.setenv("MLFLOW_TRACKING_URI", f"sqlite:///{tmp_path / 'mlflow.db'}")
    monkeypatch.setenv("MLFLOW_ARTIFACT_ROOT", str(tmp_path / "artifacts"))
    return tmp_path


def blobs(seed=0, n=100):
    rng = np.random.default_rng(seed)
    centers = np.array([[10, 10, 20, 10], [60, 15, 60, 80], [30, 70, 40, 40]], dtype=float)
    X = np.vstack([c + rng.normal(0, 2, size=(n, len(FEATURES))) for c in centers])
    data = pd.DataFrame(X, columns=FEATURES)
    data["segment"] = np.repeat(["a", "b", "c"], n)
    data["customer_id"] = range(len(data))
    return data


def train_and_register(data):
    result, out = train_model(data, k_range=range(2, 5), dbscan_eps=(0.5,))
    return registry.register(out["mlflow_run_id"], out["model_uri"], registry.features_frame(data), result.labels,
                             out["algorithm"])


# ---------- cluster numbering ----------

def test_align_labels_follows_the_closest_centers():
    reference = {0: [0.0, 0.0], 1: [10.0, 10.0], 2: [20.0, 0.0]}
    new = {0: [19.5, 0.5], 1: [0.2, -0.1], 2: [10.3, 9.8]}     # same clusters, other numbers
    assert registry.align_labels(new, reference, np.ones(2)) == {0: 2, 1: 0, 2: 1}


def test_align_labels_numbers_extra_clusters_after_the_reference():
    reference = {0: [0.0, 0.0], 1: [10.0, 10.0]}
    new = {0: [0.1, 0.0], 1: [10.0, 9.9], 2: [50.0, 50.0]}
    assert registry.align_labels(new, reference, np.ones(2)) == {0: 0, 1: 1, 2: 2}


def test_without_reference_numbers_are_kept():
    assert registry.align_labels({3: [1.0], 5: [2.0]}, {}, np.ones(1)) == {3: 3, 5: 5}


def test_models_without_predict_use_the_closest_center():
    data = blobs()
    X = registry.features_frame(data)
    model = Pipeline([("scaler", StandardScaler()), ("model", DBSCAN(eps=0.5, min_samples=5))]).fit(X)
    labels = model.named_steps["model"].labels_
    mv = registry.ModelVersion(version=1, run_id="r", model=model, centers=registry.cluster_centers(X, labels),
                               label_map={c: c + 10 for c in set(labels.tolist()) if c != -1}, algorithm="dbscan")
    new_points = np.array(list(mv.centers.values())) + 0.5
    assert sorted(mv.predict(new_points).tolist()) == sorted(c + 10 for c in mv.centers)


# ---------- decisions ----------

def ev(score, silhouette=None):
    return {"score": score, "silhouette": score if silhouette is None else silhouette}


@pytest.mark.parametrize("challenger, champion, promote", [
    (ev(0.6), None, True),                    # first model
    (ev(0.3), None, False),                   # below the floor, even without champion
    (ev(0.62), ev(0.60), True),               # better by more than MIN_GAIN
    (ev(0.605), ev(0.60), False),             # not enough
    (ev(0.5), ev(0.35), True),                # champion fell below the floor
    (ev(None, None), ev(0.6), False),         # challenger found < 2 clusters
])
def test_decide(challenger, champion, promote):
    assert registry.decide(challenger, champion)[0] is promote


# ---------- registry lifecycle ----------

def test_register_promote_and_rollback(mlflow_env):
    data = blobs()
    X = registry.features_frame(data)

    v1 = train_and_register(data)
    assert registry.status()["champion"] is None
    assert registry.promote(v1, "first model")["changed"]

    # same customers in another order: the new model may number clusters differently,
    # registration renumbers them like the champion's
    v2 = train_and_register(data.sample(frac=1, random_state=3).reset_index(drop=True))
    champion, challenger = registry.get_version(registry.CHAMPION), registry.get_version(v2)
    assert (champion.predict(X) == challenger.predict(X)).all()

    promote, reason = registry.decide(registry.evaluate(challenger, X), registry.evaluate(champion, X))
    assert not promote and "not above" in reason

    assert registry.promote(v2, "test") == {"champion": v2, "previous": v1, "changed": True}
    assert registry.rollback() == {"champion": v1, "previous": v2, "changed": True}
    assert registry.rollback() == {"champion": v2, "previous": v1, "changed": True}   # undo
    assert registry.rollback(v1)["champion"] == v1
    with pytest.raises(ValueError, match="no version 99"):
        registry.rollback(99)


def test_status_lists_versions_with_their_promotion(mlflow_env):
    v1 = train_and_register(blobs())
    registry.promote(v1, "first model")
    status = registry.status()
    assert status["champion"] == v1
    assert status["versions"][0]["reason"] == "first model"


# ---------- daily scoring and retraining on pipeline data ----------

@pytest.fixture
def lake(tmp_path):
    try:
        find_fakelake()
    except FileNotFoundError:
        pytest.skip("fakelake binary not found (set FAKELAKE_BIN)")
    paths = Paths(tmp_path / "lake", reference=tmp_path / "unused_reference.parquet")
    pipeline.step_generate(paths, rows=200)
    pipeline.step_load(paths)
    pipeline.step_staging_and_quality(paths)
    pipeline.step_features(paths)
    return paths


def test_first_daily_run_trains_and_promotes_a_champion(mlflow_env, lake):
    out = pipeline.step_score(lake, k_range=range(2, 6))
    assert out["bootstrapped"] and out["model_version"] == 1
    assert out["n_clusters"] == 4 and out["adjusted_rand_index"] > 0.9

    second = pipeline.step_score(lake)       # next day: scores with the champion, no training
    assert not second["bootstrapped"] and second["model_version"] == 1


def test_retrain_registers_a_challenger_and_compares_it(mlflow_env, lake):
    pipeline.step_score(lake, k_range=range(2, 6))
    challenger = pipeline.step_train_challenger(lake, k_range=range(2, 6))
    assert challenger["version"] == 2

    decision = pipeline.step_compare(lake, challenger["version"])
    # same data: the challenger finds the same clusters, so the champion stays
    assert decision["promote"] is False
    assert decision["challenger"]["adjusted_rand_index"] == decision["champion"]["adjusted_rand_index"]
    assert registry.status()["champion"] == 1
