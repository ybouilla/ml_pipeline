import numpy as np
import pytest
from sklearn.datasets import make_blobs
from sklearn.metrics import adjusted_rand_score

from segmentation.autocluster import auto_cluster


@pytest.fixture(scope="module")
def blobs():
    return make_blobs(n_samples=1500, centers=4, n_features=4, cluster_std=0.8, random_state=0)


@pytest.fixture(scope="module")
def result(blobs):
    X, _ = blobs
    return auto_cluster(X, k_range=range(2, 7))


def test_finds_the_true_number_of_clusters(result):
    assert result.best.n_clusters == 4


def test_recovers_the_true_clusters(result, blobs):
    _, y = blobs
    assert adjusted_rand_score(y, result.labels) > 0.95


def test_best_trial_has_the_highest_score(result):
    valid = [t for t in result.trials if t.valid]
    assert result.best.score == max(t.score for t in valid)


def test_score_penalises_noise(result):
    for t in result.trials:
        if t.valid:
            assert t.score == pytest.approx(t.silhouette * (1 - t.noise_fraction))


def test_every_combination_is_tried(result):
    # 2 scalers x (3 algorithms x 5 values of k + 3 DBSCAN eps)
    assert len(result.trials) == 2 * (3 * 5 + 3)
    assert {t.algorithm for t in result.trials} == {"kmeans", "gmm", "birch", "dbscan"}


def test_returned_model_is_fitted_and_reproduces_labels(result, blobs):
    X, _ = blobs
    if hasattr(result.model, "predict"):
        assert adjusted_rand_score(result.labels, result.model.predict(X)) == pytest.approx(1.0)


def test_noisy_dbscan_is_rejected():
    rng = np.random.default_rng(0)
    X = rng.uniform(size=(500, 3))   # no structure: DBSCAN with tiny eps = mostly noise
    result = auto_cluster(X, k_range=range(2, 4), dbscan_eps=(0.01,))
    dbscan = [t for t in result.trials if t.algorithm == "dbscan"]
    assert all(not t.valid for t in dbscan)
    assert result.best.algorithm != "dbscan"


def test_trials_frame_is_sorted_by_score(result):
    frame = result.trials_frame()
    scores = frame["score"].dropna().tolist()
    assert scores == sorted(scores, reverse=True)
    assert {"scaler", "algorithm", "params", "n_clusters", "rejected"} <= set(frame.columns)
