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


# ---------- noisy data: tiny clusters and the k range ----------

@pytest.fixture(scope="module")
def blobs_with_outliers():
    """3 segments plus 2% far-away outliers: the outliers alone make a very 'clean' cluster."""
    X, y = make_blobs(n_samples=1470, centers=3, n_features=4, cluster_std=2.5, random_state=1)
    outliers = np.random.default_rng(0).normal(60, 1, size=(30, 4))
    return np.vstack([X, outliers]), np.concatenate([y, np.full(30, 3)])


def test_tiny_clusters_become_noise(blobs_with_outliers):
    X, y = blobs_with_outliers
    result = auto_cluster(X, k_range=range(2, 6), dbscan_eps=(0.5,))
    assert result.best.n_clusters == 3 and result.best.tiny_clusters >= 1
    assert result.best.min_cluster_share >= 0.05
    # the 30 outliers are the noise, the 3 segments are found
    assert (result.labels[y == 3] == -1).all()
    assert adjusted_rand_score(y[y != 3], result.labels[y != 3]) > 0.9


def test_without_the_rule_the_outliers_win(blobs_with_outliers):
    """Why the rule exists: with it off, the best trial isolates the 2% of outliers."""
    X, _ = blobs_with_outliers
    result = auto_cluster(X, k_range=range(2, 6), dbscan_eps=(0.5,), min_cluster_share=0.0)
    assert result.best.min_cluster_share < 0.05


def test_k_range_defaults_to_the_config(monkeypatch, blobs):
    X, _ = blobs
    monkeypatch.setenv("SEGMENTATION_K_RANGE", "3-4")
    result = auto_cluster(X, dbscan_eps=())
    assert {t.params.get("n_clusters", t.params.get("n_components")) for t in result.trials} == {3, 4}


@pytest.mark.parametrize("value, expected", [("2-8", range(2, 9)), ("4", range(4, 5)), (" 3-6 ", range(3, 7))])
def test_k_range_setting(monkeypatch, value, expected):
    from segmentation.config import k_range

    monkeypatch.setenv("SEGMENTATION_K_RANGE", value)
    assert k_range() == expected


@pytest.mark.parametrize("value", ["1-4", "6-3", "x"])
def test_bad_k_range_is_refused(monkeypatch, value):
    from segmentation.config import k_range

    monkeypatch.setenv("SEGMENTATION_K_RANGE", value)
    with pytest.raises(ValueError):
        k_range()
