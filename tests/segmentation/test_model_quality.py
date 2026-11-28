"""Quality of the auto-clustering on real-size Fakelake data (13,705 customers).

Floors, stability and invariance checks: they catch a change that weakens the
model before it runs in production (the Prometheus alerts only see it after).
About a minute in total; skipped if the fakelake binary is missing.

Compare clusterings with the adjusted Rand index (ARI), never with the winning
algorithm's name: with random_state=1 the search picks Birch instead of the
Gaussian mixture, with exactly the same clusters.
"""
import numpy as np
import pytest
from sklearn.metrics import adjusted_rand_score

from segmentation import pipeline, warehouse
from segmentation.autocluster import auto_cluster
from segmentation.config import FEATURES, Paths, find_fakelake

# Floors, with a margin under the current result (k = 4, silhouette 0.62, ARI 1.0)
EXPECTED_CLUSTERS = 4
MIN_ARI = 0.95
MIN_SILHOUETTE = 0.5
MIN_STABILITY_ARI = 0.9
SAMPLE = 3000   # invariance tests run the search on a sample: same property, 3x faster


@pytest.fixture(scope="module")
def data(tmp_path_factory):
    """mart.customer_features + the true segment, at full size (same query as train.py)."""
    try:
        find_fakelake()
    except FileNotFoundError:
        pytest.skip("fakelake binary not found (set FAKELAKE_BIN)")
    paths = Paths(tmp_path_factory.mktemp("lake"))
    pipeline.step_generate(paths)
    pipeline.step_load(paths)
    pipeline.step_staging_and_quality(paths)
    pipeline.step_features(paths)
    with warehouse.connect(paths.warehouse) as con:
        return con.execute(
            "SELECT f.*, s.segment FROM mart.customer_features f "
            "JOIN staging.customers s USING (customer_id) ORDER BY customer_id"
        ).df()


@pytest.fixture(scope="module")
def X(data):
    return data[FEATURES].to_numpy(dtype=float)


@pytest.fixture(scope="module")
def segments(data):
    return data["segment"].to_numpy()


@pytest.fixture(scope="module")
def baseline(X):
    return auto_cluster(X)


@pytest.fixture(scope="module")
def sample(X, segments):
    idx = np.random.default_rng(0).choice(len(X), SAMPLE, replace=False)
    return X[idx], segments[idx], auto_cluster(X[idx]).labels


# ---------- quality floors ----------

def test_full_size_data(data):
    assert len(data) == 13705


def test_finds_the_four_segments(baseline):
    assert baseline.best.n_clusters == EXPECTED_CLUSTERS


def test_recovers_the_true_segments(baseline, segments):
    assert adjusted_rand_score(segments, baseline.labels) >= MIN_ARI


def test_clusters_are_well_separated(baseline):
    assert baseline.best.silhouette >= MIN_SILHOUETTE


# ---------- stability ----------

@pytest.mark.parametrize("seed", [1, 2])
def test_other_random_seeds_give_the_same_clusters(X, baseline, seed):
    other = auto_cluster(X, random_state=seed)
    assert adjusted_rand_score(baseline.labels, other.labels) >= MIN_STABILITY_ARI


@pytest.mark.parametrize("draw", [0, 1])
def test_80_percent_samples_give_the_same_clusters(X, baseline, draw):
    idx = np.random.default_rng(100 + draw).choice(len(X), int(0.8 * len(X)), replace=False)
    other = auto_cluster(X[idx])
    # compared on the customers both runs saw
    assert adjusted_rand_score(baseline.labels[idx], other.labels) >= MIN_STABILITY_ARI


# ---------- same data, same clusters ----------

def test_row_order_does_not_change_the_clusters(sample):
    Xs, _, labels = sample
    perm = np.random.default_rng(1).permutation(len(Xs))
    shuffled = auto_cluster(Xs[perm]).labels
    assert adjusted_rand_score(labels[perm], shuffled) >= MIN_STABILITY_ARI


@pytest.mark.parametrize("feature", FEATURES)
def test_rescaling_a_feature_does_not_change_the_clusters(sample, feature):
    # e.g. spend in cents instead of euros: both scalers standardise each feature
    Xs, _, labels = sample
    rescaled = Xs.copy()
    rescaled[:, FEATURES.index(feature)] *= 100
    assert adjusted_rand_score(labels, auto_cluster(rescaled).labels) >= MIN_STABILITY_ARI


# ---------- known weak spot: avg_basket ----------

def test_avg_basket_is_not_a_clustering_feature():
    # spend / orders: its heavy tail (900 EUR in 1 order) splits segments (see config.py)
    assert "avg_basket" not in FEATURES


def test_avg_basket_still_hurts_the_clustering(data, sample):
    """Why it stays out. If this fails, the data changed and avg_basket may be worth
    reconsidering as a feature (then update config.py and the readme)."""
    Xs, segs, labels = sample
    idx = np.random.default_rng(0).choice(len(data), SAMPLE, replace=False)   # same rows as `sample`
    with_basket = data[FEATURES + ["avg_basket"]].to_numpy(dtype=float)[idx]
    assert adjusted_rand_score(segs, labels) >= MIN_ARI
    assert adjusted_rand_score(segs, auto_cluster(with_basket).labels) < MIN_ARI


# ---------- hard data (generate.py profile "hard": overlapping, noisy segments) ----------

@pytest.fixture(scope="module")
def hard(tmp_path_factory):
    try:
        find_fakelake()
    except FileNotFoundError:
        pytest.skip("fakelake binary not found (set FAKELAKE_BIN)")
    lake = tmp_path_factory.mktemp("hard_lake")
    paths = Paths(lake, reference=lake / "unused_reference.parquet")
    pipeline.step_generate(paths, profile="hard")
    pipeline.step_load(paths)
    pipeline.step_staging_and_quality(paths)
    pipeline.step_features(paths)
    with warehouse.connect(paths.warehouse) as con:
        data = con.execute("SELECT f.*, s.segment FROM mart.customer_features f "
                           "JOIN staging.customers s USING (customer_id) ORDER BY customer_id").df()
    return data[FEATURES].to_numpy(dtype=float), data["segment"].to_numpy()


def test_hard_data_outliers_are_not_a_segment(hard):
    # before min_cluster_share: Birch k=2 isolated the 2% of outliers (ARI 0.00)
    X, _ = hard
    best = auto_cluster(X).best
    assert best.min_cluster_share >= 0.05


def test_hard_data_with_a_k_prior_finds_the_segments(hard):
    # 3 to 6 segments (business knowledge): KMeans k=4 measured at ARI 0.73
    X, segments = hard
    result = auto_cluster(X, k_range=range(3, 7))
    assert result.best.n_clusters == 4
    assert adjusted_rand_score(segments, result.labels) >= 0.65
