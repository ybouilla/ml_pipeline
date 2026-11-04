"""Small "AutoML for clustering": try several scalers x algorithms x
hyperparameters, score each with internal metrics, keep the best.

Selection score = silhouette x (1 - noise fraction). The silhouette needs no
labels; it is computed on clustered points only, so without the penalty
DBSCAN could "win" by labelling hard points as noise. The silhouette favours
compact, convex clusters: when ground truth exists, also check the chosen
model with the adjusted Rand index (see train.py).
"""
import time
import warnings
from dataclasses import asdict, dataclass, field

import numpy as np
import pandas as pd
from sklearn.cluster import DBSCAN, Birch, KMeans
from sklearn.exceptions import ConvergenceWarning
from sklearn.metrics import calinski_harabasz_score, davies_bouldin_score, silhouette_score
from sklearn.mixture import GaussianMixture
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import RobustScaler, StandardScaler

SCALERS = {"standard": StandardScaler, "robust": RobustScaler}


@dataclass
class Trial:
    scaler: str
    algorithm: str
    params: dict
    n_clusters: int = 0
    noise_fraction: float = 0.0
    silhouette: float | None = None
    davies_bouldin: float | None = None
    calinski_harabasz: float | None = None
    score: float | None = None      # selection score (higher is better)
    fit_seconds: float = 0.0
    rejected: str | None = None   # why the trial was not eligible

    @property
    def valid(self) -> bool:
        return self.rejected is None


@dataclass
class SearchResult:
    best: Trial
    model: Pipeline                     # fitted scaler + clustering model
    labels: np.ndarray                  # cluster of each input row (-1 = noise)
    trials: list[Trial] = field(default_factory=list)

    def trials_frame(self) -> pd.DataFrame:
        rows = [{**asdict(t), "params": str(t.params)} for t in self.trials]
        return pd.DataFrame(rows).sort_values("score", ascending=False, na_position="last")


def candidates(k_range=range(2, 9), dbscan_eps=(0.3, 0.5, 0.8), random_state=0):
    """Yield (algorithm name, params, unfitted estimator)."""
    for k in k_range:
        yield "kmeans", {"n_clusters": k}, KMeans(n_clusters=k, n_init=10, random_state=random_state)
        yield "gmm", {"n_components": k}, GaussianMixture(n_components=k, random_state=random_state)
        yield "birch", {"n_clusters": k}, Birch(n_clusters=k)
    for eps in dbscan_eps:
        yield "dbscan", {"eps": eps, "min_samples": 20}, DBSCAN(eps=eps, min_samples=20)


def auto_cluster(X, *, scalers=("standard", "robust"), k_range=range(2, 9),
                 dbscan_eps=(0.3, 0.5, 0.8), max_noise=0.2, sample_size=2000,
                 random_state=0) -> SearchResult:
    X = np.asarray(X, dtype=float)
    trials, best = [], None

    for scaler_name in scalers:
        scaler = SCALERS[scaler_name]().fit(X)
        Xs = scaler.transform(X)

        for algorithm, params, estimator in candidates(k_range, dbscan_eps, random_state):
            trial = Trial(scaler_name, algorithm, params)
            start = time.perf_counter()
            with warnings.catch_warnings():
                # expected: Birch warns when it finds fewer subclusters than k;
                # the resulting trial is simply scored lower
                warnings.simplefilter("ignore", ConvergenceWarning)
                labels = estimator.fit_predict(Xs)
            trial.fit_seconds = round(time.perf_counter() - start, 3)

            clustered = labels != -1
            trial.n_clusters = len(set(labels[clustered]))
            trial.noise_fraction = float(1 - clustered.mean())
            if trial.n_clusters < 2:
                trial.rejected = f"{trial.n_clusters} cluster(s)"
            elif trial.noise_fraction > max_noise:
                trial.rejected = f"{trial.noise_fraction:.0%} noise > {max_noise:.0%}"
            else:
                Xc, yc = Xs[clustered], labels[clustered]
                trial.silhouette = float(silhouette_score(
                    Xc, yc, sample_size=min(sample_size, len(yc)), random_state=random_state))
                trial.davies_bouldin = float(davies_bouldin_score(Xc, yc))
                trial.calinski_harabasz = float(calinski_harabasz_score(Xc, yc))
                trial.score = trial.silhouette * (1 - trial.noise_fraction)

                if best is None or trial.score > best[0].score:
                    best = (trial, scaler, estimator, labels)
            trials.append(trial)

    if best is None:
        raise RuntimeError("no valid clustering found")
    trial, scaler, estimator, labels = best
    model = Pipeline([("scaler", scaler), ("model", estimator)])
    return SearchResult(best=trial, model=model, labels=labels, trials=trials)
