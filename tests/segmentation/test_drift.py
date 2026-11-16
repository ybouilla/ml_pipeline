"""Drift detection runs in the Evidently venv: skipped if .venv-evidently is missing."""
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from segmentation.config import FEATURES, Paths, evidently_python
from segmentation.generate import apply_drift
from segmentation.pipeline import step_drift


def test_apply_drift_scales_spend_and_orders_only():
    spec = {"columns": [
        {"name": "annual_spend", "min": 100.0, "max": 200.0},
        {"name": "orders_per_year", "min": 10, "max": 20},
        {"name": "age", "min": 18, "max": 30},
    ]}
    apply_drift(spec, 0.3)
    assert spec["columns"][0] == {"name": "annual_spend", "min": 130.0, "max": 260.0}
    assert spec["columns"][1] == {"name": "orders_per_year", "min": 13, "max": 26}
    assert spec["columns"][2] == {"name": "age", "min": 18, "max": 30}


def _features(rng, scale=1.0, n=2000):
    df = pd.DataFrame({f: rng.uniform(10, 100, n) for f in FEATURES})
    df[["annual_spend", "orders_per_year"]] *= scale
    return df


@pytest.fixture
def paths(tmp_path):
    if not Path(evidently_python()).exists():
        pytest.skip("Evidently venv not found (see readme: .venv-evidently)")
    paths = Paths(tmp_path, reference=tmp_path / "reference.parquet")   # never the repo's reference
    paths.drift_dir.mkdir()
    _features(np.random.default_rng(0)).to_parquet(paths.drift_files["reference_path"])
    return paths


def test_same_distribution_has_no_drift(paths):
    _features(np.random.default_rng(1)).to_parquet(paths.drift_files["current_path"])
    drift = step_drift(paths)

    assert drift["drift_share"] == 0.0
    assert not drift["dataset_drift"]
    assert set(drift["columns"]) == set(FEATURES)
    assert Path(drift["html_path"]).stat().st_size > 0


def test_simulated_drift_is_detected(paths):
    _features(np.random.default_rng(1), scale=1.3).to_parquet(paths.drift_files["current_path"])
    drift = step_drift(paths)

    assert drift["dataset_drift"]
    assert drift["drift_share"] == 0.5        # 2 of the 4 features
    drifted = {c for c, score in drift["columns"].items() if score > 0.1}
    assert drifted == {"annual_spend", "orders_per_year"}
