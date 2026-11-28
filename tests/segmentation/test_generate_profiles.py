"""Data profiles of generate.py: overlap of the configs, noise after generation."""
import numpy as np
import pandas as pd
import pytest

from segmentation import generate
from segmentation.config import Paths, find_fakelake


def spec(**ranges):
    return {"columns": [{"name": n, "min": lo, "max": hi} for n, (lo, hi) in ranges.items()]}


def test_overlap_widens_ranges_and_respects_limits():
    s = generate.apply_overlap(spec(annual_spend=(1000.0, 2000.0), age=(20, 40),
                                    orders_per_year=(1, 5)), 0.25)
    cols = {c["name"]: (c["min"], c["max"]) for c in s["columns"]}
    assert cols["annual_spend"] == (750.0, 2250.0)
    assert cols["age"] == (18, 45)                  # 15 would be under the age limit (18)
    assert cols["orders_per_year"] == (1, 6)        # integers stay integers, minimum 1
    assert all(isinstance(v, int) for v in cols["age"])


def segment_file(path, segment, start, n, spend, orders, age, recency, seed):
    rng = np.random.default_rng(seed)
    pd.DataFrame({
        "customer_id": range(start, start + n), "segment": segment, "email": "x@y.z",
        "annual_spend": rng.uniform(*spend, n), "orders_per_year": rng.integers(*orders, n).astype("int32"),
        "age": rng.integers(*age, n).astype("int32"), "days_since_last_order": rng.integers(*recency, n).astype("int32"),
    }).to_parquet(path, index=False)
    return path


@pytest.fixture
def files(tmp_path):
    return [segment_file(tmp_path / "a.parquet", "a", 0, 500, (3000, 8000), (20, 60), (35, 65), (0, 30), 1),
            segment_file(tmp_path / "b.parquet", "b", 1000, 500, (50, 900), (1, 6), (25, 70), (60, 180), 2)]


def test_noise_keeps_rows_labels_and_valid_values(files):
    before = [pd.read_parquet(f) for f in files]
    generate.add_noise(files, jitter=0.08, outliers=0.02, swap=0.03, seed=42)
    after = [pd.read_parquet(f) for f in files]
    for b, a in zip(before, after):
        assert list(a.columns) == list(b.columns)
        assert (a["customer_id"] == b["customer_id"]).all() and (a["segment"] == b["segment"]).all()
        assert a["annual_spend"].min() >= 0 and a["orders_per_year"].min() >= 1
        assert a["age"].between(18, 100).all() and a["days_since_last_order"].min() >= 0
        assert not a["annual_spend"].equals(b["annual_spend"])      # jitter applied


def test_noise_adds_outliers_and_ambiguous_customers(files):
    generate.add_noise(files, jitter=0.0, outliers=0.02, swap=0.03, seed=42)
    a, b = (pd.read_parquet(f) for f in files)
    assert (a["annual_spend"] > 8000 * 1.5).sum() >= 1                # outliers above the segment's range
    assert (b["annual_spend"] > 900 * 1.5).sum() >= 10                # 'b' customers behaving like 'a'


def test_noise_is_reproducible(tmp_path, files):
    generate.add_noise(files, jitter=0.08, outliers=0.02, swap=0.03, seed=42)
    first = [pd.read_parquet(f) for f in files]
    again = [segment_file(tmp_path / "a2.parquet", "a", 0, 500, (3000, 8000), (20, 60), (35, 65), (0, 30), 1),
             segment_file(tmp_path / "b2.parquet", "b", 1000, 500, (50, 900), (1, 6), (25, 70), (60, 180), 2)]
    generate.add_noise(again, jitter=0.08, outliers=0.02, swap=0.03, seed=42)
    for x, y in zip(first, (pd.read_parquet(f) for f in again)):
        pd.testing.assert_frame_equal(x, y)


def test_unknown_profile_is_refused(tmp_path):
    with pytest.raises(ValueError, match="expected one of"):
        generate.generate(tmp_path, profile="extreme", fakelake_bin="unused")


def test_hard_profile_passes_the_quality_checks(tmp_path):
    try:
        find_fakelake()
    except FileNotFoundError:
        pytest.skip("fakelake binary not found (set FAKELAKE_BIN)")
    from segmentation import pipeline

    paths = Paths(tmp_path / "lake", reference=tmp_path / "ref.parquet")
    pipeline.step_generate(paths, rows=300, profile="hard")
    pipeline.step_load(paths)
    pipeline.step_staging_and_quality(paths)      # raises DataQualityError otherwise
    assert pipeline.step_features(paths) > 1000
