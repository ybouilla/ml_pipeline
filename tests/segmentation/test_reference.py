"""The drift reference: versioned with DVC, outside the lake, never created by a run."""
import hashlib

import pandas as pd
import pytest
import yaml

from segmentation import drift
from segmentation.config import FEATURES, REPO_ROOT, Paths, drift_reference
from segmentation.reference import promote

DVC_POINTER = REPO_ROOT / "drift_reference" / "customer_features.parquet.dvc"


def test_reference_is_outside_the_lake(tmp_path):
    paths = Paths(tmp_path)
    assert paths.drift_files["reference_path"] == str(drift_reference())
    assert tmp_path not in drift_reference().parents


def test_reference_path_can_be_overridden(monkeypatch, tmp_path):
    monkeypatch.setenv("DRIFT_REFERENCE", str(tmp_path / "ref.parquet"))
    assert Paths(tmp_path).reference == tmp_path / "ref.parquet"


def test_reference_is_tracked_by_dvc():
    pointer = yaml.safe_load(DVC_POINTER.read_text())
    (out,) = pointer["outs"]
    assert out["path"] == "customer_features.parquet"
    assert len(out["md5"]) == 32


def test_reference_file_matches_its_dvc_pointer():
    # catches a reference replaced by hand, without `dvc add` (git would keep the old md5)
    if not drift_reference().exists():
        pytest.skip("reference not pulled (`dvc pull`)")
    (out,) = yaml.safe_load(DVC_POINTER.read_text())["outs"]
    assert hashlib.md5(drift_reference().read_bytes()).hexdigest() == out["md5"]


def test_missing_reference_fails_with_a_hint(tmp_path):
    with pytest.raises(FileNotFoundError, match="dvc pull"):
        drift.compute_drift(str(tmp_path / "missing.parquet"), str(tmp_path / "current.parquet"),
                            str(tmp_path / "report.html"))


def test_promote_copies_the_snapshot(tmp_path):
    source = tmp_path / "current.parquet"
    pd.DataFrame({f: [1.0, 2.0] for f in FEATURES}).to_parquet(source)
    info = promote(source, tmp_path / "ref" / "reference.parquet", run_dvc=False)

    assert (tmp_path / "ref" / "reference.parquet").read_bytes() == source.read_bytes()
    assert info["rows"] == 2 and not info["dvc_added"]


def test_promote_refuses_a_file_without_the_features(tmp_path):
    source = tmp_path / "other.parquet"
    pd.DataFrame({"annual_spend": [1.0]}).to_parquet(source)
    with pytest.raises(ValueError, match="lacks the clustering features"):
        promote(source, tmp_path / "reference.parquet", run_dvc=False)
    assert not (tmp_path / "reference.parquet").exists()
