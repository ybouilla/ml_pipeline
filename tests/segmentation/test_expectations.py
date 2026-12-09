"""Freshness and volume checks (Great Expectations). The baseline logic is tested here;
the expectations run in the GX venv (skipped if .venv-gx is missing)."""
import json
import subprocess
from datetime import datetime, timedelta
from pathlib import Path

import duckdb
import pandas as pd
import pytest

from segmentation import expectations
from segmentation.config import REPO_ROOT, gx_python

NOW = datetime(2026, 12, 7, 12, 0, 0)
SEGMENTS = ("premium", "regular", "occasional", "lapsed")


def history(*runs):
    """runs: (run_id, day, {segment: rows}, passed)"""
    return pd.DataFrame([{"run_id": r, "checked_at": NOW + timedelta(days=d), "segment": s,
                          "row_count": n, "passed": ok} for r, d, counts, ok in runs for s, n in counts.items()])


def test_no_baseline_until_enough_passing_runs():
    h = history(("a", 0, {"premium": 100}, True), ("b", 1, {"premium": 100}, True))
    baseline, segments = expectations.volume_baseline(h, "now", min_runs=3)
    assert baseline is None and segments == ["premium"]


def test_baseline_is_the_median_of_passing_runs_only():
    h = history(("a", 0, {"premium": 100}, True), ("b", 1, {"premium": 120}, True),
                ("c", 2, {"premium": 10}, False),            # a failed (partial) load: ignored
                ("d", 3, {"premium": 110}, True), ("now", 4, {"premium": 5}, True))   # this run: ignored
    baseline, _ = expectations.volume_baseline(h, "now", min_runs=3)
    assert baseline["premium"] == 110


def test_baseline_uses_the_recent_runs():
    h = history(*[(f"r{i}", i, {"premium": 1000 if i < 3 else 100}, True) for i in range(10)])
    baseline, _ = expectations.volume_baseline(h, "now", runs=7, min_runs=3)
    assert baseline["premium"] == 100


def test_segment_volumes_include_a_missing_segment():
    customers = pd.DataFrame({"segment": ["premium"] * 50})
    v = expectations.segment_volumes(customers, pd.Series({"premium": 100.0, "lapsed": 100.0}), 0.3)
    assert v.set_index("segment")["row_count"].to_dict() == {"lapsed": 0, "premium": 50}
    assert list(v["low"]) == [70.0, 70.0]


# ---------- the Great Expectations checks, in .venv-gx ----------

@pytest.fixture
def warehouse(tmp_path):
    if not Path(gx_python()).exists():
        pytest.skip("Great Expectations venv not found (see docs: .venv-gx)")
    return tmp_path / "warehouse.duckdb"


def load(warehouse, rows=None, age_hours=1.0, extracted_at="set", day=0):
    """staging.customers as extracted `age_hours` before the check of `day`."""
    rows = rows or {s: 100 for s in SEGMENTS}
    frames, start = [], 0
    for segment, n in rows.items():
        frames.append(pd.DataFrame({"customer_id": range(start, start + n), "segment": segment,
                                    "extracted_at": NOW + timedelta(days=day, hours=-age_hours)}))
        start += n
    df = pd.concat(frames, ignore_index=True)
    if extracted_at is None:
        df["extracted_at"] = pd.NaT
    with duckdb.connect(str(warehouse)) as con:
        con.execute("CREATE SCHEMA IF NOT EXISTS staging")
        con.execute("CREATE OR REPLACE TABLE staging.customers AS SELECT * FROM df")


def check(warehouse, run_id, day=0):
    code = ("import json, sys; from datetime import datetime; from segmentation.expectations import run_checks; "
            "w, r, run_id, now = sys.argv[1:]; "
            "print(json.dumps(run_checks(w, r, run_id, now=datetime.fromisoformat(now)), default=str))")
    out = subprocess.run([gx_python(), "-c", code, str(warehouse), str(warehouse.parent / "reports"), run_id,
                          (NOW + timedelta(days=day)).isoformat()],
                         cwd=REPO_ROOT, capture_output=True, text=True)
    assert out.returncode == 0, out.stderr
    return json.loads(out.stdout.strip().splitlines()[-1])


def failed(summary):
    return " ".join(summary["failed"])


def test_first_run_passes_and_records_its_volumes(warehouse):
    load(warehouse)
    s = check(warehouse, "run1")
    assert s["success"], s["failed"]
    assert s["rows"] == 400 and s["data_age_hours"] == 1.0 and s["expected_rows"] is None
    assert Path(s["data_docs"]).exists()
    assert json.loads((warehouse.parent / "reports" / "last_result.json").read_text())["run_id"] == "run1"
    with duckdb.connect(str(warehouse)) as con:
        assert con.execute("SELECT sum(row_count), bool_and(passed) FROM monitoring.volume_history").fetchone() \
            == (400, True)


def test_stale_data_fails_freshness(warehouse):
    load(warehouse, age_hours=30)
    s = check(warehouse, "run1")
    assert not s["success"] and "data_age_hours" in failed(s)
    assert s["data_age_hours"] == 30.0


def test_missing_extraction_time_fails(warehouse):
    load(warehouse, extracted_at=None)
    s = check(warehouse, "run1")
    assert not s["success"] and "expect_column_values_to_not_be_null" in failed(s)


def test_duplicated_customers_fail(warehouse):
    load(warehouse)
    with duckdb.connect(str(warehouse)) as con:
        con.execute("INSERT INTO staging.customers SELECT * FROM staging.customers LIMIT 5")
    s = check(warehouse, "run1")
    assert not s["success"] and "expect_column_values_to_be_unique" in failed(s)


def baseline_runs(warehouse, n=3):
    for day in range(n):
        load(warehouse, day=day)
        assert check(warehouse, f"ok{day}", day)["success"]


def test_partial_load_fails_volume(warehouse):
    baseline_runs(warehouse)
    load(warehouse, {s: 40 for s in SEGMENTS}, day=3)
    s = check(warehouse, "partial", 3)
    assert not s["success"] and "expect_table_row_count_to_be_between" in failed(s)
    assert s["expected_rows"] == [280, 521]


def test_one_collapsed_segment_fails_even_if_the_total_looks_normal(warehouse):
    baseline_runs(warehouse)
    load(warehouse, {"premium": 30, "regular": 100, "occasional": 100, "lapsed": 100}, day=3)   # total -17.5%: in bounds
    s = check(warehouse, "premium_partial", 3)
    assert not s["success"]
    assert "expect_table_row_count_to_be_between" not in failed(s)
    assert "segment_volumes" in failed(s) and s["segments"]["premium"]["rows"] == 30


def test_a_missing_segment_fails(warehouse):
    baseline_runs(warehouse)
    load(warehouse, {"premium": 130, "regular": 130, "occasional": 130}, day=3)
    s = check(warehouse, "no_lapsed", 3)
    assert not s["success"] and "expect_column_distinct_values_to_equal_set" in failed(s)


def test_a_failed_run_does_not_become_the_baseline(warehouse):
    baseline_runs(warehouse)
    for day in (3, 4, 5):                                    # three partial loads in a row
        load(warehouse, {s: 40 for s in SEGMENTS}, day=day)
        assert not check(warehouse, f"partial{day}", day)["success"]
    load(warehouse, day=6)
    assert check(warehouse, "back_to_normal", 6)["success"]


# ---------- one DuckDB version everywhere: both venvs open the same warehouse file ----------

def _pin(path, package="duckdb"):
    import re
    found = re.findall(rf"^{package}==(\S+)", (REPO_ROOT / path).read_text(), re.M)
    assert found, f"{package} not pinned in {path}"
    return found[0]


def test_duckdb_is_pinned_to_one_version():
    import re
    ci = re.findall(r"duckdb==(\S+)", (REPO_ROOT / ".github/workflows/build_test.yml").read_text())
    assert ci, "duckdb not pinned in CI: the newest version writes a file format the GX venv cannot read"
    assert {_pin("requirements-gx.txt"), _pin("docker/airflow/requirements.txt"), *ci} == {duckdb.__version__}


def test_gx_venv_has_the_same_duckdb():
    if not Path(gx_python()).exists():
        pytest.skip("Great Expectations venv not found")
    out = subprocess.run([gx_python(), "-c", "import duckdb; print(duckdb.__version__)"],
                         capture_output=True, text=True, check=True)
    assert out.stdout.strip() == duckdb.__version__
