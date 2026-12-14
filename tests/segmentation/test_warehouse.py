import pandas as pd
import pytest

from segmentation import quality, warehouse


def make_segment(segment, start_id, n, spend, orders, age, recency):
    return pd.DataFrame({
        "customer_id": range(start_id, start_id + n),
        "segment": segment,
        "email": [f"User{i}@Example.com" for i in range(n)],
        "annual_spend": [float(spend)] * n,
        "orders_per_year": [orders] * n,
        "age": [age] * n,
        "days_since_last_order": [recency] * n,
    })


@pytest.fixture
def raw_dir(tmp_path):
    raw = tmp_path / "raw"
    raw.mkdir()
    make_segment("premium", 100, 10, 5000, 30, 40, 5).to_parquet(raw / "customers_premium.parquet")
    make_segment("occasional", 200, 20, 300, 2, 50, 100).to_parquet(raw / "customers_occasional.parquet")
    return raw


@pytest.fixture
def con(tmp_path, raw_dir):
    with warehouse.connect(tmp_path / "warehouse.duckdb") as con:
        yield con


def test_load_raw_creates_one_table_per_file(con, raw_dir):
    counts = warehouse.load_raw(con, raw_dir)
    assert counts == {"raw.customers_occasional": 20, "raw.customers_premium": 10}


def test_staging_unions_segments_and_cleans(con, raw_dir):
    warehouse.load_raw(con, raw_dir)
    warehouse.build_staging(con)
    staging = warehouse.read_table(con, "staging.customers")

    assert len(staging) == 30
    assert set(staging["segment"]) == {"premium", "occasional"}
    assert staging["email"].str.islower().all()
    assert str(staging["customer_id"].dtype) == "int64"


def test_staging_removes_duplicate_ids(con, raw_dir):
    # same ids as premium: overlapping ranges must not create duplicates
    make_segment("dup", 100, 5, 5000, 30, 40, 5).to_parquet(raw_dir / "customers_dup.parquet")
    warehouse.load_raw(con, raw_dir)
    warehouse.build_staging(con)

    assert con.execute("SELECT count(*) FROM staging.customers").fetchone()[0] == 30
    problems = " ".join(quality.check_staging(con))
    assert "de-duplication" in problems and "overlapping id ranges" in problems
    assert "exact copies" not in problems


def test_mart_drops_rows_with_missing_features(con, raw_dir):
    df = make_segment("young", 300, 4, 800, 50, 20, 2)
    df["age"] = df["age"].astype("Int64")
    df.loc[0, "age"] = None
    df.to_parquet(raw_dir / "customers_young.parquet")
    warehouse.load_raw(con, raw_dir)
    warehouse.build_staging(con)
    warehouse.build_mart(con)

    features = warehouse.read_table(con, "mart.customer_features")
    assert len(features) == 33
    assert 300 not in set(features["customer_id"])
    assert "avg_basket" in features.columns


def test_quality_passes_on_clean_data(con, raw_dir):
    warehouse.load_raw(con, raw_dir)
    warehouse.build_staging(con)
    assert quality.check_staging(con) == []


def test_quality_reports_nulls_and_out_of_range(con, raw_dir):
    df = make_segment("bad", 500, 10, -10, 5, 150, 3)   # negative spend, age 150
    df["days_since_last_order"] = None
    df.to_parquet(raw_dir / "customers_bad.parquet")
    warehouse.load_raw(con, raw_dir)
    warehouse.build_staging(con)

    problems = " ".join(quality.check_staging(con))
    assert "annual_spend: 10 values outside" in problems
    assert "age: 10 values outside" in problems
    assert "days_since_last_order: 25.0% nulls" in problems
    with pytest.raises(quality.DataQualityError):
        quality.assert_quality(con)


def test_write_and_read_table_roundtrip(con):
    df = pd.DataFrame({"customer_id": [1, 2], "cluster": [0, 1]})
    warehouse.write_table(con, "mart.customer_clusters", df)
    pd.testing.assert_frame_equal(warehouse.read_table(con, "mart.customer_clusters"), df,
                                  check_dtype=False)


@pytest.mark.parametrize("name", ["mart.x; DROP TABLE y", "Mart.X", "a.b.c-d"])
def test_invalid_table_names_are_refused(con, name):
    with pytest.raises(ValueError):
        warehouse.read_table(con, name)


def test_stamp_extraction_adds_the_time_and_samples(tmp_path):
    from datetime import datetime

    from segmentation.generate import stamp_extraction

    path = tmp_path / "customers_premium.parquet"
    make_segment("premium", 0, 1000, 5000, 30, 40, 5).to_parquet(path)
    stamp_extraction(path, datetime(2026, 1, 2, 3, 4, 5), keep_fraction=0.4)
    df = pd.read_parquet(path)
    assert (df["extracted_at"] == pd.Timestamp("2026-01-02 03:04:05")).all()
    assert 300 < len(df) < 500                       # ~40%, fixed seed


def test_staging_keeps_extracted_at_null_for_unstamped_files(con, raw_dir):
    warehouse.load_raw(con, raw_dir)                 # fixtures have no extracted_at
    warehouse.build_staging(con)
    assert con.execute("SELECT count(extracted_at) FROM staging.customers").fetchone()[0] == 0


# ---------- source faults (segmentation/faults.py) ----------

def _stamped(tmp_path, **fault):
    from datetime import datetime

    from segmentation.generate import stamp_extraction

    path = tmp_path / "customers_premium.parquet"
    make_segment("premium", 0, 1000, 5000.5, 30, 40, 5).to_parquet(path)
    stamp_extraction(path, datetime(2026, 1, 1), **fault)
    return pd.read_parquet(path)


def test_drop_column_removes_it(tmp_path):
    assert "age" not in _stamped(tmp_path, drop_column="age").columns


def test_text_column_writes_numbers_as_text_with_a_comma(tmp_path):
    df = _stamped(tmp_path, text_column="annual_spend")
    assert df["annual_spend"].iloc[0] == "5000,5"


def test_duplicate_fraction_adds_exact_copies(tmp_path):
    df = _stamped(tmp_path, duplicate_fraction=0.05)
    assert 1020 < len(df) < 1080 and df.duplicated().sum() == len(df) - 1000


@pytest.mark.parametrize("fault", [{"drop_column": "segment"}, {"text_column": "email"},
                                   {"drop_column": "age; DROP TABLE x"}, {"duplicate_fraction": 2}])
def test_source_faults_refuse_unknown_values(tmp_path, fault):
    with pytest.raises(ValueError):
        _stamped(tmp_path, **fault)


def test_quality_names_exact_copies(con, raw_dir, tmp_path):
    from datetime import datetime

    from segmentation.generate import stamp_extraction

    stamp_extraction(raw_dir / "customers_premium.parquet", datetime(2026, 1, 1), duplicate_fraction=0.5)
    warehouse.load_raw(con, raw_dir)
    warehouse.build_staging(con)
    problems = " ".join(quality.check_staging(con))
    assert "exact copies" in problems and "overlapping" not in problems
