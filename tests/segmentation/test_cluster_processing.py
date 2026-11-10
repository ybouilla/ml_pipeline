"""process_cluster on pandas, the DuckDB export and load, and the Spark job
(skipped without the Spark venv or Java)."""
import os
import shutil
from pathlib import Path

import pandas as pd
import pytest

from segmentation import pipeline, warehouse
from segmentation.cluster_processing import process_cluster
from segmentation.config import Paths, spark_python


def make_customers(cluster, start_id, spends):
    n = len(spends)
    return pd.DataFrame({
        "customer_id": range(start_id, start_id + n),
        "cluster": cluster,
        "annual_spend": [float(s) for s in spends],
        "orders_per_year": [10] * n,
        "age": [30] * n,
        "days_since_last_order": [5] * n,
    })


@pytest.fixture
def paths(tmp_path):
    paths = Paths(tmp_path)
    customers = pd.concat([make_customers(0, 1, [100, 200, 300, 400]),
                           make_customers(1, 11, [1000, 5000]),
                           make_customers(-1, 21, [999999])])
    clusters = customers[["customer_id", "cluster"]]
    features = customers.drop(columns="cluster").assign(avg_basket=1.0)
    with warehouse.connect(paths.warehouse) as con:
        warehouse.write_table(con, "mart.customer_clusters", clusters)
        warehouse.write_table(con, "mart.customer_features", features)
    return paths


def test_spend_percentile_is_relative_to_the_cluster():
    result = process_cluster(make_customers(0, 1, [100, 200, 300, 400]))
    assert result["spend_percentile"].tolist() == [0.25, 0.5, 0.75, 1.0]


def test_atypicality_flags_the_outlier():
    result = process_cluster(make_customers(0, 1, [100, 101, 102, 103, 5000]))
    assert result["atypicality"].idxmax() == 4


def test_identical_customers_are_not_atypical():
    result = process_cluster(make_customers(0, 1, [100, 100, 100]))
    assert (result["atypicality"] == 0).all()


def test_export_writes_every_customer_with_its_features(paths):
    assert pipeline.step_export_clusters(paths) == 7
    exported = pd.read_parquet(paths.cluster_files["input_path"])
    assert {"customer_id", "cluster", "annual_spend"} <= set(exported.columns)
    assert str(exported["cluster"].dtype) == "int32"


def test_load_reads_every_parquet_file_of_the_directory(paths):
    output_dir = Path(paths.cluster_files["output_dir"])
    output_dir.mkdir(parents=True)
    for i in range(2):
        pd.DataFrame({"customer_id": [i]}).to_parquet(output_dir / f"part-{i}.parquet")
    (output_dir / "_SUCCESS").touch()   # written by Spark, not a parquet file

    assert pipeline.step_load_cluster_results(paths) == 2


def write_insights(paths, keep=None):
    """Fake Spark output: one row per clustered customer outside the noise."""
    pipeline.step_export_clusters(paths)
    customers = pd.read_parquet(paths.cluster_files["input_path"])
    insights = customers[customers["cluster"] != -1][["customer_id", "cluster"]]
    insights = insights.assign(spend_percentile=0.5, atypicality=1.0).iloc[slice(keep)]
    with warehouse.connect(paths.warehouse) as con:
        warehouse.write_table(con, "mart.customer_insights", insights)


def test_insights_metrics_of_a_complete_run(paths):
    write_insights(paths)
    assert pipeline.step_insights_metrics(paths) == {
        "customers": 6, "clusters": 2, "left_out": 1, "missing": 0, "max_atypicality": 1.0}


def test_insights_metrics_count_lost_rows(paths):
    write_insights(paths, keep=4)
    assert pipeline.step_insights_metrics(paths)["missing"] == 2


def test_insights_report_counts_the_customers_left_out(paths):
    write_insights(paths)

    report = Path(pipeline.step_insights_report(paths)).read_text()
    assert "<th>customers</th><td>6</td>" in report
    assert "<th>left out (noise)</th><td>1</td>" in report


@pytest.mark.skipif(not Path(spark_python()).exists(), reason="Spark venv not found (.venv-spark)")
@pytest.mark.skipif(not (os.environ.get("JAVA_HOME") or shutil.which("java")), reason="Java not found")
def test_spark_processes_each_cluster_separately(paths):
    pipeline.step_export_clusters(paths)
    pipeline.step_process_clusters(paths)
    assert pipeline.step_load_cluster_results(paths) == 6   # the noise customer is left out

    with warehouse.connect(paths.warehouse) as con:
        insights = warehouse.read_table(con, "mart.customer_insights").set_index("customer_id")
    assert set(insights["cluster"]) == {0, 1}
    # the percentile restarts in each cluster: 5000 tops cluster 1, 400 tops cluster 0
    assert insights.loc[4, "spend_percentile"] == 1.0
    assert insights.loc[12, "spend_percentile"] == 1.0
    assert insights.loc[11, "spend_percentile"] == 0.5
