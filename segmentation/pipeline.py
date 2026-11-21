"""Pipeline steps, used by the Airflow DAG and runnable end to end from the CLI:

    python -m segmentation.pipeline              # full run, logs to MLflow
    python -m segmentation.pipeline --rows 500 --no-mlflow
    python -m segmentation.pipeline --drift 0.3  # simulate a +30% drift
    python -m segmentation.pipeline --no-spark   # skip the per-cluster Spark job

Each step opens and closes its own DuckDB connection: DuckDB allows a single
writer, so steps must run one after the other (they do, in the DAG).

Reports: lake/reports/segmentation_report.html (Plotly, clusters),
lake/reports/cluster_insights_report.html (Plotly, Spark results) and
lake/drift/drift_report.html (Evidently, drift vs the reference snapshot);
all are also attached to the MLflow run.
"""
import argparse
import json
import subprocess

from segmentation import quality, warehouse
from segmentation.config import (REPO_ROOT, Paths, default_paths, evidently_python, spark_backend,
                                 spark_python)
from segmentation.generate import generate


def step_generate(paths: Paths, rows: int | None = None, drift: float = 0.0) -> list[str]:
    return [str(p) for p in generate(paths.raw_dir, rows=rows, drift=drift)]


def step_load(paths: Paths) -> dict[str, int]:
    with warehouse.connect(paths.warehouse) as con:
        return warehouse.load_raw(con, paths.raw_dir)


def step_staging_and_quality(paths: Paths) -> None:
    with warehouse.connect(paths.warehouse) as con:
        warehouse.build_staging(con)
        quality.assert_quality(con)


def step_features(paths: Paths) -> int:
    """Build mart.customer_features and snapshot it to parquet for drift detection.
    The reference it is compared with is versioned apart (config.drift_reference)."""
    with warehouse.connect(paths.warehouse) as con:
        warehouse.build_mart(con)
        n_rows = con.execute("SELECT count(*) FROM mart.customer_features").fetchone()[0]
        warehouse.export_parquet(con, "mart.customer_features", paths.drift_files["current_path"])
    return n_rows


def step_drift(paths: Paths, python: str | None = None) -> dict:
    """Run drift.compute_drift in the Evidently venv (the DAG does the same with
    @task.external_python)."""
    code = ("import json, sys; from segmentation.drift import compute_drift; "
            "print(json.dumps(compute_drift(**json.loads(sys.argv[1]))))")
    result = subprocess.run([python or evidently_python(), "-c", code, json.dumps(paths.drift_files)],
                            cwd=REPO_ROOT, capture_output=True, text=True)
    if result.returncode != 0:
        # the venv's traceback (e.g. an ImportError after a dependency upgrade)
        raise RuntimeError(f"drift check failed in the Evidently venv:\n{result.stderr.strip()}")
    return json.loads(result.stdout.strip().splitlines()[-1])


def step_train(paths: Paths, log_to_mlflow: bool = True, **search_kwargs) -> dict:
    from segmentation.train import run_segmentation  # sklearn import only when training

    with warehouse.connect(paths.warehouse) as con:
        return run_segmentation(con, log_to_mlflow=log_to_mlflow,
                                report_path=paths.reports_dir / "segmentation_report.html",
                                **search_kwargs)


def step_export_clusters(paths: Paths) -> int:
    """Snapshot the clustered customers to parquet, the input of the Spark job
    (Spark never opens DuckDB: it has a single writer)."""
    with warehouse.connect(paths.warehouse) as con:
        warehouse.run_sql_file(con, "mart_clustered_customers.sql")
        warehouse.export_parquet(con, "mart.clustered_customers", paths.cluster_files["input_path"])
        return con.execute("SELECT count(*) FROM mart.clustered_customers").fetchone()[0]


def step_process_clusters(paths: Paths, python: str | None = None) -> None:
    """Run cluster_processing.run in the Spark venv (the DAG does the same with
    @task.external_python), or on Databricks when SPARK_BACKEND=databricks."""
    files = paths.cluster_files
    if spark_backend() == "databricks":
        from segmentation.databricks_job import run as run_on_databricks
        run_on_databricks(files["input_path"], files["output_dir"])
        return
    code = "import sys; from segmentation.cluster_processing import run; run(*sys.argv[1:])"
    result = subprocess.run([python or spark_python(), "-c", code, str(REPO_ROOT),
                             files["input_path"], files["output_dir"]],
                            cwd=REPO_ROOT, capture_output=True, text=True)
    if result.returncode != 0:
        raise RuntimeError(f"cluster processing failed in the Spark venv:\n{result.stderr.strip()}")


def step_load_cluster_results(paths: Paths) -> int:
    with warehouse.connect(paths.warehouse) as con:
        return warehouse.load_parquet_dir(con, "mart.customer_insights", paths.cluster_files["output_dir"])


def step_insights_metrics(paths: Paths) -> dict:
    """Check of the Spark results, sent to statsd by the DAG (airflow_segmentation_insights_*).

    missing = clustered customers outside the noise without exactly one insight row:
    0 when complete, > 0 when rows were lost, < 0 when rows were duplicated."""
    with warehouse.connect(paths.warehouse) as con:
        clustered, noise = con.execute(
            "SELECT count(*), count(*) FILTER (WHERE cluster = -1) FROM mart.clustered_customers"
        ).fetchone()
        customers, clusters, max_atypicality = con.execute(
            "SELECT count(*), count(DISTINCT cluster), max(atypicality) FROM mart.customer_insights"
        ).fetchone()
    return {"customers": customers, "clusters": clusters, "left_out": noise,
            "missing": clustered - noise - customers,
            "max_atypicality": None if max_atypicality is None else float(max_atypicality)}


def step_insights_report(paths: Paths, run_id: str | None = None) -> str:
    """Write the report of the Spark results and attach it to the training run."""
    from segmentation.report import build_insights_report  # sklearn and Plotly import only here

    with warehouse.connect(paths.warehouse) as con:
        data = con.execute(
            "SELECT i.spend_percentile, i.atypicality, c.* FROM mart.customer_insights i "
            "JOIN mart.clustered_customers c USING (customer_id)"
        ).df()
        n_customers = con.execute("SELECT count(*) FROM mart.clustered_customers").fetchone()[0]

    report_path = paths.reports_dir / "cluster_insights_report.html"
    report_path.parent.mkdir(parents=True, exist_ok=True)
    report_path.write_text(build_insights_report(data, left_out=n_customers - len(data)))
    if run_id:
        from segmentation.train import log_report_to_mlflow
        log_report_to_mlflow(run_id, report_path)
    return str(report_path)


def step_log_drift(run_id: str | None, drift: dict) -> None:
    """Attach the drift metrics and the Evidently report to the training run."""
    if run_id:
        from segmentation.train import log_drift_to_mlflow
        log_drift_to_mlflow(run_id, drift)


def run_all(paths: Paths | None = None, rows: int | None = None, log_to_mlflow: bool = True,
            drift: float = 0.0, check_drift: bool = True, process_clusters: bool = True,
            **search_kwargs) -> dict:
    paths = paths or default_paths()
    step_generate(paths, rows, drift)
    step_load(paths)
    step_staging_and_quality(paths)
    step_features(paths)
    metrics = step_train(paths, log_to_mlflow, **search_kwargs)
    if process_clusters:
        step_export_clusters(paths)
        step_process_clusters(paths)
        metrics["n_customer_insights"] = step_load_cluster_results(paths)
        metrics["insights"] = step_insights_metrics(paths)
        step_insights_report(paths, metrics["mlflow_run_id"])
    if check_drift:
        metrics["drift"] = step_drift(paths)
        step_log_drift(metrics["mlflow_run_id"], metrics["drift"])
    return metrics


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--rows", type=int, help="override the number of rows per segment")
    parser.add_argument("--no-mlflow", action="store_true", help="do not log to MLflow")
    parser.add_argument("--drift", type=float, default=0.0,
                        help="simulate a drift: scale spend and orders by (1 + DRIFT)")
    parser.add_argument("--no-drift-check", action="store_true",
                        help="skip the Evidently drift report (no .venv-evidently)")
    parser.add_argument("--no-spark", action="store_true",
                        help="skip the per-cluster Spark job (no .venv-spark or Java)")
    args = parser.parse_args()
    print(json.dumps(run_all(rows=args.rows, log_to_mlflow=not args.no_mlflow, drift=args.drift,
                             check_drift=not args.no_drift_check,
                             process_clusters=not args.no_spark), indent=2, default=str))
