"""Customer segmentation: Fakelake -> DuckDB (raw -> staging -> mart) -> clusters from
the champion model (MLflow registry) -> per-cluster processing with Spark, plus a data
drift check of the features against a reference snapshot.

Models are trained by the retrain_segmentation DAG (every 3 days) and rolled back by
rollback_segmentation; this DAG only scores with the current champion (the first run,
with no champion yet, trains one).

The logic lives in the `segmentation` package (repo root); this DAG only
orchestrates it. Heavy imports (duckdb, sklearn, mlflow) happen inside the
tasks, so parsing this file stays fast.

Simulate a drift (spend and orders x1.3):
    airflow dags trigger customer_segmentation --conf '{"drift": 0.3}'
"""
import sys
from datetime import datetime
from pathlib import Path

from airflow import DAG
from airflow.decorators import task
from airflow.models.param import Param
from airflow.operators.python import PythonOperator

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from segmentation.config import (default_paths, evidently_python, gx_python,  # noqa: E402 (standard library only)
                                 spark_backend, spark_python)
from segmentation.governance import lineage  # noqa: E402 (standard library + PyYAML)


def generate_data(params):
    from segmentation.pipeline import step_generate
    return step_generate(default_paths(), drift=float(params["drift"]),
                         age_hours=float(params["age_hours"]), keep_fraction=float(params["keep_fraction"]),
                         segment=params["partial_segment"] or None,
                         drop_column=params["drop_column"] or None, text_column=params["text_column"] or None,
                         duplicate_fraction=float(params["duplicate_fraction"]))


def load_raw():
    from segmentation.pipeline import step_load
    return step_load(default_paths())


def staging_and_quality(params):
    from segmentation.pipeline import step_staging_and_quality
    step_staging_and_quality(default_paths(), lineage_fault=params["lineage_fault"] or None)


def build_features():
    from segmentation.pipeline import step_features
    return step_features(default_paths())


def score_clusters():
    from segmentation.pipeline import step_score
    return step_score(default_paths())   # metrics of the champion on today's data -> XCom


def export_clusters(params):
    from segmentation.pipeline import step_export_clusters
    return step_export_clusters(default_paths(), lineage_fault=params["lineage_fault"] or None)


def process_clusters_on_databricks(files):
    """SPARK_BACKEND=databricks: the Spark step as a serverless Databricks run."""
    from segmentation.databricks_job import run
    return run(files["input_path"], files["output_dir"])   # run id + page URL -> XCom


def load_cluster_results():
    """Load the Spark results into DuckDB and send their check to statsd ->
    Prometheus (airflow_segmentation_insights_*)."""
    from airflow.stats import Stats
    from segmentation.pipeline import step_insights_metrics, step_load_cluster_results

    step_load_cluster_results(default_paths())
    metrics = step_insights_metrics(default_paths())
    for name, value in metrics.items():
        if value is not None:
            Stats.gauge(f"segmentation.insights.{name}", value)
    return metrics


def report_insights(ti):
    from segmentation.pipeline import step_insights_report
    return step_insights_report(default_paths(), ti.xcom_pull(task_ids="score_clusters")["mlflow_run_id"])


def publish_dashboard(ti):
    """SPARK_BACKEND=databricks: feed the Databricks dashboard's tables (latest run + history)."""
    from segmentation.databricks_dashboard import publish
    metrics = dict(ti.xcom_pull(task_ids="score_clusters") or {})
    metrics["drift_share"] = (ti.xcom_pull(task_ids="detect_drift") or {}).get("drift_share")
    return publish(default_paths(), metrics)


def emit_metrics(ti):
    """Send clustering quality and drift to statsd -> Prometheus (airflow_segmentation_*)."""
    from airflow.stats import Stats

    metrics = ti.xcom_pull(task_ids="score_clusters")
    for name in ("silhouette", "adjusted_rand_index", "davies_bouldin", "n_clusters",
                 "noise_fraction", "n_customers", "model_version"):
        if metrics.get(name) is not None:
            Stats.gauge(f"segmentation.{name}", metrics[name])

    drift = ti.xcom_pull(task_ids="detect_drift")
    Stats.gauge("segmentation.drift_share", drift["drift_share"])
    for column, score in drift["columns"].items():
        Stats.gauge(f"segmentation.drift.{column}", score)


def emit_quality_metrics(run_id):
    """Freshness and volume to statsd -> Prometheus (airflow_segmentation_data_age_hours, ...).
    Runs even when the check failed: it reads the summary the check always writes."""
    import json

    from airflow.stats import Stats
    from segmentation.expectations import RESULT_FILE

    path = default_paths().reports_dir / "data_quality" / RESULT_FILE
    summary = json.loads(path.read_text()) if path.exists() else {}
    if summary.get("run_id") != run_id:
        raise RuntimeError(f"no freshness/volume result for {run_id} in {path}: the check did not run")
    Stats.gauge("segmentation.quality_success", int(summary["success"]))
    Stats.gauge("segmentation.quality_failed_expectations", len(summary["failed"]))
    Stats.gauge("segmentation.row_count", summary["rows"])
    if summary["data_age_hours"] is not None:
        Stats.gauge("segmentation.data_age_hours", summary["data_age_hours"])
    if summary["expected_rows"]:
        Stats.gauge("segmentation.row_count_expected_min", summary["expected_rows"][0])
        Stats.gauge("segmentation.row_count_expected_max", summary["expected_rows"][1])


def audit_lineage():
    """Everything the run wrote is declared in the inventory, and no email leaked out of
    raw/staging (segmentation/lineage_audit.py). Counts to statsd -> Prometheus."""
    from airflow.stats import Stats
    from segmentation.lineage_audit import run_audit

    result = run_audit(default_paths())
    Stats.gauge("segmentation.lineage_untracked", len(result["untracked"]))
    Stats.gauge("segmentation.lineage_leaks", len(result["leaked"]))
    if not result["success"]:
        raise ValueError("lineage audit failed:\n  " + "\n  ".join(result["leaked"] + result["untracked"])
                         + "\nDetails: lake/reports/lineage_audit.json; inventory: governance/sensitive_data.yml")
    return result


def log_reports(ti):
    """Attach the drift metrics and the Evidently report to the MLflow scoring run."""
    from segmentation.pipeline import step_log_drift
    step_log_drift(ti.xcom_pull(task_ids="score_clusters")["mlflow_run_id"],
                   ti.xcom_pull(task_ids="detect_drift"))


with DAG(
    dag_id="customer_segmentation",
    start_date=datetime(2024, 1, 1),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,          # DuckDB allows a single writer
    default_args={"retries": 1},
    params={"drift": Param(0.0, type="number", minimum=0,
                           description="simulated drift: spend and orders x (1 + drift)"),
            # faults for the freshness and volume checks (check_freshness_volume)
            "age_hours": Param(0.0, type="number", minimum=0,
                               description="simulated stale data: the extraction is that many hours old"),
            "keep_fraction": Param(1.0, type="number", exclusiveMinimum=0, maximum=1,
                                   description="simulated partial load: keep only this share of the rows"),
            # schema and duplicate faults (caught by staging_and_quality)
            "drop_column": Param("", type="string",
                                 enum=["", "email", "annual_spend", "orders_per_year", "age", "days_since_last_order"],
                                 description="simulated missing column: the source file lacks it"),
            "text_column": Param("", type="string",
                                 enum=["", "annual_spend", "orders_per_year", "age", "days_since_last_order"],
                                 description="simulated wrong type: numbers sent as text, decimal comma"),
            "duplicate_fraction": Param(0.0, type="number", minimum=0, maximum=1,
                                        description="simulated duplicate records: this share of the rows sent twice"),
            # governance faults (caught by audit_lineage, at the end of the run)
            "lineage_fault": Param("", type="string", enum=["", "untracked_copy", "email_in_export"],
                                   description="simulated governance issue: an undeclared copy of the "
                                               "customers, or emails leaked into the Spark export"),
            "partial_segment": Param("", type="string",
                                     description="apply the faults above (and keep_fraction) to this segment "
                                                 "only (e.g. premium)")},
    tags=["segmentation", "duckdb", "mlflow", "evidently", "spark"],
    doc_md=__doc__,
) as dag:

    # Lineage: what each task reads (inlets) and writes (outlets), as datasets of
    # governance/sensitive_data.yml. Airflow's OpenLineage provider sends them to
    # Marquez with each column's sensitivity class; [] when the provider is missing.
    RAW_FILES, RAW_TABLES = "lake/raw/customers_{segment}.parquet", "raw.customers_{segment}"

    # Evidently has its own venv (it conflicts with Airflow's pins). The function
    # source is run by that interpreter: it must import everything it needs.
    @task.external_python(task_id="detect_drift", python=evidently_python(), expect_airflow=False,
                          inlets=lineage("lake/drift/current.parquet",
                                         "drift_reference/customer_features.parquet"))
    def detect_drift(repo_root: str, files: dict) -> dict:
        import sys
        sys.path.insert(0, repo_root)
        from segmentation.drift import compute_drift
        return compute_drift(**files)

    # Great Expectations has its own venv too. It reads staging.customers and appends
    # to monitoring.volume_history: it runs alone, between staging and features. No
    # retry: the data would not change. On failure nothing downstream runs (no features,
    # scoring or dashboard on stale or partial data).
    @task.external_python(task_id="check_freshness_volume", python=gx_python(), expect_airflow=False,
                          retries=0, inlets=lineage("staging.customers"),
                          outlets=lineage("monitoring.volume_history"))
    def check_freshness_volume(repo_root: str, warehouse: str, report_dir: str, run_id: str) -> dict:
        import sys
        sys.path.insert(0, repo_root)
        from segmentation.expectations import run_checks
        summary = run_checks(warehouse, report_dir, run_id)
        if not summary["success"]:
            raise ValueError("freshness/volume check failed:\n  " + "\n  ".join(summary["failed"])
                             + f"\nData Docs: {summary['data_docs']}")
        return {k: v for k, v in summary.items() if k != "expectations"}

    # Spark only reads and writes parquet (never DuckDB). SPARK_BACKEND picks where it runs.
    spark_lineage = {"inlets": lineage("lake/clusters/customers.parquet"),
                     "outlets": lineage("lake/clusters/insights")}
    if spark_backend() == "databricks":
        # serverless run on Databricks (databricks-sdk, in Airflow's own environment)
        def process_clusters(repo_root: str, files: dict):
            return PythonOperator(task_id="process_clusters", python_callable=process_clusters_on_databricks,
                                  op_kwargs={"files": files}, **spark_lineage)
    else:
        # local Spark in its own venv (it conflicts with Airflow's pins, like Evidently)
        @task.external_python(task_id="process_clusters", python=spark_python(), expect_airflow=False,
                              **spark_lineage)
        def process_clusters(repo_root: str, files: dict) -> None:
            import sys
            sys.path.insert(0, repo_root)
            from segmentation.cluster_processing import run
            run(repo_root, **files)

    steps = [
        PythonOperator(task_id="generate_data", python_callable=generate_data,
                       outlets=lineage(RAW_FILES)),
        PythonOperator(task_id="load_raw", python_callable=load_raw,
                       inlets=lineage(RAW_FILES), outlets=lineage(RAW_TABLES)),
        PythonOperator(task_id="staging_and_quality", python_callable=staging_and_quality,
                       inlets=lineage(RAW_TABLES), outlets=lineage("staging.customers")),
        check_freshness_volume(str(REPO_ROOT), str(default_paths().warehouse),
                               str(default_paths().reports_dir / "data_quality"), "{{ run_id }}"),
        PythonOperator(task_id="build_features", python_callable=build_features,
                       inlets=lineage("staging.customers"),
                       outlets=lineage("mart.customer_features", "lake/drift/current.parquet")),
    ]
    for upstream, downstream in zip(steps, steps[1:]):
        upstream >> downstream
    steps[3] >> PythonOperator(task_id="emit_quality_metrics", python_callable=emit_quality_metrics,
                               op_kwargs={"run_id": "{{ run_id }}"}, trigger_rule="all_done")

    # drift only reads the parquet snapshot: it runs while scoring holds DuckDB
    analysis = [PythonOperator(task_id="score_clusters", python_callable=score_clusters,
                               inlets=lineage("mart.customer_features", "staging.customers"),
                               outlets=lineage("mart.customer_clusters", "mart.cluster_profiles")),
                detect_drift(str(REPO_ROOT), default_paths().drift_files)]
    steps[-1] >> analysis >> PythonOperator(task_id="emit_metrics", python_callable=emit_metrics)
    analysis >> PythonOperator(task_id="log_reports", python_callable=log_reports)

    load_results = PythonOperator(task_id="load_cluster_results", python_callable=load_cluster_results,
                                  inlets=lineage("lake/clusters/insights", "mart.clustered_customers"),
                                  outlets=lineage("mart.customer_insights"))
    (analysis[0]
     >> PythonOperator(task_id="export_clusters", python_callable=export_clusters,
                       inlets=lineage("mart.customer_clusters", "mart.customer_features"),
                       outlets=lineage("mart.clustered_customers", "lake/clusters/customers.parquet"))
     >> process_clusters(str(REPO_ROOT), default_paths().cluster_files)
     >> load_results
     >> PythonOperator(task_id="report_insights", python_callable=report_insights,
                       inlets=lineage("mart.customer_insights", "mart.clustered_customers")))

    if spark_backend() == "databricks":
        # dashboard tables on Databricks (databricks/segments_dashboard.lvdash.json); needs the
        # scoring metrics and the drift share
        [load_results, analysis[1]] >> PythonOperator(task_id="publish_dashboard",
                                                      python_callable=publish_dashboard)

    # Last: audit what the run wrote, even when a task failed (a failed run can leave
    # data behind). No retry: the data would not change.
    leaves = [t for t in dag.tasks if not t.downstream_list]
    leaves >> PythonOperator(task_id="audit_lineage", python_callable=audit_lineage,
                             trigger_rule="all_done", retries=0)
