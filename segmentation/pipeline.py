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
from datetime import datetime, timezone
from pathlib import Path

from segmentation import quality, warehouse
from segmentation.config import (REPO_ROOT, Paths, default_paths, evidently_python, gx_python,
                                 spark_backend, spark_python)
from segmentation.generate import generate


def step_generate(paths: Paths, rows: int | None = None, drift: float = 0.0, age_hours: float = 0.0,
                  keep_fraction: float = 1.0, segment: str | None = None, **faults) -> list[str]:
    """faults: drop_column, text_column, duplicate_fraction (see generate.stamp_extraction)."""
    return [str(p) for p in generate(paths.raw_dir, rows=rows, drift=drift, age_hours=age_hours,
                                     keep_fraction=keep_fraction, segment=segment, **faults)]


def step_freshness_volume(paths: Paths, run_id: str, python: str | None = None) -> dict:
    """Run expectations.run_checks in the Great Expectations venv (the DAG does the same
    with @task.external_python). Returns the summary; raises if an expectation failed."""
    code = ("import json, sys; from segmentation.expectations import run_checks; "
            "print(json.dumps(run_checks(*sys.argv[1:]), default=str))")
    result = subprocess.run([python or gx_python(), "-c", code, str(paths.warehouse),
                             str(paths.reports_dir / "data_quality"), run_id],
                            cwd=REPO_ROOT, capture_output=True, text=True)
    if result.returncode != 0:
        raise RuntimeError(f"freshness/volume check crashed in the GX venv:\n{result.stderr.strip()}")
    summary = json.loads(result.stdout.strip().splitlines()[-1])
    if not summary["success"]:
        raise quality.DataQualityError("freshness/volume: " + "; ".join(summary["failed"]))
    return summary


def step_load(paths: Paths) -> dict[str, int]:
    with warehouse.connect(paths.warehouse) as con:
        return warehouse.load_raw(con, paths.raw_dir)


LINEAGE_FAULTS = ("untracked_copy", "email_in_export")


def _check_lineage_fault(fault: str | None) -> None:
    if fault and fault not in LINEAGE_FAULTS:
        raise ValueError(f"lineage_fault={fault!r}: expected one of {LINEAGE_FAULTS}")


def step_staging_and_quality(paths: Paths, lineage_fault: str | None = None) -> None:
    """lineage_fault="untracked_copy" also writes a debug copy of the customers, emails
    included, to a table the inventory does not declare (caught by lineage_audit)."""
    _check_lineage_fault(lineage_fault)
    with warehouse.connect(paths.warehouse) as con:
        warehouse.build_staging(con)
        quality.assert_quality(con)
        if lineage_fault == "untracked_copy":
            con.execute("CREATE SCHEMA IF NOT EXISTS scratch")
            con.execute("CREATE OR REPLACE TABLE scratch.customers_debug AS SELECT * FROM staging.customers")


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


# ---------- model lifecycle: score with the champion, retrain, promote, roll back ----------

def step_score(paths: Paths, mlflow_uri: str | None = None, **search_kwargs) -> dict:
    """Daily: assign clusters with the registry's champion (registry.py), write
    mart.customer_clusters and mart.cluster_profiles, and log a scoring run to MLflow.
    Without a champion yet (first run), train one and promote it."""
    from datetime import datetime, timezone

    import pandas as pd

    from segmentation import registry
    from segmentation.train import TRAINING_QUERY, ensure_experiment, train_model

    with warehouse.connect(paths.warehouse) as con:
        data = con.execute(TRAINING_QUERY).df()
        X = registry.features_frame(data)
        champion = registry.get_version(registry.CHAMPION, mlflow_uri)
        bootstrapped = champion is None
        if bootstrapped:
            result, out = train_model(data, mlflow_uri=mlflow_uri,
                                      report_path=paths.reports_dir / "segmentation_report.html", **search_kwargs)
            version = registry.register(out["mlflow_run_id"], out["model_uri"], X, result.labels,
                                        out["algorithm"], mlflow_uri)
            registry.promote(version, "first model", mlflow_uri)
            champion = registry.get_version(registry.CHAMPION, mlflow_uri)

        metrics = registry.evaluate(champion, X, data["segment"].to_numpy())
        labels = champion.predict(X)

        import mlflow
        ensure_experiment(mlflow_uri or registry.default_mlflow_uri())
        with mlflow.start_run(tags={"run_type": "scoring", "model_version": str(champion.version)}) as run:
            mlflow.log_params({"model_version": champion.version, "algorithm": champion.algorithm})
            mlflow.log_metrics({k: v for k, v in metrics.items()
                                if isinstance(v, (int, float)) and k not in ("version",)})
            run_id = run.info.run_id

        warehouse.write_table(con, "mart.customer_clusters", pd.DataFrame({
            "customer_id": data["customer_id"],
            "cluster": labels,
            "algorithm": champion.algorithm,
            "mlflow_run_id": run_id,
            "model_version": champion.version,
            "scored_at": datetime.now(timezone.utc),
        }))
        warehouse.run_sql_file(con, "mart_cluster_profiles.sql")
    return {**{k: v for k, v in metrics.items() if k != "version"}, "model_version": champion.version,
            "mlflow_run_id": run_id, "bootstrapped": bootstrapped}


def step_load_snapshot(paths: Paths):
    """Features of the last daily run (lake/drift/current.parquet) + the true segment
    (from the raw files, customer_id and segment only). No DuckDB: the retrain DAG
    reads while the daily DAG may hold the warehouse."""
    import pandas as pd

    features = pd.read_parquet(paths.drift_files["current_path"])
    segments = pd.concat([pd.read_parquet(f, columns=["customer_id", "segment"])
                          for f in sorted(paths.raw_dir.glob("*.parquet"))])
    segments = segments.drop_duplicates("customer_id")
    return features.merge(segments, on="customer_id", how="left").sort_values("customer_id", ignore_index=True)


def step_train_challenger(paths: Paths, mlflow_uri: str | None = None, **search_kwargs) -> dict:
    """Retrain: model search on the last snapshot, registered as a new version (challenger)."""
    from segmentation import registry
    from segmentation.train import train_model

    data = step_load_snapshot(paths)
    result, out = train_model(data, mlflow_uri=mlflow_uri,
                              report_path=paths.reports_dir / "segmentation_report.html", **search_kwargs)
    version = registry.register(out["mlflow_run_id"], out["model_uri"], registry.features_frame(data), result.labels,
                                out["algorithm"], mlflow_uri)
    return {"version": version, "mlflow_run_id": out["mlflow_run_id"], "algorithm": out["algorithm"],
            "n_clusters": out["n_clusters"], "silhouette": out["silhouette"]}


def step_compare(paths: Paths, challenger_version: int, mlflow_uri: str | None = None) -> dict:
    """Challenger vs champion on the same data; the decision is logged to the challenger's run."""
    import mlflow

    from segmentation import registry

    data = step_load_snapshot(paths)
    X, segments = registry.features_frame(data), data["segment"].to_numpy()
    challenger = registry.get_version(challenger_version, mlflow_uri)
    champion = registry.get_version(registry.CHAMPION, mlflow_uri)
    ev_challenger = registry.evaluate(challenger, X, segments)
    ev_champion = registry.evaluate(champion, X, segments) if champion else None
    promote, reason = registry.decide(ev_challenger, ev_champion)
    with mlflow.start_run(run_id=challenger.run_id):
        mlflow.log_metrics({f"compare.challenger.{k}": v for k, v in ev_challenger.items()
                            if isinstance(v, float)})
        if ev_champion:
            mlflow.log_metrics({f"compare.champion.{k}": v for k, v in ev_champion.items() if isinstance(v, float)})
        mlflow.set_tags({"promotion_decision": "promote" if promote else "keep champion",
                         "promotion_reason": reason,
                         "compared_with_version": str(champion.version) if champion else ""})
    return {"challenger": ev_challenger, "champion": ev_champion, "promote": promote, "reason": reason}


def step_export_clusters(paths: Paths, lineage_fault: str | None = None) -> int:
    """Snapshot the clustered customers to parquet, the input of the Spark job
    (Spark never opens DuckDB: it has a single writer).
    lineage_fault="email_in_export" adds each customer's email to the export, as a column
    named `contact`: the file goes to Spark, and to Databricks with SPARK_BACKEND=databricks."""
    _check_lineage_fault(lineage_fault)
    with warehouse.connect(paths.warehouse) as con:
        warehouse.run_sql_file(con, "mart_clustered_customers.sql")
        warehouse.export_parquet(con, "mart.clustered_customers", paths.cluster_files["input_path"])
        if lineage_fault == "email_in_export":
            path = str(paths.cluster_files["input_path"]).replace("'", "''")
            con.execute(f"""COPY (SELECT c.*, s.email AS contact FROM read_parquet('{path}') c
                                  JOIN staging.customers s USING (customer_id))
                            TO '{path}.tmp' (FORMAT parquet)""")
            Path(f"{path}.tmp").replace(path)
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
            check_freshness_volume: bool = True, lineage_fault: str | None = None,
            **search_kwargs) -> dict:
    """The whole pipeline; ends with the lineage audit (metrics["lineage_audit"])."""
    from segmentation.lineage_audit import run_audit

    paths = paths or default_paths()
    step_generate(paths, rows, drift)
    step_load(paths)
    step_staging_and_quality(paths, lineage_fault)
    if check_freshness_volume:
        step_freshness_volume(paths, f"cli__{datetime.now(timezone.utc):%Y-%m-%dT%H:%M:%S}")
    step_features(paths)
    metrics = step_train(paths, log_to_mlflow, **search_kwargs)
    if process_clusters:
        step_export_clusters(paths, lineage_fault)
        step_process_clusters(paths)
        metrics["n_customer_insights"] = step_load_cluster_results(paths)
        metrics["insights"] = step_insights_metrics(paths)
        step_insights_report(paths, metrics["mlflow_run_id"])
    if check_drift:
        metrics["drift"] = step_drift(paths)
        step_log_drift(metrics["mlflow_run_id"], metrics["drift"])
    metrics["lineage_audit"] = run_audit(paths)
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
    parser.add_argument("--no-freshness-check", action="store_true",
                        help="skip the Great Expectations freshness/volume check (no .venv-gx)")
    args = parser.parse_args()
    print(json.dumps(run_all(rows=args.rows, log_to_mlflow=not args.no_mlflow, drift=args.drift,
                             check_drift=not args.no_drift_check,
                             check_freshness_volume=not args.no_freshness_check,
                             process_clusters=not args.no_spark), indent=2, default=str))
