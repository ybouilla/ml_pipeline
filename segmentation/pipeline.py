"""Pipeline steps, used by the Airflow DAG and runnable end to end from the CLI:

    python -m segmentation.pipeline              # full run, logs to MLflow
    python -m segmentation.pipeline --rows 500 --no-mlflow
    python -m segmentation.pipeline --drift 0.3  # simulate a +30% drift

Each step opens and closes its own DuckDB connection: DuckDB allows a single
writer, so steps must run one after the other (they do, in the DAG).

Reports: lake/reports/segmentation_report.html (Plotly, clusters) and
lake/drift/drift_report.html (Evidently, drift vs the reference snapshot);
both are also attached to the MLflow run.
"""
import argparse
import json
import shutil
import subprocess
from pathlib import Path

from segmentation import quality, warehouse
from segmentation.config import REPO_ROOT, Paths, default_paths, evidently_python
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
    """Build mart.customer_features and snapshot it to parquet for drift detection
    (the first snapshot also becomes the reference)."""
    files = paths.drift_files
    with warehouse.connect(paths.warehouse) as con:
        warehouse.build_mart(con)
        n_rows = con.execute("SELECT count(*) FROM mart.customer_features").fetchone()[0]
        warehouse.export_parquet(con, "mart.customer_features", files["current_path"])
    if not Path(files["reference_path"]).exists():
        shutil.copyfile(files["current_path"], files["reference_path"])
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


def step_log_drift(run_id: str | None, drift: dict) -> None:
    """Attach the drift metrics and the Evidently report to the training run."""
    if run_id:
        from segmentation.train import log_drift_to_mlflow
        log_drift_to_mlflow(run_id, drift)


def run_all(paths: Paths | None = None, rows: int | None = None, log_to_mlflow: bool = True,
            drift: float = 0.0, check_drift: bool = True, **search_kwargs) -> dict:
    paths = paths or default_paths()
    step_generate(paths, rows, drift)
    step_load(paths)
    step_staging_and_quality(paths)
    step_features(paths)
    metrics = step_train(paths, log_to_mlflow, **search_kwargs)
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
    args = parser.parse_args()
    print(json.dumps(run_all(rows=args.rows, log_to_mlflow=not args.no_mlflow, drift=args.drift,
                             check_drift=not args.no_drift_check), indent=2, default=str))
