"""Pipeline steps, used by the Airflow DAG and runnable end to end from the CLI:

    python -m segmentation.pipeline              # full run, logs to MLflow
    python -m segmentation.pipeline --rows 500 --no-mlflow

Each step opens and closes its own DuckDB connection: DuckDB allows a single
writer, so steps must run one after the other (they do, in the DAG).
"""
import argparse
import json

from segmentation import quality, warehouse
from segmentation.config import Paths, default_paths
from segmentation.generate import generate


def step_generate(paths: Paths, rows: int | None = None) -> list[str]:
    return [str(p) for p in generate(paths.raw_dir, rows=rows)]


def step_load(paths: Paths) -> dict[str, int]:
    with warehouse.connect(paths.warehouse) as con:
        return warehouse.load_raw(con, paths.raw_dir)


def step_staging_and_quality(paths: Paths) -> None:
    with warehouse.connect(paths.warehouse) as con:
        warehouse.build_staging(con)
        quality.assert_quality(con)


def step_features(paths: Paths) -> int:
    with warehouse.connect(paths.warehouse) as con:
        warehouse.build_mart(con)
        return con.execute("SELECT count(*) FROM mart.customer_features").fetchone()[0]


def step_train(paths: Paths, log_to_mlflow: bool = True, **search_kwargs) -> dict:
    from segmentation.train import run_segmentation  # sklearn import only when training

    with warehouse.connect(paths.warehouse) as con:
        return run_segmentation(con, log_to_mlflow=log_to_mlflow, **search_kwargs)


def run_all(paths: Paths | None = None, rows: int | None = None, log_to_mlflow: bool = True,
            **search_kwargs) -> dict:
    paths = paths or default_paths()
    step_generate(paths, rows)
    step_load(paths)
    step_staging_and_quality(paths)
    step_features(paths)
    return step_train(paths, log_to_mlflow, **search_kwargs)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--rows", type=int, help="override the number of rows per segment")
    parser.add_argument("--no-mlflow", action="store_true", help="do not log to MLflow")
    args = parser.parse_args()
    print(json.dumps(run_all(rows=args.rows, log_to_mlflow=not args.no_mlflow), indent=2, default=str))
