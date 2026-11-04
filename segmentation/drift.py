"""Data drift of the clustering features, with Evidently.

Compares this run's mart.customer_features (exported to parquet by
pipeline.step_features) with a reference snapshot: the first run's features,
kept until deleted (`rm lake/drift/reference.parquet` to re-baseline).

Evidently cannot be installed next to Airflow 2.9 (conflicting pins), so it
lives in its own venv (.venv-evidently, see readme) and the DAG runs this
module there with @task.external_python. Keep the imports to the standard
library, pandas and evidently: duckdb, sklearn and mlflow are not in that venv.
"""
from pathlib import Path

from segmentation.config import FEATURES   # config.py only uses the standard library

# Wasserstein distance normed by the reference std: same method whatever the
# sample size (Evidently's default switches from K-S p-values to Wasserstein
# at 1000 rows, which would change what the score means). Higher = more drift.
METHOD = "wasserstein"
THRESHOLD = 0.1       # a column drifts when its distance is above this
DRIFT_SHARE = 0.5     # the dataset drifts when at least this share of columns drift


def compute_drift(reference_path: str, current_path: str, html_path: str,
                  features: list[str] = FEATURES) -> dict:
    """Write the Evidently HTML report to html_path and return the drift metrics
    (plain Python types: the dict goes to Airflow XCom)."""
    import pandas as pd
    from evidently import DataDefinition, Dataset, Report
    from evidently.presets import DataDriftPreset

    definition = DataDefinition(numerical_columns=list(features))
    reference = Dataset.from_pandas(pd.read_parquet(reference_path, columns=features),
                                    data_definition=definition)
    current = Dataset.from_pandas(pd.read_parquet(current_path, columns=features),
                                  data_definition=definition)
    report = Report([DataDriftPreset(method=METHOD, threshold=THRESHOLD, drift_share=DRIFT_SHARE)])
    snapshot = report.run(current, reference)

    Path(html_path).parent.mkdir(parents=True, exist_ok=True)
    snapshot.save_html(html_path)

    result = {"columns": {}, "html_path": html_path}
    for metric in snapshot.dict()["metrics"]:
        kind = metric["config"]["type"]
        if kind.endswith(":DriftedColumnsCount"):
            result["drift_share"] = float(metric["value"]["share"])
            result["n_drifted_columns"] = int(metric["value"]["count"])
        elif kind.endswith(":ValueDrift"):
            result["columns"][metric["config"]["column"]] = float(metric["value"])
    result["dataset_drift"] = result["drift_share"] >= DRIFT_SHARE
    return result
