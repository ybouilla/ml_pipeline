import os
import shutil
from dataclasses import dataclass
from pathlib import Path

PACKAGE_DIR = Path(__file__).resolve().parent
REPO_ROOT = PACKAGE_DIR.parent
FAKELAKE_CONFIGS = PACKAGE_DIR / "fakelake"
SQL_DIR = PACKAGE_DIR / "sql"

# Columns of mart.customer_features used for clustering.
# avg_basket (= spend / orders) is kept in the mart for the cluster profiles but
# not clustered on: its heavy tail (900 EUR / 1 order) splits segments
# artificially (ARI 0.89 with it, 1.0 without on the Fakelake segments).
FEATURES = ["annual_spend", "orders_per_year", "age", "days_since_last_order"]


@dataclass(frozen=True)
class Paths:
    """Where the lake lives: raw parquet files + the DuckDB warehouse file."""

    lake_dir: Path

    @property
    def raw_dir(self) -> Path:
        return self.lake_dir / "raw"

    @property
    def warehouse(self) -> Path:
        return self.lake_dir / "warehouse.duckdb"

    @property
    def drift_dir(self) -> Path:
        """Feature snapshots compared by drift.py, and the Evidently report."""
        return self.lake_dir / "drift"

    @property
    def drift_files(self) -> dict[str, str]:
        """Arguments of drift.compute_drift (strings: they cross process boundaries)."""
        return {"reference_path": str(self.drift_dir / "reference.parquet"),
                "current_path": str(self.drift_dir / "current.parquet"),
                "html_path": str(self.drift_dir / "drift_report.html")}

    @property
    def cluster_files(self) -> dict[str, str]:
        """Input and output of the per-cluster Spark job (strings: they cross process boundaries)."""
        clusters_dir = self.lake_dir / "clusters"
        return {"input_path": str(clusters_dir / "customers.parquet"),
                "output_dir": str(clusters_dir / "insights")}

    @property
    def reports_dir(self) -> Path:
        return self.lake_dir / "reports"


def default_paths() -> Paths:
    return Paths(Path(os.environ.get("SEGMENTATION_LAKE_DIR", REPO_ROOT / "lake")))


def find_fakelake() -> str:
    """$FAKELAKE_BIN, else ./fakelake-*/fakelake in the repo, else `fakelake` on PATH."""
    if os.environ.get("FAKELAKE_BIN"):
        return os.environ["FAKELAKE_BIN"]
    local = sorted(REPO_ROOT.glob("fakelake-*/fakelake"))
    if local:
        return str(local[-1])
    found = shutil.which("fakelake")
    if not found:
        raise FileNotFoundError("fakelake binary not found: set FAKELAKE_BIN or put it on PATH")
    return found


def evidently_python() -> str:
    """Python of the Evidently venv (it cannot share Airflow's environment)."""
    return os.environ.get("EVIDENTLY_PYTHON", str(REPO_ROOT / ".venv-evidently" / "bin" / "python"))


def spark_python() -> str:
    """Python of the Spark venv (kept apart from Airflow's pins, like Evidently)."""
    return os.environ.get("SPARK_PYTHON", str(REPO_ROOT / ".venv-spark" / "bin" / "python"))


def default_mlflow_uri() -> str:
    return os.environ.get("MLFLOW_TRACKING_URI", f"sqlite:///{REPO_ROOT / 'mlflow.db'}")
