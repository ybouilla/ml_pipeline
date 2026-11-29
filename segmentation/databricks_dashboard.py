"""Customer segments dashboard on Databricks (AI/BI dashboard), fed after each run.

    python -m segmentation.databricks_dashboard publish   # tables from the last local run
    python -m segmentation.databricks_dashboard deploy    # create / update the dashboard from the repo
    python -m segmentation.databricks_dashboard pull      # save edits made in the Databricks UI to the repo
    python -m segmentation.databricks_dashboard publish-draft   # publish the current draft

publish: after a Databricks run of process_clusters (SPARK_BACKEND=databricks), the
results are in workspace.ml_pipelines.customer_insights. This adds, with the SQL warehouse
(Statement Execution API, no Spark job):
  clustered_customers   features + cluster of every customer (latest run, replaced)
  segment_history       per run and cluster: size, atypical customers, averages (appended)
  run_metrics           per run: model version, silhouette, ARI, drift share (appended)

deploy: databricks/segments_dashboard.lvdash.json (versioned in git) becomes the dashboard
"ML Pipelines · Customer segments" in /Users/<you>/ml_pipelines, then is published.

Each refresh runs SQL on the warehouse: on Free Edition it counts toward the daily quota.
"""
import json
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

from segmentation.config import REPO_ROOT, default_paths
from segmentation.databricks_job import CATALOG, SCHEMA, _workspace_dir, client, ensure_volume

DASHBOARD_FILE = REPO_ROOT / "databricks" / "segments_dashboard.lvdash.json"
DISPLAY_NAME = "ML Pipelines · Customer segments"
ATYPICAL = 2.0     # atypicality above this: the customer stands out in its cluster
T = f"{CATALOG}.{SCHEMA}"


def warehouse_id(w) -> str:
    """DATABRICKS_WAREHOUSE_ID, else the workspace's first SQL warehouse."""
    if os.environ.get("DATABRICKS_WAREHOUSE_ID"):
        return os.environ["DATABRICKS_WAREHOUSE_ID"]
    warehouses = list(w.warehouses.list())
    if not warehouses:
        raise RuntimeError("no SQL warehouse in the workspace (set DATABRICKS_WAREHOUSE_ID)")
    return warehouses[0].id


def sql(w, wid: str, statement: str, timeout_s: int = 600):
    """Run one statement on the warehouse (it starts it if stopped) and wait for the result."""
    from databricks.sdk.service.sql import StatementState

    resp = w.statement_execution.execute_statement(statement=statement, warehouse_id=wid, wait_timeout="50s")
    deadline = time.monotonic() + timeout_s
    while resp.status.state in (StatementState.PENDING, StatementState.RUNNING):
        if time.monotonic() > deadline:
            raise TimeoutError(f"statement still {resp.status.state} after {timeout_s} s")
        time.sleep(3)
        resp = w.statement_execution.get_statement(resp.statement_id)
    if resp.status.state != StatementState.SUCCEEDED:
        raise RuntimeError(f"SQL failed ({resp.status.state}): {resp.status.error and resp.status.error.message}"
                           f"\n{statement[:300]}")
    return resp.result.data_array if resp.result else None


def _num(value) -> str:
    return "NULL" if value is None else repr(float(value)) if isinstance(value, float) else str(int(value))


def publish(paths=None, metrics: dict | None = None) -> dict:
    """Load the last run into the dashboard tables. `metrics`: score_clusters' output
    (+ drift_share), when called from the DAG; None from the command line."""
    paths = paths or default_paths()
    metrics = metrics or {}
    w = client()
    wid = warehouse_id(w)
    volume = ensure_volume(w)
    with open(paths.cluster_files["input_path"], "rb") as f:     # features + cluster of every customer
        w.files.upload(f"{volume}/clustered_customers.parquet", f, overwrite=True)

    run_at = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    version = metrics.get("model_version")
    sql(w, wid, f"""CREATE OR REPLACE TABLE {T}.clustered_customers AS
        SELECT * FROM read_files('{volume}/clustered_customers.parquet', format => 'parquet')""")
    sql(w, wid, f"""CREATE TABLE IF NOT EXISTS {T}.segment_history (
        run_at TIMESTAMP, model_version INT, cluster INT, customers BIGINT, atypical_customers BIGINT,
        avg_atypicality DOUBLE, avg_annual_spend DOUBLE, avg_orders_per_year DOUBLE, avg_age DOUBLE,
        avg_days_since_last_order DOUBLE)""")
    sql(w, wid, f"""INSERT INTO {T}.segment_history
        SELECT TIMESTAMP '{run_at}', {_num(version)}, i.cluster, count(*), count_if(i.atypicality > {ATYPICAL}),
               avg(i.atypicality), avg(c.annual_spend), avg(c.orders_per_year), avg(c.age),
               avg(c.days_since_last_order)
        FROM {T}.customer_insights i JOIN {T}.clustered_customers c USING (customer_id, cluster)
        GROUP BY i.cluster""")
    sql(w, wid, f"""CREATE TABLE IF NOT EXISTS {T}.run_metrics (
        run_at TIMESTAMP, model_version INT, customers BIGINT, clusters INT, silhouette DOUBLE,
        adjusted_rand_index DOUBLE, drift_share DOUBLE)""")
    sql(w, wid, f"""INSERT INTO {T}.run_metrics
        SELECT TIMESTAMP '{run_at}', {_num(version)}, count(*), count(DISTINCT cluster),
               {_num(metrics.get('silhouette'))}, {_num(metrics.get('adjusted_rand_index'))},
               {_num(metrics.get('drift_share'))}
        FROM {T}.customer_insights""")
    rows = sql(w, wid, f"SELECT count(*) FROM {T}.segment_history WHERE run_at = TIMESTAMP '{run_at}'")
    return {"run_at": run_at, "clusters": int(rows[0][0]), "warehouse": wid}


def dashboard_definition() -> str:
    """The dashboard JSON, with the catalog and schema filled in."""
    return DASHBOARD_FILE.read_text().replace("__TABLES__", T)


def _find(w):
    folder = _workspace_dir(w)
    for d in w.lakeview.list():    # list() leaves `path` empty: get() each name match for it
        if d.display_name == DISPLAY_NAME and (w.lakeview.get(d.dashboard_id).path or "").startswith(folder):
            return folder, d
    return folder, None


def _remote_definition(w, dashboard_id: str) -> str:
    """The draft as stored in the repo: tables back to __TABLES__, stable formatting."""
    draft = w.lakeview.get(dashboard_id).serialized_dashboard or "{}"
    return json.dumps(json.loads(draft.replace(T, "__TABLES__")), indent=2) + "\n"


def pull() -> dict:
    """Save the dashboard's draft (edited in the Databricks UI) into the repo's JSON file."""
    w = client()
    _, existing = _find(w)
    if not existing:
        raise RuntimeError(f"no dashboard {DISPLAY_NAME!r}: run deploy first")
    DASHBOARD_FILE.write_text(_remote_definition(w, existing.dashboard_id))
    return {"saved": str(DASHBOARD_FILE.relative_to(REPO_ROOT))}


def publish_draft() -> dict:
    """Publish the dashboard's current draft (what the UI's Publish button does)."""
    w = client()
    _, existing = _find(w)
    if not existing:
        raise RuntimeError(f"no dashboard {DISPLAY_NAME!r}: run deploy first")
    pub = w.lakeview.publish(existing.dashboard_id, warehouse_id=warehouse_id(w), embed_credentials=True)
    return {"published": str(pub.revision_create_time)}


def deploy(force: bool = False) -> dict:
    """Create the dashboard (or update it, found by name in the user's folder) and publish it.
    Refuses to overwrite a draft edited in the UI (differs from the repo file) unless force:
    run `pull` first to keep those edits."""
    from databricks.sdk.service.dashboards import Dashboard

    w = client()
    wid = warehouse_id(w)
    folder, existing = _find(w)
    w.workspace.mkdirs(folder)
    if existing and not force:
        remote = json.loads(_remote_definition(w, existing.dashboard_id))
        if remote != json.loads(DASHBOARD_FILE.read_text()):
            raise RuntimeError("the dashboard was edited in Databricks since the last deploy: run "
                               "`pull` to save those edits into the repo first (or deploy --force to discard them)")
    body = Dashboard(display_name=DISPLAY_NAME, serialized_dashboard=dashboard_definition(),
                     warehouse_id=wid, parent_path=folder)
    if existing:
        dash = w.lakeview.update(existing.dashboard_id, dashboard=body)
    else:
        dash = w.lakeview.create(dashboard=body)
    w.lakeview.publish(dash.dashboard_id, warehouse_id=wid, embed_credentials=True)
    host = w.config.host.rstrip("/")
    return {"dashboard_id": dash.dashboard_id, "created": existing is None,
            "url": f"{host}/dashboardsv3/{dash.dashboard_id}/published"}


def check_datasets() -> dict:
    """Run every dataset query of the dashboard on the warehouse: row counts (catches SQL errors)."""
    w = client()
    wid = warehouse_id(w)
    out = {}
    for ds in json.loads(dashboard_definition())["datasets"]:
        query = "".join(ds["queryLines"])
        rows = sql(w, wid, f"SELECT count(*) FROM ({query})")
        out[ds["name"]] = int(rows[0][0])
    return out


if __name__ == "__main__":
    action = sys.argv[1] if len(sys.argv) > 1 else "deploy"
    actions = {"publish": publish, "deploy": lambda: deploy(force="--force" in sys.argv),
               "pull": pull, "publish-draft": publish_draft, "check": check_datasets}
    result = actions[action]()
    print(json.dumps(result, indent=2))
