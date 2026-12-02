# 11. Sensitive data and lineage

Two pieces: an **inventory** of the sensitive data, versioned in git, and **lineage** of every task run in [Marquez](https://marquezproject.ai), which together answer audit questions: where does the email go, which runs wrote `staging.customers` and when, where do copies of the customers' data live.

### 11.1 Inventory (`governance/sensitive_data.yml`)

Every dataset the pipeline writes (DuckDB tables and parquet files), every column, its class, its layer and where copies live (`stored_in`: lake, DuckDB file, DVC remote, Airflow image, MLflow for the reports). The data is synthetic, but classified as if it were real.

| Class | Examples | Marquez tag |
| ----- | -------- | ----------- |
| `direct_identifier` | `email` | PII |
| `pseudonymous_id` | `customer_id` | SENSITIVE |
| `quasi_identifier` | `age` | SENSITIVE |
| `personal` | spend, orders, recency, `avg_basket` | SENSITIVE |
| `derived_personal` | `cluster`, `spend_percentile`, `atypicality` (profiling) | SENSITIVE |
| `ground_truth` | `segment` | SENSITIVE |
| `aggregate`, `technical` | `mart.cluster_profiles`, run ids, timestamps | |

Policy: a `direct_identifier` may only appear in the `raw` and `staging` layers; the email never reaches the mart, the exports, the drift reference or the reports.

```shell
python -m segmentation.governance     # every column per class, then the policy check
```

`tests/segmentation/test_governance.py` runs the pipeline on small data and fails when a table or parquet file has a column the inventory does not declare (or declares a column that no longer exists), when a table or parquet output is not declared at all, or when the policy is broken. Adding a column or an output therefore means classifying it.

### 11.2 Lineage in Marquez

![img_marquze](images/Marquez_data_lineage.png)
Each task of the DAG declares what it reads and writes (`inlets` / `outlets`, built by `segmentation.governance.lineage()` from the inventory). Airflow's OpenLineage provider sends them to Marquez at every task run, with each column's class as its schema description (`direct_identifier [PII]`) and a `sensitiveData` facet (layer, classes, `stored_in`).

| What | Where |
| ---- | ----- |
| Marquez UI: lineage graph, datasets with their columns, run history | [http://localhost:3001](http://localhost:3001), namespaces `ml_pipelines` (jobs), `duckdb://warehouse` and `file://ml_pipelines` (datasets) |
| Marquez API | [http://localhost:5002/api/v1/namespaces](http://localhost:5002/api/v1/namespaces) |
| a dataset's columns and classes | `curl "http://localhost:5002/api/v1/namespaces/duckdb%3A%2F%2Fwarehouse/datasets/staging.customers"` |

With Docker compose, Marquez (`marquez-db`, `marquez-api`, `marquez-web`) starts with the stack and Airflow is configured for it.

**Without Docker**, `governance/marquez_local/marquez.sh` runs the same three pieces as your user, with no `sudo`, on the same ports. Everything goes to `~/.local/share/marquez` (`MARQUEZ_LOCAL_HOME`), outside the repo.

| Piece | How |
| ----- | --- |
| API (`:5002`, admin `:5003`) | `marquez-api-0.50.0.jar` from Maven Central (41 MB, SHA-256 checked), run with Java 17+ and `governance/marquez_local/marquez.yml` |
| database (`127.0.0.1:5433`) | its own PostgreSQL cluster, created with the system's server binaries (Ubuntu `postgresql` package, version 12+; `PG_BIN` to use others). Port 5433 leaves 5432 to Airflow's Postgres |
| web UI (`:3001`, optional) | the already-built UI, taken from the official `marquezproject/marquez-web:0.50.0` image without Docker (`fetch_web.py`: Docker Hub's registry over HTTPS, the two needed layers only, about 11 MB, each checked against its SHA-256 digest), served by Node 18 (installed through conda) |

`install-web --build` builds the UI from Marquez's sources instead: about 1 GB of disk while building and about 1.5 GB of free RAM for webpack (it was killed on a WSL with 3.8 GB).

```shell
bash governance/marquez_local/marquez.sh install        # API + database, once
bash governance/marquez_local/marquez.sh install-web    # web UI, once (~11 MB download)
bash governance/marquez_local/marquez.sh start          # then status / stop
bash governance/marquez_local/marquez.sh uninstall      # deletes ~/.local/share/marquez
```
About 300 MB in all (Node 160 MB, API 40 MB, UI 50 MB, database 50 MB). The processes run detached: they keep running after the terminal closes, until `stop` (or WSL shuts down). Logs: `~/.local/share/marquez/logs/` (`api.log`, `postgres.log`, `web.log`). The database listens on 127.0.0.1 only, with Marquez's default `marquez` / `marquez` credentials.

Then, in both cases, install the provider next to Airflow **without** the constraints file (it would downgrade packages MLflow and pydantic need), and point Airflow to Marquez:
```shell
pip install apache-airflow-providers-openlineage==1.9.1 openlineage-python==1.18.0 openlineage-integration-common==1.18.0
export AIRFLOW__OPENLINEAGE__NAMESPACE=ml_pipelines
export AIRFLOW__OPENLINEAGE__TRANSPORT='{"type": "http", "url": "http://localhost:5002", "endpoint": "api/v1/lineage"}'
```
Without a transport, the provider turns itself off; without the provider, the DAG runs without lineage.

Limits:
- **Who opened the data is not recorded**: DuckDB files and parquet have no access log. Lineage audits what the pipeline does, not what people read. Access audits need a database that logs access (Postgres with pgaudit, a cloud warehouse).
- `airflow tasks test` sends only the START event of a run (Airflow skips the success listener in test mode); scheduled or triggered runs send START and COMPLETE. Marquez stores a dataset's columns, and draws the job → dataset edges, from the COMPLETE event: after `tasks test` alone, datasets appear without their columns.
- Marquez's database uses Marquez's default credentials (`marquez` / `marquez`, in its image's configuration). It is not exposed outside the compose network; change it with a custom `MARQUEZ_CONFIG` before any shared deployment.
