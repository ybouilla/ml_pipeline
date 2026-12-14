# Data quality: freshness and volume

Drift says the data *looks different*. Freshness and volume say the data is *late* or *incomplete*: a load that stopped half way, a source that sent yesterday's extract again, one segment missing. Clustering, retraining and the dashboard would all run on it without complaining, so the DAG checks it first.

`check_freshness_volume` runs [Great Expectations](https://greatexpectations.io) on `staging.customers`, between `staging_and_quality` and `build_features`. When an expectation fails, the task fails and nothing downstream runs: no features, no scoring, no Spark step, no dashboard update. A stale or partial load never reaches a model.

```
generate_data → load_raw → staging_and_quality → check_freshness_volume → build_features → …
                                                         └→ emit_quality_metrics  (always runs)
```

`staging_and_quality` (`segmentation/quality.py`) keeps the checks on the values themselves: nulls, ranges, duplicates dropped by de-duplication.

## What is checked

| Expectation | Suite | Fails when |
| ----------- | ----- | ---------- |
| `expect_column_values_to_not_be_null(extracted_at)` | `staging_customers` | a row has no extraction time (a file from before the stamp, a broken loader) |
| `expect_column_min_to_be_between(data_age_hours, max 24)` | `staging_customers` | **freshness**: the newest extraction is more than `MAX_DATA_AGE_HOURS` old |
| `expect_column_values_to_be_unique(customer_id)` | `staging_customers` | duplicated customers |
| `expect_table_row_count_to_be_between` | `staging_customers` | **volume**: total rows outside ±30% of the baseline (at least 1 row before there is one) |
| `expect_column_distinct_values_to_equal_set(segment)` | `staging_customers` | a segment appeared or disappeared since the last passing run |
| `expect_column_pair_values_a_to_be_greater_than_b` (row_count ≥ low, high ≥ row_count) | `segment_volumes` | **volume per segment**: one segment outside ±30% of its own baseline |

The per-segment check matters: when one segment collapses to 40% (`premium` 1,223 rows instead of ~3,000), the total only drops 13%, which is inside the total's bounds.

**Freshness** uses `extracted_at`, stamped on every row by `generate_data` (the time the source was extracted, UTC), not the file's modification time, which a copy resets.

**Baseline.** Every check appends its row counts per segment to `monitoring.volume_history` in the warehouse. The baseline is the median of the last 7 *passing* runs, and is used once 3 exist. A failed load is recorded but never enters the baseline, so three partial loads in a row cannot become the new normal.

Thresholds are in `segmentation/config.py`: `MAX_DATA_AGE_HOURS` (24) and `VOLUME_TOLERANCE` (0.3), both overridable by environment variable, and `VOLUME_HISTORY_RUNS` (7) and `VOLUME_MIN_RUNS` (3).

## Results

| Where | What |
| ----- | ---- |
| task log / exception | one line per failed expectation, e.g. `segment_volumes: premium has 1223 rows, expected 2100 to 3900` |
| `lake/reports/data_quality/last_result.json` | summary: rows, data age, expected rows, per-segment bounds, every expectation and its observed value |
| `lake/reports/data_quality/data_docs/index.html` | GX Data Docs: the validation results as HTML |
| Prometheus (via `emit_quality_metrics`) | `airflow_segmentation_data_age_hours`, `_row_count`, `_row_count_expected_min` / `_max`, `_quality_success`, `_quality_failed_expectations` |
| Alerts (`monitoring/rules.yml`) | `SegmentationDataStale` (age > 24 h), `SegmentationVolumeAnomaly` (check failed on fresh data); both critical, to Discord |

Run it alone on the current warehouse:

```shell
.venv-gx/bin/python -m segmentation.expectations
```

## Simulate a failure

With Airflow running and the DAG unpaused (add `--docker` for the docker compose stack, `--dry-run` to only print the command):

```shell
python -m segmentation.faults list               # the faults
python -m segmentation.faults baseline           # 3 clean runs, needed by the volume faults
python -m segmentation.faults trigger stale      # one fault
python -m segmentation.faults random             # blind test: a fault (or none) it does not name
python -m segmentation.faults reveal             # ... and the answer
```

`random` also draws clean runs, to catch an agent that always finds something wrong. Run `baseline` first and let it finish. Answers are written to `~/.ml_pipelines_faults.jsonl` (`FAULTS_ANSWERS`), outside the repo. The run's configuration in Airflow still shows the fault's parameters, so for a fair test do not let the agent read it, nor that file.

Each fault is a set of DAG parameters (all off by default), which also work directly:

| Fault | Trigger | Caught by |
| ----- | ------- | --------- |
| stale data | `airflow dags trigger customer_segmentation --conf '{"age_hours": 30}'` | `data_age_hours` (observed 30.0) |
| partial load | `--conf '{"keep_fraction": 0.5}'` | total row count (7,102 vs 9,800 to 18,201) and every segment |
| one segment collapses | `--conf '{"keep_fraction": 0.4, "partial_segment": "premium"}'` | `segment_volumes` only: premium 1,223 vs 2,100 to 3,900 |

The volume faults need a baseline: run the DAG cleanly 3 times first.

Schema and duplicate faults change the raw files themselves, as a broken upstream export would. They are caught one step earlier, by `staging_and_quality`:

| Fault | `--conf` | Caught by |
| ----- | -------- | --------- |
| missing column | `{"drop_column": "age"}` | the staging SQL: `Binder Error: Column "age" referenced that exists in the SELECT clause - but this column cannot be referenced before it is defined` (DuckDB's message is misleading: the column is missing from the raw tables) |
| missing column, one file | `{"drop_column": "age", "partial_segment": "premium"}` | no schema error: `UNION ALL BY NAME` fills the column with NULL, and the null check fails (`age: 23.0% nulls (max 5%)`) |
| wrong type | `{"text_column": "annual_spend"}` | the cast in staging: `Could not convert string '2122,46…' to DOUBLE` (text with a decimal comma) |
| duplicate records | `{"duplicate_fraction": 0.05}` | the de-duplication check: `680 raw rows dropped by de-duplication: 680 exact copies of another row (records sent twice)` |

`drop_column` accepts email, annual_spend, orders_per_year, age and days_since_last_order; `text_column` the four numeric ones. All of them, like `keep_fraction`, apply to one segment with `partial_segment`. With `{"text_column": "age"}` nothing fails: whole numbers as text ("34") convert cleanly to integers, so the wrong type goes unnoticed.

These are also good scenarios for testing an agent on the pipeline: the evidence is spread over the task log, the JSON summary, the Data Docs, the Prometheus metrics and `monitoring.volume_history`.

## Why a separate venv

Great Expectations 1.25 installs pandas 3.1, while Airflow 2.9's environment has pandas 2.3. So, like Evidently, it runs in `.venv-gx` through `@task.external_python` (`GX_PYTHON` overrides the path). Its `duckdb` must be the same version as Airflow's (1.5.6), since both open `lake/warehouse.duckdb`. `requirements-gx.txt` pins every package. The context is in memory (`mode="ephemeral"`): the suites are rebuilt each run from the baseline, so there is no `gx/` project folder to keep in sync.
