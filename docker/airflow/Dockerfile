# Airflow (scheduler + webserver) with everything the segmentation DAG needs:
# DuckDB, scikit-learn, MLflow client, Plotly, the Fakelake binary, and
# Evidently in its own venv (it conflicts with Airflow's pins, see readme),
# and Spark in its own venv with a Java runtime.
#
# Build context = repo root:  docker build -f docker/airflow/Dockerfile .
FROM apache/airflow:2.9.3-python3.11

ARG FAKELAKE_VERSION=1.7.2
# Fakelake publishes no checksum file: same hash as in CI (.github/workflows/build_test.yml)
ARG FAKELAKE_SHA256=5f252657f075c968ef5685694c4df80ba80ee0bc6a95356f220ae07805be6407

USER root
RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-17-jre-headless \
 && apt-get clean \
 && rm -rf /var/lib/apt/lists/*
RUN curl -fsSL -o /tmp/fakelake.tar.gz \
      "https://github.com/soma-smart/Fakelake/releases/download/v${FAKELAKE_VERSION}/fakelake-x86_64-unknown-linux-musl.tar.gz" \
 && echo "${FAKELAKE_SHA256}  /tmp/fakelake.tar.gz" | sha256sum -c - \
 && tar xzf /tmp/fakelake.tar.gz -C /usr/local/bin fakelake \
 && rm /tmp/fakelake.tar.gz \
 && mkdir -p /opt/ml_pipelines/lake \
 && chown -R airflow:root /opt/ml_pipelines
USER airflow

# apache-airflow is repeated so pip keeps the installed version and its pins
# (e.g. SQLAlchemy 1.4) while resolving the extra packages.
COPY docker/airflow/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" -r /tmp/requirements.txt

# Same Python as Airflow: @task.external_python pickles the task arguments.
# Exact pins: evidently 0.7.23 breaks with pandas >= 3.1 (see requirements-evidently.txt).
COPY requirements-evidently.txt /tmp/requirements-evidently.txt
RUN python -m venv /home/airflow/.venv-evidently \
 && /home/airflow/.venv-evidently/bin/pip install --no-cache-dir -r /tmp/requirements-evidently.txt

# Great Expectations (freshness and volume checks): its own venv too. Its duckdb must
# equal Airflow's: both open the warehouse file.
COPY requirements-gx.txt /tmp/requirements-gx.txt
RUN python -m venv /home/airflow/.venv-gx \
 && /home/airflow/.venv-gx/bin/pip install --no-cache-dir -r /tmp/requirements-gx.txt

COPY requirements-spark.txt /tmp/requirements-spark.txt
RUN python -m venv /home/airflow/.venv-spark \
 && /home/airflow/.venv-spark/bin/pip install --no-cache-dir -r /tmp/requirements-spark.txt

COPY --chown=airflow:root segmentation /opt/ml_pipelines/segmentation
COPY --chown=airflow:root airflow /opt/ml_pipelines/airflow
# Drift reference, versioned with DVC: run `dvc pull` before building, or detect_drift
# fails with "drift reference not found" (the folder itself is in git, so the build works).
COPY --chown=airflow:root drift_reference /opt/ml_pipelines/drift_reference
# Sensitive data inventory: read when the DAG is parsed (lineage datasets)
COPY --chown=airflow:root governance /opt/ml_pipelines/governance

ENV FAKELAKE_BIN=/usr/local/bin/fakelake \
    EVIDENTLY_PYTHON=/home/airflow/.venv-evidently/bin/python \
    GX_PYTHON=/home/airflow/.venv-gx/bin/python \
    SPARK_PYTHON=/home/airflow/.venv-spark/bin/python \
    JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64 \
    SEGMENTATION_LAKE_DIR=/opt/ml_pipelines/lake \
    AIRFLOW__CORE__DAGS_FOLDER=/opt/ml_pipelines/airflow \
    AIRFLOW__CORE__LOAD_EXAMPLES=False
