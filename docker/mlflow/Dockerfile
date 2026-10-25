# MLflow tracking server: runs metadata in SQLite, artifacts (models,
# reports) stored by the server itself, both in the /mlflow volume.
FROM python:3.11-slim

ARG MLFLOW_VERSION=3.11.1
RUN pip install --no-cache-dir "mlflow==${MLFLOW_VERSION}"

RUN useradd --create-home --uid 1000 mlflow && mkdir /mlflow && chown mlflow /mlflow
USER mlflow
VOLUME /mlflow
EXPOSE 5000

# --allowed-hosts: the default only accepts localhost and IPs; Airflow calls
# the server by its compose service name.
CMD ["mlflow", "server", "--host", "0.0.0.0", "--port", "5000", \
     "--backend-store-uri", "sqlite:////mlflow/mlflow.db", \
     "--artifacts-destination", "/mlflow/artifacts", \
     "--allowed-hosts", "mlflow,mlflow:5000,localhost,localhost:5000,127.0.0.1,127.0.0.1:5000"]
