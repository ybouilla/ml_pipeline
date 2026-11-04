"""Static checks of the docker setup (docker itself is exercised by the CI `docker` job)."""
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[2]
COMPOSE = yaml.safe_load((ROOT / "docker-compose.yml").read_text())
SERVICES = COMPOSE["services"]


@pytest.mark.parametrize("name", [n for n, s in SERVICES.items() if "build" in s])
def test_every_built_service_has_its_dockerfile(name):
    build = SERVICES[name]["build"]
    assert build["context"] == "."      # Dockerfiles COPY files from the whole repo
    assert (ROOT / build["dockerfile"]).is_file()


def test_dockerfiles_copy_existing_paths():
    for dockerfile in (ROOT / "docker").glob("*/Dockerfile"):
        for line in dockerfile.read_text().splitlines():
            if line.startswith("COPY "):
                sources = [p for p in line.split()[1:-1] if not p.startswith("--")]
                for source in sources:
                    assert (ROOT / source).exists(), f"{dockerfile.parent.name}: {source} not found"


def test_copied_paths_are_not_dockerignored():
    ignored = {line.strip() for line in (ROOT / ".dockerignore").read_text().splitlines()
               if line.strip() and not line.startswith("#")}
    for needed in ("segmentation", "test_airflow", "monitoring", "grafana_dashboards", "docker"):
        assert needed not in ignored


def test_docker_prometheus_scrapes_the_same_jobs_as_local():
    # alert rules filter on job names (up{job="airflow-statsd"})
    local = yaml.safe_load((ROOT / "prometheus-3.12.0.linux-amd64" / "prometheus.yml").read_text()) \
        if (ROOT / "prometheus-3.12.0.linux-amd64" / "prometheus.yml").exists() else None
    docker = yaml.safe_load((ROOT / "docker" / "prometheus" / "prometheus.yml").read_text())
    docker_jobs = {j["job_name"] for j in docker["scrape_configs"]}
    assert "airflow-statsd" in docker_jobs
    if local:
        assert docker_jobs == {j["job_name"] for j in local["scrape_configs"]}
    # targets are compose service names
    targets = {t for j in docker["scrape_configs"] for c in j["static_configs"] for t in c["targets"]}
    assert "statsd-exporter:9102" in targets
    assert docker["alerting"]["alertmanagers"][0]["static_configs"][0]["targets"] == ["alertmanager:9093"]


def test_airflow_sends_metrics_and_runs_to_the_stack():
    env = SERVICES["airflow-scheduler"]["environment"]
    assert env["AIRFLOW__METRICS__STATSD_HOST"] == "statsd-exporter"
    assert env["MLFLOW_TRACKING_URI"] == "http://mlflow:5000"


def test_shell_scripts_have_unix_line_endings():
    for script in (ROOT / "docker").rglob("*.sh"):
        assert b"\r\n" not in script.read_bytes(), script
