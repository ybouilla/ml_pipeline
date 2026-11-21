"""Static checks on the monitoring configuration (no running services needed)."""
import json
import re
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[2]
MONITORING = ROOT / "monitoring"
PROVISIONING = MONITORING / "grafana" / "provisioning"


def load_yaml(path):
    with open(path) as f:
        return yaml.safe_load(f)


@pytest.mark.parametrize(
    "path",
    sorted(MONITORING.rglob("*.yml")) + [ROOT / "prometheus-3.12.0.linux-amd64" / "prometheus.yml"],
    ids=lambda p: str(p.relative_to(ROOT)),
)
def test_yaml_is_valid(path):
    assert load_yaml(path) is not None


@pytest.mark.parametrize(
    "path", sorted((ROOT / "grafana_dashboards").glob("*.json")), ids=lambda p: p.name
)
def test_dashboard_json_is_valid(path):
    dashboard = json.loads(path.read_text())
    # classic export: "panels"; Grafana 13 v2 export: "spec.elements"
    panels = dashboard.get("panels") or dashboard.get("spec", {}).get("elements")
    assert panels, "dashboard has no panels"


def test_no_discord_webhook_committed():
    # The webhook URL is a secret: it must only live in monitoring/secrets/ (gitignored).
    pattern = re.compile(r"discord(app)?\.com/api/webhooks/\d+")
    leaks = [
        str(p.relative_to(ROOT))
        for p in ROOT.rglob("*")
        if p.is_file()
        and p.suffix in {".yml", ".yaml", ".json", ".md", ".py", ".ini", ".cfg", ".env"}
        and not {"secrets", ".git", ".venv"} & set(p.parts)
        and pattern.search(p.read_text(errors="ignore"))
    ]
    assert leaks == []


def test_alertmanager_reads_webhook_from_file():
    config = load_yaml(MONITORING / "alertmanager.yml")
    for receiver in config["receivers"]:
        for discord in receiver.get("discord_configs", []):
            assert "webhook_url" not in discord
            assert "webhook_url_file" in discord


def test_grafana_rules_use_provisioned_datasource():
    datasource_uids = {
        ds["uid"] for f in (PROVISIONING / "datasources").glob("*.yml")
        for ds in load_yaml(f)["datasources"]
    }
    rules = load_yaml(PROVISIONING / "alerting" / "rules.yml")

    for group in rules["groups"]:
        for rule in group["rules"]:
            for query in rule["data"]:
                assert query["datasourceUid"] in datasource_uids | {"__expr__"}, rule["title"]
            assert rule["condition"] in {q["refId"] for q in rule["data"]}, rule["title"]


def test_grafana_rules_have_no_dollar_templates():
    # Grafana expands $VARS in provisioning files: {{ $labels.x }} would be broken.
    text = (PROVISIONING / "alerting" / "rules.yml").read_text()
    code = "\n".join(line.split("#", 1)[0] for line in text.splitlines())
    assert "$" not in code


def _loki_rules():
    return [rule for f in sorted((MONITORING / "loki" / "rules").rglob("*.yml"))
            for group in load_yaml(f)["groups"] for rule in group["rules"]]


def test_loki_rules_are_in_the_tenant_folder():
    # with auth disabled Loki's tenant is "fake": the ruler only reads rules/fake/
    files = sorted((MONITORING / "loki" / "rules").rglob("*.yml"))
    assert files and all(f.parent.name == "fake" for f in files)


def test_loki_rules_only_use_labels_created_by_alloy():
    alloy = (MONITORING / "alloy" / "config.alloy").read_text()
    created = set(re.findall(r'target_label\s*=\s*"(\w+)"', alloy)) \
        | set(re.findall(r"(\w+)\s*=\s*\"airflow-[\w-]+\"", alloy)) \
        | set(re.findall(r'stage\.labels\s*\{\s*values\s*=\s*\{\s*(\w+)\s*=', alloy))
    assert {"level", "spark_level"} <= created
    for rule in _loki_rules():
        selectors = re.findall(r"\{([^}]*)\}", rule["expr"])
        used = {m for s in selectors for m in re.findall(r"(\w+)\s*=~?", s)}
        assert used <= created, (rule["alert"], used - created)
        assert rule["labels"]["severity"] in {"critical", "warning", "info"}


def _alloy_regex(group):
    """The stage.regex expression of config.alloy that captures `group`, as a Python regex."""
    alloy = (MONITORING / "alloy" / "config.alloy").read_text()
    for raw in re.findall(r'expression\s*=\s*"((?:[^"\\]|\\.)*)"', alloy):
        expression = json.loads(f'"{raw}"')   # Alloy and JSON strings escape the same way here
        if f"(?P<{group}>" in expression:
            return re.compile(expression)
    raise AssertionError(f"no stage.regex captures {group}")


@pytest.mark.parametrize("line, expected", [
    # Spark through Airflow's subprocess logging (format seen in a real process_clusters run)
    ("[2026-11-10T23:10:09.872+0100] {process_utils.py:191} INFO - 26/11/10 23:10:09 WARN Utils: "
     "Your hostname resolves to a loopback address", "WARN"),
    ("[2026-11-10T23:10:12.001+0100] {process_utils.py:191} INFO - 26/11/10 23:10:12 ERROR Executor: "
     "Exception in task 0.0", "ERROR"),
    # not Spark: no spark_level
    ("[2026-11-10T23:10:05.443+0100] {taskinstance.py:2306} INFO - Starting attempt 1 of 2", None),
    ("[2026-11-10T23:10:08.005+0100] {process_utils.py:191} INFO - WARNING: Using incubator modules", None),
])
def test_alloy_extracts_the_spark_level(line, expected):
    match = _alloy_regex("spark_level").match(line)
    assert (match and match["spark_level"]) == expected


def test_logs_dashboard_uses_provisioned_loki():
    loki_uids = {ds["uid"] for ds in load_yaml(PROVISIONING / "datasources" / "loki.yml")["datasources"]}
    dashboard = json.loads((ROOT / "grafana_dashboards" / "airflow_logs.json").read_text())
    used = {t["datasource"]["uid"] for p in dashboard["panels"] for t in p["targets"]}
    assert used == loki_uids


def test_spark_dashboard_uses_provisioned_datasources():
    uids = {ds["type"]: ds["uid"] for f in (PROVISIONING / "datasources").glob("*.yml")
            for ds in load_yaml(f)["datasources"]}
    dashboard = json.loads((ROOT / "grafana_dashboards" / "spark_cluster_processing.json").read_text())
    for panel in dashboard["panels"]:
        for target in panel["targets"]:
            assert target["datasource"]["uid"] == uids[target["datasource"]["type"]], panel["title"]


def test_grafana_policy_receiver_exists():
    contact_points = {
        cp["name"]
        for cp in load_yaml(PROVISIONING / "alerting" / "contact_points.yml")["contactPoints"]
    }
    for policy in load_yaml(PROVISIONING / "alerting" / "policies.yml")["policies"]:
        assert policy["receiver"] in contact_points
