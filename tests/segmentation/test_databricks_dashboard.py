"""Databricks dashboard: the definition is valid and coherent; publish's SQL, with a fake warehouse."""
import json
import re

import pytest

pytest.importorskip("databricks.sdk")

from segmentation import databricks_dashboard as dd  # noqa: E402


@pytest.fixture
def definition():
    return json.loads(dd.dashboard_definition())


def test_tables_are_filled_in(definition):
    text = json.dumps(definition)
    assert "__TABLES__" not in text and dd.T in text


def test_every_widget_uses_a_defined_dataset(definition):
    datasets = {d["name"] for d in definition["datasets"]}
    for page in definition["pages"]:
        for item in page["layout"]:
            for q in item["widget"].get("queries", []):
                assert q["query"]["datasetName"] in datasets, item["widget"]["name"]


def test_widget_fields_use_columns_of_their_dataset(definition):
    # the editor names fields after their aggregation ("sum(customers)"): check the
    # `columns` the expression uses instead of the field name
    import re

    queries = {d["name"]: "".join(d["queryLines"]) for d in definition["datasets"]}
    for page in definition["pages"]:
        for item in page["layout"]:
            for q in item["widget"].get("queries", []):
                for f in q["query"]["fields"]:
                    for column in re.findall(r"`([^`]+)`", f["expression"]):
                        assert column in queries[q["query"]["datasetName"]], (item["widget"]["name"], column)


def test_no_count_distinct_of_a_precomputed_count(definition):
    # COUNT(DISTINCT atypical_customers) on one row per segment showed 1 everywhere
    for page in definition["pages"]:
        for item in page["layout"]:
            for q in item["widget"].get("queries", []):
                for f in q["query"]["fields"]:
                    assert not re.search(r"COUNT\(DISTINCT `\w*(customers|count)\w*`\)", f["expression"]), \
                        item["widget"]["name"]


def test_widgets_fit_the_grid_without_overlap(definition):
    # the dashboard editor saves pages on a 12-column grid
    for page in definition["pages"]:
        cells = set()
        for item in page["layout"]:
            p = item["position"]
            assert 0 <= p["x"] and p["x"] + p["width"] <= 12, item["widget"]["name"]
            for x in range(p["x"], p["x"] + p["width"]):
                for y in range(p["y"], p["y"] + p["height"]):
                    assert (x, y) not in cells, f"{item['widget']['name']} overlaps at {(x, y)}"
                    cells.add((x, y))


def test_no_widget_shows_the_average_spend_percentile(definition):
    # it is a rank inside each cluster: its average is ~0.5 everywhere, meaningless
    for d in definition["datasets"]:
        assert "avg(i.spend_percentile)" not in "".join(d["queryLines"]).replace(" ", "")


class FakeWarehouse:
    def __init__(self):
        self.statements = []


def test_publish_appends_history_and_metrics(monkeypatch, tmp_path):
    from segmentation.config import Paths

    statements = []
    monkeypatch.setattr(dd, "client", lambda: type("W", (), {"files": type("F", (), {
        "upload": staticmethod(lambda *a, **k: None)})()})())
    monkeypatch.setattr(dd, "warehouse_id", lambda w: "wh")
    monkeypatch.setattr(dd, "ensure_volume", lambda w: "/Volumes/c/s/v")
    monkeypatch.setattr(dd, "sql", lambda w, wid, s, **k: statements.append(" ".join(s.split())) or [[4]])
    paths = Paths(tmp_path)
    (tmp_path / "clusters").mkdir()
    (tmp_path / "clusters" / "customers.parquet").write_bytes(b"x")

    out = dd.publish(paths, {"model_version": 3, "silhouette": 0.62, "adjusted_rand_index": 1.0, "drift_share": 0.0})
    assert out["clusters"] == 4
    assert any(s.startswith(f"CREATE OR REPLACE TABLE {dd.T}.clustered_customers") for s in statements)
    history = next(s for s in statements if s.startswith(f"INSERT INTO {dd.T}.segment_history"))
    assert "count_if(i.atypicality > 2.0)" in history and ", 3, i.cluster" in history
    metrics = next(s for s in statements if s.startswith(f"INSERT INTO {dd.T}.run_metrics"))
    assert "0.62, 1.0, 0.0" in metrics
    assert not any("DROP" in s or "DELETE" in s for s in statements)   # history is never removed
