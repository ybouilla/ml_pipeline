import numpy as np
import pandas as pd
import pytest

from segmentation.autocluster import auto_cluster
from segmentation.config import FEATURES
from segmentation.report import atypical_customers_figure, build_insights_report, build_report


@pytest.fixture(scope="module")
def run():
    rng = np.random.default_rng(0)
    centers = rng.uniform(0, 100, size=(3, len(FEATURES)))
    data = pd.DataFrame(np.vstack([c + rng.normal(0, 2, size=(100, len(FEATURES))) for c in centers]),
                        columns=FEATURES)
    data["segment"] = np.repeat(["a", "b", "c"], 100)
    result = auto_cluster(data[FEATURES].to_numpy(), k_range=range(2, 5), dbscan_eps=(0.5,))
    X_scaled = result.model.named_steps["scaler"].transform(data[FEATURES].to_numpy())
    return data, result, X_scaled


def test_report_is_standalone_html_with_all_charts(run):
    data, result, X_scaled = run
    html = build_report(data, result.labels, X_scaled, result.trials_frame(),
                        {"adjusted_rand_index": 1.0, "n_clusters": 3, "algorithm": "kmeans"})

    assert html.startswith("<!doctype html>")
    assert html.count('class="plotly-graph-div"') == 5
    assert html.count("plotly.js v") == 1          # plotly.js embedded once, works offline
    for title in ("projected to 2D", "Clusters vs true segments", "Cluster profiles",
                  "Feature distributions", "Model search"):
        assert title in html


def test_report_handles_dbscan_noise(run):
    data, result, X_scaled = run
    labels = result.labels.copy()
    labels[:5] = -1
    html = build_report(data, labels, X_scaled, result.trials_frame(), {"adjusted_rand_index": 0.9})
    assert "noise" in html


def test_insights_report_is_standalone_html_with_all_charts(run):
    data, _, _ = run
    insights = data[FEATURES].assign(customer_id=range(len(data)), cluster=[0, 1, 2] * 100,
                                     spend_percentile=0.5, atypicality=range(len(data)))
    html = build_insights_report(insights, left_out=3)

    assert html.startswith("<!doctype html>")
    assert html.count('class="plotly-graph-div"') == 3
    assert html.count("plotly.js v") == 1
    assert "<title>Cluster insights report</title>" in html
    assert "<th>left out (noise)</th><td>3</td>" in html
    for title in ("Annual spend by percentile", "Atypicality per cluster",
                  "The 5 most atypical customers of each cluster"):
        assert title in html


def test_atypical_customers_table_covers_every_cluster():
    # cluster 1 is far less atypical: a global top 5 would only show cluster 0
    data = pd.DataFrame({"customer_id": range(20), "cluster": [0] * 10 + [1] * 10,
                         "atypicality": [100.0 + i for i in range(10)] + [float(i) for i in range(10)],
                         "spend_percentile": 0.5, **{f: 1.0 for f in FEATURES}})
    table = atypical_customers_figure(data).data[0]
    assert list(table.cells.values[1]) == [0] * 5 + [1] * 5
    assert list(table.cells.values[2])[:6] == [109.0, 108.0, 107.0, 106.0, 105.0, 9.0]
