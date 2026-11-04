"""Plotly HTML report of one clustering run (logged to MLflow by train.py).

One self-contained HTML file (plotly.js is embedded, so it opens offline and
in the MLflow artifact viewer) with:
  - customers projected to 2D (PCA of the scaled features), coloured by cluster
  - cluster x true segment counts: what the adjusted Rand index summarises
  - cluster profiles: average features per cluster
  - feature distributions per cluster
  - the model search: selection score of every trial
"""
import html

import numpy as np
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
from plotly.subplots import make_subplots
from sklearn.decomposition import PCA

from segmentation.config import FEATURES


def _cluster_names(labels) -> pd.Series:
    """Cluster ids as sorted strings (categorical colours, -1 shown as "noise")."""
    return pd.Series(labels).map(lambda c: "noise" if c == -1 else f"cluster {c}")


def projection_figure(X_scaled: np.ndarray, labels, segments) -> go.Figure:
    pca = PCA(n_components=2, random_state=0).fit(X_scaled)
    xy = pca.transform(X_scaled)
    explained = pca.explained_variance_ratio_
    df = pd.DataFrame({"pc1": xy[:, 0], "pc2": xy[:, 1],
                       "cluster": _cluster_names(labels), "segment": segments})
    fig = px.scatter(
        df, x="pc1", y="pc2", color="cluster", hover_data=["segment"], opacity=0.6,
        category_orders={"cluster": sorted(df["cluster"].unique())},
        labels={"pc1": f"PC1 ({explained[0]:.0%} of variance)",
                "pc2": f"PC2 ({explained[1]:.0%} of variance)"},
        title="Customers projected to 2D (PCA of the scaled features)",
    )
    fig.update_traces(marker_size=4)
    return fig


def contingency_figure(labels, segments, ari: float) -> go.Figure:
    table = pd.crosstab(_cluster_names(labels), pd.Series(segments, name="segment"))
    fig = px.imshow(table, text_auto=True, color_continuous_scale="Blues", aspect="auto",
                    labels={"x": "true segment (Fakelake)", "y": "cluster", "color": "customers"},
                    title=f"Clusters vs true segments (adjusted Rand index = {ari:.3f})")
    return fig


def profile_figure(data: pd.DataFrame, labels) -> go.Figure:
    """Average of each feature per cluster. Colour = z-score of that average across
    clusters (features have different units), text = the actual average."""
    means = data[FEATURES].groupby(_cluster_names(labels).values).mean().sort_index()
    z = (means - means.mean()) / means.std(ddof=0).replace(0, 1)
    sizes = pd.Series(_cluster_names(labels)).value_counts()
    fig = go.Figure(go.Heatmap(
        z=z.values, x=FEATURES, y=[f"{c} (n={sizes[c]})" for c in means.index],
        text=means.round(1).values, texttemplate="%{text}",
        colorscale="RdBu", reversescale=True, zmid=0,
        colorbar_title="relative<br>(z-score)",
        hovertemplate="%{y}<br>%{x}: %{text}<extra></extra>",
    ))
    fig.update_layout(title="Cluster profiles: average feature value per cluster",
                      yaxis_autorange="reversed")
    return fig


def distributions_figure(data: pd.DataFrame, labels) -> go.Figure:
    names = _cluster_names(labels)
    order = sorted(names.unique())
    colors = dict(zip(order, px.colors.qualitative.Plotly))
    fig = make_subplots(rows=2, cols=2, subplot_titles=FEATURES)
    for i, feature in enumerate(FEATURES):
        for name in order:
            fig.add_trace(go.Box(y=data.loc[names.values == name, feature], name=name,
                                 marker_color=colors[name], boxpoints=False,
                                 legendgroup=name, showlegend=i == 0),
                          row=i // 2 + 1, col=i % 2 + 1)
    fig.update_layout(title="Feature distributions per cluster", height=650)
    return fig


def search_figure(trials: pd.DataFrame) -> go.Figure:
    """Selection score against the number of clusters found, one line per
    algorithm x scaler. Rejected trials (too much noise, < 2 clusters) have no score."""
    valid = trials[trials["score"].notna()].copy()
    valid["model"] = valid["algorithm"] + " / " + valid["scaler"]
    fig = px.line(valid.sort_values("n_clusters"), x="n_clusters", y="score", color="model",
                  markers=True, hover_data=["params", "silhouette", "noise_fraction"],
                  labels={"n_clusters": "clusters found", "score": "silhouette x (1 - noise)"},
                  title=f"Model search: {len(valid)} valid trials out of {len(trials)}")
    best = valid.loc[valid["score"].idxmax()]
    fig.add_annotation(x=best["n_clusters"], y=best["score"], text=f"best: {best['model']}",
                       showarrow=True, arrowhead=2)
    return fig


def build_report(data: pd.DataFrame, labels, X_scaled: np.ndarray, trials: pd.DataFrame,
                 metrics: dict) -> str:
    """Return the report as a standalone HTML string.

    data: mart.customer_features rows + the `segment` ground-truth column."""
    figures = [
        projection_figure(X_scaled, labels, data["segment"].values),
        contingency_figure(labels, data["segment"].values, metrics["adjusted_rand_index"]),
        profile_figure(data, labels),
        distributions_figure(data, labels),
        search_figure(trials),
    ]
    summary = "".join(
        f"<tr><th>{html.escape(k)}</th><td>{v:.4g}</td></tr>" if isinstance(v, float)
        else f"<tr><th>{html.escape(k)}</th><td>{html.escape(str(v))}</td></tr>"
        for k, v in metrics.items()
    )
    charts = "".join(
        fig.to_html(full_html=False, include_plotlyjs=(i == 0)) for i, fig in enumerate(figures)
    )
    return f"""<!doctype html>
<html><head><meta charset="utf-8"><title>Customer segmentation report</title>
<style>
  body {{ font-family: system-ui, sans-serif; margin: 24px; color: #222; background: #fff; }}
  table {{ border-collapse: collapse; margin-bottom: 24px; }}
  th, td {{ padding: 4px 12px; border-bottom: 1px solid #ddd; text-align: left; }}
</style></head>
<body>
<h1>Customer segmentation report</h1>
<table>{summary}</table>
{charts}
</body></html>"""
