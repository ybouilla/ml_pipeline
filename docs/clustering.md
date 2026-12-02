# 3. Auto-clustering

`segmentation/autocluster.py` tries 2 scalers (standard, robust) × {KMeans, Gaussian mixture, Birch} for k = 2…8, plus DBSCAN with 3 `eps` values (48 trials), and keeps the trial with the best **score = silhouette × (1 − noise fraction)**. The penalty prevents DBSCAN from "winning" by labelling hard points as noise. Every trial is logged to MLflow (`trials.json`).

Current result: GMM, robust scaler, k = 4, silhouette 0.62, **ARI (Adjusted Rank Index) 1.0** (the 4 Fakelake segments are recovered exactly).

Lessons learnt while building it:
- `avg_basket = spend / orders` is in the mart but **not** a clustering feature: its heavy tail (900 € in 1 order) split segments artificially (ARI 0.89 with it).
- The silhouette does not know the truth: with overlapping segments it preferred k = 3 (merging `lapsed` and `occasional`). Always check the ARI when ground truth exists.
- The winning algorithm is not stable, the clusters are: with `random_state=1` Birch wins instead of the Gaussian mixture, with exactly the same clusters (ARI 1.0 between the two). Compare runs with the ARI, not with the algorithm name.

`tests/segmentation/test_model_quality.py` guards this on the full-size data (13,705 customers, ~75 s):

| Check | Fails when |
| ----- | ---------- |
| quality floors | k ≠ 4, ARI vs the true segments < 0.95, or silhouette < 0.5 |
| stability | another `random_state` (1, 2), or an 80% sample of the customers, gives clusters with ARI < 0.9 vs the reference run |
| same data, same clusters | shuffling the rows, or multiplying one feature by 100, changes the clusters (ARI < 0.9) |
| `avg_basket` | it becomes a clustering feature; a second test checks it still lowers the ARI under 0.95, and fails if the data changed so that it no longer does |
