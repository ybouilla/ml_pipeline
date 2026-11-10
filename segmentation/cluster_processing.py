"""Per-cluster processing with Spark: runs process_cluster once per cluster.

Runs in its own venv (.venv-spark, see readme): pyspark is imported inside run(),
so process_cluster can be tested with pandas alone.

To process the clusters differently, change process_cluster and SCHEMA. Cluster
ids are not stable between runs (the algorithm and k can change): logic that
must apply to one business segment first needs a cluster -> segment mapping.
"""
import os
import sys

import pandas as pd

from segmentation.config import FEATURES

# output of process_cluster, in the same column order
SCHEMA = "customer_id long, cluster int, spend_percentile double, atypicality double"

# Spark assigns a cluster to a partition with hash(cluster) % partitions, and two
# clusters in one partition run one after the other. 48 keeps ids 0..7 (k <= 8 in
# autocluster.py) apart; 32 and 64, for example, put clusters 1 and 3 together.
SHUFFLE_PARTITIONS = 48


def process_cluster(customers: pd.DataFrame) -> pd.DataFrame:
    """Score the customers of one cluster, relative to that cluster only.

    spend_percentile: rank of the customer's annual spend, in (0, 1].
    atypicality: largest robust z-score (median / MAD) over the clustering features.
    """
    features = customers[FEATURES]
    median = features.median()
    mad = (features - median).abs().median().replace(0, 1.0)   # 0: over half the values are equal
    robust_z = (features - median) / (1.4826 * mad)            # 1.4826: MAD -> std for normal data
    return pd.DataFrame({
        "customer_id": customers["customer_id"],
        "cluster": customers["cluster"],
        "spend_percentile": customers["annual_spend"].rank(pct=True),
        "atypicality": robust_z.abs().max(axis=1),
    })


def run(repo_root: str, input_path: str, output_dir: str, master: str = "local[*]") -> None:
    """Read the clustered customers, process each cluster, write parquet to output_dir.

    A cluster is processed by one task and must fit in its memory. Customers of
    cluster -1 (DBSCAN noise) are not a segment: they are left out.
    """
    # the Python workers are separate processes: they need the venv and the package too
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYTHONPATH"] = repo_root

    from pyspark.sql import SparkSession

    # Small data: by default Spark merges the shuffle partitions into one, and the
    # clusters run one after the other.
    spark = (SparkSession.builder.master(master).appName("cluster_processing")
             .config("spark.sql.adaptive.coalescePartitions.enabled", "false")
             .config("spark.sql.shuffle.partitions", str(SHUFFLE_PARTITIONS))
             .getOrCreate())
    try:
        (spark.read.parquet(input_path)
              .filter("cluster != -1")
              .groupBy("cluster")
              .applyInPandas(process_cluster, schema=SCHEMA)
              .write.mode("overwrite").parquet(output_dir))
    finally:
        spark.stop()
