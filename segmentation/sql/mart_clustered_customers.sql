-- mart.clustered_customers: cluster and features of each customer, the input of
-- the per-cluster Spark job (segmentation/cluster_processing.py).
CREATE OR REPLACE TABLE mart.clustered_customers AS
SELECT
    c.customer_id,
    c.cluster::INTEGER AS cluster,   -- sklearn labels are int32 or int64 depending on the algorithm
    f.annual_spend,
    f.orders_per_year,
    f.age,
    f.days_since_last_order
FROM mart.customer_clusters c
JOIN mart.customer_features f USING (customer_id);
