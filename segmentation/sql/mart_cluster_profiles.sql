-- mart.cluster_profiles: size and average features of each cluster
-- (what a business user looks at to name the segments).
CREATE OR REPLACE TABLE mart.cluster_profiles AS
SELECT
    c.cluster,
    count(*)                              AS n_customers,
    round(avg(f.annual_spend), 1)         AS avg_annual_spend,
    round(avg(f.orders_per_year), 1)      AS avg_orders_per_year,
    round(avg(f.age), 1)                  AS avg_age,
    round(avg(f.days_since_last_order), 1) AS avg_days_since_last_order,
    round(avg(f.avg_basket), 1)           AS avg_basket
FROM mart.customer_clusters c
JOIN mart.customer_features f USING (customer_id)
GROUP BY c.cluster
ORDER BY c.cluster;
