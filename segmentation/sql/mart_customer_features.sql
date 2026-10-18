-- mart.customer_features: one row per customer, clustering features only.
-- Customers with a missing feature are left out (they get no cluster).
CREATE SCHEMA IF NOT EXISTS mart;

CREATE OR REPLACE TABLE mart.customer_features AS
SELECT
    customer_id,
    annual_spend,
    orders_per_year,
    age,
    days_since_last_order,
    annual_spend / orders_per_year AS avg_basket
FROM staging.customers
WHERE annual_spend IS NOT NULL
  AND orders_per_year > 0
  AND age IS NOT NULL
  AND days_since_last_order IS NOT NULL;
