-- staging.customers: union of all raw.customers_* segment tables,
-- with explicit types and one row per customer_id.
CREATE SCHEMA IF NOT EXISTS staging;

CREATE OR REPLACE TABLE staging.customers AS
WITH unioned AS (
    {raw_union}
)
SELECT
    CAST(customer_id AS BIGINT)          AS customer_id,
    segment,                                   -- ground truth, for evaluation only
    lower(email)                         AS email,
    CAST(annual_spend AS DOUBLE)         AS annual_spend,
    CAST(orders_per_year AS INTEGER)     AS orders_per_year,
    CAST(age AS INTEGER)                 AS age,
    CAST(days_since_last_order AS INTEGER) AS days_since_last_order,
    CAST(extracted_at AS TIMESTAMP)      AS extracted_at   -- source extraction time (UTC), for freshness
FROM unioned
QUALIFY row_number() OVER (PARTITION BY customer_id ORDER BY customer_id) = 1;
