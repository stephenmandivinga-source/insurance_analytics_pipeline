-- Gold dim_policy: policies SCD2 with product catalog joined on the valid version range.
CREATE OR REFRESH MATERIALIZED VIEW insurance.gold.dim_policy
CLUSTER BY (policy_number)
TBLPROPERTIES (
    'quality' = 'gold',
    'delta.autoOptimize.optimizeWrite' = 'true'
)
AS
SELECT
    p.policy_number,
    p.customer_id,
    p.product_id,
    p.inception_date,
    p.expiry_date,
    p.policy_status,
    p.ingested_at,
    p.__START_AT AS valid_from,
    p.__END_AT AS valid_to,
    pc.product_name,
    pc.line_of_business
FROM insurance.silver.policies AS p
LEFT JOIN insurance.silver.product_catalog AS pc
    ON  p.product_id = pc.product_id
    AND p.__START_AT >= pc.__START_AT
    AND (pc.__END_AT IS NULL OR p.__START_AT < pc.__END_AT)