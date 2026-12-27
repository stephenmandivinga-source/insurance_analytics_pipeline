-- Gold fact_premiums: premium schedule events joined to the current policy version (customer_id, product_id).
CREATE OR REFRESH MATERIALIZED VIEW insurance.gold.fact_premiums
CLUSTER BY (policy_number)
TBLPROPERTIES (
    'quality' = 'gold',
    'delta.autoOptimize.optimizeWrite' = 'true'
)
AS
SELECT
    ps.schedule_id,
    ps.policy_number,
    ps.due_date,
    ps.expected_amount_zar,
    ps.ingested_at,
    dp.customer_id,
    dp.product_id
FROM insurance.silver.premiums_schedule AS ps
LEFT JOIN insurance.gold.dim_policy AS dp
    ON  ps.policy_number = dp.policy_number
    AND dp.valid_to IS NULL