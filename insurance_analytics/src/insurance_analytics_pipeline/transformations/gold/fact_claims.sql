-- Gold fact_claims: current claim versions joined to the current policy version (customer_id, product_id).
CREATE OR REFRESH MATERIALIZED VIEW insurance.gold.fact_claims
CLUSTER BY (policy_number)
TBLPROPERTIES (
    'quality' = 'gold',
    'delta.autoOptimize.optimizeWrite' = 'true'
)
AS
SELECT
    cm.claim_id,
    cm.policy_number,
    cm.current_status,
    cm.incident_date,
    cm.notification_date,
    cm.ingested_at,
    dp.customer_id,
    dp.product_id
FROM insurance.silver.claim_master AS cm
LEFT JOIN insurance.gold.dim_policy AS dp
    ON  cm.policy_number = dp.policy_number
    AND dp.valid_to IS NULL
WHERE cm.__END_AT IS NULL