-- Gold fact_disbursements: append-only claim payment events keyed by disbursement_id.
CREATE OR REFRESH MATERIALIZED VIEW insurance.gold.fact_disbursements
CLUSTER BY (claim_id)
TBLPROPERTIES (
    'quality' = 'gold',
    'delta.autoOptimize.optimizeWrite' = 'true'
)
AS 
SELECT
disbursement_id	,
claim_id,
paid_amount_zar,
disbursement_date,
ingested_at
FROM insurance.silver.claim_disbursements
