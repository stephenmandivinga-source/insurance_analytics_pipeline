-- Gold dim_risk_classification: risk classification SCD2 → dimension with valid_from/valid_to.
CREATE OR REFRESH MATERIALIZED VIEW insurance.gold.dim_risk_classification
CLUSTER BY (risk_class_id)
TBLPROPERTIES (
    'quality' = 'gold',
    'delta.autoOptimize.optimizeWrite' = 'true'
)
AS 
SELECT
risk_class_id,
policy_number,
smoker_status,
ingested_at,
__START_AT AS valid_from,
__END_AT AS valid_to
FROM insurance.silver.risk_classifications