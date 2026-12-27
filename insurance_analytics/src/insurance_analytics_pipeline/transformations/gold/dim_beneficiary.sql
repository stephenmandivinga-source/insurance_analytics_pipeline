-- Gold dim_beneficiary: beneficiaries SCD2 → dimension with valid_from/valid_to.
CREATE OR REFRESH MATERIALIZED VIEW insurance.gold.dim_beneficiary
CLUSTER BY (beneficiary_id)
TBLPROPERTIES(
    'quality' = 'gold',
    'delta.autoOptimize.optimizeWrite' = 'true'
)
AS
SELECT
beneficiary_id,
policy_number,
first_name,
allocation_percentage,
ingested_at,
__START_AT AS valid_from,
__END_AT AS valid_to
FROM
insurance.silver.beneficiaries
