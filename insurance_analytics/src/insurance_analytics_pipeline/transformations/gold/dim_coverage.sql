-- Gold dim_coverage: coverages SCD2 → dimension with valid_from/valid_to.
CREATE OR REFRESH MATERIALIZED VIEW insurance.gold.dim_coverage
CLUSTER BY (coverage_id)
TBLPROPERTIES (
    'quality' = 'gold',
    'delta.autoOptimize.optimizeWrite' = 'true'
)
AS 
SELECT
coverage_id,
policy_number,
sum_assured_zar,
waiting_period_months,
ingested_at,
__START_AT AS valid_from,
__END_AT AS valid_to
FROM insurance.silver.coverages