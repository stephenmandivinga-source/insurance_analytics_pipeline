-- Gold dim_retention_limit: retention limits SCD2 → own dimension keyed by limit_id (FK treaty_id; 1:N per treaty).
CREATE OR REFRESH MATERIALIZED VIEW insurance.gold.dim_retention_limit
CLUSTER BY (limit_id)
TBLPROPERTIES (
    'quality' = 'gold',
    'delta.autoOptimize.optimizeWrite' = 'true'
)
AS
SELECT
    limit_id,
    treaty_id,
    max_retention_amount_zar,
    ingested_at,
    __START_AT AS valid_from,
    __END_AT AS valid_to
FROM insurance.silver.reinsurance_retention_limits