-- Gold dim_geography: geographic risk zones SCD1 → current-state dimension keyed by zone_id.
CREATE OR REFRESH MATERIALIZED VIEW insurance.gold.dim_geography
CLUSTER BY (zone_id)
TBLPROPERTIES (
    'quality' = 'gold',
    'delta.autoOptimize.optimizeWrite' = 'true'
)
AS
SELECT
zone_id,
postal_code,
flood_risk_index,
crime_risk_index,
ingested_at
FROM insurance.silver.geographic_risk_zones