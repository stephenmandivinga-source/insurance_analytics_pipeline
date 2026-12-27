-- Gold dim_rider: riders/endorsements append-only events → dimension keyed by rider_id.
CREATE OR REFRESH MATERIALIZED VIEW insurance.gold.dim_rider
CLUSTER BY(rider_id)
TBLPROPERTIES (
    'quality'= 'gold',
    'delta.autoOptimize.optimizeWrite' = 'true'
)
AS 
SELECT
rider_id,
policy_number,
rider_type,
additional_premium_zar,
ingested_at
FROM
insurance.silver.riders_and_endorsements