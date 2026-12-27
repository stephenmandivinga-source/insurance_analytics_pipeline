-- Gold dim_reinsurance_treaty: treaties SCD2 → dimension keyed by treaty_id (1:N retention limits stay in their own dim).
CREATE OR REFRESH MATERIALIZED VIEW insurance.gold.dim_reinsurance_treaty
CLUSTER BY (treaty_id)
TBLPROPERTIES (
    'quality' = 'gold',
    'delta.autoOptimize.optimizeWrite' = 'true'
)
AS
SELECT
  treaty_id,
  treaty_name,
  reinsurer_name,
  quota_share_percentage,
  ingested_at,
  __START_AT AS valid_from,
  __END_AT AS valid_to
FROM insurance.silver.reinsurance_treaties