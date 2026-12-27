-- Gold fact_reserve_movements: append-only reserve adjustment events keyed by reserve_id.
CREATE OR REFRESH MATERIALIZED VIEW insurance.gold.fact_reserve_movements
CLUSTER BY (claim_id)
TBLPROPERTIES (
    'quality' = 'gold',
    'delta.autoOptimize.optimizeWrite' = 'true'
)
AS
SELECT
reserve_id,
claim_id,
last_updated_timestamp,
 ingested_at
 FROM insurance.silver.claim_reserver_ledger
