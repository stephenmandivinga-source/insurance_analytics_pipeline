-- Gold fact_commissions: current commission structure versions per (policy_number, agent_id).
CREATE OR REFRESH MATERIALIZED VIEW insurance.gold.fact_commissions
CLUSTER BY (policy_number)
TBLPROPERTIES (
    'quality'= 'gold',
    'delta.autoOptimize.optimizeWrite' = 'true'
)
AS
SELECT
policy_number,
agent_id, 
commission_rate_percentage,
ingested_at,
__START_AT AS valid_from,
 __END_AT AS valid_to
 FROM insurance.silver.agent_commission_structures
 WHERE __END_AT IS NULL