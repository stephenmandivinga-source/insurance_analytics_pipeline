-- Gold fact_policy_status_changes: append-only policy status change events keyed by history_id.
CREATE OR REFRESH MATERIALIZED VIEW insurance.gold.
fact_policy_status_changes
CLUSTER BY (policy_number)
TBLPROPERTIES(
    'quality' = 'gold',
    'delta.autoOptimize.optimizeWrite' = 'true'
)
AS 
SELECT
history_id,
policy_number,
old_status,
new_status, 
changed_timestamp, 
ingested_at
FROM
insurance.silver.policy_status_history