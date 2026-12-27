-- Gold fact_underwriting_events: append-only underwriting decision events keyed by log_id.
CREATE OR REFRESH MATERIALIZED VIEW insurance.gold.
fact_underwriting_events
CLUSTER BY (customer_id)
TBLPROPERTIES(
    'quality' = 'gold',
    'delta.autoOptimize.optimizeWrite' = 'true'
)
AS
SELECT
log_id,
customer_id,
underwriter_risk_score,
underwriting_decision,
ingested_at
FROM
insurance.silver.underwriting_logs