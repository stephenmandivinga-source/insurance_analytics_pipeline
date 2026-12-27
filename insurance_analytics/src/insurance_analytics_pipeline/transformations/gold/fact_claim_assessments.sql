-- Gold fact_claim_assessments: append-only claim assessment events keyed by assessment_id.
CREATE OR REFRESH MATERIALIZED VIEW insurance.gold.fact_claim_assessments
CLUSTER BY(claim_id)
TBLPROPERTIES (
    'quality' = 'gold',
    'delta.autoOptimize.optimizeWrite' = 'true'
)
AS
SELECT
assessment_id,
claim_id,
assessor_name,
liability_percentage,
ingested_at
FROM insurance.silver.claim_assessments