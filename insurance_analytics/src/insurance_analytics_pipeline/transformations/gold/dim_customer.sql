-- Gold dim_customer: policy holders SCD2 → dimension with valid_from/valid_to.
CREATE OR REFRESH MATERIALIZED VIEW insurance.gold.dim_customer
CLUSTER BY (customer_id)
TBLPROPERTIES (
  'quality' = 'gold',
  'delta.autoOptimize.optimizeWrite' = 'true'
)
AS SELECT
  customer_id,
  national_id,
  first_name,
  last_name,
  date_of_birth,
  gender,
  geographic_region,
  mobile_number,
  sign_up_date,
  ingested_at,
  __START_AT AS valid_from,
  __END_AT AS valid_to
FROM insurance.silver.policy_holders