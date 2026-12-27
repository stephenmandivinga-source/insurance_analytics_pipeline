-- Gold dim_product: product catalog SCD2 → dimension with valid_from/valid_to.
CREATE OR REFRESH MATERIALIZED VIEW insurance.gold.dim_product
CLUSTER BY (product_id)
TBLPROPERTIES (
    'quality' = 'gold',
    'delta.autoOptimize.optimizeWrite' = 'true'
)
AS 
SELECT 
product_id,
product_name,
line_of_business,
ingested_at,
__START_AT AS valid_from,
__END_AT AS valid_to
FROM insurance.silver.product_catalog