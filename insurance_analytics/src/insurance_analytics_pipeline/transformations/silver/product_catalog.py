# Silver product_catalog: typed→clean → SCD2 table keyed by product_id.
from pyspark import pipelines as dp
from pyspark.sql.functions import col
from transformations.utils.casting import try_cast
from transformations.utils.constraints import get_product_catalog_rules, apply_rules

@dp.temporary_view(name="product_catalog_typed_view")
def product_catalog_typed():
    return (
        spark.readStream.table("insurance.bronze.product_catalog")
        .select(
            try_cast("ProductID", "string", alias="product_id"),
            try_cast("ProductName", "string", alias="product_name"),
            try_cast("LineOfBusiness", "string", alias="line_of_business"),
            col("ingested_at"),
        )
    )

@dp.temporary_view(name="product_catalog_clean_view")
@apply_rules(get_product_catalog_rules())
def product_catalog_clean():
    return spark.readStream.table("product_catalog_typed_view")

dp.create_streaming_table(
    name="insurance.silver.product_catalog",
    comment="SCD 2 history of product catalog. Grain: one row version per product_id; current version has __END_AT IS NULL.",
    cluster_by = ["product_id"],
    table_properties={
        "quality": "silver",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.enableChangeDataFeed": "true"
    }
)

dp.create_auto_cdc_flow(
    target="insurance.silver.product_catalog",
    source="product_catalog_clean_view",
    name="product_catalog_cdc_flow",
    keys=["product_id"],
    sequence_by="ingested_at",
    stored_as_scd_type=2
)