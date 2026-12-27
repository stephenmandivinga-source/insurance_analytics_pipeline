# Silver policies: typed→clean → SCD2 table keyed by policy_number.
from pyspark import pipelines as dp
from pyspark.sql.functions import col
from transformations.utils.casting import try_cast
from transformations.utils.constraints import get_policies_rules, apply_rules

@dp.temporary_view(name="policies_typed_view")
def policies_typed():
    return (
        spark.readStream.table("insurance.bronze.policies")
        .select(
            try_cast("PolicyNumber", "string", alias="policy_number"),
            try_cast("CustomerID", "string", alias="customer_id"),
            try_cast("ProductID", "string", alias="product_id"),
            try_cast("InceptionDate", "date", alias="inception_date"),
            try_cast("ExpiryDate", "date", alias="expiry_date"),
            try_cast("PolicyStatus", "string", alias="policy_status"),
            col("ingested_at"),
        )
    )

@dp.temporary_view(name="policies_clean_view")
@apply_rules(get_policies_rules())
def policies_clean():
    return spark.readStream.table("policies_typed_view")

dp.create_streaming_table(
    name="insurance.silver.policies",
    comment="SCD 2 history of policies. Grain: one row version per policy_number; current version has __END_AT IS NULL.",
    cluster_by = ["policy_number"],
    table_properties={
        "quality": "silver",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.enableChangeDataFeed": "true"
    }
)

dp.create_auto_cdc_flow(
    target="insurance.silver.policies",
    source="policies_clean_view",
    name="policies_cdc_flow",
    keys=["policy_number"],
    sequence_by="ingested_at",
    stored_as_scd_type=2
)