# Silver policy_holders: typed→clean (national_id dedup under 24h watermark) → SCD2 table keyed by customer_id.
from pyspark import pipelines as dp
from pyspark.sql.functions import col
from transformations.utils.casting import try_cast
from transformations.utils.constraints import get_policy_holder_rules, apply_rules

@dp.temporary_view(name="policy_holders_typed_view")
def policy_holders_typed():
    return (
        spark.readStream.table("insurance.bronze.policy_holders")
        .select(
            try_cast("CustomerID", "string", alias="customer_id"),
            try_cast("NationalID", "string", alias="national_id"),
            try_cast("FirstName", "string", alias="first_name"),
            try_cast("LastName", "string", alias="last_name"),
            try_cast("DateOfBirth", "date", alias="date_of_birth"),
            try_cast("Gender", "string", alias="gender"),
            try_cast("Geographic_Region", "string", alias="geographic_region"),
            try_cast("Mobile_Number", "string", alias="mobile_number"),
            try_cast("SignUpDate", "timestamp", alias="sign_up_date"),
            col("ingested_at"),
        )
    )

@dp.temporary_view(name="policy_holders_clean_view")
@apply_rules(get_policy_holder_rules())
def policy_holders_clean():
    return (
        spark.readStream.table("policy_holders_typed_view")
        .withWatermark("ingested_at", "24 hours")
        .dropDuplicatesWithinWatermark(["national_id"])
    )

dp.create_streaming_table(
    name="insurance.silver.policy_holders",
    comment="SCD 2 history of policy holders. Grain: one row version per customer_id; current version has __END_AT IS NULL.",
    cluster_by = ["customer_id"],
    table_properties={
        "quality": "silver",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.enableChangeDataFeed": "true"
    }
)

dp.create_auto_cdc_flow(
    target="insurance.silver.policy_holders",
    source="policy_holders_clean_view",
    name="policy_holders_cdc_flow",
    keys=["customer_id"],
    sequence_by="ingested_at",
    stored_as_scd_type=2
)