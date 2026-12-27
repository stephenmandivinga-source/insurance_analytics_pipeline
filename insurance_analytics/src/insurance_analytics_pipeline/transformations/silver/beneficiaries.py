# Silver beneficiaries: typed→clean → SCD2 table keyed by beneficiary_id.
from pyspark import pipelines as dp
from pyspark.sql.functions import col
from transformations.utils.casting import try_cast
from transformations.utils.constraints import get_beneficiaries_rules, apply_rules

@dp.temporary_view(name="beneficiaries_typed_view")
def beneficiaries_typed():
    return (
        spark.readStream.table("insurance.bronze.beneficiaries")
        .select(
            try_cast("BeneficiaryID", "string", alias="beneficiary_id"),
            try_cast("PolicyNumber", "string", alias="policy_number"),
            try_cast("FirstName", "string", alias="first_name"),
            try_cast("AllocationPercentage", "double", alias="allocation_percentage"),
            col("ingested_at"),
        )
    )

@dp.temporary_view(name="beneficiaries_clean_view")
@apply_rules(get_beneficiaries_rules())
def beneficiaries_clean():
    return spark.readStream.table("beneficiaries_typed_view")

dp.create_streaming_table(
    name="insurance.silver.beneficiaries",
    comment="SCD 2 history of beneficiaries. Grain: one row version per beneficiary_id; current version has __END_AT IS NULL.",
    cluster_by = ["policy_number"],
    table_properties={
        "quality": "silver",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.enableChangeDataFeed": "true"
    }
)

dp.create_auto_cdc_flow(
    target="insurance.silver.beneficiaries",
    source="beneficiaries_clean_view",
    name="beneficiaries_cdc_flow",
    keys=["beneficiary_id"],
    sequence_by="ingested_at",
    stored_as_scd_type=2
)