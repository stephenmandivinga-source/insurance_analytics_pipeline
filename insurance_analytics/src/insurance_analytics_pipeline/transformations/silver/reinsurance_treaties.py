# Silver reinsurance_treaties: typed→clean → SCD2 table keyed by treaty_id.
from pyspark import pipelines as dp
from pyspark.sql.functions import col
from transformations.utils.casting import try_cast
from transformations.utils.constraints import get_reinsurance_treaties_rules, apply_rules

@dp.temporary_view(name="reinsurance_treaties_typed_view")
def reinsurance_treaties_typed():
    return (
        spark.readStream.table("insurance.bronze.reinsurance_treaties")
        .select(
            try_cast("TreatyID", "string", alias="treaty_id"),
            try_cast("TreatyName", "string", alias="treaty_name"),
            try_cast("ReinsurerName", "string", alias="reinsurer_name"),
            try_cast("QuotaSharePercentage", "double", alias="quota_share_percentage"),
            col("ingested_at"),
        )
    )

@dp.temporary_view(name="reinsurance_treaties_clean_view")
@apply_rules(get_reinsurance_treaties_rules())
def reinsurance_treaties_clean():
    return spark.readStream.table("reinsurance_treaties_typed_view")

dp.create_streaming_table(
    name="insurance.silver.reinsurance_treaties",
    comment="SCD 2 history of reinsurance treaties. Grain: one row version per treaty_id; current version has __END_AT IS NULL.",
    cluster_by = ["treaty_id"],
    table_properties={
        "quality": "silver",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.enableChangeDataFeed": "true"
    }
)

dp.create_auto_cdc_flow(
    target="insurance.silver.reinsurance_treaties",
    source="reinsurance_treaties_clean_view",
    name="reinsurance_treaties_cdc_flow",
    keys=["treaty_id"],
    sequence_by="ingested_at",
    stored_as_scd_type=2
)