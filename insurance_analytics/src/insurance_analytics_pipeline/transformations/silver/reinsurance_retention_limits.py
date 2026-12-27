# Silver reinsurance_retention_limits: typed→clean → SCD2 table keyed by limit_id.
from pyspark import pipelines as dp
from pyspark.sql.functions import col
from transformations.utils.casting import try_cast
from transformations.utils.constraints import get_reinsurance_retention_limits_rules, apply_rules

@dp.temporary_view(name="reinsurance_retention_limits_typed_view")
def reinsurance_retention_limits_typed():
    return (
        spark.readStream.table("insurance.bronze.reinsurance_retention_limits")
        .select(
            try_cast("LimitID", "string", alias="limit_id"),
            try_cast("TreatyID", "string", alias="treaty_id"),
            try_cast("MaxRetentionAmountZAR", "decimal(18,2)", alias="max_retention_amount_zar"),
            col("ingested_at"),
        )
    )

@dp.temporary_view(name="reinsurance_retention_limits_clean_view")
@apply_rules(get_reinsurance_retention_limits_rules())
def reinsurance_retention_limits_clean():
    return spark.readStream.table("reinsurance_retention_limits_typed_view")

dp.create_streaming_table(
    name="insurance.silver.reinsurance_retention_limits",
    comment="SCD 2 history of reinsurance retention limits. Grain: one row version per limit_id; current version has __END_AT IS NULL.",
    cluster_by = ["treaty_id"],
    table_properties={
        "quality": "silver",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.enableChangeDataFeed": "true"
    }
)

dp.create_auto_cdc_flow(
    target="insurance.silver.reinsurance_retention_limits",
    source="reinsurance_retention_limits_clean_view",
    name="reinsurance_retention_limits_cdc_flow",
    keys=["limit_id"],
    sequence_by="ingested_at",
    stored_as_scd_type=2
)