# Silver claim_master: typed→clean → SCD2 table keyed by claim_id.
from pyspark import pipelines as dp
from pyspark.sql.functions import col
from transformations.utils.casting import try_cast
from transformations.utils.constraints import get_claim_master_rules, apply_rules

@dp.temporary_view(name="claim_master_typed_view")
def claim_master_typed():
    return (
        spark.readStream.table("insurance.bronze.claim_master")
        .select(
            try_cast("ClaimID", "string", alias="claim_id"),
            try_cast("PolicyNumber", "string", alias="policy_number"),
            try_cast("IncidentDate", "date", alias="incident_date"),
            try_cast("NotificationDate", "date", alias="notification_date"),
            try_cast("CurrentStatus", "string", alias="current_status"),
            col("ingested_at"),
        )
    )

@dp.temporary_view(name="claim_master_clean_view")
@apply_rules(get_claim_master_rules())
def claim_master_clean():
    return spark.readStream.table("claim_master_typed_view")

dp.create_streaming_table(
    name="insurance.silver.claim_master",
    comment="SCD 2 history of claims. Grain: one row version per claim_id; current version has __END_AT IS NULL.",
    cluster_by = ["claim_id"],
    table_properties={
        "quality": "silver",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.enableChangeDataFeed": "true"
    }
)

dp.create_auto_cdc_flow(
    target="insurance.silver.claim_master",
    source="claim_master_clean_view",
    name="claim_master_cdc_flow",
    keys=["claim_id"],
    sequence_by="ingested_at",
    stored_as_scd_type=2
)