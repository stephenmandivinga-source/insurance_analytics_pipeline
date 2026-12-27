# Silver claim_reserver_ledger: typed→clean (reserve_id dedup under 24h watermark) → append-only table.
from pyspark import pipelines as dp
from pyspark.sql.functions import col
from transformations.utils.casting import try_cast
from transformations.utils.constraints import get_claim_reserves_ledger_rules, apply_rules

@dp.temporary_view(name="claim_reserver_ledger_typed_view")
def claim_reserver_ledger_typed():
    return (
        spark.readStream.table("insurance.bronze.claim_reserver_ledger")
        .select(
            try_cast("ReserveID", "int", alias="reserve_id"),
            try_cast("ClaimID", "string", alias="claim_id"),
            try_cast("LastUpdatedTimestamp", "timestamp", alias="last_updated_timestamp"),
            col("ingested_at"),
        )
    )

@dp.temporary_view(name="claim_reserver_ledger_clean_view")
@apply_rules(get_claim_reserves_ledger_rules())
def claim_reserver_ledger_clean():
    return (
        spark.readStream.table("claim_reserver_ledger_typed_view")
        .withWatermark("ingested_at", "24 hours")
        .dropDuplicatesWithinWatermark(["reserve_id"])
    )

@dp.table(
    name="insurance.silver.claim_reserver_ledger",
    comment="Append-only reserve adjustments. Grain: one row per reserve_id (re-deliveries dropped by the clean-view watermark dedup, accounted for in insurance.silver.duplicate_quarantine); events never mutate (no SCD, no Auto CDC).",
    cluster_by=["claim_id"],
    table_properties={
        "quality": "silver",
        "delta.autoOptimize.optimizeWrite": "true"
    }
)
def claim_reserver_ledger():
    return spark.readStream.table("claim_reserver_ledger_clean_view")
