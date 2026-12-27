# Silver riders_and_endorsements: typed→clean (rider_id dedup under 24h watermark) → append-only table.
from pyspark import pipelines as dp
from pyspark.sql.functions import col
from transformations.utils.casting import try_cast
from transformations.utils.constraints import get_riders_endorsement_rules, apply_rules

@dp.temporary_view(name="riders_and_endorsements_typed_view")
def riders_and_endorsements_typed():
    return (
        spark.readStream.table("insurance.bronze.riders_and_endorsements")
        .select(
            try_cast("RiderID", "string", alias="rider_id"),
            try_cast("PolicyNumber", "string", alias="policy_number"),
            try_cast("RiderType", "string", alias="rider_type"),
            try_cast("AdditionalPremiumZAR", "decimal(18,2)", alias="additional_premium_zar"),
            col("ingested_at"),
        )
    )

@dp.temporary_view(name="riders_and_endorsements_clean_view")
@apply_rules(get_riders_endorsement_rules())
def riders_and_endorsements_clean():
    return (
        spark.readStream.table("riders_and_endorsements_typed_view")
        .withWatermark("ingested_at", "24 hours")
        .dropDuplicatesWithinWatermark(["rider_id"])
    )

@dp.table(
    name="insurance.silver.riders_and_endorsements",
    comment="Append-only riders and endorsements. Grain: one row per rider_id (re-deliveries dropped by the clean-view watermark dedup, accounted for in insurance.silver.duplicate_quarantine); events never mutate (no SCD, no Auto CDC).",
    cluster_by=["policy_number"],
    table_properties={
        "quality": "silver",
        "delta.autoOptimize.optimizeWrite": "true"
    }
)
def riders_and_endorsements():
    return spark.readStream.table("riders_and_endorsements_clean_view")
