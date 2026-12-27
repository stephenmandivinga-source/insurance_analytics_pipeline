# Silver premiums_schedule: typed→clean (schedule_id dedup under 24h watermark) → append-only table.
from pyspark import pipelines as dp
from pyspark.sql.functions import col
from transformations.utils.casting import try_cast
from transformations.utils.constraints import get_premiums_schedule_rules, apply_rules

@dp.temporary_view(name="premiums_schedule_typed_view")
def premiums_schedule_typed():
    return (
        spark.readStream.table("insurance.bronze.premiums_schedule")
        .select(
            try_cast("ScheduleID", "string", alias="schedule_id"),
            try_cast("PolicyNumber", "string", alias="policy_number"),
            try_cast("DueDate", "date", alias="due_date"),
            try_cast("ExpectedAmountZAR", "decimal(18,2)", alias="expected_amount_zar"),
            col("ingested_at"),
        )
    )

@dp.temporary_view(name="premiums_schedule_clean_view")
@apply_rules(get_premiums_schedule_rules())
def premiums_schedule_clean():
    return (
        spark.readStream.table("premiums_schedule_typed_view")
        .withWatermark("ingested_at", "24 hours")
        .dropDuplicatesWithinWatermark(["schedule_id"])
    )

@dp.table(
    name="insurance.silver.premiums_schedule",
    comment="Append-only premium due events. Grain: one row per schedule_id (re-deliveries dropped by the clean-view watermark dedup, accounted for in insurance.silver.duplicate_quarantine); events never mutate (no SCD, no Auto CDC).",
    cluster_by=["policy_number"],
    table_properties={
        "quality": "silver",
        "delta.autoOptimize.optimizeWrite": "true"
    }
)
def premiums_schedule():
    return spark.readStream.table("premiums_schedule_clean_view")
