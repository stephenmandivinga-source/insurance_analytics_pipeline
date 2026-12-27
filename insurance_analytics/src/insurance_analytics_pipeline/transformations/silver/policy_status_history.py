# Silver policy_status_history: typed→clean (history_id dedup under 24h watermark) → append-only table.
from pyspark import pipelines as dp
from pyspark.sql.functions import col
from transformations.utils.casting import try_cast
from transformations.utils.constraints import get_policy_status_history_rules, apply_rules

@dp.temporary_view(name="policy_status_history_typed_view")
def policy_status_history_typed():
    return (
        spark.readStream.table("insurance.bronze.policy_status_history")
        .select(
            try_cast("HistoryID", "int", alias="history_id"),
            try_cast("PolicyNumber", "string", alias="policy_number"),
            try_cast("OldStatus", "string", alias="old_status"),
            try_cast("NewStatus", "string", alias="new_status"),
            try_cast("ChangeTimeStamp", "timestamp", alias="changed_timestamp"),
            col("ingested_at"),
        )
    )

@dp.temporary_view(name="policy_status_history_clean_view")
@apply_rules(get_policy_status_history_rules())
def policy_status_history_clean():
    return (
        spark.readStream.table("policy_status_history_typed_view")
        .withWatermark("ingested_at", "24 hours")
        .dropDuplicatesWithinWatermark(["history_id"])
    )

@dp.table(
    name="insurance.silver.policy_status_history",
    comment="Append-only policy status changes. Grain: one row per history_id (re-deliveries dropped by the clean-view watermark dedup, accounted for in insurance.silver.duplicate_quarantine); events never mutate (no SCD, no Auto CDC).",
    cluster_by=["policy_number"],
    table_properties={
        "quality": "silver",
        "delta.autoOptimize.optimizeWrite": "true"
    }
)
def policy_status_history():
    return spark.readStream.table("policy_status_history_clean_view")
