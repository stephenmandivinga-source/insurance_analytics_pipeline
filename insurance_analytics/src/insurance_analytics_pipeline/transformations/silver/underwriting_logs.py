# Silver underwriting_logs: typed→clean (log_id dedup under 24h watermark) → append-only table.
from pyspark import pipelines as dp
from pyspark.sql.functions import col
from transformations.utils.casting import try_cast
from transformations.utils.constraints import get_underwriting_logs_rules, apply_rules

@dp.temporary_view(name="underwriting_logs_typed_view")
def underwriting_logs_typed():
    return (
        spark.readStream.table("insurance.bronze.underwriting_logs")
        .select(
            try_cast("LogID", "int", alias="log_id"),
            try_cast("CustomerID", "string", alias="customer_id"),
            try_cast("UnderwriterRiskScore", "int", alias="underwriter_risk_score"),
            try_cast("UnderwritingDecision", "string", alias="underwriting_decision"),
            col("ingested_at"),
        )
    )

@dp.temporary_view(name="underwriting_logs_clean_view")
@apply_rules(get_underwriting_logs_rules())
def underwriting_logs_clean():
    return (
        spark.readStream.table("underwriting_logs_typed_view")
        .withWatermark("ingested_at", "24 hours")
        .dropDuplicatesWithinWatermark(["log_id"])
    )

@dp.table(
    name="insurance.silver.underwriting_logs",
    comment="Append-only underwriting decisions. Grain: one row per log_id (re-deliveries dropped by the clean-view watermark dedup, accounted for in insurance.silver.duplicate_quarantine); events never mutate (no SCD, no Auto CDC).",
    cluster_by=["customer_id"],
    table_properties={
        "quality": "silver",
        "delta.autoOptimize.optimizeWrite": "true"
    }
)
def underwriting_logs():
    return spark.readStream.table("underwriting_logs_clean_view")
