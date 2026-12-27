# Silver claim_assessments: typed→clean (assessment_id dedup under 24h watermark) → append-only table.
from pyspark import pipelines as dp
from pyspark.sql.functions import col
from transformations.utils.casting import try_cast
from transformations.utils.constraints import get_claim_assessments_rules, apply_rules

@dp.temporary_view(name="claim_assessments_typed_view")
def claim_assessments_typed():
    return (
        spark.readStream.table("insurance.bronze.claim_assessments")
        .select(
            try_cast("AssessmentID", "string", alias="assessment_id"),
            try_cast("ClaimID", "string", alias="claim_id"),
            try_cast("AssessorName", "string", alias="assessor_name"),
            try_cast("LiabilityPercentage", "double", alias="liability_percentage"),
            col("ingested_at"),
        )
    )

@dp.temporary_view(name="claim_assessments_clean_view")
@apply_rules(get_claim_assessments_rules())
def claim_assessments_clean():
    return (
        spark.readStream.table("claim_assessments_typed_view")
        .withWatermark("ingested_at", "24 hours")
        .dropDuplicatesWithinWatermark(["assessment_id"])
    )

@dp.table(
    name="insurance.silver.claim_assessments",
    comment="Append-only claim assessment events. Grain: one row per assessment_id (re-deliveries dropped by the clean-view watermark dedup, accounted for in insurance.silver.duplicate_quarantine); events never mutate (no SCD, no Auto CDC).",
    cluster_by=["claim_id"],
    table_properties={
        "quality": "silver",
        "delta.autoOptimize.optimizeWrite": "true"
    }
)
def claim_assessments():
    return spark.readStream.table("claim_assessments_clean_view")
