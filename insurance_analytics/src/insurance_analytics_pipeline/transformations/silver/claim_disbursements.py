# Silver claim_disbursements: typed→clean (disbursement_id dedup under 24h watermark) → append-only table.
from pyspark import pipelines as dp
from pyspark.sql.functions import col
from transformations.utils.casting import try_cast
from transformations.utils.constraints import get_claim_disbursements_rules, apply_rules

@dp.temporary_view(name="claim_disbursements_typed_view")
def claim_disbursements_typed():
    return (
        spark.readStream.table("insurance.bronze.claim_disbursements")
        .select(
            try_cast("DisbursementID", "string", alias="disbursement_id"),
            try_cast("ClaimID", "string", alias="claim_id"),
            try_cast("PaidAmountZAR", "decimal(18,2)", alias="paid_amount_zar"),
            try_cast("DisbursementDate", "date", alias="disbursement_date"),
            col("ingested_at"),
        )
    )

@dp.temporary_view(name="claim_disbursements_clean_view")
@apply_rules(get_claim_disbursements_rules())
def claim_disbursements_clean():
    return (
        spark.readStream.table("claim_disbursements_typed_view")
        .withWatermark("ingested_at", "24 hours")
        .dropDuplicatesWithinWatermark(["disbursement_id"])
    )

@dp.table(
    name="insurance.silver.claim_disbursements",
    comment="Append-only payment events. Grain: one row per disbursement_id (re-deliveries dropped by the clean-view watermark dedup, accounted for in insurance.silver.duplicate_quarantine); events never mutate (no SCD, no Auto CDC).",
    cluster_by=["claim_id"],
    table_properties={
        "quality": "silver",
        "delta.autoOptimize.optimizeWrite": "true"
    }
)
def claim_disbursements():
    return spark.readStream.table("claim_disbursements_clean_view")