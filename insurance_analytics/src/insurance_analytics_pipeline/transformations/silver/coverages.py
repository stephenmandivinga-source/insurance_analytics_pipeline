# Silver coverages: typed→clean → SCD2 table keyed by coverage_id.
from pyspark import pipelines as dp
from pyspark.sql.functions import col
from transformations.utils.casting import try_cast
from transformations.utils.constraints import get_coverage_rules, apply_rules

@dp.temporary_view(name="coverages_typed_view")
def coverages_typed():
    return (
        spark.readStream.table("insurance.bronze.coverages")
        .select(
            try_cast("CoverageID", "string", alias="coverage_id"),
            try_cast("PolicyNumber", "string", alias="policy_number"),
            try_cast("SUMAssuredZAR", "decimal(18,2)", alias="sum_assured_zar"),
            try_cast("WaitingPeriodMonths", "int", alias="waiting_period_months"),
            col("ingested_at"),
        )
    )

@dp.temporary_view(name="coverages_clean_view")
@apply_rules(get_coverage_rules())
def coverages_clean():
    return spark.readStream.table("coverages_typed_view")

dp.create_streaming_table(
    name="insurance.silver.coverages",
    comment="SCD 2 history of coverages. Grain: one row version per coverage_id; current version has __END_AT IS NULL.",
    cluster_by = ["policy_number"],
    table_properties={
        "quality": "silver",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.enableChangeDataFeed": "true"
    }
)

dp.create_auto_cdc_flow(
    target="insurance.silver.coverages",
    source="coverages_clean_view",
    name="coverages_cdc_flow",
    keys=["coverage_id"],
    sequence_by="ingested_at",
    stored_as_scd_type=2
)