# Silver risk_classifications: typed→clean → SCD2 table keyed by risk_class_id.
from pyspark import pipelines as dp
from pyspark.sql.functions import col
from transformations.utils.casting import try_cast
from transformations.utils.constraints import get_risk_classifications_rules, apply_rules

@dp.temporary_view(name="risk_classifications_typed_view")
def risk_classifications_typed():
    return (
        spark.readStream.table("insurance.bronze.risk_classifications")
        .select(
            try_cast("RiskClassID", "string", alias="risk_class_id"),
            try_cast("PolicyNumber", "string", alias="policy_number"),
            try_cast("SmokerStatus", "string", alias="smoker_status"),
            col("ingested_at"),
        )
    )

@dp.temporary_view(name="risk_classifications_clean_view")
@apply_rules(get_risk_classifications_rules())
def risk_classifications_clean():
    return spark.readStream.table("risk_classifications_typed_view")

dp.create_streaming_table(
    name="insurance.silver.risk_classifications",
    comment="SCD 2 history of risk classifications. Grain: one row version per risk_class_id; current version has __END_AT IS NULL.",
    cluster_by = ["policy_number"],
    table_properties={
        "quality": "silver",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.enableChangeDataFeed": "true"
    }
)

dp.create_auto_cdc_flow(
    target="insurance.silver.risk_classifications",
    source="risk_classifications_clean_view",
    name="risk_classifications_cdc_flow",
    keys=["risk_class_id"],
    sequence_by="ingested_at",
    stored_as_scd_type=2
)