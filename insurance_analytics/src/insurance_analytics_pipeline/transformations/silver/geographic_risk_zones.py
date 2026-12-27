# Silver geographic_risk_zones: typed→clean → SCD1 table keyed by zone_id.
from pyspark import pipelines as dp
from pyspark.sql.functions import col
from transformations.utils.casting import try_cast
from transformations.utils.constraints import get_geographic_risk_zones_rules, apply_rules

@dp.temporary_view(name="geographic_risk_zones_typed_view")
def geographic_risk_zones_typed():
    return (
        spark.readStream.table("insurance.bronze.geographic_risk_zones")
        .select(
            try_cast("ZoneID", "string", alias="zone_id"),
            try_cast("PostalCode", "int", alias="postal_code"),
            try_cast("FloodRiskIndex", "double", alias="flood_risk_index"),
            try_cast("CrimeRiskIndex", "double", alias="crime_risk_index"),
            col("ingested_at"),
        )
    )

@dp.temporary_view(name="geographic_risk_zones_clean_view")
@apply_rules(get_geographic_risk_zones_rules())
def geographic_risk_zones_clean():
    return spark.readStream.table("geographic_risk_zones_typed_view")

dp.create_streaming_table(
    name="insurance.silver.geographic_risk_zones",
    comment="SCD 1 current state of geographic risk zones. Grain: one row per zone_id — latest flood_risk_index/crime_risk_index wins, re-delivered rows are deduplicated. No __START_AT/__END_AT history.",
    cluster_by = ["postal_code"],
    table_properties={
        "quality": "silver",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.enableChangeDataFeed": "true"
    }
)

dp.create_auto_cdc_flow(
    target="insurance.silver.geographic_risk_zones",
    source="geographic_risk_zones_clean_view",
    name="geographic_risk_zones_cdc_flow",
    keys=["zone_id"],
    sequence_by="ingested_at",
    stored_as_scd_type=1
)