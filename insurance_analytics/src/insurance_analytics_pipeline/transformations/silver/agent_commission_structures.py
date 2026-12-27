# Silver agent_commission_structures: typed→clean → SCD2 table keyed by (policy_number, agent_id).
from pyspark import pipelines as dp
from pyspark.sql.functions import col
from transformations.utils.casting import try_cast
from transformations.utils.constraints import get_agent_commission_structures_rules, apply_rules

@dp.temporary_view(name="agent_commission_structures_typed_view")
def agent_commission_structures_typed():
    return (
        spark.readStream.table("insurance.bronze.agent_commission_structures")
        .select(
            try_cast("AgentID", "string", alias="agent_id"),
            try_cast("PolicyNumber", "string", alias="policy_number"),
            try_cast("CommissionRatePercentage", "double", alias="commission_rate_percentage"),
            col("ingested_at"),
        )
    )

@dp.temporary_view(name="agent_commission_structures_clean_view")
@apply_rules(get_agent_commission_structures_rules())
def agent_commission_structures_clean():
    return spark.readStream.table("agent_commission_structures_typed_view")

dp.create_streaming_table(
    name="insurance.silver.agent_commission_structures",
    comment="SCD 2 history of agent commission structures. Grain: one row version per (policy_number, agent_id) — a commission rate is set per policy per agent. Current version has __END_AT IS NULL.",
    cluster_by = ["policy_number", "agent_id"],
    table_properties={
        "quality": "silver",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.enableChangeDataFeed": "true"
    }
)

dp.create_auto_cdc_flow(
    target="insurance.silver.agent_commission_structures",
    source="agent_commission_structures_clean_view",
    name="agent_commission_structures_cdc_flow",
    keys=["policy_number", "agent_id"],
    sequence_by="ingested_at",
    stored_as_scd_type=2
)