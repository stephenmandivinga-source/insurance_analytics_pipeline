# Silver quarantine_rate_daily MV: per table/day quarantined vs ingested rows and rate (18-table registry copied here — must NOT import quarantine.py); NULL rate when nothing was ingested.
from functools import reduce

from pyspark import pipelines as dp
from pyspark.sql.functions import col, count, lit, to_date, coalesce

QUARANTINE_TABLES = [
    "policy_holders",
    "policies",
    "coverages",
    "riders_and_endorsements",
    "underwriting_logs",
    "risk_classifications",
    "beneficiaries",
    "policy_status_history",
    "geographic_risk_zones",
    "product_catalog",
    "claim_master",
    "claim_assessments",
    "claim_reserver_ledger",
    "claim_disbursements",
    "premiums_schedule",
    "reinsurance_treaties",
    "reinsurance_retention_limits",
    "agent_commission_structures",
]


@dp.materialized_view(
    name="insurance.silver.quarantine_rate_daily",
    comment="Phase 4 governance monitoring: per silver table and per day, rows quarantined (central_quarantine), rows ingested (silver ingested_at), and the quarantine rate (quarantined/ingested; NULL when nothing was ingested that day). 7-day rolling alerting on top is a SQL alert at a 0.5% threshold.",
    table_properties={"quality": "silver"},
)
def quarantine_rate_daily():
    quarantined = (
        spark.read.table("insurance.silver.central_quarantine")
        .groupBy(col("source_table"), to_date("quarantined_at").alias("quarantine_date"))
        .agg(count(lit(1)).alias("quarantined_rows"))
    )

    def _ingested(table_name):
        return (
            spark.read.table(f"insurance.silver.{table_name}")
            .groupBy(to_date("ingested_at").alias("quarantine_date"))
            .agg(count(lit(1)).alias("ingested_rows"))
            .select(lit(table_name).alias("source_table"), "quarantine_date", "ingested_rows")
        )

    ingested = reduce(lambda arm, rest: arm.unionByName(rest),
                      [_ingested(t) for t in QUARANTINE_TABLES])

    return (
        quarantined.join(ingested, ["source_table", "quarantine_date"], "full_outer")
        .select(
            "source_table",
            "quarantine_date",
            coalesce(col("quarantined_rows"), lit(0)).alias("quarantined_rows"),
            coalesce(col("ingested_rows"), lit(0)).alias("ingested_rows"),
            (col("quarantined_rows").cast("double") / col("ingested_rows")).alias("quarantine_rate"),
        )
    )
