# Silver duplicate_quarantine MV: aggregate duplicate index per silver natural key (one _duplicate_index arm per key, unioned — add arms, not MV blocks); raw duplicates stay in bronze.
from pyspark import pipelines as dp
from pyspark.sql.functions import col, count, lit, max, min

@dp.materialized_view(
    name="insurance.silver.duplicate_quarantine",
    comment="Duplicate quarantine index: one row per grain key delivered more than once to bronze, per silver natural key (append-only business keys + policy_holders national_id). Enforcement (watermark dedup) is best-effort; this MV is the complete audit — raw duplicate rows remain in bronze, whose full delivery history stays computable via change data feed.",
    table_properties={"quality": "silver"}
)
def duplicate_quarantine():
    def _duplicate_index(table_name, id_column):
        return (
            spark.read.table(f"insurance.bronze.{table_name}")
            .groupBy(id_column)
            .agg(
                count("*").alias("num_entries"),
                min("ingested_at").alias("first_ingested_at"),
                max("ingested_at").alias("last_ingested_at"),
            )
            .select(
                lit(table_name).alias("source_table"),
                col(id_column).alias("grain_key"),
                "num_entries",
                "first_ingested_at",
                "last_ingested_at",
            )
            .where(col("num_entries") > 1)
        )

    return (
        _duplicate_index("claim_disbursements", "DisbursementID")
        .unionByName(_duplicate_index("claim_assessments", "AssessmentID"))
        .unionByName(_duplicate_index("claim_reserver_ledger", "ReserveID"))
        .unionByName(_duplicate_index("premiums_schedule", "ScheduleID"))
        .unionByName(_duplicate_index("underwriting_logs", "LogID"))
        .unionByName(_duplicate_index("policy_status_history", "HistoryID"))
        .unionByName(_duplicate_index("riders_and_endorsements", "RiderID"))
        .unionByName(_duplicate_index("policy_holders", "NationalID"))
    )