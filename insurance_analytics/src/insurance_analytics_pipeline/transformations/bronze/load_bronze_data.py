# Bronze: registry-driven Auto Loader ingestion of 18 tables from S3 — all columns as string, rescue mode (_rescued_data), CDF + liquid clustering on grain key.
from pyspark import pipelines as dp
from pyspark.sql.functions import col, current_timestamp

source_path = spark.conf.get("source_path")

BRONZE_TABLES = {
    "policy_holders": "CustomerID",
    "policies": "PolicyNumber",
    "coverages": "CoverageID",
    "riders_and_endorsements": "RiderID",
    "underwriting_logs": "LogID",
    "risk_classifications": "RiskClassID",
    "beneficiaries": "BeneficiaryID",
    "policy_status_history": "HistoryID",
    "geographic_risk_zones": "ZoneID",
    "product_catalog": "ProductID",
    "claim_master": "ClaimID",
    "claim_assessments": "AssessmentID",
    "claim_reserver_ledger": "ReserveID",
    "claim_disbursements": "DisbursementID",
    "premiums_schedule": "ScheduleID",
    "reinsurance_treaties": "TreatyID",
    "reinsurance_retention_limits": "LimitID",
    "agent_commission_structures": "AgentID",
}


def read_raw_csv(table_name):
    """Raw Auto Loader CSV read, all-string; _rescued_data keeps unparseable lines in-table."""
    df = (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .option("cloudFiles.inferColumnTypes", "false")
        .option("cloudFiles.schemaEvolutionMode", "rescue")
        .option("cloudFiles.maxFilesPerTrigger", 100)
        .load(f"{source_path}{table_name}/*.csv")
    )
    return (
        df.withColumn("file_path", col("_metadata.file_path"))
        .withColumn("modified_at", col("_metadata.file_modification_time"))
        .withColumn("ingested_at", current_timestamp())
    )


def register_ingestion_pipeline(table_name, cluster_key):
    target = f"insurance.bronze.{table_name}"
    dp.create_streaming_table(
        name=target,
        comment=f"Raw bronze capture of {table_name} from S3 via Auto Loader (CSV, all columns as string; unparseable lines preserved in-table via _rescued_data).",
        cluster_by=[cluster_key],
        table_properties={
            "quality": "bronze",
            "delta.autoOptimize.optimizeWrite": "true",
            "delta.enableChangeDataFeed": "true",
        },
    )

    @dp.append_flow(target=target, name=f"{table_name}_ingest_flow")
    def load_data_into_table():
        return read_raw_csv(table_name)


for table_name, cluster_key in BRONZE_TABLES.items():
    register_ingestion_pipeline(table_name, cluster_key)
