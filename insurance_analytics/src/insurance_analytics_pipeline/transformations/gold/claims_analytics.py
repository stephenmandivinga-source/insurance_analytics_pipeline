# Pipeline-private gold view (unpublished); promote to @dp.materialized_view insurance.gold.claims_analytics, cluster_by=[line_of_business, geographic_region], when ready.
from pyspark import pipelines as dp
from pyspark.sql.functions import col, count, sum as _sum, avg, max as _max, datediff


@dp.temporary_view(name="claims_analytics_gold_view")
def claims_analytics():
    claims = spark.read.table("insurance.silver.claim_master").filter("__END_AT IS NULL")
    policies = spark.read.table("insurance.silver.policies").filter("__END_AT IS NULL")
    products = spark.read.table("insurance.silver.product_catalog").filter("__END_AT IS NULL")
    holders = spark.read.table("insurance.silver.policy_holders").filter("__END_AT IS NULL")

    disbursements = (
        spark.read.table("insurance.silver.claim_disbursements")
        .groupBy("claim_id")
        .agg(
            _sum("paid_amount_zar").alias("total_paid_zar"),
            count("disbursement_id").alias("disbursement_count"),
            _max("disbursement_date").alias("last_disbursement_date"),
        )
    )

    assessments = (
        spark.read.table("insurance.silver.claim_assessments")
        .groupBy("claim_id")
        .agg(
            avg("liability_percentage").alias("avg_liability_pct"),
            count("assessment_id").alias("assessment_count"),
        )
    )

    return (
        claims
        .join(policies, "policy_number", "left")
        .join(products, "product_id", "left")
        .join(holders, "customer_id", "left")
        .join(disbursements, "claim_id", "left")
        .join(assessments, "claim_id", "left")
        .withColumn("notification_lag_days", datediff(col("notification_date"), col("incident_date")))
        .withColumn("processing_days", datediff(col("last_disbursement_date"), col("notification_date")))
        .groupBy("line_of_business", "geographic_region", "current_status")
        .agg(
            count("claim_id").alias("claim_count"),
            _sum("total_paid_zar").alias("total_claims_paid_zar"),
            avg("total_paid_zar").alias("avg_claim_severity_zar"),
            avg("avg_liability_pct").alias("avg_liability_pct"),
            avg("notification_lag_days").alias("avg_notification_lag_days"),
            avg("processing_days").alias("avg_processing_days"),
            count("disbursement_count").alias("claims_with_disbursements"),
        )
    )
