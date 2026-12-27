# Pipeline-private gold view (unpublished); promote to @dp.materialized_view insurance.gold.operational_kpis, cluster_by=[claim_month], when ready.
from pyspark import pipelines as dp
from pyspark.sql.functions import col, count, sum as _sum, avg, max as _max, datediff, date_format


@dp.temporary_view(name="operational_kpis_gold_view")
def operational_kpis():
    claims = spark.read.table("insurance.silver.claim_master").filter("__END_AT IS NULL")

    disbursements = (
        spark.read.table("insurance.silver.claim_disbursements")
        .groupBy("claim_id")
        .agg(
            _sum("paid_amount_zar").alias("total_paid_zar"),
            count("disbursement_id").alias("disbursement_count"),
            _max("disbursement_date").alias("last_disbursement_date"),
        )
    )

    return (
        claims
        .join(disbursements, "claim_id", "left")
        .withColumn("claim_month", date_format(col("incident_date"), "yyyy-MM"))
        .withColumn(
            "notification_lag_days",
            datediff(col("notification_date"), col("incident_date")),
        )
        .withColumn(
            "processing_days",
            datediff(col("last_disbursement_date"), col("notification_date")),
        )
        .groupBy("claim_month", "current_status")
        .agg(
            count("claim_id").alias("claim_count"),
            avg("processing_days").alias("avg_processing_days"),
            avg("notification_lag_days").alias("avg_notification_lag_days"),
            _sum("total_paid_zar").alias("total_disbursed_zar"),
            avg("disbursement_count").alias("avg_disbursements_per_claim"),
        )
    )
