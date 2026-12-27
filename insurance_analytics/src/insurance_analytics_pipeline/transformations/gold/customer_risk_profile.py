# Pipeline-private gold view (unpublished); promote to @dp.materialized_view insurance.gold.customer_risk_profile, cluster_by=[geographic_region, gender], when ready.
from pyspark import pipelines as dp
from pyspark.sql.functions import (
    col,
    count,
    countDistinct,
    sum as _sum,
    avg,
    max as _max,
    datediff,
    floor,
)


@dp.temporary_view(name="customer_risk_profile_gold_view")
def customer_risk_profile():
    holders = spark.read.table("insurance.silver.policy_holders").filter("__END_AT IS NULL")
    policies = spark.read.table("insurance.silver.policies").filter("__END_AT IS NULL")
    coverages = spark.read.table("insurance.silver.coverages").filter("__END_AT IS NULL")
    risk_classes = spark.read.table("insurance.silver.risk_classifications").filter("__END_AT IS NULL")
    underwriting = spark.read.table("insurance.silver.underwriting_logs")

    policy_risk = (
        policies
        .join(coverages, "policy_number", "left")
        .join(risk_classes, "policy_number", "left")
        .groupBy("customer_id")
        .agg(
            _sum("sum_assured_zar").alias("total_exposure_zar"),
            _max("smoker_status").alias("smoker_status"),
            count("policy_number").alias("policy_count"),
        )
    )

    underwriting_agg = (
        underwriting
        .groupBy("customer_id")
        .agg(
            avg("underwriter_risk_score").alias("avg_risk_score"),
            _max("underwriting_decision").alias("underwriting_decision"),
        )
    )

    return (
        holders
        .join(policy_risk, "customer_id", "left")
        .join(underwriting_agg, "customer_id", "left")
        .withColumn(
            "age_years",
            floor(datediff(col("__START_AT").cast("date"), col("date_of_birth")) / 365),
        )
        .groupBy("geographic_region", "gender", "smoker_status", "underwriting_decision")
        .agg(
            countDistinct("customer_id").alias("customer_count"),
            avg("age_years").alias("avg_age_years"),
            avg("avg_risk_score").alias("avg_risk_score"),
            _sum("total_exposure_zar").alias("total_exposure_zar"),
            avg("total_exposure_zar").alias("avg_exposure_per_customer_zar"),
            avg("policy_count").alias("avg_policies_per_customer"),
        )
    )
