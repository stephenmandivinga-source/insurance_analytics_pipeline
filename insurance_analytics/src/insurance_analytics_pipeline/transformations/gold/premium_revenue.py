# Pipeline-private gold view (unpublished); promote to @dp.materialized_view insurance.gold.premium_revenue, cluster_by=[line_of_business, geographic_region], when ready.
from pyspark import pipelines as dp
from pyspark.sql.functions import col, count, sum as _sum, avg, max as _max


@dp.temporary_view(name="premium_revenue_gold_view")
def premium_revenue():
    premiums = spark.read.table("insurance.silver.premiums_schedule")
    policies = spark.read.table("insurance.silver.policies").filter("__END_AT IS NULL")
    products = spark.read.table("insurance.silver.product_catalog").filter("__END_AT IS NULL")
    holders = spark.read.table("insurance.silver.policy_holders").filter("__END_AT IS NULL")
    commissions = spark.read.table("insurance.silver.agent_commission_structures").filter("__END_AT IS NULL")
    riders = spark.read.table("insurance.silver.riders_and_endorsements")

    premium_agg = (
        premiums
        .groupBy("policy_number")
        .agg(_sum("expected_amount_zar").alias("total_expected_premium_zar"))
    )

    rider_agg = (
        riders
        .groupBy("policy_number")
        .agg(_sum("additional_premium_zar").alias("total_rider_premium_zar"))
    )

    commission_agg = (
        commissions
        .groupBy("policy_number")
        .agg(_max("commission_rate_percentage").alias("commission_rate_pct"))
    )

    return (
        policies
        .join(products, "product_id", "left")
        .join(holders, "customer_id", "left")
        .join(premium_agg, "policy_number", "left")
        .join(rider_agg, "policy_number", "left")
        .join(commission_agg, "policy_number", "left")
        .withColumn(
            "commission_amount_zar",
            col("total_expected_premium_zar") * col("commission_rate_pct") / 100,
        )
        .withColumn(
            "total_revenue_zar",
            col("total_expected_premium_zar") + col("total_rider_premium_zar"),
        )
        .groupBy("line_of_business", "geographic_region", "product_name")
        .agg(
            count("policy_number").alias("policy_count"),
            _sum("total_expected_premium_zar").alias("total_expected_premium_zar"),
            _sum("total_rider_premium_zar").alias("total_rider_premium_zar"),
            _sum("total_revenue_zar").alias("total_revenue_zar"),
            avg("total_expected_premium_zar").alias("avg_premium_per_policy_zar"),
            _sum("commission_amount_zar").alias("total_commission_zar"),
            avg("commission_rate_pct").alias("avg_commission_rate_pct"),
        )
    )
