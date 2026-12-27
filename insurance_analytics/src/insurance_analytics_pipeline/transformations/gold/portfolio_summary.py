# Pipeline-private gold view (unpublished); promote to @dp.materialized_view insurance.gold.portfolio_summary, cluster_by=[line_of_business, geographic_region], when ready.
from pyspark import pipelines as dp
from pyspark.sql.functions import col, count, countDistinct, sum as _sum, avg, when


@dp.temporary_view(name="portfolio_summary_gold_view")
def portfolio_summary():
    policies = spark.read.table("insurance.silver.policies").filter("__END_AT IS NULL")
    holders = spark.read.table("insurance.silver.policy_holders").filter("__END_AT IS NULL")
    products = spark.read.table("insurance.silver.product_catalog").filter("__END_AT IS NULL")
    coverages = spark.read.table("insurance.silver.coverages").filter("__END_AT IS NULL")

    return (
        policies
        .join(holders, "customer_id", "left")
        .join(products, "product_id", "left")
        .join(coverages, "policy_number", "left")
        .groupBy("line_of_business", "geographic_region", "policy_status")
        .agg(
            count("policy_number").alias("policy_count"),
            countDistinct("customer_id").alias("unique_customers"),
            _sum("sum_assured_zar").alias("total_sum_assured_zar"),
            avg("sum_assured_zar").alias("avg_sum_assured_zar"),
            _sum(when(col("policy_status") == "Active", 1).otherwise(0)).alias("active_policy_count"),
            _sum(when(col("policy_status") == "Lapsed", 1).otherwise(0)).alias("lapsed_policy_count"),
        )
    )
