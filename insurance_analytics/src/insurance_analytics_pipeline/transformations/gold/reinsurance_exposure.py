# Pipeline-private gold view (unpublished); promote to @dp.materialized_view insurance.gold.reinsurance_exposure, cluster_by=[treaty_id], when ready.
from pyspark import pipelines as dp
from pyspark.sql.functions import col, sum as _sum, when, lit


@dp.temporary_view(name="reinsurance_exposure_gold_view")
def reinsurance_exposure():
    treaties = spark.read.table("insurance.silver.reinsurance_treaties").filter("__END_AT IS NULL")
    retention_limits = spark.read.table("insurance.silver.reinsurance_retention_limits").filter("__END_AT IS NULL")
    policies = spark.read.table("insurance.silver.policies").filter("__END_AT IS NULL")
    products = spark.read.table("insurance.silver.product_catalog").filter("__END_AT IS NULL")
    coverages = spark.read.table("insurance.silver.coverages").filter("__END_AT IS NULL")

    portfolio_exposure = (
        policies
        .join(products, "product_id", "left")
        .join(coverages, "policy_number", "left")
        .groupBy("line_of_business")
        .agg(_sum("sum_assured_zar").alias("total_sum_assured_zar"))
    )

    retention_agg = (
        retention_limits
        .groupBy("treaty_id")
        .agg(_sum("max_retention_amount_zar").alias("total_max_retention_zar"))
    )

    return (
        treaties
        .join(retention_agg, "treaty_id", "left")
        .crossJoin(portfolio_exposure)
        .withColumn(
            "ceded_amount_zar",
            col("total_sum_assured_zar") * col("quota_share_percentage") / 100,
        )
        .withColumn(
            "net_retention_zar",
            col("total_sum_assured_zar") - col("ceded_amount_zar"),
        )
        .withColumn(
            "retention_utilization_pct",
            when(
                col("total_max_retention_zar") > 0,
                col("net_retention_zar") / col("total_max_retention_zar") * 100,
            ).otherwise(lit(0)),
        )
        .select(
            "treaty_id",
            "treaty_name",
            "reinsurer_name",
            "line_of_business",
            "quota_share_percentage",
            "total_sum_assured_zar",
            "ceded_amount_zar",
            "net_retention_zar",
            "total_max_retention_zar",
            "retention_utilization_pct",
        )
    )
