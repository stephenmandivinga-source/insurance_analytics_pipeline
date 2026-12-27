# Silver duplicate_record_quarantine MV: row-level rejected duplicates per DUPLICATE_UNIQUE_KEYS registry rule (INDEX shape — entity ids + bronze pointers; add rules in constraints.py, not here).
from functools import reduce

from pyspark import pipelines as dp
from pyspark.sql import Window
from pyspark.sql.functions import col, count, first, lit, row_number
from transformations.utils.constraints import DUPLICATE_UNIQUE_KEYS

@dp.materialized_view(
    name="insurance.silver.duplicate_record_quarantine",
    comment="Row-level quarantine of deliveries that violate a cross-row uniqueness rule (DUPLICATE_UNIQUE_KEYS registry in utils/constraints.py): one row per delivery after the first of a duplicated key, INDEX shape (entity ids + bronze pointers; raw values stay in bronze). entity_id != winner_entity_id marks distinct entities colliding on the key; matching ids are re-deliveries. NULL keys and header artifacts are excluded (central_quarantine owns them). Adding a rule is one registry line — no new dataset.",
    table_properties={"quality": "silver"},
)
def duplicate_record_quarantine():
    def _duplicate_records(rule):
        arrival = Window.partitionBy("duplicate_value").orderBy(
            "ingested_at", "file_path", "entity_id"
        )
        whole_key = Window.partitionBy("duplicate_value")
        return (
            spark.read.table(f"insurance.bronze.{rule['table']}")
            .select(
                col(rule["entity"]).cast("string").alias("entity_id"),
                col(rule["key"]).cast("string").alias("duplicate_value"),
                col("ingested_at"),
                col("file_path"),
            )
            .withColumn("delivery_rank", row_number().over(arrival))
            .withColumn("num_deliveries", count(lit(1)).over(whole_key))
            .withColumn("winner_entity_id", first("entity_id").over(arrival))
            .where(
                (col("delivery_rank") > 1)
                & col("duplicate_value").isNotNull()
                & (col("duplicate_value") != rule["key"])
            )
            .select(
                lit(rule["table"]).alias("source_table"),
                lit(rule["label"]).alias("duplicate_column"),
                col("duplicate_value").alias("grain_key"),
                lit(f"duplicate_{rule['label']}").alias("violated_rules"),
                col("ingested_at").alias("quarantined_at"),
                col("entity_id"),
                col("winner_entity_id"),
                col("delivery_rank"),
                col("num_deliveries"),
                col("file_path"),
            )
        )

    arms = [_duplicate_records(rule) for rule in DUPLICATE_UNIQUE_KEYS]
    return reduce(lambda arm, rest: arm.unionByName(rest), arms)