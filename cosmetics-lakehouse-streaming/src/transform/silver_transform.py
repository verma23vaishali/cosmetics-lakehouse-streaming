"""
Bronze -> Silver.

Silver is the first layer anyone besides the pipeline itself should touch:
typed columns, a validated timestamp, the category taxonomy split out, and
every row guaranteed to have passed the data quality gate
(src/quality/data_quality_checks.py). Rows that fail the gate are written to
a quarantine table with their failure reason(s) attached instead of Silver --
visible for triage, never silently dropped.

Partitioned by event_date so both the Structured Streaming job (small,
frequent Bronze batches) and this batch transform can append/reprocess a
single day without touching the rest of the table.

Usage:
    python -m src.transform.silver_transform
"""

from pyspark.sql.functions import (
    col,
    to_timestamp,
    date_format,
    hour,
    split,
    current_timestamp,
)

from src.utils.spark_session import get_spark
from src.utils.schema import BRONZE_PATH, SILVER_PATH, QUARANTINE_PATH, TABLE_FORMAT
from src.quality.data_quality_checks import run_quality_gate


def transform() -> dict:
    spark = get_spark("cosmetics-silver-transform")

    bronze_df = spark.read.format(TABLE_FORMAT).load(BRONZE_PATH)

    clean_df, quarantined_df, dq_summary = run_quality_gate(bronze_df)

    category_parts = split(col("category_code"), r"\.")

    silver_df = (
        clean_df.withColumn(
            "event_time", to_timestamp(col("event_time"), "yyyy-MM-dd HH:mm:ss 'UTC'")
        )
        .withColumn("event_date", date_format(col("event_time"), "yyyy-MM-dd"))
        .withColumn("event_hour", hour(col("event_time")))
        .withColumn("category_l1", category_parts.getItem(0))
        .withColumn("category_l2", category_parts.getItem(1))
        .withColumn("ingest_ts", current_timestamp())
        .dropDuplicates(
            ["event_time", "event_type", "product_id", "user_id", "user_session"]
        )
        .select(
            "event_time",
            "event_date",
            "event_hour",
            "event_type",
            "product_id",
            "category_id",
            "category_l1",
            "category_l2",
            "brand",
            "price",
            "user_id",
            "user_session",
            "ingest_ts",
        )
    )

    silver_row_count = silver_df.count()

    (
        silver_df.write.format(TABLE_FORMAT)
        .mode("overwrite")
        .partitionBy("event_date")
        .save(SILVER_PATH)
    )

    if quarantined_df.take(1):
        quarantined_df.write.format(TABLE_FORMAT).mode("overwrite").save(
            QUARANTINE_PATH
        )

    result = {
        "silver_rows_written": silver_row_count,
        **dq_summary.to_dict(),
    }
    print(f"[silver-transform] {result}")
    return result


if __name__ == "__main__":
    transform()
