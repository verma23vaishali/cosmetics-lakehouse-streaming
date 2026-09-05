"""
Feature engineering: Silver events -> one row per browsing session.

These features feed two consumers: the Gold layer's session-level table
(for BI / funnel analysis) and the anomaly detection model
(src/ml/anomaly_detection.py), which flags sessions that don't look like a
human shopping.

Feature groups:
  - volume:     total events, distinct products/categories/brands touched
  - funnel:     view/cart/remove_from_cart/purchase counts, converted flag
  - timing:     session duration, average seconds between events (velocity)
  - monetary:   sum/avg price of viewed items, revenue if purchased
  - behavior:   cart-to-view ratio, purchase-to-cart ratio (abandonment)

Usage:
    python -m src.features.session_features
"""

from pyspark.sql import DataFrame
from pyspark.sql.functions import (
    col,
    count,
    countDistinct,
    sum as _sum,
    avg,
    min as _min,
    max as _max,
    when,
    unix_timestamp,
    round as _round,
)

from src.utils.spark_session import get_spark
from src.utils.schema import SILVER_PATH, TABLE_FORMAT


SESSION_FEATURES_PATH = "data/gold/session_features"


def build_session_features(silver_df: DataFrame) -> DataFrame:
    session_agg = silver_df.groupBy("user_session").agg(
        _min("user_id").alias("user_id"),
        _min("event_time").alias("session_start"),
        _max("event_time").alias("session_end"),
        count("*").alias("total_events"),
        countDistinct("product_id").alias("distinct_products"),
        countDistinct("category_l1").alias("distinct_categories"),
        countDistinct("brand").alias("distinct_brands"),
        _sum(when(col("event_type") == "view", 1).otherwise(0)).alias("view_count"),
        _sum(when(col("event_type") == "cart", 1).otherwise(0)).alias("cart_count"),
        _sum(when(col("event_type") == "remove_from_cart", 1).otherwise(0)).alias(
            "remove_from_cart_count"
        ),
        _sum(when(col("event_type") == "purchase", 1).otherwise(0)).alias(
            "purchase_count"
        ),
        avg(when(col("event_type") == "view", col("price"))).alias(
            "avg_viewed_price"
        ),
        _sum(when(col("event_type") == "purchase", col("price")).otherwise(0.0)).alias(
            "session_revenue"
        ),
    )

    features = (
        session_agg.withColumn(
            "session_duration_sec",
            unix_timestamp(col("session_end")) - unix_timestamp(col("session_start")),
        )
        .withColumn(
            "events_per_minute",
            _round(
                col("total_events")
                / ((col("session_duration_sec") + 1) / 60.0),
                3,
            ),
        )
        .withColumn("converted", (col("purchase_count") > 0).cast("int"))
        .withColumn(
            "cart_to_view_ratio",
            _round(col("cart_count") / (col("view_count") + 1), 4),
        )
        .withColumn(
            "abandonment_ratio",
            _round(
                col("remove_from_cart_count") / (col("cart_count") + 1), 4
            ),
        )
        .withColumn(
            "purchase_to_cart_ratio",
            _round(col("purchase_count") / (col("cart_count") + 1), 4),
        )
    )

    return features


def run() -> int:
    spark = get_spark("cosmetics-session-features")
    silver_df = spark.read.format(TABLE_FORMAT).load(SILVER_PATH)

    features_df = build_session_features(silver_df)
    row_count = features_df.count()

    features_df.write.format(TABLE_FORMAT).mode("overwrite").save(
        SESSION_FEATURES_PATH
    )
    print(f"[session-features] wrote {row_count} session rows to {SESSION_FEATURES_PATH}")
    return row_count


if __name__ == "__main__":
    run()
