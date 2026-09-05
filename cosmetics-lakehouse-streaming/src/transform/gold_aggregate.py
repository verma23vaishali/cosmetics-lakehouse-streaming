"""
Silver -> Gold. Business-facing, pre-aggregated tables meant to be queried
directly by a BI tool (Power BI) or a Databricks SQL warehouse -- no joins or
raw-event scans required at query time.

Tables written under data/gold/:
  daily_funnel          one row per day: view/cart/purchase counts + rates
  hourly_conversion      one row per (date, hour): events + conversion rate
  category_revenue       revenue, purchases, distinct buyers by category/day
  brand_revenue           revenue, purchases, distinct buyers by brand/day
  top_products            best-selling products by revenue and by units
  session_features        (written separately, see src/features/)
  session_anomalies       (written separately, see src/ml/)

Usage:
    python -m src.transform.gold_aggregate
"""

from pyspark.sql.functions import (
    col,
    count,
    countDistinct,
    sum as _sum,
    when,
    round as _round,
)

from src.utils.spark_session import get_spark
from src.utils.schema import SILVER_PATH, TABLE_FORMAT

GOLD_DAILY_FUNNEL = "data/gold/daily_funnel"
GOLD_HOURLY_CONVERSION = "data/gold/hourly_conversion"
GOLD_CATEGORY_REVENUE = "data/gold/category_revenue"
GOLD_BRAND_REVENUE = "data/gold/brand_revenue"
GOLD_TOP_PRODUCTS = "data/gold/top_products"


def build_daily_funnel(silver_df):
    return silver_df.groupBy("event_date").agg(
        _sum(when(col("event_type") == "view", 1).otherwise(0)).alias("views"),
        _sum(when(col("event_type") == "cart", 1).otherwise(0)).alias("carts"),
        _sum(when(col("event_type") == "remove_from_cart", 1).otherwise(0)).alias(
            "removes_from_cart"
        ),
        _sum(when(col("event_type") == "purchase", 1).otherwise(0)).alias(
            "purchases"
        ),
        countDistinct("user_session").alias("sessions"),
        countDistinct("user_id").alias("unique_users"),
        _sum(
            when(col("event_type") == "purchase", col("price")).otherwise(0.0)
        ).alias("revenue"),
    ).withColumn(
        "view_to_cart_rate", _round(col("carts") / col("views"), 4)
    ).withColumn(
        "cart_to_purchase_rate", _round(col("purchases") / col("carts"), 4)
    ).withColumn(
        "view_to_purchase_rate", _round(col("purchases") / col("views"), 4)
    ).orderBy("event_date")


def build_hourly_conversion(silver_df):
    return silver_df.groupBy("event_date", "event_hour").agg(
        _sum(when(col("event_type") == "view", 1).otherwise(0)).alias("views"),
        _sum(when(col("event_type") == "purchase", 1).otherwise(0)).alias(
            "purchases"
        ),
        countDistinct("user_session").alias("sessions"),
    ).withColumn(
        "conversion_rate", _round(col("purchases") / col("views"), 4)
    ).orderBy("event_date", "event_hour")


def build_category_revenue(silver_df):
    return silver_df.filter(col("category_l1").isNotNull()).groupBy(
        "event_date", "category_l1"
    ).agg(
        _sum(
            when(col("event_type") == "purchase", col("price")).otherwise(0.0)
        ).alias("revenue"),
        _sum(when(col("event_type") == "purchase", 1).otherwise(0)).alias(
            "purchases"
        ),
        countDistinct(
            when(col("event_type") == "purchase", col("user_id"))
        ).alias("distinct_buyers"),
    ).orderBy(col("revenue").desc())


def build_brand_revenue(silver_df):
    return silver_df.filter(col("brand").isNotNull()).groupBy(
        "event_date", "brand"
    ).agg(
        _sum(
            when(col("event_type") == "purchase", col("price")).otherwise(0.0)
        ).alias("revenue"),
        _sum(when(col("event_type") == "purchase", 1).otherwise(0)).alias(
            "purchases"
        ),
        countDistinct(
            when(col("event_type") == "purchase", col("user_id"))
        ).alias("distinct_buyers"),
    ).orderBy(col("revenue").desc())


def build_top_products(silver_df, top_n: int = 100):
    purchases = silver_df.filter(col("event_type") == "purchase")
    agg = purchases.groupBy("product_id", "brand", "category_l1").agg(
        _sum("price").alias("revenue"),
        count("*").alias("units_sold"),
    )
    return agg.orderBy(col("revenue").desc()).limit(top_n)


def run() -> dict:
    spark = get_spark("cosmetics-gold-aggregate")
    silver_df = spark.read.format(TABLE_FORMAT).load(SILVER_PATH)
    silver_df.persist()

    tables = {
        GOLD_DAILY_FUNNEL: build_daily_funnel(silver_df),
        GOLD_HOURLY_CONVERSION: build_hourly_conversion(silver_df),
        GOLD_CATEGORY_REVENUE: build_category_revenue(silver_df),
        GOLD_BRAND_REVENUE: build_brand_revenue(silver_df),
        GOLD_TOP_PRODUCTS: build_top_products(silver_df),
    }

    row_counts = {}
    for path, df in tables.items():
        df = df.coalesce(1)
        n = df.count()
        df.write.format(TABLE_FORMAT).mode("overwrite").save(path)
        row_counts[path] = n

    silver_df.unpersist()
    print(f"[gold-aggregate] {row_counts}")
    return row_counts


if __name__ == "__main__":
    run()
