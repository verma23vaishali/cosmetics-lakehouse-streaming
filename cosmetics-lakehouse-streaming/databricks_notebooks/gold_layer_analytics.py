# Databricks notebook source
# MAGIC %md
# MAGIC # Cosmetics Shop Lakehouse — Gold Layer Analytics
# MAGIC
# MAGIC Run on a Databricks job cluster with Unity Catalog access to the
# MAGIC `cosmetics_lakehouse` schema. This notebook is the same logic as
# MAGIC `src/transform/gold_aggregate.py`, adapted to read/write Delta tables
# MAGIC via the workspace catalog instead of local paths, and to use
# MAGIC `display()` for interactive exploration.
# MAGIC
# MAGIC In production this notebook is attached to a Databricks Job that runs
# MAGIC after the `cosmetics_lakehouse_daily` Airflow DAG's `silver_transform`
# MAGIC task succeeds (Airflow triggers it via the Databricks Jobs API).

# COMMAND ----------

# MAGIC %md ## Widgets — parameterize the run date when triggered from Airflow

# COMMAND ----------

dbutils.widgets.text("run_date", "2019-12-01", "Run date (yyyy-MM-dd)")
run_date = dbutils.widgets.get("run_date")

# COMMAND ----------

# MAGIC %md ## Load Silver

# COMMAND ----------

silver_df = spark.read.table("cosmetics_lakehouse.silver.events").filter(
    f"event_date = '{run_date}'"
)
silver_df.cache()
print(f"Silver rows for {run_date}: {silver_df.count():,}")

# COMMAND ----------

# MAGIC %md ## Daily funnel

# COMMAND ----------

from pyspark.sql.functions import col, when, sum as _sum, countDistinct, round as _round

daily_funnel = silver_df.groupBy("event_date").agg(
    _sum(when(col("event_type") == "view", 1).otherwise(0)).alias("views"),
    _sum(when(col("event_type") == "cart", 1).otherwise(0)).alias("carts"),
    _sum(when(col("event_type") == "purchase", 1).otherwise(0)).alias("purchases"),
    countDistinct("user_session").alias("sessions"),
    _sum(when(col("event_type") == "purchase", col("price")).otherwise(0.0)).alias(
        "revenue"
    ),
).withColumn("view_to_purchase_rate", _round(col("purchases") / col("views"), 4))

display(daily_funnel)

# COMMAND ----------

# MAGIC %md ## Revenue by category

# COMMAND ----------

category_revenue = (
    silver_df.filter(col("category_l1").isNotNull())
    .groupBy("category_l1")
    .agg(
        _sum(when(col("event_type") == "purchase", col("price")).otherwise(0.0)).alias(
            "revenue"
        ),
        _sum(when(col("event_type") == "purchase", 1).otherwise(0)).alias("purchases"),
    )
    .orderBy(col("revenue").desc())
)

display(category_revenue)

# COMMAND ----------

# MAGIC %md ## Write Gold tables (Delta, MERGE for idempotent daily reruns)

# COMMAND ----------

(
    daily_funnel.write.format("delta")
    .mode("overwrite")
    .option("replaceWhere", f"event_date = '{run_date}'")
    .partitionBy("event_date")
    .saveAsTable("cosmetics_lakehouse.gold.daily_funnel")
)

(
    category_revenue.withColumn("event_date", silver_df.select("event_date").first()[0])
    .write.format("delta")
    .mode("overwrite")
    .option("replaceWhere", f"event_date = '{run_date}'")
    .partitionBy("event_date")
    .saveAsTable("cosmetics_lakehouse.gold.category_revenue")
)

dbutils.notebook.exit(f"gold_layer_analytics complete for {run_date}")
