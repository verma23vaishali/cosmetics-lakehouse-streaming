"""
SparkSession factory shared by every job in the pipeline (batch ingest,
streaming consumer, Silver transform, Gold aggregation, feature engineering,
anomaly detection).

Centralizing this keeps Spark + storage-format configuration identical across
jobs, which matters once jobs move from a laptop to a Databricks job cluster.

Storage format: see src/utils/schema.py::TABLE_FORMAT. When TABLE_FORMAT is
"delta" this session is configured with the Delta Lake catalog/extensions and
the Spark-Kafka connector, resolved from Maven Central at cluster start (the
normal path on Databricks/EMR, and how the streaming consumer in
src/kafka_streaming/ is meant to run). When TABLE_FORMAT is "parquet" (the
default for local/CI runs in this repo, where the sandbox has no Maven
Central egress) those packages are skipped and every job reads/writes
partitioned Parquet through the same DataFrame API instead.
"""

from pyspark.sql import SparkSession

from src.utils.schema import TABLE_FORMAT


def get_spark(app_name: str, shuffle_partitions: int = 8) -> SparkSession:
    builder = (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.sql.session.timeZone", "UTC")
        .master("local[*]")
    )

    if TABLE_FORMAT == "delta":
        builder = (
            builder.config(
                "spark.jars.packages",
                "io.delta:delta-spark_2.12:3.2.0,"
                "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1",
            )
            .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
            .config(
                "spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog",
            )
        )

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
