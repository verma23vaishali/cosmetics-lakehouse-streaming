"""
Shared schema definitions and constants for the cosmetics-shop event lakehouse.

The source dataset ("E-Commerce Events History in Cosmetics Shop", Kaggle) is a
raw click-stream export: every row is one user action (view / cart / remove_from_cart
/ purchase) against the shop's REES46 tracking pixel. These schemas are the single
source of truth shared by the Kafka producer, the Structured Streaming job, the
batch ingestion path, and the Silver/Gold transforms so that all four stay in sync.
"""

from pyspark.sql import DataFrame
from pyspark.sql.functions import col, lit
from pyspark.sql.types import (
    IntegerType,
    StructType,
    StructField,
    StringType,
    LongType,
    DoubleType,
    TimestampType,
)

# ---------------------------------------------------------------------------
# Bronze: schema-on-write for the raw event stream (matches the CSV / Kafka
# JSON payload exactly, event_time kept as string so malformed timestamps
# land in Bronze instead of failing ingestion outright).
# ---------------------------------------------------------------------------
BRONZE_EVENT_SCHEMA = StructType(
    [
        StructField("event_time", StringType(), True),
        StructField("event_type", StringType(), True),
        StructField("product_id", LongType(), True),
        StructField("category_id", LongType(), True),
        StructField("category_code", StringType(), True),
        StructField("brand", StringType(), True),
        StructField("price", DoubleType(), True),
        StructField("user_id", LongType(), True),
        StructField("user_session", StringType(), True),
    ]
)

# Kafka producer wraps each raw row plus a small envelope so bad-JSON /
# late-arriving records can be traced back to their source file and offset.
KAFKA_ENVELOPE_SCHEMA = StructType(
    [
        StructField("source_file", StringType(), True),
        StructField("produced_at", StringType(), True),
        StructField("payload", BRONZE_EVENT_SCHEMA, True),
    ]
)

# The Bronze *table*: source columns plus ingestion metadata. Both ingestion
# paths write exactly these columns, so Delta's schema enforcement accepts
# either one. The Kafka columns are null on batch/backfill rows.
BRONZE_TABLE_SCHEMA = StructType(
    BRONZE_EVENT_SCHEMA.fields
    + [
        StructField("source_file", StringType(), True),
        StructField("produced_at", StringType(), True),
        StructField("kafka_partition", IntegerType(), True),
        StructField("kafka_offset", LongType(), True),
        StructField("ingest_ts", TimestampType(), True),
        StructField("batch_id", LongType(), True),
    ]
)


def to_bronze_table(df: DataFrame) -> DataFrame:
    """Put df into the Bronze table's column order and types; absent columns become null."""
    return df.select(
        [
            (col(f.name) if f.name in df.columns else lit(None))
            .cast(f.dataType)
            .alias(f.name)
            for f in BRONZE_TABLE_SCHEMA.fields
        ]
    )


VALID_EVENT_TYPES = {"view", "cart", "remove_from_cart", "purchase"}

# ---------------------------------------------------------------------------
# Silver: typed, deduplicated, quarantine-cleared event table.
# ---------------------------------------------------------------------------
SILVER_EVENT_SCHEMA = StructType(
    [
        StructField("event_time", TimestampType(), True),
        StructField("event_date", StringType(), True),  # partition column, yyyy-MM-dd
        StructField("event_hour", LongType(), True),
        StructField("event_type", StringType(), True),
        StructField("product_id", LongType(), True),
        StructField("category_id", LongType(), True),
        StructField("category_l1", StringType(), True),
        StructField("category_l2", StringType(), True),
        StructField("brand", StringType(), True),
        StructField("price", DoubleType(), True),
        StructField("user_id", LongType(), True),
        StructField("user_session", StringType(), True),
        StructField("ingest_ts", TimestampType(), True),
    ]
)

BRONZE_PATH = "data/bronze/events"
SILVER_PATH = "data/silver/events"
QUARANTINE_PATH = "data/quarantine/events"
KAFKA_DLQ_PATH = "data/quarantine/kafka_dlq"
GOLD_PATH_PREFIX = "data/gold"
CHECKPOINT_ROOT = "data/_checkpoints"

# Storage format toggle. Production target is "delta" (ACID commits, time
# travel, MERGE for late-arriving/duplicate events, schema evolution) running
# on Databricks or EMR where the Delta Lake Maven package is resolvable at
# cluster start. Local/CI runs default to "parquet" (partitioned, same
# DataFrame read/write API) so the pipeline is fully self-contained and does
# not require a Maven Central dependency fetch to run this repo's tests and
# demo. Override with the LAKEHOUSE_FORMAT env var.
import os

TABLE_FORMAT = os.environ.get("LAKEHOUSE_FORMAT", "parquet")

KAFKA_TOPIC = "cosmetics-shop-events"
KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
