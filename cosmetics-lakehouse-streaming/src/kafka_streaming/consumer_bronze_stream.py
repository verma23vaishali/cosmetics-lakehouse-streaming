"""
Spark Structured Streaming consumer: Kafka topic -> Bronze table.

This is the always-on ingestion path for production: it subscribes to
`cosmetics-shop-events`, parses the JSON envelope produced by
src/kafka_streaming/producer.py, and appends every micro-batch to the Bronze
table using foreachBatch + a checkpoint, so a restart resumes from the last
committed batch.

Delivery semantics: foreachBatch on its own is at-least-once. If the job dies
after writing a batch but before the checkpoint commits, Spark runs that batch
again with the same batch_id. Two things stop that creating duplicates:
  - Delta: each write carries (txnAppId, txnVersion=batch_id), so Delta skips
    a batch it has already committed.
  - Parquet has no such feature, so a retry can append duplicates to Bronze.
    The Silver duplicate rule quarantines them, as it does for messages the
    producer itself sent twice.

Records that don't parse against KAFKA_ENVELOPE_SCHEMA (malformed JSON, a value
of the wrong type, or no payload) are routed to a dead-letter table
(`data/quarantine/kafka_dlq`) with the reason and the raw message, instead of
being dropped or crashing the stream.

Requires a running Kafka broker (docker/docker-compose.yml) and
LAKEHOUSE_FORMAT=delta with Maven Central egress for the Delta + Kafka
packages (see src/utils/spark_session.py). Run with:

    python -m src.kafka_streaming.consumer_bronze_stream
"""

from pyspark.sql import DataFrame
from pyspark.sql.functions import col, current_timestamp, from_json, lit, when
from pyspark.sql.types import StringType, StructField, StructType

from src.utils.spark_session import get_spark
from src.utils.schema import (
    KAFKA_ENVELOPE_SCHEMA,
    KAFKA_TOPIC,
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_DLQ_PATH,
    BRONZE_PATH,
    CHECKPOINT_ROOT,
    TABLE_FORMAT,
    to_bronze_table,
)

# Identifies this stream in Delta's transaction log. If the checkpoint is ever
# deleted, batch_id restarts at 0: change this value too, or Delta will treat
# the new batches as already written and skip them.
STREAM_APP_ID = "cosmetics-bronze-stream-v1"

# from_json does not return null for malformed JSON (since Spark 3.0 it returns
# a row of nulls), so ask Spark to put the bad text in this column instead.
_CORRUPT = "_corrupt_record"
_PARSE_SCHEMA = StructType(
    KAFKA_ENVELOPE_SCHEMA.fields + [StructField(_CORRUPT, StringType(), True)]
)


def split_kafka_batch(batch_df: DataFrame):
    """Parse json_value and return (good, bad) DataFrames."""
    parsed = batch_df.withColumn(
        "parsed",
        from_json(
            col("json_value"),
            _PARSE_SCHEMA,
            {"mode": "PERMISSIVE", "columnNameOfCorruptRecord": _CORRUPT},
        ),
    ).withColumn(
        "dlq_reason",
        when(
            col("parsed").isNull() | col(f"parsed.{_CORRUPT}").isNotNull(),
            "malformed_json",
        ).when(col("parsed.payload").isNull(), "missing_payload"),
    )

    good = parsed.filter(col("dlq_reason").isNull()).select(
        "parsed.payload.*",
        "parsed.source_file",
        "parsed.produced_at",
        "kafka_partition",
        "kafka_offset",
    )
    bad = parsed.filter(col("dlq_reason").isNotNull()).select(
        col("json_value").alias("raw_value"),
        "dlq_reason",
        "kafka_partition",
        "kafka_offset",
    )
    return good, bad


def _append(df: DataFrame, path: str, batch_id: int) -> None:
    writer = df.write.format(TABLE_FORMAT).mode("append")
    if TABLE_FORMAT == "delta":
        writer = writer.option("txnAppId", STREAM_APP_ID).option("txnVersion", batch_id)
    writer.save(path)


def _write_micro_batch(batch_df: DataFrame, batch_id: int) -> None:
    batch_df.persist()

    good, bad = split_kafka_batch(batch_df)
    good = to_bronze_table(
        good.withColumn("ingest_ts", current_timestamp()).withColumn(
            "batch_id", lit(batch_id)
        )
    )
    bad = bad.withColumn("ingest_ts", current_timestamp()).withColumn(
        "batch_id", lit(batch_id).cast("long")
    )

    good_count = good.count()
    bad_count = bad.count()

    if good_count > 0:
        _append(good, BRONZE_PATH, batch_id)
    if bad_count > 0:
        _append(bad, KAFKA_DLQ_PATH, batch_id)

    print(
        f"[bronze-stream] batch {batch_id}: {good_count} good rows to Bronze, "
        f"{bad_count} to the dead-letter table"
    )
    batch_df.unpersist()


def run() -> None:
    spark = get_spark("cosmetics-bronze-stream")

    raw_stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .load()
        .selectExpr(
            "CAST(value AS STRING) as json_value",
            "offset as kafka_offset",
            "partition as kafka_partition",
        )
    )

    query = (
        raw_stream.writeStream.foreachBatch(_write_micro_batch)
        .option("checkpointLocation", f"{CHECKPOINT_ROOT}/bronze_stream")
        .trigger(processingTime="10 seconds")
        .start()
    )

    query.awaitTermination()


if __name__ == "__main__":
    run()
