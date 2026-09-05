"""
Spark Structured Streaming consumer: Kafka topic -> Bronze table.

This is the always-on ingestion path for production: it subscribes to
`cosmetics-shop-events`, parses the JSON envelope produced by
src/kafka_streaming/producer.py, and appends every micro-batch to the Bronze
table using foreachBatch + a checkpoint so restarts resume exactly where they
left off (exactly-once append semantics on the Bronze side).

Records whose JSON payload doesn't even parse against KAFKA_ENVELOPE_SCHEMA
are routed to a dead-letter table (`data/quarantine/kafka_dlq`) instead of
silently dropped or crashing the stream -- a poison-pill message should never
be able to take down ingestion.

Requires a running Kafka broker (docker/docker-compose.yml) and
LAKEHOUSE_FORMAT=delta with Maven Central egress for the Delta + Kafka
packages (see src/utils/spark_session.py). Run with:

    python -m src.kafka_streaming.consumer_bronze_stream
"""

from pyspark.sql import DataFrame
from pyspark.sql.functions import col, from_json, current_timestamp, lit

from src.utils.spark_session import get_spark
from src.utils.schema import (
    KAFKA_ENVELOPE_SCHEMA,
    KAFKA_TOPIC,
    KAFKA_BOOTSTRAP_SERVERS,
    BRONZE_PATH,
    CHECKPOINT_ROOT,
    TABLE_FORMAT,
)


def _write_micro_batch(batch_df: DataFrame, batch_id: int) -> None:
    batch_df.persist()

    parsed = batch_df.withColumn(
        "parsed", from_json(col("json_value"), KAFKA_ENVELOPE_SCHEMA)
    )

    good = (
        parsed.filter(col("parsed").isNotNull())
        .select(
            col("parsed.payload.*"),
            col("parsed.source_file").alias("source_file"),
            col("parsed.produced_at").alias("produced_at"),
            col("kafka_offset"),
            col("kafka_partition"),
        )
        .withColumn("ingest_ts", current_timestamp())
        .withColumn("batch_id", lit(batch_id))
    )

    bad = parsed.filter(col("parsed").isNull()).select(
        col("json_value").alias("raw_value"), col("kafka_offset"), col("kafka_partition")
    ).withColumn("ingest_ts", current_timestamp()).withColumn("batch_id", lit(batch_id))

    good_count = good.count()
    bad_count = bad.count()

    if good_count > 0:
        good.write.format(TABLE_FORMAT).mode("append").save(BRONZE_PATH)
    if bad_count > 0:
        bad.write.format(TABLE_FORMAT).mode("append").save(
            "data/quarantine/kafka_dlq"
        )

    print(
        f"[bronze-stream] batch {batch_id}: {good_count} appended to Bronze, "
        f"{bad_count} routed to Kafka DLQ"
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
