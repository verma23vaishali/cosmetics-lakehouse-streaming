"""
Batch ingestion: raw event CSV(s) -> Bronze table.

Two situations use this path instead of the Kafka streaming consumer:

1. Historical backfill. The very first load of a lakehouse is never a
   stream -- you point it at whatever export you already have (here, the
   Kaggle "E-Commerce Events History in Cosmetics Shop" CSVs) and load it
   once. Kafka only carries events going forward from when the producer
   starts.
2. This repo's local/CI demo, where there's no broker running. The Bronze
   *table* this writes has the same columns and types the streaming
   consumer (src/kafka_streaming/consumer_bronze_stream.py) produces
   (both go through src/utils/schema.py::to_bronze_table), so
   everything downstream (Silver, DQ, features, Gold) is identical either
   way -- only how rows *arrive* in Bronze differs.

Bronze is intentionally permissive: rows are cast to the target schema and
appended as-is, malformed timestamps and all. Rejecting bad data is Silver's
job (src/transform/silver_transform.py), so Bronze stays a faithful,
replayable copy of whatever the source actually sent.

Usage:
    python -m src.ingestion.bronze_batch_ingest --input "data/raw_sample/*.csv"
"""

import argparse
import glob

from pyspark.sql.functions import current_timestamp, input_file_name, lit

from src.utils.spark_session import get_spark
from src.utils.schema import (
    BRONZE_EVENT_SCHEMA,
    BRONZE_PATH,
    TABLE_FORMAT,
    to_bronze_table,
)


def find_backfill_files(ds: str, input_dir: str = "data/raw_sample") -> list:
    """Batch export files whose name contains the run date (yyyy-MM-dd); may be empty."""
    return sorted(glob.glob(f"{input_dir}/events_batch_*{ds}*.csv"))


def ingest(input_glob: str, mode: str = "append") -> int:
    spark = get_spark("cosmetics-bronze-batch-ingest")

    files = sorted(glob.glob(input_glob))
    if not files:
        raise FileNotFoundError(f"No files matched glob: {input_glob}")
    print(f"[bronze-batch] ingesting {len(files)} file(s): {files}")

    df = (
        spark.read.option("header", True)
        .schema(BRONZE_EVENT_SCHEMA)
        .csv(files)
        .withColumn("source_file", input_file_name())
        .withColumn("ingest_ts", current_timestamp())
        .withColumn("batch_id", lit(-1))  # -1 marks batch/backfill-origin rows
    )
    df = to_bronze_table(df)

    row_count = df.count()
    df.write.format(TABLE_FORMAT).mode(mode).save(BRONZE_PATH)
    print(f"[bronze-batch] wrote {row_count} rows to {BRONZE_PATH} (mode={mode})")
    return row_count


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", required=True, help="Glob of source CSV(s)")
    parser.add_argument("--mode", default="append", choices=["append", "overwrite"])
    args = parser.parse_args()
    ingest(args.input, args.mode)
