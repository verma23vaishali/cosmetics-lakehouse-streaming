import json

import pytest

from src.ingestion import bronze_batch_ingest
from src.kafka_streaming import consumer_bronze_stream as consumer
from src.utils.schema import BRONZE_TABLE_SCHEMA

PAYLOAD = {
    "event_time": "2019-12-01 00:00:00 UTC",
    "event_type": "view",
    "product_id": 1,
    "category_id": 2,
    "category_code": None,
    "brand": "acme",
    "price": 9.99,
    "user_id": 3,
    "user_session": "s1",
}
GOOD = json.dumps({"source_file": "a.csv", "produced_at": "now", "payload": PAYLOAD})
CSV_TEXT = (
    "event_time,event_type,product_id,category_id,category_code,brand,price,user_id,user_session\n"
    "2019-12-01 00:00:00 UTC,view,1,2,,acme,9.99,3,s1\n"
)


def kafka_batch(spark, *messages):
    return spark.createDataFrame(
        [(m, i, 0) for i, m in enumerate(messages)],
        "json_value string, kafka_offset long, kafka_partition int",
    )


def columns_and_types(schema):
    return [(f.name, f.dataType) for f in schema.fields]


@pytest.fixture
def paths(tmp_path, monkeypatch):
    bronze, dlq = str(tmp_path / "bronze"), str(tmp_path / "dlq")
    monkeypatch.setattr(consumer, "BRONZE_PATH", bronze)
    monkeypatch.setattr(consumer, "KAFKA_DLQ_PATH", dlq)
    monkeypatch.setattr(bronze_batch_ingest, "BRONZE_PATH", bronze)
    return bronze, dlq


def test_valid_message_is_parsed(spark):
    good, bad = consumer.split_kafka_batch(kafka_batch(spark, GOOD))
    row = good.collect()[0]
    assert (row.product_id, row.price, row.source_file) == (1, 9.99, "a.csv")
    assert bad.count() == 0


@pytest.mark.parametrize(
    "message, reason",
    [
        ("not json", "malformed_json"),
        (GOOD[:40], "malformed_json"),
        (GOOD.replace("9.99", '"abc"'), "malformed_json"),
        (None, "malformed_json"),
        ('{"source_file": "a.csv"}', "missing_payload"),
    ],
)
def test_bad_message_goes_to_dead_letter(spark, message, reason):
    good, bad = consumer.split_kafka_batch(kafka_batch(spark, message))
    assert good.count() == 0
    row = bad.collect()[0]
    assert (row.raw_value, row.dlq_reason) == (message, reason)


def test_one_bad_message_does_not_block_the_batch(spark, paths):
    bronze, dlq = paths
    consumer._write_micro_batch(kafka_batch(spark, GOOD, "not json", GOOD), 0)
    assert spark.read.parquet(bronze).count() == 2
    assert spark.read.parquet(dlq).count() == 1


def test_streaming_and_batch_write_the_same_bronze_schema(spark, paths, tmp_path):
    bronze, _ = paths
    expected = columns_and_types(BRONZE_TABLE_SCHEMA)

    consumer._write_micro_batch(kafka_batch(spark, GOOD), 0)
    assert columns_and_types(spark.read.parquet(bronze).schema) == expected

    source = tmp_path / "events.csv"
    source.write_text(CSV_TEXT)
    bronze_batch_ingest.ingest(str(source), mode="overwrite")
    assert columns_and_types(spark.read.parquet(bronze).schema) == expected


def test_backfill_finds_only_the_run_date(tmp_path):
    (tmp_path / "events_batch_2019-12-01_02.csv").write_text(CSV_TEXT)
    found = bronze_batch_ingest.find_backfill_files("2019-12-01", str(tmp_path))
    assert len(found) == 1
    assert bronze_batch_ingest.find_backfill_files("2026-01-01", str(tmp_path)) == []
