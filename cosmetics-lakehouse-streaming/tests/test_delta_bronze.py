"""Delta-only behaviour. Needs the Delta package from Maven, so it runs separately:

    LAKEHOUSE_FORMAT=delta pytest tests/test_delta_bronze.py
"""
import pytest

from src.ingestion import bronze_batch_ingest
from src.kafka_streaming import consumer_bronze_stream as consumer
from src.utils.schema import TABLE_FORMAT
from src.utils.spark_session import get_spark
from tests.test_bronze_ingestion import CSV_TEXT, GOOD, kafka_batch

pytestmark = pytest.mark.skipif(TABLE_FORMAT != "delta", reason="needs LAKEHOUSE_FORMAT=delta")


@pytest.fixture
def bronze(tmp_path, monkeypatch):
    path = str(tmp_path / "bronze")
    monkeypatch.setattr(consumer, "BRONZE_PATH", path)
    monkeypatch.setattr(consumer, "KAFKA_DLQ_PATH", str(tmp_path / "dlq"))
    monkeypatch.setattr(bronze_batch_ingest, "BRONZE_PATH", path)
    return path


def test_replayed_batch_is_written_once(bronze, tmp_path):
    spark = get_spark("delta-test")
    batch = kafka_batch(spark, GOOD, "not json")
    consumer._write_micro_batch(batch, 0)
    consumer._write_micro_batch(batch, 0)  # the retry after a crash
    assert spark.read.format("delta").load(bronze).count() == 1
    assert spark.read.format("delta").load(str(tmp_path / "dlq")).count() == 1

    consumer._write_micro_batch(batch, 1)  # a genuinely new batch still lands
    assert spark.read.format("delta").load(bronze).count() == 2


def test_stream_can_append_to_a_backfilled_table(bronze, tmp_path):
    spark = get_spark("delta-test")
    source = tmp_path / "events.csv"
    source.write_text(CSV_TEXT)
    bronze_batch_ingest.ingest(str(source), mode="overwrite")
    consumer._write_micro_batch(kafka_batch(spark, GOOD), 0)
    assert spark.read.format("delta").load(bronze).count() == 2
