from src.quality.data_quality_checks import run_quality_gate
from src.utils.schema import BRONZE_EVENT_SCHEMA


def _row(
    event_time="2019-12-01 00:00:00 UTC",
    event_type="view",
    product_id=1,
    category_id=100,
    category_code=None,
    brand="acme",
    price=9.99,
    user_id=1,
    user_session="s1",
):
    return (
        event_time,
        event_type,
        product_id,
        category_id,
        category_code,
        brand,
        price,
        user_id,
        user_session,
    )


def _df(spark, rows):
    return spark.createDataFrame(rows, schema=BRONZE_EVENT_SCHEMA)


def test_all_valid_rows_pass_clean(spark):
    rows = [_row(user_session=f"s{i}", product_id=i) for i in range(5)]
    clean, quarantined, summary = run_quality_gate(_df(spark, rows))
    assert summary.total_rows == 5
    assert summary.clean_rows == 5
    assert summary.quarantined_rows == 0


def test_invalid_event_time_is_quarantined(spark):
    rows = [_row(event_time="not-a-timestamp")]
    clean, quarantined, summary = run_quality_gate(_df(spark, rows))
    assert summary.quarantined_rows == 1
    assert summary.failures_by_rule["invalid_event_time"] == 1


def test_invalid_event_type_is_quarantined(spark):
    rows = [_row(event_type="click")]
    clean, quarantined, summary = run_quality_gate(_df(spark, rows))
    assert summary.failures_by_rule["invalid_event_type"] == 1


def test_missing_product_id_is_quarantined(spark):
    rows = [_row(product_id=None)]
    clean, quarantined, summary = run_quality_gate(_df(spark, rows))
    assert summary.failures_by_rule["missing_product_id"] == 1


def test_missing_user_session_is_quarantined(spark):
    rows = [_row(user_session=None), _row(user_session="", product_id=2)]
    clean, quarantined, summary = run_quality_gate(_df(spark, rows))
    assert summary.failures_by_rule["missing_user_session"] == 2


def test_negative_price_is_quarantined(spark):
    rows = [_row(price=-5.0)]
    clean, quarantined, summary = run_quality_gate(_df(spark, rows))
    assert summary.failures_by_rule["negative_price"] == 1


def test_zero_price_is_allowed(spark):
    # A free sample / promo item at $0 is legitimate; only *negative* price
    # is a broken record.
    rows = [_row(price=0.0, event_type="cart")]
    clean, quarantined, summary = run_quality_gate(_df(spark, rows))
    assert summary.clean_rows == 1


def test_missing_price_on_purchase_is_quarantined(spark):
    rows = [_row(event_type="purchase", price=None)]
    clean, quarantined, summary = run_quality_gate(_df(spark, rows))
    assert summary.failures_by_rule["missing_price_on_transaction_event"] == 1


def test_missing_price_on_view_is_allowed(spark):
    rows = [_row(event_type="view", price=None)]
    clean, quarantined, summary = run_quality_gate(_df(spark, rows))
    assert summary.clean_rows == 1


def test_exact_duplicate_row_is_quarantined(spark):
    row = _row(user_session="dup-session")
    rows = [row, row]
    clean, quarantined, summary = run_quality_gate(_df(spark, rows))
    assert summary.clean_rows == 1
    assert summary.failures_by_rule["duplicate_row"] == 1


def test_quarantined_rows_carry_failure_reason(spark):
    rows = [_row(event_type="click", user_session=None)]
    clean, quarantined, summary = run_quality_gate(_df(spark, rows))
    reasons = quarantined.select("dq_failure_reasons").collect()[0][0]
    assert "invalid_event_type" in reasons
    assert "missing_user_session" in reasons


def test_row_can_fail_multiple_rules_and_is_only_counted_once_in_quarantine(spark):
    rows = [_row(event_type="click", price=-1.0, product_id=None)]
    clean, quarantined, summary = run_quality_gate(_df(spark, rows))
    assert summary.quarantined_rows == 1
    assert quarantined.count() == 1
