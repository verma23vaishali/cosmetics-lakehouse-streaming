from datetime import datetime

from src.features.session_features import build_session_features
from src.utils.schema import SILVER_EVENT_SCHEMA


def _event(
    session,
    event_type,
    minute,
    product_id=1,
    price=10.0,
    user_id=1,
    category_l1="cosmetics",
    category_l2="face",
    brand="acme",
):
    return (
        datetime(2019, 12, 1, 0, minute, 0),
        "2019-12-01",
        0,
        event_type,
        product_id,
        100,
        category_l1,
        category_l2,
        brand,
        price,
        user_id,
        session,
        datetime(2019, 12, 1, 0, minute, 1),
    )


def _df(spark, rows):
    return spark.createDataFrame(rows, schema=SILVER_EVENT_SCHEMA)


def test_single_view_session_is_not_converted(spark):
    rows = [_event("s1", "view", 0)]
    features = build_session_features(_df(spark, rows)).collect()
    assert len(features) == 1
    assert features[0]["converted"] == 0
    assert features[0]["view_count"] == 1
    assert features[0]["purchase_count"] == 0


def test_purchase_session_marked_converted_with_revenue(spark):
    rows = [
        _event("s2", "view", 0, price=25.0),
        _event("s2", "cart", 1, price=25.0),
        _event("s2", "purchase", 2, price=25.0),
    ]
    features = build_session_features(_df(spark, rows)).collect()
    row = features[0]
    assert row["converted"] == 1
    assert row["session_revenue"] == 25.0
    assert row["purchase_count"] == 1


def test_session_duration_computed_correctly(spark):
    rows = [_event("s3", "view", 0), _event("s3", "view", 5)]
    features = build_session_features(_df(spark, rows)).collect()
    assert features[0]["session_duration_sec"] == 5 * 60


def test_abandonment_ratio_reflects_removed_cart_items(spark):
    rows = [
        _event("s4", "cart", 0),
        _event("s4", "remove_from_cart", 1),
    ]
    features = build_session_features(_df(spark, rows)).collect()
    row = features[0]
    assert row["cart_count"] == 1
    assert row["remove_from_cart_count"] == 1
    assert row["abandonment_ratio"] > 0


def test_distinct_products_and_brands_counted(spark):
    rows = [
        _event("s5", "view", 0, product_id=1, brand="acme"),
        _event("s5", "view", 1, product_id=2, brand="other"),
        _event("s5", "view", 2, product_id=1, brand="acme"),
    ]
    features = build_session_features(_df(spark, rows)).collect()
    row = features[0]
    assert row["distinct_products"] == 2
    assert row["distinct_brands"] == 2
    assert row["total_events"] == 3


def test_multiple_sessions_are_independent(spark):
    rows = [
        _event("s6", "purchase", 0, price=10.0),
        _event("s7", "view", 0, price=10.0),
    ]
    features = build_session_features(_df(spark, rows)).collect()
    by_session = {r["user_session"]: r for r in features}
    assert by_session["s6"]["converted"] == 1
    assert by_session["s7"]["converted"] == 0
