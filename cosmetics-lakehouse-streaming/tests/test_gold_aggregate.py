from datetime import datetime

from src.transform.gold_aggregate import (
    build_daily_funnel,
    build_category_revenue,
    build_top_products,
)
from src.utils.schema import SILVER_EVENT_SCHEMA


def _event(
    event_date,
    event_type,
    hour=0,
    product_id=1,
    price=10.0,
    user_id=1,
    session="s1",
    category_l1="cosmetics",
    brand="acme",
):
    return (
        datetime(2019, 12, 1, hour, 0, 0),
        event_date,
        hour,
        event_type,
        product_id,
        100,
        category_l1,
        "face",
        brand,
        price,
        user_id,
        session,
        datetime(2019, 12, 1, hour, 0, 1),
    )


def _df(spark, rows):
    return spark.createDataFrame(rows, schema=SILVER_EVENT_SCHEMA)


def test_daily_funnel_counts_events_by_type(spark):
    rows = [
        _event("2019-12-01", "view"),
        _event("2019-12-01", "view"),
        _event("2019-12-01", "cart"),
        _event("2019-12-01", "purchase", price=10.0),
    ]
    funnel = build_daily_funnel(_df(spark, rows)).collect()[0]
    assert funnel["views"] == 2
    assert funnel["carts"] == 1
    assert funnel["purchases"] == 1
    assert funnel["revenue"] == 10.0


def test_daily_funnel_separates_days(spark):
    rows = [_event("2019-12-01", "view"), _event("2019-12-02", "view")]
    funnel = build_daily_funnel(_df(spark, rows)).collect()
    assert len(funnel) == 2


def test_category_revenue_ignores_null_category(spark):
    rows = [
        _event("2019-12-01", "purchase", category_l1=None, price=5.0),
        _event("2019-12-01", "purchase", category_l1="skincare", price=15.0),
    ]
    cat_rev = build_category_revenue(_df(spark, rows)).collect()
    assert len(cat_rev) == 1
    assert cat_rev[0]["category_l1"] == "skincare"
    assert cat_rev[0]["revenue"] == 15.0


def test_top_products_ranks_by_revenue_desc(spark):
    rows = [
        _event("2019-12-01", "purchase", product_id=1, price=5.0),
        _event("2019-12-01", "purchase", product_id=2, price=50.0),
        _event("2019-12-01", "view", product_id=3, price=1000.0),  # not purchased
    ]
    top = build_top_products(_df(spark, rows)).collect()
    assert len(top) == 2  # product 3 never purchased, excluded
    assert top[0]["product_id"] == 2
    assert top[0]["revenue"] == 50.0
