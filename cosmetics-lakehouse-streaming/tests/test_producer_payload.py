from src.kafka_streaming.producer import _row_to_payload


def test_valid_row_casts_correctly():
    row = {
        "event_time": "2019-12-01 00:00:00 UTC",
        "event_type": "view",
        "product_id": "12345",
        "category_id": "999",
        "category_code": "appliances.kitchen",
        "brand": "acme",
        "price": "9.99",
        "user_id": "555",
        "user_session": "abc-123",
    }
    payload = _row_to_payload(row)
    assert payload["product_id"] == 12345
    assert payload["price"] == 9.99
    assert payload["user_id"] == 555


def test_empty_category_code_becomes_none():
    row = {
        "event_time": "2019-12-01 00:00:00 UTC",
        "event_type": "view",
        "product_id": "1",
        "category_id": "1",
        "category_code": "",
        "brand": "",
        "price": "1.0",
        "user_id": "1",
        "user_session": "s1",
    }
    payload = _row_to_payload(row)
    assert payload["category_code"] is None
    assert payload["brand"] is None


def test_malformed_numeric_fields_become_none_not_raise():
    row = {
        "event_time": "2019-12-01 00:00:00 UTC",
        "event_type": "view",
        "product_id": "not-a-number",
        "category_id": "1",
        "category_code": None,
        "brand": "acme",
        "price": "not-a-price",
        "user_id": "1",
        "user_session": "s1",
    }
    payload = _row_to_payload(row)
    assert payload["product_id"] is None
    assert payload["price"] is None


def test_missing_optional_fields_default_to_none():
    row = {
        "event_time": "2019-12-01 00:00:00 UTC",
        "event_type": "purchase",
        "product_id": "1",
        "category_id": "1",
        "price": "1.0",
        "user_id": "1",
        "user_session": "s1",
    }
    payload = _row_to_payload(row)
    assert payload["category_code"] is None
    assert payload["brand"] is None
