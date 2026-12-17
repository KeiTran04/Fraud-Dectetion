import json

from jobs.events import is_late, parse_transaction


def test_parse_reads_event_time_from_transaction_time():
    raw = json.dumps(
        {"transaction_id": "t1", "card_id": "C1",
         "transaction_time": "1970-01-01T00:00:01.000Z"}
    )
    assert parse_transaction(raw)["ts_ms"] == 1000


def test_parse_drops_the_label_so_rules_cannot_see_it():
    raw = json.dumps(
        {"transaction_id": "t1", "card_id": "C1",
         "transaction_time": "1970-01-01T00:00:01.000Z", "is_fraud_label": 1}
    )
    assert "is_fraud_label" not in parse_transaction(raw)


def test_parse_rejects_bad_json():
    assert parse_transaction("not json") is None


def test_parse_rejects_record_without_time():
    assert parse_transaction(json.dumps({"transaction_id": "t1"})) is None


def test_record_below_watermark_is_late():
    assert is_late(999, 1000) is True


def test_record_at_watermark_is_not_late():
    assert is_late(1000, 1000) is False


def test_no_watermark_yet_is_not_late():
    assert is_late(0, None) is False


def test_record_without_timestamp_is_not_late():
    assert is_late(None, 1000) is False
