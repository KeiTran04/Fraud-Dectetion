from datetime import datetime, timezone

from rules import R1SmallToLarge, R2Velocity, build_alert


def txn(ts_ms, amount, card="CARD_000001", txn_id=None):
    return {
        "transaction_id": txn_id or f"txn_{ts_ms}",
        "card_id": card,
        "account_id": "ACC_00001",
        "amount": amount,
        "transaction_time": datetime.fromtimestamp(ts_ms / 1000, tz=timezone.utc).isoformat(),
        "ts_ms": ts_ms,
        "detected_at_ms": ts_ms + 100,
    }


def test_probe_alone_does_not_alert():
    rule = R1SmallToLarge(25_000, 12_000_000, 60)
    assert rule.on_event(txn(1_000, 24_000), {}) is None


def test_small_then_large_within_window_alerts():
    rule = R1SmallToLarge(25_000, 12_000_000, 60)
    state = {}
    assert rule.on_event(txn(1_000, 20_000), state) is None
    alert = rule.on_event(txn(46_000, 15_000_000), state)
    assert alert["rule_id"] == "R1_SMALL_LARGE"
    assert alert["risk_score"] == 0.95
    assert alert["window_start_ms"] == 1_000
    assert state == {}, "pattern must be consumed, not re-usable"


def test_exactly_at_window_edge_still_alerts():
    rule = R1SmallToLarge(25_000, 12_000_000, 60)
    state = {"small_ts": 1_000}
    assert rule.on_event(txn(61_000, 15_000_000), state) is not None


def test_after_window_expires():
    rule = R1SmallToLarge(25_000, 12_000_000, 60)
    state = {}
    rule.on_event(txn(1_000, 20_000), state)
    assert rule.on_event(txn(61_001, 15_000_000), state) is None


def test_thresholds_are_strict():
    rule = R1SmallToLarge(25_000, 12_000_000, 60)
    state = {}
    assert rule.on_event(txn(1_000, 25_000), state) is None, "25k is not small"
    assert rule.on_event(txn(2_000, 12_000_000), state) is None, "12m is not large"


def test_alert_id_is_deterministic_on_redelivery():
    first = build_alert(txn(5_000, 15_000_000), "R1_SMALL_LARGE", 0.95, ["x"], 1_000, 5_100)
    again = build_alert(txn(5_000, 15_000_000), "R1_SMALL_LARGE", 0.95, ["x"], 1_000, 9_999)
    other = build_alert(txn(5_000, 15_000_000), "R1_SMALL_LARGE", 0.95, ["x"], 1_001, 5_100)
    assert first["alert_id"] == again["alert_id"]
    assert first["alert_id"] != other["alert_id"]


def test_velocity_needs_six_in_window():
    rule = R2Velocity(max_count=5, window_s=300, refire_s=60)
    state = {}
    alerts = [rule.on_event(txn(i * 1_000, 100_000), state) for i in range(5)]
    assert alerts == [None] * 5
    assert rule.on_event(txn(5_000, 100_000), state)["rule_id"] == "R2_VELOCITY"


def test_velocity_drops_events_outside_window():
    rule = R2Velocity(max_count=5, window_s=300, refire_s=60)
    state = {}
    for i in range(5):
        rule.on_event(txn(i * 1_000, 100_000), state)
    # 5 more, but the first five are now older than 300s
    assert rule.on_event(txn(400_000, 100_000), state) is None


def test_velocity_does_not_alert_every_swipe():
    rule = R2Velocity(max_count=5, window_s=300, refire_s=60)
    state = {}
    for i in range(6):
        rule.on_event(txn(i * 1_000, 100_000), state)
    assert rule.on_event(txn(7_000, 100_000), state) is None, "within refire window"
    assert rule.on_event(txn(70_000, 100_000), state) is not None, "after refire window"


def test_velocity_risk_is_capped():
    rule = R2Velocity(max_count=5, window_s=300, refire_s=0)
    state = {}
    for i in range(30):
        alert = rule.on_event(txn(i * 1_000, 100_000), state)
    assert alert["risk_score"] <= 0.89
