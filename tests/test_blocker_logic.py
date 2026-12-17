from blocker.logic import BLOCK_CARD, alert_outcome, block_card


def test_high_risk_rule_auto_blocks():
    assert alert_outcome({"rule_id": "R1_SMALL_LARGE", "risk_score": 0.95}, 0.90) == (
        True, "AUTO_BLOCKED")


def test_velocity_goes_to_review():
    assert alert_outcome({"rule_id": "R2_VELOCITY", "risk_score": 0.89}, 0.90) == (
        False, "PENDING")


def test_late_data_never_blocks_even_with_a_high_score():
    assert alert_outcome({"rule_id": "LATE_DATA", "risk_score": 0.99}, 0.90) == (
        False, "LATE")


def test_risk_at_threshold_blocks():
    assert alert_outcome({"rule_id": "R1_SMALL_LARGE", "risk_score": 0.90}, 0.90) == (
        True, "AUTO_BLOCKED")


def test_block_sql_can_reblock_a_card_that_was_unblocked():
    # Regression: ON CONFLICT DO NOTHING left a previously unblocked card ACTIVE.
    assert "DO UPDATE" in BLOCK_CARD
    assert "DO NOTHING" not in BLOCK_CARD


class _Cursor:
    def __init__(self, rowcount):
        self.rowcount = rowcount


class _Conn:
    def __init__(self, rowcount):
        self.rowcount = rowcount
        self.calls = []

    def execute(self, sql, params):
        self.calls.append((sql, params))
        return _Cursor(self.rowcount)


def test_block_card_reports_when_it_blocked():
    assert block_card(_Conn(rowcount=1), "CARD_1", "a1") is True


def test_block_card_reports_when_already_blocked():
    assert block_card(_Conn(rowcount=0), "CARD_1", "a1") is False
