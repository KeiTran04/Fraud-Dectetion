from blocker.logic import (
    BLOCK_CARD,
    UNBLOCK_CARD,
    alert_outcome,
    block_card,
    consume_batch,
    purge_old,
    unblock_card,
)


def test_high_risk_rule_auto_blocks():
    assert alert_outcome({"rule_id": "R1_SMALL_LARGE", "risk_score": 0.95}, 0.90, 0.60) == (
        True, "AUTO_BLOCKED")


def test_velocity_goes_to_review():
    assert alert_outcome({"rule_id": "R2_VELOCITY", "risk_score": 0.89}, 0.90, 0.60) == (
        False, "PENDING")


def test_late_data_never_blocks_and_goes_to_review_even_with_a_high_score():
    assert alert_outcome({"rule_id": "LATE_DATA", "risk_score": 0.99}, 0.90, 0.60) == (
        False, "PENDING")


def test_late_data_with_zero_risk_is_reviewed_not_pass():
    assert alert_outcome({"rule_id": "LATE_DATA", "risk_score": 0.0}, 0.90, 0.60) == (
        False, "PENDING")


def test_low_score_below_review_risk_is_pass():
    assert alert_outcome({"rule_id": "R2_VELOCITY", "risk_score": 0.59}, 0.90, 0.60) == (
        False, "PASS")


def test_score_at_review_risk_is_pending():
    assert alert_outcome({"rule_id": "R2_VELOCITY", "risk_score": 0.60}, 0.90, 0.60) == (
        False, "PENDING")


def test_risk_at_threshold_blocks():
    assert alert_outcome({"rule_id": "R1_SMALL_LARGE", "risk_score": 0.90}, 0.90, 0.60) == (
        True, "AUTO_BLOCKED")


def test_auto_block_wins_over_misconfigured_review_risk():
    assert alert_outcome({"rule_id": "R1_SMALL_LARGE", "risk_score": 0.95}, 0.90, 0.99) == (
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


def test_unblock_card_reports_when_it_released():
    assert unblock_card(_Conn(rowcount=1), "CARD_1", "a1") is True


def test_unblock_card_reports_noop_when_not_blocked_by_that_alert():
    assert unblock_card(_Conn(rowcount=0), "CARD_1", "a1") is False


def test_unblock_sql_only_releases_the_blocking_alert():
    # fp must not release a card blocked for a different reason.
    assert "reason_alert_id = %s" in UNBLOCK_CARD
    assert "status = 'ACTIVE'" in UNBLOCK_CARD


class _Msg:
    def __init__(self, offset, value):
        self.offset = offset
        self.value = value


class _BatchConsumer:
    def __init__(self):
        self.seeks = []
        self.commits = []

    def seek(self, tp, offset):
        self.seeks.append((tp, offset))

    def commit(self, offsets):
        self.commits.append(offsets)


class _BatchConn:
    def __init__(self, fail_on=None):
        self.fail_on = fail_on
        self.applied = []
        self.commits = 0
        self.rollbacks = 0

    def commit(self):
        self.commits += 1

    def rollback(self):
        self.rollbacks += 1


def _apply(fail_on=None):
    def apply(conn, value):
        if value == fail_on:
            raise RuntimeError(f"bad alert {value}")
        conn.applied.append(value)
    return apply


def test_batch_commits_postgres_then_consumer_once_for_all_messages():
    tp = ("fraud.alerts", 3)
    conn, consumer = _BatchConn(), _BatchConsumer()
    msgs = [_Msg(10, "a"), _Msg(11, "b"), _Msg(12, "c")]

    assert consume_batch(conn, tp, msgs, consumer, _apply()) == (None, None)
    assert conn.applied == ["a", "b", "c"]
    assert conn.commits == 1
    assert conn.rollbacks == 0
    assert consumer.commits == [{tp: 13}]
    assert consumer.seeks == []


def test_batch_failure_rolls_back_and_rewinds_to_the_batch_start():
    tp = ("fraud.alerts", 3)
    conn, consumer = _BatchConn(), _BatchConsumer()
    msgs = [_Msg(10, "a"), _Msg(11, "bad"), _Msg(12, "c")]

    failed, err = consume_batch(conn, tp, msgs, consumer, _apply(fail_on="bad"))
    assert failed is msgs[1]
    assert "bad alert" in str(err)
    assert conn.rollbacks == 1
    assert conn.commits == 0
    assert consumer.commits == []  # offset not advanced past the failure
    assert consumer.seeks == [(tp, 10)]


def test_purge_old_deletes_alerts_but_never_the_audit_trail():
    conn = _Conn(rowcount=7)
    assert purge_old(conn, 24) == 7
    sqls = [sql for sql, _ in conn.calls]
    assert any("DELETE FROM alerts" in s for s in sqls)
    assert all("DELETE FROM audit_log" not in s for s in sqls)
    assert all(params == (24,) for _, params in conn.calls)
