"""Blocker decisions and SQL, kept free of FastAPI/Kafka so they can be tested.

The block upsert must UPDATE an existing row: `unblock` only flips the card back
to ACTIVE, so `ON CONFLICT DO NOTHING` would silently refuse to ever block that
card again (see tests/test_blocker_logic.py).
"""
from rules import RULE_LATE

BLOCK_CARD = """
INSERT INTO cards_state (card_id, status, blocked_at, released_at, reason_alert_id)
VALUES (%s, 'BLOCKED', now(), NULL, %s)
ON CONFLICT (card_id) DO UPDATE
   SET status = 'BLOCKED', blocked_at = now(), released_at = NULL,
       reason_alert_id = EXCLUDED.reason_alert_id
 WHERE cards_state.status <> 'BLOCKED'
"""


def alert_outcome(alert, auto_block_risk):
    """(should_block, status) for one alert. Late data is audited, never blocks."""
    late = alert["rule_id"] == RULE_LATE
    blocking = not late and float(alert["risk_score"]) >= auto_block_risk
    status = "LATE" if late else ("AUTO_BLOCKED" if blocking else "PENDING")
    return blocking, status


def block_card(conn, card_id, alert_id):
    """Block now; returns True only if this call actually changed the card."""
    return conn.execute(BLOCK_CARD, (card_id, alert_id)).rowcount > 0


def consume_batch(conn, tp, messages, consumer, apply):
    """Apply one partition's poll batch in ONE Postgres transaction.

    The consumer offset is committed only after Postgres commits, so a crash
    between the two re-delivers (idempotent) instead of skipping. On failure
    the transaction is rolled back and the consumer rewinds to the failed
    message. Returns (failed_message, error) or (None, None).
    """
    for msg in messages:
        try:
            apply(conn, msg.value)
        except Exception as exc:
            try:
                conn.rollback()
            except Exception:
                pass  # broken connection: the caller reconnects
            consumer.seek(tp, msg.offset)
            return msg, exc
    conn.commit()
    consumer.commit({tp: messages[-1].offset + 1})
    return None, None


def purge_old(conn, hours):
    """Delete alerts (and audit rows) older than `hours`. Returns counts."""
    alerts = conn.execute(
        "DELETE FROM alerts WHERE created_at < now() - make_interval(hours => %s)",
        (hours,),
    ).rowcount
    audit = conn.execute(
        "DELETE FROM audit_log WHERE created_at < now() - make_interval(hours => %s)",
        (hours,),
    ).rowcount
    return alerts, audit
