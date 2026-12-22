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


def alert_outcome(alert, auto_block_risk, review_risk):
    """(should_block, status) for one alert.

    Late data goes to manual review and never auto-blocks. Auto-block wins over
    review so a misconfigured review_risk cannot suppress it. Scores below
    review_risk are PASS and not stored (the raw txn is already in the lake).
    """
    if alert["rule_id"] == RULE_LATE:
        return False, "PENDING"
    risk = float(alert["risk_score"])
    if risk >= auto_block_risk:
        return True, "AUTO_BLOCKED"
    if risk < review_risk:
        return False, "PASS"
    return False, "PENDING"


UNBLOCK_CARD = """
UPDATE cards_state SET status = 'ACTIVE', released_at = now()
WHERE card_id = %s AND status = 'BLOCKED' AND reason_alert_id = %s
"""


def block_card(conn, card_id, alert_id):
    """Block now; returns True only if this call actually changed the card."""
    return conn.execute(BLOCK_CARD, (card_id, alert_id)).rowcount > 0


def unblock_card(conn, card_id, alert_id):
    """Release a card only while it is still blocked by this alert.

    `reason_alert_id` guard means marking one alert "fp" cannot release a card
    that a different, still-valid alert has since blocked.
    """
    return conn.execute(UNBLOCK_CARD, (card_id, alert_id)).rowcount > 0


def consume_batch(conn, tp, messages, consumer, apply):
    """Apply one partition's poll batch in ONE Postgres transaction.

    The consumer offset is committed only after Postgres commits, so a crash
    between the two re-delivers (idempotent) instead of skipping. On failure
    the transaction is rolled back and the consumer rewinds to the first
    message of the batch, because earlier messages in it were rolled back too.
    Returns (failed_message, error) or (None, None).
    """
    for msg in messages:
        try:
            apply(conn, msg.value)
        except Exception as exc:
            try:
                conn.rollback()
            except Exception:
                pass  # broken connection: the caller reconnects
            consumer.seek(tp, messages[0].offset)
            return msg, exc
    conn.commit()
    consumer.commit({tp: messages[-1].offset + 1})
    return None, None


def purge_old(conn, hours):
    """Delete alerts older than `hours`; the audit_log is the compliance trail
    and is never purged (spec 14.6). Returns the number of alerts deleted."""
    return conn.execute(
        "DELETE FROM alerts WHERE created_at < now() - make_interval(hours => %s)",
        (hours,),
    ).rowcount
