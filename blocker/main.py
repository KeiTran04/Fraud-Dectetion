"""Blocker service: consumes `fraud.alerts`, blocks the card, records the alert,
and exposes the small operator API the spec asks for.

Order matters and is the whole point: block and alert are written in ONE
Postgres transaction, block first. Writing the alert and calling the card system
afterwards loses the block whenever the second step fails.

At-least-once: the Kafka offset is committed only after the transaction commits,
and a failed alert is re-delivered (seek back) rather than skipped.
"""
import logging
import time
from datetime import datetime, timezone

from fastapi import FastAPI, HTTPException
from kafka import TopicPartition
from pydantic import BaseModel

from common import connect_db, ensure_topics, new_consumer
from rules import RULE_LATE
from settings import cfg

log = logging.getLogger("blocker")
app = FastAPI(title="blocker")

INSERT_ALERT = """
INSERT INTO alerts (alert_id, transaction_id, card_id, account_id, rule_id,
                    risk_score, amount, window_start_ms, fraud_reasons,
                    transaction_time, detection_ts, status)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (alert_id) DO NOTHING
RETURNING alert_id
"""


def _ts(value):
    return datetime.fromtimestamp(value / 1000, tz=timezone.utc)


def handle_alert(conn, alert):
    """Idempotent: same alert twice changes nothing, flags the card once.
    Block and alert share one transaction, block first."""
    risk = float(alert["risk_score"])
    late = alert["rule_id"] == RULE_LATE
    blocking = not late and risk >= cfg.auto_block_risk
    status = "LATE" if late else ("AUTO_BLOCKED" if blocking else "PENDING")

    if blocking:
        conn.execute(
            """INSERT INTO cards_state (card_id, status, blocked_at, reason_alert_id)
               VALUES (%s, 'BLOCKED', now(), %s)
               ON CONFLICT (card_id) DO NOTHING""",
            (alert["card_id"], alert["alert_id"]),
        )
    inserted = conn.execute(
        INSERT_ALERT,
        (
            alert["alert_id"],
            alert["transaction_id"],
            alert["card_id"],
            alert["account_id"],
            alert["rule_id"],
            risk,
            alert["amount"],
            alert["window_start_ms"],
            alert["fraud_reasons"],
            datetime.fromisoformat(alert["transaction_time"].replace("Z", "+00:00")),
            _ts(alert["detection_ts"]),
            status,
        ),
    ).fetchone()
    if blocking and inserted:
        conn.execute(
            """INSERT INTO audit_log (alert_id, actor, action, note)
               VALUES (%s, 'blocker', 'BLOCK', %s)""",
            (alert["alert_id"], f"auto block, risk {risk}"),
        )
    conn.commit()
    if inserted:
        log.info("%s %s %s", status, alert["card_id"], alert["rule_id"])


def consume_forever():
    ensure_topics([cfg.topic_alerts])
    consumer = new_consumer("blocker", [cfg.topic_alerts])
    conn = connect_db()  # one connection: R2 can legitimately fire hundreds/s
    for message in consumer:
        try:
            handle_alert(conn, message.value)
        except Exception:
            log.exception("alert failed, will retry: %s", message.value.get("alert_id"))
            conn.rollback()
            if conn.closed:
                conn = connect_db()
            consumer.seek(TopicPartition(message.topic, message.partition), message.offset)
            time.sleep(1)
            continue
        consumer.commit()


# --- operator API (mock card system) -------------------------------------


class BlockRequest(BaseModel):
    alert_id: str
    rule_id: str = "manual"
    reason: str = ""


class UnblockRequest(BaseModel):
    alert_id: str
    analyst: str
    note: str = ""


class Review(BaseModel):
    decision: str  # block | fp
    analyst: str


@app.post("/cards/{card_id}/block")
def block(card_id: str, body: BlockRequest):
    with connect_db() as conn:
        cur = conn.execute(
            """INSERT INTO cards_state (card_id, status, blocked_at, reason_alert_id)
               VALUES (%s, 'BLOCKED', now(), %s) ON CONFLICT (card_id) DO NOTHING""",
            (card_id, body.alert_id),
        )
        if cur.rowcount == 0:
            raise HTTPException(409, "already blocked")
        conn.execute(
            """INSERT INTO audit_log (alert_id, actor, action, note)
               VALUES (%s, 'api', 'BLOCK', %s)""",
            (body.alert_id, body.reason or body.rule_id),
        )
        conn.commit()
    return {"status": "BLOCKED"}


@app.post("/cards/{card_id}/unblock")
def unblock(card_id: str, body: UnblockRequest):
    with connect_db() as conn:
        cur = conn.execute(
            """UPDATE cards_state SET status = 'ACTIVE', released_at = now()
               WHERE card_id = %s AND status = 'BLOCKED'""",
            (card_id,),
        )
        if cur.rowcount == 0:
            raise HTTPException(404, "card is not blocked")
        conn.execute(
            """INSERT INTO audit_log (alert_id, actor, action, note)
               VALUES (%s, %s, 'UNBLOCK', %s)""",
            (body.alert_id, body.analyst, body.note),
        )
        conn.commit()
    return {"status": "ACTIVE"}


@app.get("/alerts")
def list_alerts(status: str = "PENDING", limit: int = 50):
    with connect_db() as conn:
        cur = conn.execute(
            """SELECT alert_id, card_id, rule_id, risk_score, amount,
                      transaction_time, status, created_at
               FROM alerts WHERE status = %s ORDER BY created_at DESC LIMIT %s""",
            (status, limit),
        )
        columns = [c.name for c in cur.description]
        return [dict(zip(columns, row)) for row in cur.fetchall()]


@app.post("/alerts/{alert_id}/review")
def review(alert_id: str, body: Review):
    if body.decision not in ("block", "fp"):
        raise HTTPException(400, "decision must be block or fp")
    with connect_db() as conn:
        cur = conn.execute(
            """UPDATE alerts SET decision = %s, analyst = %s, reviewed_at = now(),
                      status = CASE WHEN %s = 'block' THEN 'AUTO_BLOCKED' ELSE 'FALSE_POSITIVE' END
               WHERE alert_id = %s AND reviewed_at IS NULL
               RETURNING card_id""",
            (body.decision, body.analyst, body.decision, alert_id),
        )
        row = cur.fetchone()
        if row is None:
            raise HTTPException(404, "unknown or already reviewed alert")
        if body.decision == "block":
            conn.execute(
                """INSERT INTO cards_state (card_id, status, blocked_at, reason_alert_id)
                   VALUES (%s, 'BLOCKED', now(), %s) ON CONFLICT (card_id) DO NOTHING""",
                (row[0], alert_id),
            )
        conn.execute(
            """INSERT INTO audit_log (alert_id, actor, action, note)
               VALUES (%s, %s, %s, %s)""",
            (alert_id, body.analyst, body.decision, "manual review"),
        )
        conn.commit()
    return {"status": "ok"}


@app.on_event("startup")
def start_consumer():
    import threading

    threading.Thread(target=consume_forever, daemon=True).start()
