"""Blocker service: consumes `fraud.alerts`, blocks the card, records the alert,
and exposes the small operator API the spec asks for.

Order matters and is the whole point: block and alert are written in ONE
Postgres transaction, block first. Writing the alert and calling the card system
afterwards loses the block whenever the second step fails.

At-least-once: the Kafka offset is committed only after the transaction commits,
and a failed alert is re-delivered (seek back) rather than skipped.
"""
import logging
import secrets
import time
from datetime import datetime, timezone

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import JSONResponse
from kafka import OffsetAndMetadata
from pydantic import BaseModel

from blocker.logic import (
    alert_outcome,
    block_card,
    consume_batch,
    purge_old,
    unblock_card,
)
from common import connect_db, ensure_topics, new_consumer
from settings import cfg

log = logging.getLogger("blocker")
app = FastAPI(title="blocker")


@app.middleware("http")
async def require_api_key(request: Request, call_next):
    """Every endpoint except /health needs X-API-Key; unset config fails closed."""
    if request.url.path != "/health":
        key = cfg.api_key
        if not key:
            return JSONResponse(
                status_code=503, content={"detail": "BLOCKER_API_KEY is not configured"}
            )
        provided = request.headers.get("X-API-Key", "")
        if not secrets.compare_digest(provided, key):
            return JSONResponse(
                status_code=401, content={"detail": "missing or invalid X-API-Key"}
            )
    return await call_next(request)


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


def handle_alert(conn, alert, commit=True):
    """Idempotent: same alert twice changes nothing, flags the card once.
    Block and alert share one transaction, block first. The batch consumer
    passes commit=False and commits the whole poll batch with its offsets.
    PASS alerts (risk < REVIEW_RISK) are skipped; late alerts are recorded as
    PENDING for manual review and never auto-block."""
    risk = float(alert["risk_score"])
    blocking, status = alert_outcome(alert, cfg.auto_block_risk, cfg.review_risk)
    if status == "PASS":
        return  # below review risk: not an alert; the raw txn is already in the lake
    # Blocks an ACTIVE card too (re-block after an analyst unblock), which a
    # plain ON CONFLICT DO NOTHING did not.
    blocked = block_card(conn, alert["card_id"], alert["alert_id"]) if blocking else False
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
    if blocked:
        conn.execute(
            """INSERT INTO audit_log (alert_id, actor, action, note)
               VALUES (%s, 'blocker', 'BLOCK', %s)""",
            (alert["alert_id"], f"auto block, risk {risk}"),
        )
    if commit:
        conn.commit()
    if inserted:
        log.info("%s %s %s", status, alert["card_id"], alert["rule_id"])


HEALTH = {
    "connected_at": None,
    "last_poll_at": None,
    "last_alert_at": None,
    "consumed": 0,
    "last_error": None,
}


def _apply_alert(conn, value):
    handle_alert(conn, value, commit=False)


class _BatchConsumer:
    """kafka-python commit() wants OffsetAndMetadata, not bare offsets."""

    def __init__(self, consumer):
        self._consumer = consumer

    def seek(self, tp, offset):
        self._consumer.seek(tp, offset)

    def commit(self, offsets):
        self._consumer.commit(
            {tp: OffsetAndMetadata(off, "", -1) for tp, off in offsets.items()}
        )


def _consume(consumer):
    conn = connect_db()
    batch_consumer = _BatchConsumer(consumer)
    while True:
        batch = consumer.poll(timeout_ms=1000)
        HEALTH["last_poll_at"] = time.time()
        for tp, messages in batch.items():
            if not messages:
                continue
            failed, err = consume_batch(conn, tp, messages, batch_consumer, _apply_alert)
            if failed is None:
                HEALTH["consumed"] += len(messages)
                HEALTH["last_alert_at"] = time.time()
                continue
            HEALTH["last_error"] = repr(err)
            log.error("alert failed, will retry: %s", failed.value.get("alert_id"),
                      exc_info=err)
            if conn.closed or conn.broken:
                try:
                    conn.close()
                except Exception:
                    pass
                conn = connect_db()
            time.sleep(1)


def consume_forever():
    """Survives Kafka/Postgres errors instead of dying silently in its thread."""
    while True:
        consumer = None
        try:
            ensure_topics([cfg.topic_alerts])
            consumer = new_consumer("blocker", [cfg.topic_alerts])
            HEALTH["connected_at"] = time.time()
            HEALTH["last_poll_at"] = time.time()
            _consume(consumer)
        except Exception as err:
            HEALTH["connected_at"] = None
            HEALTH["last_error"] = repr(err)
            log.exception("consumer failed, reconnecting in 5s")
            time.sleep(5)
        finally:
            if consumer is not None:
                try:
                    consumer.close()
                except Exception:
                    pass


def purge_forever():
    """Keep the alerts table bounded; runs every 10 minutes. The audit_log is
    the compliance trail and is intentionally never purged."""
    hours = cfg.alert_retention_hours
    if hours <= 0:
        return
    while True:
        try:
            with connect_db() as conn:
                purged = purge_old(conn, hours)
                conn.commit()
            if purged:
                log.info("purged %d alerts older than %dh", purged, hours)
        except Exception:
            log.exception("purge failed, will retry")
        time.sleep(600)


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
        if not block_card(conn, card_id, body.alert_id):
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
            block_card(conn, row[0], alert_id)
        else:
            unblock_card(conn, row[0], alert_id)
        conn.execute(
            """INSERT INTO audit_log (alert_id, actor, action, note)
               VALUES (%s, %s, %s, %s)""",
            (alert_id, body.analyst, body.decision, "manual review"),
        )
        conn.commit()
    return {"status": "ok"}


@app.get("/health")
def health():
    last = HEALTH["last_poll_at"]
    ok = HEALTH["connected_at"] is not None and last is not None and time.time() - last < 30
    return JSONResponse(status_code=200 if ok else 503, content={"ok": ok, **HEALTH})


@app.on_event("startup")
def start_background():
    import threading

    threading.Thread(target=consume_forever, daemon=True).start()
    threading.Thread(target=purge_forever, daemon=True).start()
