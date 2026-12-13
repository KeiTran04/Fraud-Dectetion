"""Alert shape + deterministic id. The id is what makes dedup work everywhere:
same alert redelivered -> same id -> Postgres ON CONFLICT does nothing."""
import hashlib

RULE_R1 = "R1_SMALL_LARGE"
RULE_R2 = "R2_VELOCITY"
RULE_LATE = "LATE_DATA"


def alert_id(card_id, rule_id, window_start_ms, trigger_txn_id):
    raw = f"{card_id}|{rule_id}|{window_start_ms}|{trigger_txn_id}"
    return hashlib.sha1(raw.encode("utf-8")).hexdigest()


def build_alert(txn, rule_id, risk, reasons, window_start_ms, detected_at_ms):
    return {
        "alert_id": alert_id(
            txn["card_id"], rule_id, window_start_ms, txn["transaction_id"]
        ),
        "transaction_id": txn["transaction_id"],
        "card_id": txn["card_id"],
        "account_id": txn["account_id"],
        "rule_id": rule_id,
        "risk_score": round(risk, 2),
        "fraud_reasons": reasons,
        "amount": txn["amount"],
        "window_start_ms": window_start_ms,
        "transaction_time": txn["transaction_time"],
        "detection_ts": detected_at_ms,
    }
