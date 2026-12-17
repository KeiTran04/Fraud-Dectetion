"""Source-side event handling, stdlib only so it is testable without Flink.

`parse_transaction` turns a raw JSON record into a dict with `ts_ms`, and drops
the ground-truth label so no rule (present or future) can leak it.
"""
import json
import logging
from datetime import datetime

log = logging.getLogger("fraud-job")


def parse_transaction(raw):
    """JSON -> dict with `ts_ms`. Returns None for records we cannot use."""
    try:
        txn = json.loads(raw)
        txn["ts_ms"] = int(
            datetime.fromisoformat(txn["transaction_time"].replace("Z", "+00:00")).timestamp()
            * 1000
        )
        txn.pop("is_fraud_label", None)
        return txn
    except Exception:
        log.warning("dropping unparseable record: %.200s", raw)
        return None


def is_late(ts_ms, watermark):
    """True when the record's event time is behind the current watermark."""
    return watermark is not None and ts_ms is not None and ts_ms < watermark
