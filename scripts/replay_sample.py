"""Replay a CSV/Parquet sample into a Kafka topic with compressed event time.

The source needs the canonical transaction fields (at least `card_id`,
`amount`, `transaction_time`; missing optional fields get safe defaults, like
`is_fraud_label = null`). It reads lake Parquet files directly or any CSV
export with those headers. Rows are sent in event-time order whatever the file
order; event times are rebased so the earliest row is "now" and gaps are
divided by `--speed`.

    python -m scripts.replay_sample --source data.csv --limit 1000 --speed 10 \
        --topic transactions_replay

shortcut: no dataset bundled; bring your own CSV/Parquet in the 19-field shape.
"""
import argparse
import csv
import json
import logging
import math
import secrets
import time
from datetime import datetime, timezone
from pathlib import Path

from generator.model import FIELDS, iso
from settings import cfg

log = logging.getLogger("replay")

REQUIRED = ("card_id", "amount", "transaction_time")
DEFAULTS = {
    "account_id": "ACC_REPLAY",
    "currency": "VND",
    "merchant_id": "MER_REPLAY",
    "merchant_category": "replay",
    "channel": "POS",
    "country": "VN",
    "city": "Replay",
    "latitude": 0.0,
    "longitude": 0.0,
    "device_id": "DEV_REPLAY",
    "ip_address": "0.0.0.0",
}


def parse_event_time_ms(value):
    """ISO-8601 (Z or offset), datetime, epoch seconds or epoch ms -> ms UTC."""
    if isinstance(value, datetime):
        dt = value if value.tzinfo else value.replace(tzinfo=timezone.utc)
        return int(dt.timestamp() * 1000)
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        number = float(value)
        return int(number if abs(number) >= 1e11 else number * 1000)
    if value is None or not str(value).strip():
        raise ValueError("missing transaction_time")
    text = str(value).strip()
    try:
        number = float(text)
    except ValueError:
        try:
            dt = datetime.fromisoformat(text.replace("Z", "+00:00"))
        except ValueError as exc:
            raise ValueError(f"unparseable transaction_time: {text!r}") from exc
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return int(dt.timestamp() * 1000)
    return parse_event_time_ms(number)


def _optional(row, name):
    value = row.get(name)
    if value is None or (isinstance(value, str) and not value.strip()):
        return None
    return value


def _number(row, name, default, cast=int):
    value = _optional(row, name)
    return default if value is None else cast(float(value))


def _text(row, name, default=""):
    value = _optional(row, name)
    return default if value is None else str(value).strip()


def normalise(row, seq, t0_ms, run_start_ms, speed, now_ms, run_id=None):
    """One source row -> (19-field transaction, rebased event-time ms)."""
    if speed <= 0:
        raise ValueError("speed must be > 0")
    for field in REQUIRED:
        if _optional(row, field) is None:
            raise ValueError(f"row {seq} missing required field {field!r}")
    card_id = _text(row, "card_id")
    if not card_id:
        raise ValueError(f"row {seq} has an empty card_id")
    src_ms = parse_event_time_ms(row["transaction_time"])
    if t0_ms is None:
        t0_ms = src_ms
    event_ms = run_start_ms + int(round((src_ms - t0_ms) / speed))
    amount = _number(row, "amount", 0)
    old_balance = _number(row, "old_balance", 10_000_000)
    new_balance = _number(
        row, "new_balance", max(0, old_balance - amount)
    )
    label = _optional(row, "is_fraud_label")
    default_txn_id = f"replay_{run_id}_{seq:08d}" if run_id else f"replay_{seq:08d}"
    values = {
        "transaction_id": _text(row, "transaction_id", default_txn_id),
        "account_id": _text(row, "account_id", DEFAULTS["account_id"]),
        "card_id": card_id,
        "amount": amount,
        "currency": _text(row, "currency", DEFAULTS["currency"]),
        "merchant_id": _text(row, "merchant_id", DEFAULTS["merchant_id"]),
        "merchant_category": _text(
            row, "merchant_category", DEFAULTS["merchant_category"]
        ),
        "channel": _text(row, "channel", DEFAULTS["channel"]),
        "country": _text(row, "country", DEFAULTS["country"]),
        "city": _text(row, "city", DEFAULTS["city"]),
        "latitude": _number(row, "latitude", DEFAULTS["latitude"], float),
        "longitude": _number(row, "longitude", DEFAULTS["longitude"], float),
        "device_id": _text(row, "device_id", DEFAULTS["device_id"]),
        "ip_address": _text(row, "ip_address", DEFAULTS["ip_address"]),
        "old_balance": old_balance,
        "new_balance": new_balance,
        "transaction_time": iso(event_ms),
        "ingested_at": iso(now_ms),
        "is_fraud_label": None if label is None else int(float(label)),
    }
    return {field: values[field] for field in FIELDS}, event_ms


def read_rows(path, limit=0):
    """Yield rows from a CSV or Parquet file; `limit=0` means all rows."""
    path = Path(path)
    suffix = path.suffix.lower()
    emitted = 0
    if suffix == ".csv":
        with path.open("r", encoding="utf-8-sig", newline="") as handle:
            for row in csv.DictReader(handle):
                if limit and emitted >= limit:
                    return
                emitted += 1
                yield row
        return
    if suffix in (".parquet", ".pq"):
        import pyarrow.parquet as pq

        parquet = pq.ParquetFile(path)
        for batch in parquet.iter_batches(batch_size=1024):
            for row in batch.to_pylist():
                if limit and emitted >= limit:
                    return
                emitted += 1
                yield row
        return
    raise ValueError(f"unsupported source {path.suffix!r}: use .csv or .parquet")


def replay(rows, speed, sender, clock=time.time, wait=time.sleep, run_id=None):
    """Send rows on a timeline compressed by `speed`; returns count sent."""
    if speed <= 0:
        raise ValueError("speed must be > 0")
    # shortcut: sorts all rows in RAM; use --limit or an external sort for files larger than RAM.
    keyed = []
    for seq, row in enumerate(rows):
        if _optional(row, "transaction_time") is None:
            raise ValueError(f"row {seq} missing required field 'transaction_time'")
        keyed.append((parse_event_time_ms(row["transaction_time"]), seq, row))
    keyed.sort(key=lambda item: item[0])
    run_start_ms = int(clock() * 1000)
    t0_ms = None
    sent = 0
    for src_ms, seq, row in keyed:
        if t0_ms is None:
            t0_ms = src_ms
        due_ms = run_start_ms + int(round((src_ms - t0_ms) / speed))
        wait(max(0.0, (due_ms - int(clock() * 1000)) / 1000))
        txn, event_ms = normalise(
            row, seq, t0_ms, run_start_ms, speed, int(clock() * 1000),
            run_id=run_id,
        )
        sender(txn, event_ms)
        sent += 1
        if sent % 1000 == 0:
            log.info("replayed %d rows", sent)
    return sent


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", required=True, help="CSV or Parquet file")
    parser.add_argument("--limit", type=int, default=0,
                        help="max rows read from the file before sorting (0 = all)")
    parser.add_argument("--speed", type=float, default=10.0,
                        help="event-time compression factor (>0)")
    parser.add_argument("--topic", default=cfg.topic_transactions)
    args = parser.parse_args(argv)
    if args.limit < 0:
        parser.error("--limit must be >= 0")
    if not math.isfinite(args.speed) or args.speed <= 0:
        parser.error("--speed must be a finite number > 0")
    if not args.topic.strip():
        parser.error("--topic must not be empty")
    if not Path(args.source).is_file():
        parser.error(f"source not found: {args.source}")

    from common import ensure_topics, new_producer

    ensure_topics([args.topic])
    producer = new_producer()

    def send(txn, event_ms):
        producer.send(
            args.topic,
            key=txn["card_id"],
            value=txn,
            timestamp_ms=event_ms,
        )

    started = time.time()
    try:
        count = replay(
            read_rows(args.source, args.limit), args.speed, send,
            run_id=secrets.token_hex(4),
        )
        producer.flush(timeout=60)
    finally:
        producer.close(timeout=10)
    elapsed = time.time() - started
    log.info(
        "sent %d rows from %s to %s at speed %gx in %.1fs",
        count, args.source, args.topic, args.speed, elapsed,
    )
    print(json.dumps({"sent": count, "topic": args.topic,
                      "elapsed_s": round(elapsed, 2)}))


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    main()
