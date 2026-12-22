"""Raw transactions -> Parquet on MinIO, one file per flush window.

Plain consumer on purpose: this path may lose a duplicate, never an alert, and
it keeps PyFlink out of the Parquet/S3 jar dance. Promote to Flink Job2 when
you need exactly-once lake writes or more than ~5k TPS.

shortcut: no compaction, no dedup. One file per `LAKE_FLUSH_SEC` per writer;
query with `QUALIFY row_number() over (partition by transaction_id) = 1`.
"""
import io
import json
import logging
import time
import uuid
from datetime import datetime, timezone

import pyarrow as pa
import pyarrow.parquet as pq

from common import ensure_topics, new_consumer
from generator.model import FIELDS, parse_iso
from settings import cfg

log = logging.getLogger("lake-writer")

# Field types keyed by the canonical FIELDS order from generator.model. A change
# to FIELDS without a matching entry here fails loudly at import (assert below)
# instead of silently dropping a column from the lake.
_TYPES = {
    "transaction_id": pa.string(),
    "account_id": pa.string(),
    "card_id": pa.string(),
    "amount": pa.int64(),
    "currency": pa.string(),
    "merchant_id": pa.string(),
    "merchant_category": pa.string(),
    "channel": pa.string(),
    "country": pa.string(),
    "city": pa.string(),
    "latitude": pa.float64(),
    "longitude": pa.float64(),
    "device_id": pa.string(),
    "ip_address": pa.string(),
    "old_balance": pa.int64(),
    "new_balance": pa.int64(),
    "transaction_time": pa.timestamp("ms"),
    "ingested_at": pa.timestamp("ms"),
    "is_fraud_label": pa.int32(),
}

assert set(_TYPES) == set(FIELDS), "lake_writer type map and FIELDS drifted"

SCHEMA = pa.schema([(name, _TYPES[name]) for name in FIELDS])


def _naive_utc(value):
    """ISO timestamp string -> naive UTC datetime for pa.timestamp('ms')."""
    dt = parse_iso(value)
    return None if dt is None else dt.replace(tzinfo=None)


def filesystem():
    return pa.fs.S3FileSystem(
        endpoint_override=cfg.minio_endpoint.replace("http://", "").replace("https://", ""),
        access_key=cfg.minio_access_key,
        secret_key=cfg.minio_secret_key,
        scheme="http" if cfg.minio_endpoint.startswith("http://") else "https",
        region="us-east-1",
        allow_bucket_creation=True,
    )


def flush(fs, rows):
    if not rows:
        return
    stamp = datetime.now(timezone.utc)
    path = (
        f"{cfg.lake_bucket}/{cfg.lake_prefix}/dt={stamp:%Y-%m-%d}/hour={stamp:%H}"
        f"/part-{stamp:%Y%m%dT%H%M%S}-{uuid.uuid4().hex[:8]}.parquet"
    )
    table = pa.Table.from_pylist(rows, schema=SCHEMA)
    buffer = io.BytesIO()
    pq.write_table(table, buffer, compression="snappy")
    buffer.seek(0)
    with fs.open_output_stream(path) as out:
        out.write(buffer.getvalue())
    log.info("wrote %d rows -> %s", len(rows), path)


def main():
    ensure_topics([cfg.topic_transactions])
    fs = filesystem()
    fs.create_dir(cfg.lake_bucket)  # no-op when the bucket already exists
    consumer = new_consumer("lake-writer", [cfg.topic_transactions])
    rows, last_flush = [], time.time()

    for message in consumer:
        row = {name: message.value.get(name) for name in SCHEMA.names}
        row["transaction_time"] = _naive_utc(row["transaction_time"])
        row["ingested_at"] = _naive_utc(row["ingested_at"])
        rows.append(row)
        if time.time() - last_flush >= cfg.lake_flush_sec or len(rows) >= 50000:
            flush(fs, rows)
            # commit only after the file is durable: at-least-once, never a hole
            consumer.commit()
            rows, last_flush = [], time.time()

    flush(fs, rows)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    main()
