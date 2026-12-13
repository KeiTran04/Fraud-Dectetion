"""Proves the claims in the README. Every check is a real query against the
running stack; nothing here is mocked.

    python -m scripts.verify     # exits 1 if anything is red
"""
import sys
import time
from datetime import datetime, timezone

import pyarrow.dataset as ds
from kafka import KafkaConsumer, TopicPartition

from common import connect_db
from settings import cfg

results = []


def check(name, fn):
    try:
        ok, detail = fn()
    except Exception as exc:  # a broken stack should show as FAIL, not a traceback
        ok, detail = False, f"{type(exc).__name__}: {exc}"
    results.append((ok, name, detail))


def kafka():
    return KafkaConsumer(bootstrap_servers=cfg.kafka_brokers, request_timeout_ms=5000)


def total_offsets(client, topic):
    parts = client.partitions_for_topic(topic) or set()
    if not parts:
        return 0
    ends = client.end_offsets([TopicPartition(topic, p) for p in parts])
    return sum(ends.values())


def scalar(sql, params=()):
    with connect_db() as conn:
        return conn.execute(sql, params).fetchone()[0]


def topics():
    client = kafka()
    try:
        parts = {t: len(client.partitions_for_topic(t) or ()) for t in
                 (cfg.topic_transactions, cfg.topic_alerts)}
    finally:
        client.close()
    ok = all(n == cfg.partitions for n in parts.values())
    return ok, str(parts)


def generator_rate():
    client = kafka()
    try:
        before = total_offsets(client, cfg.topic_transactions)
        time.sleep(5)
        rate = (total_offsets(client, cfg.topic_transactions) - before) / 5
    finally:
        client.close()
    return rate >= cfg.tps * 0.7, f"{rate:.0f}/s (target {cfg.tps})"


def alerts_flowing():
    """LATE_DATA alerts are audit rows, not detections, so they do not count here."""
    client = kafka()
    try:
        before = total_offsets(client, cfg.topic_alerts)
        time.sleep(10)
        delta = total_offsets(client, cfg.topic_alerts) - before
    finally:
        client.close()
    detected = scalar(
        "SELECT count(*) FROM alerts WHERE rule_id <> 'LATE_DATA' "
        "AND created_at > now() - interval '5 minutes'"
    )
    return delta > 0 and detected > 0, f"+{delta} alerts in 10s, {detected} recent detections"


def no_duplicate_alerts():
    dupes = scalar("SELECT count(*) FROM (SELECT alert_id FROM alerts "
                   "GROUP BY 1 HAVING count(*) > 1) d")
    return dupes == 0, f"{dupes} duplicate alert_id"


def no_lost_blocks():
    # A card blocked by an earlier alert keeps that alert's id, so check the card
    # is blocked, not that this exact alert id caused it.
    lost = scalar(
        """SELECT count(*) FROM alerts a
           LEFT JOIN cards_state c
             ON c.card_id = a.card_id AND c.status = 'BLOCKED'
           WHERE a.status = 'AUTO_BLOCKED' AND c.card_id IS NULL"""
    )
    return lost == 0, f"{lost} auto-blocked alerts without a blocked card"


def latency_p95():
    """Live detection latency. Rows replayed from a backlog after a restart are
    excluded: catching up is throughput, not latency. If almost nothing fresh
    arrived, the pipeline is stalled and that is a failure too."""
    fresh = (
        "rule_id <> 'LATE_DATA' "
        "AND transaction_time > now() - interval '60 seconds'"
    )
    live = scalar(f"SELECT count(*) FROM alerts WHERE {fresh}")
    if live < 10:
        return False, f"only {live} fresh detections in the last minute"
    p95 = scalar(
        f"""SELECT percentile_cont(0.95) WITHIN GROUP (
               ORDER BY extract(epoch FROM detection_ts - transaction_time))
           FROM alerts WHERE {fresh}"""
    )
    return p95 < 8, f"p95 {p95:.2f}s over {live} fresh alerts (SLO1 < 8s)"


def lake_fresh():
    dataset = ds.dataset(
        f"{cfg.lake_bucket}/{cfg.lake_prefix}",
        filesystem=ds_filesystem(),
        format="parquet",
        partitioning="hive",
    )
    files = dataset.files
    newest = max(dataset_file_mtime(f) for f in files)
    age = (datetime.now(timezone.utc) - newest).total_seconds()
    return age < 180, f"{len(files)} files, newest {age:.0f}s ago (SLO2 < 120s + flush)"


def ds_filesystem():
    from jobs.lake_writer import filesystem

    return filesystem()


def dataset_file_mtime(path):
    info = ds_filesystem().get_file_info(path)
    mtime = info.mtime
    if mtime.tzinfo is None:
        mtime = mtime.replace(tzinfo=timezone.utc)
    return mtime


def review_table_works():
    alert = scalar("SELECT alert_id FROM alerts WHERE status = 'PENDING' LIMIT 1")
    if alert is None:
        return False, "no PENDING alert to review yet"
    with connect_db() as conn:
        conn.execute("UPDATE alerts SET status = 'PENDING' WHERE alert_id = %s", (alert,))
        conn.commit()
        row = conn.execute(
            "INSERT INTO audit_log (alert_id, actor, action, note) "
            "VALUES (%s, 'verify', 'PING', 'verify.py') RETURNING id",
            (alert,),
        ).fetchone()
        conn.commit()
    return row is not None, "audit_log accepts writes"


def main():
    check("kafka topics with %d partitions" % cfg.partitions, topics)
    check("generator rate", generator_rate)
    check("alerts flowing", alerts_flowing)
    check("no duplicate alert_id", no_duplicate_alerts)
    check("no lost blocks", no_lost_blocks)
    check("detection latency p95", latency_p95)
    check("lake parquet fresh", lake_fresh)
    check("review + audit", review_table_works)

    for ok, name, detail in results:
        print(f"{'PASS' if ok else 'FAIL'}  {name:<32} {detail}")
    failed = sum(1 for ok, _, _ in results if not ok)
    print(f"\n{len(results) - failed}/{len(results)} passed")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
