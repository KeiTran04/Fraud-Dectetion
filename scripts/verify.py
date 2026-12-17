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


def r1_flowing():
    """R1 is the only auto-block path, so prove it flows, not just any alert."""
    client = kafka()
    try:
        before = total_offsets(client, cfg.topic_alerts)
        time.sleep(10)
        delta = total_offsets(client, cfg.topic_alerts) - before
    finally:
        client.close()
    detected = scalar(
        "SELECT count(*) FROM alerts WHERE rule_id = 'R1_SMALL_LARGE' "
        "AND created_at > now() - interval '5 minutes'"
    )
    return delta > 0 and detected > 0, f"+{delta} alerts in 10s, {detected} recent R1"


def _test_alert(card, alert_id, txn_id):
    now = int(time.time() * 1000)
    return {
        "alert_id": alert_id,
        "transaction_id": txn_id,
        "card_id": card,
        "account_id": "ACC_VERIFY",
        "rule_id": "R1_SMALL_LARGE",
        "risk_score": 0.95,
        "fraud_reasons": ["verify"],
        "amount": 15_000_000,
        "window_start_ms": now - 1000,
        "transaction_time": "2026-10-10T07:00:12.000Z",
        "detection_ts": now,
    }


def blocker_logic():
    """Real dedup + re-block through handle_alert: same alert twice -> one row;
    a card unblocked by an analyst blocks again on the next fraud alert."""
    import uuid

    from blocker.main import handle_alert

    suffix = uuid.uuid4().hex[:10]
    card = f"CARD_VERIFY_{suffix}"
    a1 = _test_alert(card, f"verify-{suffix}-1", f"txn-{suffix}-1")
    a2 = _test_alert(card, f"verify-{suffix}-2", f"txn-{suffix}-2")
    conn = connect_db()
    try:
        handle_alert(conn, a1)
        handle_alert(conn, a1)  # duplicate delivery
        rows = scalar("SELECT count(*) FROM alerts WHERE card_id = %s", (card,))
        blocked = conn.execute(
            "SELECT status FROM cards_state WHERE card_id = %s", (card,)).fetchone()[0]
        conn.execute(
            "UPDATE cards_state SET status = 'ACTIVE', released_at = now() WHERE card_id = %s",
            (card,))
        conn.commit()
        handle_alert(conn, a2)  # new fraud after an analyst unblock
        reblocked = conn.execute(
            "SELECT status FROM cards_state WHERE card_id = %s", (card,)).fetchone()[0]
    finally:
        conn.rollback()
        conn.execute("DELETE FROM alerts WHERE card_id = %s", (card,))
        conn.execute("DELETE FROM cards_state WHERE card_id = %s", (card,))
        conn.execute("DELETE FROM audit_log WHERE alert_id LIKE %s", (f"verify-{suffix}%",))
        conn.commit()
        conn.close()
    ok = rows == 1 and blocked == "BLOCKED" and reblocked == "BLOCKED"
    return ok, f"dedup={rows} blocked={blocked} reblocked={reblocked}"


def no_lost_blocks():
    # A later release can legitimately make the card ACTIVE; only alerts created
    # after that release should still have left it blocked.
    lost = scalar(
        """SELECT count(*) FROM alerts a
           JOIN cards_state c ON c.card_id = a.card_id
           WHERE a.status = 'AUTO_BLOCKED'
             AND a.created_at > now() - interval '1 day'
             AND c.status <> 'BLOCKED'
             AND a.created_at > COALESCE(c.released_at, to_timestamp(0))"""
    )
    return lost == 0, f"{lost} auto-blocked alerts after a release left the card active"


def latency_p95():
    """R1 detection latency. Backlog rows are excluded: catching up is
    throughput, not latency. Almost no fresh R1 means the pipeline is stalled."""
    fresh = (
        "rule_id = 'R1_SMALL_LARGE' "
        "AND transaction_time > now() - interval '60 seconds'"
    )
    live = scalar(f"SELECT count(*) FROM alerts WHERE {fresh}")
    if live < 10:
        return False, f"only {live} fresh R1 alerts in the last minute"
    p95 = scalar(
        f"""SELECT percentile_cont(0.95) WITHIN GROUP (
               ORDER BY extract(epoch FROM detection_ts - transaction_time))
           FROM alerts WHERE {fresh}"""
    )
    return p95 < 8, f"p95 {p95:.2f}s over {live} fresh R1 alerts (SLO1 < 8s)"


def r2_rate_sane():
    """A rule that alerts on nearly every card is noise, not detection.
    At CARDS=100000 / 500 TPS ~15/s is expected (Poisson tail of ~1.6
    txns/card/5min plus 2% injected bursts); CARDS=10000 gave ~166/s."""
    n = scalar("SELECT count(*) FROM alerts WHERE rule_id = 'R2_VELOCITY' "
               "AND created_at > now() - interval '5 minutes'")
    per_s = n / 300
    return per_s < 50, f"R2 {per_s:.1f} alerts/s over 5 min (limit 50)"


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


def late_goes_to_review():
    """Late data is recorded for manual review (PENDING), never auto-blocked."""
    with connect_db() as conn:
        pending, total = conn.execute(
            "SELECT count(*) FILTER (WHERE status = 'PENDING'), count(*) "
            "FROM alerts WHERE rule_id = 'LATE_DATA' "
            "AND created_at > now() - interval '2 minutes'"
        ).fetchone()
    return total > 0 and pending == total, f"{pending}/{total} recent LATE_DATA are PENDING review"


def pass_not_stored():
    """A score below REVIEW_RISK is PASS: no alert row, no card change."""
    import uuid

    from blocker.main import handle_alert

    suffix = uuid.uuid4().hex[:10]
    card = f"CARD_VERIFY_PASS_{suffix}"
    alert = _test_alert(card, f"verify-{suffix}-pass", f"txn-{suffix}-pass")
    alert["rule_id"] = "R2_VELOCITY"
    alert["risk_score"] = 0.59
    conn = connect_db()
    try:
        handle_alert(conn, alert, commit=False)
        rows = conn.execute(
            "SELECT count(*) FROM alerts WHERE alert_id = %s", (alert["alert_id"],)
        ).fetchone()[0]
        cards = conn.execute(
            "SELECT count(*) FROM cards_state WHERE card_id = %s", (card,)
        ).fetchone()[0]
        conn.rollback()
    finally:
        conn.close()
    return rows == 0 and cards == 0, f"PASS alert rows={rows} card rows={cards}"


def _http(method, path, key=None):
    import urllib.error
    import urllib.request

    req = urllib.request.Request(f"http://localhost:8000{path}", method=method)
    if key is not None:
        req.add_header("X-API-Key", key)
    try:
        with urllib.request.urlopen(req, timeout=5) as resp:
            return resp.status
    except urllib.error.HTTPError as err:
        return err.code


def api_key_auth():
    """Everything except /health requires the configured X-API-Key."""
    health = _http("GET", "/health")
    no_key = _http("GET", "/alerts")
    wrong = _http("GET", "/alerts", "wrong-key")
    good = _http("GET", "/alerts", cfg.api_key)
    docs_no_key = _http("GET", "/docs")
    docs_good = _http("GET", "/docs", cfg.api_key)
    ok = (
        health == 200
        and no_key == 401
        and wrong == 401
        and good == 200
        and docs_no_key == 401
        and docs_good == 200
    )
    return ok, (
        f"health={health} no_key={no_key} wrong={wrong} good={good} "
        f"docs_no_key={docs_no_key} docs_good={docs_good}"
    )


def main():
    check("kafka topics with %d partitions" % cfg.partitions, topics)
    check("generator rate", generator_rate)
    check("R1 alerts flowing", r1_flowing)
    check("blocker dedup + re-block", blocker_logic)
    check("no lost blocks", no_lost_blocks)
    check("R1 detection latency p95", latency_p95)
    check("R2 alert rate sane", r2_rate_sane)
    check("lake parquet fresh", lake_fresh)
    check("review + audit", review_table_works)
    check("late data in review queue", late_goes_to_review)
    check("PASS alert not stored", pass_not_stored)
    check("blocker API key auth", api_key_auth)

    for ok, name, detail in results:
        print(f"{'PASS' if ok else 'FAIL'}  {name:<32} {detail}")
    failed = sum(1 for ok, _, _ in results if not ok)
    print(f"\n{len(results) - failed}/{len(results)} passed")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
