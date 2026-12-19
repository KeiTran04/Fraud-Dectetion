"""Offline reconciliation and quality metrics with DuckDB over the lake.

Answers the questions a reviewer will ask:
  1. did every alert's transaction reach the lake?   (coverage)
  2. what does the traffic look like?                (rates)
  3. are detection alerts right, and what share of labelled fraud do they
     catch?                                          (precision / recall)

Detection metrics exclude `LATE_DATA` (audit-only alerts) and only use rows
older than the 150s lake-flush grace period.

Recall is transaction-level: the generator labels every transaction of an
R2 burst (7) but the rule alerts once, on the sixth (the seventh is held by
refire), so R2 `txn_recall` has a structural ceiling of 1/7. `incident_recall`
counts whether each (card, 5-minute) cluster with labelled fraud got at least
one alert, which is the number to read for "did we catch the fraud".
`FRAUD_RATE=2%` is the rate of fraud generation events: R1 events add 2
transactions (1 labelled) and R2 events add 7 labelled ones, so about 7.5% of
transactions carry `is_fraud_label=1`.

    python -m scripts.audit
"""
from datetime import datetime, timedelta, timezone

from jobs.duckdb_utils import sql_str
from jobs.lake_lock import lake_lock
from settings import cfg

ALERT_GRACE_S = 150
LAKE_LEAD_S = 60
INCIDENT_BUCKET_S = 300
QUALITY_HEADERS = [
    "rule_id", "matched_alerts", "missing_txn", "tp_alerts", "precision",
    "fraud_txns_hit", "fraud_txns", "txn_recall",
    "incidents_hit", "fraud_incidents", "incident_recall",
]


def show(title, rows, headers):
    print(f"\n{title}")
    print("  " + "  ".join(f"{h:<20}" for h in headers))
    for row in rows:
        print("  " + "  ".join(f"{str(v):<20}" for v in row))


def _scan_bounds(start, end):
    """Loose ISO-string bounds for Parquet file/row-group pruning.

    `iso()` drops '.000000', so comparing against a fractional bound would
    order '...:00Z' after '...:00.500000Z'. Plain second prefixes sort before
    every timestamp in that second, so widen by one second; SQL keeps the
    exact [start, end) window.
    """
    lo = start.strftime("%Y-%m-%dT%H:%M:%S")
    hi = (end + timedelta(seconds=1)).strftime("%Y-%m-%dT%H:%M:%S")
    return lo, hi


def lake_view_sql(pattern, start, end):
    """SQL view over the exact lake window; bounds also push into Parquet stats."""
    lo, hi = _scan_bounds(start, end)
    return f"""CREATE OR REPLACE VIEW lake_raw AS
        SELECT * FROM read_parquet({sql_str(pattern)}, hive_partitioning=true)
        WHERE ingested_at >= {sql_str(lo)} AND ingested_at < {sql_str(hi)}
          AND epoch(CAST(ingested_at AS TIMESTAMP)) >= {start.timestamp():.6f}
          AND epoch(CAST(ingested_at AS TIMESTAMP)) < {end.timestamp():.6f}"""


def lake_start(start):
    """Start the lake 60s before the alert window: a transaction is ingested
    before its alert's created_at, so border alerts would otherwise look
    missing from the lake and trip a false coverage WARN."""
    return start - timedelta(seconds=LAKE_LEAD_S)


def load_txns(con, start, end, scoped=False):
    """Materialise unique window transactions plus card/time for incidents.

    `scoped` keeps only labelled fraud and transactions referenced by alerts:
    nothing else is joined by coverage or quality metrics, and this avoids
    loading the whole window when the lake grows."""
    scope = (
        " AND (is_fraud_label = 1"
        " OR transaction_id IN (SELECT transaction_id FROM alert_rows)"
        " OR transaction_id IN (SELECT transaction_id FROM alert_txns))"
        if scoped else ""
    )
    con.execute(
        f"""CREATE OR REPLACE TABLE txns AS
           SELECT transaction_id,
                  max(is_fraud_label) AS label,
                  max(card_id) AS card_id,
                  max(transaction_time) AS transaction_time
           FROM lake_raw
           WHERE epoch(CAST(ingested_at AS TIMESTAMP)) >= ?
             AND epoch(CAST(ingested_at AS TIMESTAMP)) < ?{scope}
           GROUP BY 1""",
        [start.timestamp(), end.timestamp()],
    )


def quality_metrics(con):
    """One dict per rule plus an ALL row from `alert_rows` + `txns`.

    Alerts whose transaction is missing from the lake are counted in
    `missing_txn` instead of being dropped or folded into precision."""
    fraud_total = con.execute("SELECT count(*) FROM txns WHERE label = 1").fetchone()[0]
    clusters = (
        "SELECT card_id, CAST(floor(epoch(CAST(transaction_time AS TIMESTAMP)) / "
        f"{INCIDENT_BUCKET_S}) AS BIGINT) AS bucket "
        "FROM txns WHERE label = 1 GROUP BY 1, 2"
    )
    incident_total = con.execute(f"SELECT count(*) FROM ({clusters})").fetchone()[0]
    hits = dict(con.execute(
        f"""SELECT coalesce(a.rule_id, 'ALL'),
                   count(DISTINCT c.card_id || ':' || CAST(c.bucket AS VARCHAR))
            FROM ({clusters}) c
            JOIN txns t ON t.card_id = c.card_id
                       AND CAST(floor(epoch(CAST(t.transaction_time AS TIMESTAMP)) / {INCIDENT_BUCKET_S}) AS BIGINT) = c.bucket
            JOIN alert_rows a ON a.transaction_id = t.transaction_id
                             AND a.rule_id <> 'LATE_DATA'
            GROUP BY GROUPING SETS ((a.rule_id), ())"""
    ).fetchall())
    rows = con.execute(
        """SELECT coalesce(a.rule_id, 'ALL') AS rule_id,
                  count(*) FILTER (WHERE t.transaction_id IS NOT NULL) AS matched,
                  count(*) FILTER (WHERE t.transaction_id IS NULL) AS missing,
                  count(*) FILTER (WHERE t.label = 1) AS tp,
                  count(DISTINCT a.transaction_id) FILTER (WHERE t.label = 1) AS detected
           FROM alert_rows a
           LEFT JOIN txns t ON t.transaction_id = a.transaction_id
           WHERE a.rule_id <> 'LATE_DATA'
           GROUP BY GROUPING SETS ((a.rule_id), ())
           ORDER BY 1"""
    ).fetchall()
    metrics = []
    for rule, matched, missing, tp, detected in rows:
        incident_hit = hits.get(rule, 0)
        metrics.append({
            "rule_id": rule,
            "matched_alerts": matched,
            "missing_txn": missing,
            "tp_alerts": tp,
            "precision": 100.0 * tp / matched if matched else 0.0,
            "fraud_txns_hit": detected,
            "fraud_txns": fraud_total,
            "txn_recall": 100.0 * detected / fraud_total if fraud_total else 0.0,
            "incidents_hit": incident_hit,
            "fraud_incidents": incident_total,
            "incident_recall": 100.0 * incident_hit / incident_total if incident_total else 0.0,
        })
    return sorted(metrics, key=lambda m: m["rule_id"] == "ALL")


def main():
    import tempfile

    import duckdb

    from common import connect_db
    from jobs.duckdb_utils import configure_duckdb, insert_rows

    end = datetime.now(timezone.utc) - timedelta(seconds=ALERT_GRACE_S)
    start = end - timedelta(hours=cfg.audit_window_hours)
    window_start = lake_start(start)
    with tempfile.TemporaryDirectory(prefix="fraud-audit-") as tmpdir:
        con = duckdb.connect(f"{tmpdir}/audit.duckdb")
        try:
            configure_duckdb(
                con,
                cfg.minio_endpoint,
                cfg.minio_access_key,
                cfg.minio_secret_key,
                memory_limit=cfg.audit_memory_limit,
                temp_directory=f"{tmpdir}/spill",
            )
            con.execute(
                "CREATE TABLE alert_rows ("
                "alert_id VARCHAR, transaction_id VARCHAR, rule_id VARCHAR)"
            )

            with connect_db() as conn:
                coverage_rows = conn.execute(
                    # older than the grace period: anything newer legitimately
                    # is not in the lake yet, flagging it would be a false alarm
                    "SELECT transaction_id FROM alerts "
                    "WHERE created_at >= now() - make_interval(hours => %s) "
                    "AND created_at < now() - interval '150 seconds' "
                    "ORDER BY created_at DESC LIMIT 1000",
                    (cfg.audit_window_hours,),
                ).fetchall()
                late_total = conn.execute(
                    "SELECT count(*) FROM alerts "
                    "WHERE rule_id = 'LATE_DATA' "
                    "AND created_at >= now() - make_interval(hours => %s) "
                    "AND created_at < now() - interval '150 seconds'",
                    (cfg.audit_window_hours,),
                ).fetchone()[0]
                # Server-side cursor keeps Postgres rows bounded; DuckDB inserts
                # in 1000-row multi-row statements (no pyarrow dependency).
                with conn.cursor(name="audit_alerts") as cur:
                    cur.execute(
                        "SELECT alert_id, transaction_id, rule_id FROM alerts "
                        "WHERE rule_id <> 'LATE_DATA' "
                        "AND created_at >= now() - make_interval(hours => %s) "
                        "AND created_at < now() - interval '150 seconds'",
                        (cfg.audit_window_hours,),
                    )
                    while batch := cur.fetchmany(10_000):
                        insert_rows(
                            con,
                            "alert_rows",
                            ["alert_id", "transaction_id", "rule_id"],
                            batch,
                            chunk_size=1000,
                        )

            con.execute("CREATE TABLE alert_txns (transaction_id VARCHAR)")
            insert_rows(
                con,
                "alert_txns",
                ["transaction_id"],
                coverage_rows,
                chunk_size=1000,
            )

            pattern = f"s3://{cfg.lake_bucket}/{cfg.lake_prefix}/**/*.parquet"
            with lake_lock():
                con.execute(lake_view_sql(pattern, window_start, end))
                load_txns(con, window_start, end, scoped=True)

                total, coverage = con.execute(
                    """SELECT (SELECT count(*) FROM alert_txns),
                              (SELECT count(*) FROM alert_txns a
                               WHERE EXISTS (SELECT 1 FROM txns t
                                             WHERE t.transaction_id = a.transaction_id))"""
                ).fetchone()
                lake_rows = con.execute(
                    "SELECT count(*) FROM lake_raw"
                ).fetchone()[0]

                print(f"lake rows (window)    : {lake_rows:,}")
                print(f"lake unique txns      : {con.execute('SELECT count(*) FROM txns').fetchone()[0]:,}"
                      f" in audit window ({cfg.audit_window_hours}h, older than 150s)")
                print(f"alerts checked        : {total:,} (in window, older than 2.5 min)")
                print(f"alerts found in lake  : {coverage:,}" + (
                    f"  ({100 * coverage / total:.1f}% coverage)" if total else ""))

                show("top cards by transaction count (window)",
                     con.execute("SELECT card_id, count(*) c, sum(amount) total FROM lake_raw "
                                 "GROUP BY 1 ORDER BY c DESC LIMIT 5").fetchall(),
                     ["card_id", "count", "amount"])
                show("volume by merchant_category (window)",
                     con.execute("SELECT merchant_category, count(*) c, avg(amount)::BIGINT avg_amount "
                                 "FROM lake_raw GROUP BY 1 ORDER BY c DESC").fetchall(),
                     ["category", "count", "avg_amount"])

                quality = quality_metrics(con)
                show(f"detection quality (last {cfg.audit_window_hours}h, LATE_DATA excluded; "
                     f"{late_total:,} late alerts skipped)",
                     [
                         (
                             m["rule_id"], m["matched_alerts"], m["missing_txn"], m["tp_alerts"],
                             f"{m['precision']:.1f}%", m["fraud_txns_hit"], m["fraud_txns"],
                             f"{m['txn_recall']:.1f}%", m["incidents_hit"],
                             m["fraud_incidents"], f"{m['incident_recall']:.1f}%",
                         )
                         for m in quality
                     ],
                     QUALITY_HEADERS)

                if total and coverage < total:
                    print(f"\nWARN: {total - coverage} alerts reference transactions missing from the lake")
                    return 1
                return 0
        finally:
            con.close()


if __name__ == "__main__":
    raise SystemExit(main())
