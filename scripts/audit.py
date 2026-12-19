"""Offline reconciliation and quality metrics with DuckDB over the lake.

Answers the questions a reviewer will ask:
  1. did every alert's transaction reach the lake?   (coverage)
  2. what does the traffic look like?                (rates)
  3. are detection alerts right, and what share of labelled fraud do they
     catch?                                          (precision / recall)

Detection metrics exclude `LATE_DATA` (audit-only alerts) and only use rows
older than the 150s lake-flush grace period. Recall is transaction-level: an
R2 burst labels 7 transactions but raises 1 alert (on the seventh), so R2
recall has a structural ceiling of 1/7; this is reported as measured.

    python -m scripts.audit
"""
from datetime import datetime, timedelta, timezone

from settings import cfg


def show(title, rows, headers):
    print(f"\n{title}")
    print("  " + "  ".join(f"{h:<20}" for h in headers))
    for row in rows:
        print("  " + "  ".join(f"{str(v):<20}" for v in row))


def _scan_bounds(start, end):
    """Loose ISO-string bounds for pyarrow file/row-group pruning.

    `iso()` drops '.000000', so comparing against a fractional bound would
    order '...:00Z' after '...:00.500000Z'. Plain second prefixes sort before
    every timestamp in that second, so widen by one second; SQL keeps the
    exact [start, end) window.
    """
    lo = start.strftime("%Y-%m-%dT%H:%M:%S")
    hi = (end + timedelta(seconds=1)).strftime("%Y-%m-%dT%H:%M:%S")
    return lo, hi


def main():
    import duckdb
    import pyarrow.dataset as ds

    from common import connect_db
    from jobs.lake_writer import filesystem

    end = datetime.now(timezone.utc) - timedelta(seconds=150)
    start = end - timedelta(hours=cfg.audit_window_hours)
    lo, hi = _scan_bounds(start, end)

    dataset = ds.dataset(
        f"{cfg.lake_bucket}/{cfg.lake_prefix}",
        filesystem=filesystem(),
        format="parquet",
        partitioning="hive",
    )
    # Don't load the whole lake: push the window filter into pyarrow so only
    # matching files/row groups are read, then let DuckDB stream the rows.
    window = dataset.filter(
        (ds.field("ingested_at") >= lo) & (ds.field("ingested_at") < hi)
    )
    con = duckdb.connect()
    con.register("lake_raw", window)

    # Numeric epoch, not `CAST(ingested_at AS TIMESTAMPTZ) >= ...`: DuckDB
    # 0.10 pushes that cast filter into the Arrow scan and compares it wrongly
    # against the VARCHAR column (returns 0 rows).
    con.execute(
        """CREATE TABLE txns AS
           SELECT transaction_id, max(is_fraud_label) AS label
           FROM lake_raw
           WHERE epoch(CAST(ingested_at AS TIMESTAMP)) >= ?
             AND epoch(CAST(ingested_at AS TIMESTAMP)) < ?
           GROUP BY 1""",
        [start.timestamp(), end.timestamp()],
    )

    with connect_db() as conn:
        coverage_rows = conn.execute(
            # older than the grace period: anything newer legitimately is not
            # in the lake yet, and flagging it would be a false alarm
            "SELECT transaction_id FROM alerts "
            "WHERE created_at >= now() - make_interval(hours => %s) "
            "AND created_at < now() - interval '150 seconds' "
            "ORDER BY created_at DESC LIMIT 1000",
            (cfg.audit_window_hours,),
        ).fetchall()
        quality_rows = conn.execute(
            "SELECT alert_id, transaction_id, rule_id FROM alerts "
            "WHERE rule_id <> 'LATE_DATA' "
            "AND created_at >= now() - make_interval(hours => %s) "
            "AND created_at < now() - interval '150 seconds'",
            (cfg.audit_window_hours,),
        ).fetchall()
        late_total = conn.execute(
            "SELECT count(*) FROM alerts "
            "WHERE rule_id = 'LATE_DATA' "
            "AND created_at >= now() - make_interval(hours => %s) "
            "AND created_at < now() - interval '150 seconds'",
            (cfg.audit_window_hours,),
        ).fetchone()[0]

    con.execute("CREATE TABLE alert_txns (transaction_id VARCHAR)")
    con.executemany(
        "INSERT INTO alert_txns VALUES (?)", [(t,) for (t,) in coverage_rows]
    )
    con.execute(
        "CREATE TABLE alert_rows ("
        "alert_id VARCHAR, transaction_id VARCHAR, rule_id VARCHAR)"
    )
    con.executemany(
        "INSERT INTO alert_rows VALUES (?, ?, ?)",
        [(a, t, r) for (a, t, r) in quality_rows],
    )

    total, coverage = con.execute(
        """SELECT (SELECT count(*) FROM alert_txns),
                  (SELECT count(*) FROM alert_txns a
                   WHERE EXISTS (SELECT 1 FROM txns t
                                 WHERE t.transaction_id = a.transaction_id))"""
    ).fetchone()

    print(f"lake rows (window)    : {con.execute('SELECT count(*) FROM lake_raw').fetchone()[0]:,}")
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

    fraud_total = con.execute(
        "SELECT count(*) FROM txns WHERE label = 1"
    ).fetchone()[0]
    matched = con.execute(
        """SELECT a.rule_id,
                  count(*) AS matched_alerts,
                  count(*) FILTER (WHERE t.label = 1) AS tp_alerts
           FROM alert_rows a
           JOIN txns t ON t.transaction_id = a.transaction_id
           GROUP BY 1
           ORDER BY 1"""
    ).fetchall()
    detected = dict(con.execute(
        """SELECT a.rule_id, count(DISTINCT a.transaction_id)
           FROM alert_rows a
           JOIN txns t ON t.transaction_id = a.transaction_id AND t.label = 1
           GROUP BY 1"""
    ).fetchall())
    all_tp = con.execute(
        """SELECT count(DISTINCT a.transaction_id)
           FROM alert_rows a
           JOIN txns t ON t.transaction_id = a.transaction_id AND t.label = 1"""
    ).fetchone()[0]

    quality = []
    total_matched = total_tp = 0
    for rule, n, tp in matched:
        total_matched += n
        total_tp += tp
        precision = 100.0 * tp / n if n else 0.0
        recall = 100.0 * detected.get(rule, 0) / fraud_total if fraud_total else 0.0
        quality.append((rule, n, tp, f"{precision:.1f}%",
                        detected.get(rule, 0), fraud_total, f"{recall:.1f}%"))
    all_precision = 100.0 * total_tp / total_matched if total_matched else 0.0
    all_recall = 100.0 * all_tp / fraud_total if fraud_total else 0.0
    quality.append(("ALL", total_matched, total_tp, f"{all_precision:.1f}%",
                    all_tp, fraud_total, f"{all_recall:.1f}%"))
    show(f"detection quality (last {cfg.audit_window_hours}h, LATE_DATA excluded; "
         f"{late_total:,} late alerts skipped)",
         quality,
         ["rule_id", "matched_alerts", "tp_alerts", "precision",
          "fraud_txns_hit", "fraud_txns", "recall"])

    if total and coverage < total:
        print(f"\nWARN: {total - coverage} alerts reference transactions missing from the lake")
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
