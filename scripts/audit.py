"""Offline reconciliation: DuckDB over the MinIO parquet files.

Answers the two questions a reviewer will ask:
  1. did every alert's transaction reach the lake?  (coverage)
  2. what does the traffic look like?               (rates)

    python -m scripts.audit
"""
import duckdb
import pyarrow.dataset as ds

from common import connect_db
from jobs.lake_writer import filesystem
from settings import cfg


def show(title, rows, headers):
    print(f"\n{title}")
    print("  " + "  ".join(f"{h:<20}" for h in headers))
    for row in rows:
        print("  " + "  ".join(f"{str(v):<20}" for v in row))


def main():
    dataset = ds.dataset(
        f"{cfg.lake_bucket}/{cfg.lake_prefix}",
        filesystem=filesystem(),
        format="parquet",
        partitioning="hive",
    )
    table = dataset.to_table()
    con = duckdb.connect()
    con.register("txns", table)

    with connect_db() as conn:
        alerts = conn.execute(
            # older than 2 flush windows: anything newer legitimately is not in
            # the lake yet, and flagging it would be a false alarm
            "SELECT transaction_id FROM alerts "
            "WHERE created_at < now() - interval '150 seconds' "
            "ORDER BY created_at DESC LIMIT 1000"
        ).fetchall()
    con.execute("CREATE TABLE alert_txns (transaction_id VARCHAR)")
    con.executemany("INSERT INTO alert_txns VALUES (?)", [(t,) for (t,) in alerts])

    total, coverage = con.execute(
        """SELECT (SELECT count(*) FROM alert_txns),
                  (SELECT count(*) FROM alert_txns a
                   WHERE EXISTS (SELECT 1 FROM txns t
                                 WHERE t.transaction_id = a.transaction_id))"""
    ).fetchone()

    print(f"lake rows            : {con.execute('SELECT count(*) FROM txns').fetchone()[0]:,}")
    print(f"alerts checked       : {total:,} (older than 2.5 min)")
    print(f"alerts found in lake : {coverage:,}" + (
        f"  ({100 * coverage / total:.1f}% coverage)" if total else ""))

    show("top cards by transaction count",
         con.execute("SELECT card_id, count(*) c, sum(amount) total FROM txns "
                     "GROUP BY 1 ORDER BY c DESC LIMIT 5").fetchall(),
         ["card_id", "count", "amount"])
    show("volume by merchant_category",
         con.execute("SELECT merchant_category, count(*) c, avg(amount)::BIGINT avg_amount "
                     "FROM txns GROUP BY 1 ORDER BY c DESC").fetchall(),
         ["category", "count", "avg_amount"])

    if total and coverage < total:
        print(f"\nWARN: {total - coverage} alerts reference transactions missing from the lake")
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
