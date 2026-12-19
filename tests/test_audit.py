from datetime import datetime, timedelta, timezone

import pytest

from jobs.duckdb_utils import insert_rows
from scripts.audit import (
    QUALITY_HEADERS,
    _scan_bounds,
    lake_start,
    lake_view_sql,
    load_txns,
    quality_metrics,
)


def test_scan_bounds_are_loose_superset_of_window():
    start = datetime(2026, 12, 18, 16, 0, 0, 500000, tzinfo=timezone.utc)
    end = start + timedelta(hours=24)
    lo, hi = _scan_bounds(start, end)
    # Python's isoformat() omits '.000000', so compare both shapes.
    inside = [
        "2026-12-18T16:00:00Z",
        "2026-12-18T16:00:00.499999Z",
        "2026-12-18T16:00:00.500000Z",
        "2026-12-18T16:00:00.500001Z",
        "2026-12-19T16:00:00Z",
        "2026-12-19T16:00:00.499999Z",
    ]
    outside = [
        "2026-12-18T15:59:59.999999Z",
        "2026-12-18T15:59:59Z",
        "2026-12-19T16:00:01Z",
        "2026-12-19T16:00:02.000001Z",
        "2026-12-20T00:00:00Z",
    ]
    assert all(lo <= s < hi for s in inside)
    assert all(not (lo <= s < hi) for s in outside)


def test_lake_view_sql_applies_loose_and_exact_window():
    start = datetime(2026, 12, 18, 16, 0, 0, 500000, tzinfo=timezone.utc)
    end = start + timedelta(hours=2)
    sql = lake_view_sql("s3://bucket/transactions/**/*.parquet", start, end)
    assert "read_parquet('s3://bucket/transactions/**/*.parquet'" in sql
    assert "hive_partitioning=true" in sql
    assert "ingested_at >= '2026-12-18T16:00:00'" in sql
    assert "ingested_at < '2026-12-18T18:00:01'" in sql
    assert f">= {start.timestamp():.6f}" in sql
    assert f"< {end.timestamp():.6f}" in sql


def test_insert_rows_chunks_with_parameters():
    duckdb = pytest.importorskip("duckdb")
    con = duckdb.connect()
    con.execute(
        "CREATE TABLE alert_rows "
        "(alert_id VARCHAR, transaction_id VARCHAR, rule_id VARCHAR)"
    )
    rows = [(f"a{i}", f"t{i}", "R2_VELOCITY") for i in range(5)]
    insert_rows(
        con,
        "alert_rows",
        ["alert_id", "transaction_id", "rule_id"],
        rows,
        chunk_size=2,
    )
    assert con.execute("SELECT count(*) FROM alert_rows").fetchone()[0] == 5
    assert con.execute(
        "SELECT transaction_id FROM alert_rows WHERE alert_id = 'a4'"
    ).fetchone()[0] == "t4"


def duckdb_con():
    duckdb = pytest.importorskip("duckdb")
    con = duckdb.connect()
    con.execute(
        "CREATE TABLE txns (transaction_id VARCHAR, label INTEGER, "
        "card_id VARCHAR, transaction_time VARCHAR)"
    )
    con.execute(
        "CREATE TABLE alert_rows "
        "(alert_id VARCHAR, transaction_id VARCHAR, rule_id VARCHAR)"
    )
    return con


def test_quality_metrics_left_join_late_filter_and_incident_recall():
    con = duckdb_con()
    txns = [
        ("p1", 0, "C1", "2026-01-01T00:00:00.000Z"),
        ("l1", 1, "C1", "2026-01-01T00:00:40.000Z"),
        ("f1", 0, "C3", "2026-01-01T00:02:00.000Z"),
    ] + [
        (f"b{i}", 1, "C2", f"2026-01-01T00:01:00.00{i}Z") for i in range(1, 8)
    ]
    con.executemany("INSERT INTO txns VALUES (?, ?, ?, ?)", txns)
    con.executemany(
        "INSERT INTO alert_rows VALUES (?, ?, ?)",
        [
            ("a_r1", "l1", "R1_SMALL_LARGE"),
            ("a_r2", "b6", "R2_VELOCITY"),
            ("a_fp", "f1", "R2_VELOCITY"),
            ("a_missing", "gone", "R2_VELOCITY"),
            ("a_late", "p1", "LATE_DATA"),
        ],
    )

    metrics = {m["rule_id"]: m for m in quality_metrics(con)}
    assert list(metrics) == ["R1_SMALL_LARGE", "R2_VELOCITY", "ALL"]

    r1 = metrics["R1_SMALL_LARGE"]
    assert r1["matched_alerts"] == 1
    assert r1["missing_txn"] == 0
    assert r1["tp_alerts"] == 1
    assert r1["precision"] == pytest.approx(100.0)
    assert r1["txn_recall"] == pytest.approx(12.5)
    assert r1["incidents_hit"] == 1
    assert r1["fraud_incidents"] == 2
    assert r1["incident_recall"] == pytest.approx(50.0)

    r2 = metrics["R2_VELOCITY"]
    assert r2["matched_alerts"] == 2
    assert r2["missing_txn"] == 1
    assert r2["tp_alerts"] == 1
    assert r2["precision"] == pytest.approx(50.0)
    assert r2["txn_recall"] == pytest.approx(12.5)
    assert r2["fraud_incidents"] == 2
    assert r2["incidents_hit"] == 1
    assert r2["incident_recall"] == pytest.approx(50.0)

    overall = metrics["ALL"]
    assert overall["matched_alerts"] == 3
    assert overall["missing_txn"] == 1
    assert overall["tp_alerts"] == 2
    assert overall["precision"] == pytest.approx(200 / 3)
    assert overall["fraud_txns_hit"] == 2
    assert overall["fraud_txns"] == 8
    assert overall["txn_recall"] == pytest.approx(25.0)
    assert overall["incidents_hit"] == 2
    assert overall["fraud_incidents"] == 2
    assert overall["incident_recall"] == pytest.approx(100.0)


def test_r2_burst_txn_recall_ceiling_but_incident_recall_full():
    con = duckdb_con()
    con.executemany(
        "INSERT INTO txns VALUES (?, ?, ?, ?)",
        [(f"b{i}", 1, "C2", f"2026-01-01T00:01:00.00{i}Z") for i in range(1, 8)],
    )
    con.execute(
        "INSERT INTO alert_rows VALUES ('a_r2', 'b6', 'R2_VELOCITY')"
    )
    r2 = {m["rule_id"]: m for m in quality_metrics(con)}["R2_VELOCITY"]
    assert r2["txn_recall"] == pytest.approx(100.0 / 7)
    assert r2["incident_recall"] == pytest.approx(100.0)
    assert "txn_recall" in QUALITY_HEADERS
    assert "incident_recall" in QUALITY_HEADERS


def test_lake_window_covers_border_transactions_ingested_before_start():
    con = duckdb_con()
    con.execute(
        "CREATE TABLE lake_raw (transaction_id VARCHAR, is_fraud_label INTEGER, "
        "card_id VARCHAR, transaction_time VARCHAR, ingested_at VARCHAR)"
    )
    start = datetime(2026, 1, 1, 1, 0, 0, tzinfo=timezone.utc)
    end = start + timedelta(hours=1)
    con.executemany(
        "INSERT INTO lake_raw VALUES (?, ?, ?, ?, ?)",
        [
            ("edge", 0, "C1", "2026-01-01T01:00:00.000Z",
             "2026-01-01T00:59:59.000000Z"),
            ("too_old", 0, "C1", "2026-01-01T00:59:00.000Z",
             "2026-01-01T00:58:59.000000Z"),
            ("inside", 1, "C1", "2026-01-01T01:00:01.000Z",
             "2026-01-01T01:00:01.000000Z"),
        ],
    )
    load_txns(con, lake_start(start), end)
    ids = {row[0] for row in con.execute("SELECT transaction_id FROM txns").fetchall()}
    assert ids == {"edge", "inside"}
    con.execute("INSERT INTO alert_rows VALUES ('a_edge', 'edge', 'R2_VELOCITY')")
    overall = {m["rule_id"]: m for m in quality_metrics(con)}["ALL"]
    assert overall["missing_txn"] == 0
    assert overall["matched_alerts"] == 1


def test_scoped_txns_keep_fraud_and_alert_rows_only():
    con = duckdb_con()
    con.execute(
        "CREATE TABLE lake_raw (transaction_id VARCHAR, is_fraud_label INTEGER, "
        "card_id VARCHAR, transaction_time VARCHAR, ingested_at VARCHAR)"
    )
    con.execute("CREATE TABLE alert_txns (transaction_id VARCHAR)")
    start = datetime(2026, 1, 1, 1, 0, 0, tzinfo=timezone.utc)
    end = start + timedelta(hours=1)
    con.executemany(
        "INSERT INTO lake_raw VALUES (?, ?, ?, ?, ?)",
        [
            ("fraud", 1, "C1", "2026-01-01T01:00:00.000Z", "2026-01-01T01:00:00.000000Z"),
            ("alerted", 0, "C1", "2026-01-01T01:00:01.000Z", "2026-01-01T01:00:01.000000Z"),
            ("late_alert", 0, "C1", "2026-01-01T01:00:02.000Z", "2026-01-01T01:00:02.000000Z"),
            ("noise", 0, "C1", "2026-01-01T01:00:03.000Z", "2026-01-01T01:00:03.000000Z"),
        ],
    )
    con.execute("INSERT INTO alert_rows VALUES ('a1', 'alerted', 'R2_VELOCITY')")
    con.execute("INSERT INTO alert_txns VALUES ('late_alert')")
    load_txns(con, lake_start(start), end, scoped=True)
    ids = {row[0] for row in con.execute("SELECT transaction_id FROM txns").fetchall()}
    assert ids == {"fraud", "alerted", "late_alert"}
