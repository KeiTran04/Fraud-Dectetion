from contextlib import nullcontext
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest

import jobs.lake_maintenance as lake_maintenance
from jobs.duckdb_utils import s3_config_statements
from jobs.lake_maintenance import (
    collect_storage_stats,
    compact_files,
    compact_groups,
    partition_from_path,
    partition_start,
    retention_files,
    should_expire,
    summary_rows,
)


def test_s3_config_uses_endpoint_and_escapes_credentials():
    http = s3_config_statements("http://s3:8333", "admin", "pa'ss")
    assert "SET s3_endpoint='s3:8333'" in http
    assert "SET s3_use_ssl=false" in http
    assert "SET s3_url_style='path'" in http
    assert "SET s3_access_key_id='admin'" in http
    assert "SET s3_secret_access_key='pa''ss'" in http
    https = s3_config_statements("https://s3.example:9000", "k", "s")
    assert "SET s3_endpoint='s3.example:9000'" in https
    assert "SET s3_use_ssl=true" in https


def test_partition_from_path_parses_only_lake_partitions():
    assert partition_from_path(
        "fraud-warehouse/transactions/dt=2026-12-18/hour=16/part-a.parquet",
        "transactions",
    ) == ("2026-12-18", 16)
    assert partition_from_path(
        "fraud-warehouse/transactions/dt=2026-12-18/hour=16/_tmp/a.parquet",
        "transactions",
    ) == ("2026-12-18", 16)
    assert partition_from_path(
        "fraud-warehouse/transactions/not-a-partition.parquet", "transactions"
    ) is None
    assert partition_from_path(
        "fraud-warehouse/transactions/dt=bad/hour=99/a.parquet", "transactions"
    ) is None
    assert partition_from_path(
        "fraud-warehouse/transactions/extra/dt=2026-12-18/hour=16/a.parquet",
        "transactions",
    ) is None


def test_partition_start_and_retention_boundary():
    start = partition_start("2026-12-18", 16)
    assert start == datetime(2026, 12, 18, 16, 0, tzinfo=timezone.utc)
    now = datetime(2026, 12, 20, 16, 0, tzinfo=timezone.utc)
    # 48h retention: hour 16 ends at 17:00, so at 16:00 on Dec 20 it is
    # older than 48h only up to hour 15 (ends 16:00 <= cutoff).
    assert should_expire("2026-12-18", 15, now, 48) is True
    assert should_expire("2026-12-18", 16, now, 48) is False
    assert should_expire("2026-12-18", 15, now, 0) is False


def test_compact_groups_skips_recent_and_single_files():
    now = datetime(2026, 12, 19, 7, 0, tzinfo=timezone.utc)
    old = now - timedelta(minutes=10)
    recent = now - timedelta(seconds=30)
    files = [
        SimpleNamespace(path="b/transactions/dt=2026-12-19/hour=03/a.parquet", mtime=old, size=1),
        SimpleNamespace(path="b/transactions/dt=2026-12-19/hour=03/b.parquet", mtime=old, size=1),
        SimpleNamespace(path="b/transactions/dt=2026-12-19/hour=03/c.parquet", mtime=recent, size=1),
        SimpleNamespace(path="b/transactions/dt=2026-12-19/hour=04/a.parquet", mtime=old, size=1),
    ]
    groups = compact_groups(files, "transactions", now, min_age_sec=120)
    assert list(groups) == [("2026-12-19", 3)]
    assert [i.path.rsplit("/", 1)[-1] for i in groups[("2026-12-19", 3)]] == ["a.parquet", "b.parquet"]


def test_compact_groups_includes_old_compacted_files():
    now = datetime(2026, 12, 19, 7, 0, tzinfo=timezone.utc)
    old = now - timedelta(minutes=10)
    files = [
        SimpleNamespace(path="b/transactions/dt=2026-12-19/hour=03/part-compacted-a.parquet", mtime=old, size=1),
        SimpleNamespace(path="b/transactions/dt=2026-12-19/hour=03/part-new.parquet", mtime=old, size=1),
    ]
    groups = compact_groups(files, "transactions", now, min_age_sec=120)
    assert [i.path.rsplit("/", 1)[-1] for i in groups[("2026-12-19", 3)]] == [
        "part-compacted-a.parquet",
        "part-new.parquet",
    ]


def test_compact_candidates_skips_full_compacted_files(tmp_path):
    pa = pytest.importorskip("pyarrow")
    pq = pytest.importorskip("pyarrow.parquet")
    pafs = pytest.importorskip("pyarrow.fs")
    fs = pafs.LocalFileSystem()
    root = tmp_path / "bucket" / "transactions" / "dt=2026-12-19" / "hour=03"
    root.mkdir(parents=True)
    schema = pa.schema([("transaction_id", pa.string())])

    def write(name, rows):
        path = root / name
        pq.write_table(
            pa.table({"transaction_id": [f"t{i}" for i in range(rows)]}, schema=schema),
            path,
        )
        return SimpleNamespace(path=str(path))

    full = write("part-compacted-full.parquet", 3)
    small = write("part-compacted-small.parquet", 1)
    raw = write("part-raw.parquet", 2)

    kept = lake_maintenance.compact_candidates(fs, [full, small, raw], target_rows=3)
    assert [i.path.rsplit("/", 1)[-1] for i in kept] == [
        "part-compacted-small.parquet",
        "part-raw.parquet",
    ]


def test_retention_files_selects_only_expired_partitions():
    now = datetime(2026, 12, 20, 16, 0, tzinfo=timezone.utc)
    files = [
        SimpleNamespace(path="b/transactions/dt=2026-12-18/hour=15/a.parquet", mtime=now, size=10),
        SimpleNamespace(path="b/transactions/dt=2026-12-18/hour=16/b.parquet", mtime=now, size=20),
        SimpleNamespace(path="b/transactions/other.parquet", mtime=now, size=30),
    ]
    removed = retention_files(files, "transactions", now, 48)
    assert [i.path.rsplit("/", 1)[-1] for i in removed] == ["a.parquet"]
    assert retention_files(files, "transactions", now, 0) == []


def test_compact_files_merges_rows_schema_and_removes_sources(tmp_path):
    pa = pytest.importorskip("pyarrow")
    pq = pytest.importorskip("pyarrow.parquet")
    pafs = pytest.importorskip("pyarrow.fs")
    fs = pafs.LocalFileSystem()
    part = tmp_path / "bucket" / "transactions" / "dt=2026-12-19" / "hour=03"
    part.mkdir(parents=True)
    schema = pa.schema([("transaction_id", pa.string()), ("amount", pa.int64())])
    sources = []
    for i in range(2):
        p = part / f"part-{i}.parquet"
        table = pa.table(
            {"transaction_id": [f"t{i}-{j}" for j in range(3)],
             "amount": [i * 10 + j for j in range(3)]},
            schema=schema,
        )
        pq.write_table(table, p)
        sources.append(str(p))
    tmp_root = tmp_path / "tmp"
    outputs, written = compact_files(fs, sources, target_rows=4, tmp_root=str(tmp_root))
    assert written == 6
    assert len(outputs) == 2
    assert all(not Path(p).exists() for p in sources)
    rows = []
    for out in outputs:
        rows.extend(pq.read_table(out).to_pylist())
    assert {(r["transaction_id"], r["amount"]) for r in rows} == {
        (f"t{i}-{j}", i * 10 + j) for i in range(2) for j in range(3)
    }
    assert all(Path(out).exists() for out in outputs)
    assert list(tmp_root.glob("*.parquet")) == []


def test_collect_storage_stats_counts_files_small_files_and_partitions(tmp_path):
    pa = pytest.importorskip("pyarrow")
    pafs = pytest.importorskip("pyarrow.fs")
    fs = pafs.LocalFileSystem()
    raw = tmp_path / "bucket" / "transactions" / "dt=2026-12-19" / "hour=03"
    raw.mkdir(parents=True)
    summary = tmp_path / "bucket" / "audit_summary" / "dt=2026-12-19" / "hour=03"
    summary.mkdir(parents=True)
    (raw / "a.parquet").write_bytes(b"x" * 10)
    (raw / "b.parquet").write_bytes(b"x" * 100)
    (summary / "summary.parquet").write_bytes(b"s" * 5)
    now = datetime(2026, 12, 19, 7, 0, tzinfo=timezone.utc)
    for p in [raw / "a.parquet", raw / "b.parquet", summary / "summary.parquet"]:
        ts = (now - timedelta(minutes=2)).timestamp()
        import os
        os.utime(p, (ts, ts))
    stats = collect_storage_stats(
        fs,
        str(tmp_path / "bucket" / "transactions"),
        str(tmp_path / "bucket" / "audit_summary"),
        "transactions",
        now,
        small_file_bytes=64,
    )
    assert stats["raw_files"] == 2
    assert stats["raw_bytes"] == 110
    assert stats["small_files"] == 1
    assert stats["summary_files"] == 1
    assert stats["oldest_partition"] == "2026-12-19T03"
    assert 110 <= stats["newest_file_age_sec"] <= 130


def test_summary_rows_totals_categories_and_fraud(tmp_path):
    duckdb = pytest.importorskip("duckdb")
    pa = pytest.importorskip("pyarrow")
    pq = pytest.importorskip("pyarrow.parquet")
    raw = tmp_path / "part.parquet"
    table = pa.table(
        {
            "transaction_id": ["a", "b", "a"],
            "card_id": ["c1", "c2", "c1"],
            "merchant_category": ["food", "food", "travel"],
            "amount": [10, 20, 5],
            "is_fraud_label": [0, 1, 0],
            "ingested_at": ["2026-12-19T03:00:00Z"] * 3,
        }
    )
    pq.write_table(table, raw)
    con = duckdb.connect()
    rows = summary_rows(con, str(tmp_path / "*.parquet"), "2026-12-19", 3)
    by_key = {(r["merchant_category"], r["is_total"]): r for r in rows}
    total = by_key[(None, True)]
    assert total["row_count"] == 3
    assert total["distinct_txns"] == 2
    assert total["fraud_rows"] == 1
    assert total["amount_sum"] == 35
    assert total["card_count"] == 2
    food = by_key[("food", False)]
    assert food["row_count"] == 2
    assert food["distinct_txns"] == 2
    assert food["fraud_rows"] == 1
    assert food["amount_sum"] == 30


def test_run_once_summarizes_expired_partition_before_retention_deletes_it(
    monkeypatch,
):
    pytest.importorskip("duckdb")
    now = datetime(2026, 12, 20, 16, 0, tzinfo=timezone.utc)
    old_path = (
        "fraud-warehouse/transactions/dt=2026-12-18/hour=15/part-old.parquet"
    )
    files = [SimpleNamespace(path=old_path, mtime=now, size=10)]
    events = []

    def fake_list_parquet(fs, base):
        return list(files)

    def fake_delete_file(path):
        events.append(("delete", path))
        files[:] = [info for info in files if info.path != path]

    class FakeFS:
        delete_file = staticmethod(fake_delete_file)

    def fake_write_summary(fs, con, dt_str, hour):
        events.append(("summary", dt_str, hour))
        return "summary.parquet"

    monkeypatch.setattr(lake_maintenance, "list_parquet", fake_list_parquet)
    monkeypatch.setattr(lake_maintenance, "write_summary", fake_write_summary)
    monkeypatch.setattr(lake_maintenance, "_summary_current", lambda *a, **k: False)
    monkeypatch.setattr(lake_maintenance, "configure_duckdb", lambda *a, **k: None)
    monkeypatch.setattr(lake_maintenance, "lake_lock", lambda: nullcontext(), raising=False)
    monkeypatch.setattr(
        lake_maintenance,
        "collect_storage_stats",
        lambda *a, **k: {
            "raw_bytes": 0,
            "raw_files": 0,
            "small_files": 0,
            "summary_files": 0,
            "summary_bytes": 0,
            "oldest_partition": None,
            "newest_file_age_sec": None,
        },
    )

    result = lake_maintenance.run_once(fs=FakeFS(), now=now, record=False)

    assert events == [
        ("summary", "2026-12-18", 15),
        ("delete", old_path),
    ]
    assert result["retention_deleted_files"] == 1
    assert result["status"] == "ok"


def test_run_once_retention_runs_even_when_summary_fails(monkeypatch):
    pytest.importorskip("duckdb")
    now = datetime(2026, 12, 20, 16, 0, tzinfo=timezone.utc)
    old_path = (
        "fraud-warehouse/transactions/dt=2026-12-18/hour=15/part-old.parquet"
    )
    files = [SimpleNamespace(path=old_path, mtime=now, size=10)]
    events = []

    def fake_list_parquet(fs, base):
        return list(files)

    def fake_delete_file(path):
        events.append(("delete", path))
        files[:] = [info for info in files if info.path != path]

    class FakeFS:
        delete_file = staticmethod(fake_delete_file)

    def fake_write_summary(fs, con, dt_str, hour):
        events.append(("summary", dt_str, hour))
        raise RuntimeError("boom")

    monkeypatch.setattr(lake_maintenance, "list_parquet", fake_list_parquet)
    monkeypatch.setattr(lake_maintenance, "write_summary", fake_write_summary)
    monkeypatch.setattr(lake_maintenance, "_summary_current", lambda *a, **k: False)
    monkeypatch.setattr(lake_maintenance, "configure_duckdb", lambda *a, **k: None)
    monkeypatch.setattr(lake_maintenance, "lake_lock", lambda: nullcontext(), raising=False)
    monkeypatch.setattr(
        lake_maintenance,
        "collect_storage_stats",
        lambda *a, **k: {
            "raw_bytes": 0,
            "raw_files": 0,
            "small_files": 0,
            "summary_files": 0,
            "summary_bytes": 0,
            "oldest_partition": None,
            "newest_file_age_sec": None,
        },
    )

    # a failing summary must not raise the run, and must not skip retention
    result = lake_maintenance.run_once(fs=FakeFS(), now=now, record=False)

    assert ("delete", old_path) in events
    assert result["retention_deleted_files"] == 1
    assert result["status"] == "ok"


def test_cleanup_lake_tmp_deletes_only_old_objects(tmp_path):
    pafs = pytest.importorskip("pyarrow.fs")
    import os

    fs = pafs.LocalFileSystem()
    tmp_root = tmp_path / "bucket" / ".lake-tmp"
    tmp_root.mkdir(parents=True)
    old = tmp_root / "old.parquet"
    recent = tmp_root / "recent.parquet"
    old.write_bytes(b"old")
    recent.write_bytes(b"recent")
    now = datetime(2026, 12, 20, 16, 0, tzinfo=timezone.utc)
    old_ts = (now - timedelta(seconds=600)).timestamp()
    recent_ts = (now - timedelta(seconds=30)).timestamp()
    os.utime(old, (old_ts, old_ts))
    os.utime(recent, (recent_ts, recent_ts))

    removed = lake_maintenance.cleanup_lake_tmp(fs, str(tmp_root), now, 120)

    assert removed == 1
    assert not old.exists()
    assert recent.exists()


def test_run_once_failure_records_null_snapshot(monkeypatch):
    pytest.importorskip("duckdb")
    now = datetime(2026, 12, 20, 16, 0, tzinfo=timezone.utc)
    captured = []

    def boom(fs, base):
        raise OSError("s3 down")

    monkeypatch.setattr(lake_maintenance, "lake_lock", lambda: nullcontext(), raising=False)
    monkeypatch.setattr(lake_maintenance, "list_parquet", boom)
    monkeypatch.setattr(lake_maintenance, "record_stats", lambda row: captured.append(row))

    with pytest.raises(OSError, match="s3 down"):
        lake_maintenance.run_once(fs=object(), now=now, record=True)

    assert captured and captured[0]["status"] == "error"
    for field in (
        "raw_bytes",
        "raw_files",
        "small_files",
        "summary_files",
        "summary_bytes",
        "oldest_partition",
        "newest_file_age_sec",
    ):
        assert captured[0][field] is None
