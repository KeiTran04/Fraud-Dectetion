"""Lake maintenance: compaction, hourly summaries, retention and S3 stats.

Runs as a small periodic job next to lake-writer. It never touches files newer
than `LAKE_COMPACT_MIN_AGE_SEC`, so compaction cannot race the active writer.
"""
import argparse
import logging
import re
import tempfile
import time
import uuid
from collections import defaultdict
from datetime import date, datetime, timedelta, timezone

from jobs.duckdb_utils import configure_duckdb, sql_str
from jobs.lake_lock import lake_lock
from settings import cfg

log = logging.getLogger("lake-maintenance")

PARTITION_RE = re.compile(r"^dt=(\d{4}-\d{2}-\d{2})/hour=(\d{2})(?:/|$)")


def partition_from_path(path, lake_prefix):
    marker = f"/{lake_prefix}/"
    if marker not in path:
        return None
    rest = path.split(marker, 1)[1]
    m = PARTITION_RE.match(rest)
    if not m:
        return None
    dt_str, hour_str = m.group(1), m.group(2)
    hour = int(hour_str)
    if not 0 <= hour <= 23:
        return None
    try:
        date.fromisoformat(dt_str)
    except ValueError:
        return None
    return dt_str, hour


def partition_start(dt_str, hour):
    d = date.fromisoformat(dt_str)
    return datetime(d.year, d.month, d.day, hour, tzinfo=timezone.utc)


def should_expire(dt_str, hour, now, retention_hours):
    if retention_hours <= 0:
        return False
    end = partition_start(dt_str, hour) + timedelta(hours=1)
    return end <= now - timedelta(hours=retention_hours)


def compact_groups(files, lake_prefix, now, min_age_sec, min_files=2):
    cutoff = now - timedelta(seconds=min_age_sec)
    groups = defaultdict(list)
    for info in files:
        part = partition_from_path(info.path, lake_prefix)
        if part is None or info.mtime > cutoff:
            continue
        groups[part].append(info)
    return {
        part: sorted(items, key=lambda i: i.path)
        for part, items in sorted(groups.items())
        if len(items) >= min_files
    }


def compact_candidates(fs, infos, target_rows):
    """Drop compacted files already at target rows so a full file is not rewritten."""
    import pyarrow.parquet as pq

    kept = []
    for info in infos:
        if info.path.rsplit("/", 1)[-1].startswith("part-compacted-"):
            with fs.open_input_file(info.path) as f:
                if pq.ParquetFile(f).metadata.num_rows >= target_rows:
                    continue
        kept.append(info)
    return kept


def retention_files(files, lake_prefix, now, retention_hours):
    expired = []
    for info in files:
        part = partition_from_path(info.path, lake_prefix)
        if part is not None and should_expire(part[0], part[1], now, retention_hours):
            expired.append(info)
    return expired


def compact_files(fs, source_paths, target_rows, tmp_root):
    """Merge `source_paths` into ~target_rows outputs; return (outputs, rows)."""
    import pyarrow.parquet as pq

    if not source_paths:
        return [], 0
    if target_rows <= 0:
        raise ValueError("target_rows must be positive")
    try:
        fs.create_dir(tmp_root, recursive=True)
    except TypeError:
        try:
            fs.create_dir(tmp_root)
        except Exception:
            pass
    except Exception:
        pass

    first = source_paths[0]
    with fs.open_input_file(first) as f:
        schema = pq.ParquetFile(f).schema_arrow
    final_dir = first.replace("\\", "/").rsplit("/", 1)[0]

    pending = []  # (tmp_path, rows)
    writer = None
    tmp_path = None
    current_rows = 0
    total_rows = 0
    batch_size = max(1, min(50_000, target_rows))

    def finish():
        nonlocal writer, tmp_path, current_rows
        if writer is not None:
            writer.close()
            pending.append((tmp_path, current_rows))
            writer = None
            tmp_path = None
            current_rows = 0

    try:
        for source in source_paths:
            with fs.open_input_file(source) as f:
                pf = pq.ParquetFile(f)
                for batch in pf.iter_batches(batch_size=batch_size):
                    offset = 0
                    while offset < batch.num_rows:
                        if writer is None:
                            tmp_path = f"{tmp_root.rstrip('/')}/{uuid.uuid4().hex}.parquet"
                            writer = pq.ParquetWriter(
                                fs.open_output_stream(tmp_path), schema
                            )
                            current_rows = 0
                        take = min(target_rows - current_rows, batch.num_rows - offset)
                        writer.write_batch(batch.slice(offset, take))
                        current_rows += take
                        total_rows += take
                        offset += take
                        if current_rows >= target_rows:
                            finish()
        finish()
    except Exception:
        if writer is not None:
            writer.close()
        for path, _ in pending:
            try:
                fs.delete_file(path)
            except Exception:
                pass
        if tmp_path:
            try:
                fs.delete_file(tmp_path)
            except Exception:
                pass
        raise

    verified = 0
    for path, rows in pending:
        with fs.open_input_file(path) as f:
            verified += pq.ParquetFile(f).metadata.num_rows
    if verified != total_rows:
        for path, _ in pending:
            fs.delete_file(path)
        raise RuntimeError(f"compaction row mismatch: wrote {total_rows}, read {verified}")

    outputs = []
    for i, (path, _) in enumerate(pending):
        dest = f"{final_dir}/part-compacted-{uuid.uuid4().hex[:12]}-{i:05d}.parquet"
        fs.move(path, dest)
        outputs.append(dest)
    for source in source_paths:
        fs.delete_file(source)
    return outputs, total_rows


def list_parquet(fs, base):
    import pyarrow.fs as pafs

    try:
        infos = fs.get_file_info(pafs.FileSelector(base, recursive=True))
    except FileNotFoundError:
        return []
    return [i for i in infos if i.is_file and i.path.endswith(".parquet")]


def cleanup_lake_tmp(fs, tmp_root, now, min_age_sec):
    cutoff = now - timedelta(seconds=min_age_sec)
    try:
        infos = list_parquet(fs, tmp_root)
    except OSError:
        return 0
    removed = 0
    for info in infos:
        if info.mtime is None or info.mtime > cutoff:
            continue
        try:
            fs.delete_file(info.path)
            removed += 1
        except Exception:
            log.warning("failed to delete orphan tmp %s", info.path, exc_info=True)
    return removed


def collect_storage_stats(
    fs, raw_base, summary_base, lake_prefix, now, small_file_bytes
):
    raw = list_parquet(fs, raw_base)
    summaries = list_parquet(fs, summary_base)
    partitions = []
    newest = None
    for info in raw:
        part = partition_from_path(info.path, lake_prefix)
        if part is not None:
            partitions.append((part[0], part[1]))
        if info.mtime is not None and (newest is None or info.mtime > newest):
            newest = info.mtime
    oldest = None
    if partitions:
        dt_str, hour = min(partitions)
        oldest = f"{dt_str}T{hour:02d}"
    return {
        "raw_bytes": sum(i.size for i in raw),
        "raw_files": len(raw),
        "small_files": sum(1 for i in raw if i.size < small_file_bytes),
        "summary_files": len(summaries),
        "summary_bytes": sum(i.size for i in summaries),
        "oldest_partition": oldest,
        "newest_file_age_sec": (
            max(0, int((now - newest).total_seconds())) if newest else None
        ),
    }


def summary_rows(con, raw_glob, dt_str, hour):
    """One row per merchant_category plus one grand-total row.

    Two queries instead of `GROUPING SETS`: `GROUPING SETS` combined with the
    `count(DISTINCT ...)` aggregates made DuckDB materialise the whole hour at
    once and blow the 128MB limit. Each query below streams, so memory stays
    flat no matter how many rows an hour holds.
    """
    agg = """
        CAST(count(*) AS BIGINT) AS row_count,
        CAST(count(DISTINCT transaction_id) AS BIGINT) AS distinct_txns,
        CAST(sum(CASE WHEN is_fraud_label = 1 THEN 1 ELSE 0 END) AS BIGINT) AS fraud_rows,
        CAST(sum(amount) AS BIGINT) AS amount_sum,
        CAST(count(DISTINCT card_id) AS BIGINT) AS card_count,
        CAST(min(ingested_at) AS VARCHAR) AS min_ingested_at,
        CAST(max(ingested_at) AS VARCHAR) AS max_ingested_at
    """
    source = f"FROM read_parquet({sql_str(raw_glob)}, hive_partitioning=false)"
    total = f"""
        SELECT CAST(? AS VARCHAR) AS dt, CAST(? AS INTEGER) AS hour,
               NULL AS merchant_category, TRUE AS is_total, {agg}
        {source}
    """
    by_category = f"""
        SELECT CAST(? AS VARCHAR) AS dt, CAST(? AS INTEGER) AS hour,
               merchant_category, FALSE AS is_total, {agg}
        {source}
        GROUP BY merchant_category
        ORDER BY merchant_category NULLS LAST
    """
    cur = con.execute(total, [dt_str, hour])
    names = [d[0] for d in cur.description]
    rows = [dict(zip(names, row)) for row in cur.fetchall()]
    cur = con.execute(by_category, [dt_str, hour])
    rows += [dict(zip(names, row)) for row in cur.fetchall()]
    return rows


LAKE_STATS_TABLE_DDL = """
CREATE TABLE IF NOT EXISTS lake_storage_stats (
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    duration_ms BIGINT,
    raw_bytes BIGINT,
    raw_files BIGINT,
    small_files BIGINT,
    summary_files BIGINT,
    summary_bytes BIGINT,
    oldest_partition TEXT,
    newest_file_age_sec BIGINT,
    partitions_compacted INTEGER,
    files_before INTEGER,
    files_after INTEGER,
    rows_compacted BIGINT,
    summary_built INTEGER,
    retention_deleted_files INTEGER,
    retention_deleted_bytes BIGINT,
    status TEXT NOT NULL,
    error TEXT
)
"""
LAKE_STATS_INDEX_DDL = (
    "CREATE INDEX IF NOT EXISTS lake_storage_stats_recorded "
    "ON lake_storage_stats (recorded_at DESC)"
)


def summary_object_path(dt_str, hour):
    return (
        f"{cfg.lake_bucket}/{cfg.lake_summary_prefix}"
        f"/dt={dt_str}/hour={hour:02d}/summary.parquet"
    )


def _summary_current(fs, out_path, raw_infos):
    import pyarrow.fs as pafs

    try:
        info = fs.get_file_info(out_path)
    except Exception:
        return False
    if info.type != pafs.FileType.File or info.mtime is None:
        return False
    newest = max((i.mtime for i in raw_infos if i.mtime is not None), default=None)
    return newest is not None and info.mtime >= newest


def write_summary(fs, con, dt_str, hour):
    import io

    import pyarrow as pa
    import pyarrow.parquet as pq

    raw_glob = (
        f"s3://{cfg.lake_bucket}/{cfg.lake_prefix}"
        f"/dt={dt_str}/hour={hour:02d}/*.parquet"
    )
    rows = summary_rows(con, raw_glob, dt_str, hour)
    schema = pa.schema(
        [
            ("dt", pa.string()),
            ("hour", pa.int32()),
            ("merchant_category", pa.string()),
            ("is_total", pa.bool_()),
            ("row_count", pa.int64()),
            ("distinct_txns", pa.int64()),
            ("fraud_rows", pa.int64()),
            ("amount_sum", pa.int64()),
            ("card_count", pa.int64()),
            ("min_ingested_at", pa.string()),
            ("max_ingested_at", pa.string()),
        ]
    )
    table = pa.Table.from_pylist(rows, schema=schema)
    buffer = io.BytesIO()
    pq.write_table(table, buffer, compression="snappy")
    out_path = summary_object_path(dt_str, hour)
    with fs.open_output_stream(out_path) as out:
        out.write(buffer.getvalue())
    return out_path


def record_stats(result):
    from common import connect_db

    fields = [
        "duration_ms",
        "raw_bytes",
        "raw_files",
        "small_files",
        "summary_files",
        "summary_bytes",
        "oldest_partition",
        "newest_file_age_sec",
        "partitions_compacted",
        "files_before",
        "files_after",
        "rows_compacted",
        "summary_built",
        "retention_deleted_files",
        "retention_deleted_bytes",
        "status",
        "error",
    ]
    values = [result.get(f) for f in fields]
    sql = (
        f"INSERT INTO lake_storage_stats ({', '.join(fields)}) "
        f"VALUES ({', '.join(['%s'] * len(fields))})"
    )
    with connect_db() as conn:
        with conn.cursor() as cur:
            cur.execute(LAKE_STATS_TABLE_DDL)
            cur.execute(LAKE_STATS_INDEX_DDL)
            cur.execute(sql, values)
        conn.commit()


def run_once(fs=None, now=None, record=True):
    started = time.time()
    result = {
        "duration_ms": None,
        "raw_bytes": None,
        "raw_files": None,
        "small_files": None,
        "summary_files": None,
        "summary_bytes": None,
        "oldest_partition": None,
        "newest_file_age_sec": None,
        "partitions_compacted": 0,
        "files_before": 0,
        "files_after": 0,
        "rows_compacted": 0,
        "summary_built": 0,
        "retention_deleted_files": 0,
        "retention_deleted_bytes": 0,
        "status": "error",
        "error": None,
    }
    try:
        import duckdb

        if fs is None:
            from jobs.lake_writer import filesystem

            fs = filesystem()
        now = now or datetime.now(timezone.utc)
        raw_base = f"{cfg.lake_bucket}/{cfg.lake_prefix}"
        summary_base = f"{cfg.lake_bucket}/{cfg.lake_summary_prefix}"
        tmp_root = f"{cfg.lake_bucket}/.lake-tmp"

        with lake_lock():
            removed_tmp = cleanup_lake_tmp(
                fs, tmp_root, now, cfg.lake_compact_min_age_sec
            )
            if removed_tmp:
                log.info("removed %d orphan tmp files", removed_tmp)

            raw_files = list_parquet(fs, raw_base)
            expired = retention_files(
                raw_files, cfg.lake_prefix, now, cfg.lake_retention_hours
            )
            expired_paths = {info.path for info in expired}
            live_files = [info for info in raw_files if info.path not in expired_paths]

            groups = compact_groups(
                live_files,
                cfg.lake_prefix,
                now,
                cfg.lake_compact_min_age_sec,
            )
            for part in list(groups):
                candidates = compact_candidates(
                    fs, groups[part], cfg.lake_compact_target_rows
                )
                if len(candidates) < 2:
                    del groups[part]
                else:
                    groups[part] = candidates
            for part, infos in groups.items():
                paths = [i.path for i in infos]
                outputs, rows = compact_files(
                    fs, paths, cfg.lake_compact_target_rows, tmp_root
                )
                result["partitions_compacted"] += 1
                result["files_before"] += len(paths)
                result["files_after"] += len(outputs)
                result["rows_compacted"] += rows
                log.info(
                    "compacted %s dt=%s hour=%02d: %d files -> %d files (%d rows)",
                    cfg.lake_prefix, part[0], part[1], len(paths), len(outputs), rows,
                )
            if groups:
                raw_files = list_parquet(fs, raw_base)

            raw_groups = defaultdict(list)
            for info in raw_files:
                part = partition_from_path(info.path, cfg.lake_prefix)
                if part is not None:
                    raw_groups[part].append(info)
            closed_before = now - timedelta(seconds=cfg.lake_summary_grace_sec)
            due = [
                (part, infos)
                for part, infos in sorted(raw_groups.items())
                if partition_start(*part) + timedelta(hours=1) <= closed_before
            ]
            if due:
                try:
                    with tempfile.TemporaryDirectory(prefix="lake-maint-") as tmpdir:
                        con = duckdb.connect()
                        try:
                            configure_duckdb(
                                con,
                                cfg.minio_endpoint,
                                cfg.minio_access_key,
                                cfg.minio_secret_key,
                                memory_limit="128MB",
                                temp_directory=tmpdir,
                            )
                            for part, infos in due:
                                out_path = summary_object_path(*part)
                                if _summary_current(fs, out_path, infos):
                                    continue
                                write_summary(fs, con, *part)
                                result["summary_built"] += 1
                        finally:
                            con.close()
                except Exception:
                    # summary is best-effort: never let it block retention below
                    log.exception("summary failed; continuing with retention")

            for info in expired:
                fs.delete_file(info.path)
            result["retention_deleted_files"] = len(expired)
            result["retention_deleted_bytes"] = sum(i.size for i in expired)

            snapshot = collect_storage_stats(
                fs,
                raw_base,
                summary_base,
                cfg.lake_prefix,
                now,
                cfg.lake_small_file_mb * 1024 * 1024,
            )
        result.update(snapshot)
        result["status"] = "ok"
    except Exception as e:
        log.exception("lake maintenance failed")
        result["status"] = "error"
        result["error"] = f"{type(e).__name__}: {e}"
        for field in (
            "raw_bytes",
            "raw_files",
            "small_files",
            "summary_files",
            "summary_bytes",
            "oldest_partition",
            "newest_file_age_sec",
        ):
            result[field] = None
        result["duration_ms"] = int((time.time() - started) * 1000)
        if record:
            try:
                record_stats(result)
            except Exception:
                log.exception("failed to record failed lake maintenance run")
        raise

    result["duration_ms"] = int((time.time() - started) * 1000)
    if record:
        try:
            record_stats(result)
        except Exception:
            log.exception("failed to record lake maintenance stats")
    return result


def main(argv=None):
    parser = argparse.ArgumentParser(description="Lake maintenance loop")
    parser.add_argument("--once", action="store_true", help="run one cycle and exit")
    args = parser.parse_args(argv)
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s"
    )
    while True:
        try:
            result = run_once()
            log.info(
                "lake maintenance ok: raw_files=%d raw_bytes=%d compacted=%d "
                "summary=%d deleted=%d duration_ms=%d",
                result["raw_files"],
                result["raw_bytes"],
                result["partitions_compacted"],
                result["summary_built"],
                result["retention_deleted_files"],
                result["duration_ms"],
            )
        except Exception:
            if args.once:
                return 1
        if args.once:
            return 0
        time.sleep(cfg.lake_maintenance_interval_sec)


if __name__ == "__main__":
    raise SystemExit(main())
