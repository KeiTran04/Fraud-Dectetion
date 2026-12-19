"""Which checkpoint to restore from after a crash.

Supports local `file://` roots and S3 (`s3://bucket/prefix`) roots. Stdlib at
import time (plus lazy pyarrow only for S3), so this can be tested without
Flink or a network.
"""
import time
from datetime import datetime, timezone
from pathlib import Path

from settings import cfg


def s3_bucket(uri):
    """Bucket name of an s3:// URI, or None for anything else/invalid."""
    if not uri.startswith("s3://"):
        return None
    bucket = uri[len("s3://"):].split("/", 1)[0]
    return bucket or None


def _s3_filesystem():
    import pyarrow.fs as pafs

    return pafs.S3FileSystem(
        endpoint_override=cfg.minio_endpoint.replace("http://", "").replace("https://", ""),
        access_key=cfg.minio_access_key,
        secret_key=cfg.minio_secret_key,
        scheme="http" if cfg.minio_endpoint.startswith("http://") else "https",
        region="us-east-1",
    )


def _file_selector(base):
    import pyarrow.fs as pafs

    return pafs.FileSelector(base, recursive=True, allow_not_found=True)


def _is_file(info):
    kind = getattr(info, "type", None)
    if isinstance(kind, str):
        return kind == "File"
    return getattr(kind, "name", "") == "File"


def _mtime(info):
    ns = getattr(info, "mtime_ns", None)
    if ns is not None:
        return ns
    mtime = getattr(info, "mtime", None)
    if isinstance(mtime, datetime):
        if mtime.tzinfo is None:
            mtime = mtime.replace(tzinfo=timezone.utc)
        return mtime.timestamp()
    return mtime if mtime is not None else 0


def _pick_newest(candidates):
    """Newest lineage (job dir) by its latest `_metadata` mtime, then the
    highest-numbered complete checkpoint in that lineage. A restarted job has
    a fresh job dir with chk-1, which must beat an old lineage's chk-29."""
    lineages = {}
    for job, number, mtime, path in candidates:
        lineage = lineages.setdefault(job, {"mtime": mtime, "best": (number, path)})
        if mtime > lineage["mtime"]:
            lineage["mtime"] = mtime
        if number > lineage["best"][0]:
            lineage["best"] = (number, path)
    if not lineages:
        return None
    job = max(
        lineages, key=lambda j: (lineages[j]["mtime"], lineages[j]["best"][0], j)
    )
    return lineages[job]["best"][1]


def _latest_s3(root, fs=None):
    bucket = s3_bucket(root)
    if bucket is None:
        return None
    rest = root[len("s3://"):]
    prefix = rest.split("/", 1)[1].strip("/") if "/" in rest else ""
    base = f"{bucket}/{prefix}" if prefix else bucket
    fs = fs or _s3_filesystem()
    lead = base + "/"
    candidates = []
    for info in fs.get_file_info(_file_selector(base)):
        if not _is_file(info):
            continue
        path = info.path.replace("\\", "/")
        if not path.startswith(lead):
            continue
        parts = path[len(lead):].split("/")
        if len(parts) != 3 or parts[2] != "_metadata":
            continue
        job, chk, _ = parts
        if not job or not chk.startswith("chk-"):
            continue
        try:
            number = int(chk[4:])
        except ValueError:
            continue
        candidates.append((job, number, _mtime(info), path))
    path = _pick_newest(candidates)
    return f"s3://{path}" if path else None


def _latest_local(root):
    base = Path(root[len("file://"):])
    candidates = []
    if base.is_dir():
        for job_dir in base.iterdir():
            if not job_dir.is_dir():
                continue
            for chk in job_dir.iterdir():
                if not chk.is_dir() or not chk.name.startswith("chk-"):
                    continue
                try:
                    number = int(chk.name[4:])
                except ValueError:
                    continue
                meta = chk / "_metadata"
                if meta.is_file():
                    candidates.append(
                        (job_dir.name, number, meta.stat().st_mtime_ns, meta)
                    )
    path = _pick_newest(candidates)
    return f"file://{path}" if path else None


def latest_checkpoint(root, fs=None, attempts=1, retry_delay=0.0):
    """Path of the newest *completed* checkpoint inside `root`, or None.

    Returns the `_metadata` file, not the directory: Flink's savepoint loader
    wants the file. An interrupted checkpoint leaves no `_metadata`, so those
    are skipped instead of crashing the job on restart. The newest lineage
    (job dir) wins by `_metadata` mtime; within it the highest `chk-N` wins.

    Transient OSErrors (e.g. S3 not serving yet during startup) are retried up
    to `attempts` times with `retry_delay` seconds between tries; the final
    error is raised so a broken setup fails loudly instead of silently
    starting without restore.
    """
    attempts = max(1, int(attempts))
    for attempt in range(attempts):
        try:
            if root.startswith("s3://"):
                return _latest_s3(root, fs)
            if root.startswith("file://"):
                return _latest_local(root)
            return None
        except OSError:
            if attempt + 1 >= attempts:
                raise
            if retry_delay > 0:
                time.sleep(retry_delay)
