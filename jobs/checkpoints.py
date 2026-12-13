"""Which checkpoint to restore from after a crash.

Stdlib only, so this can be tested without Flink installed.
"""
from pathlib import Path


def latest_checkpoint(root):
    """Path of the newest *completed* checkpoint inside `root`, or None.

    Returns the `_metadata` file, not the directory: Flink's savepoint loader
    wants the file. An interrupted checkpoint leaves no `_metadata`, so those
    are skipped instead of crashing the job on restart.
    """
    if not root.startswith("file://"):
        return None
    base = Path(root[len("file://"):])
    found = []
    if base.exists():
        for job_dir in base.iterdir():
            if not job_dir.is_dir():
                continue
            for chk in job_dir.iterdir():
                if chk.name.startswith("chk-") and (chk / "_metadata").is_file():
                    found.append((int(chk.name[4:]), chk / "_metadata"))
    return f"file://{max(found)[1]}" if found else None
