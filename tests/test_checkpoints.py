import os
from types import SimpleNamespace

import pytest

from jobs.checkpoints import latest_checkpoint, s3_bucket


def make(root, job, chk, complete=True, mtime=None):
    d = root / job / f"chk-{chk}"
    d.mkdir(parents=True)
    meta = d / "_metadata"
    if complete:
        meta.write_text("{}")
        if mtime is not None:
            os.utime(meta, (mtime, mtime))
    return d


def test_picks_newest_complete_checkpoint(tmp_path):
    make(tmp_path, "job-a", 3, mtime=100)
    make(tmp_path, "job-a", 4, mtime=200)
    path = latest_checkpoint(f"file://{tmp_path}")
    assert path == f"file://{tmp_path / 'job-a' / 'chk-4' / '_metadata'}"


def test_skips_interrupted_checkpoint(tmp_path):
    make(tmp_path, "job-a", 5, mtime=100)
    make(tmp_path, "job-a", 6, complete=False)
    path = latest_checkpoint(f"file://{tmp_path}")
    assert path == f"file://{tmp_path / 'job-a' / 'chk-5' / '_metadata'}"


def test_picks_newest_lineage_by_mtime_not_highest_number(tmp_path):
    # A restarted job has a new job dir; its chk-1 is newer than old chk-29.
    make(tmp_path, "job-old", 29, mtime=100)
    make(tmp_path, "job-new", 1, mtime=200)
    path = latest_checkpoint(f"file://{tmp_path}")
    assert path == f"file://{tmp_path / 'job-new' / 'chk-1' / '_metadata'}"


def test_local_skips_non_numeric_checkpoint(tmp_path):
    make(tmp_path, "job-a", 1, mtime=100)
    bad = make(tmp_path, "job-a", "abc", mtime=200)
    assert (bad / "_metadata").is_file()
    path = latest_checkpoint(f"file://{tmp_path}")
    assert path == f"file://{tmp_path / 'job-a' / 'chk-1' / '_metadata'}"


def test_nothing_to_restore(tmp_path):
    make(tmp_path, "job-a", 1, complete=False)
    assert latest_checkpoint(f"file://{tmp_path}") is None
    assert latest_checkpoint(f"file://{tmp_path / 'missing'}") is None


class FakeS3:
    def __init__(self, entries):
        # entries: list of (path, mtime) or plain path (mtime 0)
        self.entries = [
            e if isinstance(e, tuple) else (e, 0) for e in entries
        ]
        self.selector = None
        self.calls = 0
        self.fail_times = 0

    def get_file_info(self, selector):
        self.calls += 1
        self.selector = selector
        if self.calls <= self.fail_times:
            raise OSError("S3 not ready")
        return [
            SimpleNamespace(path=p, type="File", mtime=m)
            for p, m in self.entries
        ]


def _fake_selector(monkeypatch):
    monkeypatch.setattr(
        "jobs.checkpoints._file_selector",
        lambda base: SimpleNamespace(base_dir=base, recursive=True),
    )


def test_s3_picks_newest_lineage_by_mtime(monkeypatch):
    _fake_selector(monkeypatch)
    fs = FakeS3([
        ("bucket/checkpoints/job-old/chk-29/_metadata", 100),
        ("bucket/checkpoints/job-new/chk-1/_metadata", 200),
        ("bucket/checkpoints/job-new/chk-2/_metadata", 210),
        ("bucket/checkpoints/job-new/chk-3/_metadata.tmp", 999),
    ])
    path = latest_checkpoint("s3://bucket/checkpoints", fs=fs)
    assert path == "s3://bucket/checkpoints/job-new/chk-2/_metadata"
    assert fs.selector.base_dir == "bucket/checkpoints"
    assert fs.selector.recursive is True


def test_s3_strict_prefix_and_numeric_only(monkeypatch):
    _fake_selector(monkeypatch)
    fs = FakeS3([
        ("bucket/checkpoints/job-a/chk-1/_metadata", 100),
        # same bucket, different prefix: must be ignored
        ("bucket/checkpoints-other/job-b/chk-99/_metadata", 999),
        # nested deeper than job/chk/_metadata: must be ignored
        ("bucket/checkpoints/job-c/sub/chk-98/_metadata", 999),
        # non-numeric checkpoint dir: must be ignored
        ("bucket/checkpoints/job-a/chk-abc/_metadata", 999),
        ("bucket/checkpoints/job-a/chk-/_metadata", 999),
    ])
    path = latest_checkpoint("s3://bucket/checkpoints", fs=fs)
    assert path == "s3://bucket/checkpoints/job-a/chk-1/_metadata"


def test_s3_without_complete_checkpoint_returns_none(monkeypatch):
    _fake_selector(monkeypatch)
    fs = FakeS3([("bucket/checkpoints/job-a/chk-1/other-file", 100)])
    assert latest_checkpoint("s3://bucket/checkpoints", fs=fs) is None
    assert latest_checkpoint("s3://bucket/checkpoints", fs=FakeS3([])) is None


def test_s3_retries_transient_errors(monkeypatch):
    _fake_selector(monkeypatch)
    fs = FakeS3([("bucket/checkpoints/job-a/chk-1/_metadata", 100)])
    fs.fail_times = 2
    path = latest_checkpoint(
        "s3://bucket/checkpoints", fs=fs, attempts=3, retry_delay=0.01
    )
    assert path == "s3://bucket/checkpoints/job-a/chk-1/_metadata"
    assert fs.calls == 3


def test_s3_gives_up_after_bounded_retries(monkeypatch):
    _fake_selector(monkeypatch)
    fs = FakeS3([("bucket/checkpoints/job-a/chk-1/_metadata", 100)])
    fs.fail_times = 10
    with pytest.raises(OSError):
        latest_checkpoint(
            "s3://bucket/checkpoints", fs=fs, attempts=3, retry_delay=0.01
        )
    assert fs.calls == 3


def test_s3_bucket_parser():
    assert s3_bucket("s3://fraud-checkpoints/flink") == "fraud-checkpoints"
    assert s3_bucket("s3://fraud-checkpoints") == "fraud-checkpoints"
    assert s3_bucket("file:///checkpoints") is None
    assert s3_bucket("s3:///nope") is None
