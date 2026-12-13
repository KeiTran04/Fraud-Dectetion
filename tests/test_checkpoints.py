from jobs.checkpoints import latest_checkpoint


def make(root, job, chk, complete=True):
    d = root / job / f"chk-{chk}"
    d.mkdir(parents=True)
    if complete:
        (d / "_metadata").write_text("{}")
    return d


def test_picks_newest_complete_checkpoint(tmp_path):
    make(tmp_path, "job-a", 3)
    make(tmp_path, "job-a", 4)
    path = latest_checkpoint(f"file://{tmp_path}")
    assert path == f"file://{tmp_path / 'job-a' / 'chk-4' / '_metadata'}"


def test_skips_interrupted_checkpoint(tmp_path):
    make(tmp_path, "job-a", 5)
    make(tmp_path, "job-a", 6, complete=False)
    path = latest_checkpoint(f"file://{tmp_path}")
    assert path == f"file://{tmp_path / 'job-a' / 'chk-5' / '_metadata'}"


def test_nothing_to_restore(tmp_path):
    make(tmp_path, "job-a", 1, complete=False)
    assert latest_checkpoint(f"file://{tmp_path}") is None
    assert latest_checkpoint(f"file://{tmp_path / 'missing'}") is None


def test_s3_is_left_to_flink(tmp_path):
    assert latest_checkpoint("s3://bucket/checkpoints") is None
