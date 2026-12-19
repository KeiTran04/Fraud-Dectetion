"""One-shot bootstrap: Kafka topics with cfg.replication_factor + S3 buckets.

Run before Flink subscribes and before checkpoints need the checkpoint bucket:

    python -m scripts.bootstrap
"""
import logging
import time

from common import ensure_topics
from jobs.checkpoints import s3_bucket
from jobs.lake_writer import filesystem
from settings import cfg

log = logging.getLogger("bootstrap")


def ensure_bucket(fs, bucket, attempts=60):
    """Create an S3 bucket; idempotent because create_dir is a no-op if it exists."""
    last = None
    for _ in range(attempts):
        try:
            fs.create_dir(bucket)
            return
        except Exception as exc:
            last = exc
            log.warning("s3 bucket %s not ready yet: %s", bucket, exc)
            time.sleep(2)
    raise RuntimeError(f"s3 bucket {bucket} could not be created: {last}")


def main():
    checkpoint_bucket = s3_bucket(cfg.checkpoint_dir)
    if cfg.checkpoint_dir.startswith("s3://") and not checkpoint_bucket:
        raise ValueError(f"invalid CHECKPOINT_DIR: {cfg.checkpoint_dir!r}")
    ensure_topics([cfg.topic_transactions, cfg.topic_alerts])
    buckets = {cfg.lake_bucket}
    if checkpoint_bucket:
        buckets.add(checkpoint_bucket)
    fs = filesystem()
    for bucket in sorted(buckets):
        ensure_bucket(fs, bucket)
        log.info("s3 bucket ready: %s", bucket)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    main()
