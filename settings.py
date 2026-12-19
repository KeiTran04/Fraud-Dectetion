"""Every knob in the system comes from the environment. If a value is not here,
no code needs it. Defaults are for running everything on localhost.

Scale-up path: change these values, not the code.
"""
import os


class Config:
    def __init__(self):
        # --- shared ---------------------------------------------------------
        self.kafka_brokers = os.getenv("KAFKA_BROKERS", "localhost:9092")
        self.topic_transactions = os.getenv("TOPIC_TRANSACTIONS", "transactions")
        self.topic_alerts = os.getenv("TOPIC_ALERTS", "fraud.alerts")
        self.partitions = int(os.getenv("PARTITIONS", "6"))
        # Topic replication. The compose cluster is 3 KRaft brokers with rf=3;
        # localhost defaults stay 1 for a single-broker dev setup.
        self.replication_factor = int(os.getenv("REPLICATION_FACTOR", "1"))
        self.min_insync_replicas = int(os.getenv("MIN_INSYNC_REPLICAS", "1"))
        # How far back scripts.audit measures precision/recall.
        self.audit_window_hours = int(os.getenv("AUDIT_WINDOW_HOURS", "2"))
        self.postgres_dsn = os.getenv(
            "POSTGRES_DSN", "postgresql://fraud:fraud@localhost:5432/fraud"
        )

        # --- flink job (critical path) --------------------------------------
        self.parallelism = int(os.getenv("FLINK_PARALLELISM", "4"))
        # S3 is the default now that restore/checkpoint on S3 is verified;
        # override with file:///... for a host-only PyFlink run.
        self.checkpoint_dir = os.getenv("CHECKPOINT_DIR", "s3://fraud-checkpoints/flink")
        self.checkpoint_ms = int(os.getenv("CHECKPOINT_MS", "3000"))
        self.watermark_sec = int(os.getenv("WATERMARK_SEC", "10"))
        self.state_ttl_hours = int(os.getenv("STATE_TTL_HOURS", "24"))
        self.state_backend = os.getenv("STATE_BACKEND", "rocksdb")
        self.restore_checkpoint = os.getenv("RESTORE_CHECKPOINT", "1") == "1"
        self.rest_port = int(os.getenv("REST_PORT", "8081"))
        self.flink_rest_url = os.getenv("FLINK_REST_URL", "http://localhost:8081")
        self.prometheus_url = os.getenv("PROMETHEUS_URL", "http://localhost:9090")

        # --- rules ----------------------------------------------------------
        self.r1_small_max = int(os.getenv("R1_SMALL_MAX", "25000"))
        self.r1_large_min = int(os.getenv("R1_LARGE_MIN", "12000000"))
        self.r1_window_s = int(os.getenv("R1_WINDOW_S", "60"))
        self.r1_risk = float(os.getenv("R1_RISK", "0.95"))

        self.r2_max_count = int(os.getenv("R2_MAX_COUNT", "5"))
        self.r2_window_s = int(os.getenv("R2_WINDOW_S", "300"))
        self.r2_refire_s = int(os.getenv("R2_REFIRE_S", "60"))
        self.r2_base_risk = float(os.getenv("R2_BASE_RISK", "0.70"))
        self.r2_max_risk = float(os.getenv("R2_MAX_RISK", "0.89"))
        self.auto_block_risk = float(os.getenv("AUTO_BLOCK_RISK", "0.90"))
        # below this score -> PASS, not stored as an alert (R1=0.95, R2=0.70-0.89)
        self.review_risk = float(os.getenv("REVIEW_RISK", "0.60"))

        # --- blocker --------------------------------------------------------
        # alerts (and audit rows) older than this are purged; 0 disables the purge.
        self.alert_retention_hours = int(os.getenv("ALERT_RETENTION_HOURS", "24"))
        # X-API-Key for every blocker endpoint except /health; empty fails closed.
        self.api_key = os.getenv("BLOCKER_API_KEY", "")

        # --- lake -----------------------------------------------------------
        self.minio_endpoint = os.getenv("MINIO_ENDPOINT", "http://localhost:8333")
        self.minio_access_key = os.getenv("MINIO_ACCESS_KEY", "admin")
        self.minio_secret_key = os.getenv("MINIO_SECRET_KEY", "password")
        self.lake_bucket = os.getenv("LAKE_BUCKET", "fraud-warehouse")
        self.lake_prefix = os.getenv("LAKE_PREFIX", "transactions")
        self.lake_flush_sec = int(os.getenv("LAKE_FLUSH_SEC", "60"))
        self.lake_retention_hours = int(os.getenv("LAKE_RETENTION_HOURS", "48"))
        self.lake_compact_min_age_sec = int(
            os.getenv("LAKE_COMPACT_MIN_AGE_SEC", "120")
        )
        self.lake_compact_target_rows = int(
            os.getenv("LAKE_COMPACT_TARGET_ROWS", "500000")
        )
        self.lake_maintenance_interval_sec = int(
            os.getenv("LAKE_MAINTENANCE_INTERVAL_SEC", "60")
        )
        self.lake_summary_prefix = os.getenv("LAKE_SUMMARY_PREFIX", "audit_summary")
        self.lake_summary_grace_sec = int(
            os.getenv("LAKE_SUMMARY_GRACE_SEC", "300")
        )
        self.lake_small_file_mb = int(os.getenv("LAKE_SMALL_FILE_MB", "64"))
        self.audit_memory_limit = os.getenv("AUDIT_MEMORY_LIMIT", "128MB")

        # --- generator ------------------------------------------------------
        self.tps = int(os.getenv("TPS", "500"))
        # 0 -> ceil(TPS / 500); one worker owns cards[wid::workers].
        self.generator_workers = int(os.getenv("GENERATOR_WORKERS", "0"))
        # 100k cards keeps normal traffic at ~1.5 txns/card/5min. With 10k cards
        # every card exceeded R2's 5/5min and ~99.7% alerted every minute.
        self.cards = int(os.getenv("CARDS", "100000"))
        self.fraud_rate = float(os.getenv("FRAUD_RATE", "0.02"))
        self.late_rate = float(os.getenv("LATE_RATE", "0.05"))


cfg = Config()
