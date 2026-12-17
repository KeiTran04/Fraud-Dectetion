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
        self.postgres_dsn = os.getenv(
            "POSTGRES_DSN", "postgresql://fraud:fraud@localhost:5432/fraud"
        )

        # --- flink job (critical path) --------------------------------------
        self.parallelism = int(os.getenv("FLINK_PARALLELISM", "4"))
        self.checkpoint_dir = os.getenv("CHECKPOINT_DIR", "file:///tmp/checkpoints")
        self.checkpoint_ms = int(os.getenv("CHECKPOINT_MS", "3000"))
        self.watermark_sec = int(os.getenv("WATERMARK_SEC", "10"))
        self.state_ttl_hours = int(os.getenv("STATE_TTL_HOURS", "24"))
        self.state_backend = os.getenv("STATE_BACKEND", "hashmap")
        self.restore_checkpoint = os.getenv("RESTORE_CHECKPOINT", "1") == "1"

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

        # --- generator ------------------------------------------------------
        self.tps = int(os.getenv("TPS", "500"))
        # 100k cards keeps normal traffic at ~1.5 txns/card/5min. With 10k cards
        # every card exceeded R2's 5/5min and ~99.7% alerted every minute.
        self.cards = int(os.getenv("CARDS", "100000"))
        self.fraud_rate = float(os.getenv("FRAUD_RATE", "0.02"))
        self.late_rate = float(os.getenv("LATE_RATE", "0.05"))


cfg = Config()
