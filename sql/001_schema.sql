-- Postgres is the alert ledger and the review queue. Two tables plus an audit
-- trail, nothing else.
CREATE TABLE IF NOT EXISTS alerts (
    alert_id         TEXT PRIMARY KEY,          -- sha1: dedup key for the whole system
    transaction_id   TEXT NOT NULL,
    card_id          TEXT NOT NULL,
    account_id       TEXT,
    rule_id          TEXT NOT NULL,
    risk_score       DOUBLE PRECISION NOT NULL,
    amount           BIGINT,
    window_start_ms  BIGINT,
    fraud_reasons    TEXT[],
    transaction_time TIMESTAMPTZ NOT NULL,
    detection_ts     TIMESTAMPTZ NOT NULL,
    status           TEXT NOT NULL DEFAULT 'PENDING',  -- PENDING | AUTO_BLOCKED | FALSE_POSITIVE (legacy LATE)
    decision         TEXT,
    analyst          TEXT,
    reviewed_at      TIMESTAMPTZ,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS alerts_status_created ON alerts (status, created_at DESC);
CREATE INDEX IF NOT EXISTS alerts_card_detection ON alerts (card_id, detection_ts DESC);
CREATE INDEX IF NOT EXISTS alerts_created ON alerts (created_at);  -- retention purge

CREATE TABLE IF NOT EXISTS cards_state (
    card_id         TEXT PRIMARY KEY,
    status          TEXT NOT NULL,              -- BLOCKED | ACTIVE
    blocked_at      TIMESTAMPTZ,
    released_at     TIMESTAMPTZ,
    reason_alert_id TEXT
);

CREATE TABLE IF NOT EXISTS audit_log (
    id         BIGSERIAL PRIMARY KEY,
    alert_id   TEXT,
    actor      TEXT NOT NULL,
    action     TEXT NOT NULL,
    note       TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- audit_log is never purged (compliance trail); index kept for any time-range
-- lookup an operator may run, but no code currently queries it.
CREATE INDEX IF NOT EXISTS audit_created ON audit_log (created_at);

-- Lake maintenance (jobs/lake_maintenance.py): S3 growth, job runs, retention.
CREATE TABLE IF NOT EXISTS lake_storage_stats (
    recorded_at             TIMESTAMPTZ NOT NULL DEFAULT now(),
    duration_ms             BIGINT,
    raw_bytes               BIGINT,
    raw_files               BIGINT,
    small_files             BIGINT,
    summary_files           BIGINT,
    summary_bytes           BIGINT,
    oldest_partition        TEXT,
    newest_file_age_sec     BIGINT,
    partitions_compacted    INTEGER,
    files_before            INTEGER,
    files_after             INTEGER,
    rows_compacted          BIGINT,
    summary_built           INTEGER,
    retention_deleted_files INTEGER,
    retention_deleted_bytes BIGINT,
    status                  TEXT NOT NULL,
    error                   TEXT
);

CREATE INDEX IF NOT EXISTS lake_storage_stats_recorded
    ON lake_storage_stats (recorded_at DESC);
