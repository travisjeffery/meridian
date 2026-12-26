PRAGMA foreign_keys = ON;

-- Sprint 2 extensions to outbox_intents and task_nodes
ALTER TABLE outbox_intents ADD COLUMN call_id TEXT;
ALTER TABLE outbox_intents ADD COLUMN payload_json TEXT NOT NULL DEFAULT '{}';
ALTER TABLE outbox_intents ADD COLUMN preview_json TEXT NOT NULL DEFAULT '{}';
ALTER TABLE outbox_intents ADD COLUMN stepup_verified INTEGER NOT NULL DEFAULT 0;
ALTER TABLE outbox_intents ADD COLUMN retry_after_ms INTEGER;

ALTER TABLE task_nodes ADD COLUMN priority INTEGER NOT NULL DEFAULT 100;
ALTER TABLE task_nodes ADD COLUMN group_id TEXT;
ALTER TABLE task_nodes ADD COLUMN require_verification INTEGER NOT NULL DEFAULT 0;
ALTER TABLE task_nodes ADD COLUMN revision_count INTEGER NOT NULL DEFAULT 0;
ALTER TABLE task_nodes ADD COLUMN budget_spent_json TEXT NOT NULL DEFAULT '{}';
ALTER TABLE task_nodes ADD COLUMN output_preview TEXT;
ALTER TABLE task_nodes ADD COLUMN error_text TEXT;
ALTER TABLE task_nodes ADD COLUMN steering_json TEXT NOT NULL DEFAULT '[]';

-- WebAuthn passkey credentials for HighRisk W2 step-up authorization (docs/DESIGN.md §9.5)
CREATE TABLE IF NOT EXISTS webauthn_credentials (
    credential_id      TEXT    PRIMARY KEY,
    device_label       TEXT    NOT NULL,
    rp_id              TEXT    NOT NULL,
    public_key_sec1_b64 TEXT   NOT NULL,
    sign_count         INTEGER NOT NULL DEFAULT 0,
    created_at_ms      INTEGER NOT NULL,
    last_used_at_ms    INTEGER
) STRICT;

-- Durable notification dispatch audit log (docs/DESIGN.md §11.3)
CREATE TABLE IF NOT EXISTS notifications_log (
    notification_id TEXT    PRIMARY KEY,
    urgency         TEXT    NOT NULL,
    channel         TEXT    NOT NULL,
    title           TEXT    NOT NULL,
    body            TEXT    NOT NULL,
    route           TEXT,
    dedup_key       TEXT    NOT NULL,
    status          TEXT    NOT NULL,
    created_at_ms   INTEGER NOT NULL
) STRICT;
CREATE INDEX IF NOT EXISTS idx_notifications_time ON notifications_log(created_at_ms DESC);
