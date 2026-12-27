PRAGMA foreign_keys = ON;

-- Migration 0008: Stateful human-in-the-loop notification triage, collapse-by-target,
-- snooze scheduling, thread linkage, and structured pre-triage metadata.
ALTER TABLE notifications_log ADD COLUMN triage_state TEXT NOT NULL DEFAULT 'open'
    CHECK (triage_state IN ('open', 'snoozed', 'acknowledged', 'resolved', 'dismissed'));
ALTER TABLE notifications_log ADD COLUMN snoozed_until TEXT;
ALTER TABLE notifications_log ADD COLUMN resolved_at TEXT;
ALTER TABLE notifications_log ADD COLUMN target_key TEXT;
ALTER TABLE notifications_log ADD COLUMN target_kind TEXT;
ALTER TABLE notifications_log ADD COLUMN target_id TEXT;
ALTER TABLE notifications_log ADD COLUMN watch_id TEXT;
ALTER TABLE notifications_log ADD COLUMN thread_id TEXT;
ALTER TABLE notifications_log ADD COLUMN occurrence_count INTEGER NOT NULL DEFAULT 1;
ALTER TABLE notifications_log ADD COLUMN last_seen_at TEXT;
ALTER TABLE notifications_log ADD COLUMN metadata_json TEXT NOT NULL DEFAULT '{}';

CREATE INDEX IF NOT EXISTS idx_notifications_target_triage
    ON notifications_log(target_key, triage_state);
CREATE INDEX IF NOT EXISTS idx_notifications_triage_snooze
    ON notifications_log(triage_state, snoozed_until);
CREATE INDEX IF NOT EXISTS idx_notifications_watch_id
    ON notifications_log(watch_id);

-- Backfill last_seen_at for existing rows from created_at_ms.
UPDATE notifications_log
SET last_seen_at = strftime('%Y-%m-%dT%H:%M:%fZ', created_at_ms / 1000.0, 'unixepoch')
WHERE last_seen_at IS NULL;
