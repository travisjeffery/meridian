PRAGMA foreign_keys = ON;

-- Unified Watch / Task Watcher registry across pluggable providers
-- (quartermaster, systemd_unit, meridian_run, github_pr).
CREATE TABLE IF NOT EXISTS watches (
    watch_id            TEXT    PRIMARY KEY,
    kind                TEXT    NOT NULL CHECK (kind IN ('quartermaster', 'systemd_unit', 'meridian_run', 'github_pr')),
    target              TEXT    NOT NULL,
    thread_id           TEXT    REFERENCES threads(thread_id),
    source              TEXT    NOT NULL CHECK (source IN ('auto_dispatch', 'auto_run', 'manual', 'catchup')),
    label               TEXT,
    title               TEXT,
    created_at_ms       INTEGER NOT NULL,
    expires_at_ms       INTEGER NOT NULL,
    poll_interval_secs  INTEGER NOT NULL DEFAULT 60,
    last_polled_at_ms   INTEGER,
    last_state          TEXT    NOT NULL DEFAULT 'unknown',
    last_notified_state TEXT,
    status              TEXT    NOT NULL CHECK (status IN ('active', 'completed', 'expired', 'canceled')) DEFAULT 'active',
    options_json        TEXT    NOT NULL DEFAULT '{}',
    last_summary        TEXT,
    last_error          TEXT,
    consecutive_errors  INTEGER NOT NULL DEFAULT 0,
    error_notified      INTEGER NOT NULL DEFAULT 0,
    updated_at_ms       INTEGER NOT NULL
) STRICT;

-- Guarantee at most one active watch per (kind, target).
CREATE UNIQUE INDEX IF NOT EXISTS idx_watches_active_kind_target
    ON watches(kind, target) WHERE status = 'active';
CREATE INDEX IF NOT EXISTS idx_watches_status_poll
    ON watches(status, last_polled_at_ms);
CREATE INDEX IF NOT EXISTS idx_watches_kind_status
    ON watches(kind, status, created_at_ms DESC);
