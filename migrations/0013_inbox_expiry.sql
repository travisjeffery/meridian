PRAGMA foreign_keys = ON;

-- Migration 0013: Generic Decision Inbox auto-expiry validity conditions, evaluation state,
-- source-state cache, and fallback model-check bookkeeping.
-- Operational tables (not wiped by event-log projection rebuilds) so WAL replay stays deterministic.

CREATE TABLE IF NOT EXISTS inbox_expiry_state (
    notification_id                TEXT    PRIMARY KEY,
    conditions_json                TEXT    NOT NULL DEFAULT '[]',
    conditions_source              TEXT    NOT NULL DEFAULT 'inferred'
        CHECK (conditions_source IN ('explicit', 'inferred')),
    inferred_from_hash             TEXT,
    outcome                        TEXT    NOT NULL DEFAULT 'active'
        CHECK (outcome IN ('active', 'partially_resolved', 'changed', 'auto_cleared')),
    evaluations_json               TEXT    NOT NULL DEFAULT '[]',
    auto_cleared                   INTEGER NOT NULL DEFAULT 0,
    clear_reason                   TEXT,
    cleared_at_ms                  INTEGER,
    undone_at_ms                   INTEGER,
    undo_state_fingerprint         TEXT,
    undo_suppressed_until_ms       INTEGER,
    dropped_references_json        TEXT    NOT NULL DEFAULT '[]',
    partial_resolution_note        TEXT,
    changed_sources_json           TEXT    NOT NULL DEFAULT '[]',
    refreshed_for_change_hash      TEXT,
    stale_on_answer_reason         TEXT,
    stale_on_answer_at_ms          INTEGER,
    last_model_check_at_ms         INTEGER,
    last_model_check_context_hash  TEXT,
    last_model_check_verdict       TEXT,
    last_model_check_reason        TEXT,
    last_evaluated_at_ms           INTEGER,
    updated_at_ms                  INTEGER NOT NULL
) STRICT;

CREATE INDEX IF NOT EXISTS idx_inbox_expiry_auto_cleared
    ON inbox_expiry_state(auto_cleared, cleared_at_ms DESC);

CREATE TABLE IF NOT EXISTS inbox_source_state_cache (
    cache_key         TEXT    PRIMARY KEY,
    source_kind       TEXT    NOT NULL,
    target            TEXT    NOT NULL,
    observation_json  TEXT    NOT NULL,
    fetched_at_ms     INTEGER NOT NULL
) STRICT;

CREATE INDEX IF NOT EXISTS idx_inbox_source_state_cache_source
    ON inbox_source_state_cache(source_kind, fetched_at_ms DESC);

CREATE TABLE IF NOT EXISTS inbox_model_check_log (
    id                INTEGER PRIMARY KEY AUTOINCREMENT,
    notification_id   TEXT    NOT NULL,
    context_hash      TEXT    NOT NULL,
    verdict           TEXT    NOT NULL,
    reason            TEXT,
    model_name        TEXT,
    checked_at_ms     INTEGER NOT NULL
) STRICT;

CREATE INDEX IF NOT EXISTS idx_inbox_model_check_log_time
    ON inbox_model_check_log(checked_at_ms DESC);
