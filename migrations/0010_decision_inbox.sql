PRAGMA foreign_keys = ON;

-- Migration 0010: Additive Decision Inbox caches and per-notification delivery audit state.
-- Operational tables (not wiped by event-log projection rebuilds) so WAL replay remains deterministic.
CREATE TABLE IF NOT EXISTS decision_context_cache (
    target_key         TEXT    PRIMARY KEY,
    content_hash       TEXT    NOT NULL,
    decision_json      TEXT    NOT NULL,
    source_kind        TEXT    NOT NULL,
    option_source      TEXT    NOT NULL DEFAULT 'none'
        CHECK (option_source IN ('parsed', 'helium_derived', 'none')),
    fetched_at_ms      INTEGER NOT NULL,
    updated_at_ms      INTEGER NOT NULL
) STRICT;

CREATE INDEX IF NOT EXISTS idx_decision_context_cache_hash
    ON decision_context_cache(content_hash);

CREATE TABLE IF NOT EXISTS decision_options_cache (
    content_hash       TEXT    PRIMARY KEY,
    options_json       TEXT    NOT NULL,
    model_name         TEXT,
    created_at_ms      INTEGER NOT NULL
) STRICT;

CREATE TABLE IF NOT EXISTS notification_decision_deliveries (
    notification_id       TEXT    PRIMARY KEY,
    delivery_status       TEXT    NOT NULL
        CHECK (delivery_status IN ('pending', 'delivered', 'failed', 'fallback')),
    delivery_mode         TEXT    NOT NULL
        CHECK (delivery_mode IN ('qm_task_note', 'qm_decision', 'chat_fallback')),
    target_ref            TEXT,
    selected_option_id    TEXT,
    selected_option_label TEXT,
    answer_text           TEXT,
    formatted_payload     TEXT,
    content_hash          TEXT,
    error_text            TEXT,
    attempted_at          TEXT    NOT NULL,
    delivered_at          TEXT,
    updated_at_ms         INTEGER NOT NULL
) STRICT;
