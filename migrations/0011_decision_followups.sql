PRAGMA foreign_keys = ON;

-- Migration 0011: Decision Inbox answer follow-ups and cached read-only GitHub PR state.
-- Operational tables only. Rows are created solely when a NEW Inbox answer is delivered,
-- so previously answered items are never picked up by deploy or startup.
CREATE TABLE IF NOT EXISTS decision_answer_followups (
    notification_id  TEXT    PRIMARY KEY,
    task_id          TEXT    NOT NULL,
    status           TEXT    NOT NULL
        CHECK (status IN ('awaiting_dispatch_approval', 'working', 'worker_attached', 'answer_saved', 'failed', 'done')),
    intent_id        TEXT,
    error_text       TEXT,
    answer_text      TEXT,
    dismissed        INTEGER NOT NULL DEFAULT 0,
    created_at_ms    INTEGER NOT NULL,
    updated_at_ms    INTEGER NOT NULL
) STRICT;

CREATE TABLE IF NOT EXISTS github_pr_state_cache (
    pr_key         TEXT    PRIMARY KEY,
    state          TEXT    NOT NULL,
    merged         INTEGER NOT NULL DEFAULT 0,
    head_sha       TEXT,
    fetched_at_ms  INTEGER NOT NULL
) STRICT;
