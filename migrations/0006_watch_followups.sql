PRAGMA foreign_keys = ON;

-- Migration 0006: Watch-triggered follow-up actions.
-- Existing watches keep working with NULL follow_up_prompt (no follow-up).
ALTER TABLE watches ADD COLUMN follow_up_prompt TEXT;
ALTER TABLE watches ADD COLUMN follow_up_on_json TEXT NOT NULL DEFAULT '[]';
ALTER TABLE watches ADD COLUMN follow_up_thread_id TEXT REFERENCES threads(thread_id);
ALTER TABLE watches ADD COLUMN follow_up_max_runs INTEGER NOT NULL DEFAULT 1;
ALTER TABLE watches ADD COLUMN follow_up_runs_count INTEGER NOT NULL DEFAULT 0;
ALTER TABLE watches ADD COLUMN follow_up_last_triggered_at_ms INTEGER;
ALTER TABLE watches ADD COLUMN follow_up_last_run_id TEXT;
