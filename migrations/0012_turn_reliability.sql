PRAGMA foreign_keys = ON;

-- Migration 0012: Turn reliability (background continuation, per-thread FIFO queue,
-- persisted resumed-conversation context delivery hashes, and turn process group tracking).
-- Registered as schema_migrations version 12.

-- Operational FIFO queue for user messages sent while a background turn is active on a thread.
-- Intentionally omits FK onto threads so `rebuild_projections()` stays clean and non-destructive.
CREATE TABLE IF NOT EXISTS thread_queued_messages (
    queue_id          TEXT    PRIMARY KEY,
    thread_id         TEXT    NOT NULL,
    text              TEXT    NOT NULL,
    media_ids_json    TEXT    NOT NULL DEFAULT '[]',
    harness_override  TEXT,
    device_id         TEXT    NOT NULL DEFAULT 'web',
    status            TEXT    NOT NULL DEFAULT 'queued'
        CHECK (status IN ('queued', 'dispatched', 'cancelled')),
    turn_id           TEXT,
    created_at_ms     INTEGER NOT NULL,
    updated_at_ms     INTEGER NOT NULL
) STRICT;

CREATE INDEX IF NOT EXISTS idx_thread_queued_messages_fifo
    ON thread_queued_messages(thread_id, status, created_at_ms ASC, queue_id ASC);

-- Operational per-(thread_id, external_conv_id) tracker recording BLAKE3 content hashes of
-- system/role prompts, skills, pinned claims, memories, and mounted tool schemas already
-- delivered to a resumed harness conversation so unchanged context is not resent and new or
-- changed context is always delivered (persisted across daemon restarts).
CREATE TABLE IF NOT EXISTS conversation_context_deliveries (
    thread_id                TEXT    NOT NULL,
    external_conv_id         TEXT    NOT NULL,
    harness_kind             TEXT    NOT NULL,
    system_prompt_hash       TEXT,
    role_prompt_hash         TEXT,
    skill_hashes_json        TEXT    NOT NULL DEFAULT '{}',
    pinned_claim_hashes_json TEXT    NOT NULL DEFAULT '[]',
    memory_hashes_json       TEXT    NOT NULL DEFAULT '[]',
    mounted_tool_hashes_json TEXT    NOT NULL DEFAULT '{}',
    updated_at_ms            INTEGER NOT NULL,
    PRIMARY KEY (thread_id, external_conv_id)
) STRICT;
