PRAGMA foreign_keys = ON;

-- Sprint 3: Bi-Temporal Memory Proposals, Read-Only MCP Import Log,
-- Lossless Compaction Metadata, Proactive Runs, Snoozes & Persistent Timing Wheel Index

-- 1. Approval-gated memory proposals from untrusted/automated turns.
-- Proposals stay 'pending' until approved; 'rejected' proposals NEVER enter mem_claims or retrieval.
CREATE TABLE IF NOT EXISTS mem_proposals (
    proposal_id         TEXT    PRIMARY KEY,
    thread_id           TEXT    REFERENCES threads(thread_id),
    turn_id             TEXT    REFERENCES turns(turn_id),
    source_event_id     TEXT    REFERENCES events(event_id),
    source_kind         TEXT    NOT NULL CHECK (source_kind IN ('user_asserted', 'tool_observed', 'inferred', 'untrusted_turn', 'mcp_import')),
    entity_name         TEXT    NOT NULL,
    entity_kind         TEXT    NOT NULL,
    predicate           TEXT    NOT NULL,
    content_text        TEXT    NOT NULL,
    confidence_bps      INTEGER NOT NULL CHECK (confidence_bps BETWEEN 0 AND 10000),
    valid_from_ms       INTEGER NOT NULL,
    valid_to_ms         INTEGER,
    supersedes_claim_id TEXT    REFERENCES mem_claims(claim_id),
    status              TEXT    NOT NULL CHECK (status IN ('pending', 'approved', 'rejected')) DEFAULT 'pending',
    review_note         TEXT,
    approved_claim_id   TEXT    REFERENCES mem_claims(claim_id),
    created_at_ms       INTEGER NOT NULL,
    reviewed_at_ms      INTEGER
) STRICT;
CREATE INDEX IF NOT EXISTS idx_mem_proposals_status ON mem_proposals(status, created_at_ms DESC);

-- 2. Idempotent read-only import audit log from mcp-mux `memory` server (never writes back).
CREATE TABLE IF NOT EXISTS mem_imports (
    import_fingerprint TEXT    PRIMARY KEY,
    source_server      TEXT    NOT NULL,
    external_id        TEXT,
    target_kind        TEXT    NOT NULL CHECK (target_kind IN ('claim', 'proposal')),
    target_id          TEXT    NOT NULL,
    imported_at_ms     INTEGER NOT NULL
) STRICT;

-- 3. Lossless Compaction metadata columns on compaction_nodes
ALTER TABLE compaction_nodes ADD COLUMN tokens_before INTEGER NOT NULL DEFAULT 0;
ALTER TABLE compaction_nodes ADD COLUMN tokens_after INTEGER NOT NULL DEFAULT 0;
ALTER TABLE compaction_nodes ADD COLUMN summary_text TEXT NOT NULL DEFAULT '';
ALTER TABLE compaction_nodes ADD COLUMN pointer_stubs_json TEXT NOT NULL DEFAULT '[]';

-- 4. Proactive Cadence & Sentinel execution audit log (including Dry-Run and Run Now)
CREATE TABLE IF NOT EXISTS proactive_runs (
    run_id            TEXT    PRIMARY KEY,
    source_kind       TEXT    NOT NULL CHECK (source_kind IN ('cadence', 'sentinel')),
    source_id         TEXT    NOT NULL,
    source_name       TEXT    NOT NULL,
    dry_run           INTEGER NOT NULL DEFAULT 0,
    triggered_stage2  INTEGER NOT NULL DEFAULT 0,
    status            TEXT    NOT NULL,
    summary           TEXT    NOT NULL,
    cost_microdollars INTEGER NOT NULL DEFAULT 0,
    started_at_ms     INTEGER NOT NULL,
    finished_at_ms    INTEGER NOT NULL
) STRICT;
CREATE INDEX IF NOT EXISTS idx_proactive_runs_time ON proactive_runs(started_at_ms DESC);

-- 5. Sentinel 1-tap snooze and dedup_key mute rules
CREATE TABLE IF NOT EXISTS sentinel_snoozes (
    snooze_key      TEXT    PRIMARY KEY,
    sentinel_id     TEXT    NOT NULL,
    dedup_key       TEXT,
    snoozed_until_ms INTEGER NOT NULL,
    created_at_ms   INTEGER NOT NULL
) STRICT;
CREATE INDEX IF NOT EXISTS idx_sentinel_snoozes_expiry ON sentinel_snoozes(sentinel_id, snoozed_until_ms);

-- 6. Persistent schedule/timer index backing the 4-level 100ms Timing Wheel across restarts
CREATE TABLE IF NOT EXISTS timing_wheel_timers (
    timer_key       TEXT    PRIMARY KEY,
    kind            TEXT    NOT NULL,
    target_id       TEXT    NOT NULL,
    fire_at_ms      INTEGER NOT NULL,
    payload_json    TEXT    NOT NULL DEFAULT '{}',
    created_at_ms   INTEGER NOT NULL
) STRICT;
CREATE INDEX IF NOT EXISTS idx_timing_wheel_due ON timing_wheel_timers(fire_at_ms ASC);

-- 7. Sentinel runtime counters (Stage-1 poll count, Stage-2 trigger count, last poll timestamp)
ALTER TABLE sentinels ADD COLUMN stage1_polls INTEGER NOT NULL DEFAULT 0;
ALTER TABLE sentinels ADD COLUMN stage2_triggers INTEGER NOT NULL DEFAULT 0;
ALTER TABLE sentinels ADD COLUMN last_poll_at_ms INTEGER;
ALTER TABLE sentinels ADD COLUMN last_summary TEXT;
