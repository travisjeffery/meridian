PRAGMA foreign_keys = ON;

-- Sprint 4: Rich Artifacts metadata, Feedback Signals, and Weekly Reflector Proposals

ALTER TABLE artifacts ADD COLUMN origin_event_id TEXT REFERENCES events(event_id);
ALTER TABLE artifacts ADD COLUMN card_kind TEXT;
ALTER TABLE artifacts ADD COLUMN raw_bytes INTEGER NOT NULL DEFAULT 0;
ALTER TABLE artifacts ADD COLUMN metadata_json TEXT NOT NULL DEFAULT '{}';
CREATE INDEX IF NOT EXISTS idx_artifacts_thread ON artifacts(thread_id, created_at_ms DESC);
CREATE INDEX IF NOT EXISTS idx_artifacts_cas ON artifacts(cas_hash);

CREATE TABLE IF NOT EXISTS feedback_signals (
    feedback_id     TEXT    PRIMARY KEY,
    event_id        TEXT    NOT NULL REFERENCES events(event_id),
    target_event_id TEXT    REFERENCES events(event_id),
    target_id       TEXT    NOT NULL,
    thread_id       TEXT    REFERENCES threads(thread_id),
    turn_id         TEXT    REFERENCES turns(turn_id),
    signal          TEXT    NOT NULL CHECK (signal IN ('thumbs_up', 'thumbs_down', 'edit', 'reject', 'correction')),
    tag             TEXT,
    note            TEXT,
    created_at_ms   INTEGER NOT NULL
) STRICT;
CREATE INDEX IF NOT EXISTS idx_feedback_thread ON feedback_signals(thread_id, created_at_ms DESC);
CREATE INDEX IF NOT EXISTS idx_feedback_signal ON feedback_signals(signal, created_at_ms DESC);

CREATE TABLE IF NOT EXISTS reflector_proposals (
    proposal_id              TEXT    PRIMARY KEY,
    origin_event_id          TEXT    NOT NULL REFERENCES events(event_id),
    kind                     TEXT    NOT NULL CHECK (kind IN ('skill_pack_diff', 'eval_regression_case', 'combined')),
    title                    TEXT    NOT NULL,
    summary                  TEXT    NOT NULL,
    target_skill_id          TEXT,
    skill_diff_text          TEXT,
    diff_cas_hash            TEXT,
    eval_case_json           TEXT,
    eval_case_cas_hash       TEXT,
    source_feedback_ids_json TEXT    NOT NULL DEFAULT '[]',
    baseline_pass_bps        INTEGER NOT NULL DEFAULT 0,
    candidate_pass_bps       INTEGER NOT NULL DEFAULT 0,
    sandbox_verified         INTEGER NOT NULL DEFAULT 0,
    status                   TEXT    NOT NULL CHECK (status IN ('pending', 'promoted', 'dismissed')) DEFAULT 'pending',
    review_note              TEXT,
    created_at_ms            INTEGER NOT NULL,
    reviewed_at_ms           INTEGER
) STRICT;
CREATE INDEX IF NOT EXISTS idx_reflector_proposals_status ON reflector_proposals(status, created_at_ms DESC);
