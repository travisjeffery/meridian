PRAGMA foreign_keys = ON;

-- 1. Append-only Event Ledger (Single Source of Truth)
CREATE TABLE IF NOT EXISTS events (
    global_seq      INTEGER PRIMARY KEY AUTOINCREMENT,
    event_id        TEXT    NOT NULL UNIQUE,
    thread_id       TEXT,
    stream_seq      INTEGER,
    trace_id        TEXT    NOT NULL,
    occurred_at_ms  INTEGER NOT NULL,
    actor_json      TEXT    NOT NULL,
    kind            TEXT    NOT NULL,
    payload_json    TEXT    NOT NULL
) STRICT;

CREATE UNIQUE INDEX IF NOT EXISTS idx_events_thread_stream
    ON events(thread_id, stream_seq) WHERE thread_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_events_trace ON events(trace_id, global_seq);
CREATE INDEX IF NOT EXISTS idx_events_kind_time ON events(kind, occurred_at_ms);

-- Explicit Causal DAG edges (enforces parent.seq < child.seq)
CREATE TABLE IF NOT EXISTS event_causal_edges (
    child_event_id  TEXT    NOT NULL REFERENCES events(event_id),
    parent_event_id TEXT    NOT NULL REFERENCES events(event_id),
    PRIMARY KEY (child_event_id, parent_event_id)
) STRICT;

CREATE INDEX IF NOT EXISTS idx_causal_parent ON event_causal_edges(parent_event_id);

CREATE TRIGGER IF NOT EXISTS trg_causal_acyclic
BEFORE INSERT ON event_causal_edges
BEGIN
    SELECT RAISE(ABORT, 'causal cycle or forward reference violation')
    WHERE (SELECT global_seq FROM events WHERE event_id = NEW.parent_event_id)
       >= (SELECT global_seq FROM events WHERE event_id = NEW.child_event_id);
END;

-- 2. Content-Addressed Store Metadata
CREATE TABLE IF NOT EXISTS cas_blobs (
    blake3_hex      TEXT    PRIMARY KEY,
    media_type      TEXT    NOT NULL,
    raw_bytes       INTEGER NOT NULL,
    stored_bytes    INTEGER NOT NULL,
    encoding        TEXT    NOT NULL CHECK (encoding IN ('raw', 'zstd')),
    created_at_ms   INTEGER NOT NULL,
    pinned          INTEGER NOT NULL DEFAULT 0
) STRICT;

-- 3. Threads, Turns, Messages, Tool Calls, and Compaction Spine (Sync Projections)
CREATE TABLE IF NOT EXISTS threads (
    thread_id           TEXT    PRIMARY KEY,
    title               TEXT    NOT NULL,
    default_tier        TEXT    NOT NULL,
    harness_kind        TEXT    NOT NULL DEFAULT 'agy_stream_json',
    external_conv_id    TEXT,
    mounted_tools_json  TEXT    NOT NULL DEFAULT '[]',
    mounted_skills_json TEXT    NOT NULL DEFAULT '[]',
    active_turn_id      TEXT,
    last_stream_seq     INTEGER NOT NULL DEFAULT 0,
    created_at_ms       INTEGER NOT NULL,
    updated_at_ms       INTEGER NOT NULL,
    archived            INTEGER NOT NULL DEFAULT 0
) STRICT;

CREATE TABLE IF NOT EXISTS turns (
    turn_id             TEXT    PRIMARY KEY,
    thread_id           TEXT    NOT NULL REFERENCES threads(thread_id),
    trace_id            TEXT    NOT NULL,
    state               TEXT    NOT NULL,
    budget_json         TEXT    NOT NULL,
    spent_json          TEXT    NOT NULL,
    revision_count      INTEGER NOT NULL DEFAULT 0,
    prefix_hash_t0      TEXT,
    prefix_hash_t1      TEXT,
    prefix_hash_t2      TEXT,
    cached_tokens       INTEGER NOT NULL DEFAULT 0,
    total_input_tokens  INTEGER NOT NULL DEFAULT 0,
    total_output_tokens INTEGER NOT NULL DEFAULT 0,
    reason              TEXT,
    started_at_ms       INTEGER NOT NULL,
    updated_at_ms       INTEGER NOT NULL
) STRICT;
CREATE INDEX IF NOT EXISTS idx_turns_thread ON turns(thread_id, started_at_ms DESC);

CREATE TABLE IF NOT EXISTS messages (
    message_id          TEXT    PRIMARY KEY,
    thread_id           TEXT    NOT NULL REFERENCES threads(thread_id),
    turn_id             TEXT    NOT NULL REFERENCES turns(turn_id),
    role                TEXT    NOT NULL CHECK (role IN ('user', 'assistant', 'system')),
    content_text        TEXT    NOT NULL,
    content_cas_hash    TEXT,
    harness_kind        TEXT,
    model               TEXT,
    stream_seq          INTEGER NOT NULL,
    created_at_ms       INTEGER NOT NULL
) STRICT;
CREATE INDEX IF NOT EXISTS idx_messages_thread ON messages(thread_id, stream_seq ASC);

CREATE TABLE IF NOT EXISTS tool_calls (
    call_id             TEXT    PRIMARY KEY,
    thread_id           TEXT    NOT NULL REFERENCES threads(thread_id),
    turn_id             TEXT    NOT NULL REFERENCES turns(turn_id),
    server              TEXT    NOT NULL,
    tool_name           TEXT    NOT NULL,
    capability_class    TEXT    NOT NULL,
    state               TEXT    NOT NULL,
    args_json           TEXT    NOT NULL DEFAULT '{}',
    output_preview      TEXT,
    output_cas_hash     TEXT,
    error_text          TEXT,
    started_at_ms       INTEGER NOT NULL,
    updated_at_ms       INTEGER NOT NULL
) STRICT;
CREATE INDEX IF NOT EXISTS idx_tool_calls_turn ON tool_calls(turn_id, started_at_ms ASC);

CREATE TABLE IF NOT EXISTS security_violations (
    violation_id        TEXT    PRIMARY KEY,
    event_id            TEXT    NOT NULL REFERENCES events(event_id),
    attempted_server    TEXT    NOT NULL,
    attempted_tool      TEXT    NOT NULL,
    rule                TEXT    NOT NULL,
    layer               TEXT    NOT NULL,
    occurred_at_ms      INTEGER NOT NULL
) STRICT;

CREATE TABLE IF NOT EXISTS compaction_nodes (
    compaction_id        TEXT    PRIMARY KEY,
    thread_id            TEXT    NOT NULL REFERENCES threads(thread_id),
    parent_compaction_id TEXT    REFERENCES compaction_nodes(compaction_id),
    span_start_seq       INTEGER NOT NULL,
    span_end_seq         INTEGER NOT NULL,
    summary_cas_hash     TEXT    NOT NULL REFERENCES cas_blobs(blake3_hex),
    created_at_ms        INTEGER NOT NULL
) STRICT;

-- 4. Dynamic Task Dependency Graph (Work Graph)
CREATE TABLE IF NOT EXISTS task_nodes (
    node_id           TEXT    PRIMARY KEY,
    turn_id           TEXT    NOT NULL REFERENCES turns(turn_id),
    parent_node_id    TEXT    REFERENCES task_nodes(node_id),
    depth             INTEGER NOT NULL CHECK (depth <= 3),
    kind_json         TEXT    NOT NULL,
    state             TEXT    NOT NULL,
    speculative       INTEGER NOT NULL DEFAULT 0,
    promoted          INTEGER NOT NULL DEFAULT 0,
    budget_lease_json TEXT    NOT NULL,
    worker_epoch      TEXT,
    worker_pgid       INTEGER,
    output_cas_hash   TEXT    REFERENCES cas_blobs(blake3_hex),
    updated_at_ms     INTEGER NOT NULL
) STRICT;
CREATE INDEX IF NOT EXISTS idx_task_nodes_turn ON task_nodes(turn_id, state);

CREATE TABLE IF NOT EXISTS task_edges (
    from_node_id    TEXT    NOT NULL REFERENCES task_nodes(node_id),
    to_node_id      TEXT    NOT NULL REFERENCES task_nodes(node_id),
    condition_json  TEXT    NOT NULL,
    satisfied       INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (from_node_id, to_node_id)
) STRICT;

-- 5. Approvals & Transactional Outbox (At-Most-Once Side Effects; Sprint 2 active, schema ready)
CREATE TABLE IF NOT EXISTS outbox_intents (
    intent_id             TEXT    PRIMARY KEY,
    idempotency_key_hex   TEXT    NOT NULL UNIQUE,
    thread_id             TEXT    REFERENCES threads(thread_id),
    turn_id               TEXT    REFERENCES turns(turn_id),
    origin_event_id       TEXT    NOT NULL REFERENCES events(event_id),
    server                TEXT    NOT NULL CHECK (lower(server) != 'admitter'),
    tool_name             TEXT    NOT NULL,
    revision              INTEGER NOT NULL DEFAULT 1,
    payload_cas_hash      TEXT    NOT NULL REFERENCES cas_blobs(blake3_hex),
    preview_card_cas_hash TEXT    NOT NULL REFERENCES cas_blobs(blake3_hex),
    high_risk             INTEGER NOT NULL DEFAULT 0,
    approval_state        TEXT    NOT NULL,
    outbox_state          TEXT    NOT NULL,
    lease_owner           TEXT,
    lease_expires_at_ms   INTEGER,
    attempts              INTEGER NOT NULL DEFAULT 0,
    remote_ref            TEXT,
    last_error            TEXT,
    expires_at_ms         INTEGER NOT NULL,
    created_at_ms         INTEGER NOT NULL,
    updated_at_ms         INTEGER NOT NULL
) STRICT;
CREATE INDEX IF NOT EXISTS idx_outbox_pending ON outbox_intents(approval_state, outbox_state, expires_at_ms);
CREATE INDEX IF NOT EXISTS idx_outbox_lease ON outbox_intents(outbox_state, lease_expires_at_ms);

CREATE TABLE IF NOT EXISTS capability_leases (
    lease_id        TEXT    PRIMARY KEY,
    server          TEXT    NOT NULL CHECK (lower(server) != 'admitter'),
    tool_pattern    TEXT    NOT NULL,
    scope_json      TEXT    NOT NULL,
    max_uses        INTEGER NOT NULL,
    used_count      INTEGER NOT NULL DEFAULT 0,
    expires_at_ms   INTEGER NOT NULL,
    revoked         INTEGER NOT NULL DEFAULT 0,
    created_at_ms   INTEGER NOT NULL
) STRICT;

-- 6. Bi-Temporal Entity-Relation Memory Graph (Sprint 3 active, schema ready)
CREATE TABLE IF NOT EXISTS mem_entities (
    entity_id       TEXT    PRIMARY KEY,
    kind            TEXT    NOT NULL,
    canonical_name  TEXT    NOT NULL,
    aliases_json    TEXT    NOT NULL DEFAULT '[]',
    merged_into_id  TEXT    REFERENCES mem_entities(entity_id),
    created_at_ms   INTEGER NOT NULL
) STRICT;
CREATE INDEX IF NOT EXISTS idx_mem_entities_name ON mem_entities(lower(canonical_name));

CREATE TABLE IF NOT EXISTS mem_claims (
    claim_id            TEXT    PRIMARY KEY,
    entity_id           TEXT    NOT NULL REFERENCES mem_entities(entity_id),
    predicate           TEXT    NOT NULL,
    content_text        TEXT    NOT NULL,
    source_kind         TEXT    NOT NULL CHECK (source_kind IN ('user_asserted', 'tool_observed', 'inferred')),
    source_event_id     TEXT    NOT NULL REFERENCES events(event_id),
    supersedes_claim_id TEXT    REFERENCES mem_claims(claim_id),
    confidence_bps      INTEGER NOT NULL CHECK (confidence_bps BETWEEN 0 AND 10000),
    salience            REAL    NOT NULL DEFAULT 1.0,
    decay_lambda        REAL    NOT NULL DEFAULT 0.008,
    pinned              INTEGER NOT NULL DEFAULT 0,
    access_count        INTEGER NOT NULL DEFAULT 0,
    last_accessed_ms    INTEGER NOT NULL,
    valid_from_ms       INTEGER NOT NULL,
    valid_to_ms         INTEGER,
    tx_from_ms          INTEGER NOT NULL,
    tx_to_ms            INTEGER,
    embedding_f32       BLOB
) STRICT;
CREATE INDEX IF NOT EXISTS idx_mem_claims_active ON mem_claims(entity_id, tx_to_ms, valid_to_ms);
CREATE INDEX IF NOT EXISTS idx_mem_claims_bitemp ON mem_claims(tx_from_ms, tx_to_ms, valid_from_ms, valid_to_ms);

CREATE VIRTUAL TABLE IF NOT EXISTS mem_claims_fts USING fts5(
    claim_id UNINDEXED,
    entity_name,
    predicate,
    content_text,
    tokenize = 'porter unicode61'
);

CREATE TABLE IF NOT EXISTS mem_edges (
    edge_id         TEXT    PRIMARY KEY,
    from_entity_id  TEXT    NOT NULL REFERENCES mem_entities(entity_id),
    relation        TEXT    NOT NULL,
    to_entity_id    TEXT    NOT NULL REFERENCES mem_entities(entity_id),
    weight          REAL    NOT NULL DEFAULT 1.0,
    source_event_id TEXT    NOT NULL REFERENCES events(event_id),
    valid_from_ms   INTEGER NOT NULL,
    valid_to_ms     INTEGER,
    tx_from_ms      INTEGER NOT NULL,
    tx_to_ms        INTEGER
) STRICT;
CREATE INDEX IF NOT EXISTS idx_mem_edges_from ON mem_edges(from_entity_id, tx_to_ms, valid_to_ms);
CREATE INDEX IF NOT EXISTS idx_mem_edges_to   ON mem_edges(to_entity_id, tx_to_ms, valid_to_ms);

CREATE TABLE IF NOT EXISTS mem_episodes (
    episode_id      TEXT    PRIMARY KEY,
    thread_id       TEXT    REFERENCES threads(thread_id),
    summary_text    TEXT    NOT NULL,
    cas_hash        TEXT    NOT NULL REFERENCES cas_blobs(blake3_hex),
    started_at_ms   INTEGER NOT NULL,
    ended_at_ms     INTEGER NOT NULL
) STRICT;

-- 7. Proactive Cadences, Sentinels, Artifacts, Push, Checkpoints
CREATE TABLE IF NOT EXISTS schedules (
    cadence_id      TEXT    PRIMARY KEY,
    name            TEXT    NOT NULL UNIQUE,
    spec_json       TEXT    NOT NULL,
    enabled         INTEGER NOT NULL DEFAULT 1,
    next_fire_at_ms INTEGER,
    last_run_at_ms  INTEGER,
    last_status     TEXT
) STRICT;
CREATE INDEX IF NOT EXISTS idx_schedules_due ON schedules(enabled, next_fire_at_ms);

CREATE TABLE IF NOT EXISTS sentinels (
    sentinel_id       TEXT    PRIMARY KEY,
    name              TEXT    NOT NULL UNIQUE,
    spec_json         TEXT    NOT NULL,
    enabled           INTEGER NOT NULL DEFAULT 1,
    watermark_json    TEXT    NOT NULL DEFAULT '{}',
    consecutive_hits  INTEGER NOT NULL DEFAULT 0,
    cooldown_until_ms INTEGER NOT NULL DEFAULT 0,
    next_poll_at_ms   INTEGER
) STRICT;
CREATE INDEX IF NOT EXISTS idx_sentinels_due ON sentinels(enabled, next_poll_at_ms);

CREATE TABLE IF NOT EXISTS artifacts (
    artifact_id     TEXT    PRIMARY KEY,
    thread_id       TEXT    REFERENCES threads(thread_id),
    turn_id         TEXT    REFERENCES turns(turn_id),
    title           TEXT    NOT NULL,
    media_type      TEXT    NOT NULL,
    cas_hash        TEXT    NOT NULL REFERENCES cas_blobs(blake3_hex),
    created_at_ms   INTEGER NOT NULL
) STRICT;

CREATE TABLE IF NOT EXISTS push_subscriptions (
    sub_id          TEXT    PRIMARY KEY,
    device_label    TEXT    NOT NULL,
    endpoint        TEXT    NOT NULL UNIQUE,
    p256dh_b64      TEXT    NOT NULL,
    auth_b64        TEXT    NOT NULL,
    created_at_ms   INTEGER NOT NULL,
    last_success_ms INTEGER
) STRICT;

CREATE TABLE IF NOT EXISTS projection_checkpoints (
    name            TEXT    PRIMARY KEY,
    last_global_seq INTEGER NOT NULL
) STRICT;
