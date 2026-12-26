pub mod cas;

pub use cas::{CasBlobMeta, CasError, CasStore};

use meridian_kernel::{
    CapabilityLeaseRecord, Kernel, KernelError, KernelState, MessageRecord, NotificationRecord,
    OutboxIntentRecord, SecurityViolationRecord, TaskEdgeRecord, TaskNodeRecord, ThreadRecord,
    ToolCallRecord, TurnRecord,
};
use meridian_types::{
    ApprovalState, BudgetEnvelope, BudgetUsage, CallId, CasHash, EdgeCondition, EventActor,
    EventEnvelope, EventId, EventPayload, HarnessKind, LeaseId, MessageId, ModelTier, NodeId,
    NodeKind, NotificationId, NotificationUrgency, OutboxIntentId, OutboxState, SecurityLayer,
    ThreadId, TimestampMs, ToolState, TraceId, TurnId, TurnState, WorkerState,
};
use rusqlite::{Connection, OpenFlags, OptionalExtension, Transaction, params};
use serde::{Deserialize, Serialize};
use smallvec::SmallVec;
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use thiserror::Error;

const INITIAL_SCHEMA_SQL: &str = include_str!("../../../migrations/0001_initial.sql");
const SPRINT2_SCHEMA_SQL: &str = include_str!("../../../migrations/0002_sprint2.sql");
const READER_POOL_SIZE: usize = 8;

#[derive(Debug, Error)]
pub enum StorageError {
    #[error("sqlite error: {0}")]
    Sqlite(#[from] rusqlite::Error),
    #[error("cas error: {0}")]
    Cas(#[from] CasError),
    #[error("json error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("kernel replay error: {0}")]
    Kernel(#[from] KernelError),
    #[error("i/o error: {0}")]
    Io(#[from] std::io::Error),
    #[error("corrupt database row: {0}")]
    CorruptRow(String),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WebAuthnCredentialRecord {
    pub credential_id: String,
    pub device_label: String,
    pub rp_id: String,
    pub public_key_sec1_b64: String,
    pub sign_count: u32,
    pub created_at_ms: TimestampMs,
    pub last_used_at_ms: Option<TimestampMs>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PushSubscriptionRecord {
    pub sub_id: String,
    pub device_label: String,
    pub endpoint: String,
    pub p256dh_b64: String,
    pub auth_b64: String,
    pub created_at_ms: TimestampMs,
    pub last_success_ms: Option<TimestampMs>,
}

/// Thread-safe Storage Engine combining:
/// - 1 single-writer SQLite WAL connection (`DbWriter`)
/// - 8-connection MVCC read-only pool (`DbReaderPool`, when file-backed)
/// - BLAKE3 filesystem CAS store (`CasStore`)
#[derive(Clone)]
pub struct Storage {
    db_path: Option<PathBuf>,
    writer: Arc<Mutex<Connection>>,
    readers: Arc<Vec<Mutex<Connection>>>,
    rr_index: Arc<AtomicUsize>,
    cas: CasStore,
}

impl Storage {
    /// Opens (or creates) a durable file-backed SQLite WAL database + CAS store under `data_dir`.
    pub fn open(data_dir: impl AsRef<Path>) -> Result<Self, StorageError> {
        let data_dir = data_dir.as_ref();
        std::fs::create_dir_all(data_dir)?;
        let db_path = data_dir.join("meridian.db");
        let cas = CasStore::open(data_dir.join("cas"))?;

        let writer = Connection::open(&db_path)?;
        configure_writer_connection(&writer)?;
        run_migrations(&writer)?;

        let mut readers = Vec::with_capacity(READER_POOL_SIZE);
        for _ in 0..READER_POOL_SIZE {
            let r = Connection::open_with_flags(
                &db_path,
                OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
            )?;
            configure_reader_connection(&r)?;
            readers.push(Mutex::new(r));
        }

        Ok(Self {
            db_path: Some(db_path),
            writer: Arc::new(Mutex::new(writer)),
            readers: Arc::new(readers),
            rr_index: Arc::new(AtomicUsize::new(0)),
            cas,
        })
    }

    /// Opens an in-memory SQLite database backed by a temp/provided CAS dir (ideal for fast DST).
    pub fn open_in_memory(cas_dir: impl AsRef<Path>) -> Result<Self, StorageError> {
        let cas = CasStore::open(cas_dir)?;
        let writer = Connection::open_in_memory()?;
        writer.execute_batch(
            "PRAGMA foreign_keys = ON;
             PRAGMA temp_store = MEMORY;
             PRAGMA busy_timeout = 5000;",
        )?;
        run_migrations(&writer)?;

        Ok(Self {
            db_path: None,
            writer: Arc::new(Mutex::new(writer)),
            readers: Arc::new(Vec::new()),
            rr_index: Arc::new(AtomicUsize::new(0)),
            cas,
        })
    }

    pub fn db_path(&self) -> Option<&Path> {
        self.db_path.as_deref()
    }

    pub fn cas(&self) -> &CasStore {
        &self.cas
    }

    fn with_reader<T>(
        &self,
        f: impl FnOnce(&Connection) -> Result<T, StorageError>,
    ) -> Result<T, StorageError> {
        if self.readers.is_empty() {
            let guard = self.writer.lock().expect("writer mutex poisoned");
            f(&guard)
        } else {
            let idx = self.rr_index.fetch_add(1, Ordering::Relaxed) % self.readers.len();
            let guard = self.readers[idx].lock().expect("reader mutex poisoned");
            f(&guard)
        }
    }

    /// Stores a blob in the filesystem BLAKE3 CAS and indexes metadata in `cas_blobs`.
    pub fn put_cas_blob(
        &self,
        media_type: &str,
        data: &[u8],
        now_ms: TimestampMs,
    ) -> Result<CasBlobMeta, StorageError> {
        let meta = self.cas.put(media_type, data, now_ms)?;
        let conn = self.writer.lock().expect("writer mutex poisoned");
        conn.execute(
            "INSERT OR IGNORE INTO cas_blobs
             (blake3_hex, media_type, raw_bytes, stored_bytes, encoding, created_at_ms, pinned)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, 0)",
            params![
                meta.hash.to_hex(),
                meta.media_type,
                meta.raw_bytes as i64,
                meta.stored_bytes as i64,
                meta.encoding,
                meta.created_at_ms,
            ],
        )?;
        Ok(meta)
    }

    pub fn get_cas_blob(&self, hash: &CasHash) -> Result<(Vec<u8>, Option<String>), StorageError> {
        let bytes = self.cas.get(hash)?;
        let media_type = self.with_reader(|conn| {
            let mt: Option<String> = conn
                .query_row(
                    "SELECT media_type FROM cas_blobs WHERE blake3_hex = ?1",
                    params![hash.to_hex()],
                    |row| row.get(0),
                )
                .optional()?;
            Ok(mt)
        })?;
        Ok((bytes, media_type))
    }

    /// Atomically appends events, causal DAG edges, and synchronous transactional projections
    /// inside a single `BEGIN IMMEDIATE ... COMMIT` transaction.
    pub fn commit_events(&self, events: &[EventEnvelope]) -> Result<(), StorageError> {
        if events.is_empty() {
            return Ok(());
        }
        let mut conn = self.writer.lock().expect("writer mutex poisoned");
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        for ev in events {
            insert_event_tx(&tx, ev)?;
            apply_projection_tx(&tx, ev)?;
        }
        tx.commit()?;
        Ok(())
    }

    pub fn load_all_events(&self) -> Result<Vec<EventEnvelope>, StorageError> {
        self.events_after(0, None)
    }

    pub fn events_after(
        &self,
        after_global_seq: u64,
        thread_id: Option<ThreadId>,
    ) -> Result<Vec<EventEnvelope>, StorageError> {
        self.with_reader(|conn| {
            let mut out = Vec::new();
            let sql = if thread_id.is_some() {
                "SELECT global_seq, event_id, thread_id, stream_seq, trace_id, occurred_at_ms, actor_json, payload_json
                 FROM events
                 WHERE global_seq > ?1 AND (thread_id = ?2 OR thread_id IS NULL)
                 ORDER BY global_seq ASC"
            } else {
                "SELECT global_seq, event_id, thread_id, stream_seq, trace_id, occurred_at_ms, actor_json, payload_json
                 FROM events
                 WHERE global_seq > ?1
                 ORDER BY global_seq ASC"
            };
            let mut stmt = conn.prepare(sql)?;
            let mut parents_stmt = conn.prepare(
                "SELECT parent_event_id FROM event_causal_edges WHERE child_event_id = ?1 ORDER BY parent_event_id ASC",
            )?;

            let map_row = |row: &rusqlite::Row<'_>| -> rusqlite::Result<(u64, String, Option<String>, Option<i64>, String, i64, String, String)> {
                Ok((
                    row.get::<_, i64>(0)? as u64,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                    row.get(5)?,
                    row.get(6)?,
                    row.get(7)?,
                ))
            };

            let rows: Vec<_> = if let Some(tid) = thread_id {
                stmt.query_map(params![after_global_seq as i64, tid.to_string()], map_row)?
                    .collect::<Result<Vec<_>, _>>()?
            } else {
                stmt.query_map(params![after_global_seq as i64], map_row)?
                    .collect::<Result<Vec<_>, _>>()?
            };

            for (
                global_seq,
                event_id_s,
                thread_id_s,
                stream_seq,
                trace_id_s,
                occurred_at_ms,
                actor_json,
                payload_json,
            ) in rows
            {
                let event_id = EventId::from_str(&event_id_s)
                    .map_err(|e| StorageError::CorruptRow(format!("event_id: {e}")))?;
                let thread_id = match thread_id_s {
                    Some(s) => Some(
                        ThreadId::from_str(&s)
                            .map_err(|e| StorageError::CorruptRow(format!("thread_id: {e}")))?,
                    ),
                    None => None,
                };
                let trace_id = TraceId::from_str(&trace_id_s)
                    .map_err(|e| StorageError::CorruptRow(format!("trace_id: {e}")))?;
                let actor: EventActor = serde_json::from_str(&actor_json)?;
                let payload: EventPayload = serde_json::from_str(&payload_json)?;

                let parent_ids = parents_stmt
                    .query_map(params![event_id_s], |r| r.get::<_, String>(0))?
                    .collect::<Result<Vec<_>, _>>()?;
                let mut causal_parents = SmallVec::new();
                for p in parent_ids {
                    causal_parents.push(
                        EventId::from_str(&p)
                            .map_err(|e| StorageError::CorruptRow(format!("parent_event_id: {e}")))?,
                    );
                }

                out.push(EventEnvelope {
                    global_seq,
                    event_id,
                    thread_id,
                    stream_seq: stream_seq.map(|v| v as u64),
                    trace_id,
                    causal_parents,
                    occurred_at_ms,
                    actor,
                    payload,
                });
            }
            Ok(out)
        })
    }

    pub fn hydrate_kernel(&self, state: &mut KernelState) -> Result<usize, StorageError> {
        let events = self.load_all_events()?;
        for ev in &events {
            Kernel::apply_event(state, ev)?;
        }
        Ok(events.len())
    }

    /// Drops every synchronous projection table and rebuilds them purely by replaying `events`.
    pub fn rebuild_projections(&self) -> Result<usize, StorageError> {
        let events = self.load_all_events()?;
        let mut conn = self.writer.lock().expect("writer mutex poisoned");
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        tx.execute_batch(
            "DELETE FROM notifications_log;
             DELETE FROM capability_leases;
             DELETE FROM outbox_intents;
             DELETE FROM task_edges;
             DELETE FROM task_nodes;
             DELETE FROM security_violations;
             DELETE FROM tool_calls;
             DELETE FROM messages;
             DELETE FROM turns;
             DELETE FROM threads;",
        )?;
        for ev in &events {
            apply_projection_tx(&tx, ev)?;
        }
        tx.commit()?;
        Ok(events.len())
    }

    /// Computes a deterministic BLAKE3 digest over all SQLite synchronous projection tables.
    pub fn compute_projection_hash(&self) -> Result<CasHash, StorageError> {
        let threads = self.list_threads(true)?;
        let mut all_turns = Vec::new();
        let mut all_messages = Vec::new();
        let mut all_tool_calls = Vec::new();
        for th in &threads {
            all_turns.extend(self.list_turns(th.thread_id)?);
            all_messages.extend(self.list_messages(th.thread_id)?);
            all_tool_calls.extend(self.list_tool_calls_for_thread(th.thread_id)?);
        }
        let violations = self.list_security_violations()?;
        let outbox_intents = self.list_outbox_intents(None)?;
        let capability_leases = self.list_capability_leases()?;
        let task_nodes = self.list_task_nodes(None)?;
        let task_edges = self.list_task_edges(None)?;
        let notifications = self.list_notifications(10_000)?;

        #[derive(Serialize)]
        struct DbProjectionSnapshot {
            threads: Vec<ThreadRecord>,
            turns: Vec<TurnRecord>,
            messages: Vec<MessageRecord>,
            tool_calls: Vec<ToolCallRecord>,
            outbox_intents: Vec<OutboxIntentRecord>,
            capability_leases: Vec<CapabilityLeaseRecord>,
            task_nodes: Vec<TaskNodeRecord>,
            task_edges: Vec<TaskEdgeRecord>,
            notifications: Vec<NotificationRecord>,
            violations: Vec<SecurityViolationRecord>,
        }
        let snap = DbProjectionSnapshot {
            threads,
            turns: all_turns,
            messages: all_messages,
            tool_calls: all_tool_calls,
            outbox_intents,
            capability_leases,
            task_nodes,
            task_edges,
            notifications,
            violations,
        };
        let bytes = serde_json::to_vec(&snap)?;
        Ok(CasHash::from_bytes(&bytes))
    }

    pub fn list_threads(&self, include_archived: bool) -> Result<Vec<ThreadRecord>, StorageError> {
        self.with_reader(|conn| {
            let sql = if include_archived {
                "SELECT thread_id, title, default_tier, harness_kind, external_conv_id, mounted_tools_json,
                        active_turn_id, last_stream_seq, created_at_ms, updated_at_ms, archived
                 FROM threads ORDER BY thread_id ASC"
            } else {
                "SELECT thread_id, title, default_tier, harness_kind, external_conv_id, mounted_tools_json,
                        active_turn_id, last_stream_seq, created_at_ms, updated_at_ms, archived
                 FROM threads WHERE archived = 0 ORDER BY updated_at_ms DESC, thread_id DESC"
            };
            let mut stmt = conn.prepare(sql)?;
            let rows = stmt
                .query_map([], |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, String>(2)?,
                        row.get::<_, String>(3)?,
                        row.get::<_, Option<String>>(4)?,
                        row.get::<_, String>(5)?,
                        row.get::<_, Option<String>>(6)?,
                        row.get::<_, i64>(7)?,
                        row.get::<_, i64>(8)?,
                        row.get::<_, i64>(9)?,
                        row.get::<_, i64>(10)?,
                    ))
                })?
                .collect::<Result<Vec<_>, _>>()?;

            let mut out = Vec::with_capacity(rows.len());
            for (
                tid_s,
                title,
                tier_s,
                harness_s,
                ext_conv,
                mounted_json,
                active_turn_s,
                last_stream_seq,
                created_at_ms,
                updated_at_ms,
                archived,
            ) in rows
            {
                let thread_id = ThreadId::from_str(&tid_s)
                    .map_err(|e| StorageError::CorruptRow(format!("thread_id: {e}")))?;
                let default_tier: ModelTier = serde_json::from_str(&format!("\"{tier_s}\""))?;
                let harness_kind: HarnessKind = serde_json::from_str(&format!("\"{harness_s}\""))?;
                let mounted_tools: Vec<String> = serde_json::from_str(&mounted_json)?;
                let active_turn_id = match active_turn_s {
                    Some(s) => Some(
                        TurnId::from_str(&s)
                            .map_err(|e| StorageError::CorruptRow(format!("active_turn_id: {e}")))?,
                    ),
                    None => None,
                };
                out.push(ThreadRecord {
                    thread_id,
                    title,
                    default_tier,
                    harness_kind,
                    external_conversation_id: ext_conv,
                    mounted_tools,
                    active_turn_id,
                    last_stream_seq: last_stream_seq as u64,
                    last_event_id: None,
                    created_at_ms,
                    updated_at_ms,
                    archived: archived != 0,
                });
            }
            Ok(out)
        })
    }

    pub fn list_turns(&self, thread_id: ThreadId) -> Result<Vec<TurnRecord>, StorageError> {
        self.with_reader(|conn| {
            let mut stmt = conn.prepare(
                "SELECT turn_id, thread_id, trace_id, state, budget_json, spent_json, revision_count,
                        prefix_hash_t0, prefix_hash_t1, prefix_hash_t2, reason, started_at_ms, updated_at_ms
                 FROM turns WHERE thread_id = ?1 ORDER BY started_at_ms ASC, turn_id ASC",
            )?;
            let rows = stmt
                .query_map(params![thread_id.to_string()], |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, String>(2)?,
                        row.get::<_, String>(3)?,
                        row.get::<_, String>(4)?,
                        row.get::<_, String>(5)?,
                        row.get::<_, i64>(6)?,
                        row.get::<_, Option<String>>(7)?,
                        row.get::<_, Option<String>>(8)?,
                        row.get::<_, Option<String>>(9)?,
                        row.get::<_, Option<String>>(10)?,
                        row.get::<_, i64>(11)?,
                        row.get::<_, i64>(12)?,
                    ))
                })?
                .collect::<Result<Vec<_>, _>>()?;

            let mut out = Vec::with_capacity(rows.len());
            for (
                turn_s,
                tid_s,
                trace_s,
                state_s,
                budget_json,
                spent_json,
                revision_count,
                h0,
                h1,
                h2,
                reason,
                started_at_ms,
                updated_at_ms,
            ) in rows
            {
                let turn_id = TurnId::from_str(&turn_s)
                    .map_err(|e| StorageError::CorruptRow(format!("turn_id: {e}")))?;
                let tid = ThreadId::from_str(&tid_s)
                    .map_err(|e| StorageError::CorruptRow(format!("thread_id: {e}")))?;
                let trace_id = TraceId::from_str(&trace_s)
                    .map_err(|e| StorageError::CorruptRow(format!("trace_id: {e}")))?;
                let state: TurnState = serde_json::from_str(&format!("\"{state_s}\""))?;
                let budget: BudgetEnvelope = serde_json::from_str(&budget_json)?;
                let usage: BudgetUsage = serde_json::from_str(&spent_json)?;
                out.push(TurnRecord {
                    turn_id,
                    thread_id: tid,
                    trace_id,
                    state,
                    budget,
                    usage,
                    revision_count: revision_count.max(0) as u8,
                    prefix_hash_t0: parse_opt_hash(h0)?,
                    prefix_hash_t1: parse_opt_hash(h1)?,
                    prefix_hash_t2: parse_opt_hash(h2)?,
                    user_prompt: String::new(),
                    steering_directives: Vec::new(),
                    last_event_id: None,
                    reason,
                    started_at_ms,
                    updated_at_ms,
                });
            }
            Ok(out)
        })
    }

    pub fn list_messages(&self, thread_id: ThreadId) -> Result<Vec<MessageRecord>, StorageError> {
        self.with_reader(|conn| {
            let mut stmt = conn.prepare(
                "SELECT message_id, thread_id, turn_id, role, content_text, content_cas_hash,
                        harness_kind, model, stream_seq, created_at_ms
                 FROM messages WHERE thread_id = ?1 ORDER BY stream_seq ASC, message_id ASC",
            )?;
            let rows = stmt
                .query_map(params![thread_id.to_string()], |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, String>(2)?,
                        row.get::<_, String>(3)?,
                        row.get::<_, String>(4)?,
                        row.get::<_, Option<String>>(5)?,
                        row.get::<_, Option<String>>(6)?,
                        row.get::<_, Option<String>>(7)?,
                        row.get::<_, i64>(8)?,
                        row.get::<_, i64>(9)?,
                    ))
                })?
                .collect::<Result<Vec<_>, _>>()?;

            let mut out = Vec::with_capacity(rows.len());
            for (
                msg_s,
                tid_s,
                turn_s,
                role,
                content_text,
                cas_s,
                harness_s,
                model,
                stream_seq,
                created_at_ms,
            ) in rows
            {
                let harness_kind = match harness_s {
                    Some(h) => Some(serde_json::from_str::<HarnessKind>(&format!("\"{h}\""))?),
                    None => None,
                };
                out.push(MessageRecord {
                    message_id: MessageId::from_str(&msg_s)
                        .map_err(|e| StorageError::CorruptRow(format!("message_id: {e}")))?,
                    thread_id: ThreadId::from_str(&tid_s)
                        .map_err(|e| StorageError::CorruptRow(format!("thread_id: {e}")))?,
                    turn_id: TurnId::from_str(&turn_s)
                        .map_err(|e| StorageError::CorruptRow(format!("turn_id: {e}")))?,
                    role,
                    content_text,
                    content_cas_hash: parse_opt_hash(cas_s)?,
                    harness_kind,
                    model,
                    stream_seq: stream_seq as u64,
                    created_at_ms,
                });
            }
            Ok(out)
        })
    }

    pub fn list_tool_calls_for_thread(
        &self,
        thread_id: ThreadId,
    ) -> Result<Vec<ToolCallRecord>, StorageError> {
        self.with_reader(|conn| {
            let mut stmt = conn.prepare(
                "SELECT call_id, thread_id, turn_id, server, tool_name, capability_class, state,
                        args_json, output_preview, output_cas_hash, error_text, started_at_ms, updated_at_ms
                 FROM tool_calls WHERE thread_id = ?1 ORDER BY started_at_ms ASC, call_id ASC",
            )?;
            let rows = stmt
                .query_map(params![thread_id.to_string()], |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, String>(2)?,
                        row.get::<_, String>(3)?,
                        row.get::<_, String>(4)?,
                        row.get::<_, String>(5)?,
                        row.get::<_, String>(6)?,
                        row.get::<_, String>(7)?,
                        row.get::<_, Option<String>>(8)?,
                        row.get::<_, Option<String>>(9)?,
                        row.get::<_, Option<String>>(10)?,
                        row.get::<_, i64>(11)?,
                        row.get::<_, i64>(12)?,
                    ))
                })?
                .collect::<Result<Vec<_>, _>>()?;

            let mut out = Vec::with_capacity(rows.len());
            for (
                call_s,
                tid_s,
                turn_s,
                server,
                tool_name,
                cap_s,
                state_s,
                args_json,
                output_preview,
                output_cas_s,
                error_text,
                started_at_ms,
                updated_at_ms,
            ) in rows
            {
                out.push(ToolCallRecord {
                    call_id: CallId::from_str(&call_s)
                        .map_err(|e| StorageError::CorruptRow(format!("call_id: {e}")))?,
                    thread_id: ThreadId::from_str(&tid_s)
                        .map_err(|e| StorageError::CorruptRow(format!("thread_id: {e}")))?,
                    turn_id: TurnId::from_str(&turn_s)
                        .map_err(|e| StorageError::CorruptRow(format!("turn_id: {e}")))?,
                    server,
                    tool_name,
                    capability_class: serde_json::from_str(&format!("\"{cap_s}\""))?,
                    state: serde_json::from_str(&format!("\"{state_s}\""))?,
                    args_json,
                    output_preview,
                    output_cas_hash: parse_opt_hash(output_cas_s)?,
                    error_text,
                    attempts: 0,
                    started_at_ms,
                    updated_at_ms,
                });
            }
            Ok(out)
        })
    }

    pub fn list_outbox_intents(
        &self,
        approval_filter: Option<ApprovalState>,
    ) -> Result<Vec<OutboxIntentRecord>, StorageError> {
        self.with_reader(|conn| {
            let sql = if approval_filter.is_some() {
                "SELECT intent_id, idempotency_key_hex, thread_id, turn_id, call_id, origin_event_id,
                        server, tool_name, revision, payload_cas_hash, payload_json, preview_card_cas_hash,
                        preview_json, high_risk, approval_state, outbox_state, stepup_verified,
                        lease_owner, lease_expires_at_ms, retry_after_ms, attempts, remote_ref,
                        last_error, expires_at_ms, created_at_ms, updated_at_ms
                 FROM outbox_intents WHERE approval_state = ?1
                 ORDER BY created_at_ms DESC, intent_id DESC"
            } else {
                "SELECT intent_id, idempotency_key_hex, thread_id, turn_id, call_id, origin_event_id,
                        server, tool_name, revision, payload_cas_hash, payload_json, preview_card_cas_hash,
                        preview_json, high_risk, approval_state, outbox_state, stepup_verified,
                        lease_owner, lease_expires_at_ms, retry_after_ms, attempts, remote_ref,
                        last_error, expires_at_ms, created_at_ms, updated_at_ms
                 FROM outbox_intents
                 ORDER BY created_at_ms ASC, intent_id ASC"
            };
            let mut stmt = conn.prepare(sql)?;
            let rows = if let Some(filter) = approval_filter {
                stmt.query_map(params![filter.as_str()], map_outbox_row)?
                    .collect::<Result<Vec<_>, _>>()?
            } else {
                stmt.query_map([], map_outbox_row)?
                    .collect::<Result<Vec<_>, _>>()?
            };
            let mut out = Vec::with_capacity(rows.len());
            for row in rows {
                out.push(decode_outbox_row(row)?);
            }
            Ok(out)
        })
    }

    pub fn get_outbox_intent(
        &self,
        intent_id: OutboxIntentId,
    ) -> Result<Option<OutboxIntentRecord>, StorageError> {
        self.with_reader(|conn| {
            let row = conn
                .query_row(
                    "SELECT intent_id, idempotency_key_hex, thread_id, turn_id, call_id, origin_event_id,
                            server, tool_name, revision, payload_cas_hash, payload_json, preview_card_cas_hash,
                            preview_json, high_risk, approval_state, outbox_state, stepup_verified,
                            lease_owner, lease_expires_at_ms, retry_after_ms, attempts, remote_ref,
                            last_error, expires_at_ms, created_at_ms, updated_at_ms
                     FROM outbox_intents WHERE intent_id = ?1",
                    params![intent_id.to_string()],
                    map_outbox_row,
                )
                .optional()?;
            match row {
                Some(r) => Ok(Some(decode_outbox_row(r)?)),
                None => Ok(None),
            }
        })
    }

    pub fn list_capability_leases(&self) -> Result<Vec<CapabilityLeaseRecord>, StorageError> {
        self.with_reader(|conn| {
            let mut stmt = conn.prepare(
                "SELECT lease_id, server, tool_pattern, scope_json, max_uses, used_count,
                        expires_at_ms, revoked, created_at_ms
                 FROM capability_leases ORDER BY created_at_ms ASC, lease_id ASC",
            )?;
            let rows = stmt
                .query_map([], |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, String>(2)?,
                        row.get::<_, String>(3)?,
                        row.get::<_, i64>(4)?,
                        row.get::<_, i64>(5)?,
                        row.get::<_, i64>(6)?,
                        row.get::<_, i64>(7)?,
                        row.get::<_, i64>(8)?,
                    ))
                })?
                .collect::<Result<Vec<_>, _>>()?;
            let mut out = Vec::with_capacity(rows.len());
            for (id_s, server, tool_pattern, scope_json, max_uses, used_count, exp, rev, created) in
                rows
            {
                out.push(CapabilityLeaseRecord {
                    lease_id: LeaseId::from_str(&id_s)
                        .map_err(|e| StorageError::CorruptRow(format!("lease_id: {e}")))?,
                    server,
                    tool_pattern,
                    scope_json,
                    max_uses: max_uses.max(0) as u32,
                    used_count: used_count.max(0) as u32,
                    expires_at_ms: exp,
                    revoked: rev != 0,
                    created_at_ms: created,
                });
            }
            Ok(out)
        })
    }

    pub fn list_task_nodes(
        &self,
        turn_id: Option<TurnId>,
    ) -> Result<Vec<TaskNodeRecord>, StorageError> {
        self.with_reader(|conn| {
            let sql = if turn_id.is_some() {
                "SELECT node_id, turn_id, parent_node_id, depth, priority, group_id, kind_json,
                        state, speculative, promoted, require_verification, revision_count,
                        budget_lease_json, budget_spent_json, worker_epoch, worker_pgid,
                        output_cas_hash, output_preview, error_text, steering_json, updated_at_ms
                 FROM task_nodes WHERE turn_id = ?1 ORDER BY depth ASC, node_id ASC"
            } else {
                "SELECT node_id, turn_id, parent_node_id, depth, priority, group_id, kind_json,
                        state, speculative, promoted, require_verification, revision_count,
                        budget_lease_json, budget_spent_json, worker_epoch, worker_pgid,
                        output_cas_hash, output_preview, error_text, steering_json, updated_at_ms
                 FROM task_nodes ORDER BY node_id ASC"
            };
            let mut stmt = conn.prepare(sql)?;
            let map_fn = |row: &rusqlite::Row<'_>| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, Option<String>>(2)?,
                    row.get::<_, i64>(3)?,
                    row.get::<_, i64>(4)?,
                    row.get::<_, Option<String>>(5)?,
                    row.get::<_, String>(6)?,
                    row.get::<_, String>(7)?,
                    row.get::<_, i64>(8)?,
                    row.get::<_, i64>(9)?,
                    row.get::<_, i64>(10)?,
                    row.get::<_, i64>(11)?,
                    row.get::<_, String>(12)?,
                    row.get::<_, String>(13)?,
                    row.get::<_, Option<String>>(14)?,
                    row.get::<_, Option<i64>>(15)?,
                    row.get::<_, Option<String>>(16)?,
                    row.get::<_, Option<String>>(17)?,
                    row.get::<_, Option<String>>(18)?,
                    row.get::<_, String>(19)?,
                    row.get::<_, i64>(20)?,
                ))
            };
            let rows = if let Some(tid) = turn_id {
                stmt.query_map(params![tid.to_string()], map_fn)?
                    .collect::<Result<Vec<_>, _>>()?
            } else {
                stmt.query_map([], map_fn)?
                    .collect::<Result<Vec<_>, _>>()?
            };
            let mut out = Vec::with_capacity(rows.len());
            for (
                nid_s,
                tid_s,
                pid_s,
                depth,
                priority,
                group_id,
                kind_json,
                state_s,
                spec,
                prom,
                req_ver,
                rev_cnt,
                lease_json,
                spent_json,
                epoch,
                pgid,
                out_cas,
                out_prev,
                err_txt,
                steer_json,
                updated_at_ms,
            ) in rows
            {
                let state: WorkerState = serde_json::from_str(&format!("\"{state_s}\""))?;
                let node_kind: NodeKind = serde_json::from_str(&kind_json)?;
                let budget_lease: BudgetEnvelope = serde_json::from_str(&lease_json)?;
                let budget_spent: BudgetUsage = if spent_json.trim() == "{}" {
                    BudgetUsage::default()
                } else {
                    serde_json::from_str(&spent_json).unwrap_or_default()
                };
                let steering_directives: Vec<String> =
                    serde_json::from_str(&steer_json).unwrap_or_default();
                let parent_node_id = match pid_s {
                    Some(s) => Some(
                        NodeId::from_str(&s)
                            .map_err(|e| StorageError::CorruptRow(format!("parent_node_id: {e}")))?,
                    ),
                    None => None,
                };
                out.push(TaskNodeRecord {
                    node_id: NodeId::from_str(&nid_s)
                        .map_err(|e| StorageError::CorruptRow(format!("node_id: {e}")))?,
                    turn_id: TurnId::from_str(&tid_s)
                        .map_err(|e| StorageError::CorruptRow(format!("turn_id: {e}")))?,
                    parent_node_id,
                    depth: depth.max(0) as u8,
                    priority: priority.clamp(0, 255) as u8,
                    group_id,
                    node_kind,
                    state,
                    outcome_state: None,
                    speculative: spec != 0,
                    promoted: prom != 0,
                    require_verification: req_ver != 0,
                    revision_count: rev_cnt.max(0) as u8,
                    budget_lease,
                    budget_spent,
                    lease_carved: false,
                    worker_epoch: epoch,
                    worker_pgid: pgid,
                    output_cas_hash: parse_opt_hash(out_cas)?,
                    output_preview: out_prev,
                    error_text: err_txt,
                    steering_directives,
                    updated_at_ms,
                });
            }
            Ok(out)
        })
    }

    pub fn list_task_edges(
        &self,
        turn_id: Option<TurnId>,
    ) -> Result<Vec<TaskEdgeRecord>, StorageError> {
        self.with_reader(|conn| {
            let sql = if turn_id.is_some() {
                "SELECT e.from_node_id, e.to_node_id, e.condition_json, e.satisfied, n.turn_id
                 FROM task_edges e
                 JOIN task_nodes n ON n.node_id = e.from_node_id
                 WHERE n.turn_id = ?1
                 ORDER BY e.from_node_id ASC, e.to_node_id ASC"
            } else {
                "SELECT e.from_node_id, e.to_node_id, e.condition_json, e.satisfied, n.turn_id
                 FROM task_edges e
                 JOIN task_nodes n ON n.node_id = e.from_node_id
                 ORDER BY e.from_node_id ASC, e.to_node_id ASC"
            };
            let mut stmt = conn.prepare(sql)?;
            let map_fn = |row: &rusqlite::Row<'_>| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, i64>(3)?,
                    row.get::<_, String>(4)?,
                ))
            };
            let rows = if let Some(tid) = turn_id {
                stmt.query_map(params![tid.to_string()], map_fn)?
                    .collect::<Result<Vec<_>, _>>()?
            } else {
                stmt.query_map([], map_fn)?
                    .collect::<Result<Vec<_>, _>>()?
            };
            let mut out = Vec::with_capacity(rows.len());
            for (from_s, to_s, cond_json, sat, tid_s) in rows {
                let condition: EdgeCondition = serde_json::from_str(&cond_json)?;
                out.push(TaskEdgeRecord {
                    turn_id: TurnId::from_str(&tid_s)
                        .map_err(|e| StorageError::CorruptRow(format!("turn_id: {e}")))?,
                    from_node_id: NodeId::from_str(&from_s)
                        .map_err(|e| StorageError::CorruptRow(format!("from_node_id: {e}")))?,
                    to_node_id: NodeId::from_str(&to_s)
                        .map_err(|e| StorageError::CorruptRow(format!("to_node_id: {e}")))?,
                    condition,
                    satisfied: sat != 0,
                });
            }
            Ok(out)
        })
    }

    pub fn list_notifications(&self, limit: usize) -> Result<Vec<NotificationRecord>, StorageError> {
        self.with_reader(|conn| {
            let mut stmt = conn.prepare(
                "SELECT notification_id, urgency, channel, title, body, route, dedup_key, status, created_at_ms
                 FROM notifications_log
                 ORDER BY created_at_ms ASC, notification_id ASC
                 LIMIT ?1",
            )?;
            let rows = stmt
                .query_map(params![limit as i64], |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, String>(2)?,
                        row.get::<_, String>(3)?,
                        row.get::<_, String>(4)?,
                        row.get::<_, Option<String>>(5)?,
                        row.get::<_, String>(6)?,
                        row.get::<_, String>(7)?,
                        row.get::<_, i64>(8)?,
                    ))
                })?
                .collect::<Result<Vec<_>, _>>()?;
            let mut out = Vec::with_capacity(rows.len());
            for (id_s, urg_s, ch, title, body, route, dedup_key, status, created_at_ms) in rows {
                let urgency: NotificationUrgency = serde_json::from_str(&format!("\"{urg_s}\""))?;
                out.push(NotificationRecord {
                    notification_id: NotificationId::from_str(&id_s)
                        .map_err(|e| StorageError::CorruptRow(format!("notification_id: {e}")))?,
                    urgency,
                    channel: ch,
                    title,
                    body,
                    route,
                    dedup_key,
                    status,
                    created_at_ms,
                });
            }
            Ok(out)
        })
    }

    pub fn list_security_violations(&self) -> Result<Vec<SecurityViolationRecord>, StorageError> {
        self.with_reader(|conn| {
            let mut stmt = conn.prepare(
                "SELECT event_id, attempted_server, attempted_tool, rule, layer, occurred_at_ms
                 FROM security_violations ORDER BY occurred_at_ms ASC, violation_id ASC",
            )?;
            let rows = stmt
                .query_map([], |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, String>(2)?,
                        row.get::<_, String>(3)?,
                        row.get::<_, String>(4)?,
                        row.get::<_, i64>(5)?,
                    ))
                })?
                .collect::<Result<Vec<_>, _>>()?;

            let mut out = Vec::with_capacity(rows.len());
            for (eid_s, server, tool, rule, layer_s, occurred_at_ms) in rows {
                let layer: SecurityLayer = serde_json::from_str(&format!("\"{layer_s}\""))?;
                out.push(SecurityViolationRecord {
                    event_id: EventId::from_str(&eid_s)
                        .map_err(|e| StorageError::CorruptRow(format!("event_id: {e}")))?,
                    attempted_server: server,
                    attempted_tool: tool,
                    rule,
                    layer,
                    occurred_at_ms,
                });
            }
            Ok(out)
        })
    }

    // =========================================================================
    // WebAuthn Credentials & Push Subscriptions Persistence
    // =========================================================================

    pub fn insert_webauthn_credential(
        &self,
        cred: &WebAuthnCredentialRecord,
    ) -> Result<(), StorageError> {
        let conn = self.writer.lock().expect("writer mutex poisoned");
        conn.execute(
            "INSERT OR REPLACE INTO webauthn_credentials
             (credential_id, device_label, rp_id, public_key_sec1_b64, sign_count, created_at_ms, last_used_at_ms)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
            params![
                cred.credential_id,
                cred.device_label,
                cred.rp_id,
                cred.public_key_sec1_b64,
                cred.sign_count as i64,
                cred.created_at_ms,
                cred.last_used_at_ms,
            ],
        )?;
        Ok(())
    }

    pub fn list_webauthn_credentials(&self) -> Result<Vec<WebAuthnCredentialRecord>, StorageError> {
        self.with_reader(|conn| {
            let mut stmt = conn.prepare(
                "SELECT credential_id, device_label, rp_id, public_key_sec1_b64, sign_count, created_at_ms, last_used_at_ms
                 FROM webauthn_credentials ORDER BY created_at_ms DESC",
            )?;
            let rows = stmt
                .query_map([], |row| {
                    Ok(WebAuthnCredentialRecord {
                        credential_id: row.get(0)?,
                        device_label: row.get(1)?,
                        rp_id: row.get(2)?,
                        public_key_sec1_b64: row.get(3)?,
                        sign_count: row.get::<_, i64>(4)?.max(0) as u32,
                        created_at_ms: row.get(5)?,
                        last_used_at_ms: row.get(6)?,
                    })
                })?
                .collect::<Result<Vec<_>, _>>()?;
            Ok(rows)
        })
    }

    pub fn get_webauthn_credential(
        &self,
        credential_id: &str,
    ) -> Result<Option<WebAuthnCredentialRecord>, StorageError> {
        self.with_reader(|conn| {
            let row = conn
                .query_row(
                    "SELECT credential_id, device_label, rp_id, public_key_sec1_b64, sign_count, created_at_ms, last_used_at_ms
                     FROM webauthn_credentials WHERE credential_id = ?1",
                    params![credential_id],
                    |row| {
                        Ok(WebAuthnCredentialRecord {
                            credential_id: row.get(0)?,
                            device_label: row.get(1)?,
                            rp_id: row.get(2)?,
                            public_key_sec1_b64: row.get(3)?,
                            sign_count: row.get::<_, i64>(4)?.max(0) as u32,
                            created_at_ms: row.get(5)?,
                            last_used_at_ms: row.get(6)?,
                        })
                    },
                )
                .optional()?;
            Ok(row)
        })
    }

    pub fn update_webauthn_sign_count(
        &self,
        credential_id: &str,
        sign_count: u32,
        now_ms: TimestampMs,
    ) -> Result<(), StorageError> {
        let conn = self.writer.lock().expect("writer mutex poisoned");
        conn.execute(
            "UPDATE webauthn_credentials SET sign_count = ?1, last_used_at_ms = ?2 WHERE credential_id = ?3",
            params![sign_count as i64, now_ms, credential_id],
        )?;
        Ok(())
    }

    pub fn delete_webauthn_credential(&self, credential_id: &str) -> Result<bool, StorageError> {
        let conn = self.writer.lock().expect("writer mutex poisoned");
        let n = conn.execute(
            "DELETE FROM webauthn_credentials WHERE credential_id = ?1",
            params![credential_id],
        )?;
        Ok(n > 0)
    }

    pub fn upsert_push_subscription(
        &self,
        sub: &PushSubscriptionRecord,
    ) -> Result<(), StorageError> {
        let conn = self.writer.lock().expect("writer mutex poisoned");
        conn.execute(
            "INSERT INTO push_subscriptions
             (sub_id, device_label, endpoint, p256dh_b64, auth_b64, created_at_ms, last_success_ms)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
             ON CONFLICT(endpoint) DO UPDATE SET
               device_label = excluded.device_label,
               p256dh_b64 = excluded.p256dh_b64,
               auth_b64 = excluded.auth_b64",
            params![
                sub.sub_id,
                sub.device_label,
                sub.endpoint,
                sub.p256dh_b64,
                sub.auth_b64,
                sub.created_at_ms,
                sub.last_success_ms,
            ],
        )?;
        Ok(())
    }

    pub fn list_push_subscriptions(&self) -> Result<Vec<PushSubscriptionRecord>, StorageError> {
        self.with_reader(|conn| {
            let mut stmt = conn.prepare(
                "SELECT sub_id, device_label, endpoint, p256dh_b64, auth_b64, created_at_ms, last_success_ms
                 FROM push_subscriptions ORDER BY created_at_ms DESC",
            )?;
            let rows = stmt
                .query_map([], |row| {
                    Ok(PushSubscriptionRecord {
                        sub_id: row.get(0)?,
                        device_label: row.get(1)?,
                        endpoint: row.get(2)?,
                        p256dh_b64: row.get(3)?,
                        auth_b64: row.get(4)?,
                        created_at_ms: row.get(5)?,
                        last_success_ms: row.get(6)?,
                    })
                })?
                .collect::<Result<Vec<_>, _>>()?;
            Ok(rows)
        })
    }

    pub fn mark_push_subscription_success(
        &self,
        sub_id: &str,
        now_ms: TimestampMs,
    ) -> Result<(), StorageError> {
        let conn = self.writer.lock().expect("writer mutex poisoned");
        conn.execute(
            "UPDATE push_subscriptions SET last_success_ms = ?1 WHERE sub_id = ?2",
            params![now_ms, sub_id],
        )?;
        Ok(())
    }

    pub fn delete_push_subscription(&self, sub_id: &str) -> Result<bool, StorageError> {
        let conn = self.writer.lock().expect("writer mutex poisoned");
        let n = conn.execute(
            "DELETE FROM push_subscriptions WHERE sub_id = ?1",
            params![sub_id],
        )?;
        Ok(n > 0)
    }

    pub fn checkpoint_wal(&self) -> Result<(), StorageError> {
        let conn = self.writer.lock().expect("writer mutex poisoned");
        conn.execute_batch("PRAGMA wal_checkpoint(TRUNCATE);")?;
        Ok(())
    }

    pub fn verify_integrity(&self) -> Result<String, StorageError> {
        self.with_reader(|conn| {
            let status: String =
                conn.query_row("PRAGMA integrity_check;", [], |row| row.get(0))?;
            Ok(status)
        })
    }

    pub fn journal_mode(&self) -> Result<String, StorageError> {
        let conn = self.writer.lock().expect("writer mutex poisoned");
        let mode: String = conn.query_row("PRAGMA journal_mode;", [], |row| row.get(0))?;
        Ok(mode)
    }
}

fn run_migrations(conn: &Connection) -> Result<(), StorageError> {
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS schema_migrations (
             version       INTEGER PRIMARY KEY,
             applied_at_ms INTEGER NOT NULL
         ) STRICT;",
    )?;
    let has_v1: bool = conn
        .query_row(
            "SELECT 1 FROM schema_migrations WHERE version = 1",
            [],
            |_| Ok(true),
        )
        .optional()?
        .unwrap_or(false);
    if !has_v1 {
        conn.execute_batch(INITIAL_SCHEMA_SQL)?;
        conn.execute(
            "INSERT OR IGNORE INTO schema_migrations (version, applied_at_ms) VALUES (1, 0)",
            [],
        )?;
    }
    let has_v2: bool = conn
        .query_row(
            "SELECT 1 FROM schema_migrations WHERE version = 2",
            [],
            |_| Ok(true),
        )
        .optional()?
        .unwrap_or(false);
    if !has_v2 {
        conn.execute_batch(SPRINT2_SCHEMA_SQL)?;
        conn.execute(
            "INSERT OR IGNORE INTO schema_migrations (version, applied_at_ms) VALUES (2, 0)",
            [],
        )?;
    }
    Ok(())
}

type OutboxRawRow = (
    String,
    String,
    Option<String>,
    Option<String>,
    Option<String>,
    String,
    String,
    String,
    i64,
    String,
    String,
    String,
    String,
    i64,
    String,
    String,
    i64,
    Option<String>,
    Option<i64>,
    Option<i64>,
    i64,
    Option<String>,
    Option<String>,
    i64,
    i64,
    i64,
);

fn map_outbox_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<OutboxRawRow> {
    Ok((
        row.get(0)?,
        row.get(1)?,
        row.get(2)?,
        row.get(3)?,
        row.get(4)?,
        row.get(5)?,
        row.get(6)?,
        row.get(7)?,
        row.get(8)?,
        row.get(9)?,
        row.get(10)?,
        row.get(11)?,
        row.get(12)?,
        row.get(13)?,
        row.get(14)?,
        row.get(15)?,
        row.get(16)?,
        row.get(17)?,
        row.get(18)?,
        row.get(19)?,
        row.get(20)?,
        row.get(21)?,
        row.get(22)?,
        row.get(23)?,
        row.get(24)?,
        row.get(25)?,
    ))
}

fn decode_outbox_row(r: OutboxRawRow) -> Result<OutboxIntentRecord, StorageError> {
    let (
        intent_s,
        idem_hex,
        tid_s,
        turn_s,
        call_s,
        origin_s,
        server,
        tool_name,
        revision,
        payload_cas_s,
        payload_json,
        preview_cas_s,
        preview_json,
        high_risk,
        appr_s,
        outbox_s,
        stepup_verified,
        lease_owner,
        lease_exp,
        retry_after,
        attempts,
        remote_ref,
        last_error,
        expires_at_ms,
        created_at_ms,
        updated_at_ms,
    ) = r;
    let payload_cas_hash = CasHash::from_hex(&payload_cas_s)
        .map_err(|e| StorageError::CorruptRow(format!("payload_cas_hash: {e}")))?;
    let preview_card_cas_hash = CasHash::from_hex(&preview_cas_s)
        .map_err(|e| StorageError::CorruptRow(format!("preview_card_cas_hash: {e}")))?;
    Ok(OutboxIntentRecord {
        intent_id: OutboxIntentId::from_str(&intent_s)
            .map_err(|e| StorageError::CorruptRow(format!("intent_id: {e}")))?,
        idempotency_key_hex: idem_hex,
        thread_id: match tid_s {
            Some(s) => Some(
                ThreadId::from_str(&s)
                    .map_err(|e| StorageError::CorruptRow(format!("thread_id: {e}")))?,
            ),
            None => None,
        },
        turn_id: match turn_s {
            Some(s) => Some(
                TurnId::from_str(&s)
                    .map_err(|e| StorageError::CorruptRow(format!("turn_id: {e}")))?,
            ),
            None => None,
        },
        call_id: match call_s {
            Some(s) => Some(
                CallId::from_str(&s)
                    .map_err(|e| StorageError::CorruptRow(format!("call_id: {e}")))?,
            ),
            None => None,
        },
        origin_event_id: EventId::from_str(&origin_s)
            .map_err(|e| StorageError::CorruptRow(format!("origin_event_id: {e}")))?,
        server,
        tool_name,
        revision: revision.max(1) as u32,
        payload_blake3: payload_cas_hash,
        payload_json,
        payload_cas_hash,
        preview_json,
        preview_card_cas_hash,
        high_risk: high_risk != 0,
        approval_state: serde_json::from_str(&format!("\"{appr_s}\""))?,
        outbox_state: serde_json::from_str(&format!("\"{outbox_s}\""))?,
        stepup_verified: stepup_verified != 0,
        lease_owner,
        lease_expires_at_ms: lease_exp,
        retry_after_ms: retry_after,
        attempts: attempts.max(0) as u32,
        remote_ref,
        last_error,
        expires_at_ms,
        created_at_ms,
        updated_at_ms,
    })
}

fn configure_writer_connection(conn: &Connection) -> Result<(), StorageError> {
    conn.execute_batch(
        "PRAGMA journal_mode = WAL;
         PRAGMA synchronous = FULL;
         PRAGMA foreign_keys = ON;
         PRAGMA temp_store = MEMORY;
         PRAGMA mmap_size = 536870912;
         PRAGMA cache_size = -131072;
         PRAGMA wal_autocheckpoint = 2000;
         PRAGMA busy_timeout = 5000;",
    )?;
    Ok(())
}

fn configure_reader_connection(conn: &Connection) -> Result<(), StorageError> {
    conn.execute_batch(
        "PRAGMA query_only = ON;
         PRAGMA temp_store = MEMORY;
         PRAGMA mmap_size = 536870912;
         PRAGMA cache_size = -32768;
         PRAGMA busy_timeout = 5000;",
    )?;
    Ok(())
}

fn parse_opt_hash(s: Option<String>) -> Result<Option<CasHash>, StorageError> {
    match s {
        Some(hex_str) => Ok(Some(
            CasHash::from_hex(&hex_str)
                .map_err(|e| StorageError::CorruptRow(format!("cas hash '{hex_str}': {e}")))?,
        )),
        None => Ok(None),
    }
}

fn ensure_cas_meta_tx(
    tx: &Transaction<'_>,
    hash: &CasHash,
    media_type: &str,
    raw_bytes: usize,
    now_ms: TimestampMs,
) -> Result<(), StorageError> {
    tx.execute(
        "INSERT OR IGNORE INTO cas_blobs
         (blake3_hex, media_type, raw_bytes, stored_bytes, encoding, created_at_ms, pinned)
         VALUES (?1, ?2, ?3, ?4, 'raw', ?5, 0)",
        params![
            hash.to_hex(),
            media_type,
            raw_bytes as i64,
            raw_bytes as i64,
            now_ms,
        ],
    )?;
    Ok(())
}

fn insert_event_tx(tx: &Transaction<'_>, ev: &EventEnvelope) -> Result<(), StorageError> {
    let actor_json = serde_json::to_string(&ev.actor)?;
    let payload_json = serde_json::to_string(&ev.payload)?;
    tx.execute(
        "INSERT INTO events
         (global_seq, event_id, thread_id, stream_seq, trace_id, occurred_at_ms, actor_json, kind, payload_json)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
        params![
            ev.global_seq as i64,
            ev.event_id.to_string(),
            ev.thread_id.map(|t| t.to_string()),
            ev.stream_seq.map(|s| s as i64),
            ev.trace_id.to_string(),
            ev.occurred_at_ms,
            actor_json,
            ev.payload.kind_name(),
            payload_json,
        ],
    )?;

    for parent in &ev.causal_parents {
        tx.execute(
            "INSERT OR IGNORE INTO event_causal_edges (child_event_id, parent_event_id) VALUES (?1, ?2)",
            params![ev.event_id.to_string(), parent.to_string()],
        )?;
    }
    Ok(())
}

fn apply_projection_tx(tx: &Transaction<'_>, ev: &EventEnvelope) -> Result<(), StorageError> {
    if let Some(tid) = ev.thread_id {
        if let Some(sseq) = ev.stream_seq {
            tx.execute(
                "UPDATE threads
                 SET last_stream_seq = MAX(last_stream_seq, ?1), updated_at_ms = ?2
                 WHERE thread_id = ?3",
                params![sseq as i64, ev.occurred_at_ms, tid.to_string()],
            )?;
        }
    }

    match &ev.payload {
        EventPayload::ThreadCreated {
            title,
            default_tier,
            harness_kind,
        } => {
            let tid = ev.thread_id.ok_or_else(|| {
                StorageError::CorruptRow("ThreadCreated missing thread_id".into())
            })?;
            tx.execute(
                "INSERT INTO threads
                 (thread_id, title, default_tier, harness_kind, mounted_tools_json, mounted_skills_json,
                  active_turn_id, last_stream_seq, created_at_ms, updated_at_ms, archived)
                 VALUES (?1, ?2, ?3, ?4, '[]', '[]', NULL, ?5, ?6, ?6, 0)",
                params![
                    tid.to_string(),
                    title,
                    default_tier.as_str(),
                    harness_kind.as_str(),
                    ev.stream_seq.unwrap_or(1) as i64,
                    ev.occurred_at_ms,
                ],
            )?;
        }

        EventPayload::ThreadArchived { thread_id } => {
            tx.execute(
                "UPDATE threads SET archived = 1, updated_at_ms = ?1 WHERE thread_id = ?2",
                params![ev.occurred_at_ms, thread_id.to_string()],
            )?;
        }

        EventPayload::ThreadExternalConversationLinked {
            harness_kind,
            external_conversation_id,
        } => {
            if let Some(tid) = ev.thread_id {
                tx.execute(
                    "UPDATE threads SET harness_kind = ?1, external_conv_id = ?2, updated_at_ms = ?3 WHERE thread_id = ?4",
                    params![
                        harness_kind.as_str(),
                        external_conversation_id,
                        ev.occurred_at_ms,
                        tid.to_string(),
                    ],
                )?;
            }
        }

        EventPayload::UserMessageReceived {
            turn_id,
            message_id,
            text,
            budget,
            ..
        } => {
            let tid = ev.thread_id.ok_or_else(|| {
                StorageError::CorruptRow("UserMessageReceived missing thread_id".into())
            })?;
            let budget_json = serde_json::to_string(budget)?;
            let spent_json = serde_json::to_string(&BudgetUsage::default())?;

            tx.execute(
                "INSERT INTO turns
                 (turn_id, thread_id, trace_id, state, budget_json, spent_json, started_at_ms, updated_at_ms)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?7)",
                params![
                    turn_id.to_string(),
                    tid.to_string(),
                    ev.trace_id.to_string(),
                    TurnState::Queued.as_str(),
                    budget_json,
                    spent_json,
                    ev.occurred_at_ms,
                ],
            )?;

            tx.execute(
                "INSERT INTO messages
                 (message_id, thread_id, turn_id, role, content_text, content_cas_hash, harness_kind, model, stream_seq, created_at_ms)
                 VALUES (?1, ?2, ?3, 'user', ?4, NULL, NULL, NULL, ?5, ?6)",
                params![
                    message_id.to_string(),
                    tid.to_string(),
                    turn_id.to_string(),
                    text,
                    ev.stream_seq.unwrap_or(0) as i64,
                    ev.occurred_at_ms,
                ],
            )?;

            let snippet: String = text.trim().chars().take(60).collect();
            tx.execute(
                "UPDATE threads
                 SET active_turn_id = ?1,
                     title = CASE WHEN title = 'New conversation' AND length(?2) > 0 THEN ?2 ELSE title END,
                     updated_at_ms = ?3
                 WHERE thread_id = ?4",
                params![
                    turn_id.to_string(),
                    snippet,
                    ev.occurred_at_ms,
                    tid.to_string()
                ],
            )?;
        }

        EventPayload::TurnStateChanged {
            turn_id,
            from,
            to,
            reason,
        } => {
            let bump_rev = if *from == TurnState::Verifying && *to == TurnState::Running {
                1i64
            } else {
                0i64
            };
            tx.execute(
                "UPDATE turns
                 SET state = ?1, reason = ?2, revision_count = revision_count + ?3, updated_at_ms = ?4
                 WHERE turn_id = ?5",
                params![
                    to.as_str(),
                    reason,
                    bump_rev,
                    ev.occurred_at_ms,
                    turn_id.to_string()
                ],
            )?;
            if to.is_terminal() {
                tx.execute(
                    "UPDATE threads SET active_turn_id = NULL, updated_at_ms = ?1 WHERE active_turn_id = ?2",
                    params![ev.occurred_at_ms, turn_id.to_string()],
                )?;
            }
        }

        EventPayload::ContextCompiled {
            turn_id,
            prefix_hash_t0,
            prefix_hash_t1,
            prefix_hash_t2,
            ..
        } => {
            tx.execute(
                "UPDATE turns SET prefix_hash_t0 = ?1, prefix_hash_t1 = ?2, prefix_hash_t2 = ?3, updated_at_ms = ?4 WHERE turn_id = ?5",
                params![
                    prefix_hash_t0.to_hex(),
                    prefix_hash_t1.to_hex(),
                    prefix_hash_t2.to_hex(),
                    ev.occurred_at_ms,
                    turn_id.to_string(),
                ],
            )?;
        }

        EventPayload::LlmStepCompleted {
            turn_id,
            input_tokens,
            cached_input_tokens,
            output_tokens,
            cost_microdollars,
            ..
        } => {
            let row: Option<(String, i64)> = tx
                .query_row(
                    "SELECT spent_json, started_at_ms FROM turns WHERE turn_id = ?1",
                    params![turn_id.to_string()],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .optional()?;
            if let Some((spent_json, started_at_ms)) = row {
                let mut usage: BudgetUsage = serde_json::from_str(&spent_json)?;
                let elapsed = ev.occurred_at_ms.saturating_sub(started_at_ms).max(0) as u64;
                usage.record_llm_step(
                    *input_tokens,
                    *cached_input_tokens,
                    *output_tokens,
                    *cost_microdollars,
                    elapsed,
                );
                let new_spent = serde_json::to_string(&usage)?;
                tx.execute(
                    "UPDATE turns
                     SET spent_json = ?1,
                         cached_tokens = ?2,
                         total_input_tokens = ?3,
                         total_output_tokens = ?4,
                         updated_at_ms = ?5
                     WHERE turn_id = ?6",
                    params![
                        new_spent,
                        usage.cached_input_tokens as i64,
                        usage.input_tokens as i64,
                        usage.output_tokens as i64,
                        ev.occurred_at_ms,
                        turn_id.to_string(),
                    ],
                )?;
            }
        }

        EventPayload::AssistantMessageCompleted {
            turn_id,
            message_id,
            text,
            content_cas_hash,
            harness,
            model,
        } => {
            let tid = ev.thread_id.ok_or_else(|| {
                StorageError::CorruptRow("AssistantMessageCompleted missing thread_id".into())
            })?;
            tx.execute(
                "INSERT INTO messages
                 (message_id, thread_id, turn_id, role, content_text, content_cas_hash, harness_kind, model, stream_seq, created_at_ms)
                 VALUES (?1, ?2, ?3, 'assistant', ?4, ?5, ?6, ?7, ?8, ?9)",
                params![
                    message_id.to_string(),
                    tid.to_string(),
                    turn_id.to_string(),
                    text,
                    content_cas_hash.map(|h| h.to_hex()),
                    harness.as_str(),
                    model,
                    ev.stream_seq.unwrap_or(0) as i64,
                    ev.occurred_at_ms,
                ],
            )?;
        }

        EventPayload::ToolCallRequested {
            turn_id,
            call_id,
            server,
            tool,
            cap,
            args_json,
        } => {
            let tid = ev.thread_id.ok_or_else(|| {
                StorageError::CorruptRow("ToolCallRequested missing thread_id".into())
            })?;
            if let Some((spent_json, budget_json)) = tx
                .query_row(
                    "SELECT spent_json, budget_json FROM turns WHERE turn_id = ?1",
                    params![turn_id.to_string()],
                    |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)),
                )
                .optional()?
            {
                let mut usage: BudgetUsage = serde_json::from_str(&spent_json)?;
                let budget: BudgetEnvelope = serde_json::from_str(&budget_json)?;
                let _ = usage.reserve_tool_call(&budget);
                tx.execute(
                    "UPDATE turns SET spent_json = ?1, updated_at_ms = ?2 WHERE turn_id = ?3",
                    params![
                        serde_json::to_string(&usage)?,
                        ev.occurred_at_ms,
                        turn_id.to_string()
                    ],
                )?;
            }
            tx.execute(
                "INSERT INTO tool_calls
                 (call_id, thread_id, turn_id, server, tool_name, capability_class, state, args_json,
                  output_preview, output_cas_hash, error_text, started_at_ms, updated_at_ms)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, NULL, NULL, NULL, ?9, ?9)",
                params![
                    call_id.to_string(),
                    tid.to_string(),
                    turn_id.to_string(),
                    server,
                    tool,
                    cap.as_str(),
                    ToolState::PendingPolicy.as_str(),
                    args_json,
                    ev.occurred_at_ms,
                ],
            )?;
        }

        EventPayload::ToolCallTransition {
            turn_id,
            call_id,
            to,
            output_preview,
            output_cas_hash,
            error,
            ..
        } => {
            tx.execute(
                "UPDATE tool_calls
                 SET state = ?1,
                     output_preview = COALESCE(?2, output_preview),
                     output_cas_hash = COALESCE(?3, output_cas_hash),
                     error_text = COALESCE(?4, error_text),
                     updated_at_ms = ?5
                 WHERE call_id = ?6",
                params![
                    to.as_str(),
                    output_preview,
                    output_cas_hash.map(|h| h.to_hex()),
                    error,
                    ev.occurred_at_ms,
                    call_id.to_string(),
                ],
            )?;

            if let Some(spent_json) = tx
                .query_row(
                    "SELECT spent_json FROM turns WHERE turn_id = ?1",
                    params![turn_id.to_string()],
                    |r| r.get::<_, String>(0),
                )
                .optional()?
            {
                let mut usage: BudgetUsage = serde_json::from_str(&spent_json)?;
                if *to == ToolState::Succeeded || *to == ToolState::Failed {
                    usage.settle_tool_call();
                } else if *to == ToolState::Denied || *to == ToolState::Cancelled {
                    usage.release_tool_reservation();
                }
                tx.execute(
                    "UPDATE turns SET spent_json = ?1, updated_at_ms = ?2 WHERE turn_id = ?3",
                    params![
                        serde_json::to_string(&usage)?,
                        ev.occurred_at_ms,
                        turn_id.to_string()
                    ],
                )?;
            }
        }

        // =====================================================================
        // Sprint 2 Synchronous Transactional Projections
        // =====================================================================
        EventPayload::OutboxIntentStaged {
            intent_id,
            turn_id,
            call_id,
            idempotency_key,
            server,
            tool,
            payload_json,
            payload_cas_hash,
            preview_json,
            preview_card_cas_hash,
            high_risk,
            expires_at_ms,
        } => {
            ensure_cas_meta_tx(
                tx,
                payload_cas_hash,
                "application/json",
                payload_json.len(),
                ev.occurred_at_ms,
            )?;
            ensure_cas_meta_tx(
                tx,
                preview_card_cas_hash,
                "application/vnd.meridian.card+json",
                preview_json.len(),
                ev.occurred_at_ms,
            )?;
            tx.execute(
                "INSERT INTO outbox_intents
                 (intent_id, idempotency_key_hex, thread_id, turn_id, call_id, origin_event_id,
                  server, tool_name, revision, payload_cas_hash, payload_json, preview_card_cas_hash,
                  preview_json, high_risk, approval_state, outbox_state, stepup_verified,
                  lease_owner, lease_expires_at_ms, retry_after_ms, attempts, remote_ref,
                  last_error, expires_at_ms, created_at_ms, updated_at_ms)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, 1, ?9, ?10, ?11, ?12, ?13, ?14, ?15, 0,
                         NULL, NULL, NULL, 0, NULL, NULL, ?16, ?17, ?17)",
                params![
                    intent_id.to_string(),
                    hex::encode(idempotency_key),
                    ev.thread_id.map(|t| t.to_string()),
                    turn_id.map(|t| t.to_string()),
                    call_id.map(|c| c.to_string()),
                    ev.event_id.to_string(),
                    server,
                    tool,
                    payload_cas_hash.to_hex(),
                    payload_json,
                    preview_card_cas_hash.to_hex(),
                    preview_json,
                    if *high_risk { 1i64 } else { 0i64 },
                    ApprovalState::Drafted.as_str(),
                    OutboxState::Staged.as_str(),
                    *expires_at_ms,
                    ev.occurred_at_ms,
                ],
            )?;
        }

        EventPayload::ApprovalTransition {
            intent_id,
            revision,
            payload_json,
            payload_cas_hash,
            preview_json,
            preview_card_cas_hash,
            to,
            stepup_verified,
            ..
        } => {
            if let Some(ph) = payload_cas_hash {
                ensure_cas_meta_tx(
                    tx,
                    ph,
                    "application/json",
                    payload_json.as_ref().map(|s| s.len()).unwrap_or(0),
                    ev.occurred_at_ms,
                )?;
            }
            if let Some(pvh) = preview_card_cas_hash {
                ensure_cas_meta_tx(
                    tx,
                    pvh,
                    "application/vnd.meridian.card+json",
                    preview_json.as_ref().map(|s| s.len()).unwrap_or(0),
                    ev.occurred_at_ms,
                )?;
            }
            tx.execute(
                "UPDATE outbox_intents
                 SET approval_state = ?1,
                     revision = ?2,
                     payload_cas_hash = COALESCE(?3, payload_cas_hash),
                     payload_json = COALESCE(?4, payload_json),
                     preview_card_cas_hash = COALESCE(?5, preview_card_cas_hash),
                     preview_json = COALESCE(?6, preview_json),
                     stepup_verified = CASE WHEN ?7 != 0 THEN 1 ELSE stepup_verified END,
                     updated_at_ms = ?8
                 WHERE intent_id = ?9",
                params![
                    to.as_str(),
                    *revision as i64,
                    payload_cas_hash.map(|h| h.to_hex()),
                    payload_json,
                    preview_card_cas_hash.map(|h| h.to_hex()),
                    preview_json,
                    if *stepup_verified { 1i64 } else { 0i64 },
                    ev.occurred_at_ms,
                    intent_id.to_string(),
                ],
            )?;
        }

        EventPayload::OutboxTransition {
            intent_id,
            to,
            lease_owner,
            lease_expires_at_ms,
            retry_after_ms,
            remote_ref,
            error,
            ..
        } => {
            let inc_attempts = if *to == OutboxState::LeaseAcquired {
                1i64
            } else {
                0i64
            };
            tx.execute(
                "UPDATE outbox_intents
                 SET outbox_state = ?1,
                     lease_owner = ?2,
                     lease_expires_at_ms = ?3,
                     retry_after_ms = ?4,
                     attempts = attempts + ?5,
                     remote_ref = COALESCE(?6, remote_ref),
                     last_error = COALESCE(?7, last_error),
                     updated_at_ms = ?8
                 WHERE intent_id = ?9",
                params![
                    to.as_str(),
                    lease_owner,
                    lease_expires_at_ms,
                    retry_after_ms,
                    inc_attempts,
                    remote_ref,
                    error,
                    ev.occurred_at_ms,
                    intent_id.to_string(),
                ],
            )?;
        }

        EventPayload::CapabilityLeaseGranted {
            lease_id,
            server,
            tool_pattern,
            scope_json,
            max_uses,
            expires_at_ms,
        } => {
            tx.execute(
                "INSERT INTO capability_leases
                 (lease_id, server, tool_pattern, scope_json, max_uses, used_count, expires_at_ms, revoked, created_at_ms)
                 VALUES (?1, ?2, ?3, ?4, ?5, 0, ?6, 0, ?7)",
                params![
                    lease_id.to_string(),
                    server,
                    tool_pattern,
                    scope_json,
                    *max_uses as i64,
                    *expires_at_ms,
                    ev.occurred_at_ms,
                ],
            )?;
        }

        EventPayload::CapabilityLeaseUsed { lease_id, .. } => {
            tx.execute(
                "UPDATE capability_leases SET used_count = used_count + 1 WHERE lease_id = ?1",
                params![lease_id.to_string()],
            )?;
        }

        EventPayload::CapabilityLeaseRevoked { lease_id } => match lease_id {
            Some(lid) => {
                tx.execute(
                    "UPDATE capability_leases SET revoked = 1 WHERE lease_id = ?1",
                    params![lid.to_string()],
                )?;
            }
            None => {
                tx.execute("UPDATE capability_leases SET revoked = 1", [])?;
            }
        },

        EventPayload::WorkGraphNodeAdded {
            turn_id,
            node_id,
            parent_node_id,
            depth,
            priority,
            group_id,
            node_kind,
            speculative,
            require_verification,
            budget_lease,
        } => {
            let kind_json = serde_json::to_string(node_kind)?;
            let lease_json = serde_json::to_string(budget_lease)?;
            let spent_json = serde_json::to_string(&BudgetUsage::default())?;
            tx.execute(
                "INSERT INTO task_nodes
                 (node_id, turn_id, parent_node_id, depth, priority, group_id, kind_json, state,
                  speculative, promoted, require_verification, revision_count, budget_lease_json,
                  budget_spent_json, worker_epoch, worker_pgid, output_cas_hash, output_preview,
                  error_text, steering_json, updated_at_ms)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, 0, ?10, 0, ?11, ?12, NULL, NULL,
                         NULL, NULL, NULL, '[]', ?13)",
                params![
                    node_id.to_string(),
                    turn_id.to_string(),
                    parent_node_id.map(|p| p.to_string()),
                    *depth as i64,
                    *priority as i64,
                    group_id,
                    kind_json,
                    WorkerState::Pending.as_str(),
                    if *speculative { 1i64 } else { 0i64 },
                    if *require_verification { 1i64 } else { 0i64 },
                    lease_json,
                    spent_json,
                    ev.occurred_at_ms,
                ],
            )?;
        }

        EventPayload::WorkGraphEdgeAdded {
            from,
            to,
            condition,
            ..
        } => {
            let cond_json = serde_json::to_string(condition)?;
            tx.execute(
                "INSERT OR REPLACE INTO task_edges (from_node_id, to_node_id, condition_json, satisfied)
                 VALUES (?1, ?2, ?3, 0)",
                params![from.to_string(), to.to_string(), cond_json],
            )?;
        }

        EventPayload::WorkGraphEdgeSatisfied { from, to, .. } => {
            tx.execute(
                "UPDATE task_edges SET satisfied = 1 WHERE from_node_id = ?1 AND to_node_id = ?2",
                params![from.to_string(), to.to_string()],
            )?;
        }

        EventPayload::WorkGraphNodeTransition {
            turn_id,
            node_id,
            from,
            to,
            worker_epoch,
            worker_pgid,
            output_cas_hash,
            output_preview,
            budget_spent,
            error,
        } => {
            if let Some(och) = output_cas_hash {
                ensure_cas_meta_tx(
                    tx,
                    och,
                    "text/plain",
                    output_preview.as_ref().map(|s| s.len()).unwrap_or(0),
                    ev.occurred_at_ms,
                )?;
            }
            let bump_rev = if *from == WorkerState::Verifying && *to == WorkerState::Running {
                1i64
            } else {
                0i64
            };
            let spent_json_opt = match budget_spent {
                Some(sp) => Some(serde_json::to_string(sp)?),
                None => None,
            };

            // Read node's lease + current spent BEFORE updating so we can mirror carve/settle on turn
            let node_budget_row: Option<(String, String)> = tx
                .query_row(
                    "SELECT budget_lease_json, budget_spent_json FROM task_nodes WHERE node_id = ?1",
                    params![node_id.to_string()],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .optional()?;

            tx.execute(
                "UPDATE task_nodes
                 SET state = ?1,
                     revision_count = revision_count + ?2,
                     worker_epoch = COALESCE(?3, worker_epoch),
                     worker_pgid = COALESCE(?4, worker_pgid),
                     output_cas_hash = COALESCE(?5, output_cas_hash),
                     output_preview = COALESCE(?6, output_preview),
                     budget_spent_json = COALESCE(?7, budget_spent_json),
                     error_text = COALESCE(?8, error_text),
                     updated_at_ms = ?9
                 WHERE node_id = ?10",
                params![
                    to.as_str(),
                    bump_rev,
                    worker_epoch,
                    worker_pgid,
                    output_cas_hash.map(|h| h.to_hex()),
                    output_preview,
                    spent_json_opt,
                    error,
                    ev.occurred_at_ms,
                    node_id.to_string(),
                ],
            )?;

            // Mirror budget lease carve (Provisioning) & settle/refund (Reaped after execution)
            if let Some((lease_json, prev_spent_json)) = node_budget_row {
                let lease: BudgetEnvelope = serde_json::from_str(&lease_json)?;
                if *to == WorkerState::Provisioning {
                    if let Some((t_spent_json, t_budget_json)) = tx
                        .query_row(
                            "SELECT spent_json, budget_json FROM turns WHERE turn_id = ?1",
                            params![turn_id.to_string()],
                            |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)),
                        )
                        .optional()?
                    {
                        let mut usage: BudgetUsage = serde_json::from_str(&t_spent_json)?;
                        let budget: BudgetEnvelope = serde_json::from_str(&t_budget_json)?;
                        let _ = usage.carve_lease(&budget, &lease);
                        tx.execute(
                            "UPDATE turns SET spent_json = ?1, updated_at_ms = ?2 WHERE turn_id = ?3",
                            params![
                                serde_json::to_string(&usage)?,
                                ev.occurred_at_ms,
                                turn_id.to_string()
                            ],
                        )?;
                    }
                } else if *to == WorkerState::Reaped && *from != WorkerState::Skipped {
                    // Only settle if the node actually entered Provisioning before reaping!
                    let was_provisioned: bool = tx
                        .query_row(
                            "SELECT EXISTS(
                                SELECT 1 FROM events
                                WHERE kind = 'work_graph_node_transition'
                                  AND payload_json LIKE ?1
                                  AND payload_json LIKE '%\"to\":\"provisioning\"%'
                            )",
                            params![format!("%\"{}\"%", node_id)],
                            |r| r.get::<_, i64>(0),
                        )
                        .unwrap_or(0)
                        != 0;
                    if was_provisioned {
                        if let Some(t_spent_json) = tx
                            .query_row(
                                "SELECT spent_json FROM turns WHERE turn_id = ?1",
                                params![turn_id.to_string()],
                                |r| r.get::<_, String>(0),
                            )
                            .optional()?
                        {
                            let mut usage: BudgetUsage = serde_json::from_str(&t_spent_json)?;
                            let actual: BudgetUsage = budget_spent.unwrap_or_else(|| {
                                serde_json::from_str(&prev_spent_json).unwrap_or_default()
                            });
                            usage.settle_lease(&lease, &actual);
                            tx.execute(
                                "UPDATE turns SET spent_json = ?1, updated_at_ms = ?2 WHERE turn_id = ?3",
                                params![
                                    serde_json::to_string(&usage)?,
                                    ev.occurred_at_ms,
                                    turn_id.to_string()
                                ],
                            )?;
                        }
                    }
                }
            }
        }

        EventPayload::WorkGraphNodePromoted { node_id, .. } => {
            tx.execute(
                "UPDATE task_nodes SET promoted = 1, updated_at_ms = ?1 WHERE node_id = ?2",
                params![ev.occurred_at_ms, node_id.to_string()],
            )?;
        }

        EventPayload::WorkGraphNodeSteered {
            node_id, directive, ..
        } => {
            if let Some(cur_json) = tx
                .query_row(
                    "SELECT steering_json FROM task_nodes WHERE node_id = ?1",
                    params![node_id.to_string()],
                    |r| r.get::<_, String>(0),
                )
                .optional()?
            {
                let mut list: Vec<String> = serde_json::from_str(&cur_json).unwrap_or_default();
                list.push(directive.clone());
                tx.execute(
                    "UPDATE task_nodes SET steering_json = ?1, updated_at_ms = ?2 WHERE node_id = ?3",
                    params![
                        serde_json::to_string(&list)?,
                        ev.occurred_at_ms,
                        node_id.to_string()
                    ],
                )?;
            }
        }

        EventPayload::NotificationDispatched {
            notification_id,
            urgency,
            channel,
            title,
            body,
            route,
            dedup_key,
            status,
        } => {
            tx.execute(
                "INSERT INTO notifications_log
                 (notification_id, urgency, channel, title, body, route, dedup_key, status, created_at_ms)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
                params![
                    notification_id.to_string(),
                    urgency.as_str(),
                    channel,
                    title,
                    body,
                    route,
                    dedup_key,
                    status,
                    ev.occurred_at_ms,
                ],
            )?;
        }

        EventPayload::SecurityPolicyViolation {
            attempted_server,
            attempted_tool,
            rule,
            layer,
        } => {
            tx.execute(
                "INSERT INTO security_violations
                 (violation_id, event_id, attempted_server, attempted_tool, rule, layer, occurred_at_ms)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                params![
                    ev.event_id.to_string(),
                    ev.event_id.to_string(),
                    attempted_server,
                    attempted_tool,
                    rule,
                    layer.as_str(),
                    ev.occurred_at_ms,
                ],
            )?;
        }

        EventPayload::SteeringInjected { .. } | EventPayload::CriticVerdictRecorded { .. } => {}
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use meridian_kernel::{Effect, KernelInput, WorkGraphEdgeSpec, WorkGraphNodeSpec};
    use meridian_types::{CapabilityClass, CapabilityMask, ModelFamily};
    use tempfile::tempdir;

    #[test]
    fn replay_equivalence() {
        let dir = tempdir().unwrap();
        let storage = Storage::open(dir.path()).unwrap();
        assert_eq!(storage.journal_mode().unwrap().to_ascii_lowercase(), "wal");

        let mut state = KernelState::with_defaults(12345);

        let o1 = Kernel::step(
            &mut state,
            KernelInput::CreateThread {
                title: "Infra Triage".into(),
                default_tier: ModelTier::T1Balanced,
                harness_kind: HarnessKind::AgyStreamJson,
            },
            10_000,
        )
        .unwrap();
        storage.commit_events(&o1.events).unwrap();
        let thread_id = o1.events[0].thread_id.unwrap();

        let o2 = Kernel::step(
            &mut state,
            KernelInput::SubmitUserMessage {
                thread_id,
                text: "List pods in prod and draft slack update".into(),
                attachment_hashes: vec![],
                budget: BudgetEnvelope::default(),
                device_id: "iphone".into(),
                harness_override: None,
            },
            11_000,
        )
        .unwrap();
        storage.commit_events(&o2.events).unwrap();
        let turn_id = state.threads[&thread_id].active_turn_id.unwrap();

        // Trigger a read-only tool call, an admitter denial, a W2 draft approval, and a DAG node!
        let o3 = Kernel::step(
            &mut state,
            KernelInput::RequestToolCall {
                thread_id,
                turn_id,
                server: "admitter".into(),
                tool: "request_access".into(),
                cap: CapabilityClass::R2ReadExternal,
                args_json: "{}".into(),
            },
            11_100,
        )
        .unwrap();
        storage.commit_events(&o3.events).unwrap();

        let o4 = Kernel::step(
            &mut state,
            KernelInput::RequestToolCall {
                thread_id,
                turn_id,
                server: "kubernetes".into(),
                tool: "pods_list".into(),
                cap: CapabilityClass::R2ReadExternal,
                args_json: "{\"namespace\":\"prod\"}".into(),
            },
            11_200,
        )
        .unwrap();
        storage.commit_events(&o4.events).unwrap();
        let call_id = match &o4.effects[0] {
            Effect::ExecuteMcpTool { call_id, .. } => *call_id,
            _ => panic!("expected ExecuteMcpTool"),
        };

        let meta = storage
            .put_cas_blob("application/json", b"{\"pods\":[\"api-1\"]}", 11_300)
            .unwrap();
        let o5 = Kernel::step(
            &mut state,
            KernelInput::ToolCallCompleted {
                thread_id,
                turn_id,
                call_id,
                output_preview: "{\"pods\":[\"api-1\"]}".into(),
                output_cas_hash: Some(meta.hash),
                continue_turn: false,
            },
            11_300,
        )
        .unwrap();
        storage.commit_events(&o5.events).unwrap();

        // Stage W2 Slack draft, edit, approve, lease, confirm
        let o_w2 = Kernel::step(
            &mut state,
            KernelInput::RequestToolCall {
                thread_id,
                turn_id,
                server: "slack".into(),
                tool: "conversations_add_message".into(),
                cap: CapabilityClass::W2WriteExternal,
                args_json: r##"{"channel":"#team-infra","text":"all green"}"##.into(),
            },
            11_350,
        )
        .unwrap();
        storage.commit_events(&o_w2.events).unwrap();
        let intent = state.outbox_intents.values().next().unwrap().clone();

        let o_ap = Kernel::step(
            &mut state,
            KernelInput::ApproveIntent {
                intent_id: intent.intent_id,
                expected_payload_blake3: intent.payload_blake3,
                expected_revision: 1,
                stepup_verified: false,
                note: None,
            },
            11_360,
        )
        .unwrap();
        storage.commit_events(&o_ap.events).unwrap();

        // Add a small 2-node DAG
        let o_dag = Kernel::step(
            &mut state,
            KernelInput::CreateWorkGraph {
                thread_id,
                turn_id,
                nodes: vec![
                    WorkGraphNodeSpec {
                        key: "n1".into(),
                        parent_key: None,
                        priority: 120,
                        group_id: None,
                        node_kind: NodeKind::Subagent {
                            harness: HarnessKind::AgyAcp,
                            objective: "inspect".into(),
                            caps: CapabilityMask::READ_ONLY,
                            model_family: Some(ModelFamily::Gemini),
                        },
                        speculative: true,
                        require_verification: false,
                        budget_lease: BudgetEnvelope {
                            max_input_tokens: 5_000,
                            max_output_tokens: 1_000,
                            max_cost_microdollars: 10_000,
                            max_wall_clock_ms: 15_000,
                            max_tool_calls: 2,
                            max_recursion_depth: 2,
                            max_concurrent_workers: 1,
                        },
                    },
                    WorkGraphNodeSpec {
                        key: "n2".into(),
                        parent_key: None,
                        priority: 100,
                        group_id: None,
                        node_kind: NodeKind::LlmStep {
                            tier: ModelTier::T1Balanced,
                            prompt: "summarize".into(),
                            model_family: Some(ModelFamily::Claude),
                        },
                        speculative: false,
                        require_verification: false,
                        budget_lease: BudgetEnvelope {
                            max_input_tokens: 5_000,
                            max_output_tokens: 1_000,
                            max_cost_microdollars: 10_000,
                            max_wall_clock_ms: 15_000,
                            max_tool_calls: 2,
                            max_recursion_depth: 2,
                            max_concurrent_workers: 1,
                        },
                    },
                ],
                edges: vec![WorkGraphEdgeSpec {
                    from_key: "n1".into(),
                    to_key: "n2".into(),
                    condition: EdgeCondition::OnSuccess,
                }],
            },
            11_380,
        )
        .unwrap();
        storage.commit_events(&o_dag.events).unwrap();

        let hash_before = storage.compute_projection_hash().unwrap();
        let replayed_count = storage.rebuild_projections().unwrap();
        assert!(replayed_count >= 15);
        let hash_after = storage.compute_projection_hash().unwrap();
        assert_eq!(hash_before, hash_after);

        let mut hydrated = KernelState::with_defaults(999);
        storage.hydrate_kernel(&mut hydrated).unwrap();
        assert_eq!(state.canonical_hash(), hydrated.canonical_hash());
    }

    #[test]
    fn wal_crash_recovery_preserves_every_committed_event() {
        let dir = tempdir().unwrap();
        let thread_id;
        {
            let storage = Storage::open(dir.path()).unwrap();
            let mut state = KernelState::with_defaults(77);
            let o1 = Kernel::step(
                &mut state,
                KernelInput::CreateThread {
                    title: "Crash Test".into(),
                    default_tier: ModelTier::T1Balanced,
                    harness_kind: HarnessKind::AgyStreamJson,
                },
                1_000,
            )
            .unwrap();
            storage.commit_events(&o1.events).unwrap();
            thread_id = o1.events[0].thread_id.unwrap();

            let o2 = Kernel::step(
                &mut state,
                KernelInput::SubmitUserMessage {
                    thread_id,
                    text: "Mid-turn crash test".into(),
                    attachment_hashes: vec![],
                    budget: BudgetEnvelope::default(),
                    device_id: "desktop".into(),
                    harness_override: None,
                },
                2_000,
            )
            .unwrap();
            storage.commit_events(&o2.events).unwrap();
        }

        let recovered_storage = Storage::open(dir.path()).unwrap();
        let mut recovered_state = KernelState::with_defaults(88);
        let count = recovered_storage
            .hydrate_kernel(&mut recovered_state)
            .unwrap();
        assert_eq!(count, 5);
        assert_eq!(recovered_state.messages[&thread_id].len(), 1);
        assert!(recovered_state.threads[&thread_id].active_turn_id.is_some());

        let rec = Kernel::step(&mut recovered_state, KernelInput::CrashRecover, 5_000).unwrap();
        recovered_storage.commit_events(&rec.events).unwrap();
        assert!(recovered_state.threads[&thread_id].active_turn_id.is_none());
        assert_eq!(
            recovered_storage.list_messages(thread_id).unwrap().len(),
            1
        );
    }
}
