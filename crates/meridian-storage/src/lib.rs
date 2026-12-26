pub mod cas;

pub use cas::{CasBlobMeta, CasError, CasStore};

use meridian_kernel::{
    Kernel, KernelError, KernelState, MessageRecord, SecurityViolationRecord, ThreadRecord,
    ToolCallRecord, TurnRecord,
};
use meridian_types::{
    BudgetEnvelope, BudgetUsage, CallId, CasHash, EventActor, EventEnvelope, EventId, EventPayload,
    HarnessKind, MessageId, ModelTier, SecurityLayer, ThreadId, TimestampMs, ToolState, TraceId,
    TurnId, TurnState,
};
use rusqlite::{Connection, OpenFlags, OptionalExtension, Transaction, params};
use serde::Serialize;
use smallvec::SmallVec;
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use thiserror::Error;

const INITIAL_SCHEMA_SQL: &str = include_str!("../../../migrations/0001_initial.sql");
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
        writer.execute_batch(INITIAL_SCHEMA_SQL)?;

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
        writer.execute_batch(INITIAL_SCHEMA_SQL)?;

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

    /// Executes a read closure against the MVCC reader pool (or writer for in-memory DBs).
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

    /// Loads every committed event in strict `global_seq` ascending order.
    pub fn load_all_events(&self) -> Result<Vec<EventEnvelope>, StorageError> {
        self.events_after(0, None)
    }

    /// Cursor-resumable event query for SSE reconnects and replay.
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

    /// Replays all persisted events into a fresh `KernelState`.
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
            "DELETE FROM security_violations;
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

        #[derive(Serialize)]
        struct DbProjectionSnapshot {
            threads: Vec<ThreadRecord>,
            turns: Vec<TurnRecord>,
            messages: Vec<MessageRecord>,
            tool_calls: Vec<ToolCallRecord>,
            violations: Vec<SecurityViolationRecord>,
        }
        let snap = DbProjectionSnapshot {
            threads,
            turns: all_turns,
            messages: all_messages,
            tool_calls: all_tool_calls,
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
                "SELECT turn_id, thread_id, trace_id, state, budget_json, spent_json,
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
                        row.get::<_, Option<String>>(6)?,
                        row.get::<_, Option<String>>(7)?,
                        row.get::<_, Option<String>>(8)?,
                        row.get::<_, Option<String>>(9)?,
                        row.get::<_, i64>(10)?,
                        row.get::<_, i64>(11)?,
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
            let tid = ev
                .thread_id
                .ok_or_else(|| StorageError::CorruptRow("ThreadCreated missing thread_id".into()))?;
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
                params![turn_id.to_string(), snippet, ev.occurred_at_ms, tid.to_string()],
            )?;
        }

        EventPayload::TurnStateChanged {
            turn_id,
            to,
            reason,
            ..
        } => {
            tx.execute(
                "UPDATE turns SET state = ?1, reason = ?2, updated_at_ms = ?3 WHERE turn_id = ?4",
                params![to.as_str(), reason, ev.occurred_at_ms, turn_id.to_string()],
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
            // Reserve tool call in turn spent_json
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

        EventPayload::SteeringInjected { .. }
        | EventPayload::WorkGraphNodeTransition { .. }
        | EventPayload::OutboxIntentStaged { .. }
        | EventPayload::ApprovalTransition { .. }
        | EventPayload::OutboxTransition { .. } => {}
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use meridian_kernel::{Effect, KernelInput};
    use meridian_types::CapabilityClass;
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
                text: "List pods in prod".into(),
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

        // Trigger a read-only tool call and an admitter denial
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

        let resp_meta = storage
            .put_cas_blob("text/markdown", b"Found pod `api-1` healthy.", 11_400)
            .unwrap();
        let o6 = Kernel::step(
            &mut state,
            KernelInput::LlmStepFinished {
                thread_id,
                turn_id,
                harness: HarnessKind::AgyStreamJson,
                model: "agy".into(),
                response_text: "Found pod `api-1` healthy.".into(),
                response_cas_hash: resp_meta.hash,
                input_tokens: 500,
                cached_input_tokens: 450,
                output_tokens: 15,
                cost_microdollars: 42,
                needs_continuation: false,
            },
            11_400,
        )
        .unwrap();
        storage.commit_events(&o6.events).unwrap();

        let hash_before = storage.compute_projection_hash().unwrap();
        let replayed_count = storage.rebuild_projections().unwrap();
        assert!(replayed_count >= 9);
        let hash_after = storage.compute_projection_hash().unwrap();
        assert_eq!(hash_before, hash_after);

        // Hydrate fresh KernelState from DB and assert identical canonical state hash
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
            // Drop storage abruptly without checkpoint_wal (simulating crash mid-turn)
        }

        // Reboot fresh instance
        let recovered_storage = Storage::open(dir.path()).unwrap();
        let mut recovered_state = KernelState::with_defaults(88);
        let count = recovered_storage
            .hydrate_kernel(&mut recovered_state)
            .unwrap();
        assert_eq!(count, 5);
        assert_eq!(recovered_state.messages[&thread_id].len(), 1);
        assert!(recovered_state.threads[&thread_id].active_turn_id.is_some());

        // Run CrashRecover -> active turn transitions cleanly to Interrupted, user message intact
        let rec = Kernel::step(&mut recovered_state, KernelInput::CrashRecover, 5_000).unwrap();
        recovered_storage.commit_events(&rec.events).unwrap();
        assert!(recovered_state.threads[&thread_id].active_turn_id.is_none());
        assert_eq!(
            recovered_storage.list_messages(thread_id).unwrap().len(),
            1
        );
    }
}
