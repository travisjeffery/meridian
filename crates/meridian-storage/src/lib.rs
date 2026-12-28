pub mod backup;
pub mod cas;

pub use backup::{
    BACKUP_DB_FILENAME, BACKUP_FORMAT_VERSION, BACKUP_MANIFEST_FILENAME, create_atomic_backup,
    verify_and_restore_backup,
};
pub use cas::{CasBlobMeta, CasError, CasStore};

use meridian_kernel::{
    CapabilityLeaseRecord, Kernel, KernelError, KernelState, MessageRecord, NotificationRecord,
    OutboxIntentRecord, SecurityViolationRecord, TaskEdgeRecord, TaskNodeRecord, ThreadRecord,
    ToolCallRecord, TurnRecord, merge_notification_answer_metadata,
};
use meridian_types::{
    ApprovalState, ArtifactId, ArtifactRecord, BackupManifest, BudgetEnvelope, BudgetUsage,
    CadenceId, CadenceRecord, CadenceSpec, CallId, CasHash, CasPointerStub, ChangedSourceRecord,
    CompactionId, CompactionNode, ConditionEvaluationResult, ConditionOrigin, DecisionCardPayload,
    DecisionDeliveryMode, DecisionDeliveryRecord, DecisionDeliveryStatus, DerivedDecisionOptions,
    DroppedReferenceRecord, EdgeCondition, EventActor, EventEnvelope, EventId, EventPayload,
    FeedbackId, FeedbackRecord, FeedbackSignalKind, HarnessKind, InboxExpiryOutcome,
    InboxExpiryRecord, LeaseId, MediaAttachmentRecord, MediaId, MediaKind, MessageId, ModelTier,
    NodeId, NodeKind, NotificationCounts, NotificationFilterState, NotificationId,
    NotificationTriageState, NotificationUrgency, OutboxIntentId, OutboxState, ProactiveRunId,
    ProactiveRunRecord, ReflectorProposalId, ReflectorProposalKind, ReflectorProposalRecord,
    ReflectorProposalStatus, SecurityLayer, SentinelId, SentinelRecord, SentinelSnooze,
    SentinelSpec, SourceStateObservation, ThreadId, ThreadTitleSource, TimestampMs, ToolState,
    TraceId, TurnId, TurnState, ValidityCondition, WatchId, WatchKind, WatchRecord, WatchSource,
    WatchStatus, WorkerState, derive_notification_target, format_rfc3339_utc_ms,
    is_notification_effectively_active, is_snooze_expired, parse_target_key,
};
use rusqlite::{Connection, OpenFlags, OptionalExtension, Transaction, params};
use serde::{Deserialize, Serialize};
use smallvec::SmallVec;
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use thiserror::Error;

const INITIAL_SCHEMA_SQL: &str = include_str!("../../../migrations/0001_initial.sql");
const SPRINT2_SCHEMA_SQL: &str = include_str!("../../../migrations/0002_sprint2.sql");
const SPRINT3_SCHEMA_SQL: &str = include_str!("../../../migrations/0003_sprint3.sql");
const SPRINT4_SCHEMA_SQL: &str = include_str!("../../../migrations/0004_sprint4.sql");
const WATCHES_SCHEMA_SQL: &str = include_str!("../../../migrations/0005_watches.sql");
const WATCH_FOLLOWUPS_SCHEMA_SQL: &str =
    include_str!("../../../migrations/0006_watch_followups.sql");
const MEDIA_ATTACHMENTS_SCHEMA_SQL: &str =
    include_str!("../../../migrations/0007_media_attachments.sql");
const NOTIFICATION_TRIAGE_SCHEMA_SQL: &str =
    include_str!("../../../migrations/0008_notification_triage.sql");
const THREAD_TITLE_SOURCE_SCHEMA_SQL: &str =
    include_str!("../../../migrations/0009_thread_title_source.sql");
const DECISION_INBOX_SCHEMA_SQL: &str = include_str!("../../../migrations/0010_decision_inbox.sql");
const DECISION_FOLLOWUPS_SCHEMA_SQL: &str =
    include_str!("../../../migrations/0011_decision_followups.sql");
const TURN_RELIABILITY_SCHEMA_SQL: &str =
    include_str!("../../../migrations/0012_turn_reliability.sql");
const INBOX_EXPIRY_SCHEMA_SQL: &str = include_str!("../../../migrations/0013_inbox_expiry.sql");
const READER_POOL_SIZE: usize = 8;

const NOTIFICATION_SELECT_SQL: &str =
    "SELECT notification_id, urgency, channel, title, body, route, dedup_key, status, created_at_ms,
            triage_state, snoozed_until, resolved_at, target_key, target_kind, target_id,
            watch_id, thread_id, occurrence_count, last_seen_at, metadata_json
     FROM notifications_log";

const WATCH_SELECT_SQL: &str =
    "SELECT watch_id, kind, target, thread_id, source, label, title, created_at_ms,
            expires_at_ms, poll_interval_secs, last_polled_at_ms, last_state,
            last_notified_state, status, options_json, last_summary, last_error,
            consecutive_errors, error_notified, updated_at_ms,
            follow_up_prompt, follow_up_on_json, follow_up_thread_id,
            follow_up_max_runs, follow_up_runs_count,
            follow_up_last_triggered_at_ms, follow_up_last_run_id
     FROM watches";

#[derive(Debug, Clone)]
pub struct CreateWatchInput {
    pub kind: WatchKind,
    pub target: String,
    pub thread_id: Option<ThreadId>,
    pub source: WatchSource,
    pub label: Option<String>,
    pub title: Option<String>,
    pub poll_interval_secs: u64,
    pub expires_at_ms: TimestampMs,
    pub options_json: String,
    pub now_ms: TimestampMs,
    pub follow_up_prompt: Option<String>,
    pub follow_up_on: Vec<String>,
    pub follow_up_thread_id: Option<ThreadId>,
    pub follow_up_max_runs: u32,
}

#[derive(Debug, Clone)]
pub struct WatchPollObservationUpdate {
    pub watch_id: WatchId,
    pub last_polled_at_ms: TimestampMs,
    pub state_key: String,
    pub should_notify_observation: bool,
    pub is_terminal: bool,
    pub title: Option<String>,
    pub last_summary: Option<String>,
    pub matches_follow_up_trigger: bool,
    pub updated_at_ms: TimestampMs,
}

#[derive(Debug, Clone)]
pub struct WatchPollApplyResult {
    pub watch: WatchRecord,
    pub prev_state: String,
    pub should_notify: bool,
    pub follow_up_claimed: bool,
}

#[derive(Debug, Clone)]
pub struct WatchPollUpdate {
    pub watch_id: WatchId,
    pub last_polled_at_ms: TimestampMs,
    pub last_state: String,
    pub last_notified_state: Option<String>,
    pub status: WatchStatus,
    pub title: Option<String>,
    pub last_summary: Option<String>,
    pub last_error: Option<String>,
    pub consecutive_errors: u32,
    pub error_notified: bool,
    pub updated_at_ms: TimestampMs,
}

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
    #[error(
        "refusing to open live data dir {data_dir} from development/test binary {exe}; pass an isolated --data-dir (or set MERIDIAN_ALLOW_LIVE_DATA_DIR=1 to override)"
    )]
    LiveDataDirRefused { data_dir: String, exe: String },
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

/// Persisted FIFO entry for a user message queued behind an active background turn on a thread.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueuedMessageRecord {
    pub queue_id: String,
    pub thread_id: ThreadId,
    pub text: String,
    pub media_ids: Vec<String>,
    pub harness_override: Option<HarnessKind>,
    pub device_id: String,
    pub status: String,
    pub turn_id: Option<TurnId>,
    pub created_at_ms: TimestampMs,
    pub updated_at_ms: TimestampMs,
}

/// Persisted per-(thread_id, external_conv_id) tracker of context hashes already delivered to a
/// resumed harness conversation so unchanged context is not resent and new/changed context always is.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct ConversationContextDelivery {
    pub thread_id: String,
    pub external_conv_id: String,
    pub harness_kind: String,
    pub system_prompt_hash: Option<String>,
    pub role_prompt_hash: Option<String>,
    pub skill_hashes: std::collections::BTreeMap<String, String>,
    pub pinned_claim_hashes: std::collections::BTreeSet<String>,
    pub memory_hashes: std::collections::BTreeSet<String>,
    pub mounted_tool_hashes: std::collections::BTreeMap<String, String>,
    pub updated_at_ms: TimestampMs,
}

/// Disables SQLite global `SQLITE_CONFIG_MEMSTATUS` accounting before the first connection opens.
/// Removes global `SQLITE_MUTEX_STATIC_MEM` contention so multi-threaded `:memory:` DST scales
/// linearly across all CPU cores. Safe no-op if SQLite was already initialized.
pub fn configure_sqlite_for_parallel_dst() {
    unsafe {
        let _ = rusqlite::ffi::sqlite3_config(rusqlite::ffi::SQLITE_CONFIG_MEMSTATUS, 0);
    }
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

/// Environment variable that lets a binary built inside a Cargo target/ tree open the
/// live production data directory on purpose.
pub const ALLOW_LIVE_DATA_DIR_ENV: &str = "MERIDIAN_ALLOW_LIVE_DATA_DIR";

/// Refuses to open the live production data directory (~/.local/share/meridian, or
/// XDG_DATA_HOME/meridian) from any binary that runs out of a Cargo build tree
/// (target/debug, target/release, test binaries under target/*/deps).
///
/// Storage::open applies pending migrations, so a dev build of meridiand/mrd, a
/// cargo test binary, or a manual dev server that falls back to the default data dir
/// (the live config ~/.config/meridian/meridian.toml points at the live dir) would
/// otherwise migrate the production database before the change is reviewed and deployed.
/// Installed binaries (~/.local/bin/meridiand, ~/.local/bin/mrd) are unaffected.
pub fn guard_live_data_dir(data_dir: &Path) -> Result<(), StorageError> {
    let allow = std::env::var_os(ALLOW_LIVE_DATA_DIR_ENV).is_some_and(|v| v == "1");
    if allow {
        return Ok(());
    }
    let Some(exe) = std::env::current_exe().ok() else {
        return Ok(());
    };
    if !executable_runs_from_cargo_target_dir(&exe) {
        return Ok(());
    }
    for live in live_data_dir_candidates() {
        if same_path(data_dir, &live) {
            return Err(StorageError::LiveDataDirRefused {
                data_dir: data_dir.display().to_string(),
                exe: exe.display().to_string(),
            });
        }
    }
    Ok(())
}

fn executable_runs_from_cargo_target_dir(exe: &Path) -> bool {
    let comps: Vec<String> = exe
        .components()
        .map(|c| c.as_os_str().to_string_lossy().into_owned())
        .collect();
    let has_target = comps.iter().any(|c| c == "target");
    let profile_dir = comps
        .windows(2)
        .any(|w| w[0] == "target" && matches!(w[1].as_str(), "debug" | "release"));
    profile_dir || (has_target && comps.iter().any(|c| c == "deps"))
}

fn live_data_dir_candidates() -> Vec<PathBuf> {
    let mut out = Vec::new();
    if let Some(home) = std::env::var_os("HOME").filter(|h| !h.is_empty()) {
        out.push(PathBuf::from(home).join(".local/share/meridian"));
    }
    if let Some(xdg) = std::env::var_os("XDG_DATA_HOME").filter(|x| !x.is_empty()) {
        out.push(PathBuf::from(xdg).join("meridian"));
    }
    out
}

fn normalize_path(path: &Path) -> PathBuf {
    if let Ok(c) = std::fs::canonicalize(path) {
        return c;
    }
    // The directory may not exist yet; canonicalize the nearest existing ancestor.
    let mut rest = Vec::new();
    let mut cur = path.to_path_buf();
    while let Some(parent) = cur.parent().map(Path::to_path_buf) {
        if let Some(name) = cur.file_name() {
            rest.push(name.to_os_string());
        }
        if let Ok(c) = std::fs::canonicalize(&parent) {
            let mut out = c;
            for name in rest.iter().rev() {
                out.push(name);
            }
            return out;
        }
        cur = parent;
    }
    path.to_path_buf()
}

fn same_path(a: &Path, b: &Path) -> bool {
    let a_abs = if a.is_absolute() {
        a.to_path_buf()
    } else {
        std::env::current_dir()
            .map(|d| d.join(a))
            .unwrap_or_else(|_| a.to_path_buf())
    };
    normalize_path(&a_abs) == normalize_path(b)
}

impl Storage {
    /// Opens (or creates) a durable file-backed SQLite WAL database + CAS store under `data_dir`.
    pub fn open(data_dir: impl AsRef<Path>) -> Result<Self, StorageError> {
        let data_dir = data_dir.as_ref();
        guard_live_data_dir(data_dir)?;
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

    /// Opens an in-memory SQLite database backed by an exact-parity in-memory CAS store (ideal for fast DST).
    pub fn open_in_memory(_cas_dir: impl AsRef<Path>) -> Result<Self, StorageError> {
        let cas = CasStore::open_in_memory();
        let writer = Connection::open_in_memory_with_flags(
            OpenFlags::SQLITE_OPEN_READ_WRITE
                | OpenFlags::SQLITE_OPEN_CREATE
                | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )?;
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

    /// Resets an in-memory storage instance back to an empty post-migration state for reusing
    /// a thread-local `:memory:` DB across sequential DST seeds without re-parsing DDL.
    pub fn reset_in_memory(&self) -> Result<(), StorageError> {
        if self.db_path.is_some() {
            return Err(StorageError::CorruptRow(
                "reset_in_memory cannot be called on file-backed Storage".into(),
            ));
        }
        let conn = self.writer.lock().expect("writer mutex poisoned");
        conn.execute_batch(
            "PRAGMA foreign_keys = OFF;
             DELETE FROM message_media_links;
             DELETE FROM media_attachments;
             DELETE FROM thread_queued_messages;
             DELETE FROM conversation_context_deliveries;
             DELETE FROM reflector_proposals;
             DELETE FROM feedback_signals;
             DELETE FROM artifacts;
             DELETE FROM notifications_log;
             DELETE FROM capability_leases;
             DELETE FROM outbox_intents;
             DELETE FROM task_edges;
             DELETE FROM task_nodes;
             DELETE FROM security_violations;
             DELETE FROM compaction_nodes;
             DELETE FROM tool_calls;
             DELETE FROM messages;
             DELETE FROM turns;
             DELETE FROM threads;
             DELETE FROM event_causal_edges;
             DELETE FROM events;
             DELETE FROM cas_blobs;
             DELETE FROM sqlite_sequence;
             PRAGMA foreign_keys = ON;",
        )?;
        self.cas.clear_in_memory();
        Ok(())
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

    /// Resolves a full 64-char hex BLAKE3 digest or an unambiguous `>= 8`-char hex prefix from `cas_blobs`.
    pub fn resolve_cas_prefix(&self, hex_prefix: &str) -> Result<Option<CasHash>, StorageError> {
        let clean = hex_prefix.trim().to_ascii_lowercase();
        if clean.len() == 64 {
            if let Ok(h) = CasHash::from_hex(&clean) {
                if self.cas.exists(&h) {
                    return Ok(Some(h));
                }
            }
        }
        let like_pat = format!("{clean}%");
        self.with_reader(|conn| {
            let mut stmt = conn.prepare(
                "SELECT blake3_hex FROM cas_blobs WHERE blake3_hex LIKE ?1 ORDER BY blake3_hex ASC LIMIT 2",
            )?;
            let matches = stmt
                .query_map(params![like_pat], |r| r.get::<_, String>(0))?
                .collect::<Result<Vec<_>, _>>()?;
            if matches.len() == 1 {
                let h = CasHash::from_hex(&matches[0])
                    .map_err(|e| StorageError::CorruptRow(format!("cas_hash: {e}")))?;
                Ok(Some(h))
            } else {
                Ok(None)
            }
        })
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
            "DELETE FROM reflector_proposals;
             DELETE FROM feedback_signals;
             DELETE FROM artifacts;
             DELETE FROM notifications_log;
             DELETE FROM capability_leases;
             DELETE FROM outbox_intents;
             DELETE FROM task_edges;
             DELETE FROM task_nodes;
             DELETE FROM security_violations;
             DELETE FROM compaction_nodes;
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
        let mut all_compactions = Vec::new();
        for th in &threads {
            all_turns.extend(self.list_turns(th.thread_id)?);
            all_messages.extend(self.list_messages(th.thread_id)?);
            all_tool_calls.extend(self.list_tool_calls_for_thread(th.thread_id)?);
            all_compactions.extend(self.list_compaction_nodes(th.thread_id)?);
        }
        let violations = self.list_security_violations()?;
        let outbox_intents = self.list_outbox_intents(None)?;
        let capability_leases = self.list_capability_leases()?;
        let task_nodes = self.list_task_nodes(None)?;
        let task_edges = self.list_task_edges(None)?;
        let notifications = self.list_notifications(10_000)?;
        let artifacts = self.list_artifacts(None)?;
        let feedback_signals = self.list_feedback_signals(None, 10_000)?;
        let reflector_proposals = self.list_reflector_proposals(None)?;

        #[derive(Serialize)]
        struct DbProjectionSnapshot {
            threads: Vec<ThreadRecord>,
            turns: Vec<TurnRecord>,
            messages: Vec<MessageRecord>,
            tool_calls: Vec<ToolCallRecord>,
            compactions: Vec<CompactionNode>,
            outbox_intents: Vec<OutboxIntentRecord>,
            capability_leases: Vec<CapabilityLeaseRecord>,
            task_nodes: Vec<TaskNodeRecord>,
            task_edges: Vec<TaskEdgeRecord>,
            notifications: Vec<NotificationRecord>,
            artifacts: Vec<ArtifactRecord>,
            feedback_signals: Vec<FeedbackRecord>,
            reflector_proposals: Vec<ReflectorProposalRecord>,
            violations: Vec<SecurityViolationRecord>,
        }
        let snap = DbProjectionSnapshot {
            threads,
            turns: all_turns,
            messages: all_messages,
            tool_calls: all_tool_calls,
            compactions: all_compactions,
            outbox_intents,
            capability_leases,
            task_nodes,
            task_edges,
            notifications,
            artifacts,
            feedback_signals,
            reflector_proposals,
            violations,
        };
        let bytes = serde_json::to_vec(&snap)?;
        Ok(CasHash::from_bytes(&bytes))
    }

    pub fn list_threads(&self, include_archived: bool) -> Result<Vec<ThreadRecord>, StorageError> {
        self.with_reader(|conn| {
            let sql = if include_archived {
                "SELECT thread_id, title, title_source, default_tier, harness_kind, external_conv_id, mounted_tools_json,
                        mounted_skills_json, active_turn_id, last_stream_seq, created_at_ms, updated_at_ms, archived
                 FROM threads ORDER BY thread_id ASC"
            } else {
                "SELECT thread_id, title, title_source, default_tier, harness_kind, external_conv_id, mounted_tools_json,
                        mounted_skills_json, active_turn_id, last_stream_seq, created_at_ms, updated_at_ms, archived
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
                        row.get::<_, String>(4)?,
                        row.get::<_, Option<String>>(5)?,
                        row.get::<_, String>(6)?,
                        row.get::<_, String>(7)?,
                        row.get::<_, Option<String>>(8)?,
                        row.get::<_, i64>(9)?,
                        row.get::<_, i64>(10)?,
                        row.get::<_, i64>(11)?,
                        row.get::<_, i64>(12)?,
                    ))
                })?
                .collect::<Result<Vec<_>, _>>()?;

            let mut out = Vec::with_capacity(rows.len());
            for (
                tid_s,
                title,
                title_source_s,
                tier_s,
                harness_s,
                ext_conv,
                mounted_json,
                skills_json,
                active_turn_s,
                last_stream_seq,
                created_at_ms,
                updated_at_ms,
                archived,
            ) in rows
            {
                let thread_id = ThreadId::from_str(&tid_s)
                    .map_err(|e| StorageError::CorruptRow(format!("thread_id: {e}")))?;
                let title_source =
                    ThreadTitleSource::from_db_str(&title_source_s).unwrap_or_default();
                let default_tier: ModelTier = serde_json::from_str(&format!("\"{tier_s}\""))?;
                let harness_kind: HarnessKind = serde_json::from_str(&format!("\"{harness_s}\""))?;
                let mounted_tools: Vec<String> = serde_json::from_str(&mounted_json)?;
                let mounted_skills: Vec<String> = serde_json::from_str(&skills_json)?;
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
                    title_source,
                    default_tier,
                    harness_kind,
                    external_conversation_id: ext_conv,
                    mounted_tools,
                    mounted_skills,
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
                        prefix_hash_t0, prefix_hash_t1, prefix_hash_t2, reason,
                        backgrounded, backgrounded_at_ms, worker_pgid, started_at_ms, updated_at_ms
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
                        row.get::<_, Option<i64>>(12)?,
                        row.get::<_, Option<i64>>(13)?,
                        row.get::<_, i64>(14)?,
                        row.get::<_, i64>(15)?,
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
                backgrounded,
                backgrounded_at_ms,
                worker_pgid,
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
                    backgrounded: backgrounded != 0,
                    backgrounded_at_ms,
                    worker_pgid,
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
                stmt.query_map([], map_fn)?.collect::<Result<Vec<_>, _>>()?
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
                let parent_node_id =
                    match pid_s {
                        Some(s) => Some(NodeId::from_str(&s).map_err(|e| {
                            StorageError::CorruptRow(format!("parent_node_id: {e}"))
                        })?),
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
                stmt.query_map([], map_fn)?.collect::<Result<Vec<_>, _>>()?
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

    pub fn list_notifications(
        &self,
        limit: usize,
    ) -> Result<Vec<NotificationRecord>, StorageError> {
        self.with_reader(|conn| {
            let sql = format!(
                "{NOTIFICATION_SELECT_SQL}
                 ORDER BY created_at_ms ASC, notification_id ASC
                 LIMIT ?1"
            );
            let mut stmt = conn.prepare(&sql)?;
            let rows = stmt
                .query_map(params![limit as i64], read_notification_raw_row)?
                .collect::<Result<Vec<_>, _>>()?;
            let mut out = Vec::with_capacity(rows.len());
            for raw in rows {
                out.push(decode_notification_row(raw)?);
            }
            Ok(out)
        })
    }

    pub fn upsert_decision_followup(&self, row: &DecisionFollowupRow) -> Result<(), StorageError> {
        let conn = self.writer.lock().expect("writer mutex poisoned");
        conn.execute(
            "INSERT INTO decision_answer_followups
                (notification_id, task_id, status, intent_id, error_text, answer_text, dismissed, created_at_ms, updated_at_ms)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)
             ON CONFLICT(notification_id) DO UPDATE SET
                task_id = excluded.task_id,
                status = excluded.status,
                intent_id = excluded.intent_id,
                error_text = excluded.error_text,
                answer_text = excluded.answer_text,
                dismissed = excluded.dismissed,
                updated_at_ms = excluded.updated_at_ms",
            params![
                row.notification_id,
                row.task_id,
                row.status,
                row.intent_id,
                row.error_text,
                row.answer_text,
                row.dismissed as i64,
                row.created_at_ms,
                row.updated_at_ms
            ],
        )?;
        Ok(())
    }

    pub fn get_decision_followup(
        &self,
        notification_id: &str,
    ) -> Result<Option<DecisionFollowupRow>, StorageError> {
        self.with_reader(|conn| {
            let row = conn
                .query_row(
                    "SELECT notification_id, task_id, status, intent_id, error_text, answer_text, dismissed, created_at_ms, updated_at_ms
                     FROM decision_answer_followups WHERE notification_id = ?1",
                    params![notification_id],
                    read_followup_row,
                )
                .optional()?;
            Ok(row)
        })
    }

    pub fn list_decision_followups(&self) -> Result<Vec<DecisionFollowupRow>, StorageError> {
        self.with_reader(|conn| {
            let mut stmt = conn.prepare(
                "SELECT notification_id, task_id, status, intent_id, error_text, answer_text, dismissed, created_at_ms, updated_at_ms
                 FROM decision_answer_followups ORDER BY created_at_ms ASC",
            )?;
            let rows = stmt
                .query_map([], read_followup_row)?
                .collect::<Result<Vec<_>, _>>()?;
            Ok(rows)
        })
    }

    pub fn get_github_pr_state_cache(
        &self,
        pr_key: &str,
    ) -> Result<Option<GithubPrStateCacheRow>, StorageError> {
        self.with_reader(|conn| {
            let row = conn
                .query_row(
                    "SELECT state, merged, head_sha, fetched_at_ms FROM github_pr_state_cache WHERE pr_key = ?1",
                    params![pr_key],
                    |r| {
                        Ok((
                            r.get::<_, String>(0)?,
                            r.get::<_, i64>(1)? != 0,
                            r.get::<_, Option<String>>(2)?,
                            r.get::<_, i64>(3)?,
                        ))
                    },
                )
                .optional()?;
            Ok(row)
        })
    }

    pub fn put_github_pr_state_cache(
        &self,
        pr_key: &str,
        state: &str,
        merged: bool,
        head_sha: Option<&str>,
        fetched_at_ms: i64,
    ) -> Result<(), StorageError> {
        let conn = self.writer.lock().expect("writer mutex poisoned");
        conn.execute(
            "INSERT INTO github_pr_state_cache (pr_key, state, merged, head_sha, fetched_at_ms)
             VALUES (?1, ?2, ?3, ?4, ?5)
             ON CONFLICT(pr_key) DO UPDATE SET
                state = excluded.state,
                merged = excluded.merged,
                head_sha = excluded.head_sha,
                fetched_at_ms = excluded.fetched_at_ms",
            params![pr_key, state, merged as i64, head_sha, fetched_at_ms],
        )?;
        Ok(())
    }

    // =========================================================================
    // Generic Decision Inbox Auto-Expiry State, Source Cache & Model-Check Log
    // =========================================================================

    pub fn get_inbox_expiry_state(
        &self,
        notification_id: &str,
    ) -> Result<Option<InboxExpiryRecord>, StorageError> {
        self.with_reader(|conn| {
            let row = conn
                .query_row(
                    "SELECT notification_id, conditions_json, conditions_source, inferred_from_hash,
                            outcome, evaluations_json, auto_cleared, clear_reason, cleared_at_ms,
                            undone_at_ms, undo_state_fingerprint, undo_suppressed_until_ms,
                            dropped_references_json, partial_resolution_note,
                            changed_sources_json, refreshed_for_change_hash,
                            stale_on_answer_reason, stale_on_answer_at_ms,
                            last_model_check_at_ms, last_model_check_context_hash,
                            last_model_check_verdict, last_model_check_reason,
                            last_evaluated_at_ms, updated_at_ms
                     FROM inbox_expiry_state
                     WHERE notification_id = ?1",
                    params![notification_id],
                    read_inbox_expiry_row,
                )
                .optional()?;
            match row {
                Some(raw) => Ok(Some(decode_inbox_expiry_row(raw)?)),
                None => Ok(None),
            }
        })
    }

    pub fn list_inbox_expiry_states(
        &self,
        ids: &[NotificationId],
    ) -> Result<HashMap<String, InboxExpiryRecord>, StorageError> {
        if ids.is_empty() {
            return Ok(HashMap::new());
        }
        let wanted: HashSet<String> = ids.iter().map(|id| id.to_string()).collect();
        self.with_reader(|conn| {
            let mut stmt = conn.prepare(
                "SELECT notification_id, conditions_json, conditions_source, inferred_from_hash,
                        outcome, evaluations_json, auto_cleared, clear_reason, cleared_at_ms,
                        undone_at_ms, undo_state_fingerprint, undo_suppressed_until_ms,
                        dropped_references_json, partial_resolution_note,
                        changed_sources_json, refreshed_for_change_hash,
                        stale_on_answer_reason, stale_on_answer_at_ms,
                        last_model_check_at_ms, last_model_check_context_hash,
                        last_model_check_verdict, last_model_check_reason,
                        last_evaluated_at_ms, updated_at_ms
                 FROM inbox_expiry_state",
            )?;
            let rows = stmt
                .query_map([], read_inbox_expiry_row)?
                .collect::<Result<Vec<_>, _>>()?;
            let mut out = HashMap::new();
            for raw in rows {
                if wanted.contains(&raw.notification_id) {
                    let rec = decode_inbox_expiry_row(raw)?;
                    out.insert(rec.notification_id.clone(), rec);
                }
            }
            Ok(out)
        })
    }

    pub fn list_auto_cleared_inbox_expiry_states(
        &self,
    ) -> Result<Vec<InboxExpiryRecord>, StorageError> {
        self.with_reader(|conn| {
            let mut stmt = conn.prepare(
                "SELECT notification_id, conditions_json, conditions_source, inferred_from_hash,
                        outcome, evaluations_json, auto_cleared, clear_reason, cleared_at_ms,
                        undone_at_ms, undo_state_fingerprint, undo_suppressed_until_ms,
                        dropped_references_json, partial_resolution_note,
                        changed_sources_json, refreshed_for_change_hash,
                        stale_on_answer_reason, stale_on_answer_at_ms,
                        last_model_check_at_ms, last_model_check_context_hash,
                        last_model_check_verdict, last_model_check_reason,
                        last_evaluated_at_ms, updated_at_ms
                 FROM inbox_expiry_state
                 WHERE auto_cleared = 1
                 ORDER BY COALESCE(cleared_at_ms, updated_at_ms) DESC, notification_id DESC",
            )?;
            let rows = stmt
                .query_map([], read_inbox_expiry_row)?
                .collect::<Result<Vec<_>, _>>()?;
            let mut out = Vec::with_capacity(rows.len());
            for raw in rows {
                out.push(decode_inbox_expiry_row(raw)?);
            }
            Ok(out)
        })
    }

    pub fn upsert_inbox_expiry_state(&self, row: &InboxExpiryRecord) -> Result<(), StorageError> {
        let conditions_json = serde_json::to_string(&row.conditions)?;
        let evaluations_json = serde_json::to_string(&row.evaluations)?;
        let dropped_references_json = serde_json::to_string(&row.dropped_references)?;
        let changed_sources_json = serde_json::to_string(&row.changed_sources)?;
        let conn = self.writer.lock().expect("writer mutex poisoned");
        conn.execute(
            "INSERT INTO inbox_expiry_state (
                notification_id, conditions_json, conditions_source, inferred_from_hash,
                outcome, evaluations_json, auto_cleared, clear_reason, cleared_at_ms,
                undone_at_ms, undo_state_fingerprint, undo_suppressed_until_ms,
                dropped_references_json, partial_resolution_note,
                changed_sources_json, refreshed_for_change_hash,
                stale_on_answer_reason, stale_on_answer_at_ms,
                last_model_check_at_ms, last_model_check_context_hash,
                last_model_check_verdict, last_model_check_reason,
                last_evaluated_at_ms, updated_at_ms
             ) VALUES (
                ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12,
                ?13, ?14, ?15, ?16, ?17, ?18, ?19, ?20, ?21, ?22, ?23, ?24
             )
             ON CONFLICT(notification_id) DO UPDATE SET
                conditions_json = excluded.conditions_json,
                conditions_source = excluded.conditions_source,
                inferred_from_hash = excluded.inferred_from_hash,
                outcome = excluded.outcome,
                evaluations_json = excluded.evaluations_json,
                auto_cleared = excluded.auto_cleared,
                clear_reason = excluded.clear_reason,
                cleared_at_ms = excluded.cleared_at_ms,
                undone_at_ms = excluded.undone_at_ms,
                undo_state_fingerprint = excluded.undo_state_fingerprint,
                undo_suppressed_until_ms = excluded.undo_suppressed_until_ms,
                dropped_references_json = excluded.dropped_references_json,
                partial_resolution_note = excluded.partial_resolution_note,
                changed_sources_json = excluded.changed_sources_json,
                refreshed_for_change_hash = excluded.refreshed_for_change_hash,
                stale_on_answer_reason = excluded.stale_on_answer_reason,
                stale_on_answer_at_ms = excluded.stale_on_answer_at_ms,
                last_model_check_at_ms = excluded.last_model_check_at_ms,
                last_model_check_context_hash = excluded.last_model_check_context_hash,
                last_model_check_verdict = excluded.last_model_check_verdict,
                last_model_check_reason = excluded.last_model_check_reason,
                last_evaluated_at_ms = excluded.last_evaluated_at_ms,
                updated_at_ms = excluded.updated_at_ms",
            params![
                row.notification_id,
                conditions_json,
                row.conditions_source.as_str(),
                row.inferred_from_hash,
                row.outcome.as_str(),
                evaluations_json,
                row.auto_cleared as i64,
                row.clear_reason,
                row.cleared_at_ms,
                row.undone_at_ms,
                row.undo_state_fingerprint,
                row.undo_suppressed_until_ms,
                dropped_references_json,
                row.partial_resolution_note,
                changed_sources_json,
                row.refreshed_for_change_hash,
                row.stale_on_answer_reason,
                row.stale_on_answer_at_ms,
                row.last_model_check_at_ms,
                row.last_model_check_context_hash,
                row.last_model_check_verdict,
                row.last_model_check_reason,
                row.last_evaluated_at_ms,
                row.updated_at_ms,
            ],
        )?;
        Ok(())
    }

    pub fn get_source_state_cache(
        &self,
        cache_key: &str,
    ) -> Result<Option<SourceStateObservation>, StorageError> {
        self.with_reader(|conn| {
            let raw: Option<String> = conn
                .query_row(
                    "SELECT observation_json FROM inbox_source_state_cache WHERE cache_key = ?1",
                    params![cache_key],
                    |r| r.get(0),
                )
                .optional()?;
            match raw {
                Some(json_str) => {
                    let obs: SourceStateObservation = serde_json::from_str(&json_str)
                        .map_err(|e| StorageError::CorruptRow(format!("observation_json: {e}")))?;
                    Ok(Some(obs))
                }
                None => Ok(None),
            }
        })
    }

    pub fn put_source_state_cache(
        &self,
        cache_key: &str,
        source_kind: &str,
        target: &str,
        obs: &SourceStateObservation,
    ) -> Result<(), StorageError> {
        let obs_json = serde_json::to_string(obs)?;
        let conn = self.writer.lock().expect("writer mutex poisoned");
        conn.execute(
            "INSERT INTO inbox_source_state_cache (cache_key, source_kind, target, observation_json, fetched_at_ms)
             VALUES (?1, ?2, ?3, ?4, ?5)
             ON CONFLICT(cache_key) DO UPDATE SET
                source_kind = excluded.source_kind,
                target = excluded.target,
                observation_json = excluded.observation_json,
                fetched_at_ms = excluded.fetched_at_ms",
            params![cache_key, source_kind, target, obs_json, obs.fetched_at_ms],
        )?;
        Ok(())
    }

    pub fn count_recent_inbox_model_checks(
        &self,
        since_ms: TimestampMs,
    ) -> Result<u32, StorageError> {
        self.with_reader(|conn| {
            let count: i64 = conn.query_row(
                "SELECT COUNT(*) FROM inbox_model_check_log WHERE checked_at_ms >= ?1",
                params![since_ms],
                |r| r.get(0),
            )?;
            Ok(count.max(0) as u32)
        })
    }

    pub fn record_inbox_model_check(
        &self,
        notification_id: &str,
        context_hash: &str,
        verdict: &str,
        reason: Option<&str>,
        model_name: Option<&str>,
        checked_at_ms: TimestampMs,
    ) -> Result<(), StorageError> {
        let conn = self.writer.lock().expect("writer mutex poisoned");
        conn.execute(
            "INSERT INTO inbox_model_check_log
                (notification_id, context_hash, verdict, reason, model_name, checked_at_ms)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            params![
                notification_id,
                context_hash,
                verdict,
                reason,
                model_name,
                checked_at_ms
            ],
        )?;
        Ok(())
    }

    pub fn get_notification(
        &self,
        notification_id: NotificationId,
    ) -> Result<Option<NotificationRecord>, StorageError> {
        self.with_reader(|conn| {
            let sql = format!("{NOTIFICATION_SELECT_SQL} WHERE notification_id = ?1");
            let raw = conn
                .query_row(
                    &sql,
                    params![notification_id.to_string()],
                    read_notification_raw_row,
                )
                .optional()?;
            match raw {
                Some(r) => Ok(Some(decode_notification_row(r)?)),
                None => Ok(None),
            }
        })
    }

    /// Returns the most recent collapsible (`open`, `snoozed`, `acknowledged`) notification
    /// matching `target_key`, if any.
    pub fn find_collapsible_notification_by_target(
        &self,
        target_key: &str,
    ) -> Result<Option<NotificationRecord>, StorageError> {
        self.with_reader(|conn| {
            let sql = format!(
                "{NOTIFICATION_SELECT_SQL}
                 WHERE target_key = ?1
                   AND triage_state IN ('open', 'snoozed', 'acknowledged')
                 ORDER BY created_at_ms DESC, notification_id DESC
                 LIMIT 1"
            );
            let raw = conn
                .query_row(&sql, params![target_key], read_notification_raw_row)
                .optional()?;
            match raw {
                Some(r) => Ok(Some(decode_notification_row(r)?)),
                None => Ok(None),
            }
        })
    }

    /// Lists notifications filtered by triage state (accounting for expired snoozes and
    /// auto-cleared expiry state at `now_ms`) ordered most-recently-seen first, together with
    /// global `NotificationCounts`.
    pub fn list_notifications_filtered(
        &self,
        filter: NotificationFilterState,
        limit: usize,
        now_ms: TimestampMs,
    ) -> Result<(Vec<NotificationRecord>, NotificationCounts), StorageError> {
        self.with_reader(|conn| {
            let auto_cleared_map: HashMap<String, i64> = {
                let mut stmt = conn.prepare(
                    "SELECT notification_id, COALESCE(cleared_at_ms, updated_at_ms)
                     FROM inbox_expiry_state
                     WHERE auto_cleared = 1",
                )?;
                stmt.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?)))?
                    .collect::<Result<HashMap<_, _>, _>>()?
            };

            let sql = format!(
                "{NOTIFICATION_SELECT_SQL}
                 ORDER BY COALESCE(last_seen_at, '') DESC, created_at_ms DESC, notification_id DESC"
            );
            let mut stmt = conn.prepare(&sql)?;
            let rows = stmt
                .query_map([], read_notification_raw_row)?
                .collect::<Result<Vec<_>, _>>()?;

            let mut counts = NotificationCounts::default();
            let mut filtered: Vec<(i64, NotificationRecord)> = Vec::new();
            let cap = limit.clamp(1, 500);

            for raw in rows {
                let rec = decode_notification_row(raw)?;
                let nid = rec.notification_id.to_string();
                let is_dismissed = rec.triage_state == NotificationTriageState::Dismissed;
                let is_resolved_bucket = matches!(
                    rec.triage_state,
                    NotificationTriageState::Resolved | NotificationTriageState::Dismissed
                );
                // Auto-clear is Meridian's own Inbox state. An answered card whose failed
                // follow-up kept it visible has triage_state = resolved, and auto-clearing it
                // must still move it into "Cleared automatically". Dismissed cards stay dismissed.
                let cleared_at = if !is_dismissed {
                    auto_cleared_map.get(&nid).copied()
                } else {
                    None
                };
                let is_auto_cleared = cleared_at.is_some();

                let eff_active = !is_auto_cleared
                    && is_notification_effectively_active(
                        rec.triage_state,
                        rec.snoozed_until.as_deref(),
                        now_ms,
                    );
                let is_active_snooze = !is_auto_cleared
                    && rec.triage_state == NotificationTriageState::Snoozed
                    && !is_notification_effectively_active(
                        rec.triage_state,
                        rec.snoozed_until.as_deref(),
                        now_ms,
                    );

                if is_auto_cleared {
                    counts.auto_cleared += 1;
                } else if eff_active {
                    counts.active += 1;
                } else if is_active_snooze {
                    counts.snoozed += 1;
                } else if is_resolved_bucket {
                    counts.resolved += 1;
                    if is_dismissed {
                        counts.dismissed += 1;
                    }
                }

                let matches = match filter {
                    NotificationFilterState::Active => eff_active,
                    NotificationFilterState::Snoozed => is_active_snooze,
                    NotificationFilterState::Resolved => is_resolved_bucket && !is_auto_cleared,
                    NotificationFilterState::Dismissed => is_dismissed,
                    NotificationFilterState::AutoCleared => is_auto_cleared,
                    NotificationFilterState::All => true,
                };
                if matches {
                    filtered.push((cleared_at.unwrap_or(rec.created_at_ms), rec));
                }
            }
            if filter == NotificationFilterState::AutoCleared {
                filtered.sort_by_key(|entry| std::cmp::Reverse(entry.0));
            }
            let out = filtered.into_iter().take(cap).map(|(_, r)| r).collect();
            Ok((out, counts))
        })
    }

    pub fn get_notification_counts(
        &self,
        now_ms: TimestampMs,
    ) -> Result<NotificationCounts, StorageError> {
        let (_, counts) =
            self.list_notifications_filtered(NotificationFilterState::All, 1, now_ms)?;
        Ok(counts)
    }

    /// Returns sets of currently active watch IDs and `(kind, target)` pairs for O(1) enrichment
    /// of notification cards with `watch_active`.
    pub fn active_watch_lookup(&self) -> Result<ActiveWatchLookup, StorageError> {
        self.with_reader(|conn| {
            let mut stmt =
                conn.prepare("SELECT watch_id, kind, target FROM watches WHERE status = 'active'")?;
            let rows = stmt
                .query_map([], |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, String>(2)?,
                    ))
                })?
                .collect::<Result<Vec<_>, _>>()?;
            let mut ids = HashSet::with_capacity(rows.len());
            let mut targets = HashSet::with_capacity(rows.len());
            for (wid, kind, target) in rows {
                ids.insert(wid);
                targets.insert((kind, target));
            }
            Ok((ids, targets))
        })
    }

    // =========================================================================
    // Decision Inbox Context Cache, Helium Options Cache & Delivery Audit
    // =========================================================================

    pub fn get_decision_context_cache(
        &self,
        target_key: &str,
    ) -> Result<Option<CachedDecisionContext>, StorageError> {
        self.with_reader(|conn| {
            let row = conn
                .query_row(
                    "SELECT target_key, content_hash, decision_json, source_kind, option_source,
                            fetched_at_ms, updated_at_ms
                     FROM decision_context_cache
                     WHERE target_key = ?1",
                    params![target_key],
                    |r| {
                        Ok((
                            r.get::<_, String>(0)?,
                            r.get::<_, String>(1)?,
                            r.get::<_, String>(2)?,
                            r.get::<_, String>(3)?,
                            r.get::<_, String>(4)?,
                            r.get::<_, i64>(5)?,
                            r.get::<_, i64>(6)?,
                        ))
                    },
                )
                .optional()?;
            let Some((
                target_key,
                content_hash,
                decision_json,
                source_kind,
                option_source,
                fetched_at_ms,
                updated_at_ms,
            )) = row
            else {
                return Ok(None);
            };
            let payload: DecisionCardPayload = serde_json::from_str(&decision_json)
                .map_err(|e| StorageError::CorruptRow(format!("decision_json: {e}")))?;
            Ok(Some(CachedDecisionContext {
                target_key,
                content_hash,
                payload,
                source_kind,
                option_source,
                fetched_at_ms,
                updated_at_ms,
            }))
        })
    }

    pub fn upsert_decision_context_cache(
        &self,
        target_key: &str,
        source_kind: &str,
        payload: &DecisionCardPayload,
        fetched_at_ms: TimestampMs,
        updated_at_ms: TimestampMs,
    ) -> Result<(), StorageError> {
        let decision_json = serde_json::to_string(payload)?;
        let option_source = match payload.option_source {
            Some(s) => s.as_str(),
            None => "none",
        };
        let conn = self.writer.lock().expect("writer mutex poisoned");
        conn.execute(
            "INSERT INTO decision_context_cache
             (target_key, content_hash, decision_json, source_kind, option_source, fetched_at_ms, updated_at_ms)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
             ON CONFLICT(target_key) DO UPDATE SET
                 content_hash = excluded.content_hash,
                 decision_json = excluded.decision_json,
                 source_kind = excluded.source_kind,
                 option_source = excluded.option_source,
                 fetched_at_ms = excluded.fetched_at_ms,
                 updated_at_ms = excluded.updated_at_ms",
            params![
                target_key,
                payload.content_hash,
                decision_json,
                source_kind,
                option_source,
                fetched_at_ms,
                updated_at_ms,
            ],
        )?;
        Ok(())
    }

    pub fn get_derived_decision_options(
        &self,
        content_hash: &str,
    ) -> Result<Option<DerivedDecisionOptions>, StorageError> {
        self.with_reader(|conn| {
            let raw: Option<String> = conn
                .query_row(
                    "SELECT options_json FROM decision_options_cache WHERE content_hash = ?1",
                    params![content_hash],
                    |r| r.get(0),
                )
                .optional()?;
            let Some(json_str) = raw else {
                return Ok(None);
            };
            let parsed: DerivedDecisionOptions = serde_json::from_str(&json_str)
                .map_err(|e| StorageError::CorruptRow(format!("options_json: {e}")))?;
            Ok(Some(parsed))
        })
    }

    pub fn upsert_derived_decision_options(
        &self,
        content_hash: &str,
        derived: &DerivedDecisionOptions,
        model_name: Option<&str>,
        now_ms: TimestampMs,
    ) -> Result<(), StorageError> {
        let options_json = serde_json::to_string(derived)?;
        let conn = self.writer.lock().expect("writer mutex poisoned");
        conn.execute(
            "INSERT INTO decision_options_cache
             (content_hash, options_json, model_name, created_at_ms)
             VALUES (?1, ?2, ?3, ?4)
             ON CONFLICT(content_hash) DO UPDATE SET
                 options_json = excluded.options_json,
                 model_name = excluded.model_name,
                 created_at_ms = excluded.created_at_ms",
            params![content_hash, options_json, model_name, now_ms],
        )?;
        Ok(())
    }

    pub fn get_notification_delivery(
        &self,
        notification_id: NotificationId,
    ) -> Result<Option<DecisionDeliveryRecord>, StorageError> {
        self.with_reader(|conn| {
            let row = conn
                .query_row(
                    "SELECT delivery_status, delivery_mode, target_ref, selected_option_id,
                            selected_option_label, answer_text, error_text, attempted_at, delivered_at
                     FROM notification_decision_deliveries
                     WHERE notification_id = ?1",
                    params![notification_id.to_string()],
                    read_delivery_row,
                )
                .optional()?;
            match row {
                Some(r) => Ok(Some(decode_delivery_row(r)?)),
                None => Ok(None),
            }
        })
    }

    pub fn list_notification_deliveries(
        &self,
        ids: &[NotificationId],
    ) -> Result<HashMap<NotificationId, DecisionDeliveryRecord>, StorageError> {
        if ids.is_empty() {
            return Ok(HashMap::new());
        }
        self.with_reader(|conn| {
            let mut stmt = conn.prepare(
                "SELECT notification_id, delivery_status, delivery_mode, target_ref,
                        selected_option_id, selected_option_label, answer_text,
                        error_text, attempted_at, delivered_at
                 FROM notification_decision_deliveries",
            )?;
            let wanted: HashSet<String> = ids.iter().map(ToString::to_string).collect();
            let rows = stmt
                .query_map([], |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        (
                            r.get::<_, String>(1)?,
                            r.get::<_, String>(2)?,
                            r.get::<_, Option<String>>(3)?,
                            r.get::<_, Option<String>>(4)?,
                            r.get::<_, Option<String>>(5)?,
                            r.get::<_, Option<String>>(6)?,
                            r.get::<_, Option<String>>(7)?,
                            r.get::<_, String>(8)?,
                            r.get::<_, Option<String>>(9)?,
                        ),
                    ))
                })?
                .collect::<Result<Vec<_>, _>>()?;
            let mut out = HashMap::new();
            for (id_s, raw) in rows {
                if wanted.contains(&id_s)
                    && let Ok(nid) = NotificationId::from_str(&id_s)
                {
                    out.insert(nid, decode_delivery_row(raw)?);
                }
            }
            Ok(out)
        })
    }

    /// Atomically claims an in-flight decision delivery slot for `notification_id`.
    /// Prevents concurrent double-submits from invoking Quartermaster write CLIs twice.
    pub fn begin_notification_delivery(
        &self,
        input: &BeginNotificationDeliveryInput,
    ) -> Result<DeliveryClaimResult, StorageError> {
        let mut conn = self.writer.lock().expect("writer mutex poisoned");
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;

        let existing = tx
            .query_row(
                "SELECT delivery_status, delivery_mode, target_ref, selected_option_id,
                        selected_option_label, answer_text, error_text, attempted_at, delivered_at,
                        content_hash, updated_at_ms
                 FROM notification_decision_deliveries
                 WHERE notification_id = ?1",
                params![input.notification_id.to_string()],
                |r| {
                    Ok((
                        (
                            r.get::<_, String>(0)?,
                            r.get::<_, String>(1)?,
                            r.get::<_, Option<String>>(2)?,
                            r.get::<_, Option<String>>(3)?,
                            r.get::<_, Option<String>>(4)?,
                            r.get::<_, Option<String>>(5)?,
                            r.get::<_, Option<String>>(6)?,
                            r.get::<_, String>(7)?,
                            r.get::<_, Option<String>>(8)?,
                        ),
                        r.get::<_, Option<String>>(9)?,
                        r.get::<_, i64>(10)?,
                    ))
                },
            )
            .optional()?;

        if let Some((raw_rec, existing_hash, updated_at_ms)) = existing {
            let decoded = decode_delivery_row(raw_rec)?;
            if decoded.status == DecisionDeliveryStatus::Delivered
                && (input.notification_is_resolved
                    || existing_hash.as_deref() == Some(input.content_hash.as_str()))
            {
                tx.commit()?;
                return Ok(DeliveryClaimResult::AlreadyDelivered(decoded));
            }
            if decoded.status == DecisionDeliveryStatus::Pending
                && input.now_ms.saturating_sub(updated_at_ms) < 60_000
            {
                tx.commit()?;
                return Ok(DeliveryClaimResult::InProgress);
            }
        }

        let attempted_at = format_rfc3339_utc_ms(input.now_ms);
        tx.execute(
            "INSERT INTO notification_decision_deliveries
             (notification_id, delivery_status, delivery_mode, target_ref, selected_option_id,
              selected_option_label, answer_text, formatted_payload, content_hash, error_text,
              attempted_at, delivered_at, updated_at_ms)
             VALUES (?1, 'pending', ?2, ?3, ?4, ?5, ?6, ?7, ?8, NULL, ?9, NULL, ?10)
             ON CONFLICT(notification_id) DO UPDATE SET
                 delivery_status = 'pending',
                 delivery_mode = excluded.delivery_mode,
                 target_ref = excluded.target_ref,
                 selected_option_id = excluded.selected_option_id,
                 selected_option_label = excluded.selected_option_label,
                 answer_text = excluded.answer_text,
                 formatted_payload = excluded.formatted_payload,
                 content_hash = excluded.content_hash,
                 error_text = NULL,
                 attempted_at = excluded.attempted_at,
                 delivered_at = NULL,
                 updated_at_ms = excluded.updated_at_ms",
            params![
                input.notification_id.to_string(),
                input.delivery_mode.as_str(),
                input.target_ref,
                input.selected_option_id,
                input.selected_option_label,
                input.answer_text,
                input.formatted_payload,
                input.content_hash,
                attempted_at,
                input.now_ms,
            ],
        )?;
        tx.commit()?;
        Ok(DeliveryClaimResult::Claimed)
    }

    /// Finalizes a claimed delivery slot (`delivered`, `failed`, or `fallback`).
    pub fn finish_notification_delivery(
        &self,
        input: &FinishNotificationDeliveryInput,
    ) -> Result<DecisionDeliveryRecord, StorageError> {
        let attempted_at = format_rfc3339_utc_ms(input.now_ms);
        let delivered_at = if input.status == DecisionDeliveryStatus::Delivered {
            Some(attempted_at.clone())
        } else {
            None
        };
        let conn = self.writer.lock().expect("writer mutex poisoned");
        conn.execute(
            "INSERT INTO notification_decision_deliveries
             (notification_id, delivery_status, delivery_mode, target_ref, selected_option_id,
              selected_option_label, answer_text, formatted_payload, content_hash, error_text,
              attempted_at, delivered_at, updated_at_ms)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)
             ON CONFLICT(notification_id) DO UPDATE SET
                 delivery_status = excluded.delivery_status,
                 delivery_mode = excluded.delivery_mode,
                 target_ref = excluded.target_ref,
                 selected_option_id = excluded.selected_option_id,
                 selected_option_label = excluded.selected_option_label,
                 answer_text = excluded.answer_text,
                 formatted_payload = excluded.formatted_payload,
                 content_hash = excluded.content_hash,
                 error_text = excluded.error_text,
                 attempted_at = excluded.attempted_at,
                 delivered_at = excluded.delivered_at,
                 updated_at_ms = excluded.updated_at_ms",
            params![
                input.notification_id.to_string(),
                input.status.as_str(),
                input.delivery_mode.as_str(),
                input.target_ref,
                input.selected_option_id,
                input.selected_option_label,
                input.answer_text,
                input.formatted_payload,
                input.content_hash,
                input.error_text,
                attempted_at,
                delivered_at,
                input.now_ms,
            ],
        )?;
        Ok(DecisionDeliveryRecord {
            status: input.status,
            mode: input.delivery_mode,
            target_ref: input.target_ref.clone(),
            selected_option_id: input.selected_option_id.clone(),
            selected_option_label: input.selected_option_label.clone(),
            answer_text: input.answer_text.clone(),
            error: input.error_text.clone(),
            attempted_at: Some(attempted_at),
            delivered_at,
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
            let status: String = conn.query_row("PRAGMA integrity_check;", [], |row| row.get(0))?;
            Ok(status)
        })
    }

    pub fn journal_mode(&self) -> Result<String, StorageError> {
        let conn = self.writer.lock().expect("writer mutex poisoned");
        let mode: String = conn.query_row("PRAGMA journal_mode;", [], |row| row.get(0))?;
        Ok(mode)
    }

    // =========================================================================
    // Sprint 3: Compaction Nodes, Cadences, Sentinels, Snoozes & Timing Wheel
    // =========================================================================

    pub fn list_compaction_nodes(
        &self,
        thread_id: ThreadId,
    ) -> Result<Vec<CompactionNode>, StorageError> {
        self.with_reader(|conn| {
            let mut stmt = conn.prepare(
                "SELECT compaction_id, thread_id, parent_compaction_id, span_start_seq, span_end_seq,
                        summary_cas_hash, summary_text, pointer_stubs_json, tokens_before, tokens_after, created_at_ms
                 FROM compaction_nodes WHERE thread_id = ?1 ORDER BY created_at_ms ASC, compaction_id ASC",
            )?;
            let rows = stmt
                .query_map(params![thread_id.to_string()], |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, Option<String>>(2)?,
                        r.get::<_, i64>(3)?,
                        r.get::<_, i64>(4)?,
                        r.get::<_, String>(5)?,
                        r.get::<_, String>(6)?,
                        r.get::<_, String>(7)?,
                        r.get::<_, i64>(8)?,
                        r.get::<_, i64>(9)?,
                        r.get::<_, i64>(10)?,
                    ))
                })?
                .collect::<Result<Vec<_>, _>>()?;
            let mut out = Vec::with_capacity(rows.len());
            for (
                cid_s,
                tid_s,
                parent_s,
                s_start,
                s_end,
                cas_s,
                summary_text,
                stubs_json,
                tok_before,
                tok_after,
                created_at_ms,
            ) in rows
            {
                let pointer_stubs: Vec<CasPointerStub> =
                    serde_json::from_str(&stubs_json).unwrap_or_default();
                out.push(CompactionNode {
                    compaction_id: CompactionId::from_str(&cid_s)
                        .map_err(|e| StorageError::CorruptRow(format!("compaction_id: {e}")))?,
                    thread_id: ThreadId::from_str(&tid_s)
                        .map_err(|e| StorageError::CorruptRow(format!("thread_id: {e}")))?,
                    parent_compaction_id: match parent_s {
                        Some(s) => Some(CompactionId::from_str(&s).map_err(|e| {
                            StorageError::CorruptRow(format!("parent_compaction_id: {e}"))
                        })?),
                        None => None,
                    },
                    span_start_seq: s_start.max(0) as u64,
                    span_end_seq: s_end.max(0) as u64,
                    summary_cas_hash: CasHash::from_hex(&cas_s)
                        .map_err(|e| StorageError::CorruptRow(format!("summary_cas_hash: {e}")))?,
                    summary_text,
                    pointer_stubs,
                    tokens_before: tok_before.max(0) as u64,
                    tokens_after: tok_after.max(0) as u64,
                    created_at_ms,
                });
            }
            Ok(out)
        })
    }

    pub fn upsert_cadence(
        &self,
        spec: &CadenceSpec,
        next_fire_at_ms: Option<TimestampMs>,
        last_run_at_ms: Option<TimestampMs>,
        last_status: Option<&str>,
    ) -> Result<(), StorageError> {
        let spec_json = serde_json::to_string(spec)?;
        let conn = self.writer.lock().expect("writer mutex poisoned");
        conn.execute(
            "INSERT INTO schedules (cadence_id, name, spec_json, enabled, next_fire_at_ms, last_run_at_ms, last_status)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
             ON CONFLICT(cadence_id) DO UPDATE SET
               name = excluded.name,
               spec_json = excluded.spec_json,
               enabled = excluded.enabled,
               next_fire_at_ms = excluded.next_fire_at_ms,
               last_run_at_ms = COALESCE(excluded.last_run_at_ms, schedules.last_run_at_ms),
               last_status = COALESCE(excluded.last_status, schedules.last_status)",
            params![
                spec.id.to_string(),
                spec.name,
                spec_json,
                if spec.enabled { 1i64 } else { 0i64 },
                next_fire_at_ms,
                last_run_at_ms,
                last_status,
            ],
        )?;
        Ok(())
    }

    pub fn list_cadences(&self) -> Result<Vec<CadenceRecord>, StorageError> {
        self.with_reader(|conn| {
            let mut stmt = conn.prepare(
                "SELECT spec_json, enabled, next_fire_at_ms, last_run_at_ms, last_status
                 FROM schedules ORDER BY name ASC",
            )?;
            let rows = stmt
                .query_map([], |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, i64>(1)?,
                        r.get::<_, Option<i64>>(2)?,
                        r.get::<_, Option<i64>>(3)?,
                        r.get::<_, Option<String>>(4)?,
                    ))
                })?
                .collect::<Result<Vec<_>, _>>()?;
            let mut out = Vec::with_capacity(rows.len());
            for (spec_json, enabled, next_fire, last_run, last_status) in rows {
                let mut spec: CadenceSpec = serde_json::from_str(&spec_json)?;
                spec.enabled = enabled != 0;
                out.push(CadenceRecord {
                    spec,
                    next_fire_at_ms: next_fire,
                    last_run_at_ms: last_run,
                    last_status,
                });
            }
            Ok(out)
        })
    }

    pub fn get_cadence(&self, id: CadenceId) -> Result<Option<CadenceRecord>, StorageError> {
        self.with_reader(|conn| {
            let row = conn
                .query_row(
                    "SELECT spec_json, enabled, next_fire_at_ms, last_run_at_ms, last_status
                     FROM schedules WHERE cadence_id = ?1",
                    params![id.to_string()],
                    |r| {
                        Ok((
                            r.get::<_, String>(0)?,
                            r.get::<_, i64>(1)?,
                            r.get::<_, Option<i64>>(2)?,
                            r.get::<_, Option<i64>>(3)?,
                            r.get::<_, Option<String>>(4)?,
                        ))
                    },
                )
                .optional()?;
            match row {
                Some((spec_json, enabled, next_fire, last_run, last_status)) => {
                    let mut spec: CadenceSpec = serde_json::from_str(&spec_json)?;
                    spec.enabled = enabled != 0;
                    Ok(Some(CadenceRecord {
                        spec,
                        next_fire_at_ms: next_fire,
                        last_run_at_ms: last_run,
                        last_status,
                    }))
                }
                None => Ok(None),
            }
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub fn upsert_sentinel(
        &self,
        spec: &SentinelSpec,
        watermark_json: &str,
        consecutive_hits: u32,
        cooldown_until_ms: TimestampMs,
        next_poll_at_ms: Option<TimestampMs>,
        stage1_polls: u64,
        stage2_triggers: u64,
        last_poll_at_ms: Option<TimestampMs>,
        last_summary: Option<&str>,
    ) -> Result<(), StorageError> {
        let spec_json = serde_json::to_string(spec)?;
        let conn = self.writer.lock().expect("writer mutex poisoned");
        conn.execute(
            "INSERT INTO sentinels
             (sentinel_id, name, spec_json, enabled, watermark_json, consecutive_hits, cooldown_until_ms,
              next_poll_at_ms, stage1_polls, stage2_triggers, last_poll_at_ms, last_summary)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12)
             ON CONFLICT(sentinel_id) DO UPDATE SET
               name = excluded.name,
               spec_json = excluded.spec_json,
               enabled = excluded.enabled,
               watermark_json = excluded.watermark_json,
               consecutive_hits = excluded.consecutive_hits,
               cooldown_until_ms = excluded.cooldown_until_ms,
               next_poll_at_ms = excluded.next_poll_at_ms,
               stage1_polls = excluded.stage1_polls,
               stage2_triggers = excluded.stage2_triggers,
               last_poll_at_ms = COALESCE(excluded.last_poll_at_ms, sentinels.last_poll_at_ms),
               last_summary = COALESCE(excluded.last_summary, sentinels.last_summary)",
            params![
                spec.id.to_string(),
                spec.name,
                spec_json,
                if spec.enabled { 1i64 } else { 0i64 },
                watermark_json,
                consecutive_hits as i64,
                cooldown_until_ms,
                next_poll_at_ms,
                stage1_polls as i64,
                stage2_triggers as i64,
                last_poll_at_ms,
                last_summary,
            ],
        )?;
        Ok(())
    }

    pub fn list_sentinels(&self, now_ms: TimestampMs) -> Result<Vec<SentinelRecord>, StorageError> {
        self.with_reader(|conn| {
            let mut stmt = conn.prepare(
                "SELECT sentinel_id, spec_json, enabled, watermark_json, consecutive_hits,
                        cooldown_until_ms, next_poll_at_ms, stage1_polls, stage2_triggers,
                        last_poll_at_ms, last_summary
                 FROM sentinels ORDER BY name ASC",
            )?;
            let rows = stmt
                .query_map([], |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, i64>(2)?,
                        r.get::<_, String>(3)?,
                        r.get::<_, i64>(4)?,
                        r.get::<_, i64>(5)?,
                        r.get::<_, Option<i64>>(6)?,
                        r.get::<_, i64>(7)?,
                        r.get::<_, i64>(8)?,
                        r.get::<_, Option<i64>>(9)?,
                        r.get::<_, Option<String>>(10)?,
                    ))
                })?
                .collect::<Result<Vec<_>, _>>()?;

            let mut snooze_stmt = conn.prepare(
                "SELECT MAX(snoozed_until_ms) FROM sentinel_snoozes
                 WHERE sentinel_id = ?1 AND dedup_key IS NULL AND snoozed_until_ms > ?2",
            )?;

            let mut out = Vec::with_capacity(rows.len());
            for (
                sid_s,
                spec_json,
                enabled,
                wm,
                hits,
                cool_until,
                next_poll,
                s1,
                s2,
                last_poll,
                last_summary,
            ) in rows
            {
                let mut spec: SentinelSpec = serde_json::from_str(&spec_json)?;
                spec.enabled = enabled != 0;
                let snoozed_until_ms: Option<i64> = snooze_stmt
                    .query_row(params![sid_s, now_ms], |r| r.get(0))
                    .optional()?
                    .flatten();
                out.push(SentinelRecord {
                    spec,
                    watermark_json: wm,
                    consecutive_hits: hits.max(0) as u32,
                    cooldown_until_ms: cool_until,
                    next_poll_at_ms: next_poll,
                    stage1_polls: s1.max(0) as u64,
                    stage2_triggers: s2.max(0) as u64,
                    last_poll_at_ms: last_poll,
                    last_summary,
                    snoozed_until_ms,
                });
            }
            Ok(out)
        })
    }

    pub fn get_sentinel(
        &self,
        id: SentinelId,
        now_ms: TimestampMs,
    ) -> Result<Option<SentinelRecord>, StorageError> {
        let all = self.list_sentinels(now_ms)?;
        Ok(all.into_iter().find(|s| s.spec.id == id))
    }

    pub fn upsert_sentinel_snooze(&self, snooze: &SentinelSnooze) -> Result<(), StorageError> {
        let conn = self.writer.lock().expect("writer mutex poisoned");
        conn.execute(
            "INSERT INTO sentinel_snoozes (snooze_key, sentinel_id, dedup_key, snoozed_until_ms, created_at_ms)
             VALUES (?1, ?2, ?3, ?4, ?5)
             ON CONFLICT(snooze_key) DO UPDATE SET snoozed_until_ms = excluded.snoozed_until_ms",
            params![
                snooze.snooze_key,
                snooze.sentinel_id.to_string(),
                snooze.dedup_key,
                snooze.snoozed_until_ms,
                snooze.created_at_ms,
            ],
        )?;
        Ok(())
    }

    pub fn record_proactive_run(&self, run: &ProactiveRunRecord) -> Result<(), StorageError> {
        let conn = self.writer.lock().expect("writer mutex poisoned");
        conn.execute(
            "INSERT INTO proactive_runs
             (run_id, source_kind, source_id, source_name, dry_run, triggered_stage2, status,
              summary, cost_microdollars, started_at_ms, finished_at_ms)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)",
            params![
                run.run_id.to_string(),
                run.source_kind,
                run.source_id,
                run.source_name,
                if run.dry_run { 1i64 } else { 0i64 },
                if run.triggered_stage2 { 1i64 } else { 0i64 },
                run.status,
                run.summary,
                run.cost_microdollars as i64,
                run.started_at_ms,
                run.finished_at_ms,
            ],
        )?;
        Ok(())
    }

    pub fn list_proactive_runs(
        &self,
        limit: usize,
    ) -> Result<Vec<ProactiveRunRecord>, StorageError> {
        self.with_reader(|conn| {
            let mut stmt = conn.prepare(
                "SELECT run_id, source_kind, source_id, source_name, dry_run, triggered_stage2,
                        status, summary, cost_microdollars, started_at_ms, finished_at_ms
                 FROM proactive_runs ORDER BY started_at_ms DESC LIMIT ?1",
            )?;
            let rows = stmt
                .query_map(params![limit as i64], |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, String>(2)?,
                        r.get::<_, String>(3)?,
                        r.get::<_, i64>(4)?,
                        r.get::<_, i64>(5)?,
                        r.get::<_, String>(6)?,
                        r.get::<_, String>(7)?,
                        r.get::<_, i64>(8)?,
                        r.get::<_, i64>(9)?,
                        r.get::<_, i64>(10)?,
                    ))
                })?
                .collect::<Result<Vec<_>, _>>()?;
            let mut out = Vec::with_capacity(rows.len());
            for (rid_s, sk, sid, sname, dr, s2, st, sum, cost, start_ms, end_ms) in rows {
                out.push(ProactiveRunRecord {
                    run_id: ProactiveRunId::from_str(&rid_s)
                        .map_err(|e| StorageError::CorruptRow(format!("run_id: {e}")))?,
                    source_kind: sk,
                    source_id: sid,
                    source_name: sname,
                    dry_run: dr != 0,
                    triggered_stage2: s2 != 0,
                    status: st,
                    summary: sum,
                    cost_microdollars: cost.max(0) as u64,
                    started_at_ms: start_ms,
                    finished_at_ms: end_ms,
                });
            }
            Ok(out)
        })
    }

    pub fn upsert_wheel_timer(
        &self,
        timer_key: &str,
        kind: &str,
        target_id: &str,
        fire_at_ms: TimestampMs,
        payload_json: &str,
        now_ms: TimestampMs,
    ) -> Result<(), StorageError> {
        let conn = self.writer.lock().expect("writer mutex poisoned");
        conn.execute(
            "INSERT INTO timing_wheel_timers (timer_key, kind, target_id, fire_at_ms, payload_json, created_at_ms)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)
             ON CONFLICT(timer_key) DO UPDATE SET
               kind = excluded.kind,
               target_id = excluded.target_id,
               fire_at_ms = excluded.fire_at_ms,
               payload_json = excluded.payload_json",
            params![timer_key, kind, target_id, fire_at_ms, payload_json, now_ms],
        )?;
        Ok(())
    }

    pub fn remove_wheel_timer(&self, timer_key: &str) -> Result<(), StorageError> {
        let conn = self.writer.lock().expect("writer mutex poisoned");
        conn.execute(
            "DELETE FROM timing_wheel_timers WHERE timer_key = ?1",
            params![timer_key],
        )?;
        Ok(())
    }

    pub fn list_wheel_timers(
        &self,
    ) -> Result<Vec<(String, String, String, TimestampMs, String)>, StorageError> {
        self.with_reader(|conn| {
            let mut stmt = conn.prepare(
                "SELECT timer_key, kind, target_id, fire_at_ms, payload_json
                 FROM timing_wheel_timers ORDER BY fire_at_ms ASC",
            )?;
            let rows = stmt
                .query_map([], |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, String>(2)?,
                        r.get::<_, i64>(3)?,
                        r.get::<_, String>(4)?,
                    ))
                })?
                .collect::<Result<Vec<_>, _>>()?;
            Ok(rows)
        })
    }

    pub fn thread_exists(&self, thread_id: ThreadId) -> Result<bool, StorageError> {
        self.with_reader(|conn| {
            let found: Option<i64> = conn
                .query_row(
                    "SELECT 1 FROM threads WHERE thread_id = ?1 LIMIT 1",
                    params![thread_id.to_string()],
                    |r| r.get(0),
                )
                .optional()?;
            Ok(found.is_some())
        })
    }

    // =========================================================================
    // Generic Watch / Task Watcher Registry (Migrations 0005 + 0006)
    // =========================================================================

    pub fn create_or_get_active_watch(
        &self,
        input: &CreateWatchInput,
    ) -> Result<(WatchRecord, bool), StorageError> {
        let conn = self.writer.lock().expect("writer mutex poisoned");
        let follow_up_on_json = serde_json::to_string(&input.follow_up_on)?;
        let follow_up_max_runs = input.follow_up_max_runs.clamp(1, 3);

        if let Some(existing) = query_active_watch_by_target_conn(&conn, input.kind, &input.target)?
        {
            // If an existing active watch (e.g. auto-registered on dispatch) has no follow-up
            // configured yet and the caller attaches one, persist it without resetting runs.
            if existing.follow_up_prompt.is_none()
                && input.follow_up_prompt.is_some()
                && existing.follow_up_runs_count == 0
            {
                let effective_fu_thread = input.follow_up_thread_id.or(existing.thread_id);
                conn.execute(
                    "UPDATE watches
                     SET follow_up_prompt = ?1,
                         follow_up_on_json = ?2,
                         follow_up_thread_id = ?3,
                         follow_up_max_runs = ?4,
                         updated_at_ms = ?5
                     WHERE watch_id = ?6
                       AND status = 'active'
                       AND follow_up_prompt IS NULL
                       AND follow_up_runs_count = 0",
                    params![
                        input.follow_up_prompt,
                        follow_up_on_json,
                        effective_fu_thread.map(|t| t.to_string()),
                        follow_up_max_runs as i64,
                        input.now_ms,
                        existing.watch_id.to_string(),
                    ],
                )?;
                if let Some(updated) = query_watch_by_id_conn(&conn, existing.watch_id)? {
                    return Ok((updated, false));
                }
            }
            return Ok((existing, false));
        }

        let watch_id = WatchId::new_random();
        let record = WatchRecord {
            watch_id,
            kind: input.kind,
            target: input.target.clone(),
            thread_id: input.thread_id,
            source: input.source,
            label: input.label.clone(),
            title: input.title.clone(),
            created_at_ms: input.now_ms,
            expires_at_ms: input.expires_at_ms,
            poll_interval_secs: input.poll_interval_secs.max(1),
            last_polled_at_ms: None,
            last_state: "unknown".to_string(),
            last_notified_state: None,
            status: WatchStatus::Active,
            options_json: if input.options_json.trim().is_empty() {
                "{}".to_string()
            } else {
                input.options_json.clone()
            },
            last_summary: None,
            last_error: None,
            consecutive_errors: 0,
            error_notified: false,
            updated_at_ms: input.now_ms,
            follow_up_prompt: input.follow_up_prompt.clone(),
            follow_up_on: input.follow_up_on.clone(),
            follow_up_thread_id: input.follow_up_thread_id,
            follow_up_max_runs,
            follow_up_runs_count: 0,
            follow_up_last_triggered_at_ms: None,
            follow_up_last_run_id: None,
        };

        conn.execute(
            "INSERT INTO watches
             (watch_id, kind, target, thread_id, source, label, title, created_at_ms,
              expires_at_ms, poll_interval_secs, last_polled_at_ms, last_state,
              last_notified_state, status, options_json, last_summary, last_error,
              consecutive_errors, error_notified, updated_at_ms,
              follow_up_prompt, follow_up_on_json, follow_up_thread_id,
              follow_up_max_runs, follow_up_runs_count,
              follow_up_last_triggered_at_ms, follow_up_last_run_id)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, NULL, ?11, NULL, ?12, ?13, NULL, NULL, 0, 0, ?14, ?15, ?16, ?17, ?18, 0, NULL, NULL)",
            params![
                record.watch_id.to_string(),
                record.kind.as_str(),
                record.target,
                record.thread_id.map(|t| t.to_string()),
                record.source.as_str(),
                record.label,
                record.title,
                record.created_at_ms,
                record.expires_at_ms,
                record.poll_interval_secs as i64,
                record.last_state,
                record.status.as_str(),
                record.options_json,
                record.updated_at_ms,
                record.follow_up_prompt,
                follow_up_on_json,
                record.follow_up_thread_id.map(|t| t.to_string()),
                record.follow_up_max_runs as i64,
            ],
        )?;
        Ok((record, true))
    }

    pub fn get_watch(&self, watch_id: WatchId) -> Result<Option<WatchRecord>, StorageError> {
        self.with_reader(|conn| query_watch_by_id_conn(conn, watch_id))
    }

    pub fn get_active_watch_by_target(
        &self,
        kind: WatchKind,
        target: &str,
    ) -> Result<Option<WatchRecord>, StorageError> {
        self.with_reader(|conn| query_active_watch_by_target_conn(conn, kind, target))
    }

    pub fn has_notified_watch_state(
        &self,
        kind: WatchKind,
        target: &str,
        state: &str,
    ) -> Result<bool, StorageError> {
        self.with_reader(|conn| {
            let found: Option<i64> = conn
                .query_row(
                    "SELECT 1 FROM watches
                     WHERE kind = ?1 AND target = ?2 AND last_notified_state = ?3
                     LIMIT 1",
                    params![kind.as_str(), target, state],
                    |r| r.get(0),
                )
                .optional()?;
            Ok(found.is_some())
        })
    }

    pub fn list_watches(
        &self,
        kind: Option<WatchKind>,
        status: Option<WatchStatus>,
    ) -> Result<Vec<WatchRecord>, StorageError> {
        self.with_reader(|conn| {
            let rows = match (kind, status) {
                (Some(k), Some(s)) => {
                    let sql = format!(
                        "{WATCH_SELECT_SQL} WHERE kind = ?1 AND status = ?2 ORDER BY created_at_ms DESC"
                    );
                    let mut stmt = conn.prepare(&sql)?;
                    stmt.query_map(params![k.as_str(), s.as_str()], map_watch_row)?
                        .collect::<Result<Vec<_>, _>>()?
                }
                (Some(k), None) => {
                    let sql = format!(
                        "{WATCH_SELECT_SQL} WHERE kind = ?1 ORDER BY CASE status WHEN 'active' THEN 0 ELSE 1 END, created_at_ms DESC"
                    );
                    let mut stmt = conn.prepare(&sql)?;
                    stmt.query_map(params![k.as_str()], map_watch_row)?
                        .collect::<Result<Vec<_>, _>>()?
                }
                (None, Some(s)) => {
                    let sql = format!(
                        "{WATCH_SELECT_SQL} WHERE status = ?1 ORDER BY created_at_ms DESC"
                    );
                    let mut stmt = conn.prepare(&sql)?;
                    stmt.query_map(params![s.as_str()], map_watch_row)?
                        .collect::<Result<Vec<_>, _>>()?
                }
                (None, None) => {
                    let sql = format!(
                        "{WATCH_SELECT_SQL} ORDER BY CASE status WHEN 'active' THEN 0 ELSE 1 END, created_at_ms DESC"
                    );
                    let mut stmt = conn.prepare(&sql)?;
                    stmt.query_map([], map_watch_row)?
                        .collect::<Result<Vec<_>, _>>()?
                }
            };
            rows.into_iter().map(parse_watch_row).collect()
        })
    }

    pub fn update_watch_poll(
        &self,
        update: &WatchPollUpdate,
    ) -> Result<Option<WatchRecord>, StorageError> {
        let conn = self.writer.lock().expect("writer mutex poisoned");
        let affected = conn.execute(
            "UPDATE watches
             SET last_polled_at_ms = ?1,
                 last_state = ?2,
                 last_notified_state = ?3,
                 status = ?4,
                 title = COALESCE(?5, title),
                 last_summary = ?6,
                 last_error = ?7,
                 consecutive_errors = ?8,
                 error_notified = ?9,
                 updated_at_ms = ?10
             WHERE watch_id = ?11 AND status = 'active'",
            params![
                update.last_polled_at_ms,
                update.last_state,
                update.last_notified_state,
                update.status.as_str(),
                update.title,
                update.last_summary,
                update.last_error,
                update.consecutive_errors as i64,
                if update.error_notified { 1i64 } else { 0i64 },
                update.updated_at_ms,
                update.watch_id.to_string(),
            ],
        )?;
        if affected == 0 {
            return Ok(None);
        }
        query_watch_by_id_conn(&conn, update.watch_id)
    }

    /// Atomically applies a successful watch poll observation and, if the state transitioned into
    /// a matching follow-up trigger with remaining quota, claims the follow-up slot in a single
    /// conditional SQLite `UPDATE` before any turn is dispatched.
    pub fn record_watch_poll_and_claim_follow_up(
        &self,
        update: &WatchPollObservationUpdate,
    ) -> Result<Option<WatchPollApplyResult>, StorageError> {
        let mut conn = self.writer.lock().expect("writer mutex poisoned");
        let tx = conn.transaction()?;
        let Some(current) = query_watch_by_id_conn(&tx, update.watch_id)? else {
            return Ok(None);
        };
        if current.status != WatchStatus::Active {
            return Ok(None);
        }

        let prev_state = current.last_state.clone();
        let should_notify = update.should_notify_observation
            && current.last_notified_state.as_deref() != Some(update.state_key.as_str());
        let next_notified = if should_notify {
            Some(update.state_key.clone())
        } else {
            current.last_notified_state.clone()
        };
        let next_status = if update.is_terminal {
            WatchStatus::Completed
        } else {
            WatchStatus::Active
        };

        let wants_claim = update.matches_follow_up_trigger
            && current.follow_up_prompt.is_some()
            && current.last_state != update.state_key
            && current.follow_up_runs_count < current.follow_up_max_runs;

        let mut follow_up_claimed = false;
        if wants_claim {
            let affected = tx.execute(
                "UPDATE watches
                 SET last_polled_at_ms = ?1,
                     last_state = ?2,
                     last_notified_state = ?3,
                     status = ?4,
                     title = COALESCE(?5, title),
                     last_summary = ?6,
                     last_error = NULL,
                     consecutive_errors = 0,
                     error_notified = ?7,
                     follow_up_runs_count = follow_up_runs_count + 1,
                     follow_up_last_triggered_at_ms = ?8,
                     updated_at_ms = ?8
                 WHERE watch_id = ?9
                   AND status = 'active'
                   AND follow_up_prompt IS NOT NULL
                   AND follow_up_runs_count < follow_up_max_runs
                   AND last_state != ?2",
                params![
                    update.last_polled_at_ms,
                    update.state_key,
                    next_notified,
                    next_status.as_str(),
                    update.title,
                    update.last_summary,
                    if current.error_notified { 1i64 } else { 0i64 },
                    update.updated_at_ms,
                    update.watch_id.to_string(),
                ],
            )?;
            follow_up_claimed = affected == 1;
        }

        if !follow_up_claimed {
            let affected = tx.execute(
                "UPDATE watches
                 SET last_polled_at_ms = ?1,
                     last_state = ?2,
                     last_notified_state = ?3,
                     status = ?4,
                     title = COALESCE(?5, title),
                     last_summary = ?6,
                     last_error = NULL,
                     consecutive_errors = 0,
                     error_notified = ?7,
                     updated_at_ms = ?8
                 WHERE watch_id = ?9 AND status = 'active'",
                params![
                    update.last_polled_at_ms,
                    update.state_key,
                    next_notified,
                    next_status.as_str(),
                    update.title,
                    update.last_summary,
                    if current.error_notified { 1i64 } else { 0i64 },
                    update.updated_at_ms,
                    update.watch_id.to_string(),
                ],
            )?;
            if affected == 0 {
                return Ok(None);
            }
        }

        let updated = query_watch_by_id_conn(&tx, update.watch_id)?.unwrap_or(current);
        tx.commit()?;
        Ok(Some(WatchPollApplyResult {
            watch: updated,
            prev_state,
            should_notify,
            follow_up_claimed,
        }))
    }

    /// Standalone atomic follow-up claim guard (single conditional SQLite `UPDATE`).
    pub fn claim_watch_follow_up(
        &self,
        watch_id: WatchId,
        expected_prev_state: &str,
        new_state_key: &str,
        now_ms: TimestampMs,
    ) -> Result<Option<WatchRecord>, StorageError> {
        let conn = self.writer.lock().expect("writer mutex poisoned");
        let affected = conn.execute(
            "UPDATE watches
             SET follow_up_runs_count = follow_up_runs_count + 1,
                 follow_up_last_triggered_at_ms = ?1,
                 updated_at_ms = ?1
             WHERE watch_id = ?2
               AND status = 'active'
               AND follow_up_prompt IS NOT NULL
               AND follow_up_runs_count < follow_up_max_runs
               AND last_state = ?3
               AND last_state != ?4",
            params![
                now_ms,
                watch_id.to_string(),
                expected_prev_state,
                new_state_key,
            ],
        )?;
        if affected != 1 {
            return Ok(None);
        }
        query_watch_by_id_conn(&conn, watch_id)
    }

    /// Persists the follow-up thread ID (e.g., when a dedicated thread is created on first trigger).
    pub fn set_watch_follow_up_thread(
        &self,
        watch_id: WatchId,
        thread_id: ThreadId,
        now_ms: TimestampMs,
    ) -> Result<Option<WatchRecord>, StorageError> {
        let conn = self.writer.lock().expect("writer mutex poisoned");
        let affected = conn.execute(
            "UPDATE watches
             SET follow_up_thread_id = ?1,
                 updated_at_ms = ?2
             WHERE watch_id = ?3",
            params![thread_id.to_string(), now_ms, watch_id.to_string()],
        )?;
        if affected == 0 {
            return Ok(None);
        }
        query_watch_by_id_conn(&conn, watch_id)
    }

    /// Persists the resulting run/turn ID (and optional thread ID) after a follow-up turn is submitted.
    pub fn set_watch_follow_up_run(
        &self,
        watch_id: WatchId,
        thread_id: Option<ThreadId>,
        run_id: &str,
        now_ms: TimestampMs,
    ) -> Result<Option<WatchRecord>, StorageError> {
        let conn = self.writer.lock().expect("writer mutex poisoned");
        let affected = conn.execute(
            "UPDATE watches
             SET follow_up_thread_id = COALESCE(?1, follow_up_thread_id),
                 follow_up_last_run_id = ?2,
                 updated_at_ms = ?3
             WHERE watch_id = ?4",
            params![
                thread_id.map(|t| t.to_string()),
                run_id,
                now_ms,
                watch_id.to_string()
            ],
        )?;
        if affected == 0 {
            return Ok(None);
        }
        query_watch_by_id_conn(&conn, watch_id)
    }

    /// Records a watch-level error (for example, follow-up dispatch failure) without mutating status.
    pub fn set_watch_last_error(
        &self,
        watch_id: WatchId,
        error: &str,
        now_ms: TimestampMs,
    ) -> Result<Option<WatchRecord>, StorageError> {
        let conn = self.writer.lock().expect("writer mutex poisoned");
        let affected = conn.execute(
            "UPDATE watches
             SET last_error = ?1,
                 updated_at_ms = ?2
             WHERE watch_id = ?3",
            params![error, now_ms, watch_id.to_string()],
        )?;
        if affected == 0 {
            return Ok(None);
        }
        query_watch_by_id_conn(&conn, watch_id)
    }

    pub fn cancel_watch(
        &self,
        watch_id: WatchId,
        now_ms: TimestampMs,
    ) -> Result<Option<WatchRecord>, StorageError> {
        let conn = self.writer.lock().expect("writer mutex poisoned");
        let _ = conn.execute(
            "UPDATE watches
             SET status = 'canceled', updated_at_ms = ?1
             WHERE watch_id = ?2 AND status = 'active'",
            params![now_ms, watch_id.to_string()],
        )?;
        query_watch_by_id_conn(&conn, watch_id)
    }

    pub fn cancel_active_watch_by_target(
        &self,
        kind: WatchKind,
        target: &str,
        now_ms: TimestampMs,
    ) -> Result<Option<WatchRecord>, StorageError> {
        let conn = self.writer.lock().expect("writer mutex poisoned");
        let Some(existing) = query_active_watch_by_target_conn(&conn, kind, target)? else {
            return Ok(None);
        };
        conn.execute(
            "UPDATE watches SET status = 'canceled', updated_at_ms = ?1 WHERE watch_id = ?2",
            params![now_ms, existing.watch_id.to_string()],
        )?;
        let mut canceled = existing;
        canceled.status = WatchStatus::Canceled;
        canceled.updated_at_ms = now_ms;
        Ok(Some(canceled))
    }

    pub fn get_message(
        &self,
        message_id: MessageId,
    ) -> Result<Option<MessageRecord>, StorageError> {
        self.with_reader(|conn| {
            let row = conn
                .query_row(
                    "SELECT message_id, thread_id, turn_id, role, content_text, content_cas_hash,
                            harness_kind, model, stream_seq, created_at_ms
                     FROM messages WHERE message_id = ?1",
                    params![message_id.to_string()],
                    |row| {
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
                    },
                )
                .optional()?;
            let Some((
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
            )) = row
            else {
                return Ok(None);
            };
            let harness_kind = match harness_s {
                Some(h) => Some(serde_json::from_str::<HarnessKind>(&format!("\"{h}\""))?),
                None => None,
            };
            Ok(Some(MessageRecord {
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
            }))
        })
    }

    // =========================================================================
    // Media Attachments (Migration 0007)
    // =========================================================================

    pub fn insert_media_attachment(&self, rec: &MediaAttachmentRecord) -> Result<(), StorageError> {
        let conn = self.writer.lock().expect("writer mutex poisoned");
        conn.execute(
            "INSERT INTO media_attachments
             (media_id, thread_id, message_id, kind, mime_type, byte_size, sha256, rel_path,
              transcript, transcript_status, transcript_error, cache_key, duration_ms, created_at_ms)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14)",
            params![
                rec.media_id.to_string(),
                rec.thread_id.map(|t| t.to_string()),
                rec.message_id.map(|m| m.to_string()),
                rec.kind.as_str(),
                rec.mime_type,
                rec.byte_size as i64,
                rec.sha256,
                rec.rel_path,
                rec.transcript,
                rec.transcript_status,
                rec.transcript_error,
                rec.cache_key,
                rec.duration_ms,
                rec.created_at_ms,
            ],
        )?;
        Ok(())
    }

    pub fn get_media_attachment(
        &self,
        media_id: MediaId,
    ) -> Result<Option<MediaAttachmentRecord>, StorageError> {
        self.with_reader(|conn| {
            let row = conn
                .query_row(
                    "SELECT media_id, thread_id, message_id, kind, mime_type, byte_size, sha256,
                            rel_path, transcript, transcript_status, transcript_error, cache_key,
                            duration_ms, created_at_ms
                     FROM media_attachments WHERE media_id = ?1",
                    params![media_id.to_string()],
                    map_media_row,
                )
                .optional()?;
            row.map(parse_media_row).transpose()
        })
    }

    pub fn update_media_transcript(
        &self,
        media_id: MediaId,
        transcript: Option<&str>,
        transcript_status: &str,
        transcript_error: Option<&str>,
        duration_ms: Option<i64>,
    ) -> Result<Option<MediaAttachmentRecord>, StorageError> {
        {
            let conn = self.writer.lock().expect("writer mutex poisoned");
            conn.execute(
                "UPDATE media_attachments
                 SET transcript = ?1,
                     transcript_status = ?2,
                     transcript_error = ?3,
                     duration_ms = COALESCE(?4, duration_ms)
                 WHERE media_id = ?5",
                params![
                    transcript,
                    transcript_status,
                    transcript_error,
                    duration_ms,
                    media_id.to_string(),
                ],
            )?;
        }
        self.get_media_attachment(media_id)
    }

    /// Attaches one or more user-uploaded media items to a message and thread atomically.
    pub fn attach_media_to_message(
        &self,
        thread_id: ThreadId,
        message_id: MessageId,
        media_ids: &[MediaId],
        now_ms: TimestampMs,
    ) -> Result<Vec<MediaAttachmentRecord>, StorageError> {
        if media_ids.is_empty() {
            return Ok(Vec::new());
        }
        let mut conn = self.writer.lock().expect("writer mutex poisoned");
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let mut attached = Vec::with_capacity(media_ids.len());
        for (idx, mid) in media_ids.iter().enumerate() {
            tx.execute(
                "UPDATE media_attachments
                 SET thread_id = ?1, message_id = ?2
                 WHERE media_id = ?3",
                params![
                    thread_id.to_string(),
                    message_id.to_string(),
                    mid.to_string()
                ],
            )?;
            tx.execute(
                "INSERT OR IGNORE INTO message_media_links
                 (message_id, media_id, thread_id, position, created_at_ms)
                 VALUES (?1, ?2, ?3, ?4, ?5)",
                params![
                    message_id.to_string(),
                    mid.to_string(),
                    thread_id.to_string(),
                    idx as i64,
                    now_ms,
                ],
            )?;
            let row = tx
                .query_row(
                    "SELECT media_id, thread_id, message_id, kind, mime_type, byte_size, sha256,
                            rel_path, transcript, transcript_status, transcript_error, cache_key,
                            duration_ms, created_at_ms
                     FROM media_attachments WHERE media_id = ?1",
                    params![mid.to_string()],
                    map_media_row,
                )
                .optional()?;
            if let Some(raw) = row {
                attached.push(parse_media_row(raw)?);
            }
        }
        tx.commit()?;
        Ok(attached)
    }

    /// Links an existing media item (such as a cached TTS `audio_out` clip) to a message without
    /// overwriting ownership if it is already linked elsewhere.
    pub fn link_media_to_message(
        &self,
        thread_id: ThreadId,
        message_id: MessageId,
        media_id: MediaId,
        now_ms: TimestampMs,
    ) -> Result<(), StorageError> {
        let mut conn = self.writer.lock().expect("writer mutex poisoned");
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        tx.execute(
            "UPDATE media_attachments
             SET thread_id = COALESCE(thread_id, ?1),
                 message_id = COALESCE(message_id, ?2)
             WHERE media_id = ?3",
            params![
                thread_id.to_string(),
                message_id.to_string(),
                media_id.to_string()
            ],
        )?;
        let next_pos: i64 = tx
            .query_row(
                "SELECT COALESCE(MAX(position) + 1, 0) FROM message_media_links WHERE message_id = ?1",
                params![message_id.to_string()],
                |r| r.get(0),
            )
            .unwrap_or(0);
        tx.execute(
            "INSERT OR IGNORE INTO message_media_links
             (message_id, media_id, thread_id, position, created_at_ms)
             VALUES (?1, ?2, ?3, ?4, ?5)",
            params![
                message_id.to_string(),
                media_id.to_string(),
                thread_id.to_string(),
                next_pos,
                now_ms,
            ],
        )?;
        tx.commit()?;
        Ok(())
    }

    pub fn find_cached_tts(
        &self,
        cache_key: &str,
    ) -> Result<Option<MediaAttachmentRecord>, StorageError> {
        self.with_reader(|conn| {
            let row = conn
                .query_row(
                    "SELECT media_id, thread_id, message_id, kind, mime_type, byte_size, sha256,
                            rel_path, transcript, transcript_status, transcript_error, cache_key,
                            duration_ms, created_at_ms
                     FROM media_attachments
                     WHERE kind = 'audio_out' AND cache_key = ?1
                     ORDER BY created_at_ms ASC LIMIT 1",
                    params![cache_key],
                    map_media_row,
                )
                .optional()?;
            row.map(parse_media_row).transpose()
        })
    }

    pub fn list_media_for_message(
        &self,
        message_id: MessageId,
    ) -> Result<Vec<MediaAttachmentRecord>, StorageError> {
        self.with_reader(|conn| {
            let mut stmt = conn.prepare(
                "SELECT m.media_id, m.thread_id, m.message_id, m.kind, m.mime_type, m.byte_size,
                        m.sha256, m.rel_path, m.transcript, m.transcript_status, m.transcript_error,
                        m.cache_key, m.duration_ms, m.created_at_ms
                 FROM message_media_links l
                 JOIN media_attachments m ON m.media_id = l.media_id
                 WHERE l.message_id = ?1
                 ORDER BY l.position ASC, l.created_at_ms ASC",
            )?;
            let mut out = stmt
                .query_map(params![message_id.to_string()], map_media_row)?
                .collect::<Result<Vec<_>, _>>()?
                .into_iter()
                .map(parse_media_row)
                .collect::<Result<Vec<_>, _>>()?;

            let mut direct_stmt = conn.prepare(
                "SELECT media_id, thread_id, message_id, kind, mime_type, byte_size, sha256,
                        rel_path, transcript, transcript_status, transcript_error, cache_key,
                        duration_ms, created_at_ms
                 FROM media_attachments
                 WHERE message_id = ?1
                 ORDER BY created_at_ms ASC",
            )?;
            let direct = direct_stmt
                .query_map(params![message_id.to_string()], map_media_row)?
                .collect::<Result<Vec<_>, _>>()?
                .into_iter()
                .map(parse_media_row)
                .collect::<Result<Vec<_>, _>>()?;
            for rec in direct {
                if !out.iter().any(|existing| existing.media_id == rec.media_id) {
                    out.push(rec);
                }
            }
            Ok(out)
        })
    }

    pub fn list_media_for_thread(
        &self,
        thread_id: ThreadId,
    ) -> Result<HashMap<MessageId, Vec<MediaAttachmentRecord>>, StorageError> {
        self.with_reader(|conn| {
            let mut by_msg: HashMap<MessageId, Vec<MediaAttachmentRecord>> = HashMap::new();
            let mut stmt = conn.prepare(
                "SELECT l.message_id, m.media_id, m.thread_id, m.message_id, m.kind, m.mime_type,
                        m.byte_size, m.sha256, m.rel_path, m.transcript, m.transcript_status,
                        m.transcript_error, m.cache_key, m.duration_ms, m.created_at_ms
                 FROM message_media_links l
                 JOIN media_attachments m ON m.media_id = l.media_id
                 WHERE l.thread_id = ?1
                 ORDER BY l.position ASC, l.created_at_ms ASC",
            )?;
            let rows = stmt
                .query_map(params![thread_id.to_string()], |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        (
                            row.get::<_, String>(1)?,
                            row.get::<_, Option<String>>(2)?,
                            row.get::<_, Option<String>>(3)?,
                            row.get::<_, String>(4)?,
                            row.get::<_, String>(5)?,
                            row.get::<_, i64>(6)?,
                            row.get::<_, String>(7)?,
                            row.get::<_, String>(8)?,
                            row.get::<_, Option<String>>(9)?,
                            row.get::<_, Option<String>>(10)?,
                            row.get::<_, Option<String>>(11)?,
                            row.get::<_, Option<String>>(12)?,
                            row.get::<_, Option<i64>>(13)?,
                            row.get::<_, i64>(14)?,
                        ),
                    ))
                })?
                .collect::<Result<Vec<_>, _>>()?;

            for (link_msg_s, raw) in rows {
                let link_msg_id = MessageId::from_str(&link_msg_s)
                    .map_err(|e| StorageError::CorruptRow(format!("link message_id: {e}")))?;
                let rec = parse_media_row(raw)?;
                let entry = by_msg.entry(link_msg_id).or_default();
                if !entry
                    .iter()
                    .any(|existing| existing.media_id == rec.media_id)
                {
                    entry.push(rec);
                }
            }

            let mut direct_stmt = conn.prepare(
                "SELECT media_id, thread_id, message_id, kind, mime_type, byte_size, sha256,
                        rel_path, transcript, transcript_status, transcript_error, cache_key,
                        duration_ms, created_at_ms
                 FROM media_attachments
                 WHERE thread_id = ?1 AND message_id IS NOT NULL
                 ORDER BY created_at_ms ASC",
            )?;
            let direct_rows = direct_stmt
                .query_map(params![thread_id.to_string()], map_media_row)?
                .collect::<Result<Vec<_>, _>>()?;
            for raw in direct_rows {
                let rec = parse_media_row(raw)?;
                if let Some(mid) = rec.message_id {
                    let entry = by_msg.entry(mid).or_default();
                    if !entry
                        .iter()
                        .any(|existing| existing.media_id == rec.media_id)
                    {
                        entry.push(rec);
                    }
                }
            }

            Ok(by_msg)
        })
    }

    pub fn get_task_node(&self, node_id: NodeId) -> Result<Option<TaskNodeRecord>, StorageError> {
        let all = self.list_task_nodes(None)?;
        Ok(all.into_iter().find(|n| n.node_id == node_id))
    }

    /// Resolves the terminal execution outcome of a `Reaped` task node from the event ledger
    /// (`WorkGraphNodeTransition` where `to == Reaped`, returning its `from` state).
    pub fn get_task_node_outcome(
        &self,
        node_id: NodeId,
    ) -> Result<Option<WorkerState>, StorageError> {
        self.with_reader(|conn| {
            let mut stmt = conn.prepare(
                "SELECT payload_json FROM events
                 WHERE kind = 'work_graph_node_transition'
                   AND payload_json LIKE ?1
                 ORDER BY global_seq DESC LIMIT 8",
            )?;
            let pat = format!("%\"node_id\":\"{node_id}\"%");
            let rows = stmt
                .query_map(params![pat], |r| r.get::<_, String>(0))?
                .collect::<Result<Vec<_>, _>>()?;
            for raw in rows {
                if let Ok(EventPayload::WorkGraphNodeTransition {
                    node_id: ev_nid,
                    from,
                    to,
                    ..
                }) = serde_json::from_str::<EventPayload>(&raw)
                    && ev_nid == node_id
                {
                    if to == WorkerState::Reaped {
                        return Ok(Some(from));
                    }
                    if to.is_finished_outcome() {
                        return Ok(Some(to));
                    }
                }
            }
            Ok(None)
        })
    }

    // =========================================================================
    // Sprint 4: Artifacts, Feedback Signals, Reflector Proposals, Provenance & Backup
    // =========================================================================

    pub fn backup_to_dir(
        &self,
        dest_dir: impl AsRef<Path>,
        now_ms: TimestampMs,
    ) -> Result<BackupManifest, StorageError> {
        create_atomic_backup(self, dest_dir, now_ms)
    }

    pub fn event_count(&self) -> Result<usize, StorageError> {
        self.with_reader(|conn| {
            let n: i64 = conn.query_row("SELECT COUNT(*) FROM events", [], |r| r.get(0))?;
            Ok(n.max(0) as usize)
        })
    }

    pub fn cas_blob_count(&self) -> Result<usize, StorageError> {
        self.with_reader(|conn| {
            let n: i64 = conn.query_row("SELECT COUNT(*) FROM cas_blobs", [], |r| r.get(0))?;
            Ok(n.max(0) as usize)
        })
    }

    pub fn list_artifacts(
        &self,
        thread_id: Option<ThreadId>,
    ) -> Result<Vec<ArtifactRecord>, StorageError> {
        self.with_reader(|conn| {
            let sql = if thread_id.is_some() {
                "SELECT artifact_id, thread_id, turn_id, origin_event_id, title, media_type,
                        card_kind, cas_hash, raw_bytes, metadata_json, created_at_ms
                 FROM artifacts WHERE thread_id = ?1
                 ORDER BY created_at_ms DESC, artifact_id DESC"
            } else {
                "SELECT artifact_id, thread_id, turn_id, origin_event_id, title, media_type,
                        card_kind, cas_hash, raw_bytes, metadata_json, created_at_ms
                 FROM artifacts
                 ORDER BY created_at_ms ASC, artifact_id ASC"
            };
            let mut stmt = conn.prepare(sql)?;
            let map_row = |r: &rusqlite::Row<'_>| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, Option<String>>(1)?,
                    r.get::<_, Option<String>>(2)?,
                    r.get::<_, Option<String>>(3)?,
                    r.get::<_, String>(4)?,
                    r.get::<_, String>(5)?,
                    r.get::<_, Option<String>>(6)?,
                    r.get::<_, String>(7)?,
                    r.get::<_, i64>(8)?,
                    r.get::<_, String>(9)?,
                    r.get::<_, i64>(10)?,
                ))
            };
            let rows = if let Some(tid) = thread_id {
                stmt.query_map(params![tid.to_string()], map_row)?
                    .collect::<Result<Vec<_>, _>>()?
            } else {
                stmt.query_map([], map_row)?
                    .collect::<Result<Vec<_>, _>>()?
            };
            let mut out = Vec::with_capacity(rows.len());
            for (
                aid_s,
                tid_s,
                turn_s,
                orig_s,
                title,
                media_type,
                card_kind,
                cas_s,
                raw_bytes,
                metadata_json,
                created_at_ms,
            ) in rows
            {
                out.push(ArtifactRecord {
                    artifact_id: ArtifactId::from_str(&aid_s)
                        .map_err(|e| StorageError::CorruptRow(format!("artifact_id: {e}")))?,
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
                    origin_event_id: match orig_s {
                        Some(s) => Some(EventId::from_str(&s).map_err(|e| {
                            StorageError::CorruptRow(format!("origin_event_id: {e}"))
                        })?),
                        None => None,
                    },
                    title,
                    media_type,
                    card_kind,
                    cas_hash: CasHash::from_hex(&cas_s)
                        .map_err(|e| StorageError::CorruptRow(format!("cas_hash: {e}")))?,
                    raw_bytes: raw_bytes.max(0) as u64,
                    metadata_json,
                    created_at_ms,
                });
            }
            Ok(out)
        })
    }

    pub fn get_artifact(
        &self,
        artifact_id: ArtifactId,
    ) -> Result<Option<ArtifactRecord>, StorageError> {
        let all = self.list_artifacts(None)?;
        Ok(all.into_iter().find(|a| a.artifact_id == artifact_id))
    }

    pub fn get_artifact_by_cas_hash(
        &self,
        hash: &CasHash,
    ) -> Result<Option<ArtifactRecord>, StorageError> {
        let all = self.list_artifacts(None)?;
        Ok(all.into_iter().find(|a| a.cas_hash == *hash))
    }

    pub fn list_feedback_signals(
        &self,
        thread_id: Option<ThreadId>,
        limit: usize,
    ) -> Result<Vec<FeedbackRecord>, StorageError> {
        self.with_reader(|conn| {
            let sql = if thread_id.is_some() {
                "SELECT feedback_id, event_id, target_event_id, target_id, thread_id, turn_id,
                        signal, tag, note, created_at_ms
                 FROM feedback_signals
                 WHERE thread_id = ?1
                 ORDER BY created_at_ms ASC, feedback_id ASC
                 LIMIT ?2"
            } else {
                "SELECT feedback_id, event_id, target_event_id, target_id, thread_id, turn_id,
                        signal, tag, note, created_at_ms
                 FROM feedback_signals
                 ORDER BY created_at_ms ASC, feedback_id ASC
                 LIMIT ?1"
            };
            let mut stmt = conn.prepare(sql)?;
            let map_row = |r: &rusqlite::Row<'_>| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, Option<String>>(2)?,
                    r.get::<_, String>(3)?,
                    r.get::<_, Option<String>>(4)?,
                    r.get::<_, Option<String>>(5)?,
                    r.get::<_, String>(6)?,
                    r.get::<_, Option<String>>(7)?,
                    r.get::<_, Option<String>>(8)?,
                    r.get::<_, i64>(9)?,
                ))
            };
            let rows = if let Some(tid) = thread_id {
                stmt.query_map(params![tid.to_string(), limit as i64], map_row)?
                    .collect::<Result<Vec<_>, _>>()?
            } else {
                stmt.query_map(params![limit as i64], map_row)?
                    .collect::<Result<Vec<_>, _>>()?
            };
            let mut out = Vec::with_capacity(rows.len());
            for (fid_s, ev_s, tev_s, target_id, tid_s, turn_s, sig_s, tag, note, created_at_ms) in
                rows
            {
                let signal: FeedbackSignalKind = serde_json::from_str(&format!("\"{sig_s}\""))?;
                out.push(FeedbackRecord {
                    feedback_id: FeedbackId::from_str(&fid_s)
                        .map_err(|e| StorageError::CorruptRow(format!("feedback_id: {e}")))?,
                    event_id: EventId::from_str(&ev_s)
                        .map_err(|e| StorageError::CorruptRow(format!("event_id: {e}")))?,
                    target_event_id: match tev_s {
                        Some(s) => Some(EventId::from_str(&s).map_err(|e| {
                            StorageError::CorruptRow(format!("target_event_id: {e}"))
                        })?),
                        None => None,
                    },
                    target_id,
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
                    signal,
                    tag,
                    note,
                    created_at_ms,
                });
            }
            Ok(out)
        })
    }

    pub fn list_reflector_proposals(
        &self,
        status_filter: Option<ReflectorProposalStatus>,
    ) -> Result<Vec<ReflectorProposalRecord>, StorageError> {
        self.with_reader(|conn| {
            let sql = if status_filter.is_some() {
                "SELECT proposal_id, origin_event_id, kind, title, summary, target_skill_id,
                        skill_diff_text, diff_cas_hash, eval_case_json, eval_case_cas_hash,
                        source_feedback_ids_json, baseline_pass_bps, candidate_pass_bps,
                        sandbox_verified, status, review_note, created_at_ms, reviewed_at_ms
                 FROM reflector_proposals
                 WHERE status = ?1
                 ORDER BY created_at_ms ASC, proposal_id ASC"
            } else {
                "SELECT proposal_id, origin_event_id, kind, title, summary, target_skill_id,
                        skill_diff_text, diff_cas_hash, eval_case_json, eval_case_cas_hash,
                        source_feedback_ids_json, baseline_pass_bps, candidate_pass_bps,
                        sandbox_verified, status, review_note, created_at_ms, reviewed_at_ms
                 FROM reflector_proposals
                 ORDER BY created_at_ms ASC, proposal_id ASC"
            };
            let mut stmt = conn.prepare(sql)?;
            let map_row = |r: &rusqlite::Row<'_>| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, String>(3)?,
                    r.get::<_, String>(4)?,
                    r.get::<_, Option<String>>(5)?,
                    r.get::<_, Option<String>>(6)?,
                    r.get::<_, Option<String>>(7)?,
                    r.get::<_, Option<String>>(8)?,
                    r.get::<_, Option<String>>(9)?,
                    r.get::<_, String>(10)?,
                    r.get::<_, i64>(11)?,
                    r.get::<_, i64>(12)?,
                    r.get::<_, i64>(13)?,
                    r.get::<_, String>(14)?,
                    r.get::<_, Option<String>>(15)?,
                    r.get::<_, i64>(16)?,
                    r.get::<_, Option<i64>>(17)?,
                ))
            };
            let rows = if let Some(st) = status_filter {
                stmt.query_map(params![st.as_str()], map_row)?
                    .collect::<Result<Vec<_>, _>>()?
            } else {
                stmt.query_map([], map_row)?
                    .collect::<Result<Vec<_>, _>>()?
            };
            let mut out = Vec::with_capacity(rows.len());
            for (
                pid_s,
                orig_s,
                kind_s,
                title,
                summary,
                target_skill_id,
                skill_diff_text,
                diff_h,
                eval_case_json,
                eval_h,
                fb_json,
                base_bps,
                cand_bps,
                verified,
                status_s,
                review_note,
                created_at_ms,
                reviewed_at_ms,
            ) in rows
            {
                let kind: ReflectorProposalKind = serde_json::from_str(&format!("\"{kind_s}\""))?;
                let status: ReflectorProposalStatus =
                    serde_json::from_str(&format!("\"{status_s}\""))?;
                let source_feedback_ids: Vec<String> =
                    serde_json::from_str(&fb_json).unwrap_or_default();
                out.push(ReflectorProposalRecord {
                    proposal_id: ReflectorProposalId::from_str(&pid_s)
                        .map_err(|e| StorageError::CorruptRow(format!("proposal_id: {e}")))?,
                    origin_event_id: EventId::from_str(&orig_s)
                        .map_err(|e| StorageError::CorruptRow(format!("origin_event_id: {e}")))?,
                    kind,
                    title,
                    summary,
                    target_skill_id,
                    skill_diff_text,
                    diff_cas_hash: parse_opt_hash(diff_h)?,
                    eval_case_json,
                    eval_case_cas_hash: parse_opt_hash(eval_h)?,
                    source_feedback_ids,
                    baseline_pass_bps: base_bps.clamp(0, 10_000) as u16,
                    candidate_pass_bps: cand_bps.clamp(0, 10_000) as u16,
                    sandbox_verified: verified != 0,
                    status,
                    review_note,
                    created_at_ms,
                    reviewed_at_ms,
                });
            }
            Ok(out)
        })
    }

    pub fn get_reflector_proposal(
        &self,
        proposal_id: ReflectorProposalId,
    ) -> Result<Option<ReflectorProposalRecord>, StorageError> {
        let all = self.list_reflector_proposals(None)?;
        Ok(all.into_iter().find(|p| p.proposal_id == proposal_id))
    }

    /// Resolves any target identifier (`event_id`, `artifact_id`, `cas_hash`, `outbox_intent_id`,
    /// `message_id`, `turn_id`, `node_id`, `claim_id`, `proposal_id`) to its `(target_kind, origin_event_id)`.
    pub fn resolve_provenance_origin(
        &self,
        raw_target_id: &str,
    ) -> Result<Option<(String, EventId)>, StorageError> {
        let target = raw_target_id.trim();
        if target.is_empty() {
            return Ok(None);
        }
        let clean_cas = target.strip_prefix("b3_").unwrap_or(target);

        self.with_reader(|conn| {
            // 1. Direct event_id
            if let Some(ev_id_s) = conn
                .query_row(
                    "SELECT event_id FROM events WHERE event_id = ?1",
                    params![target],
                    |r| r.get::<_, String>(0),
                )
                .optional()?
            {
                if let Ok(eid) = EventId::from_str(&ev_id_s) {
                    return Ok(Some(("event".to_string(), eid)));
                }
            }

            // 2. Artifact ID or CAS hash
            if let Some(ev_id_s) = conn
                .query_row(
                    "SELECT origin_event_id FROM artifacts WHERE (artifact_id = ?1 OR cas_hash = ?2) AND origin_event_id IS NOT NULL LIMIT 1",
                    params![target, clean_cas],
                    |r| r.get::<_, String>(0),
                )
                .optional()?
            {
                if let Ok(eid) = EventId::from_str(&ev_id_s) {
                    return Ok(Some(("artifact".to_string(), eid)));
                }
            }

            // 3. Outbox intent ID -> latest event for this intent (approval/outbox transition or origin)
            if let Some(orig_s) = conn
                .query_row(
                    "SELECT origin_event_id FROM outbox_intents WHERE intent_id = ?1",
                    params![target],
                    |r| r.get::<_, String>(0),
                )
                .optional()?
            {
                let latest_s: Option<String> = conn
                    .query_row(
                        "SELECT event_id FROM events
                         WHERE kind IN ('outbox_intent_staged', 'approval_transition', 'outbox_transition')
                           AND payload_json LIKE ?1
                         ORDER BY global_seq DESC LIMIT 1",
                        params![format!("%\"{target}\"%")],
                        |r| r.get(0),
                    )
                    .optional()?;
                let chosen = latest_s.unwrap_or(orig_s);
                if let Ok(eid) = EventId::from_str(&chosen) {
                    return Ok(Some(("outbox_intent".to_string(), eid)));
                }
            }

            // 4. Reflector proposal ID
            if let Some(orig_s) = conn
                .query_row(
                    "SELECT origin_event_id FROM reflector_proposals WHERE proposal_id = ?1",
                    params![target],
                    |r| r.get::<_, String>(0),
                )
                .optional()?
            {
                if let Ok(eid) = EventId::from_str(&orig_s) {
                    return Ok(Some(("reflector_proposal".to_string(), eid)));
                }
            }

            // 5. Memory claim ID
            if let Some(orig_s) = conn
                .query_row(
                    "SELECT source_event_id FROM mem_claims WHERE claim_id = ?1",
                    params![target],
                    |r| r.get::<_, String>(0),
                )
                .optional()?
            {
                if let Ok(eid) = EventId::from_str(&orig_s) {
                    return Ok(Some(("memory_claim".to_string(), eid)));
                }
            }

            // 6. Message ID -> matching user/assistant message event
            if let Some(ev_s) = conn
                .query_row(
                    "SELECT event_id FROM events
                     WHERE kind IN ('assistant_message_completed', 'user_message_received')
                       AND payload_json LIKE ?1
                     ORDER BY global_seq DESC LIMIT 1",
                    params![format!("%\"message_id\":\"{target}\"%")],
                    |r| r.get::<_, String>(0),
                )
                .optional()?
            {
                if let Ok(eid) = EventId::from_str(&ev_s) {
                    return Ok(Some(("message".to_string(), eid)));
                }
            }

            // 7. Turn ID -> latest event on that turn
            if let Some(ev_s) = conn
                .query_row(
                    "SELECT event_id FROM events
                     WHERE payload_json LIKE ?1
                     ORDER BY global_seq DESC LIMIT 1",
                    params![format!("%\"turn_id\":\"{target}\"%")],
                    |r| r.get::<_, String>(0),
                )
                .optional()?
            {
                if let Ok(eid) = EventId::from_str(&ev_s) {
                    return Ok(Some(("turn".to_string(), eid)));
                }
            }

            // 8. Work graph Node ID -> latest event for that node
            if let Some(ev_s) = conn
                .query_row(
                    "SELECT event_id FROM events
                     WHERE payload_json LIKE ?1
                     ORDER BY global_seq DESC LIMIT 1",
                    params![format!("%\"node_id\":\"{target}\"%")],
                    |r| r.get::<_, String>(0),
                )
                .optional()?
            {
                if let Ok(eid) = EventId::from_str(&ev_s) {
                    return Ok(Some(("task_node".to_string(), eid)));
                }
            }

            // 9. Fallback: CAS hash mentioned in any event payload
            if clean_cas.len() >= 12 {
                if let Some(ev_s) = conn
                    .query_row(
                        "SELECT event_id FROM events
                         WHERE payload_json LIKE ?1
                         ORDER BY global_seq DESC LIMIT 1",
                        params![format!("%{clean_cas}%")],
                        |r| r.get::<_, String>(0),
                    )
                    .optional()?
                {
                    if let Ok(eid) = EventId::from_str(&ev_s) {
                        return Ok(Some(("cas_blob".to_string(), eid)));
                    }
                }
            }

            Ok(None)
        })
    }

    // =========================================================================
    // Turn Reliability: Per-Thread FIFO Queue, Context Delivery & Orphan Reap
    // =========================================================================

    #[allow(clippy::too_many_arguments)]
    pub fn enqueue_thread_message(
        &self,
        queue_id: &str,
        thread_id: ThreadId,
        text: &str,
        media_ids: &[String],
        harness_override: Option<HarnessKind>,
        device_id: &str,
        now_ms: TimestampMs,
    ) -> Result<(QueuedMessageRecord, usize), StorageError> {
        let media_ids_json = serde_json::to_string(media_ids)?;
        let harness_str = harness_override.map(|h| h.as_str().to_string());
        let conn = self.writer.lock().expect("writer mutex poisoned");
        conn.execute(
            "INSERT INTO thread_queued_messages
             (queue_id, thread_id, text, media_ids_json, harness_override, device_id, status, turn_id, created_at_ms, updated_at_ms)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, 'queued', NULL, ?7, ?7)",
            params![
                queue_id,
                thread_id.to_string(),
                text,
                media_ids_json,
                harness_str,
                device_id,
                now_ms,
            ],
        )?;
        let pos: i64 = conn.query_row(
            "SELECT COUNT(*) FROM thread_queued_messages WHERE thread_id = ?1 AND status = 'queued'",
            params![thread_id.to_string()],
            |r| r.get(0),
        )?;
        Ok((
            QueuedMessageRecord {
                queue_id: queue_id.to_string(),
                thread_id,
                text: text.to_string(),
                media_ids: media_ids.to_vec(),
                harness_override,
                device_id: device_id.to_string(),
                status: "queued".to_string(),
                turn_id: None,
                created_at_ms: now_ms,
                updated_at_ms: now_ms,
            },
            pos.max(1) as usize,
        ))
    }

    pub fn list_queued_messages(
        &self,
        thread_id: ThreadId,
    ) -> Result<Vec<QueuedMessageRecord>, StorageError> {
        self.with_reader(|conn| {
            let mut stmt = conn.prepare(
                "SELECT queue_id, thread_id, text, media_ids_json, harness_override, device_id,
                        status, turn_id, created_at_ms, updated_at_ms
                 FROM thread_queued_messages
                 WHERE thread_id = ?1 AND status = 'queued'
                 ORDER BY created_at_ms ASC, queue_id ASC",
            )?;
            let rows = stmt
                .query_map(params![thread_id.to_string()], parse_queued_message_row)?
                .collect::<Result<Vec<_>, _>>()?;
            rows.into_iter().map(decode_queued_message_row).collect()
        })
    }

    pub fn peek_next_queued_message(
        &self,
        thread_id: ThreadId,
    ) -> Result<Option<QueuedMessageRecord>, StorageError> {
        self.with_reader(|conn| {
            let row = conn
                .query_row(
                    "SELECT queue_id, thread_id, text, media_ids_json, harness_override, device_id,
                            status, turn_id, created_at_ms, updated_at_ms
                     FROM thread_queued_messages
                     WHERE thread_id = ?1 AND status = 'queued'
                     ORDER BY created_at_ms ASC, queue_id ASC
                     LIMIT 1",
                    params![thread_id.to_string()],
                    parse_queued_message_row,
                )
                .optional()?;
            match row {
                Some(r) => Ok(Some(decode_queued_message_row(r)?)),
                None => Ok(None),
            }
        })
    }

    pub fn mark_queued_message_dispatched(
        &self,
        queue_id: &str,
        turn_id: TurnId,
        now_ms: TimestampMs,
    ) -> Result<bool, StorageError> {
        let conn = self.writer.lock().expect("writer mutex poisoned");
        let n = conn.execute(
            "UPDATE thread_queued_messages
             SET status = 'dispatched', turn_id = ?1, updated_at_ms = ?2
             WHERE queue_id = ?3 AND status = 'queued'",
            params![turn_id.to_string(), now_ms, queue_id],
        )?;
        Ok(n > 0)
    }

    pub fn cancel_queued_message(
        &self,
        thread_id: ThreadId,
        queue_id: &str,
        now_ms: TimestampMs,
    ) -> Result<bool, StorageError> {
        let conn = self.writer.lock().expect("writer mutex poisoned");
        let n = conn.execute(
            "UPDATE thread_queued_messages
             SET status = 'cancelled', updated_at_ms = ?1
             WHERE thread_id = ?2 AND queue_id = ?3 AND status = 'queued'",
            params![now_ms, thread_id.to_string(), queue_id],
        )?;
        Ok(n > 0)
    }

    pub fn cancel_all_queued_messages_for_thread(
        &self,
        thread_id: ThreadId,
        now_ms: TimestampMs,
    ) -> Result<Vec<QueuedMessageRecord>, StorageError> {
        let existing = self.list_queued_messages(thread_id)?;
        if existing.is_empty() {
            return Ok(Vec::new());
        }
        let conn = self.writer.lock().expect("writer mutex poisoned");
        conn.execute(
            "UPDATE thread_queued_messages
             SET status = 'cancelled', updated_at_ms = ?1
             WHERE thread_id = ?2 AND status = 'queued'",
            params![now_ms, thread_id.to_string()],
        )?;
        Ok(existing)
    }

    pub fn get_conversation_context_delivery(
        &self,
        thread_id: ThreadId,
        external_conv_id: &str,
    ) -> Result<Option<ConversationContextDelivery>, StorageError> {
        self.with_reader(|conn| {
            let row = conn
                .query_row(
                    "SELECT thread_id, external_conv_id, harness_kind, system_prompt_hash,
                            role_prompt_hash, skill_hashes_json, pinned_claim_hashes_json,
                            memory_hashes_json, mounted_tool_hashes_json, updated_at_ms
                     FROM conversation_context_deliveries
                     WHERE thread_id = ?1 AND external_conv_id = ?2",
                    params![thread_id.to_string(), external_conv_id],
                    |r| {
                        Ok((
                            r.get::<_, String>(0)?,
                            r.get::<_, String>(1)?,
                            r.get::<_, String>(2)?,
                            r.get::<_, Option<String>>(3)?,
                            r.get::<_, Option<String>>(4)?,
                            r.get::<_, String>(5)?,
                            r.get::<_, String>(6)?,
                            r.get::<_, String>(7)?,
                            r.get::<_, String>(8)?,
                            r.get::<_, i64>(9)?,
                        ))
                    },
                )
                .optional()?;
            let Some((
                tid,
                cid,
                harness_kind,
                system_prompt_hash,
                role_prompt_hash,
                skill_hashes_json,
                pinned_claim_hashes_json,
                memory_hashes_json,
                mounted_tool_hashes_json,
                updated_at_ms,
            )) = row
            else {
                return Ok(None);
            };
            Ok(Some(ConversationContextDelivery {
                thread_id: tid,
                external_conv_id: cid,
                harness_kind,
                system_prompt_hash,
                role_prompt_hash,
                skill_hashes: serde_json::from_str(&skill_hashes_json).unwrap_or_default(),
                pinned_claim_hashes: serde_json::from_str(&pinned_claim_hashes_json)
                    .unwrap_or_default(),
                memory_hashes: serde_json::from_str(&memory_hashes_json).unwrap_or_default(),
                mounted_tool_hashes: serde_json::from_str(&mounted_tool_hashes_json)
                    .unwrap_or_default(),
                updated_at_ms,
            }))
        })
    }

    pub fn upsert_conversation_context_delivery(
        &self,
        rec: &ConversationContextDelivery,
    ) -> Result<(), StorageError> {
        let skill_hashes_json = serde_json::to_string(&rec.skill_hashes)?;
        let pinned_claim_hashes_json = serde_json::to_string(&rec.pinned_claim_hashes)?;
        let memory_hashes_json = serde_json::to_string(&rec.memory_hashes)?;
        let mounted_tool_hashes_json = serde_json::to_string(&rec.mounted_tool_hashes)?;
        let conn = self.writer.lock().expect("writer mutex poisoned");
        conn.execute(
            "INSERT INTO conversation_context_deliveries
             (thread_id, external_conv_id, harness_kind, system_prompt_hash, role_prompt_hash,
              skill_hashes_json, pinned_claim_hashes_json, memory_hashes_json,
              mounted_tool_hashes_json, updated_at_ms)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)
             ON CONFLICT(thread_id, external_conv_id) DO UPDATE SET
               harness_kind = excluded.harness_kind,
               system_prompt_hash = excluded.system_prompt_hash,
               role_prompt_hash = excluded.role_prompt_hash,
               skill_hashes_json = excluded.skill_hashes_json,
               pinned_claim_hashes_json = excluded.pinned_claim_hashes_json,
               memory_hashes_json = excluded.memory_hashes_json,
               mounted_tool_hashes_json = excluded.mounted_tool_hashes_json,
               updated_at_ms = excluded.updated_at_ms",
            params![
                rec.thread_id,
                rec.external_conv_id,
                rec.harness_kind,
                rec.system_prompt_hash,
                rec.role_prompt_hash,
                skill_hashes_json,
                pinned_claim_hashes_json,
                memory_hashes_json,
                mounted_tool_hashes_json,
                rec.updated_at_ms,
            ],
        )?;
        Ok(())
    }

    /// Lists recorded process group IDs for non-terminal turns and active worker nodes so daemon
    /// startup recovery can reap orphaned harness subprocess groups cleanly.
    pub fn list_active_process_groups(&self) -> Result<Vec<i64>, StorageError> {
        self.with_reader(|conn| {
            let mut pgids = HashSet::new();
            {
                let mut stmt = conn.prepare(
                    "SELECT worker_pgid FROM turns
                     WHERE worker_pgid IS NOT NULL AND worker_pgid > 1
                       AND state NOT IN ('completed', 'interrupted', 'budget_exhausted', 'failed')",
                )?;
                let rows = stmt
                    .query_map([], |r| r.get::<_, i64>(0))?
                    .collect::<Result<Vec<_>, _>>()?;
                for p in rows {
                    pgids.insert(p);
                }
            }
            {
                let mut stmt = conn.prepare(
                    "SELECT worker_pgid FROM task_nodes
                     WHERE worker_pgid IS NOT NULL AND worker_pgid > 1
                       AND state IN ('provisioning', 'running', 'verifying')",
                )?;
                let rows = stmt
                    .query_map([], |r| r.get::<_, i64>(0))?
                    .collect::<Result<Vec<_>, _>>()?;
                for p in rows {
                    pgids.insert(p);
                }
            }
            Ok(pgids.into_iter().collect())
        })
    }
}

type RawQueuedMessageRow = (
    String,
    String,
    String,
    String,
    Option<String>,
    String,
    String,
    Option<String>,
    i64,
    i64,
);

fn parse_queued_message_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<RawQueuedMessageRow> {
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
    ))
}

fn decode_queued_message_row(
    row: RawQueuedMessageRow,
) -> Result<QueuedMessageRecord, StorageError> {
    let (
        queue_id,
        thread_s,
        text,
        media_ids_json,
        harness_s,
        device_id,
        status,
        turn_s,
        created_at_ms,
        updated_at_ms,
    ) = row;
    let thread_id = ThreadId::from_str(&thread_s)
        .map_err(|e| StorageError::CorruptRow(format!("queued thread_id: {e}")))?;
    let media_ids: Vec<String> = serde_json::from_str(&media_ids_json).unwrap_or_default();
    let harness_override = match harness_s {
        Some(h) => Some(serde_json::from_str::<HarnessKind>(&format!("\"{h}\""))?),
        None => None,
    };
    let turn_id = match turn_s {
        Some(t) => Some(
            TurnId::from_str(&t)
                .map_err(|e| StorageError::CorruptRow(format!("queued turn_id: {e}")))?,
        ),
        None => None,
    };
    Ok(QueuedMessageRecord {
        queue_id,
        thread_id,
        text,
        media_ids,
        harness_override,
        device_id,
        status,
        turn_id,
        created_at_ms,
        updated_at_ms,
    })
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
    let has_v3: bool = conn
        .query_row(
            "SELECT 1 FROM schema_migrations WHERE version = 3",
            [],
            |_| Ok(true),
        )
        .optional()?
        .unwrap_or(false);
    if !has_v3 {
        conn.execute_batch(SPRINT3_SCHEMA_SQL)?;
        conn.execute(
            "INSERT OR IGNORE INTO schema_migrations (version, applied_at_ms) VALUES (3, 0)",
            [],
        )?;
    }
    let has_v4: bool = conn
        .query_row(
            "SELECT 1 FROM schema_migrations WHERE version = 4",
            [],
            |_| Ok(true),
        )
        .optional()?
        .unwrap_or(false);
    if !has_v4 {
        conn.execute_batch(SPRINT4_SCHEMA_SQL)?;
        conn.execute(
            "INSERT OR IGNORE INTO schema_migrations (version, applied_at_ms) VALUES (4, 0)",
            [],
        )?;
    }
    let has_v5: bool = conn
        .query_row(
            "SELECT 1 FROM schema_migrations WHERE version = 5",
            [],
            |_| Ok(true),
        )
        .optional()?
        .unwrap_or(false);
    if !has_v5 {
        conn.execute_batch(WATCHES_SCHEMA_SQL)?;
        conn.execute(
            "INSERT OR IGNORE INTO schema_migrations (version, applied_at_ms) VALUES (5, 0)",
            [],
        )?;
    }
    let has_v6: bool = conn
        .query_row(
            "SELECT 1 FROM schema_migrations WHERE version = 6",
            [],
            |_| Ok(true),
        )
        .optional()?
        .unwrap_or(false);
    if !has_v6 {
        conn.execute_batch(WATCH_FOLLOWUPS_SCHEMA_SQL)?;
        conn.execute(
            "INSERT OR IGNORE INTO schema_migrations (version, applied_at_ms) VALUES (6, 0)",
            [],
        )?;
    }
    let has_v7: bool = conn
        .query_row(
            "SELECT 1 FROM schema_migrations WHERE version = 7",
            [],
            |_| Ok(true),
        )
        .optional()?
        .unwrap_or(false);
    if !has_v7 {
        conn.execute_batch(MEDIA_ATTACHMENTS_SCHEMA_SQL)?;
        conn.execute(
            "INSERT OR IGNORE INTO schema_migrations (version, applied_at_ms) VALUES (7, 0)",
            [],
        )?;
    }
    let has_v8: bool = conn
        .query_row(
            "SELECT 1 FROM schema_migrations WHERE version = 8",
            [],
            |_| Ok(true),
        )
        .optional()?
        .unwrap_or(false);
    if !has_v8 {
        apply_migration_0008(conn)?;
        conn.execute(
            "INSERT OR IGNORE INTO schema_migrations (version, applied_at_ms) VALUES (8, 0)",
            [],
        )?;
    }
    let has_v9: bool = conn
        .query_row(
            "SELECT 1 FROM schema_migrations WHERE version = 9",
            [],
            |_| Ok(true),
        )
        .optional()?
        .unwrap_or(false);
    if !has_v9 {
        apply_migration_0009(conn)?;
        conn.execute(
            "INSERT OR IGNORE INTO schema_migrations (version, applied_at_ms) VALUES (9, 0)",
            [],
        )?;
    }
    let has_v10: bool = conn
        .query_row(
            "SELECT 1 FROM schema_migrations WHERE version = 10",
            [],
            |_| Ok(true),
        )
        .optional()?
        .unwrap_or(false);
    if !has_v10 {
        conn.execute_batch(DECISION_INBOX_SCHEMA_SQL)?;
        conn.execute(
            "INSERT OR IGNORE INTO schema_migrations (version, applied_at_ms) VALUES (10, 0)",
            [],
        )?;
    }
    let has_v11: bool = conn
        .query_row(
            "SELECT 1 FROM schema_migrations WHERE version = 11",
            [],
            |_| Ok(true),
        )
        .optional()?
        .unwrap_or(false);
    if !has_v11 {
        conn.execute_batch(DECISION_FOLLOWUPS_SCHEMA_SQL)?;
        conn.execute(
            "INSERT OR IGNORE INTO schema_migrations (version, applied_at_ms) VALUES (11, 0)",
            [],
        )?;
    }
    let has_v12: bool = conn
        .query_row(
            "SELECT 1 FROM schema_migrations WHERE version = 12",
            [],
            |_| Ok(true),
        )
        .optional()?
        .unwrap_or(false);
    if !has_v12 {
        apply_migration_0012(conn)?;
        conn.execute(
            "INSERT OR IGNORE INTO schema_migrations (version, applied_at_ms) VALUES (12, 0)",
            [],
        )?;
    }
    let has_v13: bool = conn
        .query_row(
            "SELECT 1 FROM schema_migrations WHERE version = 13",
            [],
            |_| Ok(true),
        )
        .optional()?
        .unwrap_or(false);
    if !has_v13 {
        conn.execute_batch(INBOX_EXPIRY_SCHEMA_SQL)?;
        conn.execute(
            "INSERT OR IGNORE INTO schema_migrations (version, applied_at_ms) VALUES (13, 0)",
            [],
        )?;
    }
    Ok(())
}

fn apply_migration_0012(conn: &Connection) -> Result<(), StorageError> {
    let mut existing_cols = HashSet::new();
    {
        let mut stmt = conn.prepare("PRAGMA table_info(turns)")?;
        let cols = stmt
            .query_map([], |r| r.get::<_, String>(1))?
            .collect::<Result<Vec<_>, _>>()?;
        for col in cols {
            existing_cols.insert(col);
        }
    }
    let alter_defs: &[(&str, &str)] = &[
        ("backgrounded", "INTEGER NOT NULL DEFAULT 0"),
        ("backgrounded_at_ms", "INTEGER"),
        ("worker_pgid", "INTEGER"),
    ];
    for (col, ddl) in alter_defs {
        if !existing_cols.contains(*col) {
            conn.execute_batch(&format!("ALTER TABLE turns ADD COLUMN {col} {ddl};"))?;
        }
    }
    conn.execute_batch(TURN_RELIABILITY_SCHEMA_SQL)?;
    Ok(())
}

fn apply_migration_0009(conn: &Connection) -> Result<(), StorageError> {
    let mut existing_cols = HashSet::new();
    {
        let mut stmt = conn.prepare("PRAGMA table_info(threads)")?;
        let cols = stmt
            .query_map([], |r| r.get::<_, String>(1))?
            .collect::<Result<Vec<_>, _>>()?;
        for col in cols {
            existing_cols.insert(col);
        }
    }
    if !existing_cols.contains("title_source") {
        conn.execute_batch(THREAD_TITLE_SOURCE_SCHEMA_SQL)?;
    }
    // Deterministic backfill matching event-log replay semantics so `mrd replay-verify`
    // stays bit-identical across pre-0009 databases upgraded in place.
    conn.execute_batch(
        "UPDATE threads
         SET title_source = CASE
             WHEN title = 'New conversation' THEN 'default'
             WHEN EXISTS (
                 SELECT 1 FROM events e
                 WHERE e.thread_id = threads.thread_id
                   AND e.kind = 'thread_created'
                   AND json_extract(e.payload_json, '$.title') = 'New conversation'
             ) THEN 'fallback_snippet'
             ELSE 'user'
         END
         WHERE title_source = 'default' AND title != 'New conversation';",
    )?;
    Ok(())
}

fn apply_migration_0008(conn: &Connection) -> Result<(), StorageError> {
    let mut existing_cols = HashSet::new();
    {
        let mut stmt = conn.prepare("PRAGMA table_info(notifications_log)")?;
        let cols = stmt
            .query_map([], |r| r.get::<_, String>(1))?
            .collect::<Result<Vec<_>, _>>()?;
        for col in cols {
            existing_cols.insert(col);
        }
    }

    if !existing_cols.contains("triage_state") {
        conn.execute_batch(NOTIFICATION_TRIAGE_SCHEMA_SQL)?;
    } else {
        // Defensive idempotency if a partially migrated DB already has some columns.
        let alter_defs: &[(&str, &str)] = &[
            ("snoozed_until", "TEXT"),
            ("resolved_at", "TEXT"),
            ("target_key", "TEXT"),
            ("target_kind", "TEXT"),
            ("target_id", "TEXT"),
            ("watch_id", "TEXT"),
            ("thread_id", "TEXT"),
            ("occurrence_count", "INTEGER NOT NULL DEFAULT 1"),
            ("last_seen_at", "TEXT"),
            ("metadata_json", "TEXT NOT NULL DEFAULT '{}'"),
        ];
        for (col, ddl) in alter_defs {
            if !existing_cols.contains(*col) {
                conn.execute_batch(&format!(
                    "ALTER TABLE notifications_log ADD COLUMN {col} {ddl};"
                ))?;
            }
        }
        conn.execute_batch(
            "CREATE INDEX IF NOT EXISTS idx_notifications_target_triage
                 ON notifications_log(target_key, triage_state);
             CREATE INDEX IF NOT EXISTS idx_notifications_triage_snooze
                 ON notifications_log(triage_state, snoozed_until);
             CREATE INDEX IF NOT EXISTS idx_notifications_watch_id
                 ON notifications_log(watch_id);",
        )?;
    }

    backfill_notification_triage_rows(conn)?;
    Ok(())
}

fn backfill_notification_triage_rows(conn: &Connection) -> Result<(), StorageError> {
    struct BackfillRow {
        notif_id: String,
        title: String,
        dedup_key: String,
        created_at_ms: i64,
        target_key: Option<String>,
        last_seen_at: Option<String>,
    }
    let rows: Vec<BackfillRow> = {
        let mut stmt = conn.prepare(
            "SELECT notification_id, title, dedup_key, created_at_ms, target_key, last_seen_at
             FROM notifications_log",
        )?;
        stmt.query_map([], |r| {
            Ok(BackfillRow {
                notif_id: r.get(0)?,
                title: r.get(1)?,
                dedup_key: r.get(2)?,
                created_at_ms: r.get(3)?,
                target_key: r.get(4)?,
                last_seen_at: r.get(5)?,
            })
        })?
        .collect::<Result<Vec<_>, _>>()?
    };

    for row in rows {
        let exact_last_seen = format_rfc3339_utc_ms(row.created_at_ms);
        let derived = if row.target_key.is_none() {
            derive_notification_target(&row.title, &row.dedup_key)
        } else {
            None
        };
        if let Some(target) = derived {
            conn.execute(
                "UPDATE notifications_log
                 SET target_kind = COALESCE(target_kind, ?1),
                     target_id = COALESCE(target_id, ?2),
                     target_key = COALESCE(target_key, ?3),
                     last_seen_at = ?4
                 WHERE notification_id = ?5",
                params![
                    target.kind,
                    target.id,
                    target.key,
                    exact_last_seen,
                    row.notif_id
                ],
            )?;
        } else if row.last_seen_at.as_deref() != Some(exact_last_seen.as_str()) {
            conn.execute(
                "UPDATE notifications_log SET last_seen_at = ?1 WHERE notification_id = ?2",
                params![exact_last_seen, row.notif_id],
            )?;
        }
    }
    Ok(())
}

pub type ActiveWatchLookup = (HashSet<String>, HashSet<(String, String)>);

#[derive(Debug, Clone)]
pub struct CachedDecisionContext {
    pub target_key: String,
    pub content_hash: String,
    pub payload: DecisionCardPayload,
    pub source_kind: String,
    pub option_source: String,
    pub fetched_at_ms: TimestampMs,
    pub updated_at_ms: TimestampMs,
}

#[derive(Debug, Clone)]
pub struct BeginNotificationDeliveryInput {
    pub notification_id: NotificationId,
    pub delivery_mode: DecisionDeliveryMode,
    pub target_ref: Option<String>,
    pub selected_option_id: Option<String>,
    pub selected_option_label: Option<String>,
    pub answer_text: Option<String>,
    pub formatted_payload: Option<String>,
    pub content_hash: String,
    pub notification_is_resolved: bool,
    pub now_ms: TimestampMs,
}

#[derive(Debug, Clone)]
pub struct FinishNotificationDeliveryInput {
    pub notification_id: NotificationId,
    pub status: DecisionDeliveryStatus,
    pub delivery_mode: DecisionDeliveryMode,
    pub target_ref: Option<String>,
    pub selected_option_id: Option<String>,
    pub selected_option_label: Option<String>,
    pub answer_text: Option<String>,
    pub formatted_payload: Option<String>,
    pub content_hash: String,
    pub error_text: Option<String>,
    pub now_ms: TimestampMs,
}

#[derive(Debug, Clone)]
pub enum DeliveryClaimResult {
    Claimed,
    AlreadyDelivered(DecisionDeliveryRecord),
    InProgress,
}

#[allow(clippy::type_complexity)]
type DeliveryRawRow = (
    String,
    String,
    Option<String>,
    Option<String>,
    Option<String>,
    Option<String>,
    Option<String>,
    String,
    Option<String>,
);

fn read_delivery_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<DeliveryRawRow> {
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
    ))
}

fn decode_delivery_row(raw: DeliveryRawRow) -> Result<DecisionDeliveryRecord, StorageError> {
    let (
        status_s,
        mode_s,
        target_ref,
        selected_option_id,
        selected_option_label,
        answer_text,
        error,
        attempted_at,
        delivered_at,
    ) = raw;
    let status = DecisionDeliveryStatus::from_str(&status_s)
        .map_err(|e| StorageError::CorruptRow(format!("delivery_status: {e}")))?;
    let mode = DecisionDeliveryMode::from_str(&mode_s)
        .map_err(|e| StorageError::CorruptRow(format!("delivery_mode: {e}")))?;
    Ok(DecisionDeliveryRecord {
        status,
        mode,
        target_ref,
        selected_option_id,
        selected_option_label,
        answer_text,
        error,
        attempted_at: Some(attempted_at),
        delivered_at,
    })
}

#[allow(clippy::type_complexity)]
type NotificationRawRow = (
    String,
    String,
    String,
    String,
    String,
    Option<String>,
    String,
    String,
    i64,
    String,
    Option<String>,
    Option<String>,
    Option<String>,
    Option<String>,
    Option<String>,
    Option<String>,
    Option<String>,
    i64,
    Option<String>,
    String,
);

fn read_notification_raw_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<NotificationRawRow> {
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
    ))
}

fn decode_notification_row(raw: NotificationRawRow) -> Result<NotificationRecord, StorageError> {
    let (
        id_s,
        urg_s,
        channel,
        title,
        body,
        route,
        dedup_key,
        status,
        created_at_ms,
        triage_s,
        snoozed_until,
        resolved_at,
        target_key,
        target_kind,
        target_id,
        watch_id,
        thread_id_s,
        occ_i64,
        last_seen_at,
        metadata_json,
    ) = raw;
    let urgency: NotificationUrgency = serde_json::from_str(&format!("\"{urg_s}\""))?;
    let triage_state = NotificationTriageState::from_str(&triage_s)
        .map_err(|e| StorageError::CorruptRow(format!("triage_state: {e}")))?;
    let thread_id = match thread_id_s {
        Some(s) if !s.trim().is_empty() => Some(
            ThreadId::from_str(s.trim())
                .map_err(|e| StorageError::CorruptRow(format!("notification thread_id: {e}")))?,
        ),
        _ => None,
    };
    Ok(NotificationRecord {
        notification_id: NotificationId::from_str(&id_s)
            .map_err(|e| StorageError::CorruptRow(format!("notification_id: {e}")))?,
        urgency,
        channel,
        title,
        body,
        route,
        dedup_key,
        status,
        created_at_ms,
        triage_state,
        snoozed_until,
        resolved_at,
        target_key,
        target_kind,
        target_id,
        watch_id,
        thread_id,
        occurrence_count: occ_i64.max(1) as u32,
        last_seen_at,
        metadata_json,
    })
}

type MediaRawRow = (
    String,
    Option<String>,
    Option<String>,
    String,
    String,
    i64,
    String,
    String,
    Option<String>,
    Option<String>,
    Option<String>,
    Option<String>,
    Option<i64>,
    i64,
);

fn map_media_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<MediaRawRow> {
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
    ))
}

fn parse_media_row(raw: MediaRawRow) -> Result<MediaAttachmentRecord, StorageError> {
    let (
        media_id_s,
        thread_id_s,
        message_id_s,
        kind_s,
        mime_type,
        byte_size,
        sha256,
        rel_path,
        transcript,
        transcript_status,
        transcript_error,
        cache_key,
        duration_ms,
        created_at_ms,
    ) = raw;
    let media_id = MediaId::from_str(&media_id_s)
        .map_err(|e| StorageError::CorruptRow(format!("media_id: {e}")))?;
    let thread_id = match thread_id_s {
        Some(s) => Some(
            ThreadId::from_str(&s)
                .map_err(|e| StorageError::CorruptRow(format!("media thread_id: {e}")))?,
        ),
        None => None,
    };
    let message_id = match message_id_s {
        Some(s) => Some(
            MessageId::from_str(&s)
                .map_err(|e| StorageError::CorruptRow(format!("media message_id: {e}")))?,
        ),
        None => None,
    };
    let kind = MediaKind::from_str(&kind_s).map_err(StorageError::CorruptRow)?;
    Ok(MediaAttachmentRecord {
        media_id,
        thread_id,
        message_id,
        kind,
        mime_type,
        byte_size: byte_size.max(0) as u64,
        sha256,
        rel_path,
        transcript,
        transcript_status,
        transcript_error,
        cache_key,
        duration_ms,
        created_at_ms,
    })
}

struct WatchRawRow {
    watch_id: String,
    kind: String,
    target: String,
    thread_id: Option<String>,
    source: String,
    label: Option<String>,
    title: Option<String>,
    created_at_ms: i64,
    expires_at_ms: i64,
    poll_interval_secs: i64,
    last_polled_at_ms: Option<i64>,
    last_state: String,
    last_notified_state: Option<String>,
    status: String,
    options_json: String,
    last_summary: Option<String>,
    last_error: Option<String>,
    consecutive_errors: i64,
    error_notified: i64,
    updated_at_ms: i64,
    follow_up_prompt: Option<String>,
    follow_up_on_json: String,
    follow_up_thread_id: Option<String>,
    follow_up_max_runs: i64,
    follow_up_runs_count: i64,
    follow_up_last_triggered_at_ms: Option<i64>,
    follow_up_last_run_id: Option<String>,
}

fn map_watch_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<WatchRawRow> {
    Ok(WatchRawRow {
        watch_id: row.get(0)?,
        kind: row.get(1)?,
        target: row.get(2)?,
        thread_id: row.get(3)?,
        source: row.get(4)?,
        label: row.get(5)?,
        title: row.get(6)?,
        created_at_ms: row.get(7)?,
        expires_at_ms: row.get(8)?,
        poll_interval_secs: row.get(9)?,
        last_polled_at_ms: row.get(10)?,
        last_state: row.get(11)?,
        last_notified_state: row.get(12)?,
        status: row.get(13)?,
        options_json: row.get(14)?,
        last_summary: row.get(15)?,
        last_error: row.get(16)?,
        consecutive_errors: row.get(17)?,
        error_notified: row.get(18)?,
        updated_at_ms: row.get(19)?,
        follow_up_prompt: row.get(20)?,
        follow_up_on_json: row.get(21)?,
        follow_up_thread_id: row.get(22)?,
        follow_up_max_runs: row.get(23)?,
        follow_up_runs_count: row.get(24)?,
        follow_up_last_triggered_at_ms: row.get(25)?,
        follow_up_last_run_id: row.get(26)?,
    })
}

fn parse_watch_row(r: WatchRawRow) -> Result<WatchRecord, StorageError> {
    let watch_id = WatchId::from_str(&r.watch_id)
        .map_err(|e| StorageError::CorruptRow(format!("watch_id '{}': {e}", r.watch_id)))?;
    let kind = WatchKind::from_str(&r.kind)
        .map_err(|e| StorageError::CorruptRow(format!("watch kind '{}': {e}", r.kind)))?;
    let thread_id = match r.thread_id {
        Some(s) => Some(
            ThreadId::from_str(&s)
                .map_err(|e| StorageError::CorruptRow(format!("watch thread_id '{s}': {e}")))?,
        ),
        None => None,
    };
    let follow_up_thread_id = match r.follow_up_thread_id {
        Some(s) => Some(ThreadId::from_str(&s).map_err(|e| {
            StorageError::CorruptRow(format!("watch follow_up_thread_id '{s}': {e}"))
        })?),
        None => None,
    };
    let source = WatchSource::from_str(&r.source)
        .map_err(|e| StorageError::CorruptRow(format!("watch source '{}': {e}", r.source)))?;
    let status = WatchStatus::from_str(&r.status)
        .map_err(|e| StorageError::CorruptRow(format!("watch status '{}': {e}", r.status)))?;
    let follow_up_on: Vec<String> = serde_json::from_str(&r.follow_up_on_json).map_err(|e| {
        StorageError::CorruptRow(format!(
            "watch follow_up_on_json '{}': {e}",
            r.follow_up_on_json
        ))
    })?;
    Ok(WatchRecord {
        watch_id,
        kind,
        target: r.target,
        thread_id,
        source,
        label: r.label,
        title: r.title,
        created_at_ms: r.created_at_ms,
        expires_at_ms: r.expires_at_ms,
        poll_interval_secs: r.poll_interval_secs.max(1) as u64,
        last_polled_at_ms: r.last_polled_at_ms,
        last_state: r.last_state,
        last_notified_state: r.last_notified_state,
        status,
        options_json: r.options_json,
        last_summary: r.last_summary,
        last_error: r.last_error,
        consecutive_errors: r.consecutive_errors.max(0) as u32,
        error_notified: r.error_notified != 0,
        updated_at_ms: r.updated_at_ms,
        follow_up_prompt: r.follow_up_prompt,
        follow_up_on,
        follow_up_thread_id,
        follow_up_max_runs: r.follow_up_max_runs.clamp(1, 3) as u32,
        follow_up_runs_count: r.follow_up_runs_count.max(0) as u32,
        follow_up_last_triggered_at_ms: r.follow_up_last_triggered_at_ms,
        follow_up_last_run_id: r.follow_up_last_run_id,
    })
}

fn query_watch_by_id_conn(
    conn: &Connection,
    watch_id: WatchId,
) -> Result<Option<WatchRecord>, StorageError> {
    let sql = format!("{WATCH_SELECT_SQL} WHERE watch_id = ?1");
    let mut stmt = conn.prepare(&sql)?;
    let row = stmt
        .query_row(params![watch_id.to_string()], map_watch_row)
        .optional()?;
    row.map(parse_watch_row).transpose()
}

fn query_active_watch_by_target_conn(
    conn: &Connection,
    kind: WatchKind,
    target: &str,
) -> Result<Option<WatchRecord>, StorageError> {
    let sql =
        format!("{WATCH_SELECT_SQL} WHERE kind = ?1 AND target = ?2 AND status = 'active' LIMIT 1");
    let mut stmt = conn.prepare(&sql)?;
    let row = stmt
        .query_row(params![kind.as_str(), target], map_watch_row)
        .optional()?;
    row.map(parse_watch_row).transpose()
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
        Some(hex_str) => Ok(Some(CasHash::from_hex(&hex_str).map_err(|e| {
            StorageError::CorruptRow(format!("cas hash '{hex_str}': {e}"))
        })?)),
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
            let title_source = if title == meridian_kernel::DEFAULT_THREAD_TITLE {
                ThreadTitleSource::Default
            } else {
                ThreadTitleSource::User
            };
            tx.execute(
                "INSERT INTO threads
                 (thread_id, title, title_source, default_tier, harness_kind, mounted_tools_json, mounted_skills_json,
                  active_turn_id, last_stream_seq, created_at_ms, updated_at_ms, archived)
                 VALUES (?1, ?2, ?3, ?4, ?5, '[]', '[]', NULL, ?6, ?7, ?7, 0)",
                params![
                    tid.to_string(),
                    title,
                    title_source.as_str(),
                    default_tier.as_str(),
                    harness_kind.as_str(),
                    ev.stream_seq.unwrap_or(1) as i64,
                    ev.occurred_at_ms,
                ],
            )?;
        }

        EventPayload::ThreadTitleUpdated { title, source } => {
            if let Some(tid) = ev.thread_id {
                tx.execute(
                    "UPDATE threads
                     SET title = ?1, title_source = ?2, updated_at_ms = ?3
                     WHERE thread_id = ?4",
                    params![title, source.as_str(), ev.occurred_at_ms, tid.to_string()],
                )?;
            }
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
                     title_source = CASE WHEN title = 'New conversation' AND length(?2) > 0 THEN 'fallback_snippet' ELSE title_source END,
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

        EventPayload::TurnBackgrounded { turn_id, .. } => {
            tx.execute(
                "UPDATE turns SET backgrounded = 1, backgrounded_at_ms = ?1, updated_at_ms = ?1 WHERE turn_id = ?2",
                params![ev.occurred_at_ms, turn_id.to_string()],
            )?;
        }

        EventPayload::TurnProcessLinked { turn_id, pgid } => {
            tx.execute(
                "UPDATE turns SET worker_pgid = ?1, updated_at_ms = ?2 WHERE turn_id = ?3",
                params![*pgid, ev.occurred_at_ms, turn_id.to_string()],
            )?;
        }

        EventPayload::SystemNoticeRecorded {
            turn_id,
            message_id,
            text,
            notice_kind,
        } => {
            let tid = ev.thread_id.ok_or_else(|| {
                StorageError::CorruptRow("SystemNoticeRecorded missing thread_id".into())
            })?;
            let model = format!("system:{notice_kind}");
            tx.execute(
                "INSERT INTO messages
                 (message_id, thread_id, turn_id, role, content_text, content_cas_hash, harness_kind, model, stream_seq, created_at_ms)
                 VALUES (?1, ?2, ?3, 'system', ?4, NULL, NULL, ?5, ?6, ?7)",
                params![
                    message_id.to_string(),
                    tid.to_string(),
                    turn_id.to_string(),
                    text,
                    model,
                    ev.stream_seq.unwrap_or(0) as i64,
                    ev.occurred_at_ms,
                ],
            )?;
            tx.execute(
                "UPDATE turns SET updated_at_ms = ?1 WHERE turn_id = ?2",
                params![ev.occurred_at_ms, turn_id.to_string()],
            )?;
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
            target_key,
            target_kind,
            target_id,
            watch_id,
            metadata_json,
            initial_triage_state,
        } => {
            let now_rfc = format_rfc3339_utc_ms(ev.occurred_at_ms);
            let (resolved_kind, resolved_id, resolved_key) = if let Some(tk) = target_key {
                if let Some(parsed) = parse_target_key(tk) {
                    (
                        target_kind.clone().or(Some(parsed.kind)),
                        target_id.clone().or(Some(parsed.id)),
                        Some(tk.clone()),
                    )
                } else {
                    (target_kind.clone(), target_id.clone(), Some(tk.clone()))
                }
            } else if let Some(parsed) = derive_notification_target(title, dedup_key) {
                (
                    target_kind.clone().or(Some(parsed.kind)),
                    target_id.clone().or(Some(parsed.id)),
                    Some(parsed.key),
                )
            } else {
                (target_kind.clone(), target_id.clone(), None)
            };

            let eff_initial = initial_triage_state.unwrap_or(NotificationTriageState::Open);
            let existing_by_id = tx
                .query_row(
                    &format!("{NOTIFICATION_SELECT_SQL} WHERE notification_id = ?1"),
                    params![notification_id.to_string()],
                    read_notification_raw_row,
                )
                .optional()?
                .map(decode_notification_row)
                .transpose()?;

            let existing = if existing_by_id.is_some() {
                existing_by_id
            } else if let Some(ref tk) = *target_key
                && eff_initial != NotificationTriageState::Resolved
            {
                tx.query_row(
                    &format!(
                        "{NOTIFICATION_SELECT_SQL}
                         WHERE target_key = ?1
                           AND triage_state IN ('open', 'snoozed', 'acknowledged')
                         ORDER BY created_at_ms DESC, notification_id DESC
                         LIMIT 1"
                    ),
                    params![tk],
                    read_notification_raw_row,
                )
                .optional()?
                .map(decode_notification_row)
                .transpose()?
            } else {
                None
            };

            if let Some(ex) = existing {
                let severity_escalated = *urgency < ex.urgency;
                let state_changed = dedup_key != &ex.dedup_key;
                let snooze_expired = ex.triage_state == NotificationTriageState::Snoozed
                    && is_snooze_expired(ex.snoozed_until.as_deref(), ev.occurred_at_ms);
                let (next_state, next_snoozed_until) = if (ex.triage_state
                    == NotificationTriageState::Snoozed
                    && (severity_escalated || state_changed || snooze_expired))
                    || (ex.triage_state == NotificationTriageState::Acknowledged
                        && (severity_escalated || state_changed))
                {
                    (NotificationTriageState::Open, None)
                } else {
                    (ex.triage_state, ex.snoozed_until)
                };
                let next_occ = ex.occurrence_count.saturating_add(1) as i64;
                let next_meta = metadata_json.as_deref().unwrap_or(&ex.metadata_json);
                tx.execute(
                    "UPDATE notifications_log
                     SET urgency = ?1,
                         channel = ?2,
                         title = ?3,
                         body = ?4,
                         route = ?5,
                         dedup_key = ?6,
                         status = ?7,
                         triage_state = ?8,
                         snoozed_until = ?9,
                         resolved_at = NULL,
                         target_key = COALESCE(?10, target_key),
                         target_kind = COALESCE(?11, target_kind),
                         target_id = COALESCE(?12, target_id),
                         watch_id = COALESCE(?13, watch_id),
                         occurrence_count = ?14,
                         last_seen_at = ?15,
                         metadata_json = ?16
                     WHERE notification_id = ?17",
                    params![
                        urgency.as_str(),
                        channel,
                        title,
                        body,
                        route,
                        dedup_key,
                        status,
                        next_state.as_str(),
                        next_snoozed_until,
                        resolved_key,
                        resolved_kind,
                        resolved_id,
                        watch_id,
                        next_occ,
                        now_rfc,
                        next_meta,
                        ex.notification_id.to_string(),
                    ],
                )?;
            } else {
                let resolved_at = if eff_initial == NotificationTriageState::Resolved {
                    Some(now_rfc.clone())
                } else {
                    None
                };
                let meta_str = metadata_json.as_deref().unwrap_or("{}");
                tx.execute(
                    "INSERT INTO notifications_log
                     (notification_id, urgency, channel, title, body, route, dedup_key, status, created_at_ms,
                      triage_state, snoozed_until, resolved_at, target_key, target_kind, target_id,
                      watch_id, thread_id, occurrence_count, last_seen_at, metadata_json)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, NULL, ?11, ?12, ?13, ?14, ?15, NULL, 1, ?16, ?17)",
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
                        eff_initial.as_str(),
                        resolved_at,
                        resolved_key,
                        resolved_kind,
                        resolved_id,
                        watch_id,
                        now_rfc,
                        meta_str,
                    ],
                )?;
            }
        }

        EventPayload::NotificationTriaged {
            notification_id,
            triage_state,
            snoozed_until,
            resolved_at,
        } => {
            tx.execute(
                "UPDATE notifications_log
                 SET triage_state = ?1,
                     snoozed_until = ?2,
                     resolved_at = ?3
                 WHERE notification_id = ?4",
                params![
                    triage_state.as_str(),
                    snoozed_until,
                    resolved_at,
                    notification_id.to_string(),
                ],
            )?;
        }

        EventPayload::NotificationThreadLinked {
            notification_id,
            thread_id,
        } => {
            tx.execute(
                "UPDATE notifications_log
                 SET thread_id = ?1
                 WHERE notification_id = ?2",
                params![thread_id.to_string(), notification_id.to_string()],
            )?;
        }

        EventPayload::NotificationsReconciled {
            target_key,
            watch_id,
            resolved_at,
        } => {
            tx.execute(
                "UPDATE notifications_log
                 SET triage_state = 'resolved',
                     snoozed_until = NULL,
                     resolved_at = ?1
                 WHERE triage_state IN ('open', 'snoozed', 'acknowledged')
                   AND (
                     (?2 IS NOT NULL AND target_key = ?2)
                     OR (?3 IS NOT NULL AND watch_id = ?3)
                   )",
                params![resolved_at, target_key, watch_id],
            )?;
        }

        EventPayload::NotificationAnswered {
            notification_id,
            delivery_mode,
            delivery_status,
            target_ref,
            selected_option_id,
            selected_option_label,
            answer_text,
            error,
            attempted_at,
            resolved_at,
        } => {
            let existing_meta: Option<String> = tx
                .query_row(
                    "SELECT metadata_json FROM notifications_log WHERE notification_id = ?1",
                    params![notification_id.to_string()],
                    |r| r.get(0),
                )
                .optional()?;
            if let Some(meta_str) = existing_meta {
                let delivery = DecisionDeliveryRecord {
                    status: *delivery_status,
                    mode: *delivery_mode,
                    target_ref: target_ref.clone(),
                    selected_option_id: selected_option_id.clone(),
                    selected_option_label: selected_option_label.clone(),
                    answer_text: answer_text.clone(),
                    error: error.clone(),
                    attempted_at: Some(attempted_at.clone()),
                    delivered_at: resolved_at.clone(),
                };
                let next_meta = merge_notification_answer_metadata(&meta_str, &delivery);
                if *delivery_status == DecisionDeliveryStatus::Delivered {
                    tx.execute(
                        "UPDATE notifications_log
                         SET triage_state = 'resolved',
                             snoozed_until = NULL,
                             resolved_at = ?1,
                             metadata_json = ?2
                         WHERE notification_id = ?3",
                        params![resolved_at, next_meta, notification_id.to_string()],
                    )?;
                } else {
                    tx.execute(
                        "UPDATE notifications_log
                         SET metadata_json = ?1
                         WHERE notification_id = ?2",
                        params![next_meta, notification_id.to_string()],
                    )?;
                }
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

        EventPayload::ToolsMounted { tool_ids, .. } => {
            if let Some(tid) = ev.thread_id {
                let existing_json: Option<String> = tx
                    .query_row(
                        "SELECT mounted_tools_json FROM threads WHERE thread_id = ?1",
                        params![tid.to_string()],
                        |r| r.get(0),
                    )
                    .optional()?;
                if let Some(cur_json) = existing_json {
                    let mut list: Vec<String> = serde_json::from_str(&cur_json).unwrap_or_default();
                    for tool_id in tool_ids {
                        if !list.iter().any(|x| x == tool_id) {
                            list.push(tool_id.clone());
                        }
                    }
                    tx.execute(
                        "UPDATE threads SET mounted_tools_json = ?1, updated_at_ms = ?2 WHERE thread_id = ?3",
                        params![
                            serde_json::to_string(&list)?,
                            ev.occurred_at_ms,
                            tid.to_string()
                        ],
                    )?;
                }
            }
        }

        EventPayload::SkillLoaded { skill_id, .. } => {
            if let Some(tid) = ev.thread_id {
                let existing_json: Option<String> = tx
                    .query_row(
                        "SELECT mounted_skills_json FROM threads WHERE thread_id = ?1",
                        params![tid.to_string()],
                        |r| r.get(0),
                    )
                    .optional()?;
                if let Some(cur_json) = existing_json {
                    let mut list: Vec<String> = serde_json::from_str(&cur_json).unwrap_or_default();
                    if !list.iter().any(|x| x == skill_id) {
                        list.push(skill_id.clone());
                    }
                    tx.execute(
                        "UPDATE threads SET mounted_skills_json = ?1, updated_at_ms = ?2 WHERE thread_id = ?3",
                        params![
                            serde_json::to_string(&list)?,
                            ev.occurred_at_ms,
                            tid.to_string()
                        ],
                    )?;
                }
            }
        }

        EventPayload::ContextCompacted {
            compaction_id,
            parent_compaction_id,
            span_start_seq,
            span_end_seq,
            compaction_cas_hash,
            summary_text,
            pointer_stubs_json,
            tokens_before,
            tokens_after,
        } => {
            if let Some(tid) = ev.thread_id {
                ensure_cas_meta_tx(
                    tx,
                    compaction_cas_hash,
                    "application/json",
                    summary_text.len(),
                    ev.occurred_at_ms,
                )?;
                tx.execute(
                    "INSERT INTO compaction_nodes
                     (compaction_id, thread_id, parent_compaction_id, span_start_seq, span_end_seq,
                      summary_cas_hash, created_at_ms, tokens_before, tokens_after, summary_text, pointer_stubs_json)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)",
                    params![
                        compaction_id.to_string(),
                        tid.to_string(),
                        parent_compaction_id.map(|p| p.to_string()),
                        *span_start_seq as i64,
                        *span_end_seq as i64,
                        compaction_cas_hash.to_hex(),
                        ev.occurred_at_ms,
                        *tokens_before as i64,
                        *tokens_after as i64,
                        summary_text,
                        pointer_stubs_json,
                    ],
                )?;
            }
        }

        EventPayload::ArtifactPublished {
            artifact_id,
            turn_id,
            title,
            media_type,
            card_kind,
            cas_hash,
            raw_bytes,
            metadata_json,
        } => {
            ensure_cas_meta_tx(
                tx,
                cas_hash,
                media_type,
                *raw_bytes as usize,
                ev.occurred_at_ms,
            )?;
            tx.execute(
                "INSERT INTO artifacts
                 (artifact_id, thread_id, turn_id, origin_event_id, title, media_type, card_kind,
                  cas_hash, raw_bytes, metadata_json, created_at_ms)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)",
                params![
                    artifact_id.to_string(),
                    ev.thread_id.map(|t| t.to_string()),
                    turn_id.map(|t| t.to_string()),
                    ev.event_id.to_string(),
                    title,
                    media_type,
                    card_kind,
                    cas_hash.to_hex(),
                    *raw_bytes as i64,
                    metadata_json,
                    ev.occurred_at_ms,
                ],
            )?;
        }

        EventPayload::FeedbackRecorded {
            feedback_id,
            target_event_id,
            target_id,
            turn_id,
            signal,
            tag,
            note,
        } => {
            tx.execute(
                "INSERT INTO feedback_signals
                 (feedback_id, event_id, target_event_id, target_id, thread_id, turn_id,
                  signal, tag, note, created_at_ms)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
                params![
                    feedback_id.to_string(),
                    ev.event_id.to_string(),
                    target_event_id.map(|e| e.to_string()),
                    target_id,
                    ev.thread_id.map(|t| t.to_string()),
                    turn_id.map(|t| t.to_string()),
                    signal.as_str(),
                    tag,
                    note,
                    ev.occurred_at_ms,
                ],
            )?;
        }

        EventPayload::ReflectorProposalStaged {
            proposal_id,
            proposal_kind,
            title,
            summary,
            target_skill_id,
            skill_diff_text,
            diff_cas_hash,
            eval_case_json,
            eval_case_cas_hash,
            source_feedback_ids,
            baseline_pass_bps,
            candidate_pass_bps,
            sandbox_verified,
        } => {
            if let Some(dh) = diff_cas_hash {
                ensure_cas_meta_tx(
                    tx,
                    dh,
                    "text/x-diff; charset=utf-8",
                    skill_diff_text.as_ref().map(|s| s.len()).unwrap_or(0),
                    ev.occurred_at_ms,
                )?;
            }
            if let Some(eh) = eval_case_cas_hash {
                ensure_cas_meta_tx(
                    tx,
                    eh,
                    "application/json",
                    eval_case_json.as_ref().map(|s| s.len()).unwrap_or(0),
                    ev.occurred_at_ms,
                )?;
            }
            let fb_json = serde_json::to_string(source_feedback_ids)?;
            tx.execute(
                "INSERT INTO reflector_proposals
                 (proposal_id, origin_event_id, kind, title, summary, target_skill_id,
                  skill_diff_text, diff_cas_hash, eval_case_json, eval_case_cas_hash,
                  source_feedback_ids_json, baseline_pass_bps, candidate_pass_bps,
                  sandbox_verified, status, review_note, created_at_ms, reviewed_at_ms)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, 'pending', NULL, ?15, NULL)",
                params![
                    proposal_id.to_string(),
                    ev.event_id.to_string(),
                    proposal_kind.as_str(),
                    title,
                    summary,
                    target_skill_id,
                    skill_diff_text,
                    diff_cas_hash.map(|h| h.to_hex()),
                    eval_case_json,
                    eval_case_cas_hash.map(|h| h.to_hex()),
                    fb_json,
                    *baseline_pass_bps as i64,
                    *candidate_pass_bps as i64,
                    if *sandbox_verified { 1i64 } else { 0i64 },
                    ev.occurred_at_ms,
                ],
            )?;
        }

        EventPayload::ReflectorProposalDecided {
            proposal_id,
            approved,
            note,
        } => {
            let status = if *approved { "promoted" } else { "dismissed" };
            tx.execute(
                "UPDATE reflector_proposals
                 SET status = ?1, review_note = ?2, reviewed_at_ms = ?3
                 WHERE proposal_id = ?4",
                params![status, note, ev.occurred_at_ms, proposal_id.to_string()],
            )?;
        }

        EventPayload::SteeringInjected { .. }
        | EventPayload::CriticVerdictRecorded { .. }
        | EventPayload::MemoryClaimRecorded { .. }
        | EventPayload::MemoryClaimPinned { .. }
        | EventPayload::MemoryProposalSubmitted { .. }
        | EventPayload::MemoryProposalDecided { .. }
        | EventPayload::CadenceUpserted { .. }
        | EventPayload::CadenceFired { .. }
        | EventPayload::SentinelUpserted { .. }
        | EventPayload::SentinelEvaluated { .. } => {}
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
                context: meridian_kernel::TurnContextBundle::default(),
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
                    context: meridian_kernel::TurnContextBundle::default(),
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
        let msgs = recovered_storage.list_messages(thread_id).unwrap();
        assert_eq!(msgs.len(), 2);
        assert_eq!(msgs[1].role, "system");
        assert!(msgs[1].content_text.contains("restarted"));
    }

    #[test]
    fn atomic_backup_and_restore_verification_detects_tampering() {
        let src_dir = tempdir().unwrap();
        let bk_dir = tempdir().unwrap();
        let storage = Storage::open(src_dir.path()).unwrap();
        let mut state = KernelState::with_defaults(404);

        let o1 = Kernel::step(
            &mut state,
            KernelInput::CreateThread {
                title: "Backup Drill".into(),
                default_tier: ModelTier::T1Balanced,
                harness_kind: HarnessKind::Mock,
            },
            1_000,
        )
        .unwrap();
        storage.commit_events(&o1.events).unwrap();
        let thread_id = o1.events[0].thread_id.unwrap();

        let html = b"<!doctype html><html><body><h1>Metrics</h1></body></html>";
        let meta = storage
            .put_cas_blob("text/html", html, 1_500)
            .expect("put cas");
        let o2 = Kernel::step(
            &mut state,
            KernelInput::PublishArtifact {
                thread_id: Some(thread_id),
                turn_id: None,
                title: "Metrics Dashboard".into(),
                media_type: "text/html".into(),
                card_kind: None,
                cas_hash: meta.hash,
                raw_bytes: html.len() as u64,
                metadata_json: "{}".into(),
                content_bytes: None,
            },
            2_000,
        )
        .unwrap();
        storage.commit_events(&o2.events).unwrap();

        let manifest = storage.backup_to_dir(bk_dir.path(), 3_000).unwrap();
        assert_eq!(manifest.event_count, 2);
        assert_eq!(manifest.cas_blob_count, 1);

        let report = verify_and_restore_backup(bk_dir.path(), None).unwrap();
        assert!(report.manifest_verified);
        assert!(report.db_blake3_verified);
        assert_eq!(report.cas_blobs_verified, 1);
        assert_eq!(report.sqlite_integrity, "ok");
        assert_eq!(report.events_replayed, 2);
        assert!(report.projection_match);
        assert!(report.kernel_hydrated);
        assert!(report.elapsed_ms < 5_000);

        // Tamper with a CAS blob in the backup -> verify_and_restore MUST fail!
        let cas_rel = &manifest.cas_entries[0].rel_path;
        let cas_file = bk_dir.path().join("cas").join(cas_rel);
        let mut raw = std::fs::read(&cas_file).unwrap();
        let last = raw.len() - 1;
        raw[last] ^= 0x5A;
        std::fs::write(&cas_file, raw).unwrap();
        assert!(verify_and_restore_backup(bk_dir.path(), None).is_err());
    }

    #[test]
    fn migration_0007_applies_on_fresh_db_and_v5_db_and_is_idempotent() {
        // 1. Fresh DB applies migrations 1..=7.
        let dir_fresh = tempdir().unwrap();
        let storage_fresh = Storage::open(dir_fresh.path()).unwrap();
        {
            let conn = storage_fresh.writer.lock().unwrap();
            let versions: Vec<i64> = conn
                .prepare("SELECT version FROM schema_migrations ORDER BY version ASC")
                .unwrap()
                .query_map([], |r| r.get(0))
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap();
            assert_eq!(versions, vec![1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13]);
        }

        // 2. Existing DB stuck at version 5 upgrades cleanly through versions 6 and 7.
        let dir_v5 = tempdir().unwrap();
        let db_path = dir_v5.path().join("meridian.db");
        {
            let conn = Connection::open(&db_path).unwrap();
            configure_writer_connection(&conn).unwrap();
            conn.execute_batch(
                "CREATE TABLE IF NOT EXISTS schema_migrations (
                     version       INTEGER PRIMARY KEY,
                     applied_at_ms INTEGER NOT NULL
                 ) STRICT;",
            )
            .unwrap();
            conn.execute_batch(INITIAL_SCHEMA_SQL).unwrap();
            conn.execute_batch(SPRINT2_SCHEMA_SQL).unwrap();
            conn.execute_batch(SPRINT3_SCHEMA_SQL).unwrap();
            conn.execute_batch(SPRINT4_SCHEMA_SQL).unwrap();
            conn.execute_batch(WATCHES_SCHEMA_SQL).unwrap();
            for v in 1..=5 {
                conn.execute(
                    "INSERT INTO schema_migrations (version, applied_at_ms) VALUES (?1, 0)",
                    params![v],
                )
                .unwrap();
            }
        }
        let upgraded = Storage::open(dir_v5.path()).unwrap();
        {
            let conn = upgraded.writer.lock().unwrap();
            let versions: Vec<i64> = conn
                .prepare("SELECT version FROM schema_migrations ORDER BY version ASC")
                .unwrap()
                .query_map([], |r| r.get(0))
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap();
            assert_eq!(versions, vec![1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13]);

            // Idempotent re-run of run_migrations + SQL batch succeeds cleanly.
            run_migrations(&conn).unwrap();
            conn.execute_batch(MEDIA_ATTACHMENTS_SCHEMA_SQL).unwrap();
        }

        // 3. Reopening is idempotent and media CRUD + message linking + projection rebuild work.
        let reopened = Storage::open(dir_v5.path()).unwrap();
        let mut state = KernelState::with_defaults(55);
        let o1 = Kernel::step(
            &mut state,
            KernelInput::CreateThread {
                title: "Media Test".into(),
                default_tier: ModelTier::T1Balanced,
                harness_kind: HarnessKind::Mock,
            },
            1000,
        )
        .unwrap();
        reopened.commit_events(&o1.events).unwrap();
        let thread_id = o1.events[0].thread_id.unwrap();
        let msg_id = MessageId::new_random();
        let media_id = MediaId::new_random();
        let rec = MediaAttachmentRecord {
            media_id,
            thread_id: None,
            message_id: None,
            kind: MediaKind::Image,
            mime_type: "image/png".into(),
            byte_size: 128,
            sha256: "a".repeat(64),
            rel_path: format!("media/{media_id}.png"),
            transcript: None,
            transcript_status: None,
            transcript_error: None,
            cache_key: None,
            duration_ms: None,
            created_at_ms: 1500,
        };
        reopened.insert_media_attachment(&rec).unwrap();
        let attached = reopened
            .attach_media_to_message(thread_id, msg_id, &[media_id], 1600)
            .unwrap();
        assert_eq!(attached.len(), 1);
        assert_eq!(attached[0].thread_id, Some(thread_id));
        assert_eq!(attached[0].message_id, Some(msg_id));

        let by_thread = reopened.list_media_for_thread(thread_id).unwrap();
        assert_eq!(by_thread.get(&msg_id).map(|v| v.len()), Some(1));

        // Projection rebuild must succeed cleanly with attached media present!
        reopened.rebuild_projections().unwrap();
    }

    #[test]
    fn migration_0006_upgrades_existing_v5_watches_database_and_claims_atomically() {
        let dir = tempdir().unwrap();
        let db_path = dir.path().join("meridian.db");
        let existing_watch_id = WatchId::new_random();

        // Simulate a pre-0006 database at migration version 5 with an existing watch row.
        {
            let conn = Connection::open(&db_path).unwrap();
            configure_writer_connection(&conn).unwrap();
            conn.execute_batch(
                "CREATE TABLE IF NOT EXISTS schema_migrations (
                     version       INTEGER PRIMARY KEY,
                     applied_at_ms INTEGER NOT NULL
                 ) STRICT;",
            )
            .unwrap();
            conn.execute_batch(INITIAL_SCHEMA_SQL).unwrap();
            conn.execute_batch(SPRINT2_SCHEMA_SQL).unwrap();
            conn.execute_batch(SPRINT3_SCHEMA_SQL).unwrap();
            conn.execute_batch(SPRINT4_SCHEMA_SQL).unwrap();
            conn.execute_batch(WATCHES_SCHEMA_SQL).unwrap();
            for v in 1..=5 {
                conn.execute(
                    "INSERT INTO schema_migrations (version, applied_at_ms) VALUES (?1, 0)",
                    params![v],
                )
                .unwrap();
            }
            conn.execute(
                "INSERT INTO watches
                 (watch_id, kind, target, thread_id, source, label, title, created_at_ms,
                  expires_at_ms, poll_interval_secs, last_polled_at_ms, last_state,
                  last_notified_state, status, options_json, last_summary, last_error,
                  consecutive_errors, error_notified, updated_at_ms)
                 VALUES (?1, 'quartermaster', 't-legacy1', NULL, 'manual', 'Legacy Watch', NULL,
                         1000, 9999999, 60, NULL, 'running', NULL, 'active', '{}', NULL, NULL, 0, 0, 1000)",
                params![existing_watch_id.to_string()],
            )
            .unwrap();
        }

        // Open with Storage::open -> applies migration 0006 cleanly and preserves existing watch.
        let storage = Storage::open(dir.path()).unwrap();
        let legacy = storage
            .get_watch(existing_watch_id)
            .unwrap()
            .expect("legacy watch row preserved after migration 0006");
        assert_eq!(legacy.target, "t-legacy1");
        assert_eq!(legacy.follow_up_prompt, None);
        assert!(legacy.follow_up_on.is_empty());
        assert_eq!(legacy.follow_up_thread_id, None);
        assert_eq!(legacy.follow_up_max_runs, 1);
        assert_eq!(legacy.follow_up_runs_count, 0);
        assert_eq!(legacy.follow_up_last_triggered_at_ms, None);
        assert_eq!(legacy.follow_up_last_run_id, None);

        // Re-opening must be idempotent.
        drop(storage);
        let storage = Storage::open(dir.path()).unwrap();
        assert!(storage.get_watch(existing_watch_id).unwrap().is_some());

        // Atomic claim succeeds once and rejects second claim for same transition.
        let (fu_watch, created) = storage
            .create_or_get_active_watch(&CreateWatchInput {
                kind: WatchKind::GithubPr,
                target: "travisjeffery/meridian#9".into(),
                thread_id: None,
                source: WatchSource::Manual,
                label: Some("PR 9".into()),
                title: None,
                poll_interval_secs: 30,
                expires_at_ms: 9_999_999,
                options_json: "{}".into(),
                now_ms: 2_000,
                follow_up_prompt: Some("Review PR #9".into()),
                follow_up_on: vec!["done".into(), "ci_passed".into()],
                follow_up_thread_id: None,
                follow_up_max_runs: 2,
            })
            .unwrap();
        assert!(created);
        assert_eq!(fu_watch.follow_up_max_runs, 2);

        let first = storage
            .record_watch_poll_and_claim_follow_up(&WatchPollObservationUpdate {
                watch_id: fu_watch.watch_id,
                last_polled_at_ms: 3_000,
                state_key: "ci_passed".into(),
                should_notify_observation: true,
                is_terminal: false,
                title: Some("PR 9".into()),
                last_summary: Some("CI green".into()),
                matches_follow_up_trigger: true,
                updated_at_ms: 3_000,
            })
            .unwrap()
            .unwrap();
        assert!(first.follow_up_claimed);
        assert_eq!(first.watch.follow_up_runs_count, 1);
        assert_eq!(first.watch.follow_up_last_triggered_at_ms, Some(3_000));

        // Same steady state again -> MUST NOT claim again even though runs_count (1) < max_runs (2)!
        let second = storage
            .record_watch_poll_and_claim_follow_up(&WatchPollObservationUpdate {
                watch_id: fu_watch.watch_id,
                last_polled_at_ms: 4_000,
                state_key: "ci_passed".into(),
                should_notify_observation: true,
                is_terminal: false,
                title: Some("PR 9".into()),
                last_summary: Some("CI green".into()),
                matches_follow_up_trigger: true,
                updated_at_ms: 4_000,
            })
            .unwrap()
            .unwrap();
        assert!(!second.follow_up_claimed);
        assert_eq!(second.watch.follow_up_runs_count, 1);
    }

    #[test]
    fn migration_0008_applies_on_fresh_db_and_v7_db_is_idempotent_and_backfills_legacy_rows() {
        // 1. Fresh DB applies migrations 1..=8.
        let dir_fresh = tempdir().unwrap();
        let storage_fresh = Storage::open(dir_fresh.path()).unwrap();
        {
            let conn = storage_fresh.writer.lock().unwrap();
            let versions: Vec<i64> = conn
                .prepare("SELECT version FROM schema_migrations ORDER BY version ASC")
                .unwrap()
                .query_map([], |r| r.get(0))
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap();
            assert_eq!(versions, vec![1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13]);
        }

        // 2. Existing v7 DB with legacy notifications upgrades cleanly and backfills targets & last_seen_at.
        let dir_v7 = tempdir().unwrap();
        let db_path = dir_v7.path().join("meridian.db");
        let n_watch = NotificationId::new_random();
        let n_title_only = NotificationId::new_random();
        let n_run = NotificationId::new_random();
        let n_system = NotificationId::new_random();
        let t_base: i64 = 1_766_800_000_000;
        {
            let conn = Connection::open(&db_path).unwrap();
            configure_writer_connection(&conn).unwrap();
            conn.execute_batch(
                "CREATE TABLE IF NOT EXISTS schema_migrations (
                     version       INTEGER PRIMARY KEY,
                     applied_at_ms INTEGER NOT NULL
                 ) STRICT;",
            )
            .unwrap();
            conn.execute_batch(INITIAL_SCHEMA_SQL).unwrap();
            conn.execute_batch(SPRINT2_SCHEMA_SQL).unwrap();
            conn.execute_batch(SPRINT3_SCHEMA_SQL).unwrap();
            conn.execute_batch(SPRINT4_SCHEMA_SQL).unwrap();
            conn.execute_batch(WATCHES_SCHEMA_SQL).unwrap();
            conn.execute_batch(WATCH_FOLLOWUPS_SCHEMA_SQL).unwrap();
            conn.execute_batch(MEDIA_ATTACHMENTS_SCHEMA_SQL).unwrap();
            for v in 1..=7 {
                conn.execute(
                    "INSERT INTO schema_migrations (version, applied_at_ms) VALUES (?1, 0)",
                    params![v],
                )
                .unwrap();
            }
            // Insert legacy rows matching pre-0008 schema (9 columns)
            conn.execute(
                "INSERT INTO notifications_log
                 (notification_id, urgency, channel, title, body, route, dedup_key, status, created_at_ms)
                 VALUES (?1, 'p1_action', 'inline', 'Needs Attention: t-946b2d', 'Task blocked', '/atlas',
                         'watch:quartermaster:t-946b2d:needs_attention', 'delivered', ?2)",
                params![n_watch.to_string(), t_base],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO notifications_log
                 (notification_id, urgency, channel, title, body, route, dedup_key, status, created_at_ms)
                 VALUES (?1, 'p1_action', 'inline', 'Needs Attention: t-abc789', 'Needs review', '/inbox',
                         'legacy-dedup-title', 'delivered', ?2)",
                params![n_title_only.to_string(), t_base + 1_000],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO notifications_log
                 (notification_id, urgency, channel, title, body, route, dedup_key, status, created_at_ms)
                 VALUES (?1, 'p1_action', 'inline', 'Watch [Needs Attention]: Run', 'Approval needed', '/inbox',
                         'watch:meridian_run:node:01JH0000000000000000000001:needs_attention', 'delivered', ?2)",
                params![n_run.to_string(), t_base + 2_000],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO notifications_log
                 (notification_id, urgency, channel, title, body, route, dedup_key, status, created_at_ms)
                 VALUES (?1, 'p2_digest', 'inline', 'Daily system digest', 'All green', '/inbox',
                         'digest:daily:2026-12-26', 'delivered', ?2)",
                params![n_system.to_string(), t_base + 3_000],
            )
            .unwrap();
        }

        let upgraded = Storage::open(dir_v7.path()).unwrap();
        let rec_watch = upgraded.get_notification(n_watch).unwrap().unwrap();
        assert_eq!(rec_watch.triage_state, NotificationTriageState::Open);
        assert_eq!(rec_watch.target_kind.as_deref(), Some("quartermaster"));
        assert_eq!(rec_watch.target_id.as_deref(), Some("t-946b2d"));
        assert_eq!(
            rec_watch.target_key.as_deref(),
            Some("quartermaster:t-946b2d")
        );
        assert_eq!(rec_watch.occurrence_count, 1);
        assert_eq!(
            rec_watch.last_seen_at.as_deref(),
            Some(format_rfc3339_utc_ms(t_base).as_str())
        );

        let rec_title = upgraded.get_notification(n_title_only).unwrap().unwrap();
        assert_eq!(rec_title.target_kind.as_deref(), Some("quartermaster"));
        assert_eq!(rec_title.target_id.as_deref(), Some("t-abc789"));
        assert_eq!(
            rec_title.target_key.as_deref(),
            Some("quartermaster:t-abc789")
        );

        let rec_run = upgraded.get_notification(n_run).unwrap().unwrap();
        assert_eq!(rec_run.target_kind.as_deref(), Some("meridian_run"));
        assert_eq!(
            rec_run.target_id.as_deref(),
            Some("node:01JH0000000000000000000001")
        );
        assert_eq!(
            rec_run.target_key.as_deref(),
            Some("meridian_run:node:01JH0000000000000000000001")
        );

        let rec_sys = upgraded.get_notification(n_system).unwrap().unwrap();
        assert_eq!(rec_sys.target_key, None);
        assert_eq!(rec_sys.target_kind, None);
        assert_eq!(rec_sys.target_id, None);
        assert_eq!(rec_sys.triage_state, NotificationTriageState::Open);
        assert_eq!(
            rec_sys.last_seen_at.as_deref(),
            Some(format_rfc3339_utc_ms(t_base + 3_000).as_str())
        );

        // 3. Idempotent re-run of run_migrations + reopen works cleanly.
        {
            let conn = upgraded.writer.lock().unwrap();
            run_migrations(&conn).unwrap();
        }
        drop(upgraded);
        let reopened = Storage::open(dir_v7.path()).unwrap();
        assert!(reopened.get_notification(n_watch).unwrap().is_some());
        assert!(reopened.get_notification(n_system).unwrap().is_some());
    }

    #[test]
    fn notification_triage_collapse_snooze_expiry_and_rebuild_preservation() {
        let dir = tempdir().unwrap();
        let storage = Storage::open(dir.path()).unwrap();
        let mut kernel = KernelState::with_defaults(88);
        let t0: i64 = 1_766_800_000_000;

        // Create a thread to link to a notification later.
        let o_th = Kernel::step(
            &mut kernel,
            KernelInput::CreateThread {
                title: "Triage: t-946b2d".into(),
                default_tier: ModelTier::T1Balanced,
                harness_kind: HarnessKind::Mock,
            },
            t0,
        )
        .unwrap();
        storage.commit_events(&o_th.events).unwrap();
        let thread_id = o_th.events[0].thread_id.unwrap();

        // Emit alert 1 for quartermaster:t-946b2d
        let o1 = Kernel::step(
            &mut kernel,
            KernelInput::RecordNotification {
                urgency: NotificationUrgency::P1Action,
                channel: "inline".into(),
                title: "Needs Attention: t-946b2d".into(),
                body: "Initial blocker".into(),
                route: Some("/inbox".into()),
                dedup_key: "watch:quartermaster:t-946b2d:needs_attention".into(),
                status: "delivered".into(),
                target_key: Some("quartermaster:t-946b2d".into()),
                target_kind: Some("quartermaster".into()),
                target_id: Some("t-946b2d".into()),
                watch_id: Some("01JH000000000000000000W001".into()),
                metadata_json: Some(r#"{"blocker":"Initial blocker"}"#.into()),
                initial_triage_state: None,
            },
            t0 + 1_000,
        )
        .unwrap();
        storage.commit_events(&o1.events).unwrap();
        let notif_id = match &o1.events[0].payload {
            EventPayload::NotificationDispatched {
                notification_id, ..
            } => *notification_id,
            other => panic!("unexpected payload: {other:?}"),
        };

        // Repeated alert for same target collapses in place -> occurrence_count = 2.
        let o2 = Kernel::step(
            &mut kernel,
            KernelInput::RecordNotification {
                urgency: NotificationUrgency::P1Action,
                channel: "inline".into(),
                title: "Needs Attention: t-946b2d".into(),
                body: "Updated blocker detail".into(),
                route: Some("/inbox".into()),
                dedup_key: "watch:quartermaster:t-946b2d:needs_attention".into(),
                status: "collapsed".into(),
                target_key: Some("quartermaster:t-946b2d".into()),
                target_kind: Some("quartermaster".into()),
                target_id: Some("t-946b2d".into()),
                watch_id: Some("01JH000000000000000000W001".into()),
                metadata_json: Some(r#"{"blocker":"Updated blocker detail"}"#.into()),
                initial_triage_state: None,
            },
            t0 + 2_000,
        )
        .unwrap();
        storage.commit_events(&o2.events).unwrap();

        let all = storage.list_notifications(10).unwrap();
        assert_eq!(all.len(), 1);
        assert_eq!(all[0].notification_id, notif_id);
        assert_eq!(all[0].occurrence_count, 2);
        assert_eq!(all[0].body, "Updated blocker detail");

        // Link thread & snooze until t0 + 60_000
        let o_link = Kernel::step(
            &mut kernel,
            KernelInput::LinkNotificationThread {
                notification_id: notif_id,
                thread_id,
            },
            t0 + 3_000,
        )
        .unwrap();
        storage.commit_events(&o_link.events).unwrap();

        let snooze_until = format_rfc3339_utc_ms(t0 + 60_000);
        let o_snz = Kernel::step(
            &mut kernel,
            KernelInput::TriageNotification {
                notification_id: notif_id,
                action: meridian_types::NotificationTriageAction::Snooze,
                snoozed_until: Some(snooze_until.clone()),
            },
            t0 + 4_000,
        )
        .unwrap();
        storage.commit_events(&o_snz.events).unwrap();

        // Before snooze expires: listed in snoozed, not active.
        let (active_now, counts_now) = storage
            .list_notifications_filtered(NotificationFilterState::Active, 20, t0 + 10_000)
            .unwrap();
        assert!(active_now.is_empty());
        assert_eq!(counts_now.active, 0);
        assert_eq!(counts_now.snoozed, 1);

        // After snooze expires (t0 + 61_000): resurfaces in active!
        let (active_after, counts_after) = storage
            .list_notifications_filtered(NotificationFilterState::Active, 20, t0 + 61_000)
            .unwrap();
        assert_eq!(active_after.len(), 1);
        assert_eq!(active_after[0].notification_id, notif_id);
        assert_eq!(counts_after.active, 1);
        assert_eq!(counts_after.snoozed, 0);

        // Projection rebuild & kernel hydration preserve ALL triage state bit-identically!
        let hash_before = storage.compute_projection_hash().unwrap();
        storage.rebuild_projections().unwrap();
        let hash_after = storage.compute_projection_hash().unwrap();
        assert_eq!(hash_before, hash_after);

        let rebuilt = storage.get_notification(notif_id).unwrap().unwrap();
        assert_eq!(rebuilt.triage_state, NotificationTriageState::Snoozed);
        assert_eq!(
            rebuilt.snoozed_until.as_deref(),
            Some(snooze_until.as_str())
        );
        assert_eq!(rebuilt.thread_id, Some(thread_id));
        assert_eq!(rebuilt.occurrence_count, 2);

        let mut hydrated = KernelState::with_defaults(999);
        storage.hydrate_kernel(&mut hydrated).unwrap();
        assert_eq!(kernel.canonical_hash(), hydrated.canonical_hash());
    }

    #[test]
    fn thread_title_updated_and_migration_0009_stay_replay_deterministic() {
        let dir = tempdir().unwrap();
        let storage = Storage::open(dir.path()).unwrap();
        let mut kernel = KernelState::with_defaults(77);

        let o1 = Kernel::step(
            &mut kernel,
            KernelInput::CreateThread {
                title: "".into(),
                default_tier: ModelTier::T1Balanced,
                harness_kind: HarnessKind::Mock,
            },
            1_000,
        )
        .unwrap();
        storage.commit_events(&o1.events).unwrap();
        let thread_id = o1.events[0].thread_id.unwrap();

        let o2 = Kernel::step(
            &mut kernel,
            KernelInput::SubmitUserMessage {
                thread_id,
                text: "Investigate slow SQLite WAL checkpoint contention".into(),
                attachment_hashes: vec![],
                budget: BudgetEnvelope::default(),
                device_id: "test".into(),
                harness_override: None,
                context: meridian_kernel::TurnContextBundle::default(),
            },
            2_000,
        )
        .unwrap();
        storage.commit_events(&o2.events).unwrap();

        let after_msg = storage
            .list_threads(true)
            .unwrap()
            .into_iter()
            .find(|t| t.thread_id == thread_id)
            .unwrap();
        assert_eq!(after_msg.title_source, ThreadTitleSource::FallbackSnippet);

        // Apply Helium auto-title via WAL event
        let o3 = Kernel::step(
            &mut kernel,
            KernelInput::ApplyAutoThreadTitle {
                thread_id,
                title: "Debug SQLite WAL Checkpoint Contention".into(),
                expected_title: after_msg.title.clone(),
            },
            3_000,
        )
        .unwrap();
        storage.commit_events(&o3.events).unwrap();

        // Manual user rename overrides provenance to User
        let o4 = Kernel::step(
            &mut kernel,
            KernelInput::RenameThread {
                thread_id,
                title: "WAL Checkpoint Investigation".into(),
            },
            4_000,
        )
        .unwrap();
        storage.commit_events(&o4.events).unwrap();

        // Subsequent stale auto-title attempt must be a no-op
        let o5 = Kernel::step(
            &mut kernel,
            KernelInput::ApplyAutoThreadTitle {
                thread_id,
                title: "Stale Auto Title Candidate".into(),
                expected_title: after_msg.title,
            },
            5_000,
        )
        .unwrap();
        assert!(o5.events.is_empty());

        let hash_before = storage.compute_projection_hash().unwrap();
        storage.rebuild_projections().unwrap();
        let hash_after = storage.compute_projection_hash().unwrap();
        assert_eq!(hash_before, hash_after);

        let rebuilt = storage
            .list_threads(true)
            .unwrap()
            .into_iter()
            .find(|t| t.thread_id == thread_id)
            .unwrap();
        assert_eq!(rebuilt.title, "WAL Checkpoint Investigation");
        assert_eq!(rebuilt.title_source, ThreadTitleSource::User);

        let mut hydrated = KernelState::with_defaults(999);
        storage.hydrate_kernel(&mut hydrated).unwrap();
        assert_eq!(kernel.canonical_hash(), hydrated.canonical_hash());
    }
}

/// Operational follow-up row for a Decision Inbox answer (migration 0011).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DecisionFollowupRow {
    pub notification_id: String,
    pub task_id: String,
    pub status: String,
    pub intent_id: Option<String>,
    pub error_text: Option<String>,
    pub answer_text: Option<String>,
    pub dismissed: bool,
    pub created_at_ms: i64,
    pub updated_at_ms: i64,
}

fn read_followup_row(r: &rusqlite::Row<'_>) -> rusqlite::Result<DecisionFollowupRow> {
    Ok(DecisionFollowupRow {
        notification_id: r.get(0)?,
        task_id: r.get(1)?,
        status: r.get(2)?,
        intent_id: r.get(3)?,
        error_text: r.get(4)?,
        answer_text: r.get(5)?,
        dismissed: r.get::<_, i64>(6)? != 0,
        created_at_ms: r.get(7)?,
        updated_at_ms: r.get(8)?,
    })
}

/// Cached read-only GitHub PR state: (state, merged, head_sha, fetched_at_ms).
pub type GithubPrStateCacheRow = (String, bool, Option<String>, i64);

struct RawInboxExpiryRow {
    notification_id: String,
    conditions_json: String,
    conditions_source: String,
    inferred_from_hash: Option<String>,
    outcome: String,
    evaluations_json: String,
    auto_cleared: i64,
    clear_reason: Option<String>,
    cleared_at_ms: Option<i64>,
    undone_at_ms: Option<i64>,
    undo_state_fingerprint: Option<String>,
    undo_suppressed_until_ms: Option<i64>,
    dropped_references_json: String,
    partial_resolution_note: Option<String>,
    changed_sources_json: String,
    refreshed_for_change_hash: Option<String>,
    stale_on_answer_reason: Option<String>,
    stale_on_answer_at_ms: Option<i64>,
    last_model_check_at_ms: Option<i64>,
    last_model_check_context_hash: Option<String>,
    last_model_check_verdict: Option<String>,
    last_model_check_reason: Option<String>,
    last_evaluated_at_ms: Option<i64>,
    updated_at_ms: i64,
}

fn read_inbox_expiry_row(r: &rusqlite::Row<'_>) -> rusqlite::Result<RawInboxExpiryRow> {
    Ok(RawInboxExpiryRow {
        notification_id: r.get(0)?,
        conditions_json: r.get(1)?,
        conditions_source: r.get(2)?,
        inferred_from_hash: r.get(3)?,
        outcome: r.get(4)?,
        evaluations_json: r.get(5)?,
        auto_cleared: r.get(6)?,
        clear_reason: r.get(7)?,
        cleared_at_ms: r.get(8)?,
        undone_at_ms: r.get(9)?,
        undo_state_fingerprint: r.get(10)?,
        undo_suppressed_until_ms: r.get(11)?,
        dropped_references_json: r.get(12)?,
        partial_resolution_note: r.get(13)?,
        changed_sources_json: r.get(14)?,
        refreshed_for_change_hash: r.get(15)?,
        stale_on_answer_reason: r.get(16)?,
        stale_on_answer_at_ms: r.get(17)?,
        last_model_check_at_ms: r.get(18)?,
        last_model_check_context_hash: r.get(19)?,
        last_model_check_verdict: r.get(20)?,
        last_model_check_reason: r.get(21)?,
        last_evaluated_at_ms: r.get(22)?,
        updated_at_ms: r.get(23)?,
    })
}

fn decode_inbox_expiry_row(raw: RawInboxExpiryRow) -> Result<InboxExpiryRecord, StorageError> {
    let conditions: Vec<ValidityCondition> = serde_json::from_str(&raw.conditions_json)
        .map_err(|e| StorageError::CorruptRow(format!("conditions_json: {e}")))?;
    let conditions_source = match raw.conditions_source.as_str() {
        "explicit" => ConditionOrigin::Explicit,
        _ => ConditionOrigin::Inferred,
    };
    let outcome = InboxExpiryOutcome::from_str(&raw.outcome)
        .map_err(|e| StorageError::CorruptRow(format!("outcome: {e}")))?;
    let evaluations: Vec<ConditionEvaluationResult> =
        serde_json::from_str(&raw.evaluations_json)
            .map_err(|e| StorageError::CorruptRow(format!("evaluations_json: {e}")))?;
    let dropped_references: Vec<DroppedReferenceRecord> =
        serde_json::from_str(&raw.dropped_references_json)
            .map_err(|e| StorageError::CorruptRow(format!("dropped_references_json: {e}")))?;
    let changed_sources: Vec<ChangedSourceRecord> = serde_json::from_str(&raw.changed_sources_json)
        .map_err(|e| StorageError::CorruptRow(format!("changed_sources_json: {e}")))?;

    Ok(InboxExpiryRecord {
        notification_id: raw.notification_id,
        conditions,
        conditions_source,
        inferred_from_hash: raw.inferred_from_hash,
        outcome,
        evaluations,
        auto_cleared: raw.auto_cleared != 0,
        clear_reason: raw.clear_reason,
        cleared_at_ms: raw.cleared_at_ms,
        undone_at_ms: raw.undone_at_ms,
        undo_state_fingerprint: raw.undo_state_fingerprint,
        undo_suppressed_until_ms: raw.undo_suppressed_until_ms,
        dropped_references,
        partial_resolution_note: raw.partial_resolution_note,
        changed_sources,
        refreshed_for_change_hash: raw.refreshed_for_change_hash,
        stale_on_answer_reason: raw.stale_on_answer_reason,
        stale_on_answer_at_ms: raw.stale_on_answer_at_ms,
        last_model_check_at_ms: raw.last_model_check_at_ms,
        last_model_check_context_hash: raw.last_model_check_context_hash,
        last_model_check_verdict: raw.last_model_check_verdict,
        last_model_check_reason: raw.last_model_check_reason,
        last_evaluated_at_ms: raw.last_evaluated_at_ms,
        updated_at_ms: raw.updated_at_ms,
    })
}
