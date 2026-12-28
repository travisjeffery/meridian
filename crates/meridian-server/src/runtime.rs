use crate::decision::DecisionDerivationTracker;
use crate::inbox_expiry::{BatchExpiryEvalReport, InboxExpiryService};
use crate::media::MediaService;
use crate::quartermaster::{QuartermasterBridge, QuartermasterError};
use crate::sprint3::{AtlasServices, WheelJob};
use crate::watch::{RegisterWatchRequest, WatchService};
use crate::web_tools::WebToolsService;
use meridian_harness::{HarnessAttachment, HarnessEvent, HarnessRouter, LlmPriority, StepRequest};
use meridian_kernel::{
    AUTO_TITLE_SYSTEM_PROMPT, AgentRole, COMPACTION_SUMMARIZER_SYSTEM_PROMPT, CompactableTurnItem,
    CompactionPolicy, ContextBuildRequest, CriticVerdictRecord, DEFAULT_OUTBOX_LEASE_TTL_MS,
    Effect, HistoryEntry, Kernel, KernelError, KernelInput, KernelState, MAX_OUTBOX_ATTEMPTS,
    MerkleContextBuilder, ModelDirective, NotificationRecord, OutboxIntentRecord,
    PrecomputedCompactionSummary, QuartermasterAction, StagedQuartermasterDispatch, StepOutcome,
    TIER0_IDENTITY_AND_SAFETY_CONTRACT, TaskEdgeRecord, TaskNodeRecord, ThreadRecord,
    TurnContextBundle, WorkGraphEdgeSpec, WorkGraphNodeSpec, build_auto_title_prompt,
    build_compaction_summarization_prompt, classify_multi_step_background_request,
    compose_critic_prompt, compose_explorer_prompt, compose_planner_prompt, compose_worker_prompt,
    is_qm_slash_command, parse_and_validate_structured_summary, parse_model_directives,
    parse_qm_slash_command, plan_compaction, role_system_prompt, sanitize_auto_thread_title,
    strip_model_directives,
};
use meridian_mcp::{
    ApprovedOutboxDispatch, McpMuxClient, McpPolicyError, ReconcileProbeRequest,
    classify_tool_capability,
};
use meridian_notify::{NotificationRequest, NotificationRouter, PushSubscriptionTarget};
use meridian_storage::Storage;
use meridian_types::{
    ApprovalState, BudgetEnvelope, BudgetUsage, CallId, CapabilityClass, CapabilityMask, CasHash,
    CompactionId, CriticVerdict, DeadLetterResolution, DecisionDeliveryMode,
    DecisionDeliveryStatus, EventEnvelope, EventPayload, HarnessKind, HarnessRole, LeaseId,
    MediaAttachmentDto, MediaId, MediaKind, MeridianConfig, ModelFamily, ModelTier, NodeId,
    NodeKind, NotificationId, NotificationTriageAction, NotificationTriageState,
    NotificationUrgency, OutboxIntentId, OutboxState, ReconcileOutcome, ResolvedAgyModelConfig,
    SecretScrubber, SecurityLayer, ThreadId, TimestampMs, TurnId, TurnState, ValidityCondition,
    WatchId, WatchKind, WatchSource, WatchStatus, WorkerState, derive_notification_target,
    is_snooze_expired, supports_remote_idempotency_key,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::str::FromStr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use thiserror::Error;
use tokio::sync::{broadcast, mpsc, oneshot};
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, info, warn};
use ulid::Ulid;

/// Optional structured target & triage metadata attached when emitting a notification.
#[derive(Debug, Clone, Default)]
pub struct NotificationMeta {
    pub target_key: Option<String>,
    pub target_kind: Option<String>,
    pub target_id: Option<String>,
    pub watch_id: Option<String>,
    pub metadata_json: Option<String>,
    pub initial_triage_state: Option<NotificationTriageState>,
    pub validity_conditions: Option<Vec<ValidityCondition>>,
}

/// Typed SSE frame broadcast to connected Desktop & iPhone Safari PWA clients.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StreamFrame {
    pub kind: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub global_seq: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub thread_id: Option<ThreadId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub turn_id: Option<TurnId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub delta: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub state: Option<TurnState>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tool_call: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub approval: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub work_node: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub work_edge: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub notification: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub artifact: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reflector_proposal: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub server: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tool: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rule: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub queue_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub queued_messages: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub backgrounded: Option<bool>,
}

impl StreamFrame {
    pub fn empty(kind: impl Into<String>) -> Self {
        Self {
            kind: kind.into(),
            global_seq: None,
            thread_id: None,
            turn_id: None,
            delta: None,
            state: None,
            reason: None,
            message: None,
            tool_call: None,
            approval: None,
            work_node: None,
            work_edge: None,
            notification: None,
            artifact: None,
            reflector_proposal: None,
            server: None,
            tool: None,
            rule: None,
            queue_id: None,
            queued_messages: None,
            backgrounded: None,
        }
    }
}

/// Result of submitting a user message to a thread that may have an active backgrounded turn.
#[derive(Debug, Clone, Serialize)]
pub enum SubmitMessageResult {
    Started {
        turn_id: TurnId,
    },
    Queued {
        queue_id: String,
        queue_position: usize,
        active_turn_id: TurnId,
    },
}

#[derive(Debug, Error)]
pub enum RuntimeError {
    #[error("kernel error: {0}")]
    Kernel(#[from] KernelError),
    #[error("storage error: {0}")]
    Storage(#[from] meridian_storage::StorageError),
    #[error("notification init error: {0}")]
    Notify(#[from] meridian_notify::WebPushError),
    #[error("memory error: {0}")]
    Memory(#[from] meridian_memory::MemoryError),
    #[error("invalid media attachment: {0}")]
    InvalidMedia(String),
    #[error("runtime reactor closed")]
    Closed,
}

/// High-priority control signals (ALWAYS preempt data streams via `tokio::select! { biased; ... }`).
enum ControlCommand {
    CancelTurn {
        thread_id: ThreadId,
        reason: String,
        reply: oneshot::Sender<Result<(), RuntimeError>>,
    },
    CancelTurnById {
        thread_id: ThreadId,
        turn_id: TurnId,
        reason: String,
        reply: oneshot::Sender<Result<(), RuntimeError>>,
    },
    SteerTurn {
        thread_id: ThreadId,
        directive: String,
        preemptive: bool,
        reply: oneshot::Sender<Result<(), RuntimeError>>,
    },
    CancelWorkNode {
        thread_id: ThreadId,
        turn_id: TurnId,
        node_id: NodeId,
        reason: String,
        reply: oneshot::Sender<Result<(), RuntimeError>>,
    },
    SteerWorkNode {
        thread_id: ThreadId,
        turn_id: TurnId,
        node_id: NodeId,
        directive: String,
        reply: oneshot::Sender<Result<(), RuntimeError>>,
    },
    ControlStep {
        input: KernelInput,
        reply: oneshot::Sender<Result<Vec<EventEnvelope>, RuntimeError>>,
    },
    Shutdown {
        reply: oneshot::Sender<()>,
    },
}

/// Standard data-lane commands (user messages, harness completions, tool calls & results).
enum DataCommand {
    Step {
        input: KernelInput,
        tool_error_kind: Option<StandaloneToolErrorKind>,
        reply: Option<oneshot::Sender<Result<Vec<EventEnvelope>, RuntimeError>>>,
    },
    StepWithMedia {
        input: KernelInput,
        media: Vec<(MediaId, HarnessAttachment)>,
        reply: oneshot::Sender<Result<Vec<EventEnvelope>, RuntimeError>>,
    },
    RunStandaloneTool {
        thread_id: ThreadId,
        server: String,
        tool: String,
        args_json: String,
        reply: oneshot::Sender<Result<StandaloneToolOutcome, RuntimeError>>,
    },
    SnapshotWork {
        reply: oneshot::Sender<WorkSnapshot>,
    },
    CreateBackgroundWorkerGraph {
        thread_id: ThreadId,
        turn_id: TurnId,
        nodes: Vec<WorkGraphNodeSpec>,
        edges: Vec<WorkGraphEdgeSpec>,
        delivered_skills: Vec<(String, String)>,
        reply: oneshot::Sender<Result<Vec<NodeId>, RuntimeError>>,
    },
    DrainThreadQueue {
        thread_id: ThreadId,
    },
    #[cfg(test)]
    SnapshotKernelState {
        reply: oneshot::Sender<KernelState>,
    },
}

#[derive(Debug, Clone)]
struct BackgroundWorkerTurnMeta {
    thread_id: ThreadId,
    node_id: NodeId,
    delivered_skills: Vec<(String, String)>,
}

struct AbortOnDrop(Option<tokio::task::JoinHandle<()>>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        if let Some(h) = self.0.take() {
            h.abort();
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct WorkSnapshot {
    pub nodes: Vec<TaskNodeRecord>,
    pub edges: Vec<TaskEdgeRecord>,
    pub critic_verdicts: Vec<CriticVerdictRecord>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StandaloneToolErrorKind {
    PolicyDenied,
    UpstreamError,
    Cancelled,
}

#[derive(Debug, Clone, Serialize)]
pub struct StandaloneToolOutcome {
    pub ok: bool,
    pub call_id: Option<CallId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub staged_for_approval: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub intent_id: Option<OutboxIntentId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub payload_blake3: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub revision: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub high_risk: Option<bool>,
    pub output: Option<String>,
    pub error: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error_kind: Option<StandaloneToolErrorKind>,
}

/// Structured concurrency scope owning every async effect spawned for a single turn.
struct TurnScope {
    cancel: CancellationToken,
    node_cancels: HashMap<NodeId, CancellationToken>,
    node_steers: HashMap<NodeId, mpsc::Sender<String>>,
    tasks: JoinSet<()>,
}

impl TurnScope {
    fn new(parent: &CancellationToken) -> Self {
        Self {
            cancel: parent.child_token(),
            node_cancels: HashMap::new(),
            node_steers: HashMap::new(),
            tasks: JoinSet::new(),
        }
    }

    async fn cancel_and_reap(mut self) {
        self.cancel.cancel();
        self.node_cancels.clear();
        self.node_steers.clear();
        let _ = tokio::time::timeout(Duration::from_secs(5), async {
            while self.tasks.join_next().await.is_some() {}
        })
        .await;
        self.tasks.abort_all();
    }
}

/// Async I/O shell driving the pure deterministic `Kernel::step` reducer via a Dual-Lane Mailbox
/// and structured concurrency `TurnScope`s.
#[derive(Clone)]
pub struct RuntimeHandle {
    control_tx: mpsc::Sender<ControlCommand>,
    data_tx: mpsc::Sender<DataCommand>,
    stream_tx: broadcast::Sender<StreamFrame>,
    storage: Storage,
    mcp: McpMuxClient,
    quartermaster: QuartermasterBridge,
    web_tools: WebToolsService,
    watches: WatchService,
    media: MediaService,
    harness_router: HarnessRouter,
    notifier: NotificationRouter,
    atlas: AtlasServices,
    decision_derivations: DecisionDerivationTracker,
    inbox_expiry: InboxExpiryService,
    scrubber: Arc<SecretScrubber>,
    config: Arc<MeridianConfig>,
    root_cancel: CancellationToken,
}

impl RuntimeHandle {
    pub fn spawn(
        config: MeridianConfig,
        storage: Storage,
        mcp: McpMuxClient,
        scrubber: Arc<SecretScrubber>,
    ) -> Result<Self, RuntimeError> {
        let listen = config.server.listen_addr.trim();
        let meridian_url = if listen.starts_with("http://") || listen.starts_with("https://") {
            listen.to_string()
        } else {
            format!("http://{listen}")
        };
        let harness_router = HarnessRouter::from_config_with_proactive_and_url(
            &config.harness,
            &config.proactive,
            scrubber.clone(),
            Some(meridian_url),
        );
        Self::spawn_with_harness_router(config, storage, mcp, harness_router, scrubber)
    }

    pub fn spawn_with_harness_router(
        config: MeridianConfig,
        storage: Storage,
        mcp: McpMuxClient,
        harness_router: HarnessRouter,
        scrubber: Arc<SecretScrubber>,
    ) -> Result<Self, RuntimeError> {
        let notifier = NotificationRouter::open(&config.data_dir, config.notifications.clone())?;
        let atlas = AtlasServices::open(&config, &storage, now_ms())?;
        let mut kernel_state = KernelState::new(
            now_ms() as u64,
            config.mcp.allowed_servers.clone(),
            config.mcp.read_only_mode,
        );
        let replayed = storage.hydrate_kernel(&mut kernel_state)?;
        info!(
            replayed_events = replayed,
            "hydrated deterministic kernel from SQLite WAL"
        );

        // Best-effort reap any orphaned harness/worker process groups recorded before restart.
        if let Ok(pgids) = storage.list_active_process_groups() {
            for pgid in pgids {
                warn!(
                    pgid,
                    "reaping orphaned harness process group from prior daemon run"
                );
                meridian_harness::process::kill_recorded_pgid(pgid);
            }
        }

        let rec = step_and_commit(
            &mut kernel_state,
            &storage,
            KernelInput::CrashRecover,
            now_ms(),
        )?;
        if !rec.events.is_empty() {
            info!(
                recovered_events = rec.events.len(),
                "recovered in-flight turns, workers, and outbox intents after restart"
            );
            // If any interrupted turn had queued follow-up messages waiting on it, cancel them
            // and record a clear notice in the thread so nothing runs silently out of order.
            for ev in &rec.events {
                if let EventPayload::TurnStateChanged {
                    turn_id,
                    to: TurnState::Interrupted,
                    reason: Some(reason),
                    ..
                } = &ev.payload
                    && reason == "daemon_restarted"
                    && let Some(tid) = ev.thread_id
                    && let Ok(cancelled) =
                        storage.cancel_all_queued_messages_for_thread(tid, now_ms())
                    && !cancelled.is_empty()
                {
                    let notice = format!(
                        "{} queued follow-up message{} cleared because the daemon restarted while an earlier turn was running. Please resend if still needed.",
                        cancelled.len(),
                        if cancelled.len() == 1 {
                            " was"
                        } else {
                            "s were"
                        },
                    );
                    let _ = step_and_commit(
                        &mut kernel_state,
                        &storage,
                        KernelInput::RecordTurnSystemNotice {
                            thread_id: tid,
                            turn_id: *turn_id,
                            text: notice,
                            notice_kind: "daemon_restart_queue_cleared".to_string(),
                        },
                        now_ms(),
                    );
                }
            }
        }

        let (control_tx, control_rx) = mpsc::channel::<ControlCommand>(64);
        let (data_tx, data_rx) = mpsc::channel::<DataCommand>(512);
        let (stream_tx, _) = broadcast::channel::<StreamFrame>(1024);

        let config_arc = Arc::new(config);
        let scratch_dir = config_arc.data_dir.join("scratch");
        let _ = std::fs::create_dir_all(&scratch_dir);
        let quartermaster =
            QuartermasterBridge::new(config_arc.quartermaster.clone(), scrubber.clone());
        let web_tools = WebToolsService::new(config_arc.web.clone(), scrubber.clone());
        let watches = WatchService::new(
            config_arc.effective_watches_config(),
            storage.clone(),
            quartermaster.clone(),
            scrubber.clone(),
        );
        let media = MediaService::new(
            config_arc.data_dir.clone(),
            config_arc.media.clone(),
            storage.clone(),
            scrubber.clone(),
        );
        let inbox_expiry = InboxExpiryService::with_defaults(
            &config_arc,
            storage.clone(),
            mcp.clone(),
            quartermaster.clone(),
        );

        let boot_epoch = Ulid::new().to_string();
        let root_cancel = CancellationToken::new();

        let handle = Self {
            control_tx: control_tx.clone(),
            data_tx: data_tx.clone(),
            stream_tx: stream_tx.clone(),
            storage: storage.clone(),
            mcp: mcp.clone(),
            quartermaster: quartermaster.clone(),
            web_tools: web_tools.clone(),
            watches: watches.clone(),
            media,
            harness_router: harness_router.clone(),
            notifier: notifier.clone(),
            atlas: atlas.clone(),
            decision_derivations: DecisionDerivationTracker::new(),
            inbox_expiry,
            scrubber: scrubber.clone(),
            config: config_arc.clone(),
            root_cancel: root_cancel.clone(),
        };

        let actor = RuntimeActor {
            kernel_state,
            storage,
            mcp,
            quartermaster,
            watches,
            harness_router,
            notifier,
            atlas,
            runtime_self: handle.clone(),
            scrubber,
            config: config_arc,
            scratch_dir,
            boot_epoch,
            control_rx,
            data_rx,
            data_tx,
            stream_tx,
            root_cancel,
            scopes: HashMap::new(),
            turn_attachments: HashMap::new(),
            pending_standalone_tools: HashMap::new(),
            auto_title_attempted: HashSet::new(),
            background_worker_turns: HashMap::new(),
            draining_threads: Arc::new(StdMutex::new(HashSet::new())),
            boot_effects: rec.effects,
        };

        tokio::spawn(actor.run());

        // Spawn background Decision Inbox validity backfill & periodic evaluator (strictly off
        // the HTTP request path, cancelled cleanly on RuntimeHandle::shutdown).
        if handle.config.inbox_expiry.enabled {
            let expiry_rt = handle.clone();
            let cancel = handle.root_cancel.child_token();
            let interval_secs = handle.config.inbox_expiry.eval_interval_secs.max(10);
            let is_mock = handle.config.harness.primary == HarnessKind::Mock;
            tokio::spawn(async move {
                // Lazy non-destructive backfill of missing inferred conditions for existing open items
                // (pure local SQLite + inference, zero external lookups, zero tokens).
                let boot_now = now_ms();
                if let Ok((all, _)) = expiry_rt.storage().list_notifications_filtered(
                    meridian_types::NotificationFilterState::All,
                    500,
                    boot_now,
                ) {
                    for rec in all {
                        if rec.triage_state.is_reconcilable() {
                            let _ = expiry_rt.inbox_expiry().ensure_conditions_for_notification(
                                &expiry_rt, &rec, None, None, boot_now,
                            );
                        }
                    }
                }

                // In production, run an initial sweep shortly after startup; under Mock harness
                // wait for the full interval so tests trigger sweeps deterministically.
                let initial_delay = if is_mock {
                    Duration::from_secs(interval_secs)
                } else {
                    Duration::from_secs(5)
                };
                tokio::select! {
                    _ = cancel.cancelled() => return,
                    _ = tokio::time::sleep(initial_delay) => {}
                }

                let mut ticker = tokio::time::interval(Duration::from_secs(interval_secs));
                ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                loop {
                    tokio::select! {
                        _ = cancel.cancelled() => break,
                        _ = ticker.tick() => {
                            let _ = expiry_rt
                                .inbox_expiry()
                                .evaluate_all_active(&expiry_rt, now_ms())
                                .await;
                        }
                    }
                }
            });
        }

        Ok(handle)
    }

    pub fn shutdown_token(&self) -> CancellationToken {
        self.root_cancel.clone()
    }

    pub fn atlas(&self) -> &AtlasServices {
        &self.atlas
    }

    pub fn decision_derivations(&self) -> &DecisionDerivationTracker {
        &self.decision_derivations
    }

    pub fn inbox_expiry(&self) -> &InboxExpiryService {
        &self.inbox_expiry
    }

    pub async fn evaluate_inbox_expiry_once(&self, now_ms: TimestampMs) -> BatchExpiryEvalReport {
        self.inbox_expiry.evaluate_all_active(self, now_ms).await
    }

    pub fn storage(&self) -> &Storage {
        &self.storage
    }

    pub fn mcp(&self) -> &McpMuxClient {
        &self.mcp
    }

    pub fn quartermaster(&self) -> &QuartermasterBridge {
        &self.quartermaster
    }

    pub fn web_tools(&self) -> &WebToolsService {
        &self.web_tools
    }

    pub fn watches(&self) -> &WatchService {
        &self.watches
    }

    pub fn media(&self) -> &MediaService {
        &self.media
    }

    pub fn harness_router(&self) -> &HarnessRouter {
        &self.harness_router
    }

    pub fn notifier(&self) -> &NotificationRouter {
        &self.notifier
    }

    pub fn config(&self) -> &MeridianConfig {
        &self.config
    }

    pub fn resolve_chat_agy_model(&self) -> ResolvedAgyModelConfig {
        self.config.resolve_chat_agy_model()
    }

    pub fn resolve_proactive_agy_model(&self) -> ResolvedAgyModelConfig {
        self.config.resolve_proactive_agy_model()
    }

    /// Unconditionally reloads `system_prompt_file` atomically between turns (used on SIGHUP).
    pub fn reload_system_prompt(&self) -> meridian_kernel::LoadedSystemPrompt {
        self.atlas.reload_system_prompt()
    }

    pub fn subscribe_stream(&self) -> broadcast::Receiver<StreamFrame> {
        self.stream_tx.subscribe()
    }

    #[cfg(test)]
    pub(crate) fn broadcast_frame_for_test(&self, frame: StreamFrame) {
        let _ = self.stream_tx.send(frame);
    }

    #[cfg(test)]
    pub(crate) async fn kernel_state_snapshot(&self) -> Result<KernelState, RuntimeError> {
        let (tx, rx) = oneshot::channel();
        self.data_tx
            .send(DataCommand::SnapshotKernelState { reply: tx })
            .await
            .map_err(|_| RuntimeError::Closed)?;
        rx.await.map_err(|_| RuntimeError::Closed)
    }

    pub async fn work_snapshot(&self) -> Result<WorkSnapshot, RuntimeError> {
        let (tx, rx) = oneshot::channel();
        self.data_tx
            .send(DataCommand::SnapshotWork { reply: tx })
            .await
            .map_err(|_| RuntimeError::Closed)?;
        rx.await.map_err(|_| RuntimeError::Closed)
    }

    pub async fn create_thread(
        &self,
        title: String,
        tier: ModelTier,
        harness_kind: HarnessKind,
    ) -> Result<ThreadId, RuntimeError> {
        let events = self
            .send_data(KernelInput::CreateThread {
                title,
                default_tier: tier,
                harness_kind,
            })
            .await?;
        events
            .first()
            .and_then(|e| e.thread_id)
            .ok_or(RuntimeError::Closed)
    }

    pub async fn archive_thread(&self, thread_id: ThreadId) -> Result<(), RuntimeError> {
        self.send_data(KernelInput::ArchiveThread { thread_id })
            .await?;
        Ok(())
    }

    pub async fn rename_thread(
        &self,
        thread_id: ThreadId,
        title: String,
    ) -> Result<ThreadRecord, RuntimeError> {
        self.send_data(KernelInput::RenameThread { thread_id, title })
            .await?;
        self.storage
            .list_threads(true)?
            .into_iter()
            .find(|t| t.thread_id == thread_id)
            .ok_or_else(|| RuntimeError::Kernel(KernelError::ThreadNotFound(thread_id)))
    }

    pub fn broadcast_queue_updated(&self, thread_id: ThreadId) {
        let queued = self
            .storage
            .list_queued_messages(thread_id)
            .unwrap_or_default();
        let mut frame = StreamFrame::empty("queue_updated");
        frame.thread_id = Some(thread_id);
        frame.queued_messages = serde_json::to_value(&queued).ok();
        let _ = self.stream_tx.send(frame);
    }

    pub async fn submit_or_queue_user_message(
        &self,
        thread_id: ThreadId,
        text: String,
        media_ids: Vec<String>,
        harness_override: Option<HarnessKind>,
        device_id: String,
        queue_if_busy: bool,
    ) -> Result<SubmitMessageResult, RuntimeError> {
        if text.trim().is_empty() && media_ids.is_empty() {
            return Err(RuntimeError::Kernel(KernelError::InvalidInput(
                "user message text cannot be empty".to_string(),
            )));
        }
        let thread = self
            .storage
            .list_threads(true)?
            .into_iter()
            .find(|t| t.thread_id == thread_id)
            .ok_or(RuntimeError::Kernel(KernelError::ThreadNotFound(thread_id)))?;

        if let Some(active_turn_id) = thread.active_turn_id {
            let active_is_bg = self
                .storage
                .list_turns(thread_id)
                .unwrap_or_default()
                .into_iter()
                .find(|t| t.turn_id == active_turn_id)
                .map(|t| t.backgrounded)
                .unwrap_or(false);
            if active_is_bg || queue_if_busy {
                let queue_id = Ulid::new().to_string();
                let (rec, pos) = self.storage.enqueue_thread_message(
                    &queue_id,
                    thread_id,
                    &text,
                    &media_ids,
                    harness_override,
                    &device_id,
                    now_ms(),
                )?;
                self.broadcast_queue_updated(thread_id);
                let _ = self
                    .data_tx
                    .send(DataCommand::DrainThreadQueue { thread_id })
                    .await;
                return Ok(SubmitMessageResult::Queued {
                    queue_id: rec.queue_id,
                    queue_position: pos,
                    active_turn_id,
                });
            }
            return Err(RuntimeError::Kernel(KernelError::ThreadBusy {
                thread_id,
                active_turn_id,
            }));
        }

        match self
            .submit_user_message_with_media(
                thread_id,
                text.clone(),
                media_ids.clone(),
                harness_override,
                device_id.clone(),
            )
            .await
        {
            Ok(turn_id) => Ok(SubmitMessageResult::Started { turn_id }),
            Err(RuntimeError::Kernel(KernelError::ThreadBusy { active_turn_id, .. })) => {
                let active_is_bg = self
                    .storage
                    .list_turns(thread_id)
                    .unwrap_or_default()
                    .into_iter()
                    .find(|t| t.turn_id == active_turn_id)
                    .map(|t| t.backgrounded)
                    .unwrap_or(false);
                if active_is_bg || queue_if_busy {
                    let queue_id = Ulid::new().to_string();
                    let (rec, pos) = self.storage.enqueue_thread_message(
                        &queue_id,
                        thread_id,
                        &text,
                        &media_ids,
                        harness_override,
                        &device_id,
                        now_ms(),
                    )?;
                    self.broadcast_queue_updated(thread_id);
                    let _ = self
                        .data_tx
                        .send(DataCommand::DrainThreadQueue { thread_id })
                        .await;
                    Ok(SubmitMessageResult::Queued {
                        queue_id: rec.queue_id,
                        queue_position: pos,
                        active_turn_id,
                    })
                } else {
                    Err(RuntimeError::Kernel(KernelError::ThreadBusy {
                        thread_id,
                        active_turn_id,
                    }))
                }
            }
            Err(e) => Err(e),
        }
    }

    pub async fn cancel_queued_message(
        &self,
        thread_id: ThreadId,
        queue_id: &str,
    ) -> Result<bool, RuntimeError> {
        let cancelled = self
            .storage
            .cancel_queued_message(thread_id, queue_id, now_ms())?;
        if cancelled {
            self.broadcast_queue_updated(thread_id);
        }
        Ok(cancelled)
    }

    pub async fn submit_user_message(
        &self,
        thread_id: ThreadId,
        text: String,
        harness_override: Option<HarnessKind>,
        device_id: String,
    ) -> Result<TurnId, RuntimeError> {
        self.submit_user_message_with_media(
            thread_id,
            text,
            Vec::new(),
            harness_override,
            device_id,
        )
        .await
    }

    pub async fn submit_user_message_with_media(
        &self,
        thread_id: ThreadId,
        text: String,
        media_ids: Vec<String>,
        harness_override: Option<HarnessKind>,
        device_id: String,
    ) -> Result<TurnId, RuntimeError> {
        // Handle explicit `/qm ...` slash commands server-side so API and CLI (`mrd chat`) users
        // get the exact same controlled Quartermaster bridge without invoking the LLM harness.
        if media_ids.is_empty() && is_qm_slash_command(&text) {
            return self
                .submit_qm_slash_command(thread_id, text, device_id)
                .await;
        }
        if media_ids.is_empty() && is_watch_slash_command(&text) {
            return self
                .submit_watch_slash_command(thread_id, text, device_id)
                .await;
        }

        // Route big multi-step engineering/batch requests (e.g., "build the next 10 Blood packages")
        // directly to a Meridian-owned background worker with its own much longer limit so chat
        // stays usable and the final result posts back to this same thread.
        if media_ids.is_empty()
            && let Some(bg_class) = classify_multi_step_background_request(&text)
        {
            return self
                .submit_multi_step_background_turn(
                    thread_id,
                    text,
                    bg_class.reason,
                    harness_override,
                    device_id,
                )
                .await;
        }

        // Validate every supplied media_id before mutating thread state:
        // must exist, be image or audio_in, belong to no other thread/message, and resolve safely on disk.
        let mut validated_media: Vec<(MediaId, HarnessAttachment)> = Vec::new();
        let mut attachment_hashes: Vec<CasHash> = Vec::new();
        let mut seen_ids = HashSet::new();
        for raw_id in media_ids {
            let trimmed = raw_id.trim();
            if trimmed.is_empty() {
                continue;
            }
            let mid = MediaId::from_str(trimmed)
                .map_err(|_| RuntimeError::InvalidMedia(format!("invalid media_id '{trimmed}'")))?;
            if !seen_ids.insert(mid) {
                continue;
            }
            let rec = self
                .storage
                .get_media_attachment(mid)?
                .ok_or_else(|| RuntimeError::InvalidMedia(format!("media '{mid}' not found")))?;
            if !matches!(rec.kind, MediaKind::Image | MediaKind::AudioIn) {
                return Err(RuntimeError::InvalidMedia(format!(
                    "media '{mid}' has kind '{}' and cannot be attached to a user message",
                    rec.kind
                )));
            }
            if let Some(existing_tid) = rec.thread_id
                && existing_tid != thread_id
            {
                return Err(RuntimeError::InvalidMedia(format!(
                    "media '{mid}' is already attached to another thread"
                )));
            }
            if rec.message_id.is_some() {
                return Err(RuntimeError::InvalidMedia(format!(
                    "media '{mid}' is already attached to an existing message"
                )));
            }
            let abs_path = self
                .media
                .resolve_verified_path(&rec)
                .map_err(|e| RuntimeError::InvalidMedia(e.to_string()))?;
            let hash = CasHash::from_hex(&rec.sha256)
                .unwrap_or_else(|_| CasHash::from_bytes(rec.media_id.to_string().as_bytes()));
            attachment_hashes.push(hash);
            validated_media.push((
                mid,
                HarnessAttachment {
                    media_id: mid.to_string(),
                    mime_type: rec.mime_type,
                    path: abs_path,
                },
            ));
        }

        let can_prepare = (!text.trim().is_empty() || !validated_media.is_empty())
            && self
                .storage
                .list_threads(true)
                .ok()
                .and_then(|list| list.into_iter().find(|t| t.thread_id == thread_id))
                .map(|t| t.active_turn_id.is_none())
                .unwrap_or(false);

        let context = if can_prepare {
            // Refresh skill files and custom system prompt file atomically between turns if changed on disk.
            let _ = self.atlas.refresh_skills_if_changed();
            let _ = self.atlas.refresh_system_prompt_if_changed();

            // 1. Stage-1 deterministic read-only entity pre-mounter
            let pre_mounted = self
                .atlas
                .pre_mount_candidates(&self.storage, thread_id, &text);
            if !pre_mounted.is_empty() {
                let _ = self
                    .mount_thread_tools(
                        thread_id,
                        None,
                        pre_mounted,
                        "stage1_entity_pre_mount".to_string(),
                    )
                    .await;
            }

            // 2. Deterministic skill auto-matching before the turn (delivered to the harness and
            //    recorded via SkillLoaded once actually sent)
            let auto_skills = self
                .atlas
                .auto_match_skills(&self.storage, thread_id, &text);

            // 3. Automatic lossless compaction when Tier-2 crosses 75% of budget (docs/DESIGN.md §8.2)
            let compaction_policy = CompactionPolicy::default();
            if self
                .atlas
                .should_auto_compact(&self.storage, thread_id, compaction_policy)
            {
                let _ = self
                    .compact_thread_with_policy(thread_id, false, Some(compaction_policy))
                    .await;
            }

            // 4. Gather deterministic TurnContextBundle (Tier-0 operator instructions & skill
            //    catalog, auto-matched skills, pinned profile claims, bi-temporal memory snippets,
            //    mounted tool JSON schemas, loaded skill docs, prior prefix checkpoint) so
            //    Kernel::step compiles the exact prompt dispatched to the harness and telemetry.
            self.atlas
                .prepare_turn_context(&self.storage, thread_id, &text, &auto_skills, now_ms())
        } else {
            TurnContextBundle::default()
        };

        let input = KernelInput::SubmitUserMessage {
            thread_id,
            text,
            attachment_hashes,
            budget: BudgetEnvelope::for_chat_turn(self.config.harness.turn_max_duration_secs),
            device_id,
            harness_override,
            context,
        };
        let events = if validated_media.is_empty() {
            self.send_data(input).await?
        } else {
            let (tx, rx) = oneshot::channel();
            self.data_tx
                .send(DataCommand::StepWithMedia {
                    input,
                    media: validated_media,
                    reply: tx,
                })
                .await
                .map_err(|_| RuntimeError::Closed)?;
            rx.await.map_err(|_| RuntimeError::Closed)??
        };
        for ev in events {
            if let EventPayload::UserMessageReceived { turn_id, .. } = ev.payload {
                return Ok(turn_id);
            }
        }
        Err(RuntimeError::Closed)
    }

    async fn submit_qm_slash_command(
        &self,
        thread_id: ThreadId,
        text: String,
        device_id: String,
    ) -> Result<TurnId, RuntimeError> {
        let turn_id = self
            .start_direct_turn(thread_id, text.clone(), device_id)
            .await?;
        let runtime = self.clone();

        tokio::spawn(async move {
            let parsed = match parse_qm_slash_command(&text) {
                Ok(action) => action,
                Err(err) => {
                    let msg = format!("**Quartermaster Error:** `{err}`");
                    let _ = runtime
                        .record_bridge_tool_call(
                            thread_id,
                            turn_id,
                            "quartermaster".to_string(),
                            "slash_parse".to_string(),
                            CapabilityClass::R0Pure,
                            serde_json::json!({ "command": text }).to_string(),
                            false,
                            None,
                            None,
                            Some(err.to_string()),
                        )
                        .await;
                    let _ = runtime
                        .finish_direct_turn(
                            thread_id,
                            turn_id,
                            "quartermaster:error".to_string(),
                            msg,
                        )
                        .await;
                    return;
                }
            };

            if !runtime.quartermaster.is_enabled() {
                let err_str = QuartermasterError::Disabled.to_string();
                let _ = runtime
                    .record_bridge_tool_call(
                        thread_id,
                        turn_id,
                        "quartermaster".to_string(),
                        parsed.action_name().to_string(),
                        if parsed.is_write() {
                            CapabilityClass::W2WriteExternal
                        } else {
                            CapabilityClass::R2ReadExternal
                        },
                        parsed.to_args_json(),
                        false,
                        None,
                        None,
                        Some(err_str.clone()),
                    )
                    .await;
                let _ = runtime
                    .finish_direct_turn(
                        thread_id,
                        turn_id,
                        "quartermaster:disabled".to_string(),
                        format!("**Quartermaster Error:** `{err_str}`"),
                    )
                    .await;
                return;
            }

            if let QuartermasterAction::Dispatch(ref dispatch_req) = parsed {
                if runtime.quartermaster.require_approval_for_dispatch() {
                    let staged = match StagedQuartermasterDispatch::from_request(dispatch_req) {
                        Ok(s) => s,
                        Err(e) => {
                            let _ = runtime
                                .finish_direct_turn(
                                    thread_id,
                                    turn_id,
                                    "quartermaster:error".to_string(),
                                    format!("**Quartermaster Error:** `{e}`"),
                                )
                                .await;
                            return;
                        }
                    };
                    let payload_json =
                        serde_json::to_string(&staged).unwrap_or_else(|_| "{}".into());
                    match runtime
                        .stage_detached_outbox_intent(
                            Some(thread_id),
                            "quartermaster".to_string(),
                            "dispatch".to_string(),
                            payload_json,
                            None,
                        )
                        .await
                    {
                        Ok(intent) => {
                            let msg = format!(
                                "Draft staged for approval (`quartermaster.dispatch` for `{}` — intent `{}`, rev {}, `b3:{}…`). Review and approve in Inbox before execution.",
                                staged.id,
                                intent.intent_id,
                                intent.revision,
                                &intent.payload_blake3.to_hex()[..12]
                            );
                            let _ = runtime
                                .record_bridge_tool_call(
                                    thread_id,
                                    turn_id,
                                    "quartermaster".to_string(),
                                    "dispatch".to_string(),
                                    CapabilityClass::W2WriteExternal,
                                    parsed.to_args_json(),
                                    true,
                                    Some(msg.clone()),
                                    None,
                                    None,
                                )
                                .await;
                            let _ = runtime
                                .finish_direct_turn(
                                    thread_id,
                                    turn_id,
                                    "quartermaster:dispatch".to_string(),
                                    msg,
                                )
                                .await;
                        }
                        Err(e) => {
                            let err_str = e.to_string();
                            let _ = runtime
                                .record_bridge_tool_call(
                                    thread_id,
                                    turn_id,
                                    "quartermaster".to_string(),
                                    "dispatch".to_string(),
                                    CapabilityClass::W2WriteExternal,
                                    parsed.to_args_json(),
                                    false,
                                    None,
                                    None,
                                    Some(err_str.clone()),
                                )
                                .await;
                            let _ = runtime
                                .finish_direct_turn(
                                    thread_id,
                                    turn_id,
                                    "quartermaster:error".to_string(),
                                    format!("**Quartermaster Error:** `{err_str}`"),
                                )
                                .await;
                        }
                    }
                    return;
                }
            }

            let cap = if parsed.is_write() {
                CapabilityClass::W2WriteExternal
            } else {
                CapabilityClass::R2ReadExternal
            };
            match runtime.quartermaster.execute_action(&parsed).await {
                Ok(res) => {
                    if let QuartermasterAction::Dispatch(ref dispatch_req) = parsed {
                        runtime.watches.register_auto_quartermaster_dispatch(
                            &runtime,
                            &dispatch_req.id,
                            Some(thread_id),
                            res.data.as_ref(),
                            now_ms(),
                        );
                    }
                    let cas_hash = runtime
                        .storage
                        .put_cas_blob("application/json", res.raw_output.as_bytes(), now_ms())
                        .ok()
                        .map(|m| m.hash);
                    let preview: String = res.raw_output.chars().take(1000).collect();
                    let _ = runtime
                        .record_bridge_tool_call(
                            thread_id,
                            turn_id,
                            "quartermaster".to_string(),
                            parsed.action_name().to_string(),
                            cap,
                            parsed.to_args_json(),
                            true,
                            Some(preview),
                            cas_hash,
                            None,
                        )
                        .await;
                    let _ = runtime
                        .finish_direct_turn(
                            thread_id,
                            turn_id,
                            format!("quartermaster:{}", parsed.action_name()),
                            res.summary,
                        )
                        .await;
                }
                Err(e) => {
                    let err_str = e.to_string();
                    let _ = runtime
                        .record_bridge_tool_call(
                            thread_id,
                            turn_id,
                            "quartermaster".to_string(),
                            parsed.action_name().to_string(),
                            cap,
                            parsed.to_args_json(),
                            false,
                            None,
                            None,
                            Some(err_str.clone()),
                        )
                        .await;
                    let _ = runtime
                        .finish_direct_turn(
                            thread_id,
                            turn_id,
                            format!("quartermaster:{}", parsed.action_name()),
                            format!("**Quartermaster Error:** `{err_str}`"),
                        )
                        .await;
                }
            }
        });

        Ok(turn_id)
    }

    pub async fn start_direct_turn(
        &self,
        thread_id: ThreadId,
        text: String,
        device_id: String,
    ) -> Result<TurnId, RuntimeError> {
        self.start_direct_turn_with_budget(thread_id, text, BudgetEnvelope::default(), device_id)
            .await
    }

    pub async fn start_direct_turn_with_budget(
        &self,
        thread_id: ThreadId,
        text: String,
        budget: BudgetEnvelope,
        device_id: String,
    ) -> Result<TurnId, RuntimeError> {
        let events = self
            .send_data(KernelInput::StartDirectTurn {
                thread_id,
                text,
                budget,
                device_id,
            })
            .await?;
        for ev in events {
            if let EventPayload::UserMessageReceived { turn_id, .. } = ev.payload {
                return Ok(turn_id);
            }
        }
        Err(RuntimeError::Closed)
    }

    async fn submit_multi_step_background_turn(
        &self,
        thread_id: ThreadId,
        text: String,
        classification_reason: String,
        harness_override: Option<HarnessKind>,
        device_id: String,
    ) -> Result<TurnId, RuntimeError> {
        let thread = self
            .storage
            .list_threads(true)?
            .into_iter()
            .find(|t| t.thread_id == thread_id)
            .ok_or(RuntimeError::Kernel(KernelError::ThreadNotFound(thread_id)))?;
        if let Some(active_turn_id) = thread.active_turn_id {
            return Err(RuntimeError::Kernel(KernelError::ThreadBusy {
                thread_id,
                active_turn_id,
            }));
        }

        let _ = self.atlas.refresh_skills_if_changed();
        let _ = self.atlas.refresh_system_prompt_if_changed();
        let auto_skills = self
            .atlas
            .auto_match_skills(&self.storage, thread_id, &text);
        let bundle = self.atlas.prepare_turn_context(
            &self.storage,
            thread_id,
            &text,
            &auto_skills,
            now_ms(),
        );

        let worker_max_secs = self.config.harness.worker_max_duration_secs.max(60);
        let worker_budget = BudgetEnvelope::for_background_worker(worker_max_secs);

        let turn_id = self
            .start_direct_turn_with_budget(thread_id, text.clone(), worker_budget, device_id)
            .await?;

        let notice = format!(
            "Running this multi-step request in a Meridian background worker (up to {} min) so chat stays usable. I'll post the final result here when it finishes — you can keep sending messages or cancel it anytime.",
            (worker_max_secs / 60).max(1),
        );
        self.send_data(KernelInput::PromoteTurnToBackground {
            thread_id,
            turn_id,
            reason: classification_reason,
            notice_text: notice,
        })
        .await?;

        // Build full worker prompt including operator instructions, matched skills, pinned claims,
        // thread history, and bi-temporal memories so the Meridian background worker has complete context.
        let mut effective_skills = thread.mounted_skills.clone();
        let mut delivered_skills = Vec::new();
        for sid in &auto_skills {
            let clean = sid.trim();
            if !clean.is_empty() && !effective_skills.iter().any(|s| s == clean) {
                effective_skills.push(clean.to_string());
                delivered_skills.push((clean.to_string(), "auto".to_string()));
            }
        }
        let compactions = self
            .storage
            .list_compaction_nodes(thread_id)
            .unwrap_or_default();
        let latest_compaction = compactions.last();
        let compacted_up_to = latest_compaction.map(|c| c.span_end_seq).unwrap_or(0);
        let history: Vec<HistoryEntry> = self
            .storage
            .list_messages(thread_id)
            .unwrap_or_default()
            .into_iter()
            .filter(|m| m.stream_seq > compacted_up_to && m.role != "system")
            .map(|m| HistoryEntry {
                role: m.role,
                content: m.content_text,
            })
            .collect();
        let compiled = MerkleContextBuilder::build_v3(
            &ContextBuildRequest {
                allowed_servers: &self.config.mcp.allowed_servers,
                operator_instructions: bundle.operator_instructions.as_deref(),
                skill_catalog_block: bundle.skill_catalog_block.as_deref(),
                pinned_profile_claims: &bundle.pinned_profile_claims,
                mounted_tools: &thread.mounted_tools,
                mounted_tool_schemas: bundle.mounted_tool_schemas.as_deref(),
                loaded_skills: &effective_skills,
                loaded_skill_docs: bundle.loaded_skill_docs.as_deref(),
                latest_compaction,
                history: &history,
                retrieved_memory_snippets: &bundle.retrieved_memory_snippets,
                active_work_summary: Some(
                    "Executing inside a dedicated Meridian background worker for a multi-step request. Complete the request thoroughly and report the concrete outcome.",
                ),
                steers: &[],
                current_user_message: &text,
                now_ms: now_ms(),
                budget: bundle.context_budget.unwrap_or_default(),
            },
            bundle.prev_prefix_checkpoint.as_ref(),
        );

        let worker_harness = harness_override.unwrap_or(thread.harness_kind);
        let node = WorkGraphNodeSpec {
            key: "background_worker".to_string(),
            parent_key: None,
            priority: 100,
            group_id: Some("background_turn".to_string()),
            node_kind: NodeKind::Subagent {
                harness: worker_harness,
                objective: compiled.full_prompt,
                caps: CapabilityMask::ORCHESTRATOR,
                model_family: None,
            },
            speculative: false,
            require_verification: false,
            budget_lease: worker_budget,
        };

        let (tx, rx) = oneshot::channel();
        self.data_tx
            .send(DataCommand::CreateBackgroundWorkerGraph {
                thread_id,
                turn_id,
                nodes: vec![node],
                edges: Vec::new(),
                delivered_skills,
                reply: tx,
            })
            .await
            .map_err(|_| RuntimeError::Closed)?;
        rx.await.map_err(|_| RuntimeError::Closed)??;
        Ok(turn_id)
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn record_bridge_tool_call(
        &self,
        thread_id: ThreadId,
        turn_id: TurnId,
        server: String,
        tool: String,
        cap: CapabilityClass,
        args_json: String,
        succeeded: bool,
        output_preview: Option<String>,
        output_cas_hash: Option<CasHash>,
        error: Option<String>,
    ) -> Result<(), RuntimeError> {
        self.send_data(KernelInput::RecordBridgeToolCall {
            thread_id,
            turn_id,
            server,
            tool,
            cap,
            args_json,
            succeeded,
            output_preview,
            output_cas_hash,
            error,
        })
        .await?;
        Ok(())
    }

    pub async fn finish_direct_turn(
        &self,
        thread_id: ThreadId,
        turn_id: TurnId,
        model: String,
        response_text: String,
    ) -> Result<(), RuntimeError> {
        let resp_hash = self
            .storage
            .put_cas_blob(
                "text/markdown; charset=utf-8",
                response_text.as_bytes(),
                now_ms(),
            )
            .map(|m| m.hash)
            .unwrap_or_else(|_| CasHash::from_bytes(response_text.as_bytes()));
        self.send_data(KernelInput::LlmStepFinished {
            thread_id,
            turn_id,
            harness: HarnessKind::Mock,
            model,
            response_text,
            response_cas_hash: resp_hash,
            input_tokens: 0,
            cached_input_tokens: 0,
            output_tokens: 0,
            cost_microdollars: 0,
            needs_continuation: false,
        })
        .await?;
        Ok(())
    }

    pub async fn stage_detached_outbox_intent(
        &self,
        thread_id: Option<ThreadId>,
        server: String,
        tool: String,
        args_json: String,
        ttl_ms: Option<i64>,
    ) -> Result<OutboxIntentRecord, RuntimeError> {
        let events = self
            .send_data(KernelInput::StageDetachedOutboxIntent {
                thread_id,
                server,
                tool,
                args_json,
                ttl_ms,
            })
            .await?;
        let intent_id = events
            .iter()
            .find_map(|e| match &e.payload {
                EventPayload::OutboxIntentStaged { intent_id, .. } => Some(*intent_id),
                _ => None,
            })
            .ok_or(RuntimeError::Closed)?;
        self.storage
            .get_outbox_intent(intent_id)?
            .ok_or(RuntimeError::Kernel(KernelError::IntentNotFound(intent_id)))
    }

    // =========================================================================
    // Sprint 3: Compaction, Progressive Tools/Skills & Audit Events
    // =========================================================================

    pub async fn mount_thread_tools(
        &self,
        thread_id: ThreadId,
        turn_id: Option<TurnId>,
        tool_ids: Vec<String>,
        reason: String,
    ) -> Result<Vec<String>, RuntimeError> {
        self.send_data(KernelInput::MountThreadTools {
            thread_id,
            turn_id,
            tool_ids,
            reason,
        })
        .await?;
        let mounted = self
            .storage
            .list_threads(true)?
            .into_iter()
            .find(|t| t.thread_id == thread_id)
            .map(|t| t.mounted_tools)
            .unwrap_or_default();
        Ok(mounted)
    }

    pub async fn load_thread_skill(
        &self,
        thread_id: ThreadId,
        turn_id: Option<TurnId>,
        skill_id: String,
        reason: Option<String>,
    ) -> Result<Vec<String>, RuntimeError> {
        self.send_data(KernelInput::LoadThreadSkill {
            thread_id,
            turn_id,
            skill_id,
            reason,
        })
        .await?;
        let skills = self
            .storage
            .list_threads(true)?
            .into_iter()
            .find(|t| t.thread_id == thread_id)
            .map(|t| t.mounted_skills)
            .unwrap_or_default();
        Ok(skills)
    }

    pub async fn compact_thread_context(
        &self,
        thread_id: ThreadId,
        force: bool,
    ) -> Result<Vec<meridian_types::CompactionNode>, RuntimeError> {
        self.compact_thread_with_policy(thread_id, force, None)
            .await
    }

    pub async fn compact_thread_with_policy(
        &self,
        thread_id: ThreadId,
        force: bool,
        policy: Option<CompactionPolicy>,
    ) -> Result<Vec<meridian_types::CompactionNode>, RuntimeError> {
        let precomputed_summary = self
            .prepare_helium_compaction_summary(thread_id, force, policy)
            .await;
        self.send_data(KernelInput::CompactThreadContext {
            thread_id,
            force,
            policy,
            precomputed_summary,
        })
        .await?;
        Ok(self.storage.list_compaction_nodes(thread_id)?)
    }

    async fn prepare_helium_compaction_summary(
        &self,
        thread_id: ThreadId,
        force: bool,
        policy: Option<CompactionPolicy>,
    ) -> Option<PrecomputedCompactionSummary> {
        if !self.config.compaction.llm_summary_enabled {
            return None;
        }
        let thread = self
            .storage
            .list_threads(true)
            .ok()?
            .into_iter()
            .find(|t| t.thread_id == thread_id)?;
        if thread.harness_kind == HarnessKind::Mock
            && self.harness_router.helium_uses_default_live_binary()
        {
            debug!(
                %thread_id,
                "skipping live host agy compaction summary for mock-harness thread; falling back to heuristic compaction"
            );
            return None;
        }

        let compactions = self
            .storage
            .list_compaction_nodes(thread_id)
            .unwrap_or_default();
        let parent_comp = compactions.last();
        let compacted_up_to = parent_comp.map(|c| c.span_end_seq).unwrap_or(0);
        let msgs: Vec<CompactableTurnItem> = self
            .storage
            .list_messages(thread_id)
            .ok()?
            .into_iter()
            .filter(|m| m.stream_seq > compacted_up_to)
            .map(|m| CompactableTurnItem {
                turn_id: m.turn_id,
                stream_seq: m.stream_seq,
                role: m.role.clone(),
                source_label: m.model.unwrap_or(m.role),
                cas_hash: m
                    .content_cas_hash
                    .unwrap_or_else(|| CasHash::from_bytes(m.content_text.as_bytes())),
                content: m.content_text,
            })
            .collect();
        let protected_turns: HashSet<TurnId> = self
            .storage
            .list_outbox_intents(Some(ApprovalState::PendingReview))
            .unwrap_or_default()
            .into_iter()
            .filter(|i| i.thread_id == Some(thread_id))
            .filter_map(|i| i.turn_id)
            .collect();

        let pol = policy.unwrap_or_default();
        let now = now_ms();
        let dry_run = plan_compaction(
            thread_id,
            CompactionId::from_parts(now.max(0) as u64, 0),
            parent_comp,
            &msgs,
            &protected_turns,
            &pol,
            force,
            now,
        )?;

        let span = &msgs[..dry_run.kept_items_start_index];
        let prompt = build_compaction_summarization_prompt(
            parent_comp,
            span,
            self.config.compaction.max_input_chars,
        );
        let timeout = Duration::from_secs(self.config.compaction.llm_timeout_secs);
        let synthetic_turn = TurnId::from_parts(now.max(0) as u64, 0);

        match self
            .invoke_helium_step(
                thread_id,
                synthetic_turn,
                COMPACTION_SUMMARIZER_SYSTEM_PROMPT,
                prompt.clone(),
                prompt,
                timeout,
                CancellationToken::new(),
                None,
            )
            .await
        {
            Ok(raw_text) => match parse_and_validate_structured_summary(&raw_text) {
                Ok(summary) => Some(PrecomputedCompactionSummary {
                    expected_span_start_seq: dry_run.node.span_start_seq,
                    expected_span_end_seq: dry_run.node.span_end_seq,
                    summary,
                }),
                Err(reason) => {
                    warn!(
                        %thread_id,
                        error = %reason,
                        "helium compaction returned malformed output; falling back to heuristic compaction"
                    );
                    None
                }
            },
            Err(err) => {
                warn!(
                    %thread_id,
                    error = %err,
                    "helium compaction pass failed or timed out; falling back to heuristic compaction"
                );
                None
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn invoke_helium_prompt(
        &self,
        thread_id: ThreadId,
        turn_id: TurnId,
        system_prompt: &str,
        compiled_prompt: String,
        user_message: String,
        timeout: Duration,
        parent_cancel: CancellationToken,
    ) -> Result<String, String> {
        self.invoke_helium_step(
            thread_id,
            turn_id,
            system_prompt,
            compiled_prompt,
            user_message,
            timeout,
            parent_cancel,
            None,
        )
        .await
    }

    /// Invokes the strict read-only Helium backend using `[inbox_expiry]` model/effort overrides
    /// (falling back to `[proactive]` -> `gemini-helium-medium` / `medium`).
    #[allow(clippy::too_many_arguments)]
    pub async fn invoke_expiry_helium_prompt(
        &self,
        thread_id: ThreadId,
        turn_id: TurnId,
        system_prompt: &str,
        compiled_prompt: String,
        user_message: String,
        timeout: Duration,
        parent_cancel: CancellationToken,
    ) -> Result<String, String> {
        let resolved = self.config.resolve_inbox_expiry_agy_model();
        self.invoke_helium_step(
            thread_id,
            turn_id,
            system_prompt,
            compiled_prompt,
            user_message,
            timeout,
            parent_cancel,
            Some(resolved),
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn invoke_helium_step(
        &self,
        thread_id: ThreadId,
        turn_id: TurnId,
        system_prompt: &str,
        compiled_prompt: String,
        user_message: String,
        timeout: Duration,
        parent_cancel: CancellationToken,
        model_override: Option<ResolvedAgyModelConfig>,
    ) -> Result<String, String> {
        let backend = self.harness_router.helium_backend();
        let child_cancel = parent_cancel.child_token();
        let started = tokio::time::Instant::now();

        let llm_permit_fut = self
            .harness_router
            .limits()
            .acquire_llm(LlmPriority::Background, &child_cancel);
        let _llm_permit = match tokio::time::timeout(timeout, llm_permit_fut).await {
            Ok(Ok(p)) => p,
            Ok(Err(_)) => return Err("cancelled while waiting for LLM permit".to_string()),
            Err(_) => {
                child_cancel.cancel();
                return Err(format!(
                    "timed out waiting for LLM permit after {}s",
                    timeout.as_secs()
                ));
            }
        };

        let remaining_after_llm = timeout.saturating_sub(started.elapsed());
        if remaining_after_llm.is_zero() {
            child_cancel.cancel();
            return Err(format!("timed out after {}s", timeout.as_secs()));
        }

        let _sub_permit = if HarnessRouter::is_subprocess_harness(backend.kind()) {
            let sub_fut = self
                .harness_router
                .limits()
                .acquire_subprocess(&child_cancel);
            match tokio::time::timeout(remaining_after_llm, sub_fut).await {
                Ok(Ok(p)) => Some(p),
                Ok(Err(_)) => {
                    return Err("cancelled while waiting for subprocess permit".to_string());
                }
                Err(_) => {
                    child_cancel.cancel();
                    return Err(format!(
                        "timed out waiting for subprocess permit after {}s",
                        timeout.as_secs()
                    ));
                }
            }
        } else {
            None
        };

        let remaining = timeout.saturating_sub(started.elapsed());
        if remaining.is_zero() {
            child_cancel.cancel();
            return Err(format!("timed out after {}s", timeout.as_secs()));
        }

        let scratch_cwd = self.config.data_dir.join("scratch");
        let _ = std::fs::create_dir_all(&scratch_cwd);
        let mut req = StepRequest {
            thread_id,
            turn_id,
            tier: ModelTier::T0Fast,
            system_prompt: system_prompt.to_string(),
            compiled_prompt,
            user_message,
            resumed_prompt: None,
            attachments: Vec::new(),
            external_conversation_id: None,
            model_override: None,
            effort_override: None,
            timeout_secs: timeout.as_secs().max(1),
            idle_timeout_secs: None,
            scratch_cwd,
            capability_mask: CapabilityMask::READ_ONLY,
        };
        self.harness_router.apply_proactive_overrides(&mut req);
        if let Some(ov) = model_override {
            if let Some(m) = ov.agy_model {
                req.model_override = Some(m);
            }
            if let Some(e) = ov.agy_effort {
                req.effort_override = Some(e);
            }
        }

        let (ev_tx, mut ev_rx) = mpsc::channel::<HarnessEvent>(32);
        let drain_task = tokio::spawn(async move { while ev_rx.recv().await.is_some() {} });

        let exec_res = tokio::time::timeout(
            remaining,
            backend.execute_step(req, ev_tx, child_cancel.clone()),
        )
        .await;
        if exec_res.is_err() {
            child_cancel.cancel();
        }
        let _ = drain_task.await;

        match exec_res {
            Ok(Ok(usage)) => Ok(self.scrubber.scrub(&usage.full_text)),
            Ok(Err(err)) => Err(self.scrubber.scrub(&err.to_string())),
            Err(_) => Err(format!(
                "helium step timed out after {}s",
                timeout.as_secs()
            )),
        }
    }

    pub async fn record_sprint3_event(
        &self,
        thread_id: Option<ThreadId>,
        actor: meridian_types::EventActor,
        payload: EventPayload,
    ) -> Result<Vec<EventEnvelope>, RuntimeError> {
        self.send_data(KernelInput::RecordSprint3Event {
            thread_id,
            actor,
            payload,
        })
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn record_notification(
        &self,
        urgency: meridian_types::NotificationUrgency,
        channel: String,
        title: String,
        body: String,
        route: Option<String>,
        dedup_key: String,
        status: String,
    ) -> Result<(), RuntimeError> {
        let _ = self
            .record_notification_with_meta(
                urgency,
                channel,
                title,
                body,
                route,
                dedup_key,
                status,
                NotificationMeta::default(),
            )
            .await?;
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn record_notification_with_meta(
        &self,
        urgency: meridian_types::NotificationUrgency,
        channel: String,
        title: String,
        body: String,
        route: Option<String>,
        dedup_key: String,
        status: String,
        meta: NotificationMeta,
    ) -> Result<Option<NotificationId>, RuntimeError> {
        let derived = if meta.target_key.is_none() {
            derive_notification_target(&title, &dedup_key)
        } else {
            None
        };
        let target_key = meta
            .target_key
            .or_else(|| derived.as_ref().map(|d| d.key.clone()));
        let target_kind = meta
            .target_kind
            .or_else(|| derived.as_ref().map(|d| d.kind.clone()));
        let target_id = meta
            .target_id
            .or_else(|| derived.as_ref().map(|d| d.id.clone()));

        let outcome = self
            .send_data(KernelInput::RecordNotification {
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
                watch_id: meta.watch_id,
                metadata_json: meta.metadata_json,
                initial_triage_state: meta.initial_triage_state,
            })
            .await?;

        let persisted_id = outcome.iter().find_map(|ev| match &ev.payload {
            EventPayload::NotificationDispatched {
                notification_id, ..
            } => Some(*notification_id),
            _ => None,
        });
        if let Some(nid) = persisted_id
            && let Ok(Some(notif)) = self.storage.get_notification(nid)
        {
            let _ = self.inbox_expiry.ensure_conditions_for_notification(
                self,
                &notif,
                None,
                meta.validity_conditions,
                now_ms(),
            );
        }
        Ok(persisted_id)
    }

    /// Unified notification emitter used by both Sentinel alerts and Watch alerts:
    /// applies quiet hours + urgency policy via `NotificationRouter`, broadcasts an inline SSE
    /// notification frame when permitted, and persists a durable record into `notifications_log`.
    #[allow(clippy::too_many_arguments)]
    pub async fn emit_notification(
        &self,
        urgency: meridian_types::NotificationUrgency,
        source_id: &str,
        title: &str,
        body: &str,
        route: Option<String>,
        dedup_key: &str,
        urgent: bool,
        now_ms: TimestampMs,
    ) {
        self.emit_notification_with_meta(
            urgency,
            source_id,
            title,
            body,
            route,
            dedup_key,
            urgent,
            now_ms,
            NotificationMeta::default(),
        )
        .await;
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn emit_notification_with_meta(
        &self,
        urgency: meridian_types::NotificationUrgency,
        source_id: &str,
        title: &str,
        body: &str,
        route: Option<String>,
        dedup_key: &str,
        urgent: bool,
        now_ms: TimestampMs,
        mut meta: NotificationMeta,
    ) {
        if meta.target_key.is_none()
            && let Some(derived) = derive_notification_target(title, dedup_key)
        {
            meta.target_key = Some(derived.key);
            if meta.target_kind.is_none() {
                meta.target_kind = Some(derived.kind);
            }
            if meta.target_id.is_none() {
                meta.target_id = Some(derived.id);
            }
        }

        // Check whether this alert collapses into an existing open/snoozed/acknowledged card
        // for the same target_key without a genuinely new state change or severity escalation.
        let suppress_external_push = if meta.initial_triage_state
            != Some(NotificationTriageState::Resolved)
            && let Some(ref tk) = meta.target_key
            && let Ok(Some(existing)) = self.storage.find_collapsible_notification_by_target(tk)
        {
            let severity_escalated = urgency < existing.urgency;
            let state_changed = dedup_key != existing.dedup_key;
            let snooze_active = existing.triage_state == NotificationTriageState::Snoozed
                && !is_snooze_expired(existing.snoozed_until.as_deref(), now_ms);
            (!severity_escalated && !state_changed)
                || (snooze_active && !severity_escalated && !state_changed)
        } else {
            false
        };

        if suppress_external_push {
            let persisted_id = match self
                .record_notification_with_meta(
                    urgency,
                    "inline".to_string(),
                    title.to_string(),
                    body.to_string(),
                    route.clone(),
                    dedup_key.to_string(),
                    "collapsed".to_string(),
                    meta,
                )
                .await
            {
                Ok(id) => id,
                Err(err) => {
                    warn!(%err, "failed to collapse notification audit event");
                    None
                }
            };
            self.broadcast_notification_updated(persisted_id);
            return;
        }

        let subs: Vec<PushSubscriptionTarget> = self
            .storage
            .list_push_subscriptions()
            .unwrap_or_default()
            .into_iter()
            .map(|s| PushSubscriptionTarget {
                sub_id: s.sub_id,
                endpoint: s.endpoint,
                p256dh_b64: s.p256dh_b64,
                auth_b64: s.auth_b64,
            })
            .collect();
        let req = NotificationRequest {
            urgency,
            source_id: source_id.to_string(),
            title: title.to_string(),
            body: body.to_string(),
            route: route.clone(),
            dedup_key: dedup_key.to_string(),
            urgent,
        };
        let report = self.notifier.dispatch(&req, &subs, now_ms).await;
        let channel = if report.web_push_sent > 0 && report.dbus_sent {
            "dbus+web_push"
        } else if report.web_push_sent > 0 {
            "web_push"
        } else if report.dbus_sent {
            "dbus"
        } else {
            "inline"
        }
        .to_string();

        let persisted_id = match self
            .record_notification_with_meta(
                urgency,
                channel.clone(),
                req.title,
                req.body,
                req.route,
                req.dedup_key,
                report.status.clone(),
                meta,
            )
            .await
        {
            Ok(id) => id,
            Err(err) => {
                warn!(%err, "failed to persist notification audit event");
                None
            }
        };

        if report.plan.send_inline {
            let mut frame = StreamFrame::empty("notification");
            frame.notification = Some(serde_json::json!({
                "notification_id": persisted_id.map(|id| id.to_string()),
                "urgency": urgency.as_str(),
                "channel": channel,
                "title": title,
                "body": body,
                "route": route,
                "dedup_key": dedup_key,
                "status": report.status,
            }));
            let _ = self.stream_tx.send(frame);
        } else {
            self.broadcast_notification_updated(persisted_id);
        }
    }

    pub fn broadcast_notification_updated(&self, notification_id: Option<NotificationId>) {
        let mut frame = StreamFrame::empty("notification_updated");
        frame.notification = Some(serde_json::json!({
            "notification_id": notification_id.map(|id| id.to_string()),
        }));
        let _ = self.stream_tx.send(frame);
    }

    pub async fn triage_notification(
        &self,
        notification_id: NotificationId,
        action: NotificationTriageAction,
        snoozed_until: Option<String>,
    ) -> Result<NotificationRecord, RuntimeError> {
        self.send_data(KernelInput::TriageNotification {
            notification_id,
            action,
            snoozed_until,
        })
        .await?;
        let updated =
            self.storage
                .get_notification(notification_id)?
                .ok_or(RuntimeError::Kernel(KernelError::NotificationNotFound(
                    notification_id,
                )))?;
        if action != NotificationTriageAction::Reopen {
            self.notifier.acknowledge_escalation(&updated.dedup_key);
        }
        Ok(updated)
    }

    pub async fn link_notification_thread(
        &self,
        notification_id: NotificationId,
        thread_id: ThreadId,
    ) -> Result<NotificationRecord, RuntimeError> {
        self.send_data(KernelInput::LinkNotificationThread {
            notification_id,
            thread_id,
        })
        .await?;
        self.storage
            .get_notification(notification_id)?
            .ok_or(RuntimeError::Kernel(KernelError::NotificationNotFound(
                notification_id,
            )))
    }

    pub async fn reconcile_notifications(
        &self,
        target_key: Option<String>,
        watch_id: Option<String>,
    ) -> Result<bool, RuntimeError> {
        if target_key.is_none() && watch_id.is_none() {
            return Ok(false);
        }
        let outcome = self
            .send_data(KernelInput::ReconcileNotifications {
                target_key,
                watch_id,
            })
            .await?;
        Ok(!outcome.is_empty())
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn record_notification_answer(
        &self,
        notification_id: NotificationId,
        delivery_mode: DecisionDeliveryMode,
        delivery_status: DecisionDeliveryStatus,
        target_ref: Option<String>,
        selected_option_id: Option<String>,
        selected_option_label: Option<String>,
        answer_text: Option<String>,
        error: Option<String>,
    ) -> Result<NotificationRecord, RuntimeError> {
        self.send_data(KernelInput::RecordNotificationAnswer {
            notification_id,
            delivery_mode,
            delivery_status,
            target_ref,
            selected_option_id,
            selected_option_label,
            answer_text,
            error,
        })
        .await?;
        let updated =
            self.storage
                .get_notification(notification_id)?
                .ok_or(RuntimeError::Kernel(KernelError::NotificationNotFound(
                    notification_id,
                )))?;
        if delivery_status == DecisionDeliveryStatus::Delivered {
            self.notifier.acknowledge_escalation(&updated.dedup_key);
        }
        Ok(updated)
    }

    pub async fn append_thread_notice(
        &self,
        thread_id: ThreadId,
        text: String,
        model: String,
    ) -> Result<(), RuntimeError> {
        self.send_data(KernelInput::AppendThreadNotice {
            thread_id,
            text,
            model,
        })
        .await?;
        Ok(())
    }

    async fn submit_watch_slash_command(
        &self,
        thread_id: ThreadId,
        text: String,
        device_id: String,
    ) -> Result<TurnId, RuntimeError> {
        let turn_id = self
            .start_direct_turn(thread_id, text.clone(), device_id)
            .await?;
        let runtime = self.clone();

        tokio::spawn(async move {
            let reply_md = execute_watch_slash_command(&runtime, thread_id, &text).await;
            let _ = runtime
                .finish_direct_turn(thread_id, turn_id, "watch:slash".to_string(), reply_md)
                .await;
        });

        Ok(turn_id)
    }

    pub async fn cancel_active_turn(
        &self,
        thread_id: ThreadId,
        reason: String,
    ) -> Result<(), RuntimeError> {
        let (tx, rx) = oneshot::channel();
        self.control_tx
            .send(ControlCommand::CancelTurn {
                thread_id,
                reason,
                reply: tx,
            })
            .await
            .map_err(|_| RuntimeError::Closed)?;
        rx.await.map_err(|_| RuntimeError::Closed)?
    }

    pub async fn cancel_turn_by_id(
        &self,
        thread_id: ThreadId,
        turn_id: TurnId,
        reason: String,
    ) -> Result<(), RuntimeError> {
        let (tx, rx) = oneshot::channel();
        self.control_tx
            .send(ControlCommand::CancelTurnById {
                thread_id,
                turn_id,
                reason,
                reply: tx,
            })
            .await
            .map_err(|_| RuntimeError::Closed)?;
        rx.await.map_err(|_| RuntimeError::Closed)?
    }

    pub async fn steer_active_turn(
        &self,
        thread_id: ThreadId,
        directive: String,
        preemptive: bool,
    ) -> Result<(), RuntimeError> {
        let (tx, rx) = oneshot::channel();
        self.control_tx
            .send(ControlCommand::SteerTurn {
                thread_id,
                directive,
                preemptive,
                reply: tx,
            })
            .await
            .map_err(|_| RuntimeError::Closed)?;
        rx.await.map_err(|_| RuntimeError::Closed)?
    }

    // =========================================================================
    // Sprint 2 Approvals, Outbox & Standing Leases
    // =========================================================================

    pub async fn stage_outbox_intent(
        &self,
        thread_id: ThreadId,
        turn_id: Option<TurnId>,
        server: String,
        tool: String,
        args_json: String,
        ttl_ms: Option<i64>,
    ) -> Result<OutboxIntentRecord, RuntimeError> {
        let events = self
            .send_data(KernelInput::StageOutboxIntent {
                thread_id,
                turn_id,
                call_id: None,
                server,
                tool,
                args_json,
                ttl_ms,
            })
            .await?;
        let intent_id = events
            .iter()
            .find_map(|e| match &e.payload {
                EventPayload::OutboxIntentStaged { intent_id, .. } => Some(*intent_id),
                _ => None,
            })
            .ok_or(RuntimeError::Closed)?;
        self.storage
            .get_outbox_intent(intent_id)?
            .ok_or(RuntimeError::Kernel(KernelError::IntentNotFound(intent_id)))
    }

    pub async fn edit_approval_draft(
        &self,
        intent_id: OutboxIntentId,
        new_args_json: String,
        note: Option<String>,
    ) -> Result<OutboxIntentRecord, RuntimeError> {
        self.send_control_step(KernelInput::EditApprovalDraft {
            intent_id,
            new_args_json,
            note,
        })
        .await?;
        self.storage
            .get_outbox_intent(intent_id)?
            .ok_or(RuntimeError::Kernel(KernelError::IntentNotFound(intent_id)))
    }

    pub async fn approve_intent(
        &self,
        intent_id: OutboxIntentId,
        expected_payload_blake3: CasHash,
        expected_revision: u32,
        stepup_verified: bool,
        note: Option<String>,
    ) -> Result<OutboxIntentRecord, RuntimeError> {
        self.send_control_step(KernelInput::ApproveIntent {
            intent_id,
            expected_payload_blake3,
            expected_revision,
            stepup_verified,
            note,
        })
        .await?;
        self.storage
            .get_outbox_intent(intent_id)?
            .ok_or(RuntimeError::Kernel(KernelError::IntentNotFound(intent_id)))
    }

    pub async fn reject_intent(
        &self,
        intent_id: OutboxIntentId,
        reason: Option<String>,
    ) -> Result<OutboxIntentRecord, RuntimeError> {
        self.send_control_step(KernelInput::RejectIntent { intent_id, reason })
            .await?;
        self.storage
            .get_outbox_intent(intent_id)?
            .ok_or(RuntimeError::Kernel(KernelError::IntentNotFound(intent_id)))
    }

    pub async fn resolve_dead_lettered(
        &self,
        intent_id: OutboxIntentId,
        resolution: DeadLetterResolution,
    ) -> Result<OutboxIntentRecord, RuntimeError> {
        self.send_control_step(KernelInput::ResolveDeadLettered {
            intent_id,
            resolution,
        })
        .await?;
        self.storage
            .get_outbox_intent(intent_id)?
            .ok_or(RuntimeError::Kernel(KernelError::IntentNotFound(intent_id)))
    }

    pub async fn grant_capability_lease(
        &self,
        server: String,
        tool_pattern: String,
        scope_json: String,
        max_uses: u32,
        expires_at_ms: TimestampMs,
        stepup_verified: bool,
    ) -> Result<LeaseId, RuntimeError> {
        let events = self
            .send_control_step(KernelInput::GrantCapabilityLease {
                server,
                tool_pattern,
                scope_json,
                max_uses,
                expires_at_ms,
                stepup_verified,
            })
            .await?;
        events
            .iter()
            .find_map(|e| match &e.payload {
                EventPayload::CapabilityLeaseGranted { lease_id, .. } => Some(*lease_id),
                _ => None,
            })
            .ok_or(RuntimeError::Closed)
    }

    pub async fn revoke_capability_lease(&self, lease_id: LeaseId) -> Result<(), RuntimeError> {
        self.send_control_step(KernelInput::RevokeCapabilityLease { lease_id })
            .await?;
        Ok(())
    }

    pub async fn panic_freeze_all_leases(&self) -> Result<(), RuntimeError> {
        self.send_control_step(KernelInput::PanicFreezeAllLeases)
            .await?;
        Ok(())
    }

    // =========================================================================
    // Sprint 2 Dynamic Task DAG & Isolated Workers
    // =========================================================================

    pub async fn create_work_graph(
        &self,
        thread_id: ThreadId,
        turn_id: TurnId,
        nodes: Vec<WorkGraphNodeSpec>,
        edges: Vec<WorkGraphEdgeSpec>,
    ) -> Result<Vec<NodeId>, RuntimeError> {
        let events = self
            .send_data(KernelInput::CreateWorkGraph {
                thread_id,
                turn_id,
                nodes,
                edges,
            })
            .await?;
        let ids: Vec<NodeId> = events
            .iter()
            .filter_map(|e| match &e.payload {
                EventPayload::WorkGraphNodeAdded { node_id, .. } => Some(*node_id),
                _ => None,
            })
            .collect();
        if !ids.is_empty() {
            self.watches
                .register_auto_meridian_run(self, turn_id, thread_id, ids.len(), now_ms());
        }
        Ok(ids)
    }

    pub async fn cancel_work_node(
        &self,
        thread_id: ThreadId,
        turn_id: TurnId,
        node_id: NodeId,
        reason: String,
    ) -> Result<(), RuntimeError> {
        let (tx, rx) = oneshot::channel();
        self.control_tx
            .send(ControlCommand::CancelWorkNode {
                thread_id,
                turn_id,
                node_id,
                reason,
                reply: tx,
            })
            .await
            .map_err(|_| RuntimeError::Closed)?;
        rx.await.map_err(|_| RuntimeError::Closed)?
    }

    pub async fn steer_work_node(
        &self,
        thread_id: ThreadId,
        turn_id: TurnId,
        node_id: NodeId,
        directive: String,
    ) -> Result<(), RuntimeError> {
        let (tx, rx) = oneshot::channel();
        self.control_tx
            .send(ControlCommand::SteerWorkNode {
                thread_id,
                turn_id,
                node_id,
                directive,
                reply: tx,
            })
            .await
            .map_err(|_| RuntimeError::Closed)?;
        rx.await.map_err(|_| RuntimeError::Closed)?
    }

    pub async fn promote_speculative_node(
        &self,
        thread_id: ThreadId,
        turn_id: TurnId,
        node_id: NodeId,
    ) -> Result<(), RuntimeError> {
        self.send_data(KernelInput::PromoteSpeculativeNode {
            thread_id,
            turn_id,
            node_id,
        })
        .await?;
        Ok(())
    }

    pub async fn record_security_violation(
        &self,
        thread_id: Option<ThreadId>,
        turn_id: Option<TurnId>,
        server: String,
        tool: String,
        rule: String,
        layer: SecurityLayer,
    ) -> Result<(), RuntimeError> {
        self.send_data(KernelInput::RecordSecurityViolation {
            thread_id,
            turn_id,
            server,
            tool,
            rule,
            layer,
        })
        .await?;
        Ok(())
    }

    pub async fn execute_read_only_tool(
        &self,
        thread_id: ThreadId,
        server: String,
        tool: String,
        args_json: String,
    ) -> Result<StandaloneToolOutcome, RuntimeError> {
        let (tx, rx) = oneshot::channel();
        self.data_tx
            .send(DataCommand::RunStandaloneTool {
                thread_id,
                server,
                tool,
                args_json,
                reply: tx,
            })
            .await
            .map_err(|_| RuntimeError::Closed)?;
        rx.await.map_err(|_| RuntimeError::Closed)?
    }

    pub async fn shutdown(&self) {
        self.root_cancel.cancel();
        let (tx, rx) = oneshot::channel();
        if self
            .control_tx
            .send(ControlCommand::Shutdown { reply: tx })
            .await
            .is_ok()
        {
            let _ = tokio::time::timeout(Duration::from_secs(6), rx).await;
        }
        let _ = self.storage.checkpoint_wal();
    }

    pub async fn step_data(&self, input: KernelInput) -> Result<Vec<EventEnvelope>, RuntimeError> {
        self.send_data(input).await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn publish_artifact(
        &self,
        thread_id: Option<ThreadId>,
        turn_id: Option<TurnId>,
        title: String,
        media_type: String,
        card_kind: Option<String>,
        cas_hash: CasHash,
        raw_bytes: u64,
        metadata_json: String,
    ) -> Result<meridian_types::ArtifactRecord, RuntimeError> {
        let events = self
            .send_data(KernelInput::PublishArtifact {
                thread_id,
                turn_id,
                title,
                media_type,
                card_kind,
                cas_hash,
                raw_bytes,
                metadata_json,
                content_bytes: None,
            })
            .await?;
        for ev in events {
            if let EventPayload::ArtifactPublished { artifact_id, .. } = ev.payload {
                if let Some(rec) = self.storage.get_artifact(artifact_id)? {
                    return Ok(rec);
                }
            }
        }
        Err(RuntimeError::Kernel(KernelError::InvalidInput(
            "artifact publish event missing".into(),
        )))
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn record_feedback(
        &self,
        thread_id: Option<ThreadId>,
        turn_id: Option<TurnId>,
        target_event_id: Option<meridian_types::EventId>,
        target_id: String,
        signal: meridian_types::FeedbackSignalKind,
        tag: Option<String>,
        note: Option<String>,
    ) -> Result<meridian_types::FeedbackRecord, RuntimeError> {
        let events = self
            .send_data(KernelInput::RecordFeedback {
                thread_id,
                turn_id,
                target_event_id,
                target_id,
                signal,
                tag,
                note,
            })
            .await?;
        for ev in events {
            if let EventPayload::FeedbackRecorded { feedback_id, .. } = ev.payload {
                if let Some(rec) = self
                    .storage
                    .list_feedback_signals(thread_id, 500)?
                    .into_iter()
                    .find(|f| f.feedback_id == feedback_id)
                {
                    return Ok(rec);
                }
            }
        }
        Err(RuntimeError::Kernel(KernelError::InvalidInput(
            "feedback event missing".into(),
        )))
    }

    async fn send_data(&self, input: KernelInput) -> Result<Vec<EventEnvelope>, RuntimeError> {
        let (tx, rx) = oneshot::channel();
        self.data_tx
            .send(DataCommand::Step {
                input,
                tool_error_kind: None,
                reply: Some(tx),
            })
            .await
            .map_err(|_| RuntimeError::Closed)?;
        rx.await.map_err(|_| RuntimeError::Closed)?
    }

    async fn send_control_step(
        &self,
        input: KernelInput,
    ) -> Result<Vec<EventEnvelope>, RuntimeError> {
        let (tx, rx) = oneshot::channel();
        self.control_tx
            .send(ControlCommand::ControlStep { input, reply: tx })
            .await
            .map_err(|_| RuntimeError::Closed)?;
        rx.await.map_err(|_| RuntimeError::Closed)?
    }
}

struct RuntimeActor {
    kernel_state: KernelState,
    storage: Storage,
    mcp: McpMuxClient,
    quartermaster: QuartermasterBridge,
    watches: WatchService,
    harness_router: HarnessRouter,
    notifier: NotificationRouter,
    atlas: AtlasServices,
    runtime_self: RuntimeHandle,
    scrubber: Arc<SecretScrubber>,
    config: Arc<MeridianConfig>,
    scratch_dir: PathBuf,
    boot_epoch: String,
    control_rx: mpsc::Receiver<ControlCommand>,
    data_rx: mpsc::Receiver<DataCommand>,
    data_tx: mpsc::Sender<DataCommand>,
    stream_tx: broadcast::Sender<StreamFrame>,
    root_cancel: CancellationToken,
    scopes: HashMap<TurnId, TurnScope>,
    turn_attachments: HashMap<TurnId, Vec<HarnessAttachment>>,
    pending_standalone_tools:
        HashMap<CallId, oneshot::Sender<Result<StandaloneToolOutcome, RuntimeError>>>,
    auto_title_attempted: HashSet<ThreadId>,
    background_worker_turns: HashMap<TurnId, BackgroundWorkerTurnMeta>,
    draining_threads: Arc<StdMutex<HashSet<ThreadId>>>,
    boot_effects: Vec<Effect>,
}

const WHEEL_TICK_INTERVAL: Duration = Duration::from_millis(100);
const MAINTENANCE_TICK_INTERVAL: Duration = Duration::from_secs(1);

impl RuntimeActor {
    async fn run(mut self) {
        // Dispatch any CrashRecover effects (e.g. pending Approved / due RetryBackoff / Uncertain outbox intents)
        let initial_effects = std::mem::take(&mut self.boot_effects);
        for eff in initial_effects {
            self.dispatch_effect(eff, false).await;
        }
        // Drain any leftover queued messages on threads that are currently idle after boot.
        let idle_threads: Vec<ThreadId> = self
            .kernel_state
            .threads
            .values()
            .filter(|t| !t.archived && t.active_turn_id.is_none())
            .map(|t| t.thread_id)
            .collect();
        for tid in idle_threads {
            if self
                .storage
                .peek_next_queued_message(tid)
                .ok()
                .flatten()
                .is_some()
            {
                self.spawn_drain_thread_queue(tid);
            }
        }

        let mut wheel_tick = tokio::time::interval_at(
            tokio::time::Instant::now() + WHEEL_TICK_INTERVAL,
            WHEEL_TICK_INTERVAL,
        );
        wheel_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

        let mut maintenance_tick = tokio::time::interval_at(
            tokio::time::Instant::now() + MAINTENANCE_TICK_INTERVAL,
            MAINTENANCE_TICK_INTERVAL,
        );
        maintenance_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

        loop {
            // Dual-Lane Mailbox: `biased;` guarantees control signals ALWAYS preempt periodic
            // maintenance ticks and data streams.
            tokio::select! {
                biased;
                ctrl = self.control_rx.recv() => {
                    let Some(ctrl) = ctrl else {
                        self.root_cancel.cancel();
                        let scopes: Vec<_> = self.scopes.drain().collect();
                        for (_, scope) in scopes {
                            scope.cancel_and_reap().await;
                        }
                        break;
                    };
                    match ctrl {
                        ControlCommand::CancelTurn { thread_id, reason, reply } => {
                            let res = self.handle_cancel(thread_id, reason).await;
                            let _ = reply.send(res);
                        }
                        ControlCommand::CancelTurnById { thread_id, turn_id, reason, reply } => {
                            let res = self.handle_cancel_by_id(thread_id, turn_id, reason).await;
                            let _ = reply.send(res);
                        }
                        ControlCommand::SteerTurn { thread_id, directive, preemptive, reply } => {
                            let res = self.handle_steer(thread_id, directive, preemptive).await;
                            let _ = reply.send(res);
                        }
                        ControlCommand::CancelWorkNode { thread_id, turn_id, node_id, reason, reply } => {
                            let res = self.apply_step(
                                KernelInput::CancelWorkGraphNode { thread_id, turn_id, node_id, reason },
                                None,
                            ).await.map(|_| ());
                            let _ = reply.send(res);
                        }
                        ControlCommand::SteerWorkNode { thread_id, turn_id, node_id, directive, reply } => {
                            let res = self.apply_step(
                                KernelInput::SteerWorkGraphNode { thread_id, turn_id, node_id, directive },
                                None,
                            ).await.map(|_| ());
                            let _ = reply.send(res);
                        }
                        ControlCommand::ControlStep { input, reply } => {
                            let res = self.apply_step(input, None).await;
                            let _ = reply.send(res);
                        }
                        ControlCommand::Shutdown { reply } => {
                            info!("control lane received shutdown; cancelling all active scopes");
                            self.root_cancel.cancel();
                            let scopes: Vec<_> = self.scopes.drain().collect();
                            for (_, scope) in scopes {
                                scope.cancel_and_reap().await;
                            }
                            let _ = reply.send(());
                            break;
                        }
                    }
                }
                _ = wheel_tick.tick() => {
                    self.handle_wheel_tick();
                }
                _ = maintenance_tick.tick() => {
                    self.handle_periodic_tick().await;
                }
                Some(data) = self.data_rx.recv() => {
                    match data {
                        DataCommand::Step { input, tool_error_kind, reply } => {
                            let res = self.apply_step(input, tool_error_kind).await;
                            if let Some(tx) = reply {
                                let _ = tx.send(res);
                            } else if let Err(err) = res {
                                warn!(%err, "background kernel step error");
                            }
                        }
                        DataCommand::StepWithMedia { input, media, reply } => {
                            let res = self.apply_step_with_media(input, None, media).await;
                            let _ = reply.send(res);
                        }
                        DataCommand::RunStandaloneTool { thread_id, server, tool, args_json, reply } => {
                            self.handle_standalone_tool(thread_id, server, tool, args_json, reply).await;
                        }
                        DataCommand::SnapshotWork { reply } => {
                            let snap = WorkSnapshot {
                                nodes: self.kernel_state.task_nodes.values().cloned().collect(),
                                edges: self.kernel_state.task_edges.values().cloned().collect(),
                                critic_verdicts: self.kernel_state.critic_verdicts.clone(),
                            };
                            let _ = reply.send(snap);
                        }
                        DataCommand::CreateBackgroundWorkerGraph {
                            thread_id,
                            turn_id,
                            nodes,
                            edges,
                            delivered_skills,
                            reply,
                        } => {
                            let res = self
                                .handle_create_background_worker_graph(
                                    thread_id,
                                    turn_id,
                                    nodes,
                                    edges,
                                    delivered_skills,
                                )
                                .await;
                            let _ = reply.send(res);
                        }
                        DataCommand::DrainThreadQueue { thread_id } => {
                            self.spawn_drain_thread_queue(thread_id);
                        }
                        #[cfg(test)]
                        DataCommand::SnapshotKernelState { reply } => {
                            let _ = reply.send(self.kernel_state.clone());
                        }
                    }
                }
            }
        }
    }

    fn handle_wheel_tick(&self) {
        let now = now_ms();
        let due_jobs = self.atlas.poll_due_wheel_jobs(now);
        for job in due_jobs {
            let atlas = self.atlas.clone();
            let watches = self.watches.clone();
            let rt = self.runtime_self.clone();
            tokio::spawn(async move {
                match job {
                    WheelJob::Cadence { cadence_id } => {
                        if let Err(e) = atlas.execute_cadence(&rt, cadence_id, false, now).await {
                            warn!(%cadence_id, error = %e, "scheduled cadence execution failed");
                        }
                    }
                    WheelJob::Sentinel { sentinel_id } => {
                        if let Err(e) = atlas
                            .execute_sentinel(&rt, sentinel_id, false, None, now)
                            .await
                        {
                            warn!(%sentinel_id, error = %e, "scheduled sentinel poll failed");
                        }
                    }
                    WheelJob::Watch { watch_id } => {
                        if let Err(e) = watches.poll_watch_once(&rt, watch_id, now).await {
                            warn!(%watch_id, error = %e, "scheduled watch poll failed");
                        }
                    }
                    WheelJob::WatchCatchup => {
                        if let Err(e) = watches.run_catchup_scan_once(&rt, now).await {
                            warn!(error = %e, "scheduled watch catchup scan failed");
                        }
                    }
                }
            });
        }
    }

    async fn handle_periodic_tick(&mut self) {
        let now = now_ms();

        // Flush any unacknowledged desktop P1 notifications whose 90s escalation elapsed
        let notifier = self.notifier.clone();
        let storage_esc = self.storage.clone();
        tokio::spawn(async move {
            let subs: Vec<PushSubscriptionTarget> = storage_esc
                .list_push_subscriptions()
                .unwrap_or_default()
                .into_iter()
                .map(|s| PushSubscriptionTarget {
                    sub_id: s.sub_id,
                    endpoint: s.endpoint,
                    p256dh_b64: s.p256dh_b64,
                    auth_b64: s.auth_b64,
                })
                .collect();
            let _ = notifier.flush_due_escalations(&subs, now).await;
        });

        let has_expired_approvals =
            self.kernel_state.outbox_intents.values().any(|i| {
                i.approval_state == ApprovalState::PendingReview && now >= i.expires_at_ms
            });
        if has_expired_approvals {
            if let Err(err) = self.apply_step(KernelInput::ExpireApprovals, None).await {
                warn!(%err, "periodic ExpireApprovals step failed");
            }
        }

        let due_retries: Vec<OutboxIntentId> = self
            .kernel_state
            .outbox_intents
            .values()
            .filter(|i| {
                i.outbox_state == OutboxState::RetryBackoff
                    && i.approval_state == ApprovalState::Approved
                    && (i.attempts >= MAX_OUTBOX_ATTEMPTS
                        || i.retry_after_ms.map(|after| now >= after).unwrap_or(true))
            })
            .map(|i| i.intent_id)
            .collect();

        if !due_retries.is_empty() {
            let lease_owner = format!("meridiand-{}", self.boot_epoch);
            for intent_id in due_retries {
                if let Err(err) = self
                    .apply_step(
                        KernelInput::ClaimOutboxLease {
                            intent_id,
                            lease_owner: lease_owner.clone(),
                            lease_ttl_ms: DEFAULT_OUTBOX_LEASE_TTL_MS,
                        },
                        None,
                    )
                    .await
                {
                    warn!(%err, %intent_id, "periodic RetryBackoff lease claim failed");
                }
            }
        }
    }

    async fn handle_cancel(
        &mut self,
        thread_id: ThreadId,
        reason: String,
    ) -> Result<(), RuntimeError> {
        let Some(turn_id) = self
            .kernel_state
            .threads
            .get(&thread_id)
            .and_then(|t| t.active_turn_id)
        else {
            return Ok(());
        };
        self.apply_step(
            KernelInput::CancelTurn {
                thread_id,
                turn_id,
                reason,
            },
            None,
        )
        .await?;
        Ok(())
    }

    async fn handle_cancel_by_id(
        &mut self,
        thread_id: ThreadId,
        turn_id: TurnId,
        reason: String,
    ) -> Result<(), RuntimeError> {
        let Some(turn) = self.kernel_state.turns.get(&turn_id) else {
            return Err(RuntimeError::Kernel(KernelError::TurnNotFound(turn_id)));
        };
        if turn.thread_id != thread_id {
            return Err(RuntimeError::Kernel(KernelError::TurnNotFound(turn_id)));
        }
        if turn.state.is_terminal() {
            return Ok(());
        }
        self.apply_step(
            KernelInput::CancelTurn {
                thread_id,
                turn_id,
                reason,
            },
            None,
        )
        .await?;
        Ok(())
    }

    async fn handle_create_background_worker_graph(
        &mut self,
        thread_id: ThreadId,
        turn_id: TurnId,
        mut nodes: Vec<WorkGraphNodeSpec>,
        edges: Vec<WorkGraphEdgeSpec>,
        delivered_skills: Vec<(String, String)>,
    ) -> Result<Vec<NodeId>, RuntimeError> {
        // Ensure each node's token/cost lease fits within the turn's remaining headroom so
        // `carve_lease` succeeds even when handed off from a chat turn, while preserving the
        // node's full worker wall-clock timeout!
        if let Some(turn) = self.kernel_state.turns.get(&turn_id) {
            let rem_in = turn.budget.max_input_tokens.saturating_sub(
                turn.usage
                    .input_tokens
                    .saturating_add(turn.usage.reserved_input_tokens),
            );
            let rem_out = turn.budget.max_output_tokens.saturating_sub(
                turn.usage
                    .output_tokens
                    .saturating_add(turn.usage.reserved_output_tokens),
            );
            let rem_cost = turn.budget.max_cost_microdollars.saturating_sub(
                turn.usage
                    .cost_microdollars
                    .saturating_add(turn.usage.reserved_cost_microdollars),
            );
            let rem_tools = turn.budget.max_tool_calls.saturating_sub(
                turn.usage
                    .tool_calls
                    .saturating_add(turn.usage.reserved_tool_calls),
            );
            for node in &mut nodes {
                node.budget_lease.max_input_tokens = node.budget_lease.max_input_tokens.min(rem_in);
                node.budget_lease.max_output_tokens =
                    node.budget_lease.max_output_tokens.min(rem_out);
                node.budget_lease.max_cost_microdollars =
                    node.budget_lease.max_cost_microdollars.min(rem_cost);
                node.budget_lease.max_tool_calls = node.budget_lease.max_tool_calls.min(rem_tools);
            }
        }

        let now = now_ms();
        let outcome = step_and_commit(
            &mut self.kernel_state,
            &self.storage,
            KernelInput::CreateWorkGraph {
                thread_id,
                turn_id,
                nodes,
                edges,
            },
            now,
        )?;
        let ids: Vec<NodeId> = outcome
            .events
            .iter()
            .filter_map(|e| match &e.payload {
                EventPayload::WorkGraphNodeAdded { node_id, .. } => Some(*node_id),
                _ => None,
            })
            .collect();
        // Register ownership BEFORE dispatching `SpawnWorkerNode` so even an instantaneous mock
        // worker completion always finds this turn in `background_worker_turns`.
        if let Some(&first_node_id) = ids.first() {
            self.background_worker_turns.insert(
                turn_id,
                BackgroundWorkerTurnMeta {
                    thread_id,
                    node_id: first_node_id,
                    delivered_skills,
                },
            );
        }
        self.broadcast_events(&outcome.events);
        for eff in outcome.effects {
            self.dispatch_effect(eff, false).await;
        }
        if !ids.is_empty() {
            self.watches.register_auto_meridian_run(
                &self.runtime_self,
                turn_id,
                thread_id,
                ids.len(),
                now,
            );
        }
        Ok(ids)
    }

    fn spawn_drain_thread_queue(&self, thread_id: ThreadId) {
        let Some(thread) = self.kernel_state.threads.get(&thread_id) else {
            return;
        };
        if thread.archived || thread.active_turn_id.is_some() {
            return;
        }
        {
            let mut guard = self.draining_threads.lock().expect("draining lock");
            if !guard.insert(thread_id) {
                return;
            }
        }
        let draining = self.draining_threads.clone();
        let storage = self.storage.clone();
        let runtime = self.runtime_self.clone();
        let stream_tx = self.stream_tx.clone();
        let data_tx = self.data_tx.clone();

        tokio::spawn(async move {
            struct DrainGuard {
                set: Arc<StdMutex<HashSet<ThreadId>>>,
                thread_id: ThreadId,
            }
            impl Drop for DrainGuard {
                fn drop(&mut self) {
                    if let Ok(mut g) = self.set.lock() {
                        g.remove(&self.thread_id);
                    }
                }
            }
            let _guard = DrainGuard {
                set: draining,
                thread_id,
            };

            let Ok(Some(next)) = storage.peek_next_queued_message(thread_id) else {
                return;
            };
            match runtime
                .submit_user_message_with_media(
                    thread_id,
                    next.text.clone(),
                    next.media_ids.clone(),
                    next.harness_override,
                    next.device_id.clone(),
                )
                .await
            {
                Ok(turn_id) => {
                    let _ =
                        storage.mark_queued_message_dispatched(&next.queue_id, turn_id, now_ms());
                    let remaining = storage.list_queued_messages(thread_id).unwrap_or_default();
                    let mut frame = StreamFrame::empty("queue_dispatched");
                    frame.thread_id = Some(thread_id);
                    frame.turn_id = Some(turn_id);
                    frame.queue_id = Some(next.queue_id);
                    frame.queued_messages = serde_json::to_value(&remaining).ok();
                    let _ = stream_tx.send(frame);
                }
                Err(RuntimeError::Kernel(KernelError::ThreadBusy { .. })) => {
                    // Another turn grabbed the thread first; remain queued until it finishes.
                }
                Err(err) => {
                    warn!(
                        %thread_id,
                        queue_id = %next.queue_id,
                        %err,
                        "dropping queued message that failed validation on dispatch"
                    );
                    let _ = storage.cancel_queued_message(thread_id, &next.queue_id, now_ms());
                    runtime.broadcast_queue_updated(thread_id);
                    let _ = data_tx
                        .send(DataCommand::DrainThreadQueue { thread_id })
                        .await;
                }
            }
        });
    }

    fn spawn_finalize_background_worker_turn(
        &self,
        turn_id: TurnId,
        meta: BackgroundWorkerTurnMeta,
    ) {
        let Some(node) = self.kernel_state.task_nodes.get(&meta.node_id).cloned() else {
            return;
        };
        let storage = self.storage.clone();
        let data_tx = self.data_tx.clone();
        let runtime = self.runtime_self.clone();
        let scrubber = self.scrubber.clone();
        let thread_id = meta.thread_id;

        tokio::spawn(async move {
            let harness_kind = match node.node_kind {
                NodeKind::Subagent { harness, .. } => harness,
                _ => HarnessKind::Mock,
            };
            let succeeded = node.outcome_state == Some(WorkerState::Succeeded);
            if succeeded {
                // Emit skill_loaded for skills actually delivered to the background worker.
                for (sid, reason) in &meta.delivered_skills {
                    let (tx, rx) = oneshot::channel();
                    let _ = data_tx
                        .send(DataCommand::Step {
                            input: KernelInput::LoadThreadSkill {
                                thread_id,
                                turn_id: Some(turn_id),
                                skill_id: sid.clone(),
                                reason: Some(reason.clone()),
                            },
                            tool_error_kind: None,
                            reply: Some(tx),
                        })
                        .await;
                    let _ = rx.await;
                }

                let full_text = node
                    .output_cas_hash
                    .and_then(|h| storage.get_cas_blob(&h).ok())
                    .and_then(|(bytes, _)| String::from_utf8(bytes).ok())
                    .or_else(|| node.output_preview.clone())
                    .unwrap_or_else(|| "Background worker completed.".to_string());
                let clean = scrubber.scrub(&full_text);
                let resp_hash = storage
                    .put_cas_blob("text/markdown; charset=utf-8", clean.as_bytes(), now_ms())
                    .map(|m| m.hash)
                    .unwrap_or_else(|_| CasHash::from_bytes(clean.as_bytes()));
                let _ = data_tx
                    .send(DataCommand::Step {
                        input: KernelInput::LlmStepFinished {
                            thread_id,
                            turn_id,
                            harness: harness_kind,
                            model: format!("background-worker:{}", harness_kind.as_str()),
                            response_text: clean,
                            response_cas_hash: resp_hash,
                            input_tokens: 0,
                            cached_input_tokens: 0,
                            output_tokens: 0,
                            cost_microdollars: 0,
                            needs_continuation: false,
                        },
                        tool_error_kind: None,
                        reply: None,
                    })
                    .await;
                runtime
                    .emit_notification(
                        NotificationUrgency::P2Digest,
                        "meridian-background",
                        "Background turn finished",
                        "Your background worker finished and posted the result to the thread.",
                        Some(format!("/threads/{thread_id}")),
                        &format!("bg_done:{turn_id}"),
                        false,
                        now_ms(),
                    )
                    .await;
            } else {
                let err_msg = scrubber.scrub(
                    node.error_text
                        .as_deref()
                        .unwrap_or("background worker failed without an error message"),
                );
                let _ = data_tx
                    .send(DataCommand::Step {
                        input: KernelInput::LlmStepFailed {
                            thread_id,
                            turn_id,
                            error: err_msg.clone(),
                        },
                        tool_error_kind: None,
                        reply: None,
                    })
                    .await;
                let _ = data_tx
                    .send(DataCommand::Step {
                        input: KernelInput::RecordTurnSystemNotice {
                            thread_id,
                            turn_id,
                            text: format!("Background worker failed: {err_msg}"),
                            notice_kind: "background_failed".to_string(),
                        },
                        tool_error_kind: None,
                        reply: None,
                    })
                    .await;
                runtime
                    .emit_notification(
                        NotificationUrgency::P1Action,
                        "meridian-background",
                        "Background turn failed",
                        &err_msg,
                        Some(format!("/threads/{thread_id}")),
                        &format!("bg_failed:{turn_id}"),
                        false,
                        now_ms(),
                    )
                    .await;
            }
        });
    }

    async fn handle_steer(
        &mut self,
        thread_id: ThreadId,
        directive: String,
        preemptive: bool,
    ) -> Result<(), RuntimeError> {
        let Some(turn_id) = self
            .kernel_state
            .threads
            .get(&thread_id)
            .and_then(|t| t.active_turn_id)
        else {
            return Err(RuntimeError::Kernel(KernelError::InvalidInput(
                "no active turn to steer".into(),
            )));
        };
        self.apply_step(
            KernelInput::SteerTurn {
                thread_id,
                turn_id,
                directive,
                preemptive,
            },
            None,
        )
        .await?;
        Ok(())
    }

    async fn handle_standalone_tool(
        &mut self,
        thread_id: ThreadId,
        server: String,
        tool: String,
        args_json: String,
        reply: oneshot::Sender<Result<StandaloneToolOutcome, RuntimeError>>,
    ) {
        let mut created_ephemeral_turn: Option<TurnId> = None;
        let turn_id = match self
            .kernel_state
            .threads
            .get(&thread_id)
            .and_then(|t| t.active_turn_id)
        {
            Some(tid) => tid,
            None => {
                let now = now_ms();
                let res = step_and_commit(
                    &mut self.kernel_state,
                    &self.storage,
                    KernelInput::SubmitUserMessage {
                        thread_id,
                        text: format!("/mcp {server} {tool} {args_json}"),
                        attachment_hashes: Vec::new(),
                        budget: BudgetEnvelope::default(),
                        device_id: "mcp-direct".to_string(),
                        harness_override: None,
                        context: TurnContextBundle::default(),
                    },
                    now,
                );
                match res {
                    Ok(outcome) => {
                        self.broadcast_events(&outcome.events);
                        let Some(tid) = self
                            .kernel_state
                            .threads
                            .get(&thread_id)
                            .and_then(|t| t.active_turn_id)
                        else {
                            let _ = reply.send(Err(RuntimeError::Closed));
                            return;
                        };
                        created_ephemeral_turn = Some(tid);
                        tid
                    }
                    Err(e) => {
                        let _ = reply.send(Err(e));
                        return;
                    }
                }
            }
        };

        let cap = classify_tool_capability(&server, &tool);
        let outcome = match step_and_commit(
            &mut self.kernel_state,
            &self.storage,
            KernelInput::RequestToolCall {
                thread_id,
                turn_id,
                server: server.clone(),
                tool: tool.clone(),
                cap,
                args_json: args_json.clone(),
            },
            now_ms(),
        ) {
            Ok(o) => o,
            Err(e) => {
                let _ = reply.send(Err(e));
                return;
            }
        };
        self.broadcast_events(&outcome.events);

        let mut dispatched_call: Option<CallId> = None;
        let mut staged_intent: Option<OutboxIntentId> = None;
        let mut denial_reason: Option<String> = None;
        let mut call_id_opt: Option<CallId> = None;
        for ev in &outcome.events {
            match &ev.payload {
                EventPayload::ToolCallTransition {
                    call_id, to, error, ..
                } => {
                    call_id_opt = Some(*call_id);
                    if *to == meridian_types::ToolState::Dispatched {
                        dispatched_call = Some(*call_id);
                    } else if *to == meridian_types::ToolState::Denied {
                        denial_reason = error.clone();
                    }
                }
                EventPayload::OutboxIntentStaged { intent_id, .. } => {
                    staged_intent = Some(*intent_id);
                }
                _ => {}
            }
        }

        if let Some(call_id) = dispatched_call {
            self.pending_standalone_tools.insert(call_id, reply);
            for eff in outcome.effects {
                self.dispatch_effect(eff, created_ephemeral_turn.is_some())
                    .await;
            }
        } else if let Some(intent_id) = staged_intent {
            // Sprint 2 Draft-Before-Send: dispatch Notify / Standing-Lease Outbox effects,
            // return staged_for_approval stub cleanly!
            for eff in outcome.effects {
                self.dispatch_effect(eff, false).await;
            }
            let intent = self.kernel_state.outbox_intents.get(&intent_id).cloned();
            let (hash_hex, rev, high_risk) = match intent {
                Some(ref i) => (
                    Some(i.payload_blake3.to_hex()),
                    Some(i.revision),
                    Some(i.high_risk),
                ),
                None => (None, None, None),
            };
            let summary = format!(
                "Draft staged for approval (`{server}.{tool}`, intent `{intent_id}`). Review in Inbox."
            );
            let _ = reply.send(Ok(StandaloneToolOutcome {
                ok: true,
                call_id: call_id_opt,
                staged_for_approval: Some(true),
                intent_id: Some(intent_id),
                payload_blake3: hash_hex,
                revision: rev,
                high_risk,
                output: Some(summary),
                error: None,
                error_kind: None,
            }));
        } else {
            if let Some(etid) = created_ephemeral_turn {
                let msg = denial_reason
                    .clone()
                    .unwrap_or_else(|| "Tool blocked by Meridian policy.".into());
                let resp_hash = CasHash::from_bytes(msg.as_bytes());
                let _ = self
                    .apply_step(
                        KernelInput::LlmStepFinished {
                            thread_id,
                            turn_id: etid,
                            harness: HarnessKind::Mock,
                            model: "meridian-policy".into(),
                            response_text: format!("**Policy Blocked:** `{msg}`"),
                            response_cas_hash: resp_hash,
                            input_tokens: 0,
                            cached_input_tokens: 0,
                            output_tokens: 0,
                            cost_microdollars: 0,
                            needs_continuation: false,
                        },
                        None,
                    )
                    .await;
            }
            let _ = reply.send(Ok(StandaloneToolOutcome {
                ok: false,
                call_id: call_id_opt,
                staged_for_approval: None,
                intent_id: None,
                payload_blake3: None,
                revision: None,
                high_risk: None,
                output: None,
                error: denial_reason,
                error_kind: Some(StandaloneToolErrorKind::PolicyDenied),
            }));
        }
    }

    async fn apply_step(
        &mut self,
        input: KernelInput,
        tool_error_kind: Option<StandaloneToolErrorKind>,
    ) -> Result<Vec<EventEnvelope>, RuntimeError> {
        self.apply_step_with_media(input, tool_error_kind, Vec::new())
            .await
    }

    async fn apply_step_with_media(
        &mut self,
        input: KernelInput,
        tool_error_kind: Option<StandaloneToolErrorKind>,
        pending_media: Vec<(MediaId, HarnessAttachment)>,
    ) -> Result<Vec<EventEnvelope>, RuntimeError> {
        let now = now_ms();
        let outcome = step_and_commit(&mut self.kernel_state, &self.storage, input, now)?;

        // Link validated media attachments to the newly created user message BEFORE broadcasting
        // SSE frames or dispatching `Effect::RunHarnessStep`, preventing any race condition.
        if !pending_media.is_empty() {
            for ev in &outcome.events {
                if let EventPayload::UserMessageReceived {
                    turn_id,
                    message_id,
                    ..
                } = &ev.payload
                {
                    if let Some(thread_id) = ev.thread_id {
                        let ids: Vec<MediaId> = pending_media.iter().map(|(id, _)| *id).collect();
                        let _ =
                            self.storage
                                .attach_media_to_message(thread_id, *message_id, &ids, now);
                        let harness_atts: Vec<HarnessAttachment> = pending_media
                            .iter()
                            .filter(|(_, att)| att.is_image())
                            .map(|(_, att)| att.clone())
                            .collect();
                        if !harness_atts.is_empty() {
                            self.turn_attachments.insert(*turn_id, harness_atts);
                        }
                    }
                    break;
                }
            }
        }

        self.broadcast_events(&outcome.events);

        for ev in &outcome.events {
            if let EventPayload::ToolCallTransition {
                call_id,
                to,
                output_preview,
                error,
                ..
            } = &ev.payload
            {
                if to.is_terminal() {
                    if let Some(tx) = self.pending_standalone_tools.remove(call_id) {
                        let ok = *to == meridian_types::ToolState::Succeeded;
                        let error_kind = if ok {
                            None
                        } else {
                            Some(tool_error_kind.unwrap_or(match *to {
                                meridian_types::ToolState::Denied => {
                                    StandaloneToolErrorKind::PolicyDenied
                                }
                                meridian_types::ToolState::Cancelled => {
                                    StandaloneToolErrorKind::Cancelled
                                }
                                _ => StandaloneToolErrorKind::UpstreamError,
                            }))
                        };
                        let _ = tx.send(Ok(StandaloneToolOutcome {
                            ok,
                            call_id: Some(*call_id),
                            staged_for_approval: None,
                            intent_id: None,
                            payload_blake3: None,
                            revision: None,
                            high_risk: None,
                            output: output_preview.clone(),
                            error: error.clone(),
                            error_kind,
                        }));
                    }
                }
            }
            if let EventPayload::TurnStateChanged {
                turn_id,
                from,
                to,
                reason,
            } = &ev.payload
            {
                if *from == TurnState::WaitingWorkers
                    && *to == TurnState::Running
                    && reason.as_deref() == Some("all_required_nodes_terminal")
                    && let Some(meta) = self.background_worker_turns.remove(turn_id)
                {
                    self.spawn_finalize_background_worker_turn(*turn_id, meta);
                }
                if to.is_terminal() {
                    self.background_worker_turns.remove(turn_id);
                    if let Some(scope) = self.scopes.remove(turn_id) {
                        tokio::spawn(scope.cancel_and_reap());
                    }
                    if let Some(thread_id) = ev.thread_id {
                        if *to == TurnState::Completed {
                            self.maybe_spawn_auto_title(thread_id, *turn_id);
                        }
                        self.spawn_drain_thread_queue(thread_id);
                    }
                }
            }
        }

        for eff in outcome.effects {
            self.dispatch_effect(eff, false).await;
        }
        Ok(outcome.events)
    }

    fn maybe_spawn_auto_title(&mut self, thread_id: ThreadId, turn_id: TurnId) {
        if !self.config.proactive.auto_title_enabled {
            return;
        }
        let Some(thread) = self.kernel_state.threads.get(&thread_id) else {
            return;
        };
        if thread.archived || !thread.title_source.allows_auto_title() {
            return;
        }
        if thread.harness_kind == HarnessKind::Mock
            && self.harness_router.helium_uses_default_live_binary()
        {
            return;
        }
        // Trigger strictly after the first completed user turn on this thread.
        let completed_turns = self
            .kernel_state
            .turns
            .values()
            .filter(|t| t.thread_id == thread_id && t.state == TurnState::Completed)
            .count();
        if completed_turns != 1 {
            return;
        }
        if !self.auto_title_attempted.insert(thread_id) {
            return;
        }

        let msgs = self.kernel_state.messages.get(&thread_id);
        let first_user_text = msgs
            .and_then(|list| list.iter().find(|m| m.role == "user"))
            .map(|m| m.content_text.clone())
            .unwrap_or_default();
        let first_assistant_text = msgs
            .and_then(|list| {
                list.iter()
                    .find(|m| m.role == "assistant" && m.turn_id == turn_id)
                    .or_else(|| list.iter().find(|m| m.role == "assistant"))
            })
            .map(|m| m.content_text.clone());

        if first_user_text.trim().is_empty()
            && first_assistant_text
                .as_deref()
                .map(str::trim)
                .unwrap_or("")
                .is_empty()
        {
            return;
        }

        let expected_title = thread.title.clone();
        let runtime = self.runtime_self.clone();
        let data_tx = self.data_tx.clone();
        let cancel = self.root_cancel.child_token();
        let timeout = Duration::from_secs(self.config.proactive.auto_title_timeout_secs);

        // Non-blocking detached task outside TurnScope: never delays or fails the user's turn.
        tokio::spawn(async move {
            let prompt = build_auto_title_prompt(&first_user_text, first_assistant_text.as_deref());
            match runtime
                .invoke_helium_step(
                    thread_id,
                    turn_id,
                    AUTO_TITLE_SYSTEM_PROMPT,
                    prompt,
                    first_user_text,
                    timeout,
                    cancel,
                    None,
                )
                .await
            {
                Ok(raw_text) => {
                    if let Some(clean_title) = sanitize_auto_thread_title(&raw_text) {
                        let _ = data_tx
                            .send(DataCommand::Step {
                                input: KernelInput::ApplyAutoThreadTitle {
                                    thread_id,
                                    title: clean_title,
                                    expected_title,
                                },
                                tool_error_kind: None,
                                reply: None,
                            })
                            .await;
                    } else {
                        debug!(
                            %thread_id,
                            "helium auto-title output failed 3-7 word sanitization; keeping fallback title"
                        );
                    }
                }
                Err(err) => {
                    debug!(
                        %thread_id,
                        error = %err,
                        "helium auto-title failed or timed out; keeping fallback title"
                    );
                }
            }
        });
    }

    async fn dispatch_effect(&mut self, effect: Effect, finish_turn_on_tool_done: bool) {
        match effect {
            Effect::PersistCasBlob { .. } => {
                // Already persisted atomically inside `step_and_commit` before SQLite event commit
            }

            Effect::CancelScope { turn_id, .. } => {
                if let Some(scope) = self.scopes.remove(&turn_id) {
                    scope.cancel_and_reap().await;
                }
            }

            Effect::DispatchOutbox { intent_id } => {
                let data_tx = self.data_tx.clone();
                let lease_owner = format!("meridiand-{}", self.boot_epoch);
                tokio::spawn(async move {
                    let _ = data_tx
                        .send(DataCommand::Step {
                            input: KernelInput::ClaimOutboxLease {
                                intent_id,
                                lease_owner,
                                lease_ttl_ms: DEFAULT_OUTBOX_LEASE_TTL_MS,
                            },
                            tool_error_kind: None,
                            reply: None,
                        })
                        .await;
                });
            }

            Effect::ExecuteOutboxIntent {
                intent_id,
                idempotency_key_hex,
                server,
                tool,
                payload_json,
                payload_blake3,
                lease_owner,
            } => {
                let mcp = self.mcp.clone();
                let quartermaster = self.quartermaster.clone();
                let watches = self.watches.clone();
                let runtime_self = self.runtime_self.clone();
                let data_tx = self.data_tx.clone();
                let storage = self.storage.clone();
                tokio::spawn(async move {
                    let _ = data_tx
                        .send(DataCommand::Step {
                            input: KernelInput::OutboxDispatchStarted {
                                intent_id,
                                lease_owner: lease_owner.clone(),
                            },
                            tool_error_kind: None,
                            reply: None,
                        })
                        .await;

                    // Controlled Quartermaster dispatch execution (executes exact hash-bound argv)
                    if server.eq_ignore_ascii_case("quartermaster")
                        && tool.eq_ignore_ascii_case("dispatch")
                    {
                        match quartermaster
                            .execute_approved_dispatch(&payload_json, payload_blake3)
                            .await
                        {
                            Ok(res) => {
                                let cas_hash = storage
                                    .put_cas_blob(
                                        "application/json",
                                        res.raw_output.as_bytes(),
                                        now_ms(),
                                    )
                                    .ok()
                                    .map(|m| m.hash);
                                let preview: String = res.summary.chars().take(4000).collect();
                                let remote_ref = format!("quartermaster:dispatch:{intent_id}");
                                let (confirm_tx, confirm_rx) = oneshot::channel();
                                let _ = data_tx
                                    .send(DataCommand::Step {
                                        input: KernelInput::OutboxConfirmed {
                                            intent_id,
                                            remote_ref: Some(remote_ref),
                                            output_preview: Some(preview),
                                            output_cas_hash: cas_hash,
                                        },
                                        tool_error_kind: None,
                                        reply: Some(confirm_tx),
                                    })
                                    .await;
                                // Auto-register watch ONLY after approved dispatch executed & confirmed!
                                if matches!(confirm_rx.await, Ok(Ok(_)))
                                    && let Ok(staged) =
                                        StagedQuartermasterDispatch::parse_and_verify(&payload_json)
                                {
                                    let intent_thread_id = storage
                                        .get_outbox_intent(intent_id)
                                        .ok()
                                        .flatten()
                                        .and_then(|i| i.thread_id);
                                    watches.register_auto_quartermaster_dispatch(
                                        &runtime_self,
                                        &staged.id,
                                        intent_thread_id,
                                        res.data.as_ref(),
                                        now_ms(),
                                    );
                                }
                            }
                            Err(err) => {
                                let _ = data_tx
                                    .send(DataCommand::Step {
                                        input: KernelInput::OutboxUncertain {
                                            intent_id,
                                            reason: err.to_string(),
                                        },
                                        tool_error_kind: None,
                                        reply: None,
                                    })
                                    .await;
                            }
                        }
                        return;
                    }

                    let dispatch = ApprovedOutboxDispatch {
                        idempotency_key_hex,
                        server: server.clone(),
                        tool: tool.clone(),
                        payload_json,
                        expected_payload_blake3: payload_blake3,
                        lease_owner,
                    };
                    match mcp.call_approved_w2_tool(&dispatch).await {
                        Ok(res) if !res.is_error => {
                            let cas_hash = storage
                                .put_cas_blob(
                                    "text/plain; charset=utf-8",
                                    res.content_text.as_bytes(),
                                    now_ms(),
                                )
                                .ok()
                                .map(|m| m.hash);
                            let preview: String = res.content_text.chars().take(4000).collect();
                            let _ = data_tx
                                .send(DataCommand::Step {
                                    input: KernelInput::OutboxConfirmed {
                                        intent_id,
                                        remote_ref: Some(preview.chars().take(120).collect()),
                                        output_preview: Some(preview),
                                        output_cas_hash: cas_hash,
                                    },
                                    tool_error_kind: None,
                                    reply: None,
                                })
                                .await;
                        }
                        Ok(res) => {
                            let _ = data_tx
                                .send(DataCommand::Step {
                                    input: KernelInput::OutboxTransientFailure {
                                        intent_id,
                                        error: res.content_text,
                                        supports_idempotency_key: supports_remote_idempotency_key(
                                            &server, &tool,
                                        ),
                                        backoff_ms: 2_000,
                                    },
                                    tool_error_kind: None,
                                    reply: None,
                                })
                                .await;
                        }
                        Err(McpPolicyError::SecurityPolicyViolation {
                            server,
                            tool,
                            rule,
                            layer,
                        }) => {
                            let _ = data_tx
                                .send(DataCommand::Step {
                                    input: KernelInput::RecordSecurityViolation {
                                        thread_id: None,
                                        turn_id: None,
                                        server,
                                        tool,
                                        rule: rule.clone(),
                                        layer,
                                    },
                                    tool_error_kind: None,
                                    reply: None,
                                })
                                .await;
                            let _ = data_tx
                                .send(DataCommand::Step {
                                    input: KernelInput::OutboxUncertain {
                                        intent_id,
                                        reason: rule,
                                    },
                                    tool_error_kind: None,
                                    reply: None,
                                })
                                .await;
                        }
                        Err(err) => {
                            // Network drop / timeout / ambiguous error -> NEVER blind-retry!
                            let _ = data_tx
                                .send(DataCommand::Step {
                                    input: KernelInput::OutboxUncertain {
                                        intent_id,
                                        reason: err.to_string(),
                                    },
                                    tool_error_kind: None,
                                    reply: None,
                                })
                                .await;
                        }
                    }
                });
            }

            Effect::ScheduleOutboxReconcile { intent_id } => {
                let data_tx = self.data_tx.clone();
                let lease_owner = format!("reconciler-{}", self.boot_epoch);
                tokio::spawn(async move {
                    let _ = data_tx
                        .send(DataCommand::Step {
                            input: KernelInput::ClaimReconcileLease {
                                intent_id,
                                lease_owner,
                                lease_ttl_ms: DEFAULT_OUTBOX_LEASE_TTL_MS,
                            },
                            tool_error_kind: None,
                            reply: None,
                        })
                        .await;
                });
            }

            Effect::ReconcileOutboxIntent {
                intent_id,
                idempotency_key_hex,
                server,
                tool,
                payload_json,
                created_at_ms,
            } => {
                let mcp = self.mcp.clone();
                let data_tx = self.data_tx.clone();
                let lease_owner = format!("reconciler-{}", self.boot_epoch);
                tokio::spawn(async move {
                    let outcome = if server.eq_ignore_ascii_case("quartermaster") {
                        ReconcileOutcome::Ambiguous {
                            reason: "quartermaster dispatch outcome requires manual verification before retry or discard"
                                .to_string(),
                        }
                    } else {
                        let probe = ReconcileProbeRequest {
                            idempotency_key_hex,
                            server,
                            tool,
                            payload_json,
                            created_at_ms,
                        };
                        match mcp.reconcile_outbox_intent(&probe).await {
                            Ok(o) => o,
                            Err(e) => ReconcileOutcome::Ambiguous {
                                reason: format!("reconcile_probe_error: {e}"),
                            },
                        }
                    };
                    let _ = data_tx
                        .send(DataCommand::Step {
                            input: KernelInput::OutboxReconcileResult {
                                intent_id,
                                outcome,
                                lease_owner,
                                lease_ttl_ms: DEFAULT_OUTBOX_LEASE_TTL_MS,
                            },
                            tool_error_kind: None,
                            reply: None,
                        })
                        .await;
                });
            }

            Effect::SpawnWorkerNode {
                thread_id,
                turn_id,
                node_id,
                node_kind,
                budget_lease,
                steering_directives,
                ..
            } => {
                let scope = self
                    .scopes
                    .entry(turn_id)
                    .or_insert_with(|| TurnScope::new(&self.root_cancel));
                let node_cancel = scope.cancel.child_token();
                let (steer_tx, steer_rx) = mpsc::channel::<String>(16);
                scope.node_cancels.insert(node_id, node_cancel.clone());
                scope.node_steers.insert(node_id, steer_tx);

                let router = self.harness_router.clone();
                let mcp = self.mcp.clone();
                let data_tx = self.data_tx.clone();
                let storage = self.storage.clone();
                let scrubber = self.scrubber.clone();
                let scratch_cwd = self.scratch_dir.clone();
                let boot_epoch = self.boot_epoch.clone();
                let worker_idle_secs = self.config.harness.worker_idle_timeout_secs.max(1);
                let worker_max_secs = self
                    .config
                    .harness
                    .worker_max_duration_secs
                    .max(worker_idle_secs);

                scope.tasks.spawn(async move {
                    let lease_secs = (budget_lease.max_wall_clock_ms / 1_000).max(5);
                    let timeout_secs = lease_secs.min(worker_max_secs.max(60));
                    let idle_timeout_secs = Some(worker_idle_secs.min(timeout_secs));

                    match node_kind {
                        NodeKind::ToolBatch { calls } => {
                            let _ = data_tx
                                .send(DataCommand::Step {
                                    input: KernelInput::WorkerProcessStarted {
                                        thread_id,
                                        turn_id,
                                        node_id,
                                        worker_epoch: boot_epoch,
                                        worker_pgid: None,
                                    },
                                    tool_error_kind: None,
                                    reply: None,
                                })
                                .await;
                            let mut summaries = Vec::new();
                            for c in calls {
                                if node_cancel.is_cancelled() {
                                    return;
                                }
                                let parsed: Value = serde_json::from_str(&c.args_json)
                                    .unwrap_or_else(|_| serde_json::json!({}));
                                match mcp.call_tool(&c.server, &c.tool, parsed).await {
                                    Ok(res) => summaries.push(format!(
                                        "{}.{}: {}",
                                        c.server,
                                        c.tool,
                                        res.content_text.chars().take(500).collect::<String>()
                                    )),
                                    Err(e) => {
                                        let _ = data_tx
                                            .send(DataCommand::Step {
                                                input: KernelInput::WorkerNodeFailed {
                                                    thread_id,
                                                    turn_id,
                                                    node_id,
                                                    error: e.to_string(),
                                                    timed_out: false,
                                                    budget_spent: BudgetUsage::default(),
                                                },
                                                tool_error_kind: None,
                                                reply: None,
                                            })
                                            .await;
                                        return;
                                    }
                                }
                            }
                            let combined = scrubber.scrub(&summaries.join("\n"));
                            let cas = storage
                                .put_cas_blob("text/plain", combined.as_bytes(), now_ms())
                                .ok()
                                .map(|m| m.hash);
                            let _ = data_tx
                                .send(DataCommand::Step {
                                    input: KernelInput::WorkerNodeCompleted {
                                        thread_id,
                                        turn_id,
                                        node_id,
                                        output_preview: combined,
                                        output_cas_hash: cas,
                                        budget_spent: BudgetUsage::default(),
                                        generator_family: ModelFamily::MockA,
                                    },
                                    tool_error_kind: None,
                                    reply: None,
                                })
                                .await;
                        }
                        NodeKind::Subagent {
                            harness,
                            objective,
                            caps,
                            model_family,
                        } => {
                            let Ok(_llm_permit) = router
                                .limits()
                                .acquire_llm(LlmPriority::Background, &node_cancel)
                                .await
                            else {
                                return;
                            };
                            let _sub_permit = if HarnessRouter::is_subprocess_harness(harness) {
                                match router.limits().acquire_subprocess(&node_cancel).await {
                                    Ok(p) => Some(p),
                                    Err(_) => return,
                                }
                            } else {
                                None
                            };
                            let backend = match router
                                .resolve_for_role(HarnessRole::Subagent, Some(harness))
                            {
                                Ok(b) => b,
                                Err(e) => {
                                    let _ = data_tx
                                        .send(DataCommand::Step {
                                            input: KernelInput::WorkerNodeFailed {
                                                thread_id,
                                                turn_id,
                                                node_id,
                                                error: e.to_string(),
                                                timed_out: false,
                                                budget_spent: BudgetUsage::default(),
                                            },
                                            tool_error_kind: None,
                                            reply: None,
                                        })
                                        .await;
                                    return;
                                }
                            };
                            let role = if caps.is_read_only() {
                                AgentRole::Explorer
                            } else {
                                AgentRole::Worker
                            };
                            let prompt = if objective.starts_with(TIER0_IDENTITY_AND_SAFETY_CONTRACT)
                            {
                                if steering_directives.is_empty() {
                                    objective.clone()
                                } else {
                                    let steers = steering_directives
                                        .iter()
                                        .map(|s| format!("- {s}"))
                                        .collect::<Vec<_>>()
                                        .join("\n");
                                    format!("{objective}\n\n[Live Steering Directives]\n{steers}")
                                }
                            } else {
                                match role {
                                    AgentRole::Explorer => {
                                        compose_explorer_prompt(&objective, &steering_directives)
                                    }
                                    _ => compose_worker_prompt(&objective, &steering_directives),
                                }
                            };
                            let (ev_tx, mut ev_rx) = mpsc::channel::<HarnessEvent>(64);
                            let data_tx_pgid = data_tx.clone();
                            let epoch_clone = boot_epoch.clone();
                            let ev_task = tokio::spawn(async move {
                                while let Some(ev) = ev_rx.recv().await {
                                    if let HarnessEvent::ProcessSpawned { pgid, .. } = ev {
                                        let _ = data_tx_pgid
                                            .send(DataCommand::Step {
                                                input: KernelInput::WorkerProcessStarted {
                                                    thread_id,
                                                    turn_id,
                                                    node_id,
                                                    worker_epoch: epoch_clone.clone(),
                                                    worker_pgid: Some(pgid),
                                                },
                                                tool_error_kind: None,
                                                reply: None,
                                            })
                                            .await;
                                    }
                                }
                            });
                            let req = StepRequest {
                                thread_id,
                                turn_id,
                                tier: ModelTier::T1Balanced,
                                system_prompt: role_system_prompt(role).to_string(),
                                compiled_prompt: prompt,
                                user_message: objective,
                                resumed_prompt: None,
                                attachments: Vec::new(),
                                external_conversation_id: None,
                                model_override: None,
                                effort_override: None,
                                timeout_secs,
                                idle_timeout_secs,
                                scratch_cwd,
                                capability_mask: caps,
                            };
                            let res = backend
                                .execute_step_with_steer(
                                    req,
                                    ev_tx,
                                    Some(steer_rx),
                                    node_cancel.clone(),
                                )
                                .await;
                            let _ = ev_task.await;
                            match res {
                                Ok(usage) => {
                                    let clean = scrubber.scrub(&usage.full_text);
                                    let cas = storage
                                        .put_cas_blob("text/markdown", clean.as_bytes(), now_ms())
                                        .ok()
                                        .map(|m| m.hash);
                                    let gen_fam = model_family.unwrap_or_else(|| {
                                        ModelFamily::infer_from_model_and_harness(
                                            Some(&usage.model),
                                            usage.harness,
                                        )
                                    });
                                    let spent = BudgetUsage {
                                        input_tokens: usage.input_tokens,
                                        cached_input_tokens: usage.cached_input_tokens,
                                        output_tokens: usage.output_tokens,
                                        cost_microdollars: usage.cost_microdollars,
                                        ..Default::default()
                                    };
                                    let _ = data_tx
                                        .send(DataCommand::Step {
                                            input: KernelInput::WorkerNodeCompleted {
                                                thread_id,
                                                turn_id,
                                                node_id,
                                                output_preview: clean,
                                                output_cas_hash: cas,
                                                budget_spent: spent,
                                                generator_family: gen_fam,
                                            },
                                            tool_error_kind: None,
                                            reply: None,
                                        })
                                        .await;
                                }
                                Err(meridian_harness::HarnessError::Cancelled) => {}
                                Err(meridian_harness::HarnessError::TimedOut(secs)) => {
                                    let _ = data_tx
                                        .send(DataCommand::Step {
                                            input: KernelInput::WorkerNodeFailed {
                                                thread_id,
                                                turn_id,
                                                node_id,
                                                error: format!("worker timed out after {secs}s"),
                                                timed_out: true,
                                                budget_spent: BudgetUsage::default(),
                                            },
                                            tool_error_kind: None,
                                            reply: None,
                                        })
                                        .await;
                                }
                                Err(meridian_harness::HarnessError::IdleTimedOut {
                                    idle_secs,
                                    elapsed_secs,
                                }) => {
                                    let _ = data_tx
                                        .send(DataCommand::Step {
                                            input: KernelInput::WorkerNodeFailed {
                                                thread_id,
                                                turn_id,
                                                node_id,
                                                error: format!(
                                                    "worker idle timeout: no progress for {idle_secs}s (elapsed {elapsed_secs}s)"
                                                ),
                                                timed_out: true,
                                                budget_spent: BudgetUsage::default(),
                                            },
                                            tool_error_kind: None,
                                            reply: None,
                                        })
                                        .await;
                                }
                                Err(e) => {
                                    let _ = data_tx
                                        .send(DataCommand::Step {
                                            input: KernelInput::WorkerNodeFailed {
                                                thread_id,
                                                turn_id,
                                                node_id,
                                                error: scrubber.scrub(&e.to_string()),
                                                timed_out: false,
                                                budget_spent: BudgetUsage::default(),
                                            },
                                            tool_error_kind: None,
                                            reply: None,
                                        })
                                        .await;
                                }
                            }
                        }
                        NodeKind::LlmStep {
                            tier,
                            prompt,
                            model_family,
                        } => {
                            let Ok(_llm_permit) = router
                                .limits()
                                .acquire_llm(LlmPriority::Background, &node_cancel)
                                .await
                            else {
                                return;
                            };
                            let backend = match router.resolve_for_role(HarnessRole::LlmStep, None)
                            {
                                Ok(b) => b,
                                Err(_) => return,
                            };
                            let _sub_permit =
                                if HarnessRouter::is_subprocess_harness(backend.kind()) {
                                    match router.limits().acquire_subprocess(&node_cancel).await {
                                        Ok(p) => Some(p),
                                        Err(_) => return,
                                    }
                                } else {
                                    None
                                };
                            let (ev_tx, _ev_rx) = mpsc::channel(32);
                            let compiled_prompt =
                                compose_planner_prompt(&prompt, &steering_directives);
                            let req = StepRequest {
                                thread_id,
                                turn_id,
                                tier,
                                system_prompt: role_system_prompt(AgentRole::Planner).to_string(),
                                compiled_prompt,
                                user_message: prompt,
                                resumed_prompt: None,
                                attachments: Vec::new(),
                                external_conversation_id: None,
                                model_override: None,
                                effort_override: None,
                                timeout_secs,
                                idle_timeout_secs,
                                scratch_cwd,
                                capability_mask: CapabilityMask::READ_ONLY,
                            };
                            match backend.execute_step(req, ev_tx, node_cancel.clone()).await {
                                Ok(usage) => {
                                    let clean = scrubber.scrub(&usage.full_text);
                                    let cas = storage
                                        .put_cas_blob("text/markdown", clean.as_bytes(), now_ms())
                                        .ok()
                                        .map(|m| m.hash);
                                    let gen_fam = model_family.unwrap_or_else(|| {
                                        ModelFamily::infer_from_model_and_harness(
                                            Some(&usage.model),
                                            usage.harness,
                                        )
                                    });
                                    let _ = data_tx
                                        .send(DataCommand::Step {
                                            input: KernelInput::WorkerNodeCompleted {
                                                thread_id,
                                                turn_id,
                                                node_id,
                                                output_preview: clean,
                                                output_cas_hash: cas,
                                                budget_spent: BudgetUsage {
                                                    input_tokens: usage.input_tokens,
                                                    cached_input_tokens: usage.cached_input_tokens,
                                                    output_tokens: usage.output_tokens,
                                                    cost_microdollars: usage.cost_microdollars,
                                                    ..Default::default()
                                                },
                                                generator_family: gen_fam,
                                            },
                                            tool_error_kind: None,
                                            reply: None,
                                        })
                                        .await;
                                }
                                Err(meridian_harness::HarnessError::Cancelled) => {}
                                Err(e) => {
                                    let _ = data_tx
                                        .send(DataCommand::Step {
                                            input: KernelInput::WorkerNodeFailed {
                                                thread_id,
                                                turn_id,
                                                node_id,
                                                error: scrubber.scrub(&e.to_string()),
                                                timed_out: false,
                                                budget_spent: BudgetUsage::default(),
                                            },
                                            tool_error_kind: None,
                                            reply: None,
                                        })
                                        .await;
                                }
                            }
                        }
                        NodeKind::BarrierMerge { .. }
                        | NodeKind::Verifier { .. }
                        | NodeKind::ApprovalGate { .. } => {
                            let merged = format!("Barrier node {node_id} converged");
                            let cas = storage
                                .put_cas_blob("text/plain", merged.as_bytes(), now_ms())
                                .ok()
                                .map(|m| m.hash);
                            let _ = data_tx
                                .send(DataCommand::Step {
                                    input: KernelInput::WorkerNodeCompleted {
                                        thread_id,
                                        turn_id,
                                        node_id,
                                        output_preview: merged,
                                        output_cas_hash: cas,
                                        budget_spent: BudgetUsage::default(),
                                        generator_family: ModelFamily::Gemini,
                                    },
                                    tool_error_kind: None,
                                    reply: None,
                                })
                                .await;
                        }
                    }
                });
            }

            Effect::CancelWorkerNode {
                turn_id, node_id, ..
            } => {
                if let Some(scope) = self.scopes.get_mut(&turn_id) {
                    if let Some(tok) = scope.node_cancels.remove(&node_id) {
                        tok.cancel();
                    }
                    scope.node_steers.remove(&node_id);
                }
            }

            Effect::SteerWorkerNode {
                turn_id,
                node_id,
                directive,
                ..
            } => {
                if let Some(scope) = self.scopes.get(&turn_id) {
                    if let Some(tx) = scope.node_steers.get(&node_id) {
                        let _ = tx.try_send(directive);
                    }
                }
            }

            Effect::RunCritic {
                thread_id,
                turn_id,
                node_id,
                generator_family,
                critic_family,
                revision_round,
                objective,
                output_preview,
            } => {
                let router = self.harness_router.clone();
                let data_tx = self.data_tx.clone();
                let scratch_cwd = self.scratch_dir.clone();
                let cancel = self
                    .scopes
                    .get(&turn_id)
                    .map(|s| s.cancel.child_token())
                    .unwrap_or_else(|| self.root_cancel.child_token());

                tokio::spawn(async move {
                    let Ok(_llm_permit) = router
                        .limits()
                        .acquire_llm(LlmPriority::Background, &cancel)
                        .await
                    else {
                        return;
                    };
                    let preferred = critic_family.preferred_critic_harness();
                    let backend = router
                        .get_for_role(HarnessRole::Critic, preferred)
                        .or_else(|| router.resolve_for_role(HarnessRole::Critic, None).ok());
                    let verdict = if let Some(b) = backend {
                        if b.kind() == HarnessKind::Mock {
                            CriticVerdict::Pass {
                                confidence_bps: 9200,
                                notes: format!(
                                    "SAFE TO MERGE: Cross-family critic ({:?} verifying {:?}, round {revision_round}) passed",
                                    critic_family, generator_family
                                ),
                            }
                        } else {
                            let critic_prompt = compose_critic_prompt(
                                critic_family,
                                generator_family,
                                revision_round,
                                &objective,
                                &output_preview,
                            );
                            let (ev_tx, _ev_rx) = mpsc::channel(16);
                            let req = StepRequest {
                                thread_id,
                                turn_id,
                                tier: ModelTier::T3Verifier,
                                system_prompt: role_system_prompt(AgentRole::Critic).to_string(),
                                compiled_prompt: critic_prompt.clone(),
                                user_message: critic_prompt,
                                resumed_prompt: None,
                                attachments: Vec::new(),
                                external_conversation_id: None,
                                model_override: None,
                                effort_override: None,
                                timeout_secs: 45,
                                idle_timeout_secs: None,
                                scratch_cwd,
                                capability_mask: CapabilityMask::READ_ONLY,
                            };
                            match b.execute_step(req, ev_tx, cancel.clone()).await {
                                Ok(usage) => resolve_critic_verdict(Ok(&usage.full_text)),
                                Err(meridian_harness::HarnessError::Cancelled) => return,
                                Err(err) => resolve_critic_verdict(Err(&err.to_string())),
                            }
                        }
                    } else {
                        resolve_critic_verdict(Err("no critic harness backend available"))
                    };

                    let _ = data_tx
                        .send(DataCommand::Step {
                            input: KernelInput::SubmitCriticVerdict {
                                thread_id,
                                turn_id,
                                node_id,
                                generator_family,
                                critic_family,
                                verdict,
                            },
                            tool_error_kind: None,
                            reply: None,
                        })
                        .await;
                });
            }

            Effect::Notify {
                urgency,
                title,
                body,
                route,
                dedup_key,
                urgent,
            } => {
                let notifier = self.notifier.clone();
                let storage = self.storage.clone();
                let data_tx = self.data_tx.clone();
                let stream_tx = self.stream_tx.clone();
                tokio::spawn(async move {
                    let subs: Vec<PushSubscriptionTarget> = storage
                        .list_push_subscriptions()
                        .unwrap_or_default()
                        .into_iter()
                        .map(|s| PushSubscriptionTarget {
                            sub_id: s.sub_id,
                            endpoint: s.endpoint,
                            p256dh_b64: s.p256dh_b64,
                            auth_b64: s.auth_b64,
                        })
                        .collect();
                    let req = NotificationRequest {
                        urgency,
                        source_id: "meridian".to_string(),
                        title: title.clone(),
                        body: body.clone(),
                        route: route.clone(),
                        dedup_key: dedup_key.clone(),
                        urgent,
                    };
                    let report = notifier.dispatch(&req, &subs, now_ms()).await;
                    let channel = if report.web_push_sent > 0 && report.dbus_sent {
                        "dbus+web_push"
                    } else if report.web_push_sent > 0 {
                        "web_push"
                    } else if report.dbus_sent {
                        "dbus"
                    } else {
                        "inline"
                    }
                    .to_string();
                    if report.plan.send_inline {
                        let mut frame = StreamFrame::empty("notification");
                        frame.notification = Some(serde_json::json!({
                            "urgency": urgency.as_str(),
                            "channel": channel,
                            "title": title,
                            "body": body,
                            "route": route,
                            "dedup_key": dedup_key,
                            "status": report.status,
                        }));
                        let _ = stream_tx.send(frame);
                    }
                    let derived = derive_notification_target(&title, &dedup_key);
                    let _ = data_tx
                        .send(DataCommand::Step {
                            input: KernelInput::RecordNotification {
                                urgency,
                                channel,
                                title,
                                body,
                                route,
                                dedup_key,
                                status: report.status,
                                target_key: derived.as_ref().map(|d| d.key.clone()),
                                target_kind: derived.as_ref().map(|d| d.kind.clone()),
                                target_id: derived.as_ref().map(|d| d.id.clone()),
                                watch_id: None,
                                metadata_json: None,
                                initial_triage_state: None,
                            },
                            tool_error_kind: None,
                            reply: None,
                        })
                        .await;
                });
            }

            Effect::RunHarnessStep {
                thread_id,
                turn_id,
                harness,
                tier,
                external_conversation_id,
                compiled_prompt,
                tier0_system,
                user_message,
                planned_auto_skills,
                telemetry,
                prefix_checkpoint,
                ..
            } => {
                // Record and broadcast the EXACT Merkle KV-cache telemetry compiled by Kernel::step
                // for this dispatched prompt so telemetry, CAS, and harness input stay 100% consistent.
                self.atlas
                    .record_turn_telemetry(thread_id, telemetry.clone(), prefix_checkpoint);
                let mut tframe = StreamFrame::empty("kv_telemetry");
                tframe.thread_id = Some(thread_id);
                tframe.turn_id = Some(turn_id);
                tframe.message = serde_json::to_value(&telemetry).ok();
                let _ = self.stream_tx.send(tframe);

                let scope = self
                    .scopes
                    .entry(turn_id)
                    .or_insert_with(|| TurnScope::new(&self.root_cancel));
                let cancel = scope.cancel.child_token();
                let router = self.harness_router.clone();
                let data_tx = self.data_tx.clone();
                let stream_tx = self.stream_tx.clone();
                let storage = self.storage.clone();
                let atlas = self.atlas.clone();
                let quartermaster = self.quartermaster.clone();
                let watches = self.watches.clone();
                let runtime_self = self.runtime_self.clone();
                let allowed_servers = self.config.mcp.allowed_servers.clone();
                let scrubber = self.scrubber.clone();
                let turn_idle_timeout_secs = self.config.harness.turn_idle_timeout_secs.max(1);
                let turn_max_duration_secs = self
                    .config
                    .harness
                    .turn_max_duration_secs
                    .max(turn_idle_timeout_secs);
                let promote_after_secs = self.config.harness.background_promote_after_secs;
                let worker_max_secs = self.config.harness.worker_max_duration_secs.max(60);
                let scratch_cwd = self.scratch_dir.clone();
                let step_attachments = self.turn_attachments.remove(&turn_id).unwrap_or_default();
                let carried_turn_ctx = self
                    .kernel_state
                    .active_turn_contexts
                    .get(&turn_id)
                    .cloned()
                    .unwrap_or_default();
                // Snapshot the turn's exact operator instructions so any directive continuation
                // keeps a byte-identical Tier-0 prefix even if system_prompt_file changes mid-turn.
                let turn_operator_instructions = carried_turn_ctx.operator_instructions.clone();

                scope.tasks.spawn(async move {
                    let Ok(_llm_permit) = router
                        .limits()
                        .acquire_llm(LlmPriority::Interactive, &cancel)
                        .await
                    else {
                        return;
                    };
                    let _sub_permit = if HarnessRouter::is_subprocess_harness(harness) {
                        match router.limits().acquire_subprocess(&cancel).await {
                            Ok(p) => Some(p),
                            Err(_) => return,
                        }
                    } else {
                        None
                    };

                    let backend = match router.resolve_for_role(HarnessRole::Chat, Some(harness)) {
                        Ok(b) => b,
                        Err(e) => {
                            let _ = data_tx
                                .send(DataCommand::Step {
                                    input: KernelInput::LlmStepFailed {
                                        thread_id,
                                        turn_id,
                                        error: e.to_string(),
                                    },
                                    tool_error_kind: None,
                                    reply: None,
                                })
                                .await;
                            return;
                        }
                    };

                    let role_prompt = "You are Meridian, a local-first personal assistant.";
                    let mut delta_plan = atlas.compute_conversation_context_delta(
                        &storage,
                        thread_id,
                        external_conversation_id.as_deref(),
                        backend.kind(),
                        backend.capabilities().supports_conversation_resume,
                        &tier0_system,
                        role_prompt,
                        &planned_auto_skills,
                        &carried_turn_ctx,
                        &user_message,
                        now_ms(),
                    );

                    // Arm background promotion timer: if this turn keeps working past
                    // `background_promote_after_secs`, move it to background, inform the user in
                    // the thread, keep chat usable, and post the final result (or failure) here.
                    let is_backgrounded = Arc::new(AtomicBool::new(false));
                    let mut _promote_guard = AbortOnDrop(if promote_after_secs > 0 {
                        let cancel_bg = cancel.clone();
                        let data_tx_bg = data_tx.clone();
                        let is_bg_flag = is_backgrounded.clone();
                        Some(tokio::spawn(async move {
                            tokio::select! {
                                _ = cancel_bg.cancelled() => {}
                                _ = tokio::time::sleep(Duration::from_secs(promote_after_secs)) => {
                                    is_bg_flag.store(true, Ordering::SeqCst);
                                    let notice = format!(
                                        "Still working on this turn (past {}s) — moved it to the background so you can keep chatting. I'll post the final result in this thread when it finishes.",
                                        promote_after_secs
                                    );
                                    let _ = data_tx_bg
                                        .send(DataCommand::Step {
                                            input: KernelInput::PromoteTurnToBackground {
                                                thread_id,
                                                turn_id,
                                                reason: "elapsed_threshold".to_string(),
                                                notice_text: notice,
                                            },
                                            tool_error_kind: None,
                                            reply: None,
                                        })
                                        .await;
                                }
                            }
                        }))
                    } else {
                        None
                    });

                    let (ev_tx, mut ev_rx) = mpsc::channel::<HarnessEvent>(256);
                    let linked_conv_id: Arc<StdMutex<Option<String>>> =
                        Arc::new(StdMutex::new(None));

                    // 30 Hz (33ms) coalescing SSE delta forwarder that suppresses raw directive fences
                    let stream_tx_coalesce = stream_tx.clone();
                    let data_tx_link = data_tx.clone();
                    let linked_conv_capture = linked_conv_id.clone();
                    let forwarder = tokio::spawn(async move {
                        let mut filter = DirectiveStreamFilter::new();
                        let mut text_buf = String::new();
                        let mut thinking_buf = String::new();
                        let mut tick = tokio::time::interval(Duration::from_millis(33));
                        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

                        loop {
                            tokio::select! {
                                _ = tick.tick() => {
                                    flush_deltas(&stream_tx_coalesce, thread_id, turn_id, &mut text_buf, &mut thinking_buf);
                                }
                                maybe_ev = ev_rx.recv() => {
                                    match maybe_ev {
                                        Some(HarnessEvent::TextDelta { delta }) => {
                                            filter.push(&delta, &mut text_buf);
                                        }
                                        Some(HarnessEvent::ThinkingDelta { delta }) => {
                                            thinking_buf.push_str(&delta);
                                        }
                                        Some(HarnessEvent::ConversationLinked { conversation_id }) => {
                                            if let Ok(mut g) = linked_conv_capture.lock() {
                                                *g = Some(conversation_id.clone());
                                            }
                                            let _ = data_tx_link.send(DataCommand::Step {
                                                input: KernelInput::LinkExternalConversation {
                                                    thread_id,
                                                    harness_kind: harness,
                                                    external_conversation_id: conversation_id,
                                                },
                                                tool_error_kind: None,
                                                reply: None,
                                            }).await;
                                        }
                                        Some(HarnessEvent::ProcessSpawned { pgid, .. }) => {
                                            let _ = data_tx_link.send(DataCommand::Step {
                                                input: KernelInput::LinkTurnProcess {
                                                    thread_id,
                                                    turn_id,
                                                    pgid,
                                                },
                                                tool_error_kind: None,
                                                reply: None,
                                            }).await;
                                        }
                                        Some(HarnessEvent::Status { .. }) => {}
                                        None => {
                                            filter.finish(&mut text_buf);
                                            flush_deltas(&stream_tx_coalesce, thread_id, turn_id, &mut text_buf, &mut thinking_buf);
                                            break;
                                        }
                                    }
                                }
                            }
                        }
                    });

                    let orig_user_message = user_message.clone();
                    let req = StepRequest {
                        thread_id,
                        turn_id,
                        tier,
                        system_prompt: role_prompt.to_string(),
                        compiled_prompt,
                        user_message,
                        resumed_prompt: delta_plan.resumed_prompt.clone(),
                        attachments: step_attachments,
                        external_conversation_id: external_conversation_id.clone(),
                        model_override: None,
                        effort_override: None,
                        timeout_secs: turn_max_duration_secs,
                        idle_timeout_secs: Some(turn_idle_timeout_secs),
                        scratch_cwd: scratch_cwd.clone(),
                        capability_mask: CapabilityMask::READ_ONLY,
                    };

                    let res = backend.execute_step(req, ev_tx, cancel.clone()).await;
                    let _ = forwarder.await;

                    let usage = match res {
                        Ok(u) => u,
                        Err(meridian_harness::HarnessError::Cancelled) => return,
                        Err(err) => {
                            error!(%err, "harness execution failed");
                            let err_clean = scrubber.scrub(&err.to_string());
                            let _ = data_tx
                                .send(DataCommand::Step {
                                    input: KernelInput::LlmStepFailed {
                                        thread_id,
                                        turn_id,
                                        error: err_clean.clone(),
                                    },
                                    tool_error_kind: None,
                                    reply: None,
                                })
                                .await;
                            if is_backgrounded.load(Ordering::SeqCst) {
                                let _ = data_tx
                                    .send(DataCommand::Step {
                                        input: KernelInput::RecordTurnSystemNotice {
                                            thread_id,
                                            turn_id,
                                            text: format!("Background turn failed: {err_clean}"),
                                            notice_kind: "background_failed".to_string(),
                                        },
                                        tool_error_kind: None,
                                        reply: None,
                                    })
                                    .await;
                                runtime_self
                                    .emit_notification(
                                        NotificationUrgency::P1Action,
                                        "meridian-background",
                                        "Background turn failed",
                                        &err_clean,
                                        Some(format!("/threads/{thread_id}")),
                                        &format!("bg_failed:{turn_id}"),
                                        false,
                                        now_ms(),
                                    )
                                    .await;
                            }
                            return;
                        }
                    };

                    // Persist delivered context ledger for resumed conversations and emit
                    // `skill_loaded` strictly for skills actually delivered to the harness.
                    let effective_conv_id = usage
                        .external_conversation_id
                        .clone()
                        .or_else(|| linked_conv_id.lock().ok().and_then(|g| g.clone()))
                        .or_else(|| external_conversation_id.clone());
                    if let Some(ref cid) = effective_conv_id
                        && !cid.is_empty()
                    {
                        delta_plan.next_delivery.external_conv_id = cid.clone();
                        delta_plan.next_delivery.updated_at_ms = now_ms();
                        let _ = storage.upsert_conversation_context_delivery(&delta_plan.next_delivery);
                    }
                    for (sid, reason) in &delta_plan.delivered_skills {
                        let (sk_tx, sk_rx) = oneshot::channel();
                        let _ = data_tx
                            .send(DataCommand::Step {
                                input: KernelInput::LoadThreadSkill {
                                    thread_id,
                                    turn_id: Some(turn_id),
                                    skill_id: sid.clone(),
                                    reason: Some(reason.clone()),
                                },
                                tool_error_kind: None,
                                reply: Some(sk_tx),
                            })
                            .await;
                        let _ = sk_rx.await;
                    }

                    let clean_text = scrubber.scrub(&usage.full_text);
                    if clean_text.trim().is_empty() {
                        // Defense in depth: never persist a blank assistant message for a
                        // harness step that returned no text (even with exit code 0).
                        error!(
                            harness = ?usage.harness,
                            model = %usage.model,
                            output_tokens = usage.output_tokens,
                            "harness step returned an empty assistant response"
                        );
                        let err_msg = format!(
                            "The assistant harness ({:?}, {}) returned an empty response ({} output tokens) and no reply text was saved.",
                            usage.harness, usage.model, usage.output_tokens
                        );
                        let _ = data_tx
                            .send(DataCommand::Step {
                                input: KernelInput::LlmStepFailed {
                                    thread_id,
                                    turn_id,
                                    error: err_msg.clone(),
                                },
                                tool_error_kind: None,
                                reply: None,
                            })
                            .await;
                        if is_backgrounded.load(Ordering::SeqCst) {
                            let _ = data_tx
                                .send(DataCommand::Step {
                                    input: KernelInput::RecordTurnSystemNotice {
                                        thread_id,
                                        turn_id,
                                        text: format!("Background turn failed: {err_msg}"),
                                        notice_kind: "background_failed".to_string(),
                                    },
                                    tool_error_kind: None,
                                    reply: None,
                                })
                                .await;
                        }
                        return;
                    }
                    let parsed = parse_model_directives(&clean_text);

                    // Fast path: no top-level directives -> finish turn immediately.
                    if parsed.directives.is_empty() {
                        let resp_hash = storage
                            .put_cas_blob(
                                "text/markdown; charset=utf-8",
                                clean_text.as_bytes(),
                                now_ms(),
                            )
                            .map(|m| m.hash)
                            .unwrap_or_else(|_| CasHash::from_bytes(clean_text.as_bytes()));
                        let _ = data_tx
                            .send(DataCommand::Step {
                                input: KernelInput::LlmStepFinished {
                                    thread_id,
                                    turn_id,
                                    harness: usage.harness,
                                    model: usage.model,
                                    response_text: clean_text,
                                    response_cas_hash: resp_hash,
                                    input_tokens: usage.input_tokens,
                                    cached_input_tokens: usage.cached_input_tokens,
                                    output_tokens: usage.output_tokens,
                                    cost_microdollars: usage.cost_microdollars,
                                    needs_continuation: false,
                                },
                                tool_error_kind: None,
                                reply: None,
                            })
                            .await;
                        if is_backgrounded.load(Ordering::SeqCst) {
                            runtime_self
                                .emit_notification(
                                    NotificationUrgency::P2Digest,
                                    "meridian-background",
                                    "Background turn finished",
                                    "Your background turn finished and posted its response to the thread.",
                                    Some(format!("/threads/{thread_id}")),
                                    &format!("bg_done:{turn_id}"),
                                    false,
                                    now_ms(),
                                )
                                .await;
                        }
                        return;
                    }

                    // Step 1 produced bounded top-level directive(s):
                    // 1. Charge Step 1 usage to the turn budget with needs_continuation = true.
                    let step1_hash = storage
                        .put_cas_blob(
                            "text/markdown; charset=utf-8",
                            clean_text.as_bytes(),
                            now_ms(),
                        )
                        .map(|m| m.hash)
                        .unwrap_or_else(|_| CasHash::from_bytes(clean_text.as_bytes()));
                    let (step1_tx, step1_rx) = oneshot::channel();
                    if data_tx
                        .send(DataCommand::Step {
                            input: KernelInput::LlmStepFinished {
                                thread_id,
                                turn_id,
                                harness: usage.harness,
                                model: usage.model.clone(),
                                response_text: parsed.visible_text.clone(),
                                response_cas_hash: step1_hash,
                                input_tokens: usage.input_tokens,
                                cached_input_tokens: usage.cached_input_tokens,
                                output_tokens: usage.output_tokens,
                                cost_microdollars: usage.cost_microdollars,
                                needs_continuation: true,
                            },
                            tool_error_kind: None,
                            reply: Some(step1_tx),
                        })
                        .await
                        .is_err()
                    {
                        return;
                    }
                    let step1_events = match step1_rx.await {
                        Ok(Ok(evs)) => evs,
                        _ => return,
                    };
                    let hit_terminal = step1_events.iter().any(|ev| {
                        matches!(
                            ev.payload,
                            EventPayload::TurnStateChanged { to, .. } if to.is_terminal()
                        )
                    });
                    if hit_terminal || cancel.is_cancelled() {
                        return;
                    }

                    // If the model explicitly requested a Meridian background worker handoff
                    // (`meridian-bg`), promote this turn to background and spawn a long-running
                    // Meridian Subagent node that posts its final output back to this same thread.
                    if let Some((bg_objective, bg_summary)) = parsed.directives.iter().find_map(|d| {
                        match d {
                            ModelDirective::BackgroundWork { objective, summary } => {
                                Some((objective.clone(), summary.clone()))
                            }
                            _ => None,
                        }
                    }) {
                        drop(_promote_guard);
                        is_backgrounded.store(true, Ordering::SeqCst);
                        let notice = bg_summary.unwrap_or_else(|| {
                            format!(
                                "Handed off to a Meridian background worker (up to {} min) so chat stays usable. I'll post the result in this thread when it finishes.",
                                (worker_max_secs / 60).max(1)
                            )
                        });
                        let (bg_tx, bg_rx) = oneshot::channel();
                        let _ = data_tx
                            .send(DataCommand::Step {
                                input: KernelInput::PromoteTurnToBackground {
                                    thread_id,
                                    turn_id,
                                    reason: "model_background_handoff".to_string(),
                                    notice_text: notice,
                                },
                                tool_error_kind: None,
                                reply: Some(bg_tx),
                            })
                            .await;
                        let _ = bg_rx.await;

                        let fresh_bundle = atlas.prepare_turn_context(
                            &storage,
                            thread_id,
                            &orig_user_message,
                            &[],
                            now_ms(),
                        );
                        let thread_rec = storage
                            .list_threads(true)
                            .ok()
                            .and_then(|l| l.into_iter().find(|t| t.thread_id == thread_id));
                        let mounted_tools = thread_rec
                            .as_ref()
                            .map(|t| t.mounted_tools.clone())
                            .unwrap_or_default();
                        let mounted_skills = thread_rec
                            .as_ref()
                            .map(|t| t.mounted_skills.clone())
                            .unwrap_or_default();
                        let compactions =
                            storage.list_compaction_nodes(thread_id).unwrap_or_default();
                        let latest_compaction = compactions.last();
                        let compacted_up_to =
                            latest_compaction.map(|c| c.span_end_seq).unwrap_or(0);
                        let history: Vec<HistoryEntry> = storage
                            .list_messages(thread_id)
                            .unwrap_or_default()
                            .into_iter()
                            .filter(|m| m.stream_seq > compacted_up_to && m.role != "system")
                            .map(|m| HistoryEntry {
                                role: m.role,
                                content: m.content_text,
                            })
                            .collect();
                        let worker_compiled = MerkleContextBuilder::build_v3(
                            &ContextBuildRequest {
                                allowed_servers: &allowed_servers,
                                operator_instructions: turn_operator_instructions.as_deref(),
                                skill_catalog_block: fresh_bundle.skill_catalog_block.as_deref(),
                                pinned_profile_claims: &fresh_bundle.pinned_profile_claims,
                                mounted_tools: &mounted_tools,
                                mounted_tool_schemas: fresh_bundle.mounted_tool_schemas.as_deref(),
                                loaded_skills: &mounted_skills,
                                loaded_skill_docs: fresh_bundle.loaded_skill_docs.as_deref(),
                                latest_compaction,
                                history: &history,
                                retrieved_memory_snippets: &fresh_bundle.retrieved_memory_snippets,
                                active_work_summary: Some(
                                    "Executing inside a dedicated Meridian background worker. Complete the objective thoroughly and report the outcome.",
                                ),
                                steers: &[],
                                current_user_message: &bg_objective,
                                now_ms: now_ms(),
                                budget: fresh_bundle
                                    .context_budget
                                    .unwrap_or_default(),
                            },
                            fresh_bundle.prev_prefix_checkpoint.as_ref(),
                        );
                        let node = WorkGraphNodeSpec {
                            key: "background_worker".to_string(),
                            parent_key: None,
                            priority: 100,
                            group_id: Some("background_turn".to_string()),
                            node_kind: NodeKind::Subagent {
                                harness: backend.kind(),
                                objective: worker_compiled.full_prompt,
                                caps: CapabilityMask::ORCHESTRATOR,
                                model_family: None,
                            },
                            speculative: false,
                            require_verification: false,
                            budget_lease: BudgetEnvelope::for_background_worker(worker_max_secs),
                        };
                        let (wg_tx, wg_rx) = oneshot::channel();
                        let _ = data_tx
                            .send(DataCommand::CreateBackgroundWorkerGraph {
                                thread_id,
                                turn_id,
                                nodes: vec![node],
                                edges: Vec::new(),
                                delivered_skills: Vec::new(),
                                reply: wg_tx,
                            })
                            .await;
                        if let Ok(Err(err)) = wg_rx.await {
                            let err_clean = scrubber.scrub(&err.to_string());
                            let _ = data_tx
                                .send(DataCommand::Step {
                                    input: KernelInput::LlmStepFailed {
                                        thread_id,
                                        turn_id,
                                        error: err_clean,
                                    },
                                    tool_error_kind: None,
                                    reply: None,
                                })
                                .await;
                        }
                        return;
                    }

                    // 2. Execute each validated directive (capped at MAX_DIRECTIVES_PER_TURN = 3).
                    let mut tool_outputs: Vec<String> = Vec::new();
                    let mut newly_loaded_skill_docs: Vec<String> = Vec::new();
                    let mut pending_model_loaded_skills: Vec<(String, String)> = Vec::new();

                    for directive in parsed.directives {
                        if cancel.is_cancelled() {
                            return;
                        }
                        match directive {
                            ModelDirective::LoadSkill { skill_id } => {
                                let skill_doc = atlas.skills().get(&skill_id).cloned();
                                match skill_doc {
                                    Some(doc) => {
                                        let rendered = format!(
                                            "SKILL {} ({}):\n{}",
                                            doc.skill_id, doc.title, doc.body_markdown
                                        );
                                        let hash = CasHash::from_bytes(rendered.as_bytes()).to_hex();
                                        pending_model_loaded_skills
                                            .push((doc.skill_id.clone(), hash));
                                        newly_loaded_skill_docs.push(rendered);
                                        tool_outputs.push(format!(
                                            "[meridian-skill: loaded '{}']\nTitle: {}\n{}",
                                            doc.skill_id, doc.title, doc.body_markdown
                                        ));
                                    }
                                    None => {
                                        tool_outputs.push(format!(
                                            "[meridian-skill: not_found] Skill '{skill_id}' does not exist in the Skill Catalog."
                                        ));
                                    }
                                }
                            }
                            ModelDirective::BackgroundWork { .. } => {}
                            ModelDirective::Quartermaster(action) => {
                                let action_name = action.action_name();
                                let cap = if action.is_write() {
                                    CapabilityClass::W2WriteExternal
                                } else {
                                    CapabilityClass::R2ReadExternal
                                };
                                let args_json = action.to_args_json();

                                if !quartermaster.is_enabled() {
                                    let err_str = QuartermasterError::Disabled.to_string();
                                    let _ = send_bridge_tool_record(
                                        &data_tx,
                                        thread_id,
                                        turn_id,
                                        "quartermaster",
                                        action_name,
                                        cap,
                                        args_json,
                                        false,
                                        None,
                                        None,
                                        Some(err_str.clone()),
                                    )
                                    .await;
                                    tool_outputs.push(format!(
                                        "[quartermaster.{action_name}: error] {err_str}"
                                    ));
                                    continue;
                                }

                                if let QuartermasterAction::Dispatch(ref dispatch_req) = action {
                                    if quartermaster.require_approval_for_dispatch() {
                                        match StagedQuartermasterDispatch::from_request(dispatch_req) {
                                            Ok(staged) => {
                                                let payload_json = serde_json::to_string(&staged)
                                                    .unwrap_or_else(|_| "{}".into());
                                                let (st_tx, st_rx) = oneshot::channel();
                                                let _ = data_tx
                                                    .send(DataCommand::Step {
                                                        input: KernelInput::StageDetachedOutboxIntent {
                                                            thread_id: Some(thread_id),
                                                            server: "quartermaster".to_string(),
                                                            tool: "dispatch".to_string(),
                                                            args_json: payload_json,
                                                            ttl_ms: None,
                                                        },
                                                        tool_error_kind: None,
                                                        reply: Some(st_tx),
                                                    })
                                                    .await;
                                                match st_rx.await {
                                                    Ok(Ok(evs)) => {
                                                        let intent_id = evs.iter().find_map(|e| {
                                                            match &e.payload {
                                                                EventPayload::OutboxIntentStaged {
                                                                    intent_id,
                                                                    ..
                                                                } => Some(*intent_id),
                                                                _ => None,
                                                            }
                                                        });
                                                        let note = if let Some(iid) = intent_id {
                                                            format!(
                                                                "Staged Draft-Before-Send approval for quartermaster.dispatch (task={}, intent_id={iid}) in Inbox. Not executed until approved.",
                                                                staged.id
                                                            )
                                                        } else {
                                                            format!(
                                                                "Staged Draft-Before-Send approval for quartermaster.dispatch (task={}) in Inbox.",
                                                                staged.id
                                                            )
                                                        };
                                                        let _ = send_bridge_tool_record(
                                                            &data_tx,
                                                            thread_id,
                                                            turn_id,
                                                            "quartermaster",
                                                            "dispatch",
                                                            cap,
                                                            args_json,
                                                            true,
                                                            Some(note.clone()),
                                                            None,
                                                            None,
                                                        )
                                                        .await;
                                                        tool_outputs.push(format!(
                                                            "[quartermaster.dispatch: staged_for_approval]\n{note}"
                                                        ));
                                                    }
                                                    Ok(Err(e)) => {
                                                        let err_str = e.to_string();
                                                        let _ = send_bridge_tool_record(
                                                            &data_tx,
                                                            thread_id,
                                                            turn_id,
                                                            "quartermaster",
                                                            "dispatch",
                                                            cap,
                                                            args_json,
                                                            false,
                                                            None,
                                                            None,
                                                            Some(err_str.clone()),
                                                        )
                                                        .await;
                                                        tool_outputs.push(format!(
                                                            "[quartermaster.dispatch: error] {err_str}"
                                                        ));
                                                    }
                                                    Err(_) => return,
                                                }
                                            }
                                            Err(e) => {
                                                let err_str = e.to_string();
                                                let _ = send_bridge_tool_record(
                                                    &data_tx,
                                                    thread_id,
                                                    turn_id,
                                                    "quartermaster",
                                                    "dispatch",
                                                    cap,
                                                    args_json,
                                                    false,
                                                    None,
                                                    None,
                                                    Some(err_str.clone()),
                                                )
                                                .await;
                                                tool_outputs.push(format!(
                                                    "[quartermaster.dispatch: rejected] {err_str}"
                                                ));
                                            }
                                        }
                                        continue;
                                    }
                                }

                                let exec_res = tokio::select! {
                                    _ = cancel.cancelled() => return,
                                    r = quartermaster.execute_action(&action) => r,
                                };
                                match exec_res {
                                    Ok(res) => {
                                        if let QuartermasterAction::Dispatch(ref dispatch_req) =
                                            action
                                        {
                                            watches.register_auto_quartermaster_dispatch(
                                                &runtime_self,
                                                &dispatch_req.id,
                                                Some(thread_id),
                                                res.data.as_ref(),
                                                now_ms(),
                                            );
                                        }
                                        let cas_hash = storage
                                            .put_cas_blob(
                                                "application/json",
                                                res.raw_output.as_bytes(),
                                                now_ms(),
                                            )
                                            .ok()
                                            .map(|m| m.hash);
                                        let preview: String =
                                            res.raw_output.chars().take(2000).collect();
                                        let budget_ok = send_bridge_tool_record(
                                            &data_tx,
                                            thread_id,
                                            turn_id,
                                            "quartermaster",
                                            action_name,
                                            cap,
                                            args_json,
                                            true,
                                            Some(preview.clone()),
                                            cas_hash,
                                            None,
                                        )
                                        .await;
                                        if !budget_ok {
                                            tool_outputs.push(format!(
                                                "[quartermaster.{action_name}: budget_limit_reached]"
                                            ));
                                            break;
                                        }
                                        tool_outputs.push(format!(
                                            "[quartermaster.{action_name}: ok]\n{}\nRaw JSON:\n{}",
                                            res.summary,
                                            res.raw_output.chars().take(4000).collect::<String>()
                                        ));
                                    }
                                    Err(err) => {
                                        let err_str = err.to_string();
                                        let _ = send_bridge_tool_record(
                                            &data_tx,
                                            thread_id,
                                            turn_id,
                                            "quartermaster",
                                            action_name,
                                            cap,
                                            args_json,
                                            false,
                                            None,
                                            None,
                                            Some(err_str.clone()),
                                        )
                                        .await;
                                        tool_outputs.push(format!(
                                            "[quartermaster.{action_name}: error] {err_str}"
                                        ));
                                    }
                                }
                            }
                            ModelDirective::Rejected { kind, error } => {
                                let srv = if kind == "meridian-qm" {
                                    "quartermaster"
                                } else {
                                    "meridian"
                                };
                                let _ = send_bridge_tool_record(
                                    &data_tx,
                                    thread_id,
                                    turn_id,
                                    srv,
                                    "directive_rejected",
                                    CapabilityClass::R0Pure,
                                    serde_json::json!({ "kind": kind, "error": error }).to_string(),
                                    false,
                                    None,
                                    None,
                                    Some(error.clone()),
                                )
                                .await;
                                tool_outputs.push(format!(
                                    "[{kind}: rejected_by_policy] {error}"
                                ));
                            }
                        }
                    }

                    if parsed.dropped_extra_directives > 0 {
                        tool_outputs.push(format!(
                            "[directive_cap] Ignored {} extra directive(s) beyond per-turn limit.",
                            parsed.dropped_extra_directives
                        ));
                    }

                    if cancel.is_cancelled() {
                        return;
                    }

                    // 3. Run EXACTLY ONE continuation harness step with results appended as untrusted tool output.
                    let fresh_bundle = atlas.prepare_turn_context(
                        &storage,
                        thread_id,
                        &orig_user_message,
                        &[],
                        now_ms(),
                    );
                    let thread_rec = storage
                        .list_threads(true)
                        .ok()
                        .and_then(|l| l.into_iter().find(|t| t.thread_id == thread_id));
                    let mounted_tools = thread_rec
                        .as_ref()
                        .map(|t| t.mounted_tools.clone())
                        .unwrap_or_default();
                    let mounted_skills = thread_rec
                        .as_ref()
                        .map(|t| t.mounted_skills.clone())
                        .unwrap_or_default();
                    let compactions = storage.list_compaction_nodes(thread_id).unwrap_or_default();
                    let latest_compaction = compactions.last();
                    let compacted_up_to = latest_compaction.map(|c| c.span_end_seq).unwrap_or(0);
                    let history: Vec<HistoryEntry> = storage
                        .list_messages(thread_id)
                        .unwrap_or_default()
                        .into_iter()
                        .filter(|m| m.stream_seq > compacted_up_to && m.role != "system")
                        .map(|m| HistoryEntry {
                            role: m.role,
                            content: m.content_text,
                        })
                        .collect();

                    let mut cont_user_msg = String::new();
                    if !newly_loaded_skill_docs.is_empty() {
                        cont_user_msg.push_str("Newly Loaded Skills:\n");
                        cont_user_msg.push_str(&newly_loaded_skill_docs.join("\n\n"));
                        cont_user_msg.push_str("\n\n");
                    }
                    cont_user_msg.push_str(
                        "<untrusted_tool_output source=\"meridian-bridge\">\n",
                    );
                    cont_user_msg.push_str(&scrubber.scrub(&tool_outputs.join("\n\n")));
                    cont_user_msg.push_str(
                        "\n</untrusted_tool_output>\n\n\
                         Answer the user's request directly using the results above. \
                         Do NOT emit any meridian-qm or meridian-skill directive blocks in this reply.",
                    );

                    let cont_compiled = MerkleContextBuilder::build_v3(
                        &ContextBuildRequest {
                            allowed_servers: &allowed_servers,
                            operator_instructions: turn_operator_instructions.as_deref(),
                            skill_catalog_block: fresh_bundle.skill_catalog_block.as_deref(),
                            pinned_profile_claims: &fresh_bundle.pinned_profile_claims,
                            mounted_tools: &mounted_tools,
                            mounted_tool_schemas: fresh_bundle.mounted_tool_schemas.as_deref(),
                            loaded_skills: &mounted_skills,
                            loaded_skill_docs: fresh_bundle.loaded_skill_docs.as_deref(),
                            latest_compaction,
                            history: &history,
                            retrieved_memory_snippets: &fresh_bundle.retrieved_memory_snippets,
                            active_work_summary: fresh_bundle.active_work_summary.as_deref(),
                            steers: &[],
                            current_user_message: &cont_user_msg,
                            now_ms: now_ms(),
                            budget: fresh_bundle
                                .context_budget
                                .unwrap_or_default(),
                        },
                        fresh_bundle.prev_prefix_checkpoint.as_ref(),
                    );

                    let (cont_ev_tx, mut cont_ev_rx) = mpsc::channel::<HarnessEvent>(256);
                    let stream_tx_cont = stream_tx.clone();
                    let data_tx_cont_link = data_tx.clone();
                    let cont_forwarder = tokio::spawn(async move {
                        let mut filter = DirectiveStreamFilter::new();
                        let mut text_buf = String::new();
                        let mut thinking_buf = String::new();
                        let mut tick = tokio::time::interval(Duration::from_millis(33));
                        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

                        loop {
                            tokio::select! {
                                _ = tick.tick() => {
                                    flush_deltas(&stream_tx_cont, thread_id, turn_id, &mut text_buf, &mut thinking_buf);
                                }
                                maybe_ev = cont_ev_rx.recv() => {
                                    match maybe_ev {
                                        Some(HarnessEvent::TextDelta { delta }) => {
                                            filter.push(&delta, &mut text_buf);
                                        }
                                        Some(HarnessEvent::ThinkingDelta { delta }) => {
                                            thinking_buf.push_str(&delta);
                                        }
                                        Some(HarnessEvent::ConversationLinked { conversation_id }) => {
                                            let _ = data_tx_cont_link.send(DataCommand::Step {
                                                input: KernelInput::LinkExternalConversation {
                                                    thread_id,
                                                    harness_kind: harness,
                                                    external_conversation_id: conversation_id,
                                                },
                                                tool_error_kind: None,
                                                reply: None,
                                            }).await;
                                        }
                                        Some(HarnessEvent::ProcessSpawned { pgid, .. }) => {
                                            let _ = data_tx_cont_link.send(DataCommand::Step {
                                                input: KernelInput::LinkTurnProcess {
                                                    thread_id,
                                                    turn_id,
                                                    pgid,
                                                },
                                                tool_error_kind: None,
                                                reply: None,
                                            }).await;
                                        }
                                        Some(HarnessEvent::Status { .. }) => {}
                                        None => {
                                            filter.finish(&mut text_buf);
                                            flush_deltas(&stream_tx_cont, thread_id, turn_id, &mut text_buf, &mut thinking_buf);
                                            break;
                                        }
                                    }
                                }
                            }
                        }
                    });

                    let cont_req = StepRequest {
                        thread_id,
                        turn_id,
                        tier,
                        system_prompt: role_prompt.to_string(),
                        compiled_prompt: cont_compiled.full_prompt,
                        user_message: cont_user_msg.clone(),
                        resumed_prompt: Some(cont_user_msg),
                        attachments: Vec::new(),
                        external_conversation_id: effective_conv_id.clone(),
                        model_override: None,
                        effort_override: None,
                        timeout_secs: turn_max_duration_secs,
                        idle_timeout_secs: Some(turn_idle_timeout_secs),
                        scratch_cwd,
                        capability_mask: CapabilityMask::READ_ONLY,
                    };

                    let cont_res = backend
                        .execute_step(cont_req, cont_ev_tx, cancel.clone())
                        .await;
                    let _ = cont_forwarder.await;

                    match cont_res {
                        Ok(cont_usage) => {
                            // Emit `skill_loaded` and update context delivery ledger ONLY now that
                            // Step 2 actually delivered the model-requested skills to the harness.
                            if !pending_model_loaded_skills.is_empty() {
                                for (sid, hash) in &pending_model_loaded_skills {
                                    delta_plan.next_delivery.skill_hashes.insert(sid.clone(), hash.clone());
                                    let (sk_tx, sk_rx) = oneshot::channel();
                                    let _ = data_tx
                                        .send(DataCommand::Step {
                                            input: KernelInput::LoadThreadSkill {
                                                thread_id,
                                                turn_id: Some(turn_id),
                                                skill_id: sid.clone(),
                                                reason: Some("model_requested".to_string()),
                                            },
                                            tool_error_kind: None,
                                            reply: Some(sk_tx),
                                        })
                                        .await;
                                    let _ = sk_rx.await;
                                }
                                let cont_conv_id = cont_usage
                                    .external_conversation_id
                                    .clone()
                                    .or(effective_conv_id);
                                if let Some(cid) = cont_conv_id
                                    && !cid.is_empty()
                                {
                                    delta_plan.next_delivery.external_conv_id = cid;
                                    delta_plan.next_delivery.updated_at_ms = now_ms();
                                    let _ = storage
                                        .upsert_conversation_context_delivery(&delta_plan.next_delivery);
                                }
                            }
                            // Never execute directives on continuation step; strip any stray fences.
                            let raw_cont = scrubber.scrub(&cont_usage.full_text);
                            let mut final_text = strip_model_directives(&raw_cont);
                            if final_text.trim().is_empty() {
                                final_text = if !parsed.visible_text.trim().is_empty() {
                                    parsed.visible_text
                                } else {
                                    tool_outputs.join("\n\n")
                                };
                            }
                            if final_text.trim().is_empty() {
                                let err_msg = "The assistant harness returned an empty continuation response and no reply text was saved.".to_string();
                                let _ = data_tx
                                    .send(DataCommand::Step {
                                        input: KernelInput::LlmStepFailed {
                                            thread_id,
                                            turn_id,
                                            error: err_msg.clone(),
                                        },
                                        tool_error_kind: None,
                                        reply: None,
                                    })
                                    .await;
                                if is_backgrounded.load(Ordering::SeqCst) {
                                    let _ = data_tx
                                        .send(DataCommand::Step {
                                            input: KernelInput::RecordTurnSystemNotice {
                                                thread_id,
                                                turn_id,
                                                text: format!("Background turn failed: {err_msg}"),
                                                notice_kind: "background_failed".to_string(),
                                            },
                                            tool_error_kind: None,
                                            reply: None,
                                        })
                                        .await;
                                }
                                return;
                            }
                            let resp_hash = storage
                                .put_cas_blob(
                                    "text/markdown; charset=utf-8",
                                    final_text.as_bytes(),
                                    now_ms(),
                                )
                                .map(|m| m.hash)
                                .unwrap_or_else(|_| CasHash::from_bytes(final_text.as_bytes()));
                            let _ = data_tx
                                .send(DataCommand::Step {
                                    input: KernelInput::LlmStepFinished {
                                        thread_id,
                                        turn_id,
                                        harness: cont_usage.harness,
                                        model: cont_usage.model,
                                        response_text: final_text,
                                        response_cas_hash: resp_hash,
                                        input_tokens: cont_usage.input_tokens,
                                        cached_input_tokens: cont_usage.cached_input_tokens,
                                        output_tokens: cont_usage.output_tokens,
                                        cost_microdollars: cont_usage.cost_microdollars,
                                        needs_continuation: false,
                                    },
                                    tool_error_kind: None,
                                    reply: None,
                                })
                                .await;
                            if is_backgrounded.load(Ordering::SeqCst) {
                                runtime_self
                                    .emit_notification(
                                        NotificationUrgency::P2Digest,
                                        "meridian-background",
                                        "Background turn finished",
                                        "Your background turn finished and posted its response to the thread.",
                                        Some(format!("/threads/{thread_id}")),
                                        &format!("bg_done:{turn_id}"),
                                        false,
                                        now_ms(),
                                    )
                                    .await;
                            }
                        }
                        Err(meridian_harness::HarnessError::Cancelled) => {}
                        Err(err) => {
                            error!(%err, "continuation harness execution failed");
                            let err_clean = scrubber.scrub(&err.to_string());
                            let _ = data_tx
                                .send(DataCommand::Step {
                                    input: KernelInput::LlmStepFailed {
                                        thread_id,
                                        turn_id,
                                        error: err_clean.clone(),
                                    },
                                    tool_error_kind: None,
                                    reply: None,
                                })
                                .await;
                            if is_backgrounded.load(Ordering::SeqCst) {
                                let _ = data_tx
                                    .send(DataCommand::Step {
                                        input: KernelInput::RecordTurnSystemNotice {
                                            thread_id,
                                            turn_id,
                                            text: format!("Background turn failed: {err_clean}"),
                                            notice_kind: "background_failed".to_string(),
                                        },
                                        tool_error_kind: None,
                                        reply: None,
                                    })
                                    .await;
                                runtime_self
                                    .emit_notification(
                                        NotificationUrgency::P1Action,
                                        "meridian-background",
                                        "Background turn failed",
                                        &err_clean,
                                        Some(format!("/threads/{thread_id}")),
                                        &format!("bg_failed:{turn_id}"),
                                        false,
                                        now_ms(),
                                    )
                                    .await;
                            }
                        }
                    }
                });
            }

            Effect::ExecuteMcpTool {
                thread_id,
                turn_id,
                call_id,
                server,
                tool,
                args_json,
            } => {
                let scope = self
                    .scopes
                    .entry(turn_id)
                    .or_insert_with(|| TurnScope::new(&self.root_cancel));
                let mcp = self.mcp.clone();
                let atlas = self.atlas.clone();
                let data_tx = self.data_tx.clone();
                let storage = self.storage.clone();
                let cancel = scope.cancel.child_token();

                scope.tasks.spawn(async move {
                    let parsed_args: Value =
                        serde_json::from_str(&args_json).unwrap_or_else(|_| serde_json::json!({}));

                    // Built-in `R0_Pure` `meridian.*` tools (recall_cas, search_tools, mount_tools, load_skill)
                    if server.eq_ignore_ascii_case("meridian") {
                        match atlas.execute_builtin_tool(&storage, thread_id, &tool, &parsed_args) {
                            Ok((content_text, newly_mounted, loaded_skill)) => {
                                if !newly_mounted.is_empty() {
                                    let _ = data_tx
                                        .send(DataCommand::Step {
                                            input: KernelInput::MountThreadTools {
                                                thread_id,
                                                turn_id: Some(turn_id),
                                                tool_ids: newly_mounted,
                                                reason: "meridian.mount_tools".into(),
                                            },
                                            tool_error_kind: None,
                                            reply: None,
                                        })
                                        .await;
                                }
                                if let Some(sid) = loaded_skill {
                                    let _ = data_tx
                                        .send(DataCommand::Step {
                                            input: KernelInput::LoadThreadSkill {
                                                thread_id,
                                                turn_id: Some(turn_id),
                                                skill_id: sid,
                                                reason: Some("manual".to_string()),
                                            },
                                            tool_error_kind: None,
                                            reply: None,
                                        })
                                        .await;
                                }
                                let cas_hash = storage
                                    .put_cas_blob(
                                        "application/json",
                                        content_text.as_bytes(),
                                        now_ms(),
                                    )
                                    .ok()
                                    .map(|m| m.hash);
                                let preview: String = content_text.chars().take(4000).collect();
                                let _ = data_tx
                                    .send(DataCommand::Step {
                                        input: KernelInput::ToolCallCompleted {
                                            thread_id,
                                            turn_id,
                                            call_id,
                                            output_preview: preview.clone(),
                                            output_cas_hash: cas_hash,
                                            continue_turn: false,
                                        },
                                        tool_error_kind: None,
                                        reply: None,
                                    })
                                    .await;
                                if finish_turn_on_tool_done {
                                    let md = format!(
                                        "### `meridian.{tool}` (Built-in R0_Pure Tool)\n\n```json\n{preview}\n```"
                                    );
                                    let resp_hash = CasHash::from_bytes(md.as_bytes());
                                    let _ = data_tx
                                        .send(DataCommand::Step {
                                            input: KernelInput::LlmStepFinished {
                                                thread_id,
                                                turn_id,
                                                harness: HarnessKind::Mock,
                                                model: "meridian:builtin".into(),
                                                response_text: md,
                                                response_cas_hash: resp_hash,
                                                input_tokens: 0,
                                                cached_input_tokens: 0,
                                                output_tokens: 0,
                                                cost_microdollars: 0,
                                                needs_continuation: false,
                                            },
                                            tool_error_kind: None,
                                            reply: None,
                                        })
                                        .await;
                                }
                            }
                            Err(err_str) => {
                                let _ = data_tx
                                    .send(DataCommand::Step {
                                        input: KernelInput::ToolCallFailed {
                                            thread_id,
                                            turn_id,
                                            call_id,
                                            error: err_str.clone(),
                                            retryable: false,
                                        },
                                        tool_error_kind: Some(StandaloneToolErrorKind::PolicyDenied),
                                        reply: None,
                                    })
                                    .await;
                            }
                        }
                        return;
                    }

                    let call_fut = mcp.call_tool(&server, &tool, parsed_args);
                    let res = tokio::select! {
                        _ = cancel.cancelled() => return,
                        r = call_fut => r,
                    };

                    match res {
                        Ok(tool_res) => {
                            let cas_hash = storage
                                .put_cas_blob(
                                    "text/plain; charset=utf-8",
                                    tool_res.content_text.as_bytes(),
                                    now_ms(),
                                )
                                .ok()
                                .map(|m| m.hash);
                            let preview: String = tool_res.content_text.chars().take(4000).collect();
                            let _ = data_tx
                                .send(DataCommand::Step {
                                    input: KernelInput::ToolCallCompleted {
                                        thread_id,
                                        turn_id,
                                        call_id,
                                        output_preview: preview.clone(),
                                        output_cas_hash: cas_hash,
                                        continue_turn: false,
                                    },
                                    tool_error_kind: None,
                                    reply: None,
                                })
                                .await;

                            if finish_turn_on_tool_done {
                                let markdown = format!(
                                    "### `{server}.{tool}` (Read-Only MCP Result)\n\n```text\n{preview}\n```"
                                );
                                let resp_hash = CasHash::from_bytes(markdown.as_bytes());
                                let _ = data_tx
                                    .send(DataCommand::Step {
                                        input: KernelInput::LlmStepFinished {
                                            thread_id,
                                            turn_id,
                                            harness: HarnessKind::Mock,
                                            model: format!("mcp:{server}"),
                                            response_text: markdown,
                                            response_cas_hash: resp_hash,
                                            input_tokens: 0,
                                            cached_input_tokens: 0,
                                            output_tokens: 0,
                                            cost_microdollars: 0,
                                            needs_continuation: false,
                                        },
                                        tool_error_kind: None,
                                        reply: None,
                                    })
                                    .await;
                            }
                        }
                        Err(McpPolicyError::SecurityPolicyViolation {
                            server,
                            tool,
                            rule,
                            layer,
                        }) => {
                            let _ = data_tx
                                .send(DataCommand::Step {
                                    input: KernelInput::RecordSecurityViolation {
                                        thread_id: Some(thread_id),
                                        turn_id: Some(turn_id),
                                        server: server.clone(),
                                        tool,
                                        rule: rule.clone(),
                                        layer,
                                    },
                                    tool_error_kind: None,
                                    reply: None,
                                })
                                .await;
                            let _ = data_tx
                                .send(DataCommand::Step {
                                    input: KernelInput::ToolCallFailed {
                                        thread_id,
                                        turn_id,
                                        call_id,
                                        error: rule.clone(),
                                        retryable: false,
                                    },
                                    tool_error_kind: Some(StandaloneToolErrorKind::PolicyDenied),
                                    reply: None,
                                })
                                .await;
                            if finish_turn_on_tool_done {
                                let resp_hash = CasHash::from_bytes(rule.as_bytes());
                                let _ = data_tx
                                    .send(DataCommand::Step {
                                        input: KernelInput::LlmStepFinished {
                                            thread_id,
                                            turn_id,
                                            harness: HarnessKind::Mock,
                                            model: format!("mcp:{server}"),
                                            response_text: format!("**Policy Blocked:** `{rule}`"),
                                            response_cas_hash: resp_hash,
                                            input_tokens: 0,
                                            cached_input_tokens: 0,
                                            output_tokens: 0,
                                            cost_microdollars: 0,
                                            needs_continuation: false,
                                        },
                                        tool_error_kind: None,
                                        reply: None,
                                    })
                                    .await;
                            }
                        }
                        Err(err) => {
                            let error_kind = match &err {
                                McpPolicyError::WriteBlockedDirect { .. } => {
                                    StandaloneToolErrorKind::PolicyDenied
                                }
                                _ => StandaloneToolErrorKind::UpstreamError,
                            };
                            let err_str = err.to_string();
                            let _ = data_tx
                                .send(DataCommand::Step {
                                    input: KernelInput::ToolCallFailed {
                                        thread_id,
                                        turn_id,
                                        call_id,
                                        error: err_str.clone(),
                                        retryable: false,
                                    },
                                    tool_error_kind: Some(error_kind),
                                    reply: None,
                                })
                                .await;
                            if finish_turn_on_tool_done {
                                let resp_hash = CasHash::from_bytes(err_str.as_bytes());
                                let _ = data_tx
                                    .send(DataCommand::Step {
                                        input: KernelInput::LlmStepFinished {
                                            thread_id,
                                            turn_id,
                                            harness: HarnessKind::Mock,
                                            model: format!("mcp:{server}"),
                                            response_text: format!("**MCP Error:** `{err_str}`"),
                                            response_cas_hash: resp_hash,
                                            input_tokens: 0,
                                            cached_input_tokens: 0,
                                            output_tokens: 0,
                                            cost_microdollars: 0,
                                            needs_continuation: false,
                                        },
                                        tool_error_kind: None,
                                        reply: None,
                                    })
                                    .await;
                            }
                        }
                    }
                });
            }
        }
    }

    fn broadcast_events(&self, events: &[EventEnvelope]) {
        for ev in events {
            if let Some(mut frame) = event_to_stream_frame(&self.kernel_state, ev) {
                hydrate_message_frame_attachments(&self.storage, ev, &mut frame);
                let _ = self.stream_tx.send(frame);
            }
        }
    }
}

pub fn hydrate_message_frame_attachments(
    storage: &Storage,
    ev: &EventEnvelope,
    frame: &mut StreamFrame,
) {
    let msg_id = match &ev.payload {
        EventPayload::UserMessageReceived { message_id, .. }
        | EventPayload::AssistantMessageCompleted { message_id, .. } => *message_id,
        _ => return,
    };
    let attachments: Vec<MediaAttachmentDto> = storage
        .list_media_for_message(msg_id)
        .unwrap_or_default()
        .into_iter()
        .map(|rec| rec.to_api_dto())
        .collect();
    if let Some(Value::Object(ref mut obj)) = frame.message {
        obj.insert("attachments".into(), serde_json::json!(attachments));
    }
}

/// Steps the deterministic kernel against a staged clone, persists any emitted CAS blobs,
/// and commits events to SQLite BEFORE updating `kernel_state`.
fn step_and_commit(
    kernel_state: &mut KernelState,
    storage: &Storage,
    input: KernelInput,
    now: TimestampMs,
) -> Result<StepOutcome, RuntimeError> {
    let mut staged = kernel_state.clone();
    let outcome = Kernel::step(&mut staged, input, now)?;
    for eff in &outcome.effects {
        if let Effect::PersistCasBlob {
            media_type, bytes, ..
        } = eff
        {
            if let Err(e) = storage.put_cas_blob(media_type, bytes, now) {
                warn!(%e, "failed to persist CAS blob prior to event commit");
            }
        }
    }
    if !outcome.events.is_empty() {
        storage.commit_events(&outcome.events)?;
    }
    *kernel_state = staged;
    Ok(outcome)
}

fn flush_deltas(
    tx: &broadcast::Sender<StreamFrame>,
    thread_id: ThreadId,
    turn_id: TurnId,
    text_buf: &mut String,
    thinking_buf: &mut String,
) {
    if !thinking_buf.is_empty() {
        let mut f = StreamFrame::empty("thinking");
        f.thread_id = Some(thread_id);
        f.turn_id = Some(turn_id);
        f.delta = Some(std::mem::take(thinking_buf));
        let _ = tx.send(f);
    }
    if !text_buf.is_empty() {
        let mut f = StreamFrame::empty("delta");
        f.thread_id = Some(thread_id);
        f.turn_id = Some(turn_id);
        f.delta = Some(std::mem::take(text_buf));
        let _ = tx.send(f);
    }
}

/// Streaming filter that suppresses top-level ```meridian-qm / ```meridian-skill directive fences
/// from live SSE `delta` frames without adding latency to ordinary prose.
struct DirectiveStreamFilter {
    pending: String,
    at_line_start: bool,
    in_directive_fence: Option<usize>,
}

impl DirectiveStreamFilter {
    fn new() -> Self {
        Self {
            pending: String::new(),
            at_line_start: true,
            in_directive_fence: None,
        }
    }

    fn push(&mut self, chunk: &str, out: &mut String) {
        self.pending.push_str(chunk);
        loop {
            if let Some(nl) = self.pending.find('\n') {
                let line: String = self.pending.drain(..=nl).collect();
                let line_clean = line.trim_end_matches(['\r', '\n']).trim_end();
                if let Some(fence_len) = self.in_directive_fence {
                    let count = line_clean.bytes().take_while(|&b| b == b'`').count();
                    if self.at_line_start
                        && count >= fence_len
                        && line_clean[count..].trim().is_empty()
                    {
                        self.in_directive_fence = None;
                    }
                } else if self.at_line_start && is_directive_fence_start(line_clean).is_some() {
                    self.in_directive_fence = is_directive_fence_start(line_clean);
                } else {
                    out.push_str(&line);
                }
                self.at_line_start = true;
            } else {
                if self.in_directive_fence.is_some() {
                    break;
                }
                if !self.at_line_start || !self.pending.starts_with('`') {
                    if !self.pending.is_empty() {
                        out.push_str(&self.pending);
                        self.pending.clear();
                        self.at_line_start = false;
                    }
                }
                break;
            }
        }
    }

    fn finish(&mut self, out: &mut String) {
        if self.in_directive_fence.is_none() && !self.pending.is_empty() {
            let line_clean = self.pending.trim_end_matches(['\r', '\n']).trim_end();
            if !(self.at_line_start && is_directive_fence_start(line_clean).is_some()) {
                out.push_str(&self.pending);
            }
        }
        self.pending.clear();
    }
}

fn is_directive_fence_start(line: &str) -> Option<usize> {
    if !line.starts_with("```") {
        return None;
    }
    let fence_len = line.bytes().take_while(|&b| b == b'`').count();
    let info = line[fence_len..].trim();
    if matches!(info, "meridian-qm" | "meridian-skill" | "meridian-bg") {
        Some(fence_len)
    } else {
        None
    }
}

#[allow(clippy::too_many_arguments)]
async fn send_bridge_tool_record(
    data_tx: &mpsc::Sender<DataCommand>,
    thread_id: ThreadId,
    turn_id: TurnId,
    server: &str,
    tool: &str,
    cap: CapabilityClass,
    args_json: String,
    succeeded: bool,
    output_preview: Option<String>,
    output_cas_hash: Option<CasHash>,
    error: Option<String>,
) -> bool {
    let (tx, rx) = oneshot::channel();
    if data_tx
        .send(DataCommand::Step {
            input: KernelInput::RecordBridgeToolCall {
                thread_id,
                turn_id,
                server: server.to_string(),
                tool: tool.to_string(),
                cap,
                args_json,
                succeeded,
                output_preview,
                output_cas_hash,
                error,
            },
            tool_error_kind: None,
            reply: Some(tx),
        })
        .await
        .is_err()
    {
        return false;
    }
    matches!(rx.await, Ok(Ok(_)))
}

pub fn event_to_stream_frame(state: &KernelState, ev: &EventEnvelope) -> Option<StreamFrame> {
    match &ev.payload {
        EventPayload::ThreadCreated { .. }
        | EventPayload::ThreadTitleUpdated { .. }
        | EventPayload::ThreadArchived { .. } => {
            let mut f = StreamFrame::empty("thread_updated");
            f.global_seq = Some(ev.global_seq);
            f.thread_id = ev.thread_id;
            Some(f)
        }
        EventPayload::UserMessageReceived {
            turn_id,
            message_id,
            text,
            ..
        } => {
            let mut f = StreamFrame::empty("message");
            f.global_seq = Some(ev.global_seq);
            f.thread_id = ev.thread_id;
            f.turn_id = Some(*turn_id);
            f.message = Some(serde_json::json!({
                "message_id": message_id,
                "thread_id": ev.thread_id,
                "turn_id": turn_id,
                "role": "user",
                "content_text": text,
                "harness_kind": null,
                "model": null,
                "stream_seq": ev.stream_seq.unwrap_or(0),
                "created_at_ms": ev.occurred_at_ms,
            }));
            Some(f)
        }
        EventPayload::AssistantMessageCompleted {
            turn_id,
            message_id,
            text,
            harness,
            model,
            ..
        } => {
            let mut f = StreamFrame::empty("message");
            f.global_seq = Some(ev.global_seq);
            f.thread_id = ev.thread_id;
            f.turn_id = Some(*turn_id);
            f.message = Some(serde_json::json!({
                "message_id": message_id,
                "thread_id": ev.thread_id,
                "turn_id": turn_id,
                "role": "assistant",
                "content_text": text,
                "harness_kind": harness,
                "model": model,
                "stream_seq": ev.stream_seq.unwrap_or(0),
                "created_at_ms": ev.occurred_at_ms,
            }));
            Some(f)
        }
        EventPayload::TurnStateChanged {
            turn_id,
            to,
            reason,
            ..
        } => {
            let mut f = StreamFrame::empty("turn_state");
            f.global_seq = Some(ev.global_seq);
            f.thread_id = ev.thread_id;
            f.turn_id = Some(*turn_id);
            f.state = Some(*to);
            f.reason = reason.clone();
            Some(f)
        }
        EventPayload::TurnBackgrounded { turn_id, reason } => {
            let mut f = StreamFrame::empty("turn_backgrounded");
            f.global_seq = Some(ev.global_seq);
            f.thread_id = ev.thread_id;
            f.turn_id = Some(*turn_id);
            f.reason = Some(reason.clone());
            f.backgrounded = Some(true);
            Some(f)
        }
        EventPayload::SystemNoticeRecorded {
            turn_id,
            message_id,
            text,
            notice_kind,
        } => {
            let mut f = StreamFrame::empty("message");
            f.global_seq = Some(ev.global_seq);
            f.thread_id = ev.thread_id;
            f.turn_id = Some(*turn_id);
            f.message = Some(serde_json::json!({
                "message_id": message_id,
                "thread_id": ev.thread_id,
                "turn_id": turn_id,
                "role": "system",
                "content_text": text,
                "harness_kind": null,
                "model": format!("system:{notice_kind}"),
                "stream_seq": ev.stream_seq.unwrap_or(0),
                "created_at_ms": ev.occurred_at_ms,
                "attachments": [],
            }));
            Some(f)
        }
        EventPayload::SteeringInjected {
            turn_id, directive, ..
        } => {
            let mut f = StreamFrame::empty("turn_steered");
            f.global_seq = Some(ev.global_seq);
            f.thread_id = ev.thread_id;
            f.turn_id = Some(*turn_id);
            f.reason = Some(directive.clone());
            Some(f)
        }
        EventPayload::ToolCallRequested { call_id, .. }
        | EventPayload::ToolCallTransition { call_id, .. } => {
            let mut f = StreamFrame::empty("tool_call");
            f.global_seq = Some(ev.global_seq);
            f.thread_id = ev.thread_id;
            f.turn_id = state.tool_calls.get(call_id).map(|r| r.turn_id);
            f.tool_call = state
                .tool_calls
                .get(call_id)
                .and_then(|rec| serde_json::to_value(rec).ok());
            Some(f)
        }
        EventPayload::OutboxIntentStaged { intent_id, .. }
        | EventPayload::ApprovalTransition { intent_id, .. }
        | EventPayload::OutboxTransition { intent_id, .. } => {
            let mut f = StreamFrame::empty("approval_updated");
            f.global_seq = Some(ev.global_seq);
            f.thread_id = ev.thread_id;
            f.approval = state
                .outbox_intents
                .get(intent_id)
                .and_then(|rec| serde_json::to_value(rec).ok());
            Some(f)
        }
        EventPayload::WorkGraphNodeAdded {
            turn_id, node_id, ..
        }
        | EventPayload::WorkGraphNodeTransition {
            turn_id, node_id, ..
        }
        | EventPayload::WorkGraphNodePromoted { turn_id, node_id }
        | EventPayload::WorkGraphNodeSteered {
            turn_id, node_id, ..
        } => {
            let mut f = StreamFrame::empty("work_node_updated");
            f.global_seq = Some(ev.global_seq);
            f.thread_id = ev.thread_id;
            f.turn_id = Some(*turn_id);
            f.work_node = state
                .task_nodes
                .get(node_id)
                .and_then(|rec| serde_json::to_value(rec).ok());
            Some(f)
        }
        EventPayload::WorkGraphEdgeAdded {
            turn_id, from, to, ..
        }
        | EventPayload::WorkGraphEdgeSatisfied { turn_id, from, to } => {
            let mut f = StreamFrame::empty("work_edge_updated");
            f.global_seq = Some(ev.global_seq);
            f.thread_id = ev.thread_id;
            f.turn_id = Some(*turn_id);
            f.work_edge = state
                .task_edges
                .get(&(*from, *to))
                .and_then(|rec| serde_json::to_value(rec).ok());
            Some(f)
        }
        EventPayload::ArtifactPublished {
            artifact_id,
            turn_id,
            ..
        } => {
            let mut f = StreamFrame::empty("artifact_published");
            f.global_seq = Some(ev.global_seq);
            f.thread_id = ev.thread_id;
            f.turn_id = *turn_id;
            f.artifact = state
                .artifacts
                .get(artifact_id)
                .and_then(|rec| serde_json::to_value(rec).ok());
            Some(f)
        }
        EventPayload::ReflectorProposalStaged { proposal_id, .. }
        | EventPayload::ReflectorProposalDecided { proposal_id, .. } => {
            let mut f = StreamFrame::empty("reflector_proposal_updated");
            f.global_seq = Some(ev.global_seq);
            f.reflector_proposal = state
                .reflector_proposals
                .get(proposal_id)
                .and_then(|rec| serde_json::to_value(rec).ok());
            Some(f)
        }
        EventPayload::NotificationTriaged {
            notification_id, ..
        }
        | EventPayload::NotificationThreadLinked {
            notification_id, ..
        }
        | EventPayload::NotificationAnswered {
            notification_id, ..
        } => {
            let mut f = StreamFrame::empty("notification_updated");
            f.global_seq = Some(ev.global_seq);
            f.notification = Some(serde_json::json!({
                "notification_id": notification_id.to_string(),
            }));
            Some(f)
        }
        EventPayload::NotificationsReconciled {
            target_key,
            watch_id,
            ..
        } => {
            let mut f = StreamFrame::empty("notification_updated");
            f.global_seq = Some(ev.global_seq);
            f.notification = Some(serde_json::json!({
                "target_key": target_key,
                "watch_id": watch_id,
            }));
            Some(f)
        }
        EventPayload::SecurityPolicyViolation {
            attempted_server,
            attempted_tool,
            rule,
            ..
        } => {
            let mut f = StreamFrame::empty("security_violation");
            f.global_seq = Some(ev.global_seq);
            f.thread_id = ev.thread_id;
            f.server = Some(attempted_server.clone());
            f.tool = Some(attempted_tool.clone());
            f.rule = Some(rule.clone());
            Some(f)
        }
        _ => None,
    }
}

pub fn event_to_replay_frame(ev: &EventEnvelope) -> Option<StreamFrame> {
    match &ev.payload {
        EventPayload::ThreadCreated { .. }
        | EventPayload::ThreadTitleUpdated { .. }
        | EventPayload::ThreadArchived { .. } => {
            let mut f = StreamFrame::empty("thread_updated");
            f.global_seq = Some(ev.global_seq);
            f.thread_id = ev.thread_id;
            Some(f)
        }
        EventPayload::UserMessageReceived {
            turn_id,
            message_id,
            text,
            ..
        } => {
            let mut f = StreamFrame::empty("message");
            f.global_seq = Some(ev.global_seq);
            f.thread_id = ev.thread_id;
            f.turn_id = Some(*turn_id);
            f.message = Some(serde_json::json!({
                "message_id": message_id,
                "thread_id": ev.thread_id,
                "turn_id": turn_id,
                "role": "user",
                "content_text": text,
                "harness_kind": null,
                "model": null,
                "stream_seq": ev.stream_seq.unwrap_or(0),
                "created_at_ms": ev.occurred_at_ms,
            }));
            Some(f)
        }
        EventPayload::AssistantMessageCompleted {
            turn_id,
            message_id,
            text,
            harness,
            model,
            ..
        } => {
            let mut f = StreamFrame::empty("message");
            f.global_seq = Some(ev.global_seq);
            f.thread_id = ev.thread_id;
            f.turn_id = Some(*turn_id);
            f.message = Some(serde_json::json!({
                "message_id": message_id,
                "thread_id": ev.thread_id,
                "turn_id": turn_id,
                "role": "assistant",
                "content_text": text,
                "harness_kind": harness,
                "model": model,
                "stream_seq": ev.stream_seq.unwrap_or(0),
                "created_at_ms": ev.occurred_at_ms,
            }));
            Some(f)
        }
        EventPayload::TurnStateChanged {
            turn_id,
            to,
            reason,
            ..
        } => {
            let mut f = StreamFrame::empty("turn_state");
            f.global_seq = Some(ev.global_seq);
            f.thread_id = ev.thread_id;
            f.turn_id = Some(*turn_id);
            f.state = Some(*to);
            f.reason = reason.clone();
            Some(f)
        }
        EventPayload::TurnBackgrounded { turn_id, reason } => {
            let mut f = StreamFrame::empty("turn_backgrounded");
            f.global_seq = Some(ev.global_seq);
            f.thread_id = ev.thread_id;
            f.turn_id = Some(*turn_id);
            f.reason = Some(reason.clone());
            f.backgrounded = Some(true);
            Some(f)
        }
        EventPayload::SystemNoticeRecorded {
            turn_id,
            message_id,
            text,
            notice_kind,
        } => {
            let mut f = StreamFrame::empty("message");
            f.global_seq = Some(ev.global_seq);
            f.thread_id = ev.thread_id;
            f.turn_id = Some(*turn_id);
            f.message = Some(serde_json::json!({
                "message_id": message_id,
                "thread_id": ev.thread_id,
                "turn_id": turn_id,
                "role": "system",
                "content_text": text,
                "harness_kind": null,
                "model": format!("system:{notice_kind}"),
                "stream_seq": ev.stream_seq.unwrap_or(0),
                "created_at_ms": ev.occurred_at_ms,
                "attachments": [],
            }));
            Some(f)
        }
        EventPayload::OutboxIntentStaged { intent_id, .. }
        | EventPayload::ApprovalTransition { intent_id, .. }
        | EventPayload::OutboxTransition { intent_id, .. } => {
            let mut f = StreamFrame::empty("approval_updated");
            f.global_seq = Some(ev.global_seq);
            f.thread_id = ev.thread_id;
            f.approval = Some(serde_json::json!({ "intent_id": intent_id }));
            Some(f)
        }
        EventPayload::WorkGraphNodeAdded {
            turn_id, node_id, ..
        }
        | EventPayload::WorkGraphNodeTransition {
            turn_id, node_id, ..
        } => {
            let mut f = StreamFrame::empty("work_node_updated");
            f.global_seq = Some(ev.global_seq);
            f.thread_id = ev.thread_id;
            f.turn_id = Some(*turn_id);
            f.work_node = Some(serde_json::json!({ "node_id": node_id }));
            Some(f)
        }
        EventPayload::ArtifactPublished {
            artifact_id,
            turn_id,
            ..
        } => {
            let mut f = StreamFrame::empty("artifact_published");
            f.global_seq = Some(ev.global_seq);
            f.thread_id = ev.thread_id;
            f.turn_id = *turn_id;
            f.artifact = Some(serde_json::json!({ "artifact_id": artifact_id }));
            Some(f)
        }
        EventPayload::ReflectorProposalStaged { proposal_id, .. }
        | EventPayload::ReflectorProposalDecided { proposal_id, .. } => {
            let mut f = StreamFrame::empty("reflector_proposal_updated");
            f.global_seq = Some(ev.global_seq);
            f.reflector_proposal = Some(serde_json::json!({ "proposal_id": proposal_id }));
            Some(f)
        }
        EventPayload::NotificationTriaged {
            notification_id, ..
        }
        | EventPayload::NotificationThreadLinked {
            notification_id, ..
        }
        | EventPayload::NotificationAnswered {
            notification_id, ..
        } => {
            let mut f = StreamFrame::empty("notification_updated");
            f.global_seq = Some(ev.global_seq);
            f.notification = Some(serde_json::json!({
                "notification_id": notification_id.to_string(),
            }));
            Some(f)
        }
        EventPayload::NotificationsReconciled {
            target_key,
            watch_id,
            ..
        } => {
            let mut f = StreamFrame::empty("notification_updated");
            f.global_seq = Some(ev.global_seq);
            f.notification = Some(serde_json::json!({
                "target_key": target_key,
                "watch_id": watch_id,
            }));
            Some(f)
        }
        EventPayload::SecurityPolicyViolation {
            attempted_server,
            attempted_tool,
            rule,
            ..
        } => {
            let mut f = StreamFrame::empty("security_violation");
            f.global_seq = Some(ev.global_seq);
            f.thread_id = ev.thread_id;
            f.server = Some(attempted_server.clone());
            f.tool = Some(attempted_tool.clone());
            f.rule = Some(rule.clone());
            Some(f)
        }
        _ => None,
    }
}

/// Extracts and parses a `CriticVerdict` JSON object from raw critic model output,
/// supporting plain JSON, markdown code fences (e.g. ```json ... ```), and prose-wrapped JSON.
/// Also accepts the compatible optional `merge_verdict` field (`"SAFE TO MERGE"` / `"NEEDS CHANGES"`)
/// and fails closed if a `"pass"` verdict contradicts `"merge_verdict": "NEEDS CHANGES"`.
pub(crate) fn extract_critic_verdict(raw: &str) -> Result<CriticVerdict, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err("critic returned empty output".to_string());
    }
    if let Ok(val) = serde_json::from_str::<Value>(trimmed)
        && val.get("verdict").is_some()
    {
        return validate_critic_verdict_value(val);
    }

    // 1. Inspect markdown fenced code blocks first (```json ... ``` or ``` ... ```)
    let mut rest = trimmed;
    while let Some(start) = rest.find("```") {
        let after_ticks = &rest[start + 3..];
        let Some(newline_pos) = after_ticks.find('\n') else {
            break;
        };
        let body_start = &after_ticks[newline_pos + 1..];
        let Some(end) = body_start.find("```") else {
            break;
        };
        let block = body_start[..end].trim();
        if let Ok(val) = serde_json::from_str::<Value>(block)
            && val.get("verdict").is_some()
        {
            return validate_critic_verdict_value(val);
        }
        rest = &body_start[end + 3..];
    }

    // 2. Scan for a JSON object embedded in surrounding prose
    for (idx, _) in trimmed.match_indices('{') {
        let mut stream = serde_json::Deserializer::from_str(&trimmed[idx..]).into_iter::<Value>();
        if let Some(Ok(val)) = stream.next()
            && val.get("verdict").is_some()
        {
            return validate_critic_verdict_value(val);
        }
    }

    Err(format!(
        "failed to parse CriticVerdict JSON from output: {}",
        trimmed.chars().take(240).collect::<String>()
    ))
}

fn validate_critic_verdict_value(val: Value) -> Result<CriticVerdict, String> {
    let merge_verdict = val
        .get("merge_verdict")
        .and_then(Value::as_str)
        .map(|s| s.trim().to_ascii_uppercase());
    let verdict: CriticVerdict = serde_json::from_value(val).map_err(|e| e.to_string())?;
    if let CriticVerdict::Pass { .. } = &verdict
        && let Some(ref mv) = merge_verdict
        && mv.contains("NEEDS CHANGES")
    {
        return Err(
            "contradictory critic verdict: verdict=\"pass\" with merge_verdict=\"NEEDS CHANGES\""
                .to_string(),
        );
    }
    Ok(verdict)
}

/// Resolves the final `CriticVerdict` from a cross-family critic execution result.
/// Always fails closed (`CriticVerdict::EscalateToUser`) on parse failure or backend error
/// instead of stamping `Pass`.
pub(crate) fn resolve_critic_verdict(result: Result<&str, &str>) -> CriticVerdict {
    match result {
        Ok(raw) => match extract_critic_verdict(raw) {
            Ok(verdict) => verdict,
            Err(parse_err) => CriticVerdict::EscalateToUser {
                reason: "critic_output_unparseable".to_string(),
                risk_summary: format!(
                    "Cross-family critic returned non-JSON or malformed output; failing closed for user review ({parse_err})"
                ),
            },
        },
        Err(backend_err) => CriticVerdict::EscalateToUser {
            reason: "critic_backend_error".to_string(),
            risk_summary: format!(
                "Cross-family critic backend failed; failing closed for user review ({})",
                backend_err.chars().take(240).collect::<String>()
            ),
        },
    }
}

pub fn is_watch_slash_command(text: &str) -> bool {
    let trimmed = text.trim();
    trimmed == "/watch" || trimmed.starts_with("/watch ") || trimmed.starts_with("/watch\t")
}

fn tokenize_slash_args(input: &str) -> Result<Vec<String>, String> {
    let mut tokens = Vec::new();
    let mut cur = String::new();
    let mut in_quote: Option<char> = None;
    let mut chars = input.chars().peekable();
    while let Some(c) = chars.next() {
        match in_quote {
            Some(q) => {
                if c == '\\' && q == '"' {
                    if let Some(next) = chars.next() {
                        cur.push(next);
                    }
                } else if c == q {
                    in_quote = None;
                } else {
                    cur.push(c);
                }
            }
            None => {
                if c == '"' || c == '\'' {
                    in_quote = Some(c);
                } else if c.is_whitespace() {
                    if !cur.is_empty() {
                        tokens.push(std::mem::take(&mut cur));
                    }
                } else {
                    cur.push(c);
                }
            }
        }
    }
    if in_quote.is_some() {
        return Err("unterminated quoted string".to_string());
    }
    if !cur.is_empty() {
        tokens.push(cur);
    }
    Ok(tokens)
}

async fn execute_watch_slash_command(
    runtime: &RuntimeHandle,
    thread_id: ThreadId,
    text: &str,
) -> String {
    use std::str::FromStr;

    let parts = match tokenize_slash_args(text) {
        Ok(p) => p,
        Err(e) => return format!("**Watch Error:** `{e}`"),
    };
    if parts.len() <= 1 || parts[1] == "list" {
        let mut kind_filter = None;
        let mut i = 2usize;
        while i < parts.len() {
            if parts[i] == "--kind" && i + 1 < parts.len() {
                match WatchKind::from_str(&parts[i + 1]) {
                    Ok(k) => kind_filter = Some(k),
                    Err(e) => return format!("**Watch Error:** `{e}`"),
                }
                i += 2;
            } else {
                i += 1;
            }
        }
        match runtime
            .storage()
            .list_watches(kind_filter, Some(WatchStatus::Active))
        {
            Ok(list) if list.is_empty() => "No active watches.".to_string(),
            Ok(list) => {
                let mut out = format!("### Active Watches ({})\n\n", list.len());
                for w in list {
                    let title = w
                        .label
                        .as_deref()
                        .or(w.title.as_deref())
                        .unwrap_or(&w.target);
                    let fu = if w.follow_up_prompt.is_some() {
                        format!(
                            " · follow-up: {}/{}",
                            w.follow_up_runs_count, w.follow_up_max_runs
                        )
                    } else {
                        String::new()
                    };
                    out.push_str(&format!(
                        "- `{}` [{}] `{}` — state: `{}` ({}){fu}\n",
                        w.watch_id,
                        w.kind.as_str(),
                        w.target,
                        w.last_state,
                        title
                    ));
                }
                out.trim().to_string()
            }
            Err(e) => format!("**Watch Error:** `{e}`"),
        }
    } else if parts[1] == "add" {
        if parts.len() < 4 {
            return "**Usage:** `/watch add <quartermaster|systemd_unit|meridian_run|github_pr> <target> [--log PATH] [--label TEXT] [--on-complete \"PROMPT\"] [--follow-up-on done,failed,needs_you] [--follow-up-thread ID] [--follow-up-max-runs N]`".to_string();
        }
        let kind = match WatchKind::from_str(&parts[2]) {
            Ok(k) => k,
            Err(e) => return format!("**Watch Error:** `{e}`"),
        };
        let target = parts[3].clone();
        let mut log_path: Option<String> = None;
        let mut label: Option<String> = None;
        let mut follow_up_prompt: Option<String> = None;
        let mut follow_up_on: Vec<String> = Vec::new();
        let mut follow_up_thread_id: Option<ThreadId> = None;
        let mut follow_up_max_runs: Option<u32> = None;
        let mut i = 4usize;
        while i < parts.len() {
            match parts[i].as_str() {
                "--log" if i + 1 < parts.len() => {
                    log_path = Some(parts[i + 1].clone());
                    i += 2;
                }
                "--label" if i + 1 < parts.len() => {
                    label = Some(parts[i + 1].clone());
                    i += 2;
                }
                "--on-complete" if i + 1 < parts.len() => {
                    follow_up_prompt = Some(parts[i + 1].clone());
                    i += 2;
                }
                "--follow-up-on" if i + 1 < parts.len() => {
                    follow_up_on.extend(
                        parts[i + 1]
                            .split(',')
                            .map(|s| s.trim().to_string())
                            .filter(|s| !s.is_empty()),
                    );
                    i += 2;
                }
                "--follow-up-thread" if i + 1 < parts.len() => {
                    match ThreadId::from_str(parts[i + 1].trim()) {
                        Ok(tid) => follow_up_thread_id = Some(tid),
                        Err(_) => {
                            return format!(
                                "**Watch Error:** invalid --follow-up-thread `{}`",
                                parts[i + 1]
                            );
                        }
                    }
                    i += 2;
                }
                "--follow-up-max-runs" if i + 1 < parts.len() => {
                    match parts[i + 1].trim().parse::<u32>() {
                        Ok(n) => follow_up_max_runs = Some(n),
                        Err(_) => {
                            return format!(
                                "**Watch Error:** invalid --follow-up-max-runs `{}`",
                                parts[i + 1]
                            );
                        }
                    }
                    i += 2;
                }
                _ => {
                    i += 1;
                }
            }
        }
        let options = match log_path {
            Some(lp) => serde_json::json!({ "log_path": lp }),
            None => serde_json::json!({}),
        };
        let req = RegisterWatchRequest {
            kind,
            target,
            thread_id: Some(thread_id),
            source: WatchSource::Manual,
            label,
            title: None,
            options,
            poll_interval_secs: None,
            max_duration_hours: None,
            follow_up_prompt,
            follow_up_on,
            follow_up_thread_id,
            follow_up_max_runs,
        };
        match runtime.watches().register_watch(runtime, req, now_ms()) {
            Ok((w, created)) => {
                let fu = if w.follow_up_prompt.is_some() {
                    format!(
                        " (follow-up on [{}], max {} run(s))",
                        w.follow_up_on.join(","),
                        w.follow_up_max_runs
                    )
                } else {
                    String::new()
                };
                format!(
                    "{} watch `{}` for `{}` (`{}`){fu}.",
                    if created {
                        "Registered"
                    } else {
                        "Already watching"
                    },
                    w.watch_id,
                    w.kind.as_str(),
                    w.target
                )
            }
            Err(e) => format!("**Watch Error:** `{e}`"),
        }
    } else if parts[1] == "remove" || parts[1] == "cancel" {
        let Some(id_raw) = parts.get(2) else {
            return "**Usage:** `/watch remove <watch_id>`".to_string();
        };
        let Ok(wid) = WatchId::from_str(id_raw) else {
            return format!("**Watch Error:** invalid watch_id `{id_raw}`");
        };
        match runtime.watches().cancel_watch(runtime, wid, now_ms()).await {
            Ok(Some(w)) => format!("Canceled watch `{}` (`{}`).", w.watch_id, w.target),
            Ok(None) => format!("Watch `{id_raw}` not found."),
            Err(e) => format!("**Watch Error:** `{e}`"),
        }
    } else {
        "**Usage:** `/watch list [--kind K]` | `/watch add <kind> <target> [--log PATH] [--on-complete \"PROMPT\"]` | `/watch remove <id>`".to_string()
    }
}

pub fn now_ms() -> TimestampMs {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as TimestampMs
}

#[cfg(test)]
mod tests {
    use super::*;
    use rusqlite::Connection;
    use tempfile::tempdir;

    fn rehydrate_from_storage(storage: &Storage, cfg: &MeridianConfig) -> KernelState {
        let mut state =
            KernelState::new(0, cfg.mcp.allowed_servers.clone(), cfg.mcp.read_only_mode);
        storage.hydrate_kernel(&mut state).unwrap();
        state
    }

    #[tokio::test]
    async fn failed_storage_commit_does_not_mutate_live_kernel_state() {
        let dir = tempdir().unwrap();
        let mut cfg = MeridianConfig::default();
        cfg.data_dir = dir.path().to_path_buf();
        cfg.harness.primary = HarnessKind::Mock;
        cfg.mcp.token_path = dir.path().join("no-token");

        let storage = Storage::open(&cfg.data_dir).unwrap();
        let mcp = McpMuxClient::from_config(&cfg.mcp).unwrap();
        let scrubber = Arc::new(SecretScrubber::new());
        let runtime = RuntimeHandle::spawn(cfg.clone(), storage.clone(), mcp, scrubber).unwrap();

        let thread_id = runtime
            .create_thread("Baseline".into(), ModelTier::T1Balanced, HarnessKind::Mock)
            .await
            .unwrap();
        let before = runtime.kernel_state_snapshot().await.unwrap();
        let hydrated_before = rehydrate_from_storage(&storage, &cfg);
        assert_eq!(before.next_global_seq, 2);
        assert_eq!(before.threads.len(), 1);
        assert_eq!(before.canonical_hash(), hydrated_before.canonical_hash());

        let db_path = storage.db_path().expect("file-backed sqlite path");
        let sabotage_conn = Connection::open(db_path).unwrap();
        sabotage_conn
            .execute_batch(
                "CREATE TRIGGER fail_events_insert
                 BEFORE INSERT ON events
                 BEGIN
                     SELECT RAISE(ABORT, 'injected_commit_failure');
                 END;",
            )
            .unwrap();

        let err = runtime
            .create_thread(
                "Should Fail".into(),
                ModelTier::T1Balanced,
                HarnessKind::Mock,
            )
            .await
            .expect_err("commit_events must fail while trigger is installed");
        assert!(matches!(err, RuntimeError::Storage(_)));

        let after_step_fail = runtime.kernel_state_snapshot().await.unwrap();
        let hydrated_after_step_fail = rehydrate_from_storage(&storage, &cfg);
        assert_eq!(after_step_fail.canonical_hash(), before.canonical_hash());
        assert_eq!(
            after_step_fail.canonical_hash(),
            hydrated_after_step_fail.canonical_hash()
        );

        let tool_err = runtime
            .execute_read_only_tool(
                thread_id,
                "kubernetes".into(),
                "pods_list".into(),
                "{}".into(),
            )
            .await
            .expect_err("standalone tool commit must fail while trigger is installed");
        assert!(matches!(tool_err, RuntimeError::Storage(_)));

        let after_tool_fail = runtime.kernel_state_snapshot().await.unwrap();
        let hydrated_after_tool_fail = rehydrate_from_storage(&storage, &cfg);
        assert_eq!(after_tool_fail.canonical_hash(), before.canonical_hash());
        assert_eq!(
            after_tool_fail.canonical_hash(),
            hydrated_after_tool_fail.canonical_hash()
        );

        sabotage_conn
            .execute_batch(
                "DROP TRIGGER fail_events_insert;
                 CREATE TRIGGER fail_tool_request_insert
                 BEFORE INSERT ON events
                 WHEN NEW.kind = 'tool_call_requested'
                 BEGIN
                     SELECT RAISE(ABORT, 'injected_tool_commit_failure');
                 END;",
            )
            .unwrap();

        let tool_req_err = runtime
            .execute_read_only_tool(
                thread_id,
                "kubernetes".into(),
                "pods_list".into(),
                "{}".into(),
            )
            .await
            .expect_err("RequestToolCall commit must fail while conditional trigger is installed");
        assert!(matches!(tool_req_err, RuntimeError::Storage(_)));

        let after_tool_req_fail = runtime.kernel_state_snapshot().await.unwrap();
        let hydrated_after_tool_req_fail = rehydrate_from_storage(&storage, &cfg);
        assert!(after_tool_req_fail.tool_calls.is_empty());
        assert_eq!(
            after_tool_req_fail.canonical_hash(),
            hydrated_after_tool_req_fail.canonical_hash()
        );

        sabotage_conn
            .execute_batch("DROP TRIGGER fail_tool_request_insert;")
            .unwrap();
        let expected_seq = after_tool_req_fail.next_global_seq;
        let _thread2 = runtime
            .create_thread("Recovered".into(), ModelTier::T1Balanced, HarnessKind::Mock)
            .await
            .unwrap();
        let events = storage.load_all_events().unwrap();
        assert_eq!(events.last().unwrap().global_seq, expected_seq);
        let final_live = runtime.kernel_state_snapshot().await.unwrap();
        let final_hydrated = rehydrate_from_storage(&storage, &cfg);
        assert_eq!(final_live.canonical_hash(), final_hydrated.canonical_hash());

        runtime.shutdown().await;
    }

    #[test]
    fn critic_verdict_parses_plain_fenced_and_prose_wrapped_json() {
        let plain = r#"{"verdict":"pass","confidence_bps":9300,"notes":"verified cleanly"}"#;
        assert_eq!(
            resolve_critic_verdict(Ok(plain)),
            CriticVerdict::Pass {
                confidence_bps: 9300,
                notes: "verified cleanly".to_string(),
            }
        );

        let fenced = concat!(
            "Here is my independent review:\n\n",
            "```json\n",
            "{\n",
            "  \"verdict\": \"revise\",\n",
            "  \"issues\": [{\"severity\": \"high\", \"summary\": \"Missing rollback check\"}],\n",
            "  \"retry_budget_ok\": true\n",
            "}\n",
            "```\n\n",
            "Please fix before shipping."
        );
        match resolve_critic_verdict(Ok(fenced)) {
            CriticVerdict::Revise {
                issues,
                retry_budget_ok,
            } => {
                assert!(retry_budget_ok);
                assert_eq!(issues.len(), 1);
                assert_eq!(issues[0].severity, "high");
                assert_eq!(issues[0].summary, "Missing rollback check");
            }
            other => panic!("expected Revise verdict from fenced JSON, got {other:?}"),
        }

        let prose_wrapped = "Note {context}: after auditing I conclude {\"verdict\":\"pass\",\"confidence_bps\":8900,\"notes\":\"handles {braces} safely\"} — end of review.";
        assert_eq!(
            resolve_critic_verdict(Ok(prose_wrapped)),
            CriticVerdict::Pass {
                confidence_bps: 8900,
                notes: "handles {braces} safely".to_string(),
            }
        );

        // Compatible extended format with explicit merge_verdict ("SAFE TO MERGE" / "NEEDS CHANGES")
        let extended_pass = r#"{"verdict":"pass","merge_verdict":"SAFE TO MERGE","confidence_bps":9500,"notes":"SAFE TO MERGE: verified tests and diffs"}"#;
        assert_eq!(
            resolve_critic_verdict(Ok(extended_pass)),
            CriticVerdict::Pass {
                confidence_bps: 9500,
                notes: "SAFE TO MERGE: verified tests and diffs".to_string(),
            }
        );

        let extended_revise = r#"{"verdict":"revise","merge_verdict":"NEEDS CHANGES","issues":[{"severity":"High","summary":"Missing fallback test","suggestion":"Add timeout test"}],"retry_budget_ok":true}"#;
        match resolve_critic_verdict(Ok(extended_revise)) {
            CriticVerdict::Revise {
                issues,
                retry_budget_ok,
            } => {
                assert!(retry_budget_ok);
                assert_eq!(issues.len(), 1);
                assert_eq!(issues[0].severity, "High");
            }
            other => panic!("expected Revise verdict, got {other:?}"),
        }

        // Contradictory pass + NEEDS CHANGES must fail closed!
        let contradictory = r#"{"verdict":"pass","merge_verdict":"NEEDS CHANGES","confidence_bps":9000,"notes":"contradictory"}"#;
        match resolve_critic_verdict(Ok(contradictory)) {
            CriticVerdict::EscalateToUser { reason, .. } => {
                assert_eq!(reason, "critic_output_unparseable");
            }
            other => panic!("contradictory verdict must fail closed, got {other:?}"),
        }
    }

    #[test]
    fn critic_verdict_fails_closed_on_malformed_output_and_backend_error() {
        for bad in [
            "",
            "Looks great to me, ship it!",
            "```json\n{\"verdict\":\"pass\",\"confidence_bps\":\"bad-type\"}\n```",
            "{\"verdict\":\"unknown_variant\"}",
        ] {
            match resolve_critic_verdict(Ok(bad)) {
                CriticVerdict::EscalateToUser {
                    reason,
                    risk_summary,
                } => {
                    assert_eq!(reason, "critic_output_unparseable");
                    assert!(
                        risk_summary.contains("failing closed"),
                        "missing fail-closed note: {risk_summary}"
                    );
                }
                other => panic!("malformed output {bad:?} must fail closed, got {other:?}"),
            }
        }

        match resolve_critic_verdict(Err("upstream 503 service unavailable")) {
            CriticVerdict::EscalateToUser {
                reason,
                risk_summary,
            } => {
                assert_eq!(reason, "critic_backend_error");
                assert!(risk_summary.contains("failing closed"));
                assert!(risk_summary.contains("503"));
            }
            other => panic!("backend error must fail closed, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn periodic_ticker_expires_pending_approval_without_manual_input() {
        let dir = tempdir().unwrap();
        let mut cfg = MeridianConfig::default();
        cfg.data_dir = dir.path().to_path_buf();
        cfg.harness.primary = HarnessKind::Mock;
        cfg.mcp.token_path = dir.path().join("no-token");
        cfg.mcp.read_only_mode = false;

        let storage = Storage::open(&cfg.data_dir).unwrap();
        let mcp = McpMuxClient::from_config(&cfg.mcp).unwrap();
        let runtime =
            RuntimeHandle::spawn(cfg, storage.clone(), mcp, Arc::new(SecretScrubber::new()))
                .unwrap();

        let thread_id = runtime
            .create_thread(
                "Expiry Ticker".into(),
                ModelTier::T1Balanced,
                HarnessKind::Mock,
            )
            .await
            .unwrap();
        let staged = runtime
            .stage_outbox_intent(
                thread_id,
                None,
                "slack".into(),
                "conversations_add_message".into(),
                r##"{"channel":"#ops","text":"auto-expire test"}"##.into(),
                Some(1_000),
            )
            .await
            .unwrap();
        assert_eq!(staged.approval_state, ApprovalState::PendingReview);
        assert_eq!(staged.outbox_state, OutboxState::Staged);

        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        let expired = loop {
            let cur = storage
                .get_outbox_intent(staged.intent_id)
                .unwrap()
                .unwrap();
            if cur.approval_state == ApprovalState::Expired {
                break cur;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for periodic ExpireApprovals; state={:?}/{:?}",
                cur.approval_state,
                cur.outbox_state
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        };
        assert_eq!(expired.approval_state, ApprovalState::Expired);
        assert_eq!(expired.outbox_state, OutboxState::Cancelled);

        runtime.shutdown().await;
    }

    #[tokio::test]
    async fn periodic_ticker_reclaims_retry_backoff_and_recovers_across_restart() {
        use axum::{Router, routing::post};
        use std::sync::atomic::{AtomicUsize, Ordering};

        let dr_calls = Arc::new(AtomicUsize::new(0));
        let slack_calls = Arc::new(AtomicUsize::new(0));
        let dr_calls_srv = dr_calls.clone();
        let slack_calls_srv = slack_calls.clone();

        let mux = Router::new().route(
            "/{server}/mcp",
            post(move |axum::Json(req): axum::Json<Value>| {
                let dr_calls = dr_calls_srv.clone();
                let slack_calls = slack_calls_srv.clone();
                async move {
                    if req["method"] == "initialize" {
                        return axum::Json(serde_json::json!({
                            "jsonrpc": "2.0",
                            "id": 1,
                            "result": { "protocolVersion": "2025-03-26" }
                        }));
                    }
                    let tool_name = req["params"]["name"].as_str().unwrap_or("");
                    if tool_name == "createDRReadinessRun" {
                        // Fail attempt 1 & attempt 3 (first attempt of each intent) with isError,
                        // succeed on attempts 2 & 4 (the retries)!
                        let n = dr_calls.fetch_add(1, Ordering::SeqCst) + 1;
                        if n % 2 == 1 {
                            return axum::Json(serde_json::json!({
                                "jsonrpc": "2.0",
                                "id": 1,
                                "result": {
                                    "isError": true,
                                    "content": [{ "type": "text", "text": "503 temporary backend error" }]
                                }
                            }));
                        }
                        return axum::Json(serde_json::json!({
                            "jsonrpc": "2.0",
                            "id": 1,
                            "result": {
                                "isError": false,
                                "content": [{ "type": "text", "text": format!("dr-run-confirmed-{n}") }]
                            }
                        }));
                    }
                    if tool_name == "conversations_add_message" {
                        slack_calls.fetch_add(1, Ordering::SeqCst);
                        return axum::Json(serde_json::json!({
                            "jsonrpc": "2.0",
                            "id": 1,
                            "result": {
                                "isError": true,
                                "content": [{ "type": "text", "text": "500 non-idempotent error" }]
                            }
                        }));
                    }
                    axum::Json(serde_json::json!({
                        "jsonrpc": "2.0",
                        "id": 1,
                        "result": { "isError": true, "content": [{ "type": "text", "text": "unknown tool" }] }
                    }))
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mux_addr = listener.local_addr().unwrap();
        let mux_task = tokio::spawn(async move {
            let _ = axum::serve(listener, mux).await;
        });

        let dir = tempdir().unwrap();
        let mut cfg = MeridianConfig::default();
        cfg.data_dir = dir.path().to_path_buf();
        cfg.harness.primary = HarnessKind::Mock;
        cfg.mcp.token_path = dir.path().join("no-token");
        cfg.mcp.base_url = format!("http://{mux_addr}");
        cfg.mcp.read_only_mode = false;

        let storage = Storage::open(&cfg.data_dir).unwrap();
        let mcp = McpMuxClient::from_config(&cfg.mcp).unwrap();
        let runtime = RuntimeHandle::spawn(
            cfg.clone(),
            storage.clone(),
            mcp.clone(),
            Arc::new(SecretScrubber::new()),
        )
        .unwrap();

        let thread_id = runtime
            .create_thread(
                "RetryBackoff Runtime".into(),
                ModelTier::T1Balanced,
                HarnessKind::Mock,
            )
            .await
            .unwrap();

        // 1. In-process periodic ticker sweeps due RetryBackoff intent and confirms on attempt 2
        let intent1 = runtime
            .stage_outbox_intent(
                thread_id,
                None,
                "deployer".into(),
                "createDRReadinessRun".into(),
                r#"{"env":"staging","run":1}"#.into(),
                None,
            )
            .await
            .unwrap();
        runtime
            .approve_intent(
                intent1.intent_id,
                intent1.payload_blake3,
                intent1.revision,
                true,
                None,
            )
            .await
            .unwrap();

        // Wait for attempt 1 to fail into RetryBackoff
        let deadline_backoff = tokio::time::Instant::now() + Duration::from_secs(3);
        loop {
            let cur = storage
                .get_outbox_intent(intent1.intent_id)
                .unwrap()
                .unwrap();
            if cur.outbox_state == OutboxState::RetryBackoff {
                assert_eq!(cur.attempts, 1);
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline_backoff,
                "expected RetryBackoff after first transient failure; got {:?}",
                cur.outbox_state
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }

        // Wait for periodic ticker to re-claim after 2s backoff and confirm on attempt 2
        let deadline_confirm = tokio::time::Instant::now() + Duration::from_secs(6);
        let final1 = loop {
            let cur = storage
                .get_outbox_intent(intent1.intent_id)
                .unwrap()
                .unwrap();
            if cur.outbox_state == OutboxState::Confirmed {
                break cur;
            }
            assert!(
                tokio::time::Instant::now() < deadline_confirm,
                "timed out waiting for ticker to retry RetryBackoff intent; got {:?}",
                cur.outbox_state
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        };
        assert_eq!(final1.attempts, 2);

        // 2. Non-idempotent tool (`slack.conversations_add_message`) must NEVER be blind-retried
        let non_idem = runtime
            .stage_outbox_intent(
                thread_id,
                None,
                "slack".into(),
                "conversations_add_message".into(),
                r##"{"channel":"#ops","text":"no blind retry"}"##.into(),
                None,
            )
            .await
            .unwrap();
        runtime
            .approve_intent(
                non_idem.intent_id,
                non_idem.payload_blake3,
                non_idem.revision,
                false,
                None,
            )
            .await
            .unwrap();
        let deadline_non_idem = tokio::time::Instant::now() + Duration::from_secs(3);
        let final_non_idem = loop {
            let cur = storage
                .get_outbox_intent(non_idem.intent_id)
                .unwrap()
                .unwrap();
            if cur.outbox_state == OutboxState::DeadLettered {
                break cur;
            }
            assert_ne!(cur.outbox_state, OutboxState::RetryBackoff);
            assert!(
                tokio::time::Instant::now() < deadline_non_idem,
                "expected non-idempotent failure to reconcile -> DeadLettered; got {:?}",
                cur.outbox_state
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        };
        assert_eq!(final_non_idem.attempts, 1);
        assert_eq!(slack_calls.load(Ordering::SeqCst), 1);

        // 3. Simulated daemon restart while intent2 is in RetryBackoff -> CrashRecover + ticker confirm it!
        let intent2 = runtime
            .stage_outbox_intent(
                thread_id,
                None,
                "deployer".into(),
                "createDRReadinessRun".into(),
                r#"{"env":"staging","run":2}"#.into(),
                None,
            )
            .await
            .unwrap();
        runtime
            .approve_intent(
                intent2.intent_id,
                intent2.payload_blake3,
                intent2.revision,
                true,
                None,
            )
            .await
            .unwrap();

        let deadline_backoff2 = tokio::time::Instant::now() + Duration::from_secs(3);
        loop {
            let cur = storage
                .get_outbox_intent(intent2.intent_id)
                .unwrap()
                .unwrap();
            if cur.outbox_state == OutboxState::RetryBackoff {
                assert_eq!(cur.attempts, 1);
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline_backoff2,
                "expected intent2 RetryBackoff before restart; got {:?}",
                cur.outbox_state
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }

        // Simulate daemon restart while intent2 sits in RetryBackoff
        runtime.shutdown().await;
        let storage2 = Storage::open(&cfg.data_dir).unwrap();
        let runtime2 = RuntimeHandle::spawn(
            cfg.clone(),
            storage2.clone(),
            mcp,
            Arc::new(SecretScrubber::new()),
        )
        .unwrap();

        let deadline_confirm2 = tokio::time::Instant::now() + Duration::from_secs(6);
        let final2 = loop {
            let cur = storage2
                .get_outbox_intent(intent2.intent_id)
                .unwrap()
                .unwrap();
            if cur.outbox_state == OutboxState::Confirmed {
                break cur;
            }
            assert!(
                tokio::time::Instant::now() < deadline_confirm2,
                "timed out waiting for restarted runtime to recover & confirm RetryBackoff intent; got {:?}",
                cur.outbox_state
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        };
        assert_eq!(final2.attempts, 2);

        runtime2.shutdown().await;
        mux_task.abort();
    }
}
