use meridian_harness::{HarnessEvent, HarnessRouter, StepRequest};
use meridian_kernel::{Effect, Kernel, KernelError, KernelInput, KernelState, StepOutcome};
use meridian_mcp::{McpMuxClient, McpPolicyError, classify_tool_capability};
use meridian_storage::Storage;
use meridian_types::{
    BudgetEnvelope, CallId, CasHash, EventEnvelope, EventPayload, HarnessKind, MeridianConfig,
    ModelTier, SecretScrubber, SecurityLayer, ThreadId, TimestampMs, TurnId, TurnState,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use thiserror::Error;
use tokio::sync::{broadcast, mpsc, oneshot};
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;
use tracing::{error, info, warn};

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
    pub server: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tool: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rule: Option<String>,
}

#[derive(Debug, Error)]
pub enum RuntimeError {
    #[error("kernel error: {0}")]
    Kernel(#[from] KernelError),
    #[error("storage error: {0}")]
    Storage(#[from] meridian_storage::StorageError),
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
    SteerTurn {
        thread_id: ThreadId,
        directive: String,
        preemptive: bool,
        reply: oneshot::Sender<Result<(), RuntimeError>>,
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
    RunStandaloneTool {
        thread_id: ThreadId,
        server: String,
        tool: String,
        args_json: String,
        reply: oneshot::Sender<Result<StandaloneToolOutcome, RuntimeError>>,
    },
    #[cfg(test)]
    SnapshotKernelState {
        reply: oneshot::Sender<KernelState>,
    },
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
    pub output: Option<String>,
    pub error: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error_kind: Option<StandaloneToolErrorKind>,
}

/// Structured concurrency scope owning every async effect spawned for a single turn.
struct TurnScope {
    cancel: CancellationToken,
    tasks: JoinSet<()>,
}

impl TurnScope {
    fn new(parent: &CancellationToken) -> Self {
        Self {
            cancel: parent.child_token(),
            tasks: JoinSet::new(),
        }
    }

    async fn cancel_and_reap(mut self) {
        self.cancel.cancel();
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
    harness_router: HarnessRouter,
    config: Arc<MeridianConfig>,
}

impl RuntimeHandle {
    pub fn spawn(
        config: MeridianConfig,
        storage: Storage,
        mcp: McpMuxClient,
        scrubber: Arc<SecretScrubber>,
    ) -> Result<Self, RuntimeError> {
        let harness_router = HarnessRouter::from_config(&config.harness, scrubber.clone());
        let mut kernel_state = KernelState::new(
            now_ms() as u64,
            config.mcp.allowed_servers.clone(),
            config.mcp.read_only_mode,
        );
        let replayed = storage.hydrate_kernel(&mut kernel_state)?;
        info!(replayed_events = replayed, "hydrated deterministic kernel from SQLite WAL");

        // Crash recovery: cleanly interrupt any in-flight turns left from a prior crash
        let rec = step_and_commit(&mut kernel_state, &storage, KernelInput::CrashRecover, now_ms())?;
        if !rec.events.is_empty() {
            info!(
                recovered_events = rec.events.len(),
                "recovered in-flight turns after restart"
            );
        }

        let (control_tx, control_rx) = mpsc::channel::<ControlCommand>(64);
        let (data_tx, data_rx) = mpsc::channel::<DataCommand>(512);
        let (stream_tx, _) = broadcast::channel::<StreamFrame>(1024);

        let config_arc = Arc::new(config);
        let scratch_dir = config_arc.data_dir.join("scratch");
        let _ = std::fs::create_dir_all(&scratch_dir);

        let handle = Self {
            control_tx: control_tx.clone(),
            data_tx: data_tx.clone(),
            stream_tx: stream_tx.clone(),
            storage: storage.clone(),
            mcp: mcp.clone(),
            harness_router: harness_router.clone(),
            config: config_arc.clone(),
        };

        let actor = RuntimeActor {
            kernel_state,
            storage,
            mcp,
            harness_router,
            scrubber,
            config: config_arc,
            scratch_dir,
            control_rx,
            data_rx,
            data_tx,
            stream_tx,
            root_cancel: CancellationToken::new(),
            scopes: HashMap::new(),
            pending_standalone_tools: HashMap::new(),
        };

        tokio::spawn(actor.run());
        Ok(handle)
    }

    pub fn storage(&self) -> &Storage {
        &self.storage
    }

    pub fn mcp(&self) -> &McpMuxClient {
        &self.mcp
    }

    pub fn harness_router(&self) -> &HarnessRouter {
        &self.harness_router
    }

    pub fn config(&self) -> &MeridianConfig {
        &self.config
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

    pub async fn submit_user_message(
        &self,
        thread_id: ThreadId,
        text: String,
        harness_override: Option<HarnessKind>,
        device_id: String,
    ) -> Result<TurnId, RuntimeError> {
        let events = self
            .send_data(KernelInput::SubmitUserMessage {
                thread_id,
                text,
                attachment_hashes: Vec::new(),
                budget: BudgetEnvelope::default(),
                device_id,
                harness_override,
            })
            .await?;
        for ev in events {
            if let EventPayload::UserMessageReceived { turn_id, .. } = ev.payload {
                return Ok(turn_id);
            }
        }
        Err(RuntimeError::Closed)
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
}

struct RuntimeActor {
    kernel_state: KernelState,
    storage: Storage,
    mcp: McpMuxClient,
    harness_router: HarnessRouter,
    scrubber: Arc<SecretScrubber>,
    config: Arc<MeridianConfig>,
    scratch_dir: PathBuf,
    control_rx: mpsc::Receiver<ControlCommand>,
    data_rx: mpsc::Receiver<DataCommand>,
    data_tx: mpsc::Sender<DataCommand>,
    stream_tx: broadcast::Sender<StreamFrame>,
    root_cancel: CancellationToken,
    scopes: HashMap<TurnId, TurnScope>,
    pending_standalone_tools: HashMap<CallId, oneshot::Sender<Result<StandaloneToolOutcome, RuntimeError>>>,
}

impl RuntimeActor {
    async fn run(mut self) {
        loop {
            // Dual-Lane Mailbox: `biased;` guarantees control signals ALWAYS preempt data streams.
            tokio::select! {
                biased;
                Some(ctrl) = self.control_rx.recv() => {
                    match ctrl {
                        ControlCommand::CancelTurn { thread_id, reason, reply } => {
                            let res = self.handle_cancel(thread_id, reason).await;
                            let _ = reply.send(res);
                        }
                        ControlCommand::SteerTurn { thread_id, directive, preemptive, reply } => {
                            let res = self.handle_steer(thread_id, directive, preemptive).await;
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
                        DataCommand::RunStandaloneTool { thread_id, server, tool, args_json, reply } => {
                            self.handle_standalone_tool(thread_id, server, tool, args_json, reply).await;
                        }
                        #[cfg(test)]
                        DataCommand::SnapshotKernelState { reply } => {
                            let _ = reply.send(self.kernel_state.clone());
                        }
                    }
                }
                else => break,
            }
        }
    }

    async fn handle_cancel(&mut self, thread_id: ThreadId, reason: String) -> Result<(), RuntimeError> {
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

    /// Executes a direct read-only MCP tool call through the Kernel Tool Call FSM so policy checks,
    /// admitter exclusion, W2 blocking, and audit events are identical to agent-initiated tool calls.
    async fn handle_standalone_tool(
        &mut self,
        thread_id: ThreadId,
        server: String,
        tool: String,
        args_json: String,
        reply: oneshot::Sender<Result<StandaloneToolOutcome, RuntimeError>>,
    ) {
        // Use active turn if one is running, otherwise open a lightweight tool turn on this thread
        let mut created_ephemeral_turn: Option<TurnId> = None;
        let turn_id = match self
            .kernel_state
            .threads
            .get(&thread_id)
            .and_then(|t| t.active_turn_id)
        {
            Some(tid) => tid,
            None => {
                // Start a short tool-only turn via commit-safe Kernel::step without invoking LLM harness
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

        // If denied (admitter or Sprint 1 W2 block), close ephemeral turn and return policy denial immediately
        let mut dispatched_call: Option<CallId> = None;
        let mut denial_reason: Option<String> = None;
        let mut call_id_opt: Option<CallId> = None;
        for ev in &outcome.events {
            if let EventPayload::ToolCallTransition {
                call_id, to, error, ..
            } = &ev.payload
            {
                call_id_opt = Some(*call_id);
                if *to == meridian_types::ToolState::Dispatched {
                    dispatched_call = Some(*call_id);
                } else if *to == meridian_types::ToolState::Denied {
                    denial_reason = error.clone();
                }
            }
        }

        if let Some(call_id) = dispatched_call {
            self.pending_standalone_tools.insert(call_id, reply);
            for eff in outcome.effects {
                self.dispatch_effect(eff, created_ephemeral_turn.is_some())
                    .await;
            }
        } else {
            // Policy denied (e.g. admitter or W2 write blocked cleanly in Sprint 1)
            if let Some(etid) = created_ephemeral_turn {
                let msg = denial_reason
                    .clone()
                    .unwrap_or_else(|| "Tool blocked by Meridian Sprint 1 read-only policy.".into());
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
        let outcome = step_and_commit(&mut self.kernel_state, &self.storage, input, now_ms())?;
        self.broadcast_events(&outcome.events);

        // Complete any waiting standalone tool caller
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
                            output: output_preview.clone(),
                            error: error.clone(),
                            error_kind,
                        }));
                    }
                }
            }
            if let EventPayload::TurnStateChanged { turn_id, to, .. } = &ev.payload {
                if to.is_terminal() {
                    if let Some(scope) = self.scopes.remove(turn_id) {
                        tokio::spawn(scope.cancel_and_reap());
                    }
                }
            }
        }

        for eff in outcome.effects {
            self.dispatch_effect(eff, false).await;
        }
        Ok(outcome.events)
    }

    async fn dispatch_effect(&mut self, effect: Effect, finish_turn_on_tool_done: bool) {
        match effect {
            Effect::PersistCasBlob {
                media_type, bytes, ..
            } => {
                if let Err(e) = self.storage.put_cas_blob(&media_type, &bytes, now_ms()) {
                    warn!(%e, "failed to persist CAS blob");
                }
            }

            Effect::CancelScope { turn_id, .. } => {
                if let Some(scope) = self.scopes.remove(&turn_id) {
                    scope.cancel_and_reap().await;
                }
            }

            Effect::RunHarnessStep {
                thread_id,
                turn_id,
                harness,
                tier,
                external_conversation_id,
                compiled_prompt,
                user_message,
                ..
            } => {
                let scope = self
                    .scopes
                    .entry(turn_id)
                    .or_insert_with(|| TurnScope::new(&self.root_cancel));
                let cancel = scope.cancel.child_token();
                let router = self.harness_router.clone();
                let data_tx = self.data_tx.clone();
                let stream_tx = self.stream_tx.clone();
                let storage = self.storage.clone();
                let scrubber = self.scrubber.clone();
                let timeout_secs = self.config.harness.turn_timeout_secs;
                let scratch_cwd = self.scratch_dir.clone();

                scope.tasks.spawn(async move {
                    let backend = match router.resolve(Some(harness)) {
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

                    let (ev_tx, mut ev_rx) = mpsc::channel::<HarnessEvent>(256);

                    // 30 Hz (33ms) coalescing SSE delta forwarder
                    let stream_tx_coalesce = stream_tx.clone();
                    let data_tx_link = data_tx.clone();
                    let forwarder = tokio::spawn(async move {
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
                                            text_buf.push_str(&delta);
                                        }
                                        Some(HarnessEvent::ThinkingDelta { delta }) => {
                                            thinking_buf.push_str(&delta);
                                        }
                                        Some(HarnessEvent::ConversationLinked { conversation_id }) => {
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
                                        Some(HarnessEvent::Status { .. }) => {}
                                        None => {
                                            flush_deltas(&stream_tx_coalesce, thread_id, turn_id, &mut text_buf, &mut thinking_buf);
                                            break;
                                        }
                                    }
                                }
                            }
                        }
                    });

                    let req = StepRequest {
                        thread_id,
                        turn_id,
                        tier,
                        system_prompt: "You are Meridian, a local-first personal assistant in Sprint 1 read-only mode.".to_string(),
                        compiled_prompt,
                        user_message,
                        external_conversation_id,
                        model_override: None,
                        timeout_secs,
                        scratch_cwd,
                    };

                    let res = backend.execute_step(req, ev_tx, cancel.clone()).await;
                    let _ = forwarder.await;

                    match res {
                        Ok(usage) => {
                            let clean_text = scrubber.scrub(&usage.full_text);
                            let resp_hash = storage
                                .put_cas_blob("text/markdown; charset=utf-8", clean_text.as_bytes(), now_ms())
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
                        }
                        Err(meridian_harness::HarnessError::Cancelled) => {
                            // Already cancelled via control lane
                        }
                        Err(err) => {
                            error!(%err, "harness execution failed");
                            let _ = data_tx
                                .send(DataCommand::Step {
                                    input: KernelInput::LlmStepFailed {
                                        thread_id,
                                        turn_id,
                                        error: scrubber.scrub(&err.to_string()),
                                    },
                                    tool_error_kind: None,
                                    reply: None,
                                })
                                .await;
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
                let data_tx = self.data_tx.clone();
                let storage = self.storage.clone();
                let cancel = scope.cancel.child_token();

                scope.tasks.spawn(async move {
                    let parsed_args: Value =
                        serde_json::from_str(&args_json).unwrap_or_else(|_| serde_json::json!({}));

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
                                McpPolicyError::WriteBlockedSprint1 { .. } => {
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
            if let Some(frame) = event_to_stream_frame(&self.kernel_state, ev) {
                let _ = self.stream_tx.send(frame);
            }
        }
    }
}

/// Steps the deterministic kernel against a staged clone and commits the emitted events to
/// SQLite BEFORE updating `kernel_state`, ensuring in-memory state can never diverge from WAL
/// if `storage.commit_events` fails.
fn step_and_commit(
    kernel_state: &mut KernelState,
    storage: &Storage,
    input: KernelInput,
    now: TimestampMs,
) -> Result<StepOutcome, RuntimeError> {
    let mut staged = kernel_state.clone();
    let outcome = Kernel::step(&mut staged, input, now)?;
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
        let delta = std::mem::take(thinking_buf);
        let _ = tx.send(StreamFrame {
            kind: "thinking".to_string(),
            global_seq: None,
            thread_id: Some(thread_id),
            turn_id: Some(turn_id),
            delta: Some(delta),
            state: None,
            reason: None,
            message: None,
            tool_call: None,
            server: None,
            tool: None,
            rule: None,
        });
    }
    if !text_buf.is_empty() {
        let delta = std::mem::take(text_buf);
        let _ = tx.send(StreamFrame {
            kind: "delta".to_string(),
            global_seq: None,
            thread_id: Some(thread_id),
            turn_id: Some(turn_id),
            delta: Some(delta),
            state: None,
            reason: None,
            message: None,
            tool_call: None,
            server: None,
            tool: None,
            rule: None,
        });
    }
}

pub fn event_to_stream_frame(state: &KernelState, ev: &EventEnvelope) -> Option<StreamFrame> {
    match &ev.payload {
        EventPayload::ThreadCreated { .. } | EventPayload::ThreadArchived { .. } => {
            Some(StreamFrame {
                kind: "thread_updated".to_string(),
                global_seq: Some(ev.global_seq),
                thread_id: ev.thread_id,
                turn_id: None,
                delta: None,
                state: None,
                reason: None,
                message: None,
                tool_call: None,
                server: None,
                tool: None,
                rule: None,
            })
        }
        EventPayload::UserMessageReceived {
            turn_id,
            message_id,
            text,
            ..
        } => {
            let msg = serde_json::json!({
                "message_id": message_id,
                "thread_id": ev.thread_id,
                "turn_id": turn_id,
                "role": "user",
                "content_text": text,
                "harness_kind": null,
                "model": null,
                "stream_seq": ev.stream_seq.unwrap_or(0),
                "created_at_ms": ev.occurred_at_ms,
            });
            Some(StreamFrame {
                kind: "message".to_string(),
                global_seq: Some(ev.global_seq),
                thread_id: ev.thread_id,
                turn_id: Some(*turn_id),
                delta: None,
                state: None,
                reason: None,
                message: Some(msg),
                tool_call: None,
                server: None,
                tool: None,
                rule: None,
            })
        }
        EventPayload::AssistantMessageCompleted {
            turn_id,
            message_id,
            text,
            harness,
            model,
            ..
        } => {
            let msg = serde_json::json!({
                "message_id": message_id,
                "thread_id": ev.thread_id,
                "turn_id": turn_id,
                "role": "assistant",
                "content_text": text,
                "harness_kind": harness,
                "model": model,
                "stream_seq": ev.stream_seq.unwrap_or(0),
                "created_at_ms": ev.occurred_at_ms,
            });
            Some(StreamFrame {
                kind: "message".to_string(),
                global_seq: Some(ev.global_seq),
                thread_id: ev.thread_id,
                turn_id: Some(*turn_id),
                delta: None,
                state: None,
                reason: None,
                message: Some(msg),
                tool_call: None,
                server: None,
                tool: None,
                rule: None,
            })
        }
        EventPayload::TurnStateChanged {
            turn_id,
            to,
            reason,
            ..
        } => Some(StreamFrame {
            kind: "turn_state".to_string(),
            global_seq: Some(ev.global_seq),
            thread_id: ev.thread_id,
            turn_id: Some(*turn_id),
            delta: None,
            state: Some(*to),
            reason: reason.clone(),
            message: None,
            tool_call: None,
            server: None,
            tool: None,
            rule: None,
        }),
        EventPayload::ToolCallRequested { call_id, .. }
        | EventPayload::ToolCallTransition { call_id, .. } => {
            let tc = state
                .tool_calls
                .get(call_id)
                .and_then(|rec| serde_json::to_value(rec).ok());
            Some(StreamFrame {
                kind: "tool_call".to_string(),
                global_seq: Some(ev.global_seq),
                thread_id: ev.thread_id,
                turn_id: state.tool_calls.get(call_id).map(|r| r.turn_id),
                delta: None,
                state: None,
                reason: None,
                message: None,
                tool_call: tc,
                server: None,
                tool: None,
                rule: None,
            })
        }
        EventPayload::SecurityPolicyViolation {
            attempted_server,
            attempted_tool,
            rule,
            ..
        } => Some(StreamFrame {
            kind: "security_violation".to_string(),
            global_seq: Some(ev.global_seq),
            thread_id: ev.thread_id,
            turn_id: None,
            delta: None,
            state: None,
            reason: None,
            message: None,
            tool_call: None,
            server: Some(attempted_server.clone()),
            tool: Some(attempted_tool.clone()),
            rule: Some(rule.clone()),
        }),
        _ => None,
    }
}

pub fn event_to_replay_frame(ev: &EventEnvelope) -> Option<StreamFrame> {
    match &ev.payload {
        EventPayload::ThreadCreated { .. } | EventPayload::ThreadArchived { .. } => {
            Some(StreamFrame {
                kind: "thread_updated".to_string(),
                global_seq: Some(ev.global_seq),
                thread_id: ev.thread_id,
                turn_id: None,
                delta: None,
                state: None,
                reason: None,
                message: None,
                tool_call: None,
                server: None,
                tool: None,
                rule: None,
            })
        }
        EventPayload::UserMessageReceived {
            turn_id,
            message_id,
            text,
            ..
        } => Some(StreamFrame {
            kind: "message".to_string(),
            global_seq: Some(ev.global_seq),
            thread_id: ev.thread_id,
            turn_id: Some(*turn_id),
            delta: None,
            state: None,
            reason: None,
            message: Some(serde_json::json!({
                "message_id": message_id,
                "thread_id": ev.thread_id,
                "turn_id": turn_id,
                "role": "user",
                "content_text": text,
                "harness_kind": null,
                "model": null,
                "stream_seq": ev.stream_seq.unwrap_or(0),
                "created_at_ms": ev.occurred_at_ms,
            })),
            tool_call: None,
            server: None,
            tool: None,
            rule: None,
        }),
        EventPayload::AssistantMessageCompleted {
            turn_id,
            message_id,
            text,
            harness,
            model,
            ..
        } => Some(StreamFrame {
            kind: "message".to_string(),
            global_seq: Some(ev.global_seq),
            thread_id: ev.thread_id,
            turn_id: Some(*turn_id),
            delta: None,
            state: None,
            reason: None,
            message: Some(serde_json::json!({
                "message_id": message_id,
                "thread_id": ev.thread_id,
                "turn_id": turn_id,
                "role": "assistant",
                "content_text": text,
                "harness_kind": harness,
                "model": model,
                "stream_seq": ev.stream_seq.unwrap_or(0),
                "created_at_ms": ev.occurred_at_ms,
            })),
            tool_call: None,
            server: None,
            tool: None,
            rule: None,
        }),
        EventPayload::TurnStateChanged {
            turn_id,
            to,
            reason,
            ..
        } => Some(StreamFrame {
            kind: "turn_state".to_string(),
            global_seq: Some(ev.global_seq),
            thread_id: ev.thread_id,
            turn_id: Some(*turn_id),
            delta: None,
            state: Some(*to),
            reason: reason.clone(),
            message: None,
            tool_call: None,
            server: None,
            tool: None,
            rule: None,
        }),
        EventPayload::SecurityPolicyViolation {
            attempted_server,
            attempted_tool,
            rule,
            ..
        } => Some(StreamFrame {
            kind: "security_violation".to_string(),
            global_seq: Some(ev.global_seq),
            thread_id: ev.thread_id,
            turn_id: None,
            delta: None,
            state: None,
            reason: None,
            message: None,
            tool_call: None,
            server: Some(attempted_server.clone()),
            tool: Some(attempted_tool.clone()),
            rule: Some(rule.clone()),
        }),
        _ => None,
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
        let mut state = KernelState::new(0, cfg.mcp.allowed_servers.clone(), cfg.mcp.read_only_mode);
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

        // 1. Baseline committed state: one thread created (global_seq = 1, next_global_seq = 2)
        let thread_id = runtime
            .create_thread("Baseline".into(), ModelTier::T1Balanced, HarnessKind::Mock)
            .await
            .unwrap();
        let before = runtime.kernel_state_snapshot().await.unwrap();
        let hydrated_before = rehydrate_from_storage(&storage, &cfg);
        assert_eq!(before.next_global_seq, 2);
        assert_eq!(before.threads.len(), 1);
        assert_eq!(before.canonical_hash(), hydrated_before.canonical_hash());

        // 2. Sabotage SQLite commits deterministically via a BEFORE INSERT trigger on events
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

        // 3. RuntimeActor::apply_step path: create_thread must fail and leave kernel_state intact
        let err = runtime
            .create_thread("Should Fail".into(), ModelTier::T1Balanced, HarnessKind::Mock)
            .await
            .expect_err("commit_events must fail while trigger is installed");
        assert!(matches!(err, RuntimeError::Storage(_)));

        let after_step_fail = runtime.kernel_state_snapshot().await.unwrap();
        let hydrated_after_step_fail = rehydrate_from_storage(&storage, &cfg);
        assert_eq!(after_step_fail.next_global_seq, before.next_global_seq);
        assert_eq!(after_step_fail.threads, before.threads);
        assert_eq!(after_step_fail.turns, before.turns);
        assert_eq!(after_step_fail.canonical_hash(), before.canonical_hash());
        assert_eq!(
            after_step_fail.canonical_hash(),
            hydrated_after_step_fail.canonical_hash()
        );

        // 4. RuntimeActor::handle_standalone_tool path: ephemeral turn commit failure must also leave kernel_state intact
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
        assert_eq!(after_tool_fail.next_global_seq, before.next_global_seq);
        assert_eq!(after_tool_fail.threads, before.threads);
        assert_eq!(after_tool_fail.turns, before.turns);
        assert_eq!(after_tool_fail.canonical_hash(), before.canonical_hash());
        assert_eq!(
            after_tool_fail.canonical_hash(),
            hydrated_after_tool_fail.canonical_hash()
        );

        // 5. Also verify handle_standalone_tool's RequestToolCall commit path when SubmitUserMessage succeeds
        //    but RequestToolCall fails to commit.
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
            after_tool_req_fail.next_global_seq,
            hydrated_after_tool_req_fail.next_global_seq
        );
        assert_eq!(
            after_tool_req_fail.canonical_hash(),
            hydrated_after_tool_req_fail.canonical_hash()
        );

        // 6. Remove trigger and verify subsequent commits continue with contiguous global_seq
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
}
