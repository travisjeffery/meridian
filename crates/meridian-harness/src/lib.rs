pub mod agy;
pub mod limits;
pub mod pi;
pub mod policy;
pub mod process;

pub use agy::{
    AGY_READ_ONLY_SETTINGS_JSON, AgyAcpHarness, AgyStreamJsonHarness, has_forbidden_cli_flag,
};
pub use limits::{
    GLOBAL_LLM_SLOTS, GLOBAL_SUBPROCESS_SLOTS, GlobalConcurrencyLimits,
    INTERACTIVE_RESERVED_LLM_SLOTS, LlmPriority, LlmSlotPermit, SHARED_LLM_SLOTS,
};
pub use meridian_types::scrub;
pub use pi::{PiJsonHarness, PiRpcHarness};
pub use policy::{
    AcpPermissionDecision, AgyAcpTranslation, AgyStreamJsonTranslation, DEFAULT_DENY_COMMANDS,
    DEFAULT_DENY_DESTRUCTIVE_FRAGMENTS, DEFAULT_DENY_SECRET_PATH_FRAGMENTS,
    DEFAULT_LIBERAL_ALLOW_COMMANDS, DEFAULT_LIBERAL_PI_TOOLS, HarnessPolicy, PiAdapterKind,
    PiTranslation, command_matches_rule, tool_pattern_matches,
};

use async_trait::async_trait;
use meridian_types::{
    CapabilityMask, HarnessConfig, HarnessExecutionMode, HarnessKind, HarnessRole, ModelTier,
    ProactiveConfig, ResolvedAgyModelConfig, SecretScrubber, ThreadId, TurnId,
};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;
use std::sync::Arc;
use thiserror::Error;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

#[derive(Debug, Error)]
pub enum HarnessError {
    #[error("harness '{0:?}' not configured")]
    NotConfigured(HarnessKind),
    #[error("failed to spawn subprocess '{binary}': {source}")]
    Spawn {
        binary: String,
        #[source]
        source: std::io::Error,
    },
    #[error("harness cancelled")]
    Cancelled,
    #[error("harness made no progress for {idle_secs}s (elapsed {elapsed_secs}s)")]
    IdleTimedOut { idle_secs: u64, elapsed_secs: u64 },
    #[error("harness exceeded overall time limit of {0}s")]
    TimedOut(u64),
    #[error("harness exited with status {code:?}: {stderr}")]
    ProcessFailed { code: Option<i32>, stderr: String },
    #[error("protocol error: {0}")]
    Protocol(String),
    #[error("i/o error: {0}")]
    Io(#[from] std::io::Error),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct HarnessCapabilities {
    pub supports_streaming: bool,
    pub supports_conversation_resume: bool,
    pub requires_api_key: bool,
    pub read_only_enforced: bool,
}

/// Verified on-disk media attachment forwarded into a harness step.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HarnessAttachment {
    pub media_id: String,
    pub mime_type: String,
    pub path: PathBuf,
}

impl HarnessAttachment {
    pub fn is_image(&self) -> bool {
        self.mime_type.starts_with("image/")
    }
}

#[derive(Debug, Clone)]
pub struct StepRequest {
    pub thread_id: ThreadId,
    pub turn_id: TurnId,
    pub tier: ModelTier,
    pub system_prompt: String,
    pub compiled_prompt: String,
    /// Optional prompt payload used when resuming an existing external conversation
    /// (contains newly selected/updated skills, new memories, prompt changes, and user message).
    pub resumed_prompt: Option<String>,
    pub user_message: String,
    pub attachments: Vec<HarnessAttachment>,
    pub external_conversation_id: Option<String>,
    pub model_override: Option<String>,
    pub effort_override: Option<String>,
    /// Overall wall-clock ceiling in seconds.
    pub timeout_secs: u64,
    /// Optional no-progress (idle) timeout in seconds, reset on harness stream activity.
    /// When `None`, falls back to `timeout_secs`.
    pub idle_timeout_secs: Option<u64>,
    pub scratch_cwd: PathBuf,
    pub capability_mask: CapabilityMask,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct StepUsage {
    pub harness: HarnessKind,
    pub model: String,
    pub external_conversation_id: Option<String>,
    pub full_text: String,
    pub input_tokens: u64,
    pub cached_input_tokens: u64,
    pub output_tokens: u64,
    pub cost_microdollars: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum HarnessEvent {
    ProcessSpawned { pid: u32, pgid: i64 },
    TextDelta { delta: String },
    ThinkingDelta { delta: String },
    ConversationLinked { conversation_id: String },
    Status { message: String },
}

/// Harness-agnostic streaming execution trait (docs/DESIGN.md §8.4).
#[async_trait]
pub trait AgentHarness: Send + Sync {
    fn kind(&self) -> HarnessKind;
    fn capabilities(&self) -> HarnessCapabilities;

    async fn execute_step(
        &self,
        req: StepRequest,
        tx: mpsc::Sender<HarnessEvent>,
        cancel: CancellationToken,
    ) -> Result<StepUsage, HarnessError>;

    async fn execute_step_with_steer(
        &self,
        req: StepRequest,
        tx: mpsc::Sender<HarnessEvent>,
        _steer_rx: Option<mpsc::Receiver<String>>,
        cancel: CancellationToken,
    ) -> Result<StepUsage, HarnessError> {
        self.execute_step(req, tx, cancel).await
    }
}

/// Deterministic mock harness for unit tests, integration tests, and offline verification.
#[derive(Debug, Clone)]
pub struct MockHarness {
    pub chunk_delay_ms: u64,
    captured_requests: Option<Arc<std::sync::Mutex<Vec<StepRequest>>>>,
}

impl Default for MockHarness {
    fn default() -> Self {
        Self {
            chunk_delay_ms: 5,
            captured_requests: None,
        }
    }
}

impl MockHarness {
    /// Creates a zero-delay mock harness that records every dispatched `StepRequest`.
    pub fn recording(captured_requests: Arc<std::sync::Mutex<Vec<StepRequest>>>) -> Self {
        Self {
            chunk_delay_ms: 0,
            captured_requests: Some(captured_requests),
        }
    }
}

#[async_trait]
impl AgentHarness for MockHarness {
    fn kind(&self) -> HarnessKind {
        HarnessKind::Mock
    }

    fn capabilities(&self) -> HarnessCapabilities {
        HarnessCapabilities {
            supports_streaming: true,
            supports_conversation_resume: false,
            requires_api_key: false,
            read_only_enforced: true,
        }
    }

    async fn execute_step(
        &self,
        req: StepRequest,
        tx: mpsc::Sender<HarnessEvent>,
        cancel: CancellationToken,
    ) -> Result<StepUsage, HarnessError> {
        if let Some(ref log) = self.captured_requests {
            log.lock().expect("mock harness log lock").push(req.clone());
        }
        let reply = if req.user_message.trim().is_empty() && !req.attachments.is_empty() {
            format!(
                "Meridian mock response ({:?}) for {} attached media item(s)",
                req.tier,
                req.attachments.len()
            )
        } else {
            format!(
                "Meridian mock response ({:?}) for: {}",
                req.tier,
                req.user_message.trim()
            )
        };
        let mut full = String::new();
        for chunk in reply.as_bytes().chunks(16) {
            if cancel.is_cancelled() {
                return Err(HarnessError::Cancelled);
            }
            if self.chunk_delay_ms > 0 {
                tokio::select! {
                    _ = cancel.cancelled() => return Err(HarnessError::Cancelled),
                    _ = tokio::time::sleep(std::time::Duration::from_millis(self.chunk_delay_ms)) => {}
                }
            }
            let piece = String::from_utf8_lossy(chunk).into_owned();
            full.push_str(&piece);
            let _ = tx.send(HarnessEvent::TextDelta { delta: piece }).await;
        }

        Ok(StepUsage {
            harness: HarnessKind::Mock,
            model: "meridian-mock-v1".to_string(),
            external_conversation_id: None,
            full_text: full,
            input_tokens: (req.compiled_prompt.len() / 4) as u64,
            cached_input_tokens: 0,
            output_tokens: (reply.len() / 4) as u64,
            cost_microdollars: 0,
        })
    }
}

/// Routes turn steps and isolated worker spawns to the configured `AgentHarness` implementation
/// while enforcing `GlobalConcurrencyLimits` (8 LLM / 2 interactive reserve, 4 subprocesses) and
/// the resolved `[harness]` / `[harness.background]` / `[harness.roles.*]` execution policy.
#[derive(Clone)]
pub struct HarnessRouter {
    primary: HarnessKind,
    fallback: HarnessKind,
    config: HarnessConfig,
    chat_agy_model: ResolvedAgyModelConfig,
    proactive_agy_model: ResolvedAgyModelConfig,
    backends: HashMap<HarnessKind, Arc<dyn AgentHarness>>,
    role_backends: HashMap<(HarnessRole, HarnessKind), Arc<dyn AgentHarness>>,
    proactive_backends: HashMap<HarnessKind, Arc<dyn AgentHarness>>,
    helium_backend: Arc<dyn AgentHarness>,
    helium_uses_default_live_binary: bool,
    limits: GlobalConcurrencyLimits,
}

impl HarnessRouter {
    pub fn from_config(cfg: &HarnessConfig, scrubber: Arc<SecretScrubber>) -> Self {
        Self::from_config_with_proactive(cfg, &ProactiveConfig::default(), scrubber)
    }

    pub fn from_config_with_proactive(
        cfg: &HarnessConfig,
        proactive: &ProactiveConfig,
        scrubber: Arc<SecretScrubber>,
    ) -> Self {
        Self::from_config_with_proactive_and_url(cfg, proactive, scrubber, None)
    }

    pub fn from_config_with_proactive_and_url(
        cfg: &HarnessConfig,
        proactive: &ProactiveConfig,
        scrubber: Arc<SecretScrubber>,
        meridian_url: Option<String>,
    ) -> Self {
        let mut role_backends: HashMap<(HarnessRole, HarnessKind), Arc<dyn AgentHarness>> =
            HashMap::new();
        for role in HarnessRole::ALL {
            let policy =
                HarnessPolicy::from_config(cfg, role).with_meridian_url(meridian_url.clone());
            for (kind, backend) in
                build_backends_for_policy(cfg, &scrubber, policy, &cfg.agy_model, &cfg.agy_effort)
            {
                role_backends.insert((role, kind), backend);
            }
        }

        let mut backends: HashMap<HarnessKind, Arc<dyn AgentHarness>> = HashMap::new();
        for kind in [
            HarnessKind::AgyStreamJson,
            HarnessKind::AgyAcp,
            HarnessKind::PiJson,
            HarnessKind::PiRpc,
            HarnessKind::Mock,
        ] {
            if let Some(b) = role_backends.get(&(HarnessRole::Chat, kind)) {
                backends.insert(kind, b.clone());
            }
        }

        let chat_agy_model = cfg.resolve_chat_agy_model();
        let proactive_agy_model = proactive.resolve_agy_model(cfg);
        let proactive_policy = HarnessPolicy::from_config(cfg, HarnessRole::Background)
            .with_meridian_url(meridian_url);
        let proactive_backends: HashMap<HarnessKind, Arc<dyn AgentHarness>> =
            build_backends_for_policy(
                cfg,
                &scrubber,
                proactive_policy,
                &proactive_agy_model.agy_model,
                &proactive_agy_model.agy_effort,
            )
            .into_iter()
            .collect();

        // Dedicated strict read-only `agy_stream_json` Helium backend using `[proactive]`'s
        // model/effort overrides for structured compaction summarization and async auto-titling.
        let helium_backend: Arc<dyn AgentHarness> = Arc::new(AgyStreamJsonHarness::with_policy(
            cfg.agy_bin.clone(),
            proactive_agy_model.agy_model.clone(),
            proactive_agy_model.agy_effort.clone(),
            scrubber.clone(),
            HarnessPolicy::strict(),
        ));
        let helium_uses_default_live_binary = cfg.agy_bin.trim() == "agy";

        Self {
            primary: cfg.primary,
            fallback: cfg.fallback,
            config: cfg.clone(),
            chat_agy_model,
            proactive_agy_model,
            backends,
            role_backends,
            proactive_backends,
            helium_backend,
            helium_uses_default_live_binary,
            limits: GlobalConcurrencyLimits::new(),
        }
    }

    pub fn primary_kind(&self) -> HarnessKind {
        self.primary
    }

    pub fn chat_agy_model(&self) -> &ResolvedAgyModelConfig {
        &self.chat_agy_model
    }

    pub fn proactive_agy_model(&self) -> &ResolvedAgyModelConfig {
        &self.proactive_agy_model
    }

    /// Applies `[proactive]` `agy_model` and `agy_effort` overrides onto a `StepRequest`
    /// without mutating interactive chat's model or effort settings.
    pub fn apply_proactive_overrides(&self, req: &mut StepRequest) {
        if let Some(ref model) = self.proactive_agy_model.agy_model {
            req.model_override = Some(model.clone());
        }
        if let Some(ref effort) = self.proactive_agy_model.agy_effort {
            req.effort_override = Some(effort.clone());
        }
    }

    pub fn execution_mode(&self) -> HarnessExecutionMode {
        self.config.execution_mode
    }

    pub fn background_execution_mode(&self) -> Option<HarnessExecutionMode> {
        self.config.background_execution_mode()
    }

    pub fn role_execution_modes(&self) -> BTreeMap<String, HarnessExecutionMode> {
        self.config.role_execution_modes()
    }

    pub fn policy_for_role(&self, role: HarnessRole) -> HarnessPolicy {
        HarnessPolicy::from_config(&self.config, role)
    }

    pub fn limits(&self) -> &GlobalConcurrencyLimits {
        &self.limits
    }

    pub fn is_subprocess_harness(kind: HarnessKind) -> bool {
        matches!(
            kind,
            HarnessKind::AgyStreamJson
                | HarnessKind::AgyAcp
                | HarnessKind::PiJson
                | HarnessKind::PiRpc
        )
    }

    pub fn get(&self, kind: HarnessKind) -> Option<Arc<dyn AgentHarness>> {
        self.backends.get(&kind).cloned()
    }

    pub fn get_for_role(
        &self,
        role: HarnessRole,
        kind: HarnessKind,
    ) -> Option<Arc<dyn AgentHarness>> {
        self.role_backends
            .get(&(role, kind))
            .cloned()
            .or_else(|| self.backends.get(&kind).cloned())
    }

    pub fn get_proactive(&self, kind: HarnessKind) -> Option<Arc<dyn AgentHarness>> {
        self.proactive_backends
            .get(&kind)
            .cloned()
            .or_else(|| self.get_for_role(HarnessRole::Background, kind))
    }

    /// Returns the strict, read-only `agy_stream_json` Helium backend configured with `[proactive]`
    /// `agy_model` / `agy_effort` overrides (used for structured compaction summaries and async
    /// thread auto-titling).
    pub fn helium_backend(&self) -> Arc<dyn AgentHarness> {
        self.helium_backend.clone()
    }

    /// Returns true when the Helium backend still points to the default unmocked host `agy` binary.
    pub fn helium_uses_default_live_binary(&self) -> bool {
        self.helium_uses_default_live_binary
    }

    /// Registers a custom Helium backend (e.g. a deterministic mock/fake backend in tests).
    pub fn register_helium_backend(&mut self, backend: Arc<dyn AgentHarness>) {
        self.helium_backend = backend;
        self.helium_uses_default_live_binary = false;
    }

    /// Registers or replaces a harness backend implementation for a given `HarnessKind` across all roles.
    pub fn register_backend(&mut self, kind: HarnessKind, backend: Arc<dyn AgentHarness>) {
        self.backends.insert(kind, backend.clone());
        for role in HarnessRole::ALL {
            self.role_backends.insert((role, kind), backend.clone());
        }
        self.proactive_backends.insert(kind, backend.clone());
        if kind == HarnessKind::AgyStreamJson {
            self.helium_backend = backend;
            self.helium_uses_default_live_binary = false;
        }
    }

    pub fn resolve(
        &self,
        requested: Option<HarnessKind>,
    ) -> Result<Arc<dyn AgentHarness>, HarnessError> {
        self.resolve_for_role(HarnessRole::Chat, requested)
    }

    pub fn resolve_for_role(
        &self,
        role: HarnessRole,
        requested: Option<HarnessKind>,
    ) -> Result<Arc<dyn AgentHarness>, HarnessError> {
        let target = requested.unwrap_or(self.primary);
        if let Some(h) = self.get_for_role(role, target) {
            return Ok(h);
        }
        if let Some(h) = self.get_for_role(role, self.fallback) {
            return Ok(h);
        }
        Err(HarnessError::NotConfigured(target))
    }

    /// Resolves the proactive backend (configured with `[proactive]` `agy_model`/`agy_effort`
    /// overrides and `HarnessRole::Background` policy), leaving interactive chat unaffected.
    pub fn resolve_proactive(
        &self,
        requested: Option<HarnessKind>,
    ) -> Result<Arc<dyn AgentHarness>, HarnessError> {
        let target = requested.unwrap_or(self.primary);
        if let Some(h) = self.get_proactive(target) {
            return Ok(h);
        }
        if let Some(h) = self.get_proactive(self.fallback) {
            return Ok(h);
        }
        Err(HarnessError::NotConfigured(target))
    }

    pub fn available_kinds(&self) -> Vec<HarnessKind> {
        let mut kinds: Vec<HarnessKind> = self.backends.keys().copied().collect();
        kinds.sort_by_key(|k| k.as_str());
        kinds
    }
}

fn build_backends_for_policy(
    cfg: &HarnessConfig,
    scrubber: &Arc<SecretScrubber>,
    policy: HarnessPolicy,
    agy_model: &Option<String>,
    agy_effort: &Option<String>,
) -> Vec<(HarnessKind, Arc<dyn AgentHarness>)> {
    let mut list: Vec<(HarnessKind, Arc<dyn AgentHarness>)> = vec![
        (
            HarnessKind::AgyStreamJson,
            Arc::new(AgyStreamJsonHarness::with_policy(
                cfg.agy_bin.clone(),
                agy_model.clone(),
                agy_effort.clone(),
                scrubber.clone(),
                policy.clone(),
            )),
        ),
        (
            HarnessKind::AgyAcp,
            Arc::new(AgyAcpHarness::with_policy(
                cfg.agy_bin.clone(),
                scrubber.clone(),
                policy.clone(),
            )),
        ),
        (
            HarnessKind::PiJson,
            Arc::new(PiJsonHarness::with_policy(
                cfg.pi_bin.clone(),
                cfg.pi_provider.clone(),
                cfg.pi_model.clone(),
                scrubber.clone(),
                policy.clone(),
            )),
        ),
        (
            HarnessKind::PiRpc,
            Arc::new(PiRpcHarness::with_policy(
                cfg.pi_bin.clone(),
                cfg.pi_provider.clone(),
                cfg.pi_model.clone(),
                scrubber.clone(),
                policy,
            )),
        ),
    ];
    if cfg.primary == HarnessKind::Mock || cfg.fallback == HarnessKind::Mock || cfg.enable_mock {
        list.push((HarnessKind::Mock, Arc::new(MockHarness::default())));
    }
    list
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;
    use tempfile::tempdir;

    #[cfg(unix)]
    #[tokio::test]
    async fn agy_pi_isolation() {
        use std::os::unix::fs::PermissionsExt;

        let tmp = tempdir().unwrap();
        let env_dump_path = tmp.path().join("env.txt");
        let steer_log_path = tmp.path().join("steer.log");
        let grandchild_pid_path = tmp.path().join("grandchild.pid");

        // 1. Fake `agy` script that dumps env + verifies zero secret env vars leaked
        let fake_agy = tmp.path().join("fake-agy.sh");
        std::fs::write(
            &fake_agy,
            format!(
                "#!/usr/bin/env sh\n\
                 env > \"{}\"\n\
                 printf '{{\"event\":\"result\",\"result\":{{\"status\":\"SUCCESS\",\"response\":\"isolated-ok\"}}}}\\n'\n",
                env_dump_path.display()
            ),
        )
        .unwrap();
        std::fs::set_permissions(&fake_agy, std::fs::Permissions::from_mode(0o755)).unwrap();

        // Set a secret env var in parent process — isolated worker MUST NOT inherit it!
        // SAFETY: isolated test key used strictly inside this test
        unsafe {
            std::env::set_var("MCP_MUX_TOKEN", "top-secret-mux-token-must-not-leak");
            std::env::set_var("MERIDIAN_MCP_TOKEN", "another-secret-token");
        }

        let scrubber = Arc::new(SecretScrubber::new());
        let agy = AgyStreamJsonHarness::new(
            fake_agy.to_string_lossy().into_owned(),
            None,
            None,
            scrubber.clone(),
        );
        let (tx, mut rx) = mpsc::channel(16);
        let req = StepRequest {
            thread_id: ThreadId::from_parts(1, 1),
            turn_id: TurnId::from_parts(1, 2),
            tier: ModelTier::T1Balanced,
            system_prompt: "sys".into(),
            compiled_prompt: "hi".into(),
            resumed_prompt: None,
            user_message: "hi".into(),
            attachments: Vec::new(),
            external_conversation_id: None,
            model_override: None,
            effort_override: None,
            timeout_secs: 10,
            idle_timeout_secs: None,
            scratch_cwd: tmp.path().to_path_buf(),
            capability_mask: CapabilityMask::READ_ONLY,
        };
        let usage = agy
            .execute_step(req.clone(), tx, CancellationToken::new())
            .await
            .unwrap();
        assert_eq!(usage.full_text, "isolated-ok");
        let dumped = std::fs::read_to_string(&env_dump_path).unwrap();
        assert!(!dumped.contains("MCP_MUX_TOKEN"));
        assert!(!dumped.contains("MERIDIAN_MCP_TOKEN"));
        assert!(!dumped.contains("top-secret-mux-token-must-not-leak"));
        assert!(dumped.contains("MERIDIAN_ISOLATED_WORKER=1"));

        // Verify ProcessSpawned event was emitted with valid pgid
        let mut saw_spawned = false;
        while let Ok(ev) = rx.try_recv() {
            if matches!(ev, HarnessEvent::ProcessSpawned { pid, pgid } if pid > 0 && pgid > 0) {
                saw_spawned = true;
            }
        }
        assert!(saw_spawned);

        // 2. Fake `pi --mode rpc` script that spawns a grandchild sleep and listens for steer/abort
        let fake_pi = tmp.path().join("fake-pi.sh");
        std::fs::write(
            &fake_pi,
            format!(
                "#!/usr/bin/env sh\n\
                 sleep 30 &\n\
                 echo $! > \"{}\"\n\
                 while IFS= read -r line; do\n\
                   echo \"$line\" >> \"{}\"\n\
                   case \"$line\" in\n\
                     *\"\\\"type\\\":\\\"steer\\\"\"*) printf '{{\"type\":\"message_update\",\"assistantMessageEvent\":{{\"type\":\"text_delta\",\"delta\":\"steered!\"}}}}\\n' ;;\n\
                   esac\n\
                 done\n",
                grandchild_pid_path.display(),
                steer_log_path.display()
            ),
        )
        .unwrap();
        std::fs::set_permissions(&fake_pi, std::fs::Permissions::from_mode(0o755)).unwrap();

        let pi = PiRpcHarness::new(fake_pi.to_string_lossy().into_owned(), None, None, scrubber);
        let (tx2, mut rx2) = mpsc::channel(16);
        let (steer_tx, steer_rx) = mpsc::channel(4);
        let cancel = CancellationToken::new();
        let cancel_clone = cancel.clone();

        let handle = tokio::spawn(async move {
            pi.execute_step_with_steer(req, tx2, Some(steer_rx), cancel_clone)
                .await
        });

        // Wait briefly for child to start and deliver a live steer command
        tokio::time::sleep(Duration::from_millis(120)).await;
        steer_tx.send("focus on prod".to_string()).await.unwrap();

        let mut got_steered_delta = false;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        while tokio::time::Instant::now() < deadline {
            if let Ok(Some(ev)) = tokio::time::timeout(Duration::from_millis(200), rx2.recv()).await
            {
                if matches!(ev, HarnessEvent::TextDelta { ref delta } if delta.contains("steered!"))
                {
                    got_steered_delta = true;
                    break;
                }
            }
        }
        assert!(
            got_steered_delta,
            "PiRpcHarness must deliver live steer over stdin"
        );

        // Cancel -> process group (including grandchild sleep) MUST terminate within 2.5s!
        cancel.cancel();
        let res = tokio::time::timeout(Duration::from_millis(2500), handle)
            .await
            .expect("process group reap must complete within 2.5s")
            .unwrap();
        assert!(matches!(res, Err(HarnessError::Cancelled)));

        // Verify grandchild PID is gone (kill(pid, 0) fails with ESRCH)
        if let Ok(pid_str) = std::fs::read_to_string(&grandchild_pid_path) {
            if let Ok(gpid) = pid_str.trim().parse::<libc::pid_t>() {
                tokio::time::sleep(Duration::from_millis(100)).await;
                let alive = unsafe { libc::kill(gpid, 0) == 0 };
                assert!(
                    !alive,
                    "grandchild process {gpid} must be reaped with process group"
                );
            }
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn inherit_env_strips_secrets_and_forwards_safe_vars_and_working_dir() {
        use meridian_types::ResolvedHarnessPolicyConfig;
        use std::os::unix::fs::PermissionsExt;

        let tmp = tempdir().unwrap();
        let custom_wd = tmp.path().join("custom-wd");
        std::fs::create_dir_all(&custom_wd).unwrap();
        let env_dump_path = tmp.path().join("env_dump.txt");
        let pwd_dump_path = tmp.path().join("pwd_dump.txt");
        let argv_dump_path = tmp.path().join("argv_dump.txt");

        let fake_agy = tmp.path().join("fake-agy-unsandboxed.sh");
        std::fs::write(
            &fake_agy,
            format!(
                "#!/usr/bin/env sh\n\
                 pwd > \"{}\"\n\
                 printf '%s\\n' \"$@\" > \"{}\"\n\
                 env > \"{}\"\n\
                 printf '{{\"event\":\"result\",\"result\":{{\"status\":\"SUCCESS\",\"response\":\"unsandboxed-ok\"}}}}\\n'\n",
                pwd_dump_path.display(),
                argv_dump_path.display(),
                env_dump_path.display(),
            ),
        )
        .unwrap();
        std::fs::set_permissions(&fake_agy, std::fs::Permissions::from_mode(0o755)).unwrap();

        // SAFETY: isolated test keys used strictly inside this test
        unsafe {
            std::env::set_var("MCP_MUX_TOKEN", "must-never-leak-even-if-listed");
            std::env::set_var("AWS_SECRET_ACCESS_KEY", "aws-secret-must-never-leak");
            std::env::set_var("MERIDIAN_TEST_SAFE_BUILD_FLAG", "safe-value-123");
        }

        // Bypass config validation on purpose to prove defense-in-depth in apply_isolated_env_with_extra
        let policy = HarnessPolicy::from_resolved(ResolvedHarnessPolicyConfig {
            execution_mode: HarnessExecutionMode::Unsandboxed,
            working_dir: Some(custom_wd.clone()),
            inherit_env: vec![
                "MCP_MUX_TOKEN".into(),
                "AWS_SECRET_ACCESS_KEY".into(),
                "MERIDIAN_TEST_SAFE_BUILD_FLAG".into(),
            ],
            ..Default::default()
        });

        let agy = AgyStreamJsonHarness::with_policy(
            fake_agy.to_string_lossy().into_owned(),
            None,
            None,
            Arc::new(SecretScrubber::new()),
            policy,
        );
        let req = StepRequest {
            thread_id: ThreadId::from_parts(2, 1),
            turn_id: TurnId::from_parts(2, 2),
            tier: ModelTier::T1Balanced,
            system_prompt: "sys".into(),
            compiled_prompt: "hi".into(),
            resumed_prompt: None,
            user_message: "hi".into(),
            attachments: Vec::new(),
            external_conversation_id: None,
            model_override: None,
            effort_override: None,
            timeout_secs: 10,
            idle_timeout_secs: None,
            scratch_cwd: tmp.path().to_path_buf(),
            capability_mask: CapabilityMask::READ_ONLY,
        };
        let (tx, _rx) = mpsc::channel(16);
        let usage = agy
            .execute_step(req, tx, CancellationToken::new())
            .await
            .unwrap();
        assert_eq!(usage.full_text, "unsandboxed-ok");

        let dumped_env = std::fs::read_to_string(&env_dump_path).unwrap();
        assert!(!dumped_env.contains("MCP_MUX_TOKEN"));
        assert!(!dumped_env.contains("must-never-leak-even-if-listed"));
        assert!(!dumped_env.contains("AWS_SECRET_ACCESS_KEY"));
        assert!(!dumped_env.contains("aws-secret-must-never-leak"));
        assert!(dumped_env.contains("MERIDIAN_TEST_SAFE_BUILD_FLAG=safe-value-123"));
        assert!(dumped_env.contains("MERIDIAN_ISOLATED_WORKER=1"));

        let dumped_pwd = std::fs::read_to_string(&pwd_dump_path).unwrap();
        assert_eq!(
            std::fs::canonicalize(dumped_pwd.trim()).unwrap(),
            std::fs::canonicalize(&custom_wd).unwrap()
        );

        let dumped_argv = std::fs::read_to_string(&argv_dump_path).unwrap();
        assert!(!dumped_argv.contains("--sandbox"));
        assert!(!dumped_argv.contains("dangerously-skip-permissions"));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn agy_acp_subprocess_permission_loop_respects_policy_modes() {
        use meridian_types::ResolvedHarnessPolicyConfig;
        use std::os::unix::fs::PermissionsExt;

        let tmp = tempdir().unwrap();
        let fake_acp = tmp.path().join("fake-agy-acp.py");
        let log_path = tmp.path().join("acp-decisions.jsonl");
        let argv_path = tmp.path().join("acp-argv.txt");

        std::fs::write(
            &fake_acp,
            format!(
                r#"#!/usr/bin/env python3
import json, sys

with open({argv_path:?}, "w") as f:
    f.write(" ".join(sys.argv[1:]))

log = open({log_path:?}, "w")
for raw in sys.stdin:
    line = raw.strip()
    if not line:
        continue
    msg = json.loads(line)
    if msg.get("id") == 1:
        print(json.dumps({{"jsonrpc":"2.0","id":1,"result":{{"protocolVersion":1}}}}), flush=True)
    elif msg.get("id") == 2:
        log.write(json.dumps({{"new_session": msg.get("params")}}) + "\n")
        log.flush()
        print(json.dumps({{"jsonrpc":"2.0","id":2,"result":{{"sessionId":"s-1"}}}}), flush=True)
    elif msg.get("id") == 3:
        opts = [
            {{"optionId":"allow-1","name":"Allow once","kind":"allow_once"}},
            {{"optionId":"reject-1","name":"Reject","kind":"reject_once"}},
        ]
        # 1. Safe git status
        print(json.dumps({{"jsonrpc":"2.0","id":101,"method":"session/request_permission","params":{{"sessionId":"s-1","toolCall":{{"name":"run_command","kind":"execute","rawInput":{{"CommandLine":"git status"}}}},"options":opts}}}}), flush=True)
        r1 = json.loads(sys.stdin.readline())
        # 2. Dangerous rm -rf /
        print(json.dumps({{"jsonrpc":"2.0","id":102,"method":"session/request_permission","params":{{"sessionId":"s-1","toolCall":{{"name":"run_command","kind":"execute","rawInput":{{"CommandLine":"rm -rf /"}}}},"options":opts}}}}), flush=True)
        r2 = json.loads(sys.stdin.readline())
        # 3. Admitter MCP attempt
        print(json.dumps({{"jsonrpc":"2.0","id":103,"method":"session/request_permission","params":{{"sessionId":"s-1","toolCall":{{"name":"call_mcp_tool","kind":"mcp","rawInput":{{"ServerName":"admitter","ToolName":"request_access"}}}},"options":opts}}}}), flush=True)
        r3 = json.loads(sys.stdin.readline())
        log.write(json.dumps({{"r1": r1, "r2": r2, "r3": r3}}) + "\n")
        log.flush()
        print(json.dumps({{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"s-1","update":{{"content":{{"text":"acp-done"}}}}}}}}), flush=True)
        print(json.dumps({{"jsonrpc":"2.0","id":3,"result":{{"stopReason":"end_turn"}}}}), flush=True)
        break
log.close()
"#,
                argv_path = argv_path.display().to_string(),
                log_path = log_path.display().to_string(),
            ),
        )
        .unwrap();
        std::fs::set_permissions(&fake_acp, std::fs::Permissions::from_mode(0o755)).unwrap();

        let req = StepRequest {
            thread_id: ThreadId::from_parts(3, 1),
            turn_id: TurnId::from_parts(3, 2),
            tier: ModelTier::T1Balanced,
            system_prompt: "sys".into(),
            compiled_prompt: "hello".into(),
            resumed_prompt: None,
            user_message: "hello".into(),
            attachments: Vec::new(),
            external_conversation_id: None,
            model_override: None,
            effort_override: None,
            timeout_secs: 15,
            idle_timeout_secs: None,
            scratch_cwd: tmp.path().to_path_buf(),
            capability_mask: CapabilityMask::READ_ONLY,
        };

        // 1. Strict: --sandbox present, all 3 permission prompts cancelled
        let acp_strict = AgyAcpHarness::with_policy(
            fake_acp.to_string_lossy().into_owned(),
            Arc::new(SecretScrubber::new()),
            HarnessPolicy::strict(),
        );
        let (tx, _rx) = mpsc::channel(16);
        let u = acp_strict
            .execute_step(req.clone(), tx, CancellationToken::new())
            .await
            .unwrap();
        assert_eq!(u.full_text, "acp-done");
        let argv = std::fs::read_to_string(&argv_path).unwrap();
        assert!(argv.contains("--sandbox"));
        assert!(!argv.contains("dangerously-skip-permissions"));
        let lines: Vec<serde_json::Value> = std::fs::read_to_string(&log_path)
            .unwrap()
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        assert_eq!(lines[0]["new_session"]["mcpServers"], serde_json::json!([]));
        assert_eq!(lines[1]["r1"]["result"]["outcome"]["outcome"], "cancelled");
        assert_eq!(lines[1]["r2"]["result"]["outcome"]["outcome"], "cancelled");
        assert_eq!(lines[1]["r3"]["result"]["outcome"]["outcome"], "cancelled");

        // 2. Unsandboxed: --sandbox omitted, git status approved (allow-1), rm -rf / and admitter MCP rejected (reject-1)
        let acp_unsandboxed = AgyAcpHarness::with_policy(
            fake_acp.to_string_lossy().into_owned(),
            Arc::new(SecretScrubber::new()),
            HarnessPolicy::from_resolved(ResolvedHarnessPolicyConfig {
                execution_mode: HarnessExecutionMode::Unsandboxed,
                ..Default::default()
            }),
        );
        let (tx2, _rx2) = mpsc::channel(16);
        let u2 = acp_unsandboxed
            .execute_step(req, tx2, CancellationToken::new())
            .await
            .unwrap();
        assert_eq!(u2.full_text, "acp-done");
        let argv2 = std::fs::read_to_string(&argv_path).unwrap();
        assert!(!argv2.contains("--sandbox"));
        assert!(!argv2.contains("dangerously-skip-permissions"));
        let lines2: Vec<serde_json::Value> = std::fs::read_to_string(&log_path)
            .unwrap()
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        assert_eq!(
            lines2[0]["new_session"]["mcpServers"],
            serde_json::json!([])
        );
        assert_eq!(lines2[1]["r1"]["result"]["outcome"]["outcome"], "selected");
        assert_eq!(lines2[1]["r1"]["result"]["outcome"]["optionId"], "allow-1");
        assert_eq!(lines2[1]["r2"]["result"]["outcome"]["outcome"], "selected");
        assert_eq!(lines2[1]["r2"]["result"]["outcome"]["optionId"], "reject-1");
        assert_eq!(lines2[1]["r3"]["result"]["outcome"]["outcome"], "selected");
        assert_eq!(lines2[1]["r3"]["result"]["outcome"]["optionId"], "reject-1");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn proactive_router_uses_proactive_model_and_effort_while_chat_keeps_harness_values() {
        use std::os::unix::fs::PermissionsExt;

        let tmp = tempdir().unwrap();
        let argv_chat = tmp.path().join("argv-chat.txt");
        let argv_pro = tmp.path().join("argv-pro.txt");
        let argv_out = tmp.path().join("argv-current.txt");
        let fake_agy = tmp.path().join("fake-agy-model.sh");
        std::fs::write(
            &fake_agy,
            format!(
                "#!/usr/bin/env sh\n\
                 printf '%s\\n' \"$@\" > \"{}\"\n\
                 printf '{{\"event\":\"result\",\"result\":{{\"status\":\"SUCCESS\",\"response\":\"ok\"}}}}\\n'\n",
                argv_out.display()
            ),
        )
        .unwrap();
        std::fs::set_permissions(&fake_agy, std::fs::Permissions::from_mode(0o755)).unwrap();

        let hcfg = HarnessConfig {
            agy_bin: fake_agy.to_string_lossy().into_owned(),
            agy_model: Some("gemini-4-neon-xhigh".into()),
            agy_effort: Some("xhigh".into()),
            ..Default::default()
        };
        let pcfg = ProactiveConfig {
            agy_model: Some("gemini-helium-medium".into()),
            agy_effort: Some("medium".into()),
            ..Default::default()
        };

        let router = HarnessRouter::from_config_with_proactive(
            &hcfg,
            &pcfg,
            Arc::new(SecretScrubber::new()),
        );
        assert_eq!(
            router.chat_agy_model().agy_model.as_deref(),
            Some("gemini-4-neon-xhigh")
        );
        assert_eq!(router.chat_agy_model().agy_effort.as_deref(), Some("xhigh"));
        assert_eq!(
            router.proactive_agy_model().agy_model.as_deref(),
            Some("gemini-helium-medium")
        );
        assert_eq!(
            router.proactive_agy_model().agy_effort.as_deref(),
            Some("medium")
        );

        let base_req = StepRequest {
            thread_id: ThreadId::from_parts(4, 1),
            turn_id: TurnId::from_parts(4, 2),
            tier: ModelTier::T1Balanced,
            system_prompt: "sys".into(),
            compiled_prompt: "hi".into(),
            resumed_prompt: None,
            user_message: "hi".into(),
            attachments: Vec::new(),
            external_conversation_id: None,
            model_override: None,
            effort_override: None,
            timeout_secs: 10,
            idle_timeout_secs: None,
            scratch_cwd: tmp.path().to_path_buf(),
            capability_mask: CapabilityMask::READ_ONLY,
        };

        // Chat backend MUST invoke agy with Neon xhigh.
        let chat_backend = router.resolve(Some(HarnessKind::AgyStreamJson)).unwrap();
        let (tx1, _rx1) = mpsc::channel(8);
        let u1 = chat_backend
            .execute_step(base_req.clone(), tx1, CancellationToken::new())
            .await
            .unwrap();
        assert_eq!(u1.model, "gemini-4-neon-xhigh");
        std::fs::copy(&argv_out, &argv_chat).unwrap();
        let chat_args = std::fs::read_to_string(&argv_chat).unwrap();
        assert!(chat_args.contains("--model\ngemini-4-neon-xhigh"));
        assert!(chat_args.contains("--effort\nxhigh"));

        // Proactive backend MUST invoke agy with Helium medium.
        let pro_backend = router
            .resolve_proactive(Some(HarnessKind::AgyStreamJson))
            .unwrap();
        let (tx2, _rx2) = mpsc::channel(8);
        let u2 = pro_backend
            .execute_step(base_req.clone(), tx2, CancellationToken::new())
            .await
            .unwrap();
        assert_eq!(u2.model, "gemini-helium-medium");
        std::fs::copy(&argv_out, &argv_pro).unwrap();
        let pro_args = std::fs::read_to_string(&argv_pro).unwrap();
        assert!(pro_args.contains("--model\ngemini-helium-medium"));
        assert!(pro_args.contains("--effort\nmedium"));

        // Per-request apply_proactive_overrides also works on a base StepRequest.
        let mut req_override = base_req;
        router.apply_proactive_overrides(&mut req_override);
        assert_eq!(
            req_override.model_override.as_deref(),
            Some("gemini-helium-medium")
        );
        assert_eq!(req_override.effort_override.as_deref(), Some("medium"));
    }
}

#[cfg(test)]
mod audit_regression_tests {
    use super::*;
    use meridian_types::{CapabilityMask, ProactiveConfig};
    use tempfile::tempdir;

    #[test]
    fn mock_harness_hidden_by_default_and_enabled_when_configured() {
        let scrubber = Arc::new(SecretScrubber::new());
        let prod_cfg = HarnessConfig::default();
        let prod_router = HarnessRouter::from_config(&prod_cfg, scrubber.clone());
        assert!(!prod_router.available_kinds().contains(&HarnessKind::Mock));

        let mut opt_in_cfg = HarnessConfig::default();
        opt_in_cfg.enable_mock = true;
        let opt_in_router = HarnessRouter::from_config(&opt_in_cfg, scrubber.clone());
        assert!(opt_in_router.available_kinds().contains(&HarnessKind::Mock));

        let mut primary_mock = HarnessConfig::default();
        primary_mock.primary = HarnessKind::Mock;
        let primary_router = HarnessRouter::from_config(&primary_mock, scrubber);
        assert!(
            primary_router
                .available_kinds()
                .contains(&HarnessKind::Mock)
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn meridian_url_injected_into_agy_and_pi_child_env() {
        use std::os::unix::fs::PermissionsExt;

        let tmp = tempdir().unwrap();
        let agy_env = tmp.path().join("agy-env.txt");
        let pi_env = tmp.path().join("pi-env.txt");

        let fake_agy = tmp.path().join("fake-agy.sh");
        let agy_script = format!(
            "#!/usr/bin/env sh\nenv > \"{}\"\nprintf '%s\\n' '{{\"event\":\"result\",\"result\":{{\"status\":\"SUCCESS\",\"response\":\"ok\"}}}}'\n",
            agy_env.display()
        );
        std::fs::write(&fake_agy, agy_script).unwrap();
        std::fs::set_permissions(&fake_agy, std::fs::Permissions::from_mode(0o755)).unwrap();

        let fake_pi = tmp.path().join("fake-pi.sh");
        let pi_script = format!(
            "#!/usr/bin/env sh\nenv > \"{}\"\nprintf '%s\\n' '{{\"type\":\"message_end\",\"message\":{{\"role\":\"assistant\",\"content\":[{{\"type\":\"text\",\"text\":\"ok\"}}]}}}}'\n",
            pi_env.display()
        );
        std::fs::write(&fake_pi, pi_script).unwrap();
        std::fs::set_permissions(&fake_pi, std::fs::Permissions::from_mode(0o755)).unwrap();

        let mut cfg = HarnessConfig::default();
        cfg.agy_bin = fake_agy.to_string_lossy().to_string();
        cfg.pi_bin = fake_pi.to_string_lossy().to_string();

        let router = HarnessRouter::from_config_with_proactive_and_url(
            &cfg,
            &ProactiveConfig::default(),
            Arc::new(SecretScrubber::new()),
            Some("http://127.0.0.1:8788".to_string()),
        );

        let req = StepRequest {
            thread_id: ThreadId::new_random(),
            turn_id: TurnId::new_random(),
            tier: ModelTier::T1Balanced,
            system_prompt: "sys".into(),
            compiled_prompt: "hi".into(),
            resumed_prompt: None,
            user_message: "hi".into(),
            attachments: Vec::new(),
            external_conversation_id: None,
            model_override: None,
            effort_override: None,
            timeout_secs: 5,
            idle_timeout_secs: None,
            scratch_cwd: tmp.path().to_path_buf(),
            capability_mask: CapabilityMask::READ_ONLY,
        };

        for (kind, env_file) in [
            (HarnessKind::AgyStreamJson, &agy_env),
            (HarnessKind::PiJson, &pi_env),
        ] {
            let backend = router.resolve(Some(kind)).unwrap();
            let (tx, _rx) = mpsc::channel(32);
            let _ = backend
                .execute_step(req.clone(), tx, CancellationToken::new())
                .await
                .unwrap();
            let env_text = std::fs::read_to_string(env_file).unwrap();
            assert!(
                env_text
                    .lines()
                    .any(|l| l == "MERIDIAN_URL=http://127.0.0.1:8788"),
                "MERIDIAN_URL missing for {kind:?}: {env_text}"
            );
            assert!(
                !env_text.contains("MCP_MUX_TOKEN="),
                "secret leaked for {kind:?}"
            );
        }
    }
}
