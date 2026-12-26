pub mod agy;
pub mod limits;
pub mod pi;
pub mod process;

pub use agy::{AgyAcpHarness, AgyStreamJsonHarness};
pub use limits::{
    GLOBAL_LLM_SLOTS, GLOBAL_SUBPROCESS_SLOTS, GlobalConcurrencyLimits,
    INTERACTIVE_RESERVED_LLM_SLOTS, LlmPriority, LlmSlotPermit, SHARED_LLM_SLOTS,
};
pub use meridian_types::scrub;
pub use pi::{PiJsonHarness, PiRpcHarness};

use async_trait::async_trait;
use meridian_types::{
    CapabilityMask, HarnessConfig, HarnessKind, ModelTier, SecretScrubber, ThreadId, TurnId,
};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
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
    #[error("harness timed out after {0}s")]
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

#[derive(Debug, Clone)]
pub struct StepRequest {
    pub thread_id: ThreadId,
    pub turn_id: TurnId,
    pub tier: ModelTier,
    pub system_prompt: String,
    pub compiled_prompt: String,
    pub user_message: String,
    pub external_conversation_id: Option<String>,
    pub model_override: Option<String>,
    pub timeout_secs: u64,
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
        let reply = format!(
            "Meridian mock response ({:?}) for: {}",
            req.tier,
            req.user_message.trim()
        );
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
/// while enforcing `GlobalConcurrencyLimits` (8 LLM / 2 interactive reserve, 4 subprocesses).
#[derive(Clone)]
pub struct HarnessRouter {
    primary: HarnessKind,
    fallback: HarnessKind,
    backends: HashMap<HarnessKind, Arc<dyn AgentHarness>>,
    limits: GlobalConcurrencyLimits,
}

impl HarnessRouter {
    pub fn from_config(cfg: &HarnessConfig, scrubber: Arc<SecretScrubber>) -> Self {
        let mut backends: HashMap<HarnessKind, Arc<dyn AgentHarness>> = HashMap::new();
        backends.insert(
            HarnessKind::AgyStreamJson,
            Arc::new(AgyStreamJsonHarness::new(
                cfg.agy_bin.clone(),
                cfg.agy_model.clone(),
                cfg.agy_effort.clone(),
                scrubber.clone(),
            )),
        );
        backends.insert(
            HarnessKind::AgyAcp,
            Arc::new(AgyAcpHarness::new(cfg.agy_bin.clone(), scrubber.clone())),
        );
        backends.insert(
            HarnessKind::PiJson,
            Arc::new(PiJsonHarness::new(
                cfg.pi_bin.clone(),
                cfg.pi_provider.clone(),
                cfg.pi_model.clone(),
                scrubber.clone(),
            )),
        );
        backends.insert(
            HarnessKind::PiRpc,
            Arc::new(PiRpcHarness::new(
                cfg.pi_bin.clone(),
                cfg.pi_provider.clone(),
                cfg.pi_model.clone(),
                scrubber,
            )),
        );
        backends.insert(HarnessKind::Mock, Arc::new(MockHarness::default()));

        Self {
            primary: cfg.primary,
            fallback: cfg.fallback,
            backends,
            limits: GlobalConcurrencyLimits::new(),
        }
    }

    pub fn primary_kind(&self) -> HarnessKind {
        self.primary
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

    /// Registers or replaces a harness backend implementation for a given `HarnessKind`.
    pub fn register_backend(&mut self, kind: HarnessKind, backend: Arc<dyn AgentHarness>) {
        self.backends.insert(kind, backend);
    }

    pub fn resolve(
        &self,
        requested: Option<HarnessKind>,
    ) -> Result<Arc<dyn AgentHarness>, HarnessError> {
        let target = requested.unwrap_or(self.primary);
        if let Some(h) = self.backends.get(&target) {
            return Ok(h.clone());
        }
        if let Some(h) = self.backends.get(&self.fallback) {
            return Ok(h.clone());
        }
        Err(HarnessError::NotConfigured(target))
    }

    pub fn available_kinds(&self) -> Vec<HarnessKind> {
        let mut kinds: Vec<HarnessKind> = self.backends.keys().copied().collect();
        kinds.sort_by_key(|k| k.as_str());
        kinds
    }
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
            user_message: "hi".into(),
            external_conversation_id: None,
            model_override: None,
            timeout_secs: 10,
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
}
