pub mod agy;
pub mod pi;
pub mod process;

pub use agy::{AgyAcpHarness, AgyStreamJsonHarness};
pub use meridian_types::scrub;
pub use pi::{PiJsonHarness, PiRpcHarness};

use async_trait::async_trait;
use meridian_types::{HarnessConfig, HarnessKind, ModelTier, SecretScrubber, ThreadId, TurnId};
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
    TextDelta { delta: String },
    ThinkingDelta { delta: String },
    ConversationLinked { conversation_id: String },
    Status { message: String },
}

/// Harness-agnostic streaming execution trait (docs/DESIGN.md §8.4).
/// Direct HTTP APIs (Anthropic, Gemini SSE) implement this same trait without changing kernel or server.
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
}

/// Deterministic mock harness for unit tests, integration tests, and offline verification.
#[derive(Debug, Clone)]
pub struct MockHarness {
    pub chunk_delay_ms: u64,
}

impl Default for MockHarness {
    fn default() -> Self {
        Self { chunk_delay_ms: 5 }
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
        let reply = format!(
            "Meridian mock response (read-only) for: {}",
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

/// Routes turn steps to the configured `AgentHarness` implementation (defaulting to `agy` with `pi` available).
#[derive(Clone)]
pub struct HarnessRouter {
    primary: HarnessKind,
    fallback: HarnessKind,
    backends: HashMap<HarnessKind, Arc<dyn AgentHarness>>,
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
        }
    }

    pub fn primary_kind(&self) -> HarnessKind {
        self.primary
    }

    pub fn get(&self, kind: HarnessKind) -> Option<Arc<dyn AgentHarness>> {
        self.backends.get(&kind).cloned()
    }

    pub fn resolve(&self, requested: Option<HarnessKind>) -> Result<Arc<dyn AgentHarness>, HarnessError> {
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
