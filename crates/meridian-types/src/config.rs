use crate::{HarnessKind, ModelTier, NotificationPolicyConfig, WakeBudgetConfig};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::path::{Path, PathBuf};
use std::str::FromStr;
use thiserror::Error;

/// Accepted effort values for `agy --effort`.
pub const VALID_AGY_EFFORTS: &[&str] = &["none", "low", "medium", "high", "xhigh", "max"];

/// Default maximum byte size for `system_prompt_file` (64 KiB).
pub const DEFAULT_SYSTEM_PROMPT_MAX_BYTES: usize = 64 * 1024;
/// Hard upper bound for `system_prompt_max_bytes` (1 MiB).
pub const MAX_SYSTEM_PROMPT_MAX_BYTES: usize = 1024 * 1024;
/// Default timeout (seconds) for optional Helium LLM compaction summarization.
pub const DEFAULT_COMPACTION_LLM_TIMEOUT_SECS: u64 = 25;
/// Default max characters of span transcript fed into Helium compaction summarization.
pub const DEFAULT_COMPACTION_MAX_INPUT_CHARS: usize = 48_000;
/// Default timeout (seconds) for async Helium thread auto-titling.
pub const DEFAULT_AUTO_TITLE_TIMEOUT_SECS: u64 = 15;
/// Default timeout (seconds) for async Helium decision-option derivation.
pub const DEFAULT_DECISION_OPTIONS_TIMEOUT_SECS: u64 = 12;

/// Resolved `agy` model and effort pair for either interactive chat or scheduled proactive runs.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResolvedAgyModelConfig {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub agy_model: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub agy_effort: Option<String>,
    pub override_active: bool,
}

impl ResolvedAgyModelConfig {
    pub fn format_diagnostic(&self) -> String {
        let model = self.agy_model.as_deref().unwrap_or("default");
        let effort = self.agy_effort.as_deref().unwrap_or("default");
        format!("agy_model={model}, agy_effort={effort}")
    }
}

/// Permanently prohibited MCP server identifiers.
pub const FORBIDDEN_SERVERS: &[&str] = &["admitter"];

/// The 14 permitted read-only/allowlisted mcp-mux upstreams from docs/DESIGN.md.
pub const DEFAULT_ALLOWED_SERVERS: &[&str] = &[
    "context7",
    "deployer",
    "grafana",
    "kubernetes",
    "linear",
    "memory",
    "notion",
    "playwright",
    "radar",
    "slack",
    "unifi",
    "victorialogs",
    "victoriametrics",
    "victoriatraces",
];

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum ConfigError {
    #[error("security policy violation at config/boot layer: forbidden server '{server}' ({rule})")]
    SecurityPolicyViolation { server: String, rule: String },
    #[error("invalid server identifier '{server}': {reason}")]
    InvalidServerName { server: String, reason: String },
    #[error("invalid configuration: {0}")]
    Invalid(String),
}

/// Percent-decode a single pass and normalize ASCII casing/whitespace for strict security checks.
pub fn normalize_server_name(raw: &str) -> String {
    let trimmed = raw.trim();
    let mut decoded = Vec::with_capacity(trimmed.len());
    let bytes = trimmed.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let (Some(hi), Some(lo)) = (hex_val(bytes[i + 1]), hex_val(bytes[i + 2])) {
                decoded.push((hi << 4) | lo);
                i += 3;
                continue;
            }
        }
        decoded.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&decoded)
        .trim()
        .to_ascii_lowercase()
}

fn hex_val(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

/// Returns true if the server name refers to a permanently forbidden server (e.g., admitter)
/// in any casing, percent-encoding, whitespace, or path-embedded form.
pub fn is_forbidden_server(raw: &str) -> bool {
    let norm = normalize_server_name(raw);
    let compact: String = norm
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || *c == '-' || *c == '_')
        .collect();
    FORBIDDEN_SERVERS
        .iter()
        .any(|f| norm == *f || norm.contains(f) || compact == *f || compact.contains(f))
}

/// Returns true if a tool pattern attempts to enable harness-side MCP tools (which must stay
/// disabled so Meridian's own MCP broker and 3-layer admitter exclusion cannot be bypassed).
pub fn is_harness_mcp_tool_pattern(raw: &str) -> bool {
    let norm = normalize_server_name(raw);
    norm == "mcp"
        || norm == "call_mcp_tool"
        || norm == "list_resources"
        || norm == "read_resource"
        || norm.starts_with("mcp__")
        || norm.starts_with("mcp(")
        || norm.starts_with("mcp:")
        || norm.starts_with("mcp.")
}

/// Returns true if an environment variable name is secret, credential-bearing, or otherwise
/// prohibited from being forwarded into isolated harness subprocesses via `inherit_env`.
pub fn is_forbidden_subprocess_env_var(name: &str) -> bool {
    let trimmed = name.trim();
    if trimmed.is_empty()
        || !trimmed
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_')
        || trimmed.chars().next().is_none_or(|c| c.is_ascii_digit())
    {
        return true;
    }

    if is_forbidden_server(trimmed) {
        return true;
    }

    let upper = trimmed.to_ascii_uppercase();
    const EXACT_DENY: &[&str] = &[
        "MCP_MUX_TOKEN",
        "MERIDIAN_MCP_TOKEN",
        "MERIDIAN_MCP_TOKEN_PATH",
        "MERIDIAN_ISOLATED_WORKER",
        "QUARTERMASTER_TASK",
        "DATABASE_URL",
        "PGPASSWORD",
        "REDIS_URL",
        "SSH_AUTH_SOCK",
        "SSH_AGENT_PID",
        "GPG_AGENT_INFO",
        "LD_PRELOAD",
        "DYLD_INSERT_LIBRARIES",
        "GOOGLE_APPLICATION_CREDENTIALS",
    ];
    if EXACT_DENY.contains(&upper.as_str()) {
        return true;
    }

    const SUBSTRING_DENY: &[&str] = &[
        "TOKEN",
        "SECRET",
        "KEY",
        "PASS",
        "AUTH",
        "CRED",
        "COOKIE",
        "BEARER",
        "PRIVATE",
        "SIGNING",
        "VAPID",
        "MCP_MUX",
        "MERIDIAN_MCP",
        "ADMITTER",
        "AWS_",
        "AZURE_",
        "GCP_",
        "SSH_",
        "GPG_",
        "NETRC",
        "OPENAI_",
        "ANTHROPIC_",
        "GEMINI_",
        "META_API",
        "GROQ_",
        "MISTRAL_",
        "OPENROUTER_",
        "XAI_",
        "DEEPSEEK_",
        "CLOUDFLARE_",
        "SLACK_",
        "LINEAR_",
        "NOTION_",
        "GITHUB_",
        "GH_",
    ];
    SUBSTRING_DENY.iter().any(|needle| upper.contains(needle))
}

/// Generic execution policy mode applied across all Meridian harness adapters.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum HarnessExecutionMode {
    /// Read-only / sandboxed default: `agy` runs with `--sandbox` and denies `command(*)` and
    /// `mcp(*)`; `pi` disables tools (`--no-tools`, or `read,edit,write` on `pi_rpc` when W1 local
    /// is granted).
    #[default]
    Strict,
    /// Broad developer allowlist with `--sandbox` enabled for `agy` (`proceed-in-sandbox`) and
    /// built-in tools enabled for `pi`, while destructive and secret-exfil patterns stay denied.
    Liberal,
    /// Full local tool access without `--sandbox` (`agy`: `always-proceed`, `agy acp`: omit
    /// `--sandbox` and policy-approve permission prompts, `pi`: default tools enabled).
    /// NEVER passes `--dangerously-skip-permissions`; admitter, harness-side MCP disable,
    /// token isolation, and Meridian W2 approval invariants remain unconditionally enforced.
    Unsandboxed,
}

impl HarnessExecutionMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Strict => "strict",
            Self::Liberal => "liberal",
            Self::Unsandboxed => "unsandboxed",
        }
    }
}

impl fmt::Display for HarnessExecutionMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for HarnessExecutionMode {
    type Err = ConfigError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim() {
            "strict" => Ok(Self::Strict),
            "liberal" => Ok(Self::Liberal),
            "unsandboxed" => Ok(Self::Unsandboxed),
            other => Err(ConfigError::Invalid(format!(
                "unknown harness.execution_mode '{other}': expected one of \"strict\", \"liberal\", \"unsandboxed\""
            ))),
        }
    }
}

impl<'de> Deserialize<'de> for HarnessExecutionMode {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let raw = String::deserialize(deserializer)?;
        raw.parse::<Self>().map_err(serde::de::Error::custom)
    }
}

/// Execution context role used to resolve `[harness]`, `[harness.background]`, and `[harness.roles.*]`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HarnessRole {
    Chat,
    Background,
    Subagent,
    LlmStep,
    Critic,
}

impl HarnessRole {
    pub const ALL: [Self; 5] = [
        Self::Chat,
        Self::Background,
        Self::Subagent,
        Self::LlmStep,
        Self::Critic,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Chat => "chat",
            Self::Background => "background",
            Self::Subagent => "subagent",
            Self::LlmStep => "llm_step",
            Self::Critic => "critic",
        }
    }

    pub fn is_background(self) -> bool {
        !matches!(self, Self::Chat)
    }
}

impl fmt::Display for HarnessRole {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for HarnessRole {
    type Err = ConfigError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim() {
            "chat" => Ok(Self::Chat),
            "background" => Ok(Self::Background),
            "subagent" => Ok(Self::Subagent),
            "llm_step" => Ok(Self::LlmStep),
            "critic" => Ok(Self::Critic),
            other => Err(ConfigError::Invalid(format!(
                "unknown harness role '{other}': expected one of \"chat\", \"background\", \"subagent\", \"llm_step\", \"critic\""
            ))),
        }
    }
}

/// Optional override block for `[harness.background]` or `[harness.roles.<role>]`.
/// Unset fields inherit from `[harness]` (and role overrides for background roles inherit from
/// `[harness.background]`). Explicit `deny_tools` / `deny_commands` merge with parent deny lists.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct HarnessPolicyOverride {
    #[serde(default)]
    pub execution_mode: Option<HarnessExecutionMode>,
    #[serde(default)]
    pub allow_tools: Option<Vec<String>>,
    #[serde(default)]
    pub deny_tools: Option<Vec<String>>,
    #[serde(default)]
    pub allow_commands: Option<Vec<String>>,
    #[serde(default)]
    pub deny_commands: Option<Vec<String>>,
    #[serde(default)]
    pub working_dir: Option<PathBuf>,
    #[serde(default)]
    pub inherit_env: Option<Vec<String>>,
}

/// Fully resolved generic harness execution policy for a specific execution role.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResolvedHarnessPolicyConfig {
    pub execution_mode: HarnessExecutionMode,
    pub allow_tools: Vec<String>,
    pub deny_tools: Vec<String>,
    pub allow_commands: Vec<String>,
    pub deny_commands: Vec<String>,
    pub working_dir: Option<PathBuf>,
    pub inherit_env: Vec<String>,
}

impl Default for ResolvedHarnessPolicyConfig {
    fn default() -> Self {
        Self {
            execution_mode: HarnessExecutionMode::Strict,
            allow_tools: Vec::new(),
            deny_tools: Vec::new(),
            allow_commands: Vec::new(),
            deny_commands: Vec::new(),
            working_dir: None,
            inherit_env: Vec::new(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MeridianConfig {
    #[serde(default)]
    pub server: ServerConfig,
    #[serde(default)]
    pub auth: AuthConfig,
    #[serde(default)]
    pub harness: HarnessConfig,
    #[serde(default)]
    pub mcp: McpConfig,
    #[serde(default)]
    pub notifications: NotificationPolicyConfig,
    #[serde(default)]
    pub inbox_expiry: InboxExpiryConfig,
    #[serde(default)]
    pub memory: MemoryConfig,
    #[serde(default)]
    pub compaction: CompactionConfig,
    #[serde(default)]
    pub proactive: ProactiveConfig,
    #[serde(default)]
    pub skills: SkillsConfig,
    #[serde(default)]
    pub quartermaster: QuartermasterConfig,
    #[serde(default)]
    pub web: WebConfig,
    #[serde(default)]
    pub watches: WatchesConfig,
    #[serde(default)]
    pub media: MediaConfig,
    #[serde(default = "default_data_dir")]
    pub data_dir: PathBuf,
    /// Optional path to a Markdown/text file of custom operator instructions folded into Tier 0.
    /// Supports leading `~/` expansion. When unset (or missing/empty/unreadable/over-cap at
    /// runtime), Meridian falls back to the built-in default Tier-0 prompt byte-for-byte.
    #[serde(default)]
    pub system_prompt_file: Option<PathBuf>,
    /// Maximum allowed byte size for `system_prompt_file` (default 64 KiB = 65,536 bytes).
    /// Files exceeding this cap are rejected with a warning and fall back to the built-in default.
    #[serde(default = "default_system_prompt_max_bytes")]
    pub system_prompt_max_bytes: usize,
}

impl Default for MeridianConfig {
    fn default() -> Self {
        Self {
            server: ServerConfig::default(),
            auth: AuthConfig::default(),
            harness: HarnessConfig::default(),
            mcp: McpConfig::default(),
            notifications: NotificationPolicyConfig::default(),
            inbox_expiry: InboxExpiryConfig::default(),
            memory: MemoryConfig::default(),
            compaction: CompactionConfig::default(),
            proactive: ProactiveConfig::default(),
            skills: SkillsConfig::default(),
            quartermaster: QuartermasterConfig::default(),
            web: WebConfig::default(),
            watches: WatchesConfig::default(),
            media: MediaConfig::default(),
            data_dir: default_data_dir(),
            system_prompt_file: None,
            system_prompt_max_bytes: default_system_prompt_max_bytes(),
        }
    }
}

impl MeridianConfig {
    /// Layer-1 security gate: refuses to boot if `admitter` appears anywhere in config
    /// or if server/harness/MCP settings violate invariants.
    pub fn validate(&self) -> Result<(), ConfigError> {
        self.mcp.validate()?;
        self.harness.validate()?;
        self.compaction.validate()?;
        self.proactive.validate()?;
        self.inbox_expiry.validate()?;
        self.quartermaster.validate()?;
        self.web.validate()?;
        self.watches.validate()?;
        self.effective_watches_config().validate()?;
        self.media.validate()?;
        let chat_agy = self.resolve_chat_agy_model();
        validate_agy_model_effort(
            "[harness]",
            chat_agy.agy_model.as_deref(),
            chat_agy.agy_effort.as_deref(),
        )?;
        let proactive_agy = self.resolve_proactive_agy_model();
        validate_agy_model_effort(
            "[proactive]",
            proactive_agy.agy_model.as_deref(),
            proactive_agy.agy_effort.as_deref(),
        )?;
        let expiry_agy = self.resolve_inbox_expiry_agy_model();
        validate_agy_model_effort(
            "[inbox_expiry]",
            expiry_agy.agy_model.as_deref(),
            expiry_agy.agy_effort.as_deref(),
        )?;
        if !self.server.listen_addr.starts_with("127.0.0.1:")
            && !self.server.listen_addr.starts_with("[::1]:")
            && !self.server.listen_addr.starts_with("localhost:")
        {
            return Err(ConfigError::Invalid(format!(
                "listen_addr '{}' must bind loopback only (127.0.0.1, [::1], or localhost)",
                self.server.listen_addr
            )));
        }
        if self.system_prompt_max_bytes == 0
            || self.system_prompt_max_bytes > MAX_SYSTEM_PROMPT_MAX_BYTES
        {
            return Err(ConfigError::Invalid(format!(
                "system_prompt_max_bytes '{}' must be in 1..={MAX_SYSTEM_PROMPT_MAX_BYTES}",
                self.system_prompt_max_bytes
            )));
        }
        if let Some(ref p) = self.system_prompt_file {
            let s = p.to_string_lossy();
            if s.trim().is_empty() || s.chars().any(|c| c.is_control()) {
                return Err(ConfigError::Invalid(format!(
                    "system_prompt_file '{s}' must be a non-empty path without control characters"
                )));
            }
        }
        Ok(())
    }

    /// Resolves the `agy` model/effort for interactive chat turns (strictly from `[harness]`).
    pub fn resolve_chat_agy_model(&self) -> ResolvedAgyModelConfig {
        self.harness.resolve_chat_agy_model()
    }

    /// Resolves the `agy` model/effort for scheduled proactive runs (Atlas cadences & sentinel
    /// Stage-2 triage), applying `[proactive]` overrides with field-by-field fallback to `[harness]`.
    pub fn resolve_proactive_agy_model(&self) -> ResolvedAgyModelConfig {
        self.proactive.resolve_agy_model(&self.harness)
    }

    /// Resolves the `agy` model/effort for fallback Inbox expiry model checks, applying
    /// `[inbox_expiry]` overrides, falling back to `[proactive]` when configured, and finally
    /// defaulting to Helium (`gemini-helium-medium` / `medium`) so interactive Neon settings
    /// are never used when `[proactive]` is unset.
    pub fn resolve_inbox_expiry_agy_model(&self) -> ResolvedAgyModelConfig {
        self.inbox_expiry
            .resolve_agy_model(&self.proactive, &self.harness)
    }

    /// Returns the effective `[watches]` configuration with any `[quartermaster.watch]`
    /// alias/override fields applied.
    pub fn effective_watches_config(&self) -> WatchesConfig {
        let mut cfg = self.watches.clone();
        if let Some(ref ov) = self.quartermaster.watch {
            if let Some(enabled) = ov.enabled {
                cfg.quartermaster = enabled;
            }
            if let Some(secs) = ov.poll_interval_secs {
                cfg.poll_interval_secs = secs;
            }
            if let Some(hrs) = ov.max_duration_hours {
                cfg.max_duration_hours = hrs;
            }
            if let Some(inc) = ov.include_catchup {
                cfg.include_catchup = inc;
            }
        }
        cfg
    }

    /// Expands leading `~/` paths across config directory fields using `$HOME`.
    pub fn expand_home_paths(&mut self) {
        self.data_dir = expand_tilde_path(&self.data_dir);
        self.mcp.token_path = expand_tilde_path(&self.mcp.token_path);
        self.skills.skills_dir = expand_tilde_path(&self.skills.skills_dir);
        if let Some(ref wd) = self.harness.working_dir {
            self.harness.working_dir = Some(expand_tilde_path(wd));
        }
        if let Some(ref mut bg) = self.harness.background {
            if let Some(ref wd) = bg.working_dir {
                bg.working_dir = Some(expand_tilde_path(wd));
            }
        }
        for ov in self.harness.roles.values_mut() {
            if let Some(ref wd) = ov.working_dir {
                ov.working_dir = Some(expand_tilde_path(wd));
            }
        }
        if let Some(ref p) = self.media.stt.whisper_model_path {
            self.media.stt.whisper_model_path = Some(expand_tilde_path(p));
        }
        if let Some(ref p) = self.media.tts.piper_model_path {
            self.media.tts.piper_model_path = Some(expand_tilde_path(p));
        }
        if let Some(ref p) = self.system_prompt_file {
            self.system_prompt_file = Some(expand_tilde_path(p));
        }
    }
}

fn expand_tilde_path(path: &Path) -> PathBuf {
    let s = path.to_string_lossy();
    if let Some(rest) = s.strip_prefix("~/") {
        if let Ok(home) = std::env::var("HOME") {
            return PathBuf::from(home).join(rest);
        }
    }
    path.to_path_buf()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ServerConfig {
    #[serde(default = "default_listen_addr")]
    pub listen_addr: String,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            listen_addr: default_listen_addr(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AuthConfig {
    /// Optional expected Tailscale-User-Login header value when served via tailscale serve.
    /// Direct local loopback clients (`127.0.0.1`, `::1`, IPv4-mapped loopback) with NO
    /// Tailscale or reverse-proxy forwarding headers (`Tailscale-*`, `X-Forwarded-*`,
    /// `X-Real-IP`, `Forwarded`) are exempt so local `mrd`/`curl` succeed while Tailscale Serve
    /// traffic (which injects forwarding/Tailscale headers) is always strictly checked.
    /// When None (e.g. direct local loopback dev), Tailscale identity checks are disabled.
    #[serde(default)]
    pub allowed_tailscale_login: Option<String>,
    /// Require CSRF header on mutating API calls.
    #[serde(default = "default_true")]
    pub require_csrf: bool,
    /// Require valid `meridian_session` cookie on all API requests (other than `/api/v1/health`).
    /// Note: browser-originated requests (`Origin` or `Sec-Fetch-Site`) and any supplied cookie are
    /// ALWAYS validated regardless of this toggle.
    #[serde(default)]
    pub require_session_cookie: bool,
    /// Require WebAuthn passkey step-up assertion bound to `payload_blake3` for HighRisk W2 actions.
    #[serde(default = "default_true")]
    pub require_webauthn_stepup: bool,
    /// WebAuthn Relying Party ID (e.g. `desktop.shire-mizar.ts.net` or `localhost`).
    #[serde(default = "default_webauthn_rp_id")]
    pub webauthn_rp_id: String,
    /// Optional explicit WebAuthn allowed origin (defaults to `https://<rp_id>` or loopback origin).
    #[serde(default)]
    pub webauthn_origin: Option<String>,
}

impl Default for AuthConfig {
    fn default() -> Self {
        Self {
            allowed_tailscale_login: None,
            require_csrf: true,
            require_session_cookie: false,
            require_webauthn_stepup: true,
            webauthn_rp_id: default_webauthn_rp_id(),
            webauthn_origin: None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HarnessConfig {
    #[serde(default)]
    pub primary: HarnessKind,
    #[serde(default = "default_fallback_harness")]
    pub fallback: HarnessKind,
    #[serde(default)]
    pub default_tier: ModelTier,
    #[serde(default = "default_agy_bin")]
    pub agy_bin: String,
    #[serde(default = "default_pi_bin")]
    pub pi_bin: String,
    /// Optional model override for agy (empty = agy default).
    #[serde(default)]
    pub agy_model: Option<String>,
    /// Optional effort level for agy (low|medium|high).
    #[serde(default)]
    pub agy_effort: Option<String>,
    /// Optional provider for pi (e.g. "meta").
    #[serde(default = "default_pi_provider")]
    pub pi_provider: Option<String>,
    /// Optional model for pi (e.g. "muse-spark-1.2").
    #[serde(default = "default_pi_model")]
    pub pi_model: Option<String>,
    /// Legacy per-turn timeout in seconds (deprecated; kept for backwards compatibility with
    /// existing `meridian.toml` files). Prefer `turn_idle_timeout_secs` and
    /// `turn_max_duration_secs` instead.
    #[serde(default = "default_turn_timeout_secs")]
    pub turn_timeout_secs: u64,
    /// No-progress (idle) timeout in seconds for interactive chat turns, reset whenever the
    /// harness emits stream activity (default: 300s = 5 minutes). Time spent
    /// inside an in-flight harness tool call (for example a long silent build) does not count as
    /// idle; the overall ceiling still applies.
    #[serde(default = "default_turn_idle_timeout_secs")]
    pub turn_idle_timeout_secs: u64,
    /// Generous overall wall-clock ceiling in seconds for a chat turn so a runaway turn still
    /// terminates (default: 14400s = 4 hours).
    #[serde(default = "default_turn_max_duration_secs")]
    pub turn_max_duration_secs: u64,
    /// Seconds of ongoing foreground turn work after which Meridian promotes the turn to the
    /// background, notifies the user in-thread, and keeps chat usable (default: 120s; 0 disables).
    #[serde(default = "default_background_promote_after_secs")]
    pub background_promote_after_secs: u64,
    /// No-progress (idle) timeout in seconds for Meridian background worker nodes
    /// (default: 600s = 10 minutes).
    #[serde(default = "default_worker_idle_timeout_secs")]
    pub worker_idle_timeout_secs: u64,
    /// Overall wall-clock ceiling in seconds for Meridian background worker nodes
    /// (default: 28800s = 8 hours; never clamped to `turn_timeout_secs`).
    #[serde(default = "default_worker_max_duration_secs")]
    pub worker_max_duration_secs: u64,
    /// Generic execution policy mode applied across all harness adapters:
    /// `"unsandboxed"` (default), `"liberal"`, or `"strict"`.
    #[serde(default = "default_harness_execution_mode")]
    pub execution_mode: HarnessExecutionMode,
    /// Additional allowed tool names/patterns (harness-side MCP and `admitter` remain forbidden).
    #[serde(default)]
    pub allow_tools: Vec<String>,
    /// Explicitly denied tool names/patterns (takes precedence over `allow_tools`).
    #[serde(default)]
    pub deny_tools: Vec<String>,
    /// Additional allowed shell command prefixes/patterns.
    #[serde(default)]
    pub allow_commands: Vec<String>,
    /// Explicitly denied shell command prefixes/patterns (takes precedence over `allow_commands`).
    #[serde(default)]
    pub deny_commands: Vec<String>,
    /// Optional working directory override for harness subprocesses (defaults to per-turn scratch_cwd).
    #[serde(default)]
    pub working_dir: Option<PathBuf>,
    /// Optional extra non-secret environment variable names forwarded into harness subprocesses.
    /// Secret/token/credential variables (including MCP_MUX_TOKEN, AWS_*, *_API_KEY) are rejected.
    #[serde(default)]
    pub inherit_env: Vec<String>,
    /// Optional override for background DAG workers (`[harness.background]`).
    /// Unset fields inherit from `[harness]`; deny lists merge with `[harness]`.
    #[serde(default)]
    pub background: Option<HarnessPolicyOverride>,
    /// Optional per-role overrides (`[harness.roles.<role>]`, where `<role>` is one of
    /// `chat`, `background`, `subagent`, `llm_step`, `critic`).
    #[serde(default)]
    pub roles: BTreeMap<String, HarnessPolicyOverride>,
    /// Explicitly register the mock harness in available_harnesses (defaults to false in prod;
    /// mock is always registered when primary = mock or fallback = mock).
    #[serde(default)]
    pub enable_mock: bool,
}

impl Default for HarnessConfig {
    fn default() -> Self {
        Self {
            primary: HarnessKind::AgyStreamJson,
            fallback: HarnessKind::PiJson,
            default_tier: ModelTier::T1Balanced,
            agy_bin: default_agy_bin(),
            pi_bin: default_pi_bin(),
            agy_model: None,
            agy_effort: None,
            pi_provider: default_pi_provider(),
            pi_model: default_pi_model(),
            turn_timeout_secs: default_turn_timeout_secs(),
            turn_idle_timeout_secs: default_turn_idle_timeout_secs(),
            turn_max_duration_secs: default_turn_max_duration_secs(),
            background_promote_after_secs: default_background_promote_after_secs(),
            worker_idle_timeout_secs: default_worker_idle_timeout_secs(),
            worker_max_duration_secs: default_worker_max_duration_secs(),
            execution_mode: default_harness_execution_mode(),
            allow_tools: Vec::new(),
            deny_tools: Vec::new(),
            allow_commands: Vec::new(),
            deny_commands: Vec::new(),
            working_dir: None,
            inherit_env: Vec::new(),
            background: None,
            roles: BTreeMap::new(),
            enable_mock: false,
        }
    }
}

impl HarnessConfig {
    /// Validates `[harness]`, `[harness.background]`, and `[harness.roles.*]` against security
    /// invariants (no `admitter`, no harness-side MCP allowlisting, no secret `inherit_env`, valid roles).
    pub fn validate(&self) -> Result<(), ConfigError> {
        if self.turn_idle_timeout_secs == 0 || self.turn_idle_timeout_secs > 86_400 {
            return Err(ConfigError::Invalid(format!(
                "harness.turn_idle_timeout_secs '{}' must be in 1..=86400",
                self.turn_idle_timeout_secs
            )));
        }
        if self.turn_max_duration_secs == 0 || self.turn_max_duration_secs > 86_400 {
            return Err(ConfigError::Invalid(format!(
                "harness.turn_max_duration_secs '{}' must be in 1..=86400",
                self.turn_max_duration_secs
            )));
        }
        if self.turn_max_duration_secs < self.turn_idle_timeout_secs {
            return Err(ConfigError::Invalid(format!(
                "harness.turn_max_duration_secs ({}) must be >= harness.turn_idle_timeout_secs ({})",
                self.turn_max_duration_secs, self.turn_idle_timeout_secs
            )));
        }
        if self.background_promote_after_secs > 86_400 {
            return Err(ConfigError::Invalid(format!(
                "harness.background_promote_after_secs '{}' must be in 0..=86400",
                self.background_promote_after_secs
            )));
        }
        if self.worker_idle_timeout_secs == 0 || self.worker_idle_timeout_secs > 86_400 {
            return Err(ConfigError::Invalid(format!(
                "harness.worker_idle_timeout_secs '{}' must be in 1..=86400",
                self.worker_idle_timeout_secs
            )));
        }
        if self.worker_max_duration_secs == 0 || self.worker_max_duration_secs > 86_400 {
            return Err(ConfigError::Invalid(format!(
                "harness.worker_max_duration_secs '{}' must be in 1..=86400",
                self.worker_max_duration_secs
            )));
        }
        if self.worker_max_duration_secs < self.worker_idle_timeout_secs {
            return Err(ConfigError::Invalid(format!(
                "harness.worker_max_duration_secs ({}) must be >= harness.worker_idle_timeout_secs ({})",
                self.worker_max_duration_secs, self.worker_idle_timeout_secs
            )));
        }
        validate_policy_fields(
            "harness",
            &self.allow_tools,
            &self.deny_tools,
            &self.allow_commands,
            &self.deny_commands,
            self.working_dir.as_deref(),
            &self.inherit_env,
        )?;
        if let Some(ref bg) = self.background {
            validate_policy_override("harness.background", bg)?;
        }
        for (role_name, ov) in &self.roles {
            let role = HarnessRole::from_str(role_name)?;
            validate_policy_override(&format!("harness.roles.{role_name}"), ov)?;
            if role == HarnessRole::Critic {
                if let Some(mode) = ov.execution_mode
                    && mode != HarnessExecutionMode::Strict
                {
                    return Err(ConfigError::Invalid(format!(
                        "harness.roles.critic.execution_mode '{mode}' is forbidden: the independent critic must stay strict and read-only"
                    )));
                }
                if ov.allow_tools.as_deref().is_some_and(|v| !v.is_empty()) {
                    return Err(ConfigError::Invalid(
                        "harness.roles.critic.allow_tools must be empty: the independent critic must stay strict and read-only"
                            .to_string(),
                    ));
                }
                if ov.allow_commands.as_deref().is_some_and(|v| !v.is_empty()) {
                    return Err(ConfigError::Invalid(
                        "harness.roles.critic.allow_commands must be empty: the independent critic must stay strict and read-only"
                            .to_string(),
                    ));
                }
            }
        }
        Ok(())
    }

    /// Resolves the `agy` model and effort used for interactive chat turns.
    pub fn resolve_chat_agy_model(&self) -> ResolvedAgyModelConfig {
        ResolvedAgyModelConfig {
            agy_model: normalize_opt_model(self.agy_model.as_deref()),
            agy_effort: normalize_opt_effort(self.agy_effort.as_deref()),
            override_active: false,
        }
    }

    /// Returns the explicit `[harness.background]` execution mode override if configured.
    pub fn background_execution_mode(&self) -> Option<HarnessExecutionMode> {
        self.background.as_ref().and_then(|b| b.execution_mode)
    }

    /// Returns explicit per-role execution mode overrides from `[harness.roles.*]`.
    pub fn role_execution_modes(&self) -> BTreeMap<String, HarnessExecutionMode> {
        self.roles
            .iter()
            .filter_map(|(k, v)| v.execution_mode.map(|m| (k.clone(), m)))
            .collect()
    }

    /// Resolves the effective generic harness policy for the given execution role.
    ///
    /// Precedence:
    /// - `Chat`: `[harness]` -> `[harness.roles.chat]`
    /// - Background roles (`Background`, `Subagent`, `LlmStep`, `Critic`):
    ///   `[harness]` -> `[harness.background]` -> `[harness.roles.<role>]`
    pub fn resolve_policy(&self, role: HarnessRole) -> ResolvedHarnessPolicyConfig {
        let mut resolved = ResolvedHarnessPolicyConfig {
            execution_mode: self.execution_mode,
            allow_tools: self.allow_tools.clone(),
            deny_tools: self.deny_tools.clone(),
            allow_commands: self.allow_commands.clone(),
            deny_commands: self.deny_commands.clone(),
            working_dir: self.working_dir.clone(),
            inherit_env: self.inherit_env.clone(),
        };
        if role.is_background() {
            if let Some(ref bg) = self.background {
                apply_policy_override(&mut resolved, bg);
            }
        }
        if let Some(role_ov) = self.roles.get(role.as_str()) {
            apply_policy_override(&mut resolved, role_ov);
        }
        if role == HarnessRole::Critic {
            // Hard invariant: the Independent Critic ALWAYS executes in strict read-only mode,
            // even when `[harness]` or `[harness.background]` is `liberal` or `unsandboxed`.
            resolved.execution_mode = HarnessExecutionMode::Strict;
            resolved.allow_tools.clear();
            resolved.allow_commands.clear();
        }
        resolved
    }
}

fn apply_policy_override(target: &mut ResolvedHarnessPolicyConfig, ov: &HarnessPolicyOverride) {
    if let Some(mode) = ov.execution_mode {
        target.execution_mode = mode;
    }
    if let Some(ref allow_tools) = ov.allow_tools {
        target.allow_tools = allow_tools.clone();
    }
    if let Some(ref deny_tools) = ov.deny_tools {
        for item in deny_tools {
            if !target.deny_tools.iter().any(|existing| existing == item) {
                target.deny_tools.push(item.clone());
            }
        }
    }
    if let Some(ref allow_commands) = ov.allow_commands {
        target.allow_commands = allow_commands.clone();
    }
    if let Some(ref deny_commands) = ov.deny_commands {
        for item in deny_commands {
            if !target.deny_commands.iter().any(|existing| existing == item) {
                target.deny_commands.push(item.clone());
            }
        }
    }
    if let Some(ref working_dir) = ov.working_dir {
        target.working_dir = Some(working_dir.clone());
    }
    if let Some(ref inherit_env) = ov.inherit_env {
        target.inherit_env = inherit_env.clone();
    }
}

fn validate_policy_override(scope: &str, ov: &HarnessPolicyOverride) -> Result<(), ConfigError> {
    validate_policy_fields(
        scope,
        ov.allow_tools.as_deref().unwrap_or(&[]),
        ov.deny_tools.as_deref().unwrap_or(&[]),
        ov.allow_commands.as_deref().unwrap_or(&[]),
        ov.deny_commands.as_deref().unwrap_or(&[]),
        ov.working_dir.as_deref(),
        ov.inherit_env.as_deref().unwrap_or(&[]),
    )
}

fn validate_policy_fields(
    scope: &str,
    allow_tools: &[String],
    deny_tools: &[String],
    allow_commands: &[String],
    deny_commands: &[String],
    working_dir: Option<&Path>,
    inherit_env: &[String],
) -> Result<(), ConfigError> {
    for entry in allow_tools {
        validate_non_empty_policy_entry(scope, "allow_tools", entry)?;
        if is_forbidden_server(entry) {
            return Err(ConfigError::SecurityPolicyViolation {
                server: entry.clone(),
                rule: "admitter_hard_excluded_harness_allow_tools".to_string(),
            });
        }
        if is_harness_mcp_tool_pattern(entry) {
            return Err(ConfigError::Invalid(format!(
                "{scope}.allow_tools entry '{entry}' is forbidden: harness-side MCP stays disabled; Meridian brokers MCP tools through mcp-mux"
            )));
        }
    }
    for entry in deny_tools {
        validate_non_empty_policy_entry(scope, "deny_tools", entry)?;
    }
    for entry in allow_commands {
        validate_non_empty_policy_entry(scope, "allow_commands", entry)?;
        if is_forbidden_server(entry) {
            return Err(ConfigError::SecurityPolicyViolation {
                server: entry.clone(),
                rule: "admitter_hard_excluded_harness_allow_commands".to_string(),
            });
        }
    }
    for entry in deny_commands {
        validate_non_empty_policy_entry(scope, "deny_commands", entry)?;
    }
    if let Some(wd) = working_dir {
        let s = wd.to_string_lossy();
        if s.trim().is_empty() || s.chars().any(|c| c.is_control()) {
            return Err(ConfigError::Invalid(format!(
                "{scope}.working_dir '{}' must be a non-empty path without control characters",
                s
            )));
        }
    }
    for var in inherit_env {
        if is_forbidden_server(var) {
            return Err(ConfigError::SecurityPolicyViolation {
                server: var.clone(),
                rule: "admitter_hard_excluded_harness_inherit_env".to_string(),
            });
        }
        if is_forbidden_subprocess_env_var(var) {
            return Err(ConfigError::Invalid(format!(
                "{scope}.inherit_env cannot forward secret or sensitive environment variable '{var}'"
            )));
        }
    }
    Ok(())
}

fn validate_non_empty_policy_entry(
    scope: &str,
    field: &str,
    entry: &str,
) -> Result<(), ConfigError> {
    if entry.trim().is_empty() || entry.chars().any(|c| c.is_control()) {
        return Err(ConfigError::Invalid(format!(
            "{scope}.{field} entry '{entry}' must be non-empty and free of control characters"
        )));
    }
    if entry
        .to_ascii_lowercase()
        .contains("dangerously-skip-permissions")
    {
        return Err(ConfigError::Invalid(format!(
            "{scope}.{field} entry '{entry}' references forbidden --dangerously-skip-permissions flag"
        )));
    }
    Ok(())
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct McpConfig {
    #[serde(default = "default_mcp_base_url")]
    pub base_url: String,
    #[serde(default = "default_mcp_token_path")]
    pub token_path: PathBuf,
    #[serde(default = "default_allowed_servers")]
    pub allowed_servers: BTreeSet<String>,
    /// When true, blocks all W2 external writes outright (emergency lockdown / Sprint 1 mode).
    /// When false (Sprint 2 default), W2 external writes stage a payload-hashed draft for approval.
    #[serde(default)]
    pub read_only_mode: bool,
    /// Verify that the token file has 0600 (no group/other bits) on Unix.
    #[serde(default = "default_true")]
    pub enforce_token_permissions: bool,
}

impl Default for McpConfig {
    fn default() -> Self {
        Self {
            base_url: default_mcp_base_url(),
            token_path: default_mcp_token_path(),
            allowed_servers: default_allowed_servers(),
            read_only_mode: false,
            enforce_token_permissions: true,
        }
    }
}

impl McpConfig {
    /// Layer-1 config/boot validation enforcing hard `admitter` exclusion and valid server names.
    pub fn validate(&self) -> Result<(), ConfigError> {
        if is_forbidden_server(&self.base_url) {
            return Err(ConfigError::SecurityPolicyViolation {
                server: self.base_url.clone(),
                rule: "forbidden_server_in_base_url".to_string(),
            });
        }
        for server in &self.allowed_servers {
            if is_forbidden_server(server) {
                return Err(ConfigError::SecurityPolicyViolation {
                    server: server.clone(),
                    rule: "admitter_hard_excluded_layer1_config".to_string(),
                });
            }
            let norm = server.trim();
            if norm.is_empty()
                || !norm
                    .chars()
                    .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-' || c == '_')
            {
                return Err(ConfigError::InvalidServerName {
                    server: server.clone(),
                    reason: "must contain only [a-z0-9_-]".to_string(),
                });
            }
        }
        Ok(())
    }
}

fn default_listen_addr() -> String {
    "127.0.0.1:8787".to_string()
}

fn default_true() -> bool {
    true
}

fn default_webauthn_rp_id() -> String {
    "localhost".to_string()
}

fn default_fallback_harness() -> HarnessKind {
    HarnessKind::PiJson
}

fn default_agy_bin() -> String {
    "agy".to_string()
}

fn default_pi_bin() -> String {
    "pi".to_string()
}

fn default_pi_provider() -> Option<String> {
    Some("meta".to_string())
}

fn default_pi_model() -> Option<String> {
    Some("muse-spark-1.2".to_string())
}

fn default_turn_timeout_secs() -> u64 {
    300
}

fn default_turn_idle_timeout_secs() -> u64 {
    300
}

fn default_turn_max_duration_secs() -> u64 {
    14_400
}

fn default_background_promote_after_secs() -> u64 {
    120
}

fn default_worker_idle_timeout_secs() -> u64 {
    600
}

fn default_worker_max_duration_secs() -> u64 {
    28_800
}

fn default_harness_execution_mode() -> HarnessExecutionMode {
    HarnessExecutionMode::Unsandboxed
}

fn default_mcp_base_url() -> String {
    "http://127.0.0.1:9444".to_string()
}

fn default_mcp_token_path() -> PathBuf {
    if let Ok(xdg) = std::env::var("XDG_STATE_HOME") {
        PathBuf::from(xdg).join("mcp-mux/token")
    } else if let Ok(home) = std::env::var("HOME") {
        PathBuf::from(home).join(".local/state/mcp-mux/token")
    } else {
        PathBuf::from(".local/state/mcp-mux/token")
    }
}

fn default_data_dir() -> PathBuf {
    if let Ok(xdg) = std::env::var("XDG_DATA_HOME") {
        PathBuf::from(xdg).join("meridian")
    } else if let Ok(home) = std::env::var("HOME") {
        PathBuf::from(home).join(".local/share/meridian")
    } else {
        PathBuf::from("./data")
    }
}

fn default_system_prompt_max_bytes() -> usize {
    DEFAULT_SYSTEM_PROMPT_MAX_BYTES
}

fn default_allowed_servers() -> BTreeSet<String> {
    DEFAULT_ALLOWED_SERVERS
        .iter()
        .map(|s| (*s).to_string())
        .collect()
}

/// Bi-temporal memory & local ONNX embedding configuration (docs/DESIGN.md §5.3).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MemoryConfig {
    /// Optional path to local ONNX embedding model (`nomic-embed-text-v1.5` or `bge-base-en-v1.5`).
    /// When absent, falls back deterministically to the built-in 768-d local embedder.
    #[serde(default)]
    pub onnx_model_path: Option<PathBuf>,
    /// Optional path to WordPiece vocab.txt or tokenizer.json alongside the ONNX model.
    #[serde(default)]
    pub onnx_tokenizer_path: Option<PathBuf>,
    /// Optional path to `libonnxruntime.so` for `ort` dynamic loading.
    #[serde(default)]
    pub ort_dylib_path: Option<PathBuf>,
    /// Default token budget packed into Tier-3 memory snippets per turn.
    #[serde(default = "default_memory_token_budget")]
    pub retrieval_token_budget: u64,
    /// When true, automated/untrusted turn memory extractions stage pending proposals for approval.
    #[serde(default = "default_true")]
    pub gate_untrusted_proposals: bool,
}

impl Default for MemoryConfig {
    fn default() -> Self {
        Self {
            onnx_model_path: None,
            onnx_tokenizer_path: None,
            ort_dylib_path: None,
            retrieval_token_budget: default_memory_token_budget(),
            gate_untrusted_proposals: true,
        }
    }
}

/// Optional structured Helium LLM summarization layered on top of Meridian's deterministic
/// lossless CAS pointer compaction (`[compaction]`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CompactionConfig {
    /// Enable optional structured Helium LLM summarization during compaction.
    /// Defaults to `false` (off) to preserve zero-cost/zero-latency deterministic heuristic
    /// compaction unless explicitly opted in. Whenever disabled, unavailable, timed out, or
    /// returning malformed output, Meridian cleanly falls back to heuristic compaction while
    /// keeping every verbatim CAS recall pointer attached.
    #[serde(default)]
    pub llm_summary_enabled: bool,
    /// Hard wall-clock timeout in seconds for the Helium summarization step (1..=180, default 25).
    #[serde(default = "default_compaction_llm_timeout_secs")]
    pub llm_timeout_secs: u64,
    /// Maximum characters of compacted span transcript supplied to Helium (1024..=200000, default 48000).
    #[serde(default = "default_compaction_max_input_chars")]
    pub max_input_chars: usize,
}

impl Default for CompactionConfig {
    fn default() -> Self {
        Self {
            llm_summary_enabled: false,
            llm_timeout_secs: default_compaction_llm_timeout_secs(),
            max_input_chars: default_compaction_max_input_chars(),
        }
    }
}

impl CompactionConfig {
    pub fn validate(&self) -> Result<(), ConfigError> {
        if self.llm_timeout_secs == 0 || self.llm_timeout_secs > 180 {
            return Err(ConfigError::Invalid(format!(
                "compaction.llm_timeout_secs '{}' must be in 1..=180",
                self.llm_timeout_secs
            )));
        }
        if self.max_input_chars < 1_024 || self.max_input_chars > 200_000 {
            return Err(ConfigError::Invalid(format!(
                "compaction.max_input_chars '{}' must be in 1024..=200000",
                self.max_input_chars
            )));
        }
        Ok(())
    }
}

fn default_compaction_llm_timeout_secs() -> u64 {
    DEFAULT_COMPACTION_LLM_TIMEOUT_SECS
}

fn default_compaction_max_input_chars() -> usize {
    DEFAULT_COMPACTION_MAX_INPUT_CHARS
}

fn default_auto_title_timeout_secs() -> u64 {
    DEFAULT_AUTO_TITLE_TIMEOUT_SECS
}

fn default_decision_options_timeout_secs() -> u64 {
    DEFAULT_DECISION_OPTIONS_TIMEOUT_SECS
}

/// Proactive Cadences, Sentinels & Timing Wheel configuration (docs/DESIGN.md §11).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProactiveConfig {
    /// Default IANA timezone for schedules & quiet hours (`jiff`).
    #[serde(default = "default_proactive_timezone")]
    pub timezone: String,
    #[serde(default)]
    pub wake_budget: WakeBudgetConfig,
    /// Seed built-in Cadences & Sentinels (disabled by default for user review).
    #[serde(default = "default_true")]
    pub seed_defaults: bool,
    /// Optional `agy` model override for scheduled proactive runs (Atlas cadences & sentinel
    /// Stage-2 triage), optional compaction summarization, and async thread auto-titling,
    /// independent of interactive chat's `[harness] agy_model`.
    /// When unset, proactive runs inherit `[harness] agy_model`.
    #[serde(default)]
    pub agy_model: Option<String>,
    /// Optional `agy` effort override for proactive runs (`none|low|medium|high|xhigh|max`).
    /// When unset, proactive runs inherit `[harness] agy_effort`.
    #[serde(default)]
    pub agy_effort: Option<String>,
    /// Enable non-blocking async Helium thread auto-titling after the first user turn on
    /// untitled / default-titled threads (default: `true`). Silently falls back to the
    /// 60-char snippet on error/timeout and never overwrites manually renamed titles.
    #[serde(default = "default_true")]
    pub auto_title_enabled: bool,
    /// Hard timeout in seconds for async Helium thread auto-titling (1..=120, default 15).
    #[serde(default = "default_auto_title_timeout_secs")]
    pub auto_title_timeout_secs: u64,
    /// Enable non-blocking async Helium option derivation for prose-only Inbox decision cards
    /// (default: `true`). Never blocks Inbox load and falls back cleanly to free-text reply.
    #[serde(default = "default_true")]
    pub decision_options_enabled: bool,
    /// Hard timeout in seconds for async Helium decision-option derivation (1..=60, default 12).
    #[serde(default = "default_decision_options_timeout_secs")]
    pub decision_options_timeout_secs: u64,
}

impl Default for ProactiveConfig {
    fn default() -> Self {
        Self {
            timezone: default_proactive_timezone(),
            wake_budget: WakeBudgetConfig::default(),
            seed_defaults: true,
            agy_model: None,
            agy_effort: None,
            auto_title_enabled: true,
            auto_title_timeout_secs: default_auto_title_timeout_secs(),
            decision_options_enabled: true,
            decision_options_timeout_secs: default_decision_options_timeout_secs(),
        }
    }
}

impl ProactiveConfig {
    pub fn validate(&self) -> Result<(), ConfigError> {
        if let Some(ref raw_model) = self.agy_model {
            let trimmed = raw_model.trim();
            if trimmed.is_empty() || trimmed.chars().any(|c| c.is_control() || c.is_whitespace()) {
                return Err(ConfigError::Invalid(format!(
                    "proactive.agy_model '{raw_model}' must be a non-empty model identifier without whitespace or control characters"
                )));
            }
        }
        if let Some(ref raw_effort) = self.agy_effort {
            let norm = raw_effort.trim().to_ascii_lowercase();
            if !VALID_AGY_EFFORTS.contains(&norm.as_str()) {
                return Err(ConfigError::Invalid(format!(
                    "proactive.agy_effort '{raw_effort}' is invalid (expected one of: {})",
                    VALID_AGY_EFFORTS.join(", ")
                )));
            }
        }
        if self.auto_title_timeout_secs == 0 || self.auto_title_timeout_secs > 120 {
            return Err(ConfigError::Invalid(format!(
                "proactive.auto_title_timeout_secs '{}' must be in 1..=120",
                self.auto_title_timeout_secs
            )));
        }
        if self.decision_options_timeout_secs == 0 || self.decision_options_timeout_secs > 60 {
            return Err(ConfigError::Invalid(format!(
                "proactive.decision_options_timeout_secs '{}' must be in 1..=60",
                self.decision_options_timeout_secs
            )));
        }
        Ok(())
    }

    /// Resolves the effective `agy` model/effort for scheduled proactive runs, applying
    /// `[proactive]` overrides and falling back field-by-field to `[harness]`.
    pub fn resolve_agy_model(&self, fallback_harness: &HarnessConfig) -> ResolvedAgyModelConfig {
        let override_model = normalize_opt_model(self.agy_model.as_deref());
        let override_effort = normalize_opt_effort(self.agy_effort.as_deref());
        let override_active = override_model.is_some() || override_effort.is_some();
        ResolvedAgyModelConfig {
            agy_model: override_model
                .or_else(|| normalize_opt_model(fallback_harness.agy_model.as_deref())),
            agy_effort: override_effort
                .or_else(|| normalize_opt_effort(fallback_harness.agy_effort.as_deref())),
            override_active,
        }
    }
}

fn normalize_opt_model(raw: Option<&str>) -> Option<String> {
    raw.map(str::trim)
        .filter(|s| !s.is_empty())
        .map(String::from)
}

fn normalize_opt_effort(raw: Option<&str>) -> Option<String> {
    raw.map(|s| s.trim().to_ascii_lowercase())
        .filter(|s| !s.is_empty())
}

/// Default background evaluation interval for Decision Inbox auto-expiry (2 minutes).
pub const DEFAULT_INBOX_EXPIRY_EVAL_INTERVAL_SECS: u64 = 120;
/// Default read-only source-state cache TTL (5 minutes).
pub const DEFAULT_INBOX_EXPIRY_SOURCE_CACHE_TTL_SECS: u64 = 300;
/// Default short freshness bound for rechecking conditions on `POST /notifications/{id}/answer`.
pub const DEFAULT_INBOX_EXPIRY_ANSWER_RECHECK_MAX_AGE_SECS: u64 = 15;
/// Default wall-clock timeout per source lookup (seconds).
pub const DEFAULT_INBOX_EXPIRY_LOOKUP_TIMEOUT_SECS: u64 = 6;
/// Default minimum per-item interval between fallback Helium model checks (4 hours).
pub const DEFAULT_INBOX_EXPIRY_MODEL_CHECK_MIN_INTERVAL_SECS: u64 = 14_400;
/// Default global cap on fallback Helium model checks per hour across all items.
pub const DEFAULT_INBOX_EXPIRY_MODEL_CHECKS_PER_HOUR: u32 = 6;
/// Default wall-clock timeout for a fallback Helium model check (seconds).
pub const DEFAULT_INBOX_EXPIRY_MODEL_CHECK_TIMEOUT_SECS: u64 = 15;
/// Default cooldown duration for `undo_suppression_mode = "cooldown"` (24 hours).
pub const DEFAULT_INBOX_EXPIRY_UNDO_COOLDOWN_SECS: u64 = 86_400;

/// How an undone auto-clear suppresses future auto-clearing of the same Inbox item.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum InboxExpiryUndoSuppressionMode {
    /// Suppress auto-clear until the item's evaluated condition state changes meaningfully
    /// (for example a new head SHA, a different state transition, or changed card content).
    #[default]
    UntilConditionChange,
    /// Suppress auto-clear for `undo_cooldown_secs` after the undo.
    Cooldown,
}

impl InboxExpiryUndoSuppressionMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::UntilConditionChange => "until_condition_change",
            Self::Cooldown => "cooldown",
        }
    }
}

/// Decision Inbox generic auto-expiry configuration (`[inbox_expiry]`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InboxExpiryConfig {
    /// Enable automatic validity condition evaluation and auto-clearing (default: `true`).
    #[serde(default = "default_true")]
    pub enabled: bool,
    /// Background evaluation loop interval in seconds (10..=86400, default: `120`).
    #[serde(default = "default_inbox_expiry_eval_interval_secs")]
    pub eval_interval_secs: u64,
    /// Default cache TTL in seconds for read-only source-state lookups (5..=86400, default: `300`).
    #[serde(default = "default_inbox_expiry_source_cache_ttl_secs")]
    pub source_cache_ttl_secs: u64,
    /// Optional per-source cache TTL overrides in seconds (e.g. `github_pr = 300`,
    /// `linear_issue = 300`, `quartermaster_task = 60`).
    #[serde(default)]
    pub source_ttl_secs: BTreeMap<String, u64>,
    /// Short freshness bound in seconds when rechecking conditions on `POST /notifications/{id}/answer`
    /// (0..=300, default: `15`).
    #[serde(default = "default_inbox_expiry_answer_recheck_max_age_secs")]
    pub answer_recheck_max_age_secs: u64,
    /// Hard wall-clock timeout in seconds for each read-only source lookup (1..=60, default: `6`).
    #[serde(default = "default_inbox_expiry_lookup_timeout_secs")]
    pub lookup_timeout_secs: u64,
    /// Enable fallback Helium model checks ONLY for items with no source-state and no deadline
    /// conditions (default: `true`).
    #[serde(default = "default_true")]
    pub model_check_enabled: bool,
    /// Minimum seconds between fallback model checks on the same Inbox item (60..=604800, default: `14400` = 4h).
    #[serde(default = "default_inbox_expiry_model_check_min_interval_secs")]
    pub model_check_min_interval_secs: u64,
    /// Global maximum fallback model checks per rolling hour across all Inbox items (0..=120, default: `6`).
    #[serde(default = "default_inbox_expiry_model_checks_per_hour")]
    pub model_checks_per_hour: u32,
    /// Hard wall-clock timeout in seconds for each fallback model check (1..=60, default: `15`).
    #[serde(default = "default_inbox_expiry_model_check_timeout_secs")]
    pub model_check_timeout_secs: u64,
    /// Suppression behavior after the operator clicks Undo on an auto-cleared item:
    /// `"until_condition_change"` (default) or `"cooldown"`.
    #[serde(default)]
    pub undo_suppression_mode: InboxExpiryUndoSuppressionMode,
    /// Cooldown duration in seconds when `undo_suppression_mode = "cooldown"` (60..=2592000, default: `86400` = 24h).
    #[serde(default = "default_inbox_expiry_undo_cooldown_secs")]
    pub undo_cooldown_secs: u64,
    /// Optional `agy` model override for fallback model checks (defaults to `[proactive] agy_model`
    /// or `"gemini-helium-medium"`).
    #[serde(default)]
    pub agy_model: Option<String>,
    /// Optional `agy` effort override for fallback model checks (`none|low|medium|high|xhigh|max`;
    /// defaults to `[proactive] agy_effort` or `"medium"`).
    #[serde(default)]
    pub agy_effort: Option<String>,
}

impl Default for InboxExpiryConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            eval_interval_secs: default_inbox_expiry_eval_interval_secs(),
            source_cache_ttl_secs: default_inbox_expiry_source_cache_ttl_secs(),
            source_ttl_secs: BTreeMap::new(),
            answer_recheck_max_age_secs: default_inbox_expiry_answer_recheck_max_age_secs(),
            lookup_timeout_secs: default_inbox_expiry_lookup_timeout_secs(),
            model_check_enabled: true,
            model_check_min_interval_secs: default_inbox_expiry_model_check_min_interval_secs(),
            model_checks_per_hour: default_inbox_expiry_model_checks_per_hour(),
            model_check_timeout_secs: default_inbox_expiry_model_check_timeout_secs(),
            undo_suppression_mode: InboxExpiryUndoSuppressionMode::UntilConditionChange,
            undo_cooldown_secs: default_inbox_expiry_undo_cooldown_secs(),
            agy_model: None,
            agy_effort: None,
        }
    }
}

impl InboxExpiryConfig {
    pub fn ttl_for_source_ms(&self, source_kind: &str) -> i64 {
        let secs = self
            .source_ttl_secs
            .get(source_kind)
            .copied()
            .unwrap_or(self.source_cache_ttl_secs);
        (secs as i64).saturating_mul(1_000)
    }

    pub fn resolve_agy_model(
        &self,
        proactive: &ProactiveConfig,
        harness: &HarnessConfig,
    ) -> ResolvedAgyModelConfig {
        let override_model = normalize_opt_model(self.agy_model.as_deref());
        let override_effort = normalize_opt_effort(self.agy_effort.as_deref());
        if override_model.is_some() || override_effort.is_some() {
            let pro_model = normalize_opt_model(proactive.agy_model.as_deref());
            let agy_model = override_model.or(pro_model);
            let agy_effort = override_effort;
            return ResolvedAgyModelConfig {
                agy_model,
                agy_effort,
                override_active: true,
            };
        }
        let pro_model = normalize_opt_model(proactive.agy_model.as_deref());
        let pro_effort = normalize_opt_effort(proactive.agy_effort.as_deref());
        if pro_model.is_some() || pro_effort.is_some() {
            let resolved = proactive.resolve_agy_model(harness);
            return ResolvedAgyModelConfig {
                agy_model: resolved.agy_model,
                agy_effort: resolved.agy_effort,
                override_active: false,
            };
        }
        ResolvedAgyModelConfig {
            agy_model: Some("gemini-helium-medium".to_string()),
            agy_effort: Some("medium".to_string()),
            override_active: false,
        }
    }

    pub fn validate(&self) -> Result<(), ConfigError> {
        if self.eval_interval_secs < 10 || self.eval_interval_secs > 86_400 {
            return Err(ConfigError::Invalid(format!(
                "inbox_expiry.eval_interval_secs '{}' must be in 10..=86400",
                self.eval_interval_secs
            )));
        }
        if self.source_cache_ttl_secs < 5 || self.source_cache_ttl_secs > 86_400 {
            return Err(ConfigError::Invalid(format!(
                "inbox_expiry.source_cache_ttl_secs '{}' must be in 5..=86400",
                self.source_cache_ttl_secs
            )));
        }
        for (source, &ttl) in &self.source_ttl_secs {
            if is_forbidden_server(source) {
                return Err(ConfigError::SecurityPolicyViolation {
                    server: source.clone(),
                    rule: "admitter_hard_excluded_inbox_expiry_source_ttl".to_string(),
                });
            }
            if source.trim().is_empty()
                || !source
                    .chars()
                    .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_' || c == '-')
            {
                return Err(ConfigError::Invalid(format!(
                    "inbox_expiry.source_ttl_secs key '{source}' must contain only [a-z0-9_-]"
                )));
            }
            if !(5..=86_400).contains(&ttl) {
                return Err(ConfigError::Invalid(format!(
                    "inbox_expiry.source_ttl_secs.{source} '{ttl}' must be in 5..=86400"
                )));
            }
        }
        if self.answer_recheck_max_age_secs > 300 {
            return Err(ConfigError::Invalid(format!(
                "inbox_expiry.answer_recheck_max_age_secs '{}' must be in 0..=300",
                self.answer_recheck_max_age_secs
            )));
        }
        if self.lookup_timeout_secs == 0 || self.lookup_timeout_secs > 60 {
            return Err(ConfigError::Invalid(format!(
                "inbox_expiry.lookup_timeout_secs '{}' must be in 1..=60",
                self.lookup_timeout_secs
            )));
        }
        if self.model_check_min_interval_secs < 60 || self.model_check_min_interval_secs > 604_800 {
            return Err(ConfigError::Invalid(format!(
                "inbox_expiry.model_check_min_interval_secs '{}' must be in 60..=604800",
                self.model_check_min_interval_secs
            )));
        }
        if self.model_checks_per_hour > 120 {
            return Err(ConfigError::Invalid(format!(
                "inbox_expiry.model_checks_per_hour '{}' must be in 0..=120",
                self.model_checks_per_hour
            )));
        }
        if self.model_check_timeout_secs == 0 || self.model_check_timeout_secs > 60 {
            return Err(ConfigError::Invalid(format!(
                "inbox_expiry.model_check_timeout_secs '{}' must be in 1..=60",
                self.model_check_timeout_secs
            )));
        }
        if self.undo_cooldown_secs < 60 || self.undo_cooldown_secs > 2_592_000 {
            return Err(ConfigError::Invalid(format!(
                "inbox_expiry.undo_cooldown_secs '{}' must be in 60..=2592000",
                self.undo_cooldown_secs
            )));
        }
        if let Some(ref raw_model) = self.agy_model {
            let trimmed = raw_model.trim();
            if trimmed.is_empty() || trimmed.chars().any(|c| c.is_control() || c.is_whitespace()) {
                return Err(ConfigError::Invalid(format!(
                    "inbox_expiry.agy_model '{raw_model}' must be a non-empty model identifier without whitespace or control characters"
                )));
            }
        }
        if let Some(ref raw_effort) = self.agy_effort {
            let norm = raw_effort.trim().to_ascii_lowercase();
            if !VALID_AGY_EFFORTS.contains(&norm.as_str()) {
                return Err(ConfigError::Invalid(format!(
                    "inbox_expiry.agy_effort '{raw_effort}' is invalid (expected one of: {})",
                    VALID_AGY_EFFORTS.join(", ")
                )));
            }
        }
        Ok(())
    }
}

fn default_inbox_expiry_eval_interval_secs() -> u64 {
    DEFAULT_INBOX_EXPIRY_EVAL_INTERVAL_SECS
}
fn default_inbox_expiry_source_cache_ttl_secs() -> u64 {
    DEFAULT_INBOX_EXPIRY_SOURCE_CACHE_TTL_SECS
}
fn default_inbox_expiry_answer_recheck_max_age_secs() -> u64 {
    DEFAULT_INBOX_EXPIRY_ANSWER_RECHECK_MAX_AGE_SECS
}
fn default_inbox_expiry_lookup_timeout_secs() -> u64 {
    DEFAULT_INBOX_EXPIRY_LOOKUP_TIMEOUT_SECS
}
fn default_inbox_expiry_model_check_min_interval_secs() -> u64 {
    DEFAULT_INBOX_EXPIRY_MODEL_CHECK_MIN_INTERVAL_SECS
}
fn default_inbox_expiry_model_checks_per_hour() -> u32 {
    DEFAULT_INBOX_EXPIRY_MODEL_CHECKS_PER_HOUR
}
fn default_inbox_expiry_model_check_timeout_secs() -> u64 {
    DEFAULT_INBOX_EXPIRY_MODEL_CHECK_TIMEOUT_SECS
}
fn default_inbox_expiry_undo_cooldown_secs() -> u64 {
    DEFAULT_INBOX_EXPIRY_UNDO_COOLDOWN_SECS
}

/// Progressive local Markdown skill registry configuration (docs/DESIGN.md §8.3).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SkillsConfig {
    #[serde(default = "default_skills_dir")]
    pub skills_dir: PathBuf,
}

impl Default for SkillsConfig {
    fn default() -> Self {
        Self {
            skills_dir: default_skills_dir(),
        }
    }
}

/// Optional `[quartermaster.watch]` alias/override block applied onto `[watches]`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct QuartermasterWatchOverride {
    #[serde(default)]
    pub enabled: Option<bool>,
    #[serde(default)]
    pub poll_interval_secs: Option<u64>,
    #[serde(default)]
    pub max_duration_hours: Option<u64>,
    #[serde(default)]
    pub include_catchup: Option<bool>,
}

/// Controlled Quartermaster CLI bridge configuration (strict 4-action allowlist, no shell execution).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QuartermasterConfig {
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default = "default_quartermaster_bin")]
    pub bin: String,
    #[serde(default = "default_quartermaster_timeout_secs")]
    pub timeout_secs: u64,
    #[serde(default = "default_true")]
    pub require_approval_for_dispatch: bool,
    /// Optional `[quartermaster.watch]` alias/override merged onto `[watches]`.
    #[serde(default)]
    pub watch: Option<QuartermasterWatchOverride>,
}

impl Default for QuartermasterConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            bin: default_quartermaster_bin(),
            timeout_secs: default_quartermaster_timeout_secs(),
            require_approval_for_dispatch: true,
            watch: None,
        }
    }
}

impl QuartermasterConfig {
    pub fn validate(&self) -> Result<(), ConfigError> {
        if self.enabled {
            validate_safe_binary_name("quartermaster.bin", &self.bin)?;
            if self.timeout_secs == 0 || self.timeout_secs > 600 {
                return Err(ConfigError::Invalid(format!(
                    "quartermaster.timeout_secs '{}' must be in 1..=600",
                    self.timeout_secs
                )));
            }
        }
        if let Some(ref ov) = self.watch {
            if let Some(secs) = ov.poll_interval_secs
                && (secs == 0 || secs > 86_400)
            {
                return Err(ConfigError::Invalid(format!(
                    "quartermaster.watch.poll_interval_secs '{secs}' must be in 1..=86400"
                )));
            }
            if let Some(hrs) = ov.max_duration_hours
                && (hrs == 0 || hrs > 720)
            {
                return Err(ConfigError::Invalid(format!(
                    "quartermaster.watch.max_duration_hours '{hrs}' must be in 1..=720"
                )));
            }
        }
        Ok(())
    }
}

fn validate_safe_binary_name(field: &str, raw: &str) -> Result<(), ConfigError> {
    let trimmed = raw.trim();
    if trimmed.is_empty()
        || trimmed.chars().any(|c| c.is_control())
        || trimmed.contains(';')
        || trimmed.contains('|')
        || trimmed.contains('&')
        || trimmed.contains('$')
        || trimmed.contains('`')
    {
        return Err(ConfigError::Invalid(format!("{field} '{raw}' is invalid")));
    }
    Ok(())
}

/// Supported built-in read-only web search backends.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum WebSearchBackend {
    #[default]
    Duckduckgo,
    Brave,
    Tavily,
    Searxng,
}

impl WebSearchBackend {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Duckduckgo => "duckduckgo",
            Self::Brave => "brave",
            Self::Tavily => "tavily",
            Self::Searxng => "searxng",
        }
    }
}

impl fmt::Display for WebSearchBackend {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for WebSearchBackend {
    type Err = ConfigError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "duckduckgo" | "ddg" => Ok(Self::Duckduckgo),
            "brave" => Ok(Self::Brave),
            "tavily" => Ok(Self::Tavily),
            "searxng" => Ok(Self::Searxng),
            other => Err(ConfigError::Invalid(format!(
                "unknown web.search_backend '{other}': expected one of \"duckduckgo\", \"brave\", \"tavily\", \"searxng\""
            ))),
        }
    }
}

impl<'de> Deserialize<'de> for WebSearchBackend {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let raw = String::deserialize(deserializer)?;
        raw.parse::<Self>().map_err(serde::de::Error::custom)
    }
}

/// Built-in SSRF-safe read-only web search & fetch configuration (`[web]`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WebConfig {
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default = "default_web_timeout_secs")]
    pub timeout_secs: u64,
    #[serde(default = "default_web_max_fetch_bytes")]
    pub max_fetch_bytes: usize,
    #[serde(default = "default_web_max_output_chars")]
    pub max_output_chars: usize,
    #[serde(default = "default_web_max_redirects")]
    pub max_redirects: u8,
    #[serde(default)]
    pub search_backend: WebSearchBackend,
    /// Required when `search_backend = "searxng"`. Must be an http:// or https:// base URL.
    #[serde(default)]
    pub searxng_url: Option<String>,
    /// Default number of web search results returned when caller omits `limit`.
    #[serde(default = "default_web_search_limit")]
    pub limit: usize,
    /// Hard upper bound on web search results per query.
    #[serde(default = "default_web_max_search_limit")]
    pub max_limit: usize,
    /// Descriptive HTTP User-Agent sent for web search & fetch requests.
    #[serde(default = "default_web_user_agent")]
    pub user_agent: String,
}

impl Default for WebConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            timeout_secs: default_web_timeout_secs(),
            max_fetch_bytes: default_web_max_fetch_bytes(),
            max_output_chars: default_web_max_output_chars(),
            max_redirects: default_web_max_redirects(),
            search_backend: WebSearchBackend::default(),
            searxng_url: None,
            limit: default_web_search_limit(),
            max_limit: default_web_max_search_limit(),
            user_agent: default_web_user_agent(),
        }
    }
}

impl WebConfig {
    pub fn validate(&self) -> Result<(), ConfigError> {
        if self.timeout_secs == 0 || self.timeout_secs > 120 {
            return Err(ConfigError::Invalid(format!(
                "web.timeout_secs '{}' must be in 1..=120",
                self.timeout_secs
            )));
        }
        if self.max_fetch_bytes < 1024 || self.max_fetch_bytes > 20 * 1024 * 1024 {
            return Err(ConfigError::Invalid(format!(
                "web.max_fetch_bytes '{}' must be in 1024..=20971520",
                self.max_fetch_bytes
            )));
        }
        if self.max_output_chars < 256 || self.max_output_chars > 500_000 {
            return Err(ConfigError::Invalid(format!(
                "web.max_output_chars '{}' must be in 256..=500000",
                self.max_output_chars
            )));
        }
        if self.max_redirects > 10 {
            return Err(ConfigError::Invalid(format!(
                "web.max_redirects '{}' must be in 0..=10",
                self.max_redirects
            )));
        }
        if self.max_limit == 0 || self.max_limit > 50 {
            return Err(ConfigError::Invalid(format!(
                "web.max_limit '{}' must be in 1..=50",
                self.max_limit
            )));
        }
        if self.limit == 0 || self.limit > self.max_limit {
            return Err(ConfigError::Invalid(format!(
                "web.limit '{}' must be in 1..={}",
                self.limit, self.max_limit
            )));
        }
        let ua = self.user_agent.trim();
        if ua.is_empty() || ua.chars().any(|c| c.is_control()) {
            return Err(ConfigError::Invalid(
                "web.user_agent must be non-empty and contain no control characters".to_string(),
            ));
        }
        if let Some(ref raw_url) = self.searxng_url {
            let trimmed = raw_url.trim();
            if !(trimmed.starts_with("http://") || trimmed.starts_with("https://"))
                || trimmed.chars().any(|c| c.is_control() || c.is_whitespace())
            {
                return Err(ConfigError::Invalid(format!(
                    "web.searxng_url '{}' must be a valid http:// or https:// URL",
                    raw_url
                )));
            }
        }
        if self.enabled
            && self.search_backend == WebSearchBackend::Searxng
            && self
                .searxng_url
                .as_deref()
                .map(str::trim)
                .unwrap_or_default()
                .is_empty()
        {
            return Err(ConfigError::Invalid(
                "web.searxng_url is required when web.search_backend = \"searxng\"".to_string(),
            ));
        }
        Ok(())
    }
}

/// Generic pluggable Watch / Task Watcher subsystem configuration (`[watches]`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WatchesConfig {
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default = "default_watch_poll_interval_secs")]
    pub poll_interval_secs: u64,
    #[serde(default = "default_watch_max_duration_hours")]
    pub max_duration_hours: u64,
    /// When true and `quartermaster` is enabled, periodically scan `quartermaster-rs catchup --json`
    /// for newly surfaced needs-you / blocked tasks.
    #[serde(default = "default_true")]
    pub include_catchup: bool,
    #[serde(default = "default_true")]
    pub quartermaster: bool,
    #[serde(default = "default_true")]
    pub systemd_unit: bool,
    #[serde(default = "default_true")]
    pub meridian_run: bool,
    #[serde(default = "default_true")]
    pub github_pr: bool,
    #[serde(default = "default_watch_max_concurrent_polls")]
    pub max_concurrent_polls: usize,
    #[serde(default = "default_watch_error_notify_threshold")]
    pub error_notify_threshold: u32,
    #[serde(default = "default_systemctl_bin")]
    pub systemctl_bin: String,
    #[serde(default = "default_gh_bin")]
    pub gh_bin: String,
}

impl Default for WatchesConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            poll_interval_secs: default_watch_poll_interval_secs(),
            max_duration_hours: default_watch_max_duration_hours(),
            include_catchup: true,
            quartermaster: true,
            systemd_unit: true,
            meridian_run: true,
            github_pr: true,
            max_concurrent_polls: default_watch_max_concurrent_polls(),
            error_notify_threshold: default_watch_error_notify_threshold(),
            systemctl_bin: default_systemctl_bin(),
            gh_bin: default_gh_bin(),
        }
    }
}

impl WatchesConfig {
    pub fn is_kind_enabled(&self, kind: crate::WatchKind) -> bool {
        if !self.enabled {
            return false;
        }
        match kind {
            crate::WatchKind::Quartermaster => self.quartermaster,
            crate::WatchKind::SystemdUnit => self.systemd_unit,
            crate::WatchKind::MeridianRun => self.meridian_run,
            crate::WatchKind::GithubPr => self.github_pr,
        }
    }

    pub fn validate(&self) -> Result<(), ConfigError> {
        if self.poll_interval_secs == 0 || self.poll_interval_secs > 86_400 {
            return Err(ConfigError::Invalid(format!(
                "watches.poll_interval_secs '{}' must be in 1..=86400",
                self.poll_interval_secs
            )));
        }
        if self.max_duration_hours == 0 || self.max_duration_hours > 720 {
            return Err(ConfigError::Invalid(format!(
                "watches.max_duration_hours '{}' must be in 1..=720",
                self.max_duration_hours
            )));
        }
        if self.max_concurrent_polls == 0 || self.max_concurrent_polls > 32 {
            return Err(ConfigError::Invalid(format!(
                "watches.max_concurrent_polls '{}' must be in 1..=32",
                self.max_concurrent_polls
            )));
        }
        if self.error_notify_threshold == 0 || self.error_notify_threshold > 100 {
            return Err(ConfigError::Invalid(format!(
                "watches.error_notify_threshold '{}' must be in 1..=100",
                self.error_notify_threshold
            )));
        }
        if self.enabled && self.systemd_unit {
            validate_safe_binary_name("watches.systemctl_bin", &self.systemctl_bin)?;
        }
        if self.enabled && self.github_pr {
            validate_safe_binary_name("watches.gh_bin", &self.gh_bin)?;
        }
        Ok(())
    }
}

fn default_web_timeout_secs() -> u64 {
    10
}

fn default_web_max_fetch_bytes() -> usize {
    2 * 1024 * 1024
}

fn default_web_max_output_chars() -> usize {
    50_000
}

fn default_web_max_redirects() -> u8 {
    5
}

fn default_web_search_limit() -> usize {
    8
}

fn default_web_max_search_limit() -> usize {
    20
}

fn default_web_user_agent() -> String {
    "Meridian/0.1 (local personal assistant)".to_string()
}

fn default_watch_poll_interval_secs() -> u64 {
    60
}

fn default_watch_max_duration_hours() -> u64 {
    24
}

fn default_watch_max_concurrent_polls() -> usize {
    4
}

fn default_watch_error_notify_threshold() -> u32 {
    3
}

fn default_systemctl_bin() -> String {
    "systemctl".to_string()
}

fn default_gh_bin() -> String {
    "gh".to_string()
}

fn default_quartermaster_bin() -> String {
    "quartermaster-rs".to_string()
}

fn default_quartermaster_timeout_secs() -> u64 {
    30
}

fn default_memory_token_budget() -> u64 {
    3_000
}

fn default_proactive_timezone() -> String {
    "America/Toronto".to_string()
}

fn default_skills_dir() -> PathBuf {
    if let Ok(xdg) = std::env::var("XDG_CONFIG_HOME") {
        PathBuf::from(xdg).join("meridian/skills")
    } else if let Ok(home) = std::env::var("HOME") {
        PathBuf::from(home).join(".config/meridian/skills")
    } else {
        PathBuf::from("./skills")
    }
}

/// Engine selection mode for `[media.stt]` and `[media.tts]`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum MediaEngineMode {
    #[default]
    Auto,
    Command,
    Http,
    Disabled,
}

impl MediaEngineMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Auto => "auto",
            Self::Command => "command",
            Self::Http => "http",
            Self::Disabled => "disabled",
        }
    }
}

impl fmt::Display for MediaEngineMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for MediaEngineMode {
    type Err = ConfigError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "auto" => Ok(Self::Auto),
            "command" => Ok(Self::Command),
            "http" => Ok(Self::Http),
            "disabled" => Ok(Self::Disabled),
            other => Err(ConfigError::Invalid(format!(
                "unknown media engine '{other}': expected one of \"auto\", \"command\", \"http\", \"disabled\""
            ))),
        }
    }
}

impl<'de> Deserialize<'de> for MediaEngineMode {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let raw = String::deserialize(deserializer)?;
        raw.parse::<Self>().map_err(serde::de::Error::custom)
    }
}

/// Media attachment, photo, inbound voice STT, and outbound TTS configuration (`[media]`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MediaConfig {
    #[serde(default = "default_true")]
    pub enabled: bool,
    /// Maximum upload size for images in bytes (default: 15 MiB).
    #[serde(default = "default_media_max_image_bytes")]
    pub max_image_bytes: usize,
    /// Maximum upload size for audio in bytes (default: 25 MiB).
    #[serde(default = "default_media_max_audio_bytes")]
    pub max_audio_bytes: usize,
    /// Binary path or name for `ffmpeg` (used for WAV/MP3/M4A transcoding when available).
    #[serde(default = "default_ffmpeg_bin")]
    pub ffmpeg_bin: String,
    /// Binary path or name for `ffprobe` (used for probing audio duration when available).
    #[serde(default = "default_ffprobe_bin")]
    pub ffprobe_bin: String,
    #[serde(default)]
    pub stt: SttConfig,
    #[serde(default)]
    pub tts: TtsConfig,
}

impl Default for MediaConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            max_image_bytes: default_media_max_image_bytes(),
            max_audio_bytes: default_media_max_audio_bytes(),
            ffmpeg_bin: default_ffmpeg_bin(),
            ffprobe_bin: default_ffprobe_bin(),
            stt: SttConfig::default(),
            tts: TtsConfig::default(),
        }
    }
}

impl MediaConfig {
    pub fn validate(&self) -> Result<(), ConfigError> {
        if self.max_image_bytes < 1024 || self.max_image_bytes > 100 * 1024 * 1024 {
            return Err(ConfigError::Invalid(format!(
                "media.max_image_bytes '{}' must be in 1024..=104857600",
                self.max_image_bytes
            )));
        }
        if self.max_audio_bytes < 1024 || self.max_audio_bytes > 200 * 1024 * 1024 {
            return Err(ConfigError::Invalid(format!(
                "media.max_audio_bytes '{}' must be in 1024..=209715200",
                self.max_audio_bytes
            )));
        }
        validate_safe_binary_name("media.ffmpeg_bin", &self.ffmpeg_bin)?;
        validate_safe_binary_name("media.ffprobe_bin", &self.ffprobe_bin)?;
        self.stt.validate()?;
        self.tts.validate()?;
        Ok(())
    }
}

/// Speech-to-text configuration (`[media.stt]`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SttConfig {
    /// `"auto"` | `"command"` | `"http"` | `"disabled"`
    #[serde(default)]
    pub engine: MediaEngineMode,
    /// Argv template executed WITHOUT a shell when `engine = "command"` (or in `"auto"` when non-empty).
    /// Supports `{input}`, `{output_dir}`, and `{language}` placeholders.
    #[serde(default)]
    pub command: Vec<String>,
    /// Binary path/name probed first in `auto` mode (`whisper-cli`).
    #[serde(default = "default_whisper_cli_bin")]
    pub whisper_cli_bin: String,
    /// Optional ggml model file path passed via `-m` to `whisper-cli`.
    #[serde(default)]
    pub whisper_model_path: Option<PathBuf>,
    /// Binary path/name probed second in `auto` mode (`whisper`).
    #[serde(default = "default_whisper_bin")]
    pub whisper_bin: String,
    /// Binary path/name probed third in `auto` mode (`faster-whisper`).
    #[serde(default = "default_faster_whisper_bin")]
    pub faster_whisper_bin: String,
    /// Optional model identifier for CLI (`whisper`/`faster-whisper`) or OpenAI-compatible HTTP endpoint.
    #[serde(default = "default_stt_http_model")]
    pub model: String,
    /// Per-transcription timeout in seconds.
    #[serde(default = "default_stt_timeout_secs")]
    pub timeout_secs: u64,
    /// Optional BCP-47 / ISO-639-1 language hint (e.g. `"en"`).
    #[serde(default)]
    pub language: Option<String>,
    /// OpenAI-compatible base URL (calls `POST {endpoint}/audio/transcriptions` multipart).
    #[serde(default)]
    pub endpoint: Option<String>,
    /// Optional environment variable name holding the Bearer API key for `http` mode (never logged).
    #[serde(default)]
    pub api_key_env: Option<String>,
}

impl Default for SttConfig {
    fn default() -> Self {
        Self {
            engine: MediaEngineMode::Auto,
            command: Vec::new(),
            whisper_cli_bin: default_whisper_cli_bin(),
            whisper_model_path: None,
            whisper_bin: default_whisper_bin(),
            faster_whisper_bin: default_faster_whisper_bin(),
            model: default_stt_http_model(),
            timeout_secs: default_stt_timeout_secs(),
            language: None,
            endpoint: None,
            api_key_env: None,
        }
    }
}

impl SttConfig {
    pub fn validate(&self) -> Result<(), ConfigError> {
        if self.timeout_secs == 0 || self.timeout_secs > 600 {
            return Err(ConfigError::Invalid(format!(
                "media.stt.timeout_secs '{}' must be in 1..=600",
                self.timeout_secs
            )));
        }
        validate_safe_binary_name("media.stt.whisper_cli_bin", &self.whisper_cli_bin)?;
        validate_safe_binary_name("media.stt.whisper_bin", &self.whisper_bin)?;
        validate_safe_binary_name("media.stt.faster_whisper_bin", &self.faster_whisper_bin)?;
        if let Some(first) = self.command.first() {
            validate_safe_binary_name("media.stt.command[0]", first)?;
            if is_forbidden_server(first) {
                return Err(ConfigError::SecurityPolicyViolation {
                    server: first.clone(),
                    rule: "admitter_hard_excluded_media_stt_command".to_string(),
                });
            }
        }
        for arg in &self.command {
            if arg.chars().any(|c| c.is_control()) {
                return Err(ConfigError::Invalid(
                    "media.stt.command arguments must not contain control characters".to_string(),
                ));
            }
        }
        if self.engine == MediaEngineMode::Command && self.command.is_empty() {
            return Err(ConfigError::Invalid(
                "media.stt.command must be non-empty when media.stt.engine = \"command\""
                    .to_string(),
            ));
        }
        if let Some(ref lang) = self.language {
            let trimmed = lang.trim();
            if trimmed.is_empty()
                || trimmed.len() > 24
                || !trimmed
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
            {
                return Err(ConfigError::Invalid(format!(
                    "media.stt.language '{lang}' must be a valid ASCII language code"
                )));
            }
        }
        validate_optional_http_endpoint("media.stt.endpoint", self.endpoint.as_deref())?;
        if self.engine == MediaEngineMode::Http
            && self
                .endpoint
                .as_deref()
                .map(str::trim)
                .unwrap_or_default()
                .is_empty()
        {
            return Err(ConfigError::Invalid(
                "media.stt.endpoint is required when media.stt.engine = \"http\"".to_string(),
            ));
        }
        validate_optional_env_var_name("media.stt.api_key_env", self.api_key_env.as_deref())?;
        Ok(())
    }
}

/// Text-to-speech configuration (`[media.tts]`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TtsConfig {
    /// `"auto"` | `"command"` | `"http"` | `"disabled"`
    #[serde(default)]
    pub engine: MediaEngineMode,
    /// Argv template executed WITHOUT a shell when `engine = "command"` (or in `"auto"` when non-empty).
    /// Supports `{text_file}`, `{output}`, and `{voice}` placeholders.
    #[serde(default)]
    pub command: Vec<String>,
    /// Binary path/name probed first in `auto` mode (`piper`, requires `piper_model_path`).
    #[serde(default = "default_piper_bin")]
    pub piper_bin: String,
    /// Path to a local Piper `.onnx` voice model (required when using auto-detected `piper`).
    #[serde(default)]
    pub piper_model_path: Option<PathBuf>,
    /// Binary path/name probed second in `auto` mode (`espeak-ng`, with fallback to `espeak`).
    #[serde(default = "default_espeak_bin")]
    pub espeak_bin: String,
    /// Binary path/name probed third in `auto` mode (`kokoro`).
    #[serde(default = "default_kokoro_bin")]
    pub kokoro_bin: String,
    /// Optional voice name (used by HTTP API, espeak-ng, kokoro, or `{voice}` placeholder).
    #[serde(default = "default_tts_voice")]
    pub voice: String,
    /// Preferred output format (`"mp3"` | `"m4a"` | `"wav"`).
    #[serde(default = "default_tts_format")]
    pub format: String,
    /// Per-synthesis timeout in seconds.
    #[serde(default = "default_tts_timeout_secs")]
    pub timeout_secs: u64,
    /// Maximum speakable text length after Markdown stripping.
    #[serde(default = "default_tts_max_text_chars")]
    pub max_text_chars: usize,
    /// OpenAI-compatible base URL (calls `POST {endpoint}/audio/speech`).
    #[serde(default)]
    pub endpoint: Option<String>,
    /// Optional environment variable name holding the Bearer API key for `http` mode (never logged).
    #[serde(default)]
    pub api_key_env: Option<String>,
    /// Model name sent in OpenAI-compatible `POST {endpoint}/audio/speech` requests.
    #[serde(default = "default_tts_http_model")]
    pub model: String,
}

impl Default for TtsConfig {
    fn default() -> Self {
        Self {
            engine: MediaEngineMode::Auto,
            command: Vec::new(),
            piper_bin: default_piper_bin(),
            piper_model_path: None,
            espeak_bin: default_espeak_bin(),
            kokoro_bin: default_kokoro_bin(),
            voice: default_tts_voice(),
            format: default_tts_format(),
            timeout_secs: default_tts_timeout_secs(),
            max_text_chars: default_tts_max_text_chars(),
            endpoint: None,
            api_key_env: None,
            model: default_tts_http_model(),
        }
    }
}

impl TtsConfig {
    pub fn validate(&self) -> Result<(), ConfigError> {
        if self.timeout_secs == 0 || self.timeout_secs > 600 {
            return Err(ConfigError::Invalid(format!(
                "media.tts.timeout_secs '{}' must be in 1..=600",
                self.timeout_secs
            )));
        }
        if self.max_text_chars < 100 || self.max_text_chars > 32_000 {
            return Err(ConfigError::Invalid(format!(
                "media.tts.max_text_chars '{}' must be in 100..=32000",
                self.max_text_chars
            )));
        }
        let fmt = self.format.trim().to_ascii_lowercase();
        if !matches!(fmt.as_str(), "mp3" | "m4a" | "wav") {
            return Err(ConfigError::Invalid(format!(
                "media.tts.format '{}' must be one of \"mp3\", \"m4a\", \"wav\"",
                self.format
            )));
        }
        validate_safe_binary_name("media.tts.piper_bin", &self.piper_bin)?;
        validate_safe_binary_name("media.tts.espeak_bin", &self.espeak_bin)?;
        validate_safe_binary_name("media.tts.kokoro_bin", &self.kokoro_bin)?;
        if let Some(first) = self.command.first() {
            validate_safe_binary_name("media.tts.command[0]", first)?;
            if is_forbidden_server(first) {
                return Err(ConfigError::SecurityPolicyViolation {
                    server: first.clone(),
                    rule: "admitter_hard_excluded_media_tts_command".to_string(),
                });
            }
        }
        for arg in &self.command {
            if arg.chars().any(|c| c.is_control()) {
                return Err(ConfigError::Invalid(
                    "media.tts.command arguments must not contain control characters".to_string(),
                ));
            }
        }
        if self.engine == MediaEngineMode::Command && self.command.is_empty() {
            return Err(ConfigError::Invalid(
                "media.tts.command must be non-empty when media.tts.engine = \"command\""
                    .to_string(),
            ));
        }
        validate_optional_http_endpoint("media.tts.endpoint", self.endpoint.as_deref())?;
        if self.engine == MediaEngineMode::Http
            && self
                .endpoint
                .as_deref()
                .map(str::trim)
                .unwrap_or_default()
                .is_empty()
        {
            return Err(ConfigError::Invalid(
                "media.tts.endpoint is required when media.tts.engine = \"http\"".to_string(),
            ));
        }
        validate_optional_env_var_name("media.tts.api_key_env", self.api_key_env.as_deref())?;
        Ok(())
    }
}

fn validate_optional_http_endpoint(field: &str, raw: Option<&str>) -> Result<(), ConfigError> {
    if let Some(val) = raw {
        let trimmed = val.trim();
        if !(trimmed.starts_with("http://") || trimmed.starts_with("https://"))
            || trimmed.chars().any(|c| c.is_control() || c.is_whitespace())
        {
            return Err(ConfigError::Invalid(format!(
                "{field} '{val}' must be a valid http:// or https:// URL"
            )));
        }
    }
    Ok(())
}

fn validate_optional_env_var_name(field: &str, raw: Option<&str>) -> Result<(), ConfigError> {
    if let Some(name) = raw {
        let trimmed = name.trim();
        if trimmed.is_empty()
            || trimmed.chars().next().is_none_or(|c| c.is_ascii_digit())
            || !trimmed
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '_')
        {
            return Err(ConfigError::Invalid(format!(
                "{field} '{name}' must be a valid environment variable name"
            )));
        }
    }
    Ok(())
}

fn default_media_max_image_bytes() -> usize {
    15 * 1024 * 1024
}

fn default_media_max_audio_bytes() -> usize {
    25 * 1024 * 1024
}

fn default_ffmpeg_bin() -> String {
    "ffmpeg".to_string()
}

fn default_ffprobe_bin() -> String {
    "ffprobe".to_string()
}

fn default_whisper_cli_bin() -> String {
    "whisper-cli".to_string()
}

fn default_whisper_bin() -> String {
    "whisper".to_string()
}

fn default_faster_whisper_bin() -> String {
    "faster-whisper".to_string()
}

fn default_stt_http_model() -> String {
    "whisper-1".to_string()
}

fn default_stt_timeout_secs() -> u64 {
    120
}

fn default_piper_bin() -> String {
    "piper".to_string()
}

fn default_espeak_bin() -> String {
    "espeak-ng".to_string()
}

fn default_kokoro_bin() -> String {
    "kokoro".to_string()
}

fn default_tts_voice() -> String {
    "alloy".to_string()
}

fn default_tts_format() -> String {
    "mp3".to_string()
}

fn default_tts_timeout_secs() -> u64 {
    60
}

fn default_tts_max_text_chars() -> usize {
    4_000
}

fn default_tts_http_model() -> String {
    "tts-1".to_string()
}

/// Validates that an agy --model effort suffix (-low, -medium, -high, -xhigh)
/// does not conflict with an explicit --effort value. agy exits with status 1 on mismatch.
pub fn validate_agy_model_effort(
    scope: &str,
    model: Option<&str>,
    effort: Option<&str>,
) -> Result<(), ConfigError> {
    let Some(m) = model.map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(());
    };
    let Some(e) = effort.map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(());
    };
    let lower_m = m.to_ascii_lowercase();
    for suffix in ["low", "medium", "high", "xhigh"] {
        if lower_m.ends_with(&format!("-{suffix}")) && !e.eq_ignore_ascii_case(suffix) {
            return Err(ConfigError::Invalid(format!(
                "{scope}: agy_model '{m}' implies effort '{suffix}', which conflicts with agy_effort '{e}'"
            )));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn config_rejects_admitter_variants_at_boot() {
        for bad in [
            "admitter",
            "Admitter",
            "ADMITTER",
            " admitter ",
            "../admitter",
            "%61dmitter",
            "admitter-prod",
        ] {
            let mut cfg = MeridianConfig::default();
            cfg.mcp.allowed_servers.insert(bad.to_string());
            let err = cfg.validate().expect_err("must reject admitter");
            assert!(
                matches!(err, ConfigError::SecurityPolicyViolation { .. }),
                "expected SecurityPolicyViolation for '{bad}', got {err:?}"
            );
        }
    }

    #[test]
    fn default_config_is_valid_and_excludes_admitter() {
        let cfg = MeridianConfig::default();
        assert!(cfg.validate().is_ok());
        assert_eq!(cfg.mcp.allowed_servers.len(), 14);
        assert!(!cfg.mcp.allowed_servers.contains("admitter"));
    }

    #[test]
    fn non_loopback_listen_addr_rejected() {
        let mut cfg = MeridianConfig::default();
        cfg.server.listen_addr = "0.0.0.0:8787".to_string();
        assert!(cfg.validate().is_err());
    }

    #[test]
    fn harness_execution_mode_defaults_to_unsandboxed_with_strict_critic_and_rejects_unknown() {
        let cfg: MeridianConfig = serde_json::from_str("{}").expect("empty config parses");
        assert_eq!(
            cfg.harness.execution_mode,
            HarnessExecutionMode::Unsandboxed
        );
        assert_eq!(
            cfg.harness.resolve_policy(HarnessRole::Chat).execution_mode,
            HarnessExecutionMode::Unsandboxed
        );
        assert_eq!(
            cfg.harness
                .resolve_policy(HarnessRole::Background)
                .execution_mode,
            HarnessExecutionMode::Unsandboxed
        );
        assert_eq!(
            cfg.harness
                .resolve_policy(HarnessRole::Critic)
                .execution_mode,
            HarnessExecutionMode::Strict
        );
        assert_eq!(cfg.harness.turn_idle_timeout_secs, 300);
        assert_eq!(cfg.harness.turn_max_duration_secs, 14_400);
        assert_eq!(cfg.harness.background_promote_after_secs, 120);
        assert_eq!(cfg.harness.worker_idle_timeout_secs, 600);
        assert_eq!(cfg.harness.worker_max_duration_secs, 28_800);
        assert!(cfg.harness.allow_tools.is_empty());
        assert!(cfg.harness.deny_tools.is_empty());
        assert!(cfg.harness.allow_commands.is_empty());
        assert!(cfg.harness.deny_commands.is_empty());
        assert!(cfg.harness.background.is_none());
        assert!(cfg.harness.roles.is_empty());
        assert!(cfg.validate().is_ok());

        // Legacy turn_timeout_secs = 120 parses cleanly without constraining idle/ceiling timeouts
        let legacy: MeridianConfig =
            serde_json::from_str(r#"{"harness": {"turn_timeout_secs": 120}}"#)
                .expect("legacy turn_timeout_secs config parses");
        assert_eq!(legacy.harness.turn_timeout_secs, 120);
        assert_eq!(legacy.harness.turn_idle_timeout_secs, 300);
        assert_eq!(legacy.harness.turn_max_duration_secs, 14_400);
        assert!(legacy.validate().is_ok());

        // Ceiling < idle rejected
        let mut bad_timeouts = MeridianConfig::default();
        bad_timeouts.harness.turn_idle_timeout_secs = 300;
        bad_timeouts.harness.turn_max_duration_secs = 60;
        assert!(bad_timeouts.validate().is_err());

        for bad in ["yolo", "STRICT", "permissive", "unrestricted", ""] {
            let err = serde_json::from_str::<HarnessExecutionMode>(&format!("\"{bad}\""))
                .expect_err("must reject unknown execution_mode");
            let msg = err.to_string();
            assert!(
                msg.contains("unknown harness.execution_mode"),
                "expected clear error for '{bad}', got: {msg}"
            );
        }
    }

    #[test]
    fn harness_policy_rejects_admitter_mcp_allowlist_and_secret_inherit_env() {
        for bad in ["admitter", "ADMITTER", "mcp__admitter__*", "%61dmitter"] {
            let mut cfg = MeridianConfig::default();
            cfg.harness.allow_tools.push(bad.to_string());
            let err = cfg
                .validate()
                .expect_err("must reject admitter allow_tools");
            assert!(matches!(err, ConfigError::SecurityPolicyViolation { .. }));

            let mut cfg2 = MeridianConfig::default();
            cfg2.harness.allow_commands.push(bad.to_string());
            let err2 = cfg2
                .validate()
                .expect_err("must reject admitter allow_commands");
            assert!(matches!(err2, ConfigError::SecurityPolicyViolation { .. }));
        }

        for mcp_pat in ["mcp(*)", "mcp__slack__*", "call_mcp_tool", "mcp"] {
            let mut cfg = MeridianConfig::default();
            cfg.harness.allow_tools.push(mcp_pat.to_string());
            assert!(
                cfg.validate().is_err(),
                "must reject harness-side MCP allowlist '{mcp_pat}'"
            );
        }

        for secret_var in [
            "MCP_MUX_TOKEN",
            "MERIDIAN_MCP_TOKEN",
            "AWS_SECRET_ACCESS_KEY",
            "ANTHROPIC_API_KEY",
            "SSH_AUTH_SOCK",
            "QUARTERMASTER_TASK",
            "MY_CUSTOM_TOKEN",
            "DB_PASSWORD",
        ] {
            let mut cfg = MeridianConfig::default();
            cfg.harness.inherit_env.push(secret_var.to_string());
            assert!(
                cfg.validate().is_err(),
                "must reject secret inherit_env '{secret_var}'"
            );
        }

        // Safe developer env vars are accepted
        let mut ok_cfg = MeridianConfig::default();
        ok_cfg.harness.inherit_env = vec![
            "CARGO_HOME".into(),
            "RUSTUP_HOME".into(),
            "PNPM_HOME".into(),
            "TZ".into(),
        ];
        assert!(ok_cfg.validate().is_ok());
    }

    #[test]
    fn harness_background_and_role_overrides_inherit_and_merge_denies() {
        let mut cfg = HarnessConfig::default();
        cfg.execution_mode = HarnessExecutionMode::Liberal;
        cfg.deny_commands = vec!["terraform apply".into()];
        cfg.deny_tools = vec!["browser_subagent".into()];
        cfg.background = Some(HarnessPolicyOverride {
            execution_mode: Some(HarnessExecutionMode::Unsandboxed),
            deny_commands: Some(vec!["kubectl delete".into()]),
            ..Default::default()
        });
        cfg.roles.insert(
            "critic".into(),
            HarnessPolicyOverride {
                execution_mode: Some(HarnessExecutionMode::Strict),
                ..Default::default()
            },
        );
        assert!(cfg.validate().is_ok());

        let chat = cfg.resolve_policy(HarnessRole::Chat);
        assert_eq!(chat.execution_mode, HarnessExecutionMode::Liberal);
        assert_eq!(chat.deny_commands, vec!["terraform apply"]);

        let sub = cfg.resolve_policy(HarnessRole::Subagent);
        assert_eq!(sub.execution_mode, HarnessExecutionMode::Unsandboxed);
        assert_eq!(sub.deny_commands, vec!["terraform apply", "kubectl delete"]);
        assert_eq!(sub.deny_tools, vec!["browser_subagent"]);

        let critic = cfg.resolve_policy(HarnessRole::Critic);
        assert_eq!(critic.execution_mode, HarnessExecutionMode::Strict);
        assert_eq!(
            critic.deny_commands,
            vec!["terraform apply", "kubectl delete"]
        );

        // Unknown role key rejected
        cfg.roles
            .insert("invalid_role".into(), HarnessPolicyOverride::default());
        assert!(cfg.validate().is_err());
    }

    #[test]
    fn web_and_watches_config_defaults_validation_and_qm_alias() {
        let cfg = MeridianConfig::default();
        assert!(cfg.web.enabled);
        assert_eq!(cfg.web.timeout_secs, 10);
        assert_eq!(cfg.web.max_redirects, 5);
        assert_eq!(cfg.web.search_backend, WebSearchBackend::Duckduckgo);
        assert!(cfg.watches.enabled);
        assert_eq!(cfg.watches.poll_interval_secs, 60);
        assert_eq!(cfg.watches.max_duration_hours, 24);
        assert!(cfg.watches.include_catchup);
        assert!(cfg.validate().is_ok());

        // SearXNG backend requires valid http(s) searxng_url
        let mut bad_web = MeridianConfig::default();
        bad_web.web.search_backend = WebSearchBackend::Searxng;
        assert!(bad_web.validate().is_err());
        bad_web.web.searxng_url = Some("file:///etc/passwd".into());
        assert!(bad_web.validate().is_err());
        bad_web.web.searxng_url = Some("http://127.0.0.1:8080".into());
        assert!(bad_web.validate().is_ok());

        // Invalid web bounds rejected
        let mut bad_limit = MeridianConfig::default();
        bad_limit.web.limit = 25;
        bad_limit.web.max_limit = 20;
        assert!(bad_limit.validate().is_err());

        // [quartermaster.watch] alias/override merges onto [watches]
        let mut aliased = MeridianConfig::default();
        aliased.quartermaster.watch = Some(QuartermasterWatchOverride {
            enabled: Some(false),
            poll_interval_secs: Some(30),
            max_duration_hours: Some(12),
            include_catchup: Some(false),
        });
        assert!(aliased.validate().is_ok());
        let eff = aliased.effective_watches_config();
        assert!(!eff.quartermaster);
        assert!(eff.systemd_unit);
        assert_eq!(eff.poll_interval_secs, 30);
        assert_eq!(eff.max_duration_hours, 12);
        assert!(!eff.include_catchup);

        // Dangerous binary names rejected in [watches]
        let mut bad_bin = MeridianConfig::default();
        bad_bin.watches.systemctl_bin = "systemctl; rm -rf /".into();
        assert!(bad_bin.validate().is_err());
    }

    #[test]
    fn media_config_defaults_and_validation() {
        let cfg: MeridianConfig = serde_json::from_str("{}").expect("empty config parses");
        assert!(cfg.media.enabled);
        assert_eq!(cfg.media.max_image_bytes, 15 * 1024 * 1024);
        assert_eq!(cfg.media.max_audio_bytes, 25 * 1024 * 1024);
        assert_eq!(cfg.media.stt.engine, MediaEngineMode::Auto);
        assert_eq!(cfg.media.tts.engine, MediaEngineMode::Auto);
        assert_eq!(cfg.media.tts.format, "mp3");
        assert!(cfg.validate().is_ok());

        // command mode requires non-empty command
        let mut bad_stt = MeridianConfig::default();
        bad_stt.media.stt.engine = MediaEngineMode::Command;
        assert!(bad_stt.validate().is_err());
        bad_stt.media.stt.command = vec!["whisper-cli".into(), "-f".into(), "{input}".into()];
        assert!(bad_stt.validate().is_ok());

        // http mode requires valid endpoint
        let mut bad_tts = MeridianConfig::default();
        bad_tts.media.tts.engine = MediaEngineMode::Http;
        assert!(bad_tts.validate().is_err());
        bad_tts.media.tts.endpoint = Some("http://127.0.0.1:8080/v1".into());
        assert!(bad_tts.validate().is_ok());

        // reject bad format and shell metacharacters
        let mut bad_fmt = MeridianConfig::default();
        bad_fmt.media.tts.format = "exe".into();
        assert!(bad_fmt.validate().is_err());

        let mut bad_ff = MeridianConfig::default();
        bad_ff.media.ffmpeg_bin = "ffmpeg; id".into();
        assert!(bad_ff.validate().is_err());
    }

    #[test]
    fn proactive_model_and_effort_config_parsing_validation_and_resolution() {
        // 1. Unset [proactive] overrides inherit [harness] values for scheduled runs
        let cfg_unset: MeridianConfig = serde_json::from_str(
            r#"{
                "harness": {
                    "agy_model": "gemini-4-neon-xhigh",
                    "agy_effort": "xhigh"
                },
                "proactive": {
                    "timezone": "America/Toronto"
                }
            }"#,
        )
        .expect("parse unset proactive model");
        assert!(cfg_unset.validate().is_ok());
        assert_eq!(cfg_unset.proactive.agy_model, None);
        assert_eq!(cfg_unset.proactive.agy_effort, None);
        let chat = cfg_unset.resolve_chat_agy_model();
        let pro = cfg_unset.resolve_proactive_agy_model();
        assert_eq!(chat.agy_model.as_deref(), Some("gemini-4-neon-xhigh"));
        assert_eq!(chat.agy_effort.as_deref(), Some("xhigh"));
        assert!(!chat.override_active);
        assert_eq!(pro.agy_model.as_deref(), Some("gemini-4-neon-xhigh"));
        assert_eq!(pro.agy_effort.as_deref(), Some("xhigh"));
        assert!(!pro.override_active);

        // 2. Set [proactive] overrides resolve Helium for proactive while chat stays Neon xhigh
        let cfg_set: MeridianConfig = serde_json::from_str(
            r#"{
                "harness": {
                    "agy_model": "gemini-4-neon-xhigh",
                    "agy_effort": "xhigh"
                },
                "proactive": {
                    "timezone": "America/Toronto",
                    "agy_model": "gemini-helium-medium",
                    "agy_effort": "medium"
                }
            }"#,
        )
        .expect("parse set proactive model");
        assert!(cfg_set.validate().is_ok());
        let chat_set = cfg_set.resolve_chat_agy_model();
        let pro_set = cfg_set.resolve_proactive_agy_model();
        assert_eq!(chat_set.agy_model.as_deref(), Some("gemini-4-neon-xhigh"));
        assert_eq!(chat_set.agy_effort.as_deref(), Some("xhigh"));
        assert_eq!(pro_set.agy_model.as_deref(), Some("gemini-helium-medium"));
        assert_eq!(pro_set.agy_effort.as_deref(), Some("medium"));
        assert!(pro_set.override_active);

        // 3. Partial override (only agy_model set) inherits agy_effort from [harness]
        let cfg_partial: MeridianConfig = serde_json::from_str(
            r#"{
                "harness": {
                    "agy_model": "gemini-4-neon-high",
                    "agy_effort": "high"
                },
                "proactive": {
                    "agy_model": "gemini-helium-high"
                }
            }"#,
        )
        .expect("parse partial proactive model");
        assert!(cfg_partial.validate().is_ok());
        let pro_partial = cfg_partial.resolve_proactive_agy_model();
        assert_eq!(pro_partial.agy_model.as_deref(), Some("gemini-helium-high"));
        assert_eq!(pro_partial.agy_effort.as_deref(), Some("high"));
        assert!(pro_partial.override_active);

        // 4. All accepted effort values pass validation
        for effort in ["none", "low", "medium", "high", "xhigh", "max", "HIGH"] {
            let mut c = MeridianConfig::default();
            c.proactive.agy_effort = Some(effort.into());
            assert!(
                c.validate().is_ok(),
                "effort '{effort}' must be accepted in [proactive]"
            );
        }

        // 5. Invalid efforts and empty/whitespace model strings are rejected
        for bad_effort in ["", "   ", "ultra", "extreme", "super"] {
            let mut c = MeridianConfig::default();
            c.proactive.agy_effort = Some(bad_effort.into());
            assert!(
                c.validate().is_err(),
                "invalid effort '{bad_effort}' must be rejected"
            );
        }
        for bad_model in ["", "   ", "gemini helium", "model\nname"] {
            let mut c = MeridianConfig::default();
            c.proactive.agy_model = Some(bad_model.into());
            assert!(
                c.validate().is_err(),
                "invalid model '{bad_model}' must be rejected"
            );
        }
    }

    #[test]
    fn system_prompt_config_defaults_tilde_expansion_and_validation() {
        let home = std::env::var("HOME").expect("HOME must be set in test environment");

        // 1. Defaults: unset file and 64 KiB byte cap
        let cfg_default = MeridianConfig::default();
        assert_eq!(cfg_default.system_prompt_file, None);
        assert_eq!(
            cfg_default.system_prompt_max_bytes,
            DEFAULT_SYSTEM_PROMPT_MAX_BYTES
        );
        assert_eq!(cfg_default.system_prompt_max_bytes, 65_536);
        assert!(cfg_default.validate().is_ok());

        // 2. Tilde expansion for system_prompt_file matches skills_dir
        let mut cfg_tilde: MeridianConfig = serde_json::from_str(
            r#"{
                "system_prompt_file": "~/.config/meridian/system-prompt.md",
                "system_prompt_max_bytes": 16384
            }"#,
        )
        .expect("parse system_prompt config");
        cfg_tilde.expand_home_paths();
        assert_eq!(
            cfg_tilde.system_prompt_file,
            Some(PathBuf::from(&home).join(".config/meridian/system-prompt.md"))
        );
        assert_eq!(cfg_tilde.system_prompt_max_bytes, 16_384);
        assert!(cfg_tilde.validate().is_ok());

        // 3. Invalid max_bytes (0 or > 1 MiB) rejected
        let cfg_zero = MeridianConfig {
            system_prompt_max_bytes: 0,
            ..Default::default()
        };
        assert!(cfg_zero.validate().is_err());

        let cfg_huge = MeridianConfig {
            system_prompt_max_bytes: MAX_SYSTEM_PROMPT_MAX_BYTES + 1,
            ..Default::default()
        };
        assert!(cfg_huge.validate().is_err());

        // 4. Empty or control-char path rejected
        let cfg_empty = MeridianConfig {
            system_prompt_file: Some(PathBuf::from("   ")),
            ..Default::default()
        };
        assert!(cfg_empty.validate().is_err());

        let cfg_ctrl = MeridianConfig {
            system_prompt_file: Some(PathBuf::from("/tmp/prompt\n.md")),
            ..Default::default()
        };
        assert!(cfg_ctrl.validate().is_err());
    }

    #[test]
    fn compaction_and_auto_title_config_defaults_and_validation() {
        let cfg = MeridianConfig::default();
        assert!(!cfg.compaction.llm_summary_enabled);
        assert_eq!(
            cfg.compaction.llm_timeout_secs,
            DEFAULT_COMPACTION_LLM_TIMEOUT_SECS
        );
        assert_eq!(
            cfg.compaction.max_input_chars,
            DEFAULT_COMPACTION_MAX_INPUT_CHARS
        );
        assert!(cfg.proactive.auto_title_enabled);
        assert_eq!(
            cfg.proactive.auto_title_timeout_secs,
            DEFAULT_AUTO_TITLE_TIMEOUT_SECS
        );
        assert!(cfg.validate().is_ok());

        // Custom valid config
        let parsed: MeridianConfig = serde_json::from_str(
            r#"{
                "compaction": {
                    "llm_summary_enabled": true,
                    "llm_timeout_secs": 30,
                    "max_input_chars": 32000
                },
                "proactive": {
                    "agy_model": "gemini-helium-medium",
                    "agy_effort": "medium",
                    "auto_title_enabled": true,
                    "auto_title_timeout_secs": 12
                }
            }"#,
        )
        .expect("parse compaction and proactive config");
        assert!(parsed.compaction.llm_summary_enabled);
        assert_eq!(parsed.compaction.llm_timeout_secs, 30);
        assert_eq!(parsed.compaction.max_input_chars, 32_000);
        assert_eq!(parsed.proactive.auto_title_timeout_secs, 12);
        assert!(parsed.validate().is_ok());

        // Invalid timeout / input bounds rejected
        let mut bad_comp = MeridianConfig::default();
        bad_comp.compaction.llm_timeout_secs = 0;
        assert!(bad_comp.validate().is_err());
        bad_comp.compaction.llm_timeout_secs = 181;
        assert!(bad_comp.validate().is_err());
        bad_comp.compaction.llm_timeout_secs = 25;
        bad_comp.compaction.max_input_chars = 512;
        assert!(bad_comp.validate().is_err());

        let mut bad_title = MeridianConfig::default();
        bad_title.proactive.auto_title_timeout_secs = 0;
        assert!(bad_title.validate().is_err());
        bad_title.proactive.auto_title_timeout_secs = 121;
        assert!(bad_title.validate().is_err());
    }

    #[test]
    fn critic_role_stays_strict_and_read_only_even_when_background_is_unsandboxed() {
        let mut cfg = HarnessConfig {
            execution_mode: HarnessExecutionMode::Unsandboxed,
            allow_tools: vec!["write_file".into()],
            allow_commands: vec!["cargo test".into()],
            background: Some(HarnessPolicyOverride {
                execution_mode: Some(HarnessExecutionMode::Unsandboxed),
                allow_tools: Some(vec!["edit_file".into()]),
                allow_commands: Some(vec!["git diff".into()]),
                deny_commands: Some(vec!["rm -rf /".into()]),
                ..Default::default()
            }),
            ..Default::default()
        };
        assert!(cfg.validate().is_ok());

        // Even without an explicit [harness.roles.critic] block, Critic resolves strictly read-only.
        let critic = cfg.resolve_policy(HarnessRole::Critic);
        assert_eq!(critic.execution_mode, HarnessExecutionMode::Strict);
        assert!(critic.allow_tools.is_empty());
        assert!(critic.allow_commands.is_empty());
        assert!(critic.deny_commands.contains(&"rm -rf /".to_string()));

        // Explicitly weakening [harness.roles.critic] must be rejected at config validation.
        cfg.roles.insert(
            "critic".into(),
            HarnessPolicyOverride {
                execution_mode: Some(HarnessExecutionMode::Liberal),
                ..Default::default()
            },
        );
        assert!(cfg.validate().is_err());

        cfg.roles.insert(
            "critic".into(),
            HarnessPolicyOverride {
                execution_mode: Some(HarnessExecutionMode::Strict),
                allow_commands: Some(vec!["git status".into()]),
                ..Default::default()
            },
        );
        assert!(cfg.validate().is_err());
    }
}

#[cfg(test)]
mod agy_model_effort_tests {
    use super::*;

    #[test]
    fn valid_agy_model_and_effort_pairs_pass() {
        assert!(
            validate_agy_model_effort("[harness]", Some("gemini-4-neon-xhigh"), Some("xhigh"))
                .is_ok()
        );
        assert!(
            validate_agy_model_effort("[proactive]", Some("gemini-helium-medium"), Some("medium"))
                .is_ok()
        );
        assert!(
            validate_agy_model_effort("[harness]", Some("gemini-4-neon"), Some("high")).is_ok()
        );
        assert!(validate_agy_model_effort("[harness]", Some("gemini-4-neon-high"), None).is_ok());
        assert!(validate_agy_model_effort("[harness]", None, Some("low")).is_ok());
    }

    #[test]
    fn mismatched_agy_model_and_effort_pairs_fail_validation() {
        let mut cfg = MeridianConfig::default();
        cfg.harness.agy_model = Some("gemini-4-neon-xhigh".into());
        cfg.harness.agy_effort = Some("medium".into());
        let err = cfg.validate().unwrap_err().to_string();
        assert!(
            err.contains("[harness]") && err.contains("conflicts"),
            "unexpected err: {err}"
        );

        let mut cfg2 = MeridianConfig::default();
        cfg2.harness.agy_model = Some("gemini-4-neon-xhigh".into());
        cfg2.harness.agy_effort = Some("xhigh".into());
        cfg2.proactive.agy_model = Some("gemini-helium-medium".into());
        cfg2.proactive.agy_effort = Some("high".into());
        let err2 = cfg2.validate().unwrap_err().to_string();
        assert!(
            err2.contains("[proactive]") && err2.contains("conflicts"),
            "unexpected err: {err2}"
        );

        let mut cfg3 = MeridianConfig::default();
        cfg3.harness.agy_model = Some("gemini-4-neon-xhigh".into());
        cfg3.harness.agy_effort = Some("xhigh".into());
        cfg3.proactive.agy_model = Some("gemini-helium-medium".into());
        cfg3.proactive.agy_effort = None;
        let err3 = cfg3.validate().unwrap_err().to_string();
        assert!(
            err3.contains("[proactive]") && err3.contains("conflicts"),
            "unexpected err: {err3}"
        );
    }
}
