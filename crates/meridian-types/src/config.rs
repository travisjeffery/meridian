use crate::{HarnessKind, ModelTier, NotificationPolicyConfig, WakeBudgetConfig};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use std::path::PathBuf;
use thiserror::Error;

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
    pub memory: MemoryConfig,
    #[serde(default)]
    pub proactive: ProactiveConfig,
    #[serde(default)]
    pub skills: SkillsConfig,
    #[serde(default)]
    pub quartermaster: QuartermasterConfig,
    #[serde(default = "default_data_dir")]
    pub data_dir: PathBuf,
}

impl Default for MeridianConfig {
    fn default() -> Self {
        Self {
            server: ServerConfig::default(),
            auth: AuthConfig::default(),
            harness: HarnessConfig::default(),
            mcp: McpConfig::default(),
            notifications: NotificationPolicyConfig::default(),
            memory: MemoryConfig::default(),
            proactive: ProactiveConfig::default(),
            skills: SkillsConfig::default(),
            quartermaster: QuartermasterConfig::default(),
            data_dir: default_data_dir(),
        }
    }
}

impl MeridianConfig {
    /// Layer-1 security gate: refuses to boot if `admitter` appears anywhere in config
    /// or if server/MCP settings violate invariants.
    pub fn validate(&self) -> Result<(), ConfigError> {
        self.mcp.validate()?;
        self.quartermaster.validate()?;
        if !self.server.listen_addr.starts_with("127.0.0.1:")
            && !self.server.listen_addr.starts_with("[::1]:")
            && !self.server.listen_addr.starts_with("localhost:")
        {
            return Err(ConfigError::Invalid(format!(
                "listen_addr '{}' must bind loopback only (127.0.0.1, [::1], or localhost)",
                self.server.listen_addr
            )));
        }
        Ok(())
    }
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
    /// When None (e.g. direct local loopback dev), loopback requests are accepted with session cookie.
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
    /// Per-turn timeout in seconds.
    #[serde(default = "default_turn_timeout_secs")]
    pub turn_timeout_secs: u64,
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
        }
    }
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
    120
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
}

impl Default for ProactiveConfig {
    fn default() -> Self {
        Self {
            timezone: default_proactive_timezone(),
            wake_budget: WakeBudgetConfig::default(),
            seed_defaults: true,
        }
    }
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
}

impl Default for QuartermasterConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            bin: default_quartermaster_bin(),
            timeout_secs: default_quartermaster_timeout_secs(),
            require_approval_for_dispatch: true,
        }
    }
}

impl QuartermasterConfig {
    pub fn validate(&self) -> Result<(), ConfigError> {
        if self.enabled {
            let trimmed = self.bin.trim();
            if trimmed.is_empty()
                || trimmed.chars().any(|c| c.is_control())
                || trimmed.contains(';')
                || trimmed.contains('|')
                || trimmed.contains('&')
                || trimmed.contains('$')
                || trimmed.contains('`')
            {
                return Err(ConfigError::Invalid(format!(
                    "quartermaster.bin '{}' is invalid",
                    self.bin
                )));
            }
            if self.timeout_secs == 0 || self.timeout_secs > 600 {
                return Err(ConfigError::Invalid(format!(
                    "quartermaster.timeout_secs '{}' must be in 1..=600",
                    self.timeout_secs
                )));
            }
        }
        Ok(())
    }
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
}
