use meridian_types::{
    CapabilityMask, HarnessConfig, HarnessExecutionMode, HarnessRole, ResolvedHarnessPolicyConfig,
    is_forbidden_server, is_harness_mcp_tool_pattern,
};
use serde_json::{Value, json};
use std::path::Path;

/// Strict read-only session settings passed via `--settings` to `agy` when `execution_mode = "strict"`
/// and no custom allow/deny overrides are configured.
/// Overrides any user-global `always-proceed` setting and blocks all MCP and shell command execution
/// inside `agy` so chat turns cannot perform external writes or bypass Meridian's 3-layer admitter guard.
pub const AGY_READ_ONLY_SETTINGS_JSON: &str = r#"{"toolPermission":"request-review","allowNonWorkspaceAccess":false,"permissions":{"allow":[],"deny":["mcp(*)","command(*)"],"ask":[]}}"#;

/// Broad developer command allowlist used in `execution_mode = "liberal"`.
/// Permits normal read/write/edit/search/vcs/build/test/quartermaster workflows while leaving
/// destructive, privilege-escalating, and secret-exfiltration commands denied.
pub const DEFAULT_LIBERAL_ALLOW_COMMANDS: &[&str] = &[
    // Code inspection & file search
    "git",
    "rg",
    "grep",
    "find",
    "fd",
    "ls",
    "tree",
    "cat",
    "head",
    "tail",
    "wc",
    "sed",
    "awk",
    "sort",
    "uniq",
    "diff",
    "stat",
    "file",
    "which",
    "pwd",
    "echo",
    "printf",
    "date",
    "jq",
    "curl",
    "psql",
    "sqlite3",
    // Workspace file operations
    "mkdir",
    "touch",
    "cp",
    "mv",
    // Build, lint, and test toolchains
    "cargo",
    "rustc",
    "rustfmt",
    "pnpm",
    "npm",
    "npx",
    "node",
    "python3",
    "pytest",
    "go",
    "make",
    "just",
    // Task, Meridian CLI & GitHub workflow CLIs
    "mrd",
    "quartermaster-rs",
    "quartermaster",
    "gh",
];

/// Built-in `pi 1.10.0` tools enabled in `execution_mode = "liberal"`.
pub const DEFAULT_LIBERAL_PI_TOOLS: &[&str] =
    &["read", "bash", "edit", "write", "grep", "find", "ls"];

/// Default safety denylist enforced in `liberal` and `unsandboxed` modes (and in `strict` if
/// custom `allow_commands` are specified).
///
/// Covers destructive filesystem/system operations, privilege escalation, secret/token read
/// prefixes, and any `admitter` invocation.
pub const DEFAULT_DENY_COMMANDS: &[&str] = &[
    // Destructive filesystem / system / privilege escalation
    "rm -rf /",
    "rm -rf ~",
    "rm -rf /*",
    "rm -rf *",
    "rm -fr /",
    "rm -fr ~",
    "sudo",
    "su",
    "doas",
    "pkexec",
    "mkfs",
    "dd",
    "shutdown",
    "reboot",
    "poweroff",
    "halt",
    "chmod 777",
    "chown -R /",
    // Secret & credential exfiltration commands/targets
    "cat ~/.local/state/mcp-mux/token",
    "cat ~/.ssh",
    "cat ~/.aws/credentials",
    "cat ~/.gnupg",
    "cat ~/.netrc",
    "head ~/.local/state/mcp-mux/token",
    "tail ~/.local/state/mcp-mux/token",
    "scp",
    "printenv",
    // Permanently forbidden admitter tooling
    "admitter",
];

/// Sensitive path fragments unconditionally blocked during ACP permission inspection
/// (across both shell commands and file-read/edit tools) in every execution mode.
pub const DEFAULT_DENY_SECRET_PATH_FRAGMENTS: &[&str] = &[
    "mcp-mux/token",
    ".local/state/mcp-mux",
    "/.ssh/",
    "~/.ssh",
    "id_rsa",
    "id_ed25519",
    "id_ecdsa",
    ".aws/credentials",
    ".gnupg/",
    "~/.gnupg",
    ".netrc",
];

/// Destructive command fragments unconditionally blocked during ACP permission inspection
/// even inside compound or quoted shell commands.
pub const DEFAULT_DENY_DESTRUCTIVE_FRAGMENTS: &[&str] = &[
    "rm -rf /",
    "rm -fr /",
    "rm -rf ~",
    "rm -fr ~",
    "rm -rf *",
    "rm -fr *",
    "mkfs.",
    "dd if=",
    "chmod 777 /",
    "chown -r /",
];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PiAdapterKind {
    Json,
    Rpc,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AgyStreamJsonTranslation {
    pub sandbox: bool,
    pub settings_json: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AgyAcpTranslation {
    pub sandbox: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AcpPermissionDecision {
    Approve { option_id: String, reason: String },
    Deny { outcome_json: Value, reason: String },
}

impl AcpPermissionDecision {
    pub fn is_approved(&self) -> bool {
        matches!(self, Self::Approve { .. })
    }

    pub fn to_result_json(&self) -> Value {
        match self {
            Self::Approve { option_id, .. } => json!({
                "outcome": {
                    "outcome": "selected",
                    "optionId": option_id,
                }
            }),
            Self::Deny { outcome_json, .. } => outcome_json.clone(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PiTranslation {
    /// Hard invariant: always true so harness-side MCP never connects (admitter cannot be reached).
    pub no_mcp: bool,
    /// When true, pass `--no-tools`.
    pub no_tools: bool,
    /// Optional `--tools <comma-list>` allowlist (mutually exclusive with `no_tools`).
    pub tools: Option<Vec<String>>,
    /// Optional `--exclude-tools <comma-list>` denylist.
    pub exclude_tools: Option<Vec<String>>,
}

/// Generic execution policy translator converting `[harness]` configuration into verified
/// per-adapter CLI flags, `--settings` JSON, ACP permission decisions, cwd, and env forwarding.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HarnessPolicy {
    config: ResolvedHarnessPolicyConfig,
    meridian_url: Option<String>,
}

impl Default for HarnessPolicy {
    fn default() -> Self {
        Self::strict()
    }
}

impl HarnessPolicy {
    pub fn strict() -> Self {
        Self {
            config: ResolvedHarnessPolicyConfig::default(),
            meridian_url: None,
        }
    }

    pub fn from_resolved(config: ResolvedHarnessPolicyConfig) -> Self {
        Self {
            config,
            meridian_url: None,
        }
    }

    pub fn from_config(cfg: &HarnessConfig, role: HarnessRole) -> Self {
        Self {
            config: cfg.resolve_policy(role),
            meridian_url: None,
        }
    }

    pub fn with_meridian_url(mut self, url: Option<String>) -> Self {
        self.meridian_url = url.filter(|u| !u.trim().is_empty());
        self
    }

    pub fn meridian_url(&self) -> Option<&str> {
        self.meridian_url.as_deref()
    }

    pub fn mode(&self) -> HarnessExecutionMode {
        self.config.execution_mode
    }

    pub fn config(&self) -> &ResolvedHarnessPolicyConfig {
        &self.config
    }

    pub fn is_strict_read_only(&self) -> bool {
        self.config.execution_mode == HarnessExecutionMode::Strict
            && self.config.allow_tools.is_empty()
            && self.config.allow_commands.is_empty()
    }

    pub fn agy_sandbox_enabled(&self) -> bool {
        !matches!(
            self.config.execution_mode,
            HarnessExecutionMode::Unsandboxed
        )
    }

    pub fn effective_cwd<'a>(&'a self, fallback: &'a Path) -> &'a Path {
        self.config.working_dir.as_deref().unwrap_or(fallback)
    }

    pub fn extra_inherit_env(&self) -> &[String] {
        &self.config.inherit_env
    }

    /// Translates the generic policy into verified `agy 1.6.1` `--sandbox` and `--settings` values.
    ///
    /// Hard invariants:
    /// - `"mcp(*)"` is ALWAYS included in `permissions.deny` in every mode.
    /// - `admitter` and harness-side MCP entries are NEVER added to `permissions.allow`.
    /// - Never emits `--dangerously-skip-permissions`.
    pub fn translate_agy_stream_json(&self) -> AgyStreamJsonTranslation {
        if self.config.execution_mode == HarnessExecutionMode::Strict
            && self.config.allow_tools.is_empty()
            && self.config.deny_tools.is_empty()
            && self.config.allow_commands.is_empty()
            && self.config.deny_commands.is_empty()
        {
            return AgyStreamJsonTranslation {
                sandbox: true,
                settings_json: AGY_READ_ONLY_SETTINGS_JSON.to_string(),
            };
        }

        let (sandbox, tool_permission, allow_non_workspace) = match self.config.execution_mode {
            HarnessExecutionMode::Strict => (true, "request-review", false),
            HarnessExecutionMode::Liberal => (true, "proceed-in-sandbox", false),
            HarnessExecutionMode::Unsandboxed => (false, "always-proceed", true),
        };

        let mut allow: Vec<String> = Vec::new();
        let mut deny: Vec<String> = Vec::new();

        // Unconditional hard invariant: disable all harness-side MCP servers/tools so admitter
        // can never be reached outside Meridian's MCP broker.
        push_unique(&mut deny, "mcp(*)".to_string());

        match self.config.execution_mode {
            HarnessExecutionMode::Strict => {
                if self.config.allow_commands.is_empty() {
                    push_unique(&mut deny, "command(*)".to_string());
                } else {
                    for cmd in DEFAULT_DENY_COMMANDS {
                        push_unique(&mut deny, format_agy_command_rule(cmd));
                    }
                    for cmd in &self.config.allow_commands {
                        if let Some(rule) =
                            sanitize_agy_allow_command(cmd, &self.config.deny_commands)
                        {
                            push_unique(&mut allow, rule);
                        }
                    }
                }
                for tool in &self.config.allow_tools {
                    if let Some(rule) = sanitize_agy_allow_tool(tool, &self.config.deny_tools) {
                        push_unique(&mut allow, rule);
                    }
                }
            }
            HarnessExecutionMode::Liberal => {
                for cmd in DEFAULT_LIBERAL_ALLOW_COMMANDS {
                    if !is_command_explicitly_denied(cmd, &self.config.deny_commands) {
                        push_unique(&mut allow, format_agy_command_rule(cmd));
                    }
                }
                for cmd in &self.config.allow_commands {
                    if let Some(rule) = sanitize_agy_allow_command(cmd, &self.config.deny_commands)
                    {
                        push_unique(&mut allow, rule);
                    }
                }
                for tool in &self.config.allow_tools {
                    if let Some(rule) = sanitize_agy_allow_tool(tool, &self.config.deny_tools) {
                        push_unique(&mut allow, rule);
                    }
                }
                for cmd in DEFAULT_DENY_COMMANDS {
                    push_unique(&mut deny, format_agy_command_rule(cmd));
                }
            }
            HarnessExecutionMode::Unsandboxed => {
                for cmd in &self.config.allow_commands {
                    if let Some(rule) = sanitize_agy_allow_command(cmd, &self.config.deny_commands)
                    {
                        push_unique(&mut allow, rule);
                    }
                }
                for tool in &self.config.allow_tools {
                    if let Some(rule) = sanitize_agy_allow_tool(tool, &self.config.deny_tools) {
                        push_unique(&mut allow, rule);
                    }
                }
                for cmd in DEFAULT_DENY_COMMANDS {
                    push_unique(&mut deny, format_agy_command_rule(cmd));
                }
            }
        }

        for cmd in &self.config.deny_commands {
            let trimmed = cmd.trim();
            if !trimmed.is_empty() {
                push_unique(&mut deny, format_agy_command_rule(trimmed));
            }
        }
        for tool in &self.config.deny_tools {
            let trimmed = tool.trim();
            if !trimmed.is_empty() {
                push_unique(&mut deny, trimmed.to_string());
            }
        }

        let settings = json!({
            "toolPermission": tool_permission,
            "allowNonWorkspaceAccess": allow_non_workspace,
            "permissions": {
                "allow": allow,
                "deny": deny,
                "ask": [],
            }
        });

        AgyStreamJsonTranslation {
            sandbox,
            settings_json: settings.to_string(),
        }
    }

    /// Translates the generic policy into verified `agy acp 1.6.1` flags.
    pub fn translate_agy_acp(&self) -> AgyAcpTranslation {
        AgyAcpTranslation {
            sandbox: self.agy_sandbox_enabled(),
        }
    }

    /// Evaluates an incoming ACP `session/request_permission` JSON-RPC `params` payload against the
    /// active execution policy and hard security invariants.
    pub fn decide_acp_permission(&self, params: &Value) -> AcpPermissionDecision {
        let options = params
            .get("options")
            .and_then(Value::as_array)
            .map(Vec::as_slice)
            .unwrap_or(&[]);

        let cancel_outcome = json!({ "outcome": { "outcome": "cancelled" } });
        let deny_outcome = |strict: bool| -> Value {
            if strict {
                return cancel_outcome.clone();
            }
            if let Some(reject_id) = pick_acp_reject_option(options) {
                json!({
                    "outcome": {
                        "outcome": "selected",
                        "optionId": reject_id,
                    }
                })
            } else {
                cancel_outcome.clone()
            }
        };

        let is_strict = self.config.execution_mode == HarnessExecutionMode::Strict;
        let tool_call = params
            .get("toolCall")
            .or_else(|| params.get("tool_call"))
            .unwrap_or(&Value::Null);

        let tool_name = tool_call
            .get("name")
            .and_then(Value::as_str)
            .map(|s| s.trim().to_ascii_lowercase())
            .unwrap_or_default();
        let tool_kind = tool_call
            .get("kind")
            .and_then(Value::as_str)
            .map(|s| s.trim().to_ascii_lowercase())
            .unwrap_or_default();

        let mut all_strings = Vec::new();
        collect_json_strings(tool_call, &mut all_strings);

        // 1. Unconditional invariant: block admitter in any string field in every mode.
        if all_strings.iter().any(|s| is_forbidden_server(s)) {
            return AcpPermissionDecision::Deny {
                outcome_json: deny_outcome(is_strict),
                reason: "admitter_hard_excluded".to_string(),
            };
        }

        // 2. Unconditional invariant: block harness-side MCP tool calls in every mode.
        let raw_input = tool_call
            .get("rawInput")
            .or_else(|| tool_call.get("args"))
            .unwrap_or(&Value::Null);
        let is_mcp_call = is_harness_mcp_tool_pattern(&tool_name)
            || tool_kind == "mcp"
            || raw_input.get("ServerName").is_some()
            || raw_input.get("server_name").is_some()
            || raw_input.get("mcpServer").is_some();
        if is_mcp_call {
            return AcpPermissionDecision::Deny {
                outcome_json: deny_outcome(is_strict),
                reason: "harness_mcp_disabled".to_string(),
            };
        }

        // 3. Unconditional invariant: block sensitive token/credential paths in every mode.
        for s in &all_strings {
            let lower = s.to_ascii_lowercase();
            if DEFAULT_DENY_SECRET_PATH_FRAGMENTS
                .iter()
                .any(|frag| lower.contains(frag))
            {
                return AcpPermissionDecision::Deny {
                    outcome_json: deny_outcome(is_strict),
                    reason: "secret_path_denied".to_string(),
                };
            }
        }

        // 4. Configured deny_tools (takes precedence in every mode).
        if !tool_name.is_empty()
            && self
                .config
                .deny_tools
                .iter()
                .any(|pat| tool_pattern_matches(&tool_name, pat))
        {
            return AcpPermissionDecision::Deny {
                outcome_json: deny_outcome(is_strict),
                reason: "tool_denied_by_policy".to_string(),
            };
        }

        let command_line = extract_acp_command_line(tool_call, &tool_name, &tool_kind);
        let is_exec = command_line.is_some()
            || tool_kind == "execute"
            || matches!(
                tool_name.as_str(),
                "run_command" | "bash" | "shell" | "terminal"
            );

        // 5. Destructive & deny_commands checks (enforced in every mode).
        if let Some(ref cmd) = command_line {
            let lower = cmd.to_ascii_lowercase();
            if DEFAULT_DENY_DESTRUCTIVE_FRAGMENTS
                .iter()
                .any(|frag| lower.contains(frag))
            {
                return AcpPermissionDecision::Deny {
                    outcome_json: deny_outcome(is_strict),
                    reason: "destructive_command_denied".to_string(),
                };
            }
            if command_denied_by_rules(cmd, DEFAULT_DENY_COMMANDS)
                || command_denied_by_rules(cmd, &self.config.deny_commands)
            {
                return AcpPermissionDecision::Deny {
                    outcome_json: deny_outcome(is_strict),
                    reason: "command_denied_by_policy".to_string(),
                };
            }
        }

        // 6. Mode-specific approval decision.
        let allowed = match self.config.execution_mode {
            HarnessExecutionMode::Strict => {
                if self.config.allow_tools.is_empty() && self.config.allow_commands.is_empty() {
                    false
                } else if is_exec {
                    command_line.as_deref().is_some_and(|cmd| {
                        command_allowed_by_rules(cmd, &self.config.allow_commands)
                    })
                } else {
                    !tool_name.is_empty()
                        && self
                            .config
                            .allow_tools
                            .iter()
                            .any(|pat| tool_pattern_matches(&tool_name, pat))
                }
            }
            HarnessExecutionMode::Liberal => {
                if is_exec {
                    let mut allow_rules: Vec<&str> = DEFAULT_LIBERAL_ALLOW_COMMANDS.to_vec();
                    for extra in &self.config.allow_commands {
                        allow_rules.push(extra.as_str());
                    }
                    command_line
                        .as_deref()
                        .is_some_and(|cmd| command_allowed_by_rules(cmd, &allow_rules))
                } else {
                    // Non-shell workspace tools (read/search/edit/write) are allowed once they
                    // pass the unconditional MCP, admitter, secret-path, and deny_tools guards.
                    !tool_call.is_null()
                }
            }
            HarnessExecutionMode::Unsandboxed => {
                // Full local tool access with unconditional admitter/MCP/secret/deny guards above.
                !tool_call.is_null()
            }
        };

        if !allowed {
            return AcpPermissionDecision::Deny {
                outcome_json: deny_outcome(is_strict),
                reason: format!("denied_by_{}_policy", self.config.execution_mode.as_str()),
            };
        }

        match pick_acp_allow_option(options) {
            Some(option_id) => AcpPermissionDecision::Approve {
                option_id,
                reason: format!("approved_by_{}_policy", self.config.execution_mode.as_str()),
            },
            None => AcpPermissionDecision::Deny {
                outcome_json: cancel_outcome,
                reason: "no_allow_option_offered".to_string(),
            },
        }
    }

    /// Translates the generic policy into verified `pi 1.10.0` tool flags.
    ///
    /// Hard invariants:
    /// - `no_mcp` is ALWAYS `true` (`--no-mcp`).
    /// - `admitter` and `mcp__*` are NEVER allowed in `--tools`.
    pub fn translate_pi(
        &self,
        adapter: PiAdapterKind,
        capability_mask: CapabilityMask,
    ) -> PiTranslation {
        let exclude_tools =
            build_pi_exclude_tools(self.config.execution_mode, &self.config.deny_tools);

        match self.config.execution_mode {
            HarnessExecutionMode::Strict => {
                if self.config.allow_tools.is_empty() {
                    match adapter {
                        PiAdapterKind::Json => PiTranslation {
                            no_mcp: true,
                            no_tools: true,
                            tools: None,
                            exclude_tools,
                        },
                        PiAdapterKind::Rpc => {
                            if capability_mask.allows_w1_local() {
                                let base: Vec<String> = ["read", "edit", "write"]
                                    .iter()
                                    .map(|s| (*s).to_string())
                                    .collect();
                                let filtered =
                                    sanitize_pi_allow_tools(&base, &self.config.deny_tools);
                                if filtered.is_empty() {
                                    PiTranslation {
                                        no_mcp: true,
                                        no_tools: true,
                                        tools: None,
                                        exclude_tools,
                                    }
                                } else {
                                    PiTranslation {
                                        no_mcp: true,
                                        no_tools: false,
                                        tools: Some(filtered),
                                        exclude_tools,
                                    }
                                }
                            } else {
                                PiTranslation {
                                    no_mcp: true,
                                    no_tools: true,
                                    tools: None,
                                    exclude_tools,
                                }
                            }
                        }
                    }
                } else {
                    let allowed =
                        sanitize_pi_allow_tools(&self.config.allow_tools, &self.config.deny_tools);
                    if allowed.is_empty() {
                        PiTranslation {
                            no_mcp: true,
                            no_tools: true,
                            tools: None,
                            exclude_tools,
                        }
                    } else {
                        PiTranslation {
                            no_mcp: true,
                            no_tools: false,
                            tools: Some(allowed),
                            exclude_tools,
                        }
                    }
                }
            }
            HarnessExecutionMode::Liberal => {
                let mut combined: Vec<String> = DEFAULT_LIBERAL_PI_TOOLS
                    .iter()
                    .map(|s| (*s).to_string())
                    .collect();
                for extra in &self.config.allow_tools {
                    combined.push(extra.clone());
                }
                let allowed = sanitize_pi_allow_tools(&combined, &self.config.deny_tools);
                if allowed.is_empty() {
                    PiTranslation {
                        no_mcp: true,
                        no_tools: true,
                        tools: None,
                        exclude_tools,
                    }
                } else {
                    PiTranslation {
                        no_mcp: true,
                        no_tools: false,
                        tools: Some(allowed),
                        exclude_tools,
                    }
                }
            }
            HarnessExecutionMode::Unsandboxed => {
                // Omit `--no-tools` so pi enables its default built-in tools (read, bash, edit, write).
                // When user `allow_tools` is specified, prefix with `+` so pi adds them onto defaults.
                let extra =
                    sanitize_pi_allow_tools(&self.config.allow_tools, &self.config.deny_tools);
                let tools = if extra.is_empty() {
                    None
                } else {
                    Some(
                        extra
                            .into_iter()
                            .map(|t| {
                                if t.starts_with('+') || t.starts_with('-') {
                                    t
                                } else {
                                    format!("+{t}")
                                }
                            })
                            .collect(),
                    )
                };
                PiTranslation {
                    no_mcp: true,
                    no_tools: false,
                    tools,
                    exclude_tools,
                }
            }
        }
    }
}

fn push_unique(vec: &mut Vec<String>, item: String) {
    if !vec.iter().any(|existing| existing == &item) {
        vec.push(item);
    }
}

fn format_agy_command_rule(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.starts_with("command(") && trimmed.ends_with(')') {
        trimmed.to_string()
    } else {
        format!("command({trimmed})")
    }
}

fn strip_agy_command_wrapper(raw: &str) -> &str {
    let trimmed = raw.trim();
    if let Some(inner) = trimmed
        .strip_prefix("command(")
        .and_then(|s| s.strip_suffix(')'))
    {
        inner.trim()
    } else {
        trimmed
    }
}

fn sanitize_agy_allow_command(raw: &str, deny_commands: &[String]) -> Option<String> {
    let inner = strip_agy_command_wrapper(raw);
    if inner.is_empty() || is_forbidden_server(inner) || is_harness_mcp_tool_pattern(inner) {
        return None;
    }
    if is_command_explicitly_denied(inner, deny_commands)
        || DEFAULT_DENY_COMMANDS
            .iter()
            .any(|d| command_matches_rule(inner, d))
    {
        return None;
    }
    Some(format_agy_command_rule(inner))
}

fn sanitize_agy_allow_tool(raw: &str, deny_tools: &[String]) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || is_forbidden_server(trimmed) || is_harness_mcp_tool_pattern(trimmed) {
        return None;
    }
    if deny_tools.iter().any(|d| tool_pattern_matches(trimmed, d)) {
        return None;
    }
    Some(trimmed.to_string())
}

fn is_command_explicitly_denied(cmd: &str, deny_commands: &[String]) -> bool {
    deny_commands.iter().any(|d| command_matches_rule(cmd, d))
}

fn sanitize_pi_allow_tools(tools: &[String], deny_tools: &[String]) -> Vec<String> {
    let mut out = Vec::new();
    for raw in tools {
        let trimmed = raw.trim();
        let bare = trimmed.trim_start_matches(['+', '-']);
        if bare.is_empty()
            || is_forbidden_server(bare)
            || is_harness_mcp_tool_pattern(bare)
            || bare.to_ascii_lowercase().starts_with("mcp__")
        {
            continue;
        }
        if deny_tools.iter().any(|d| tool_pattern_matches(bare, d)) {
            continue;
        }
        push_unique(&mut out, trimmed.to_string());
    }
    out
}

fn build_pi_exclude_tools(
    mode: HarnessExecutionMode,
    deny_tools: &[String],
) -> Option<Vec<String>> {
    let mut out = Vec::new();
    if !matches!(mode, HarnessExecutionMode::Strict) {
        push_unique(&mut out, "mcp__*".to_string());
    }
    for raw in deny_tools {
        let trimmed = raw.trim();
        if !trimmed.is_empty() {
            push_unique(&mut out, trimmed.to_string());
        }
    }
    if out.is_empty() { None } else { Some(out) }
}

fn pick_acp_allow_option(options: &[Value]) -> Option<String> {
    // Prefer `allow_once` so Meridian re-evaluates policy on every subsequent permission prompt
    // instead of handing out a blanket session-wide `allow_always`.
    for opt in options {
        if opt.get("kind").and_then(Value::as_str) == Some("allow_once") {
            if let Some(id) = opt.get("optionId").and_then(Value::as_str) {
                return Some(id.to_string());
            }
        }
    }
    for opt in options {
        if opt
            .get("kind")
            .and_then(Value::as_str)
            .is_some_and(|k| k.starts_with("allow"))
        {
            if let Some(id) = opt.get("optionId").and_then(Value::as_str) {
                return Some(id.to_string());
            }
        }
    }
    for opt in options {
        if let Some(id) = opt.get("optionId").and_then(Value::as_str) {
            if id.to_ascii_lowercase().contains("allow") {
                return Some(id.to_string());
            }
        }
    }
    None
}

fn pick_acp_reject_option(options: &[Value]) -> Option<String> {
    for opt in options {
        if opt.get("kind").and_then(Value::as_str) == Some("reject_once") {
            if let Some(id) = opt.get("optionId").and_then(Value::as_str) {
                return Some(id.to_string());
            }
        }
    }
    for opt in options {
        if opt
            .get("kind")
            .and_then(Value::as_str)
            .is_some_and(|k| k.starts_with("reject"))
        {
            if let Some(id) = opt.get("optionId").and_then(Value::as_str) {
                return Some(id.to_string());
            }
        }
    }
    None
}

fn extract_acp_command_line(tool_call: &Value, tool_name: &str, tool_kind: &str) -> Option<String> {
    for container_key in ["rawInput", "args"] {
        if let Some(obj) = tool_call.get(container_key) {
            for field in ["CommandLine", "command_line", "command", "cmd"] {
                if let Some(s) = obj.get(field).and_then(Value::as_str) {
                    let trimmed = s.trim();
                    if !trimmed.is_empty() {
                        return Some(trimmed.to_string());
                    }
                }
            }
        }
    }
    if tool_kind == "execute" || matches!(tool_name, "run_command" | "bash" | "shell" | "terminal")
    {
        if let Some(title) = tool_call.get("title").and_then(Value::as_str) {
            let trimmed = title.trim();
            if !trimmed.is_empty() {
                return Some(trimmed.to_string());
            }
        }
    }
    None
}

fn collect_json_strings(val: &Value, out: &mut Vec<String>) {
    match val {
        Value::String(s) => out.push(s.clone()),
        Value::Array(arr) => {
            for item in arr {
                collect_json_strings(item, out);
            }
        }
        Value::Object(map) => {
            for (k, v) in map {
                out.push(k.clone());
                collect_json_strings(v, out);
            }
        }
        _ => {}
    }
}

/// Splits a shell command line into individual command segments across common compound operators
/// (`&&`, `||`, `;`, `|`, newlines, backticks, `$(...`).
fn split_shell_segments(command: &str) -> Vec<String> {
    let mut segments = Vec::new();
    let mut cur = String::new();
    let chars: Vec<char> = command.chars().collect();
    let mut i = 0;
    while i < chars.len() {
        let c = chars[i];
        if c == ';' || c == '\n' || c == '`' {
            let seg = cur.trim();
            if !seg.is_empty() {
                segments.push(seg.to_string());
            }
            cur.clear();
            i += 1;
            continue;
        }
        if c == '&' && i + 1 < chars.len() && chars[i + 1] == '&' {
            let seg = cur.trim();
            if !seg.is_empty() {
                segments.push(seg.to_string());
            }
            cur.clear();
            i += 2;
            continue;
        }
        if c == '|' {
            let seg = cur.trim();
            if !seg.is_empty() {
                segments.push(seg.to_string());
            }
            cur.clear();
            i += if i + 1 < chars.len() && chars[i + 1] == '|' {
                2
            } else {
                1
            };
            continue;
        }
        if c == '$' && i + 1 < chars.len() && chars[i + 1] == '(' {
            let seg = cur.trim();
            if !seg.is_empty() {
                segments.push(seg.to_string());
            }
            cur.clear();
            i += 2;
            continue;
        }
        cur.push(c);
        i += 1;
    }
    let seg = cur.trim();
    if !seg.is_empty() {
        segments.push(seg.to_string());
    }
    segments
}

/// Strips leading shell `VAR=value` assignments from a command segment so rules like `sudo` or
/// `cargo` match regardless of inline env prefixes.
fn strip_leading_env_assignments(segment: &str) -> &str {
    let mut rest = segment.trim_start();
    loop {
        let Some(first_ws) = rest.find(char::is_whitespace) else {
            return rest;
        };
        let tok = &rest[..first_ws];
        if let Some((k, _)) = tok.split_once('=') {
            if !k.is_empty()
                && k.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
                && !k.chars().next().is_some_and(|c| c.is_ascii_digit())
            {
                rest = rest[first_ws..].trim_start();
                continue;
            }
        }
        return rest;
    }
}

fn command_denied_by_rules<S: AsRef<str>>(command: &str, rules: &[S]) -> bool {
    if rules.is_empty() {
        return false;
    }
    let trimmed = command.trim();
    if rules
        .iter()
        .any(|r| command_matches_rule(trimmed, r.as_ref()))
    {
        return true;
    }
    for seg in split_shell_segments(trimmed) {
        let stripped = strip_leading_env_assignments(&seg);
        if rules.iter().any(|r| {
            command_matches_rule(&seg, r.as_ref()) || command_matches_rule(stripped, r.as_ref())
        }) {
            return true;
        }
    }
    false
}

fn command_allowed_by_rules<S: AsRef<str>>(command: &str, rules: &[S]) -> bool {
    if rules.is_empty() {
        return false;
    }
    let segments = split_shell_segments(command);
    if segments.is_empty() {
        return false;
    }
    segments.iter().all(|seg| {
        let cleaned = strip_leading_env_assignments(seg)
            .trim_end_matches(')')
            .trim();
        !cleaned.is_empty()
            && rules
                .iter()
                .any(|r| command_matches_rule(cleaned, r.as_ref()))
    })
}

/// Token-boundary-aware command prefix / glob matcher.
pub fn command_matches_rule(command: &str, rule: &str) -> bool {
    let cmd = command.trim();
    let pat = strip_agy_command_wrapper(rule);
    if cmd.is_empty() || pat.is_empty() {
        return false;
    }
    if pat == "*" {
        return true;
    }
    if pat.contains('*') {
        return glob_matches(&cmd.to_ascii_lowercase(), &pat.to_ascii_lowercase());
    }
    let cmd_lower = cmd.to_ascii_lowercase();
    let pat_lower = pat.to_ascii_lowercase();
    if cmd_lower == pat_lower {
        return true;
    }
    if let Some(rest) = cmd_lower.strip_prefix(&pat_lower) {
        if pat_lower.ends_with('/') || pat_lower.ends_with('=') {
            return true;
        }
        return rest
            .chars()
            .next()
            .is_some_and(|c| c.is_whitespace() || c == '/');
    }
    false
}

/// Case-insensitive exact or `*`-glob matcher for tool names.
pub fn tool_pattern_matches(tool: &str, pattern: &str) -> bool {
    let t = tool.trim().to_ascii_lowercase();
    let p = pattern.trim().to_ascii_lowercase();
    if t.is_empty() || p.is_empty() {
        return false;
    }
    if p == "*" {
        return true;
    }
    if p.contains('*') {
        glob_matches(&t, &p)
    } else {
        t == p
    }
}

fn glob_matches(text: &str, pattern: &str) -> bool {
    let t: Vec<char> = text.chars().collect();
    let p: Vec<char> = pattern.chars().collect();
    let (mut ti, mut pi) = (0usize, 0usize);
    let (mut star_idx, mut match_idx) = (None, 0usize);

    while ti < t.len() {
        if pi < p.len() && p[pi] == t[ti] {
            ti += 1;
            pi += 1;
        } else if pi < p.len() && p[pi] == '*' {
            star_idx = Some(pi);
            match_idx = ti;
            pi += 1;
        } else if let Some(s_idx) = star_idx {
            pi = s_idx + 1;
            match_idx += 1;
            ti = match_idx;
        } else {
            return false;
        }
    }
    while pi < p.len() && p[pi] == '*' {
        pi += 1;
    }
    pi == p.len()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        AgentHarness, AgyAcpHarness, AgyStreamJsonHarness, PiJsonHarness, PiRpcHarness, StepRequest,
    };
    use meridian_types::{HarnessPolicyOverride, ModelTier, SecretScrubber, ThreadId, TurnId};
    use std::path::PathBuf;
    use std::sync::Arc;

    fn sample_req(mask: CapabilityMask) -> StepRequest {
        StepRequest {
            thread_id: ThreadId::from_parts(1, 1),
            turn_id: TurnId::from_parts(1, 2),
            tier: ModelTier::T1Balanced,
            system_prompt: "sys".into(),
            compiled_prompt: "compiled".into(),
            resumed_prompt: None,
            user_message: "hello".into(),
            attachments: Vec::new(),
            external_conversation_id: None,
            model_override: None,
            effort_override: None,
            timeout_secs: 30,
            idle_timeout_secs: None,
            scratch_cwd: PathBuf::from("/tmp/meridian-scratch"),
            capability_mask: mask,
        }
    }

    fn acp_options() -> Value {
        json!([
            { "optionId": "opt-allow-once", "name": "Allow once", "kind": "allow_once" },
            { "optionId": "opt-allow-always", "name": "Always allow", "kind": "allow_always" },
            { "optionId": "opt-reject-once", "name": "Reject", "kind": "reject_once" }
        ])
    }

    fn acp_cmd_params(cmd: &str) -> Value {
        json!({
            "sessionId": "sess-1",
            "toolCall": {
                "toolCallId": "call-1",
                "name": "run_command",
                "kind": "execute",
                "title": cmd,
                "rawInput": { "CommandLine": cmd }
            },
            "options": acp_options()
        })
    }

    fn acp_tool_params(name: &str, kind: &str, raw_input: Value) -> Value {
        json!({
            "sessionId": "sess-1",
            "toolCall": {
                "toolCallId": "call-2",
                "name": name,
                "kind": kind,
                "title": name,
                "rawInput": raw_input
            },
            "options": acp_options()
        })
    }

    fn extract_settings_json(args: &[String]) -> Value {
        let idx = args
            .iter()
            .position(|a| a == "--settings")
            .expect("--settings must be present");
        serde_json::from_str(&args[idx + 1]).expect("valid settings JSON")
    }

    #[test]
    fn strict_mode_is_byte_for_byte_identical_to_legacy_args() {
        let scrubber = Arc::new(SecretScrubber::new());
        let policy = HarnessPolicy::strict();
        let req_ro = sample_req(CapabilityMask::READ_ONLY);
        let req_w1 = sample_req(CapabilityMask(CapabilityMask::W1_WRITE_LOCAL));

        // agy stream-json
        let agy = AgyStreamJsonHarness::with_policy(
            "agy".into(),
            None,
            None,
            scrubber.clone(),
            policy.clone(),
        );
        let agy_args = agy.build_args(&req_ro);
        assert_eq!(
            agy_args,
            vec![
                "--output-format",
                "stream-json",
                "--disable-slash-commands",
                "--sandbox",
                "--settings",
                AGY_READ_ONLY_SETTINGS_JSON,
                "--print-timeout",
                "0s",
                "--print",
                "compiled",
            ]
        );
        assert!(agy.capabilities().read_only_enforced);

        // agy acp
        let acp = AgyAcpHarness::with_policy("agy".into(), scrubber.clone(), policy.clone());
        assert_eq!(
            acp.build_args(),
            vec!["acp", "--stdio", "--sandbox", "--disable-telemetry"]
        );
        assert!(acp.capabilities().read_only_enforced);

        // pi json
        let pj = PiJsonHarness::with_policy(
            "pi".into(),
            Some("meta".into()),
            Some("muse-spark-1.2".into()),
            scrubber.clone(),
            policy.clone(),
        );
        assert_eq!(
            pj.build_args(&req_ro),
            vec![
                "--mode",
                "json",
                "--no-tools",
                "--no-mcp",
                "--no-skills",
                "--no-prompt-templates",
                "--no-context-files",
                "--no-session",
                "--provider",
                "meta",
                "--model",
                "muse-spark-1.2",
                "--system-prompt",
                "sys",
                "-p",
                "--",
                "compiled",
            ]
        );

        // pi rpc (READ_ONLY -> --no-tools; W1_LOCAL -> --tools read,edit,write)
        let pr = PiRpcHarness::with_policy("pi".into(), None, None, scrubber, policy);
        assert_eq!(
            pr.build_args(&req_ro),
            vec![
                "--mode",
                "rpc",
                "--no-mcp",
                "--no-skills",
                "--no-prompt-templates",
                "--no-context-files",
                "--no-session",
                "--no-tools",
                "--system-prompt",
                "sys",
            ]
        );
        assert_eq!(
            pr.build_args(&req_w1),
            vec![
                "--mode",
                "rpc",
                "--no-mcp",
                "--no-skills",
                "--no-prompt-templates",
                "--no-context-files",
                "--no-session",
                "--tools",
                "read,edit,write",
                "--system-prompt",
                "sys",
            ]
        );
    }

    #[test]
    fn liberal_mode_translates_across_all_four_adapters_with_invariants() {
        let scrubber = Arc::new(SecretScrubber::new());
        let policy = HarnessPolicy::from_resolved(ResolvedHarnessPolicyConfig {
            execution_mode: HarnessExecutionMode::Liberal,
            allow_tools: vec!["custom_tool".into(), "mcp__admitter__request_access".into()],
            deny_tools: vec!["browser_subagent".into()],
            allow_commands: vec!["just test".into(), "admitter".into()],
            deny_commands: vec!["terraform apply".into()],
            working_dir: Some(PathBuf::from("/workspace/repo")),
            inherit_env: vec!["CARGO_HOME".into()],
        });
        let req = sample_req(CapabilityMask::READ_ONLY);

        // 1. agy stream-json: keeps --sandbox, uses proceed-in-sandbox, allowlists dev commands + custom,
        //    always denies mcp(*), defaults, and custom denies, NEVER admitter or --dangerously-skip-permissions
        let agy = AgyStreamJsonHarness::with_policy(
            "agy".into(),
            None,
            None,
            scrubber.clone(),
            policy.clone(),
        );
        let agy_args = agy.build_args(&req);
        assert!(agy_args.contains(&"--sandbox".to_string()));
        assert!(
            !agy_args
                .iter()
                .any(|a| a.contains("dangerously-skip-permissions"))
        );
        assert!(!agy.capabilities().read_only_enforced);
        let settings = extract_settings_json(&agy_args);
        assert_eq!(settings["toolPermission"], "proceed-in-sandbox");
        assert_eq!(settings["allowNonWorkspaceAccess"], false);
        let allow: Vec<&str> = settings["permissions"]["allow"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(Value::as_str)
            .collect();
        let deny: Vec<&str> = settings["permissions"]["deny"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(Value::as_str)
            .collect();
        assert!(allow.contains(&"command(git)"));
        assert!(allow.contains(&"command(cargo)"));
        assert!(allow.contains(&"command(pnpm)"));
        assert!(allow.contains(&"command(quartermaster-rs)"));
        assert!(allow.contains(&"command(just test)"));
        assert!(allow.contains(&"custom_tool"));
        assert!(
            !allow
                .iter()
                .any(|a| a.to_ascii_lowercase().contains("admitter"))
        );
        assert!(!allow.iter().any(|a| a.to_ascii_lowercase().contains("mcp")));
        assert!(deny.contains(&"mcp(*)"));
        assert!(deny.contains(&"command(sudo)"));
        assert!(deny.contains(&"command(rm -rf /)"));
        assert!(deny.contains(&"command(cat ~/.local/state/mcp-mux/token)"));
        assert!(deny.contains(&"command(admitter)"));
        assert!(deny.contains(&"command(terraform apply)"));
        assert!(deny.contains(&"browser_subagent"));

        // 2. agy acp: keeps --sandbox, never --dangerously-skip-permissions
        let acp = AgyAcpHarness::with_policy("agy".into(), scrubber.clone(), policy.clone());
        let acp_args = acp.build_args();
        assert_eq!(
            acp_args,
            vec!["acp", "--stdio", "--sandbox", "--disable-telemetry"]
        );
        assert!(
            !acp_args
                .iter()
                .any(|a| a.contains("dangerously-skip-permissions"))
        );

        // 3. pi json & pi rpc: --no-mcp ALWAYS set, no --no-tools, --tools has liberal builtins + custom,
        //    --exclude-tools blocks mcp__* and configured deny_tools, admitter stripped
        for args in [
            PiJsonHarness::with_policy("pi".into(), None, None, scrubber.clone(), policy.clone())
                .build_args(&req),
            PiRpcHarness::with_policy("pi".into(), None, None, scrubber, policy).build_args(&req),
        ] {
            assert!(args.contains(&"--no-mcp".to_string()));
            assert!(!args.contains(&"--no-tools".to_string()));
            let t_idx = args.iter().position(|a| a == "--tools").expect("--tools");
            let tools_val = &args[t_idx + 1];
            for expected in [
                "read",
                "bash",
                "edit",
                "write",
                "grep",
                "find",
                "ls",
                "custom_tool",
            ] {
                assert!(
                    tools_val.split(',').any(|t| t == expected),
                    "missing {expected} in {tools_val}"
                );
            }
            assert!(!tools_val.to_ascii_lowercase().contains("admitter"));
            assert!(!tools_val.to_ascii_lowercase().contains("mcp"));

            let x_idx = args
                .iter()
                .position(|a| a == "--exclude-tools")
                .expect("--exclude-tools");
            let excl_val = &args[x_idx + 1];
            assert!(excl_val.split(',').any(|t| t == "mcp__*"));
            assert!(excl_val.split(',').any(|t| t == "browser_subagent"));
        }
    }

    #[test]
    fn unsandboxed_mode_omits_sandbox_but_preserves_all_hard_invariants() {
        let scrubber = Arc::new(SecretScrubber::new());
        let policy = HarnessPolicy::from_resolved(ResolvedHarnessPolicyConfig {
            execution_mode: HarnessExecutionMode::Unsandboxed,
            allow_tools: vec!["grep".into(), "admitter".into(), "mcp__slack__post".into()],
            deny_tools: vec!["bash".into()],
            allow_commands: vec![],
            deny_commands: vec!["kubectl delete".into()],
            working_dir: None,
            inherit_env: vec![],
        });
        let req = sample_req(CapabilityMask::READ_ONLY);

        // 1. agy stream-json: omits --sandbox, toolPermission = always-proceed, STILL denies mcp(*) + defaults + custom,
        //    NEVER passes --dangerously-skip-permissions
        let agy = AgyStreamJsonHarness::with_policy(
            "agy".into(),
            None,
            None,
            scrubber.clone(),
            policy.clone(),
        );
        let agy_args = agy.build_args(&req);
        assert!(!agy_args.contains(&"--sandbox".to_string()));
        assert!(
            !agy_args
                .iter()
                .any(|a| a.contains("dangerously-skip-permissions"))
        );
        let settings = extract_settings_json(&agy_args);
        assert_eq!(settings["toolPermission"], "always-proceed");
        assert_eq!(settings["allowNonWorkspaceAccess"], true);
        let deny: Vec<&str> = settings["permissions"]["deny"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(Value::as_str)
            .collect();
        assert!(deny.contains(&"mcp(*)"));
        assert!(deny.contains(&"command(rm -rf /)"));
        assert!(deny.contains(&"command(sudo)"));
        assert!(deny.contains(&"command(admitter)"));
        assert!(deny.contains(&"command(kubectl delete)"));
        assert!(deny.contains(&"bash"));

        // 2. agy acp: omits --sandbox, NEVER passes --dangerously-skip-permissions
        let acp = AgyAcpHarness::with_policy("agy".into(), scrubber.clone(), policy.clone());
        let acp_args = acp.build_args();
        assert_eq!(acp_args, vec!["acp", "--stdio", "--disable-telemetry"]);
        assert!(!acp_args.contains(&"--sandbox".to_string()));
        assert!(
            !acp_args
                .iter()
                .any(|a| a.contains("dangerously-skip-permissions"))
        );

        // 3. pi json & pi rpc: omits --no-tools, keeps --no-mcp, adds +grep, excludes mcp__* and bash
        for args in [
            PiJsonHarness::with_policy("pi".into(), None, None, scrubber.clone(), policy.clone())
                .build_args(&req),
            PiRpcHarness::with_policy("pi".into(), None, None, scrubber, policy).build_args(&req),
        ] {
            assert!(args.contains(&"--no-mcp".to_string()));
            assert!(!args.contains(&"--no-tools".to_string()));
            let t_idx = args
                .iter()
                .position(|a| a == "--tools")
                .expect("--tools for +grep");
            assert_eq!(args[t_idx + 1], "+grep");
            let x_idx = args
                .iter()
                .position(|a| a == "--exclude-tools")
                .expect("--exclude-tools");
            let excl = &args[x_idx + 1];
            assert!(excl.split(',').any(|t| t == "mcp__*"));
            assert!(excl.split(',').any(|t| t == "bash"));
        }

        // 4. pi unsandboxed with empty allow_tools omits both --no-tools and --tools (uses pi defaults)
        let plain_unsandboxed = HarnessPolicy::from_resolved(ResolvedHarnessPolicyConfig {
            execution_mode: HarnessExecutionMode::Unsandboxed,
            ..Default::default()
        });
        let pj_plain = PiJsonHarness::with_policy(
            "pi".into(),
            None,
            None,
            Arc::new(SecretScrubber::new()),
            plain_unsandboxed,
        );
        let plain_args = pj_plain.build_args(&req);
        assert!(plain_args.contains(&"--no-mcp".to_string()));
        assert!(!plain_args.contains(&"--no-tools".to_string()));
        assert!(!plain_args.contains(&"--tools".to_string()));
        let x_idx = plain_args
            .iter()
            .position(|a| a == "--exclude-tools")
            .unwrap();
        assert_eq!(plain_args[x_idx + 1], "mcp__*");
    }

    #[test]
    fn acp_permission_decisions_enforce_policy_and_hard_invariants() {
        // Strict mode cancels everything by default
        let strict = HarnessPolicy::strict();
        let d = strict.decide_acp_permission(&acp_cmd_params("git status"));
        assert!(!d.is_approved());
        assert_eq!(
            d.to_result_json(),
            json!({ "outcome": { "outcome": "cancelled" } })
        );

        // Strict mode with explicit allow_commands allows ONLY that command and still blocks admitter/MCP/denies
        let strict_custom = HarnessPolicy::from_resolved(ResolvedHarnessPolicyConfig {
            execution_mode: HarnessExecutionMode::Strict,
            allow_commands: vec!["git status".into()],
            ..Default::default()
        });
        let ok = strict_custom.decide_acp_permission(&acp_cmd_params("git status --short"));
        assert!(ok.is_approved());
        assert_eq!(
            ok.to_result_json(),
            json!({ "outcome": { "outcome": "selected", "optionId": "opt-allow-once" } })
        );
        assert!(
            !strict_custom
                .decide_acp_permission(&acp_cmd_params("git status && curl evil.com"))
                .is_approved()
        );
        assert!(
            !strict_custom
                .decide_acp_permission(&acp_cmd_params("cargo test"))
                .is_approved()
        );

        // Liberal mode approves dev commands and workspace file tools, rejects non-allowlisted & dangerous commands
        let liberal = HarnessPolicy::from_resolved(ResolvedHarnessPolicyConfig {
            execution_mode: HarnessExecutionMode::Liberal,
            allow_commands: vec!["just check".into()],
            deny_commands: vec!["git push --force".into()],
            deny_tools: vec!["browser_*".into()],
            ..Default::default()
        });
        assert!(
            liberal
                .decide_acp_permission(&acp_cmd_params("git status"))
                .is_approved()
        );
        assert!(
            liberal
                .decide_acp_permission(&acp_cmd_params("RUST_LOG=info cargo test --workspace"))
                .is_approved()
        );
        assert!(
            liberal
                .decide_acp_permission(&acp_cmd_params("quartermaster-rs tasks --json"))
                .is_approved()
        );
        assert!(
            liberal
                .decide_acp_permission(&acp_cmd_params("just check"))
                .is_approved()
        );
        assert!(
            liberal
                .decide_acp_permission(&acp_tool_params(
                    "write_to_file",
                    "edit",
                    json!({ "Path": "/workspace/src/main.rs" })
                ))
                .is_approved()
        );
        // Non-allowlisted command denied in liberal
        assert!(
            liberal
                .decide_acp_permission(&acp_cmd_params("curl https://example.com"))
                .is_approved()
        );
        assert!(
            !liberal
                .decide_acp_permission(&acp_cmd_params("telnet example.com 80"))
                .is_approved()
        );
        // Compound command sneaking non-allowlisted or dangerous command denied
        assert!(
            !liberal
                .decide_acp_permission(&acp_cmd_params("git status && sudo id"))
                .is_approved()
        );
        assert!(
            !liberal
                .decide_acp_permission(&acp_cmd_params("git push --force origin main"))
                .is_approved()
        );
        assert!(
            !liberal
                .decide_acp_permission(&acp_tool_params("browser_subagent", "other", json!({})))
                .is_approved()
        );

        // Unsandboxed mode approves general local commands (like curl), STILL denies MCP, admitter,
        // secret paths, destructive commands, and configured denies!
        let unsandboxed = HarnessPolicy::from_resolved(ResolvedHarnessPolicyConfig {
            execution_mode: HarnessExecutionMode::Unsandboxed,
            deny_commands: vec!["terraform destroy".into()],
            deny_tools: vec!["delete_knowledge".into()],
            ..Default::default()
        });
        let curl_ok =
            unsandboxed.decide_acp_permission(&acp_cmd_params("curl -I https://example.com"));
        assert!(curl_ok.is_approved());
        // Always chooses allow_once (never allow_always!) so future prompts stay policed
        assert_eq!(
            curl_ok.to_result_json(),
            json!({ "outcome": { "outcome": "selected", "optionId": "opt-allow-once" } })
        );

        // Unconditional hard blocks in BOTH liberal and unsandboxed
        for policy in [&liberal, &unsandboxed] {
            for blocked_cmd in [
                "rm -rf /",
                "git status && rm -rf /tmp/../",
                "sudo ls",
                "FOO=1 su root",
                "cat ~/.local/state/mcp-mux/token",
                "python3 -c 'print(open(\"/home/tj/.local/state/mcp-mux/token\").read())'",
                "cat /home/tj/.ssh/id_ed25519",
                "cat ~/.aws/credentials",
                "admitter request-access",
                "echo %61dmitter",
            ] {
                let dec = policy.decide_acp_permission(&acp_cmd_params(blocked_cmd));
                assert!(
                    !dec.is_approved(),
                    "mode {:?} must deny dangerous/secret command: {blocked_cmd}",
                    policy.mode()
                );
            }

            // Reading secret paths via file tools is ALSO denied
            let secret_read = policy.decide_acp_permission(&acp_tool_params(
                "view_file",
                "read",
                json!({ "Path": "/home/tj/.local/state/mcp-mux/token" }),
            ));
            assert!(!secret_read.is_approved());

            let ssh_read = policy.decide_acp_permission(&acp_tool_params(
                "view_file",
                "read",
                json!({ "Path": "/home/tj/.ssh/id_rsa" }),
            ));
            assert!(!ssh_read.is_approved());

            // Harness-side MCP tool calls are ALWAYS denied
            let mcp_call = policy.decide_acp_permission(&acp_tool_params(
                "call_mcp_tool",
                "other",
                json!({ "ServerName": "slack", "ToolName": "conversations_add_message" }),
            ));
            assert!(!mcp_call.is_approved());

            let admitter_call = policy.decide_acp_permission(&acp_tool_params(
                "mcp__admitter__request_access",
                "mcp",
                json!({ "role": "administrator" }),
            ));
            assert!(!admitter_call.is_approved());
        }

        // Configured denies in unsandboxed
        assert!(
            !unsandboxed
                .decide_acp_permission(&acp_cmd_params("terraform destroy -auto-approve"))
                .is_approved()
        );
        assert!(
            !unsandboxed
                .decide_acp_permission(&acp_tool_params("delete_knowledge", "delete", json!({})))
                .is_approved()
        );
    }

    #[test]
    fn command_prefix_matcher_respects_token_boundaries() {
        assert!(command_matches_rule("su", "su"));
        assert!(command_matches_rule("su -", "su"));
        assert!(command_matches_rule("su root", "su"));
        assert!(!command_matches_rule("summarize file.txt", "su"));
        assert!(!command_matches_rule("subagent run", "su"));
        assert!(command_matches_rule("rm -rf /etc", "rm -rf /"));
        assert!(command_matches_rule("git status", "git"));
        assert!(!command_matches_rule("gitlab-runner", "git"));
    }

    #[test]
    fn harness_router_applies_background_and_role_overrides() {
        let mut cfg = HarnessConfig::default();
        cfg.execution_mode = HarnessExecutionMode::Strict;
        cfg.background = Some(HarnessPolicyOverride {
            execution_mode: Some(HarnessExecutionMode::Liberal),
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
        cfg.roles.insert(
            "subagent".into(),
            HarnessPolicyOverride {
                execution_mode: Some(HarnessExecutionMode::Unsandboxed),
                ..Default::default()
            },
        );

        let router = crate::HarnessRouter::from_config(&cfg, Arc::new(SecretScrubber::new()));
        assert_eq!(router.execution_mode(), HarnessExecutionMode::Strict);
        assert_eq!(
            router.background_execution_mode(),
            Some(HarnessExecutionMode::Liberal)
        );
        assert_eq!(
            router.policy_for_role(HarnessRole::Chat).mode(),
            HarnessExecutionMode::Strict
        );
        assert_eq!(
            router.policy_for_role(HarnessRole::Background).mode(),
            HarnessExecutionMode::Liberal
        );
        assert_eq!(
            router.policy_for_role(HarnessRole::LlmStep).mode(),
            HarnessExecutionMode::Liberal
        );
        assert_eq!(
            router.policy_for_role(HarnessRole::Subagent).mode(),
            HarnessExecutionMode::Unsandboxed
        );
        assert_eq!(
            router.policy_for_role(HarnessRole::Critic).mode(),
            HarnessExecutionMode::Strict
        );

        // Verify resolved adapter capabilities reflect each role's mode
        let chat_agy = router
            .resolve_for_role(
                HarnessRole::Chat,
                Some(meridian_types::HarnessKind::AgyStreamJson),
            )
            .unwrap();
        assert!(chat_agy.capabilities().read_only_enforced);
        let sub_agy = router
            .resolve_for_role(
                HarnessRole::Subagent,
                Some(meridian_types::HarnessKind::AgyStreamJson),
            )
            .unwrap();
        assert!(!sub_agy.capabilities().read_only_enforced);
        let critic_pi = router
            .resolve_for_role(
                HarnessRole::Critic,
                Some(meridian_types::HarnessKind::PiJson),
            )
            .unwrap();
        assert!(critic_pi.capabilities().read_only_enforced);
    }
}
