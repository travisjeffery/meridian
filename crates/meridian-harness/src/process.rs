use std::time::Duration;
use tokio::process::{Child, Command};

/// Explicit allowlist of non-secret environment variables forwarded to isolated `agy`/`pi` workers.
/// Everything else (including `MCP_MUX_TOKEN`, `MERIDIAN_MCP_TOKEN`, `AWS_*`, LLM API keys, VAPID keys)
/// is cleared via `env_clear()` so subagents can NEVER access raw credentials or `mcp-mux` tokens
/// (docs/DESIGN.md §8.4, §9.2 Layer 3).
pub const ALLOWED_SUBPROCESS_ENV_VARS: &[&str] = &[
    "PATH",
    "HOME",
    "USER",
    "LOGNAME",
    "SHELL",
    "TERM",
    "LANG",
    "LC_ALL",
    "TZ",
    "TMPDIR",
    "XDG_CONFIG_HOME",
    "XDG_DATA_HOME",
    "XDG_STATE_HOME",
    "XDG_CACHE_HOME",
    "XDG_RUNTIME_DIR",
    "DBUS_SESSION_BUS_ADDRESS",
    "CARGO_HOME",
    "RUSTUP_HOME",
    "GOPATH",
    "PNPM_HOME",
    "SSL_CERT_FILE",
    "SSL_CERT_DIR",
    "MERIDIAN_URL",
];

/// Retained for explicit documentation & assertions of forbidden env vars.
pub const STRIPPED_ENV_VARS: &[&str] = &[
    "MCP_MUX_TOKEN",
    "MERIDIAN_MCP_TOKEN",
    "MERIDIAN_MCP_TOKEN_PATH",
    "AWS_ACCESS_KEY_ID",
    "AWS_SECRET_ACCESS_KEY",
    "AWS_SESSION_TOKEN",
    "ANTHROPIC_API_KEY",
    "OPENAI_API_KEY",
    "GEMINI_API_KEY",
    "VAPID_PRIVATE_KEY",
];

/// Clears the child process environment completely and forwards ONLY safe non-secret allowlisted vars.
pub fn apply_isolated_env(cmd: &mut Command) {
    apply_isolated_env_with_extra(cmd, &[]);
}

/// Clears the child process environment completely and forwards ONLY safe non-secret allowlisted vars
/// plus any explicitly configured `inherit_env` vars that pass the secret/credential filter.
///
/// Hard invariant: `MCP_MUX_TOKEN`, `MERIDIAN_MCP_TOKEN`, `AWS_*`, LLM API keys, `VAPID_*`,
/// `SSH_*`, `admitter*`, and any secret/token/key/password variable are NEVER forwarded, even if
/// present in `extra_vars`.
pub fn apply_isolated_env_with_extra(cmd: &mut Command, extra_vars: &[String]) {
    cmd.env_clear();
    for key in ALLOWED_SUBPROCESS_ENV_VARS {
        if let Ok(val) = std::env::var(key) {
            cmd.env(key, val);
        }
    }
    for key in extra_vars {
        let trimmed = key.trim();
        if trimmed.is_empty()
            || ALLOWED_SUBPROCESS_ENV_VARS.contains(&trimmed)
            || meridian_types::is_forbidden_subprocess_env_var(trimmed)
        {
            continue;
        }
        if let Ok(val) = std::env::var(trimmed) {
            cmd.env(trimmed, val);
        }
    }
    cmd.env("MERIDIAN_ISOLATED_WORKER", "1");
}

pub fn apply_isolated_env_with_extra_and_url(
    cmd: &mut Command,
    extra_vars: &[String],
    meridian_url: Option<&str>,
) {
    apply_isolated_env_with_extra(cmd, extra_vars);
    if let Some(url) = meridian_url.map(str::trim).filter(|u| !u.is_empty()) {
        cmd.env("MERIDIAN_URL", url);
    }
}

/// Terminates a child process group cleanly: SIGINT -> wait up to 2000ms -> SIGKILL on `-pgid`,
/// then awaits the child so zero orphan or zombie processes ever remain.
pub async fn kill_process_group_and_reap(child: &mut Child) {
    #[cfg(unix)]
    if let Some(pid) = child.id() {
        let pgid = -(pid as libc::pid_t);
        // SAFETY: sending POSIX signal to child's own process group created with process_group(0).
        unsafe {
            libc::kill(pgid, libc::SIGINT);
        }
        let waited = tokio::time::timeout(Duration::from_millis(2000), child.wait()).await;
        // Always SIGKILL the entire process group afterwards so grandchildren that ignore SIGINT
        // (e.g. POSIX background jobs) can never survive as orphans.
        unsafe {
            libc::kill(pgid, libc::SIGKILL);
        }
        if waited.is_ok() {
            return;
        }
    }

    let _ = child.kill().await;
    let _ = tokio::time::timeout(Duration::from_secs(2), child.wait()).await;
}

/// Best-effort reaping of a lingering process group recorded in SQLite prior to a daemon crash.
pub fn kill_recorded_pgid(pgid: i64) {
    #[cfg(unix)]
    if pgid > 1 {
        let target = -(pgid as libc::pid_t);
        unsafe {
            libc::kill(target, libc::SIGKILL);
        }
    }
    #[cfg(not(unix))]
    let _ = pgid;
}
