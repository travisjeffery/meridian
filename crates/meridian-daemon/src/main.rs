use clap::Parser;
use meridian_kernel::{SkillRegistry, TIER0_MAX_TOKENS, load_system_prompt};
use meridian_mcp::McpMuxClient;
use meridian_server::{AppState, RuntimeHandle, build_router};
use meridian_storage::Storage;
use meridian_types::{ConfigError, HarnessKind, MeridianConfig, SecretScrubber};
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;
use tokio::net::TcpListener;
use tracing::{error, info, warn};
use tracing_subscriber::EnvFilter;

#[derive(Debug, Parser)]
#[command(
    name = "meridiand",
    version,
    about = "Meridian local-first personal assistant daemon"
)]
struct Cli {
    /// Path to meridian.toml configuration file
    #[arg(long, env = "MERIDIAN_CONFIG")]
    config: Option<PathBuf>,

    /// Loopback listen address (default 127.0.0.1:8787)
    #[arg(long, env = "MERIDIAN_LISTEN")]
    listen: Option<String>,

    /// Data directory for SQLite WAL database and BLAKE3 CAS store
    #[arg(long, env = "MERIDIAN_DATA_DIR")]
    data_dir: Option<PathBuf>,

    /// Primary chat harness backend (agy, pi, pi-rpc, agy-acp, mock)
    #[arg(long, env = "MERIDIAN_HARNESS")]
    harness: Option<String>,

    /// Optional model override for primary harness
    #[arg(long, env = "MERIDIAN_MODEL")]
    model: Option<String>,

    /// mcp-mux base URL (default http://127.0.0.1:9444)
    #[arg(long, env = "MERIDIAN_MCP_URL")]
    mcp_url: Option<String>,

    /// Validate configuration and exit without starting server
    #[arg(long)]
    check_config: bool,

    /// Verify a Meridian backup directory (BLAKE3 manifest + isolated SQLite/CAS restore + kernel replay)
    #[arg(long, value_name = "BACKUP_DIR")]
    verify_restore: Option<PathBuf>,

    /// Optional target directory for --verify-restore (defaults to an isolated temp directory)
    #[arg(long, value_name = "TARGET_DIR")]
    restore_dir: Option<PathBuf>,
}

#[tokio::main]
async fn main() -> ExitCode {
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .with_target(true)
        .init();

    let cli = Cli::parse();

    if let Some(backup_dir) = cli.verify_restore {
        match meridian_storage::verify_and_restore_backup(&backup_dir, cli.restore_dir.as_deref()) {
            Ok(report) => {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&report).unwrap_or_default()
                );
                if report.elapsed_ms >= 5_000 {
                    error!(
                        elapsed_ms = report.elapsed_ms,
                        "restore verification exceeded 5s SLO budget"
                    );
                    return ExitCode::FAILURE;
                }
                info!(
                    events_replayed = report.events_replayed,
                    cas_blobs_verified = report.cas_blobs_verified,
                    elapsed_ms = report.elapsed_ms,
                    "backup restore verification PASSED"
                );
                return ExitCode::SUCCESS;
            }
            Err(e) => {
                error!(
                    backup_dir = %backup_dir.display(),
                    error = %e,
                    "backup restore verification FAILED"
                );
                return ExitCode::FAILURE;
            }
        }
    }

    let mut config = match load_config(cli.config.as_deref()) {
        Ok(cfg) => cfg,
        Err(e) => {
            error!("configuration load failed: {e}");
            return ExitCode::from(78);
        }
    };

    if let Some(listen) = cli.listen {
        config.server.listen_addr = listen;
    }
    if let Some(data_dir) = cli.data_dir {
        config.data_dir = data_dir;
    }
    if let Some(mcp_url) = cli.mcp_url {
        config.mcp.base_url = mcp_url;
    }
    if let Some(harness_str) = cli.harness {
        match parse_harness_flag(&harness_str) {
            Some(kind) => config.harness.primary = kind,
            None => {
                error!(
                    harness = %harness_str,
                    "unknown --harness value (expected: agy, pi, pi-rpc, agy-acp, mock)"
                );
                return ExitCode::from(64);
            }
        }
    }
    if let Some(model) = cli.model {
        match config.harness.primary {
            HarnessKind::PiJson | HarnessKind::PiRpc => config.harness.pi_model = Some(model),
            _ => config.harness.agy_model = Some(model),
        }
    }

    // Layer 1 Security Gate: refuse to boot on config security violation (e.g. admitter present)
    if let Err(err) = config.validate() {
        match err {
            ConfigError::SecurityPolicyViolation { server, rule } => {
                error!(
                    event = "SecurityPolicyViolation",
                    layer = "config_boot",
                    attempted_server = %server,
                    rule = %rule,
                    "refusing to start meridiand due to security policy violation"
                );
            }
            other => error!("invalid configuration: {other}"),
        }
        return ExitCode::from(78);
    }

    if cli.check_config {
        let skill_catalog =
            SkillRegistry::load(Some(&config.skills.skills_dir)).render_tier0_catalog_block();
        let prompt = load_system_prompt(
            config.system_prompt_file.as_deref(),
            config.system_prompt_max_bytes,
            &config.mcp.allowed_servers,
            Some(&skill_catalog),
            TIER0_MAX_TOKENS,
        );
        if prompt.state.is_check_failure() {
            error!(
                state = prompt.state.as_str(),
                system_prompt_file = prompt
                    .configured_path
                    .as_ref()
                    .map(|p| p.display().to_string()),
                reason = prompt
                    .warning
                    .as_deref()
                    .unwrap_or("invalid system_prompt_file"),
                "system_prompt_file check failed"
            );
            return ExitCode::from(78);
        }
        if prompt.state.is_check_warning() {
            warn!(
                state = prompt.state.as_str(),
                system_prompt_file = prompt
                    .configured_path
                    .as_ref()
                    .map(|p| p.display().to_string()),
                reason = prompt
                    .warning
                    .as_deref()
                    .unwrap_or("system_prompt_file missing or empty"),
                "system_prompt_file warning (runtime will fall back to built-in default)"
            );
        }

        let proactive_model = config.resolve_proactive_agy_model();
        info!(
            listen = %config.server.listen_addr,
            harness = config.harness.primary.as_str(),
            execution_mode = config.harness.execution_mode.as_str(),
            background_execution_mode = config.harness.background_execution_mode().map(|m| m.as_str()),
            proactive_agy_model = proactive_model.agy_model.as_deref(),
            proactive_agy_effort = proactive_model.agy_effort.as_deref(),
            system_prompt_file = prompt
                .configured_path
                .as_ref()
                .map(|p| p.display().to_string()),
            system_prompt_loaded = prompt.is_loaded(),
            system_prompt_bytes = prompt.bytes,
            system_prompt_estimated_tokens = prompt.estimated_tokens,
            tier0_tokens = prompt.tier0_tokens,
            tier0_max_tokens = prompt.tier0_max_tokens,
            allowed_mcp_servers = config.mcp.allowed_servers.len(),
            admitter_excluded = true,
            safety_contract_enforced = true,
            "configuration valid"
        );
        return ExitCode::SUCCESS;
    }

    let storage = match Storage::open(&config.data_dir) {
        Ok(s) => s,
        Err(e) => {
            error!(
                "failed to open SQLite WAL storage at {:?}: {e}",
                config.data_dir
            );
            return ExitCode::FAILURE;
        }
    };

    let mcp = match McpMuxClient::from_config(&config.mcp) {
        Ok(c) => c,
        Err(e) => {
            error!("failed to initialize read-only mcp-mux client: {e}");
            return ExitCode::from(78);
        }
    };

    let scrubber = Arc::new(SecretScrubber::new());
    let listen_addr = config.server.listen_addr.clone();
    let primary_harness = config.harness.primary;
    let execution_mode = config.harness.execution_mode;
    let background_execution_mode = config.harness.background_execution_mode();
    let read_only_mcp = config.mcp.read_only_mode;

    let runtime = match RuntimeHandle::spawn(config, storage, mcp, scrubber) {
        Ok(r) => r,
        Err(e) => {
            error!("failed to start meridian kernel runtime: {e}");
            return ExitCode::FAILURE;
        }
    };

    let app = build_router(AppState::new(runtime.clone()));
    let listener = match TcpListener::bind(&listen_addr).await {
        Ok(l) => l,
        Err(e) => {
            error!(addr = %listen_addr, "failed to bind loopback HTTP listener: {e}");
            runtime.shutdown().await;
            return ExitCode::FAILURE;
        }
    };

    let bound_addr = listener
        .local_addr()
        .map(|a| a.to_string())
        .unwrap_or(listen_addr);
    info!(
        listen = %bound_addr,
        primary_harness = primary_harness.as_str(),
        execution_mode = execution_mode.as_str(),
        background_execution_mode = background_execution_mode.map(|m| m.as_str()),
        read_only_mcp,
        "meridiand listening on loopback"
    );

    #[cfg(unix)]
    let sighup_task = {
        let sighup_runtime = runtime.clone();
        tokio::spawn(async move {
            if let Ok(mut sig) =
                tokio::signal::unix::signal(tokio::signal::unix::SignalKind::hangup())
            {
                while sig.recv().await.is_some() {
                    info!("SIGHUP received; reloading system_prompt_file between turns");
                    let _ = sighup_runtime.reload_system_prompt();
                }
            }
        })
    };

    let shutdown_runtime = runtime.clone();
    let server = axum::serve(
        listener,
        app.into_make_service_with_connect_info::<std::net::SocketAddr>(),
    )
    .with_graceful_shutdown(async move {
        wait_for_shutdown_signal().await;
        info!("shutdown signal received; draining meridiand");
        shutdown_runtime.shutdown().await;
    });

    let server_res = server.await;
    #[cfg(unix)]
    sighup_task.abort();

    if let Err(e) = server_res {
        error!("HTTP server error: {e}");
        return ExitCode::FAILURE;
    }

    info!("meridiand stopped cleanly");
    ExitCode::SUCCESS
}

fn load_config(explicit: Option<&std::path::Path>) -> Result<MeridianConfig, String> {
    let path = match explicit {
        Some(p) => Some(p.to_path_buf()),
        None => {
            let default_path = if let Ok(xdg) = std::env::var("XDG_CONFIG_HOME") {
                PathBuf::from(xdg).join("meridian/meridian.toml")
            } else if let Ok(home) = std::env::var("HOME") {
                PathBuf::from(home).join(".config/meridian/meridian.toml")
            } else {
                PathBuf::from("meridian.toml")
            };
            if default_path.exists() {
                Some(default_path)
            } else {
                None
            }
        }
    };

    match path {
        Some(p) => {
            let content =
                std::fs::read_to_string(&p).map_err(|e| format!("reading {}: {e}", p.display()))?;
            let mut cfg = toml::from_str::<MeridianConfig>(&content)
                .map_err(|e| format!("parsing {}: {e}", p.display()))?;
            cfg.expand_home_paths();
            Ok(cfg)
        }
        None => Ok(MeridianConfig::default()),
    }
}

fn parse_harness_flag(raw: &str) -> Option<HarnessKind> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "agy" | "agy_stream_json" | "agy-stream-json" => Some(HarnessKind::AgyStreamJson),
        "agy-acp" | "agy_acp" => Some(HarnessKind::AgyAcp),
        "pi" | "pi_json" | "pi-json" => Some(HarnessKind::PiJson),
        "pi-rpc" | "pi_rpc" => Some(HarnessKind::PiRpc),
        "mock" => Some(HarnessKind::Mock),
        _ => None,
    }
}

async fn wait_for_shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };

    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut sig) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            sig.recv().await;
        }
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {}
        _ = terminate => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn load_config_expands_tilde_in_skills_dir() {
        let home = std::env::var("HOME").expect("HOME must be set in test environment");
        let dir = tempdir().unwrap();
        let cfg_path = dir.path().join("meridian.toml");
        std::fs::write(
            &cfg_path,
            r#"
data_dir = "~/.local/share/meridian"
system_prompt_file = "~/.config/meridian/system-prompt.md"
system_prompt_max_bytes = 32768

[mcp]
token_path = "~/.local/state/mcp-mux/token"

[skills]
skills_dir = "~/.config/meridian/skills"
"#,
        )
        .unwrap();

        let cfg = load_config(Some(&cfg_path)).expect("load_config");
        assert_eq!(
            cfg.skills.skills_dir,
            PathBuf::from(&home).join(".config/meridian/skills")
        );
        assert_eq!(
            cfg.data_dir,
            PathBuf::from(&home).join(".local/share/meridian")
        );
        assert_eq!(
            cfg.mcp.token_path,
            PathBuf::from(&home).join(".local/state/mcp-mux/token")
        );
        assert_eq!(
            cfg.system_prompt_file,
            Some(PathBuf::from(&home).join(".config/meridian/system-prompt.md"))
        );
        assert_eq!(cfg.system_prompt_max_bytes, 32_768);
    }

    #[test]
    fn load_config_parses_proactive_agy_model_and_effort_from_toml() {
        let dir = tempdir().unwrap();
        let cfg_path = dir.path().join("meridian.toml");
        std::fs::write(
            &cfg_path,
            r#"
[harness]
agy_model = "gemini-4-neon-xhigh"
agy_effort = "xhigh"

[proactive]
timezone = "America/Toronto"
agy_model = "gemini-helium-medium"
agy_effort = "medium"
"#,
        )
        .unwrap();

        let cfg = load_config(Some(&cfg_path)).expect("load_config");
        assert!(cfg.validate().is_ok());
        assert_eq!(
            cfg.resolve_chat_agy_model().agy_model.as_deref(),
            Some("gemini-4-neon-xhigh")
        );
        assert_eq!(
            cfg.resolve_chat_agy_model().agy_effort.as_deref(),
            Some("xhigh")
        );
        assert_eq!(
            cfg.resolve_proactive_agy_model().agy_model.as_deref(),
            Some("gemini-helium-medium")
        );
        assert_eq!(
            cfg.resolve_proactive_agy_model().agy_effort.as_deref(),
            Some("medium")
        );

        let cfg_unset_path = dir.path().join("meridian-unset.toml");
        std::fs::write(
            &cfg_unset_path,
            r#"
[harness]
agy_model = "gemini-4-neon-xhigh"
agy_effort = "xhigh"

[proactive]
timezone = "America/Toronto"
"#,
        )
        .unwrap();
        let cfg_unset = load_config(Some(&cfg_unset_path)).expect("load_config unset");
        assert!(cfg_unset.validate().is_ok());
        assert_eq!(
            cfg_unset.resolve_proactive_agy_model().agy_model.as_deref(),
            Some("gemini-4-neon-xhigh")
        );
        assert_eq!(
            cfg_unset
                .resolve_proactive_agy_model()
                .agy_effort
                .as_deref(),
            Some("xhigh")
        );
        assert!(!cfg_unset.resolve_proactive_agy_model().override_active);
    }
}
