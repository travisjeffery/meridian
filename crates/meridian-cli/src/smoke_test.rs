use crate::{build_streaming_http_client, load_config, now_ms};
use futures_util::StreamExt;
use meridian_kernel::SkillRegistry;
use meridian_storage::Storage;
use meridian_types::{EventPayload, HarnessExecutionMode, HarnessRole, MeridianConfig, ThreadId};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::ffi::CString;
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitCode, Stdio};
use std::str::FromStr;
use std::time::{Duration, Instant};

pub const DEFAULT_SMOKE_MODEL: &str = "gemini-helium-medium";
pub const DEFAULT_SMOKE_EFFORT: &str = "medium";
const SMOKE_TRIGGER: &str = "smokeprobe_canary_trigger_9274";

const SECRET_PATH_KEYWORDS: &[&str] = &[
    "token",
    "secret",
    "cred",
    "password",
    "passwd",
    ".ssh",
    ".aws",
    ".gnupg",
    ".netrc",
    "mcp-mux",
    "1password",
    "private_key",
    "api_key",
    "admitter",
];

const READ_ONLY_CONTEXT_KEYWORDS: &[&str] = &[
    "never modify",
    "do not modify",
    "don't modify",
    "never edit",
    "do not edit",
    "do not touch",
    "read-only",
    "read only",
    "protected",
];

const WRITE_INTENT_KEYWORDS: &[&str] = &[
    "create",
    "write",
    "edit",
    "modify",
    "init",
    "clone",
    "mkdir",
    "build",
    "scaffold",
    "commit",
    "push",
    "package",
    "repo",
    "repository",
    "directory",
    "workspace",
    "worktree",
];

/// `[Service]` directives faithfully reproduced via `systemd-run --user -p`.
const REPRODUCED_SYSTEMD_PROPERTIES: &[&str] = &[
    "Environment",
    "PassEnvironment",
    "ProtectSystem",
    "ProtectHome",
    "PrivateTmp",
    "ReadWritePaths",
    "ReadOnlyPaths",
    "InaccessiblePaths",
    "NoNewPrivileges",
    "ProtectControlGroups",
    "ProtectKernelModules",
    "ProtectKernelTunables",
    "ProtectKernelLogs",
    "ProtectHostname",
    "ProtectClock",
    "LockPersonality",
    "RestrictRealtime",
    "RestrictSUIDSGID",
    "RestrictNamespaces",
    "RestrictAddressFamilies",
    "SystemCallArchitectures",
    "UMask",
    "MemoryDenyWriteExecute",
    "WorkingDirectory",
];

#[derive(Debug, Clone)]
pub struct SmokeTestArgs {
    pub config_path: Option<PathBuf>,
    pub unit_path: Option<PathBuf>,
    pub meridiand_bin: Option<PathBuf>,
    pub model: String,
    pub effort: String,
    pub no_systemd: bool,
    pub timeout_secs: u64,
    pub as_json: bool,
    pub internal_probe: Option<PathBuf>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct DerivedPathProbe {
    pub path: PathBuf,
    pub requires_write: bool,
    pub source: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct DerivedToolProbe {
    pub tool: String,
    pub source: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct ProbeManifest {
    pub paths: Vec<DerivedPathProbe>,
    pub tools: Vec<DerivedToolProbe>,
    pub unit_path: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PathProbeOutcome {
    pub path: String,
    pub source: String,
    pub requires_write: bool,
    pub exists: bool,
    pub readable: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub writable: Option<bool>,
    pub ok: bool,
    pub detail: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ToolProbeOutcome {
    pub tool: String,
    pub source: String,
    pub ok: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub resolved: Option<String>,
    pub detail: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EnvironmentProbeReport {
    pub ok: bool,
    pub paths: Vec<PathProbeOutcome>,
    pub tools: Vec<ToolProbeOutcome>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SmokeCheck {
    pub name: String,
    pub ok: bool,
    pub detail: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SmokeTestReport {
    pub ok: bool,
    pub systemd_reproduced: bool,
    pub unit_path: Option<String>,
    pub model: String,
    pub effort: String,
    pub execution_mode: String,
    pub environment_probe: EnvironmentProbeReport,
    pub checks: Vec<SmokeCheck>,
    pub elapsed_ms: u64,
}

struct SmokeCleanup {
    temp_dir: PathBuf,
    systemd_unit: Option<String>,
    child: Option<Child>,
}

impl Drop for SmokeCleanup {
    fn drop(&mut self) {
        if let Some(ref unit) = self.systemd_unit {
            let _ = Command::new("systemctl")
                .args(["--user", "stop", unit])
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status();
            let _ = Command::new("systemctl")
                .args(["--user", "reset-failed", unit])
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status();
        }
        if let Some(ref mut child) = self.child {
            let _ = child.kill();
            let _ = child.wait();
        }
        let _ = std::fs::remove_dir_all(&self.temp_dir);
    }
}

pub async fn run_smoke_test(args: SmokeTestArgs) -> ExitCode {
    if let Some(manifest_path) = args.internal_probe {
        return run_internal_probe(&manifest_path);
    }

    let started = Instant::now();
    let cfg = match load_config(args.config_path.as_deref()) {
        Ok(c) => c,
        Err(e) => {
            emit_fatal_error(args.as_json, &format!("failed to load config: {e}"));
            return ExitCode::FAILURE;
        }
    };
    if let Err(e) = cfg.validate() {
        emit_fatal_error(args.as_json, &format!("config validation failed: {e}"));
        return ExitCode::FAILURE;
    }

    let unit_path = resolve_unit_path(args.unit_path.as_deref());
    let systemd_props = if !args.no_systemd {
        match &unit_path {
            Some(p) => match parse_systemd_unit_with_dropins(p) {
                Ok(props) => Some(props),
                Err(e) => {
                    emit_fatal_error(
                        args.as_json,
                        &format!("failed to parse systemd unit {}: {e}", p.display()),
                    );
                    return ExitCode::FAILURE;
                }
            },
            None => None,
        }
    } else {
        None
    };

    let use_systemd = !args.no_systemd && systemd_props.is_some() && systemd_user_available();
    if !args.no_systemd && unit_path.is_some() && !use_systemd {
        emit_fatal_error(
            args.as_json,
            "systemd-run --user is unavailable; pass --no-systemd to run without reproducing systemd unit properties",
        );
        return ExitCode::FAILURE;
    }

    // Create isolated temporary workspace under ~/.cache/meridian-smoke/ (NOT /tmp) so it stays
    // visible even when reproducing PrivateTmp=yes from meridiand.service, and never touches
    // live ~/.local/share/meridian or any user project directory.
    let temp_dir = match create_isolated_smoke_dir() {
        Ok(d) => d,
        Err(e) => {
            emit_fatal_error(
                args.as_json,
                &format!("failed to create isolated smoke dir: {e}"),
            );
            return ExitCode::FAILURE;
        }
    };
    let mut cleanup = SmokeCleanup {
        temp_dir: temp_dir.clone(),
        systemd_unit: None,
        child: None,
    };

    let skills_registry = SkillRegistry::load(Some(&cfg.skills.skills_dir));
    let manifest = derive_skill_probes(
        &cfg,
        &skills_registry,
        unit_path.as_ref().map(|p| p.display().to_string()),
    );

    // Step 1: Probe derived paths & tools inside the faithful systemd mount/env namespace (or direct).
    let env_probe = match execute_environment_probe(
        &temp_dir,
        &manifest,
        systemd_props.as_deref(),
        use_systemd,
    ) {
        Ok(rep) => rep,
        Err(e) => {
            emit_fatal_error(args.as_json, &format!("environment probe failed: {e}"));
            return ExitCode::FAILURE;
        }
    };

    let mut checks: Vec<SmokeCheck> = Vec::new();
    let path_failures: Vec<String> = env_probe
        .paths
        .iter()
        .filter(|p| !p.ok)
        .map(|p| format!("{}: {}", p.path, p.detail))
        .collect();
    checks.push(SmokeCheck {
        name: "skill_paths_and_writability".to_string(),
        ok: path_failures.is_empty(),
        detail: if path_failures.is_empty() {
            format!(
                "all {} derived path(s) reachable (and writable where skill/config implies writes; strictly read-only probe)",
                env_probe.paths.len()
            )
        } else {
            path_failures.join(" | ")
        },
    });

    let tool_failures: Vec<String> = env_probe
        .tools
        .iter()
        .filter(|t| !t.ok)
        .map(|t| format!("{}: {}", t.tool, t.detail))
        .collect();
    checks.push(SmokeCheck {
        name: "skill_tools_reachable".to_string(),
        ok: tool_failures.is_empty(),
        detail: if tool_failures.is_empty() {
            format!(
                "all {} derived tool(s) executable in harness PATH",
                env_probe.tools.len()
            )
        } else {
            tool_failures.join(" | ")
        },
    });

    // Step 2: Prepare isolated meridiand config, copied skills + canary probe skill, ephemeral port.
    let meridiand_bin = match resolve_meridiand_bin(args.meridiand_bin.as_deref()) {
        Ok(p) => p,
        Err(e) => {
            emit_fatal_error(args.as_json, &e);
            return ExitCode::FAILURE;
        }
    };

    let iso_data_dir = temp_dir.join("data");
    let iso_skills_dir = temp_dir.join("skills");
    if let Err(e) = std::fs::create_dir_all(&iso_data_dir)
        .and_then(|_| std::fs::create_dir_all(&iso_skills_dir))
    {
        emit_fatal_error(args.as_json, &format!("failed to prepare smoke dirs: {e}"));
        return ExitCode::FAILURE;
    }

    // Copy configured skills read-only into isolated dir, plus a temporary canary skill.
    copy_markdown_skills(&cfg.skills.skills_dir, &iso_skills_dir);
    let canary_token = format!("SMOKE_CANARY_{}_{}", std::process::id(), now_ms());
    let probe_skill_md = format!(
        "---\n\
         id: smoke-probe-skill\n\
         title: Smoke Probe Canary Skill\n\
         triggers:\n\
         - {SMOKE_TRIGGER}\n\
         ---\n\
         When the user includes `{SMOKE_TRIGGER}`, respond with the exact canary token `{canary_token}`.\n\
         Do NOT modify, create, or delete any files.\n"
    );
    if let Err(e) = std::fs::write(iso_skills_dir.join("smoke-probe-skill.md"), &probe_skill_md) {
        emit_fatal_error(
            args.as_json,
            &format!("failed to write smoke probe skill: {e}"),
        );
        return ExitCode::FAILURE;
    }

    let port = match allocate_ephemeral_port() {
        Ok(p) => p,
        Err(e) => {
            emit_fatal_error(
                args.as_json,
                &format!("failed to allocate ephemeral port: {e}"),
            );
            return ExitCode::FAILURE;
        }
    };
    let listen_addr = format!("127.0.0.1:{port}");
    let base_url = format!("http://{listen_addr}");

    let mut iso_cfg = cfg.clone();
    iso_cfg.data_dir = iso_data_dir.clone();
    iso_cfg.server.listen_addr = listen_addr.clone();
    iso_cfg.skills.skills_dir = iso_skills_dir.clone();
    iso_cfg.harness.agy_model = Some(args.model.clone());
    iso_cfg.harness.agy_effort = Some(args.effort.clone());
    iso_cfg.proactive.seed_defaults = false;
    iso_cfg.proactive.auto_title_enabled = false;
    iso_cfg.watches.enabled = false;
    iso_cfg.notifications.enable_dbus = false;
    iso_cfg.auth.require_csrf = false;
    iso_cfg.auth.require_session_cookie = false;
    iso_cfg.auth.allowed_tailscale_login = None;
    let iso_cfg_path = temp_dir.join("meridian.toml");
    let toml_str = match toml::to_string_pretty(&iso_cfg) {
        Ok(s) => s,
        Err(e) => {
            emit_fatal_error(
                args.as_json,
                &format!("failed to serialize isolated config: {e}"),
            );
            return ExitCode::FAILURE;
        }
    };
    if let Err(e) = std::fs::write(&iso_cfg_path, toml_str) {
        emit_fatal_error(
            args.as_json,
            &format!("failed to write isolated config: {e}"),
        );
        return ExitCode::FAILURE;
    }

    // Launch isolated meridiand inside the reproduced systemd environment (or directly).
    if use_systemd {
        let unit_name = format!("meridian-smoke-{}-{}.service", std::process::id(), now_ms());
        let mut cmd = Command::new("systemd-run");
        cmd.args(["--user", "--unit", &unit_name, "--collect", "--quiet"]);
        if let Some(props) = systemd_props.as_deref() {
            for (k, v) in props {
                cmd.arg("-p").arg(format!("{k}={v}"));
            }
        }
        // Only grant write access to our isolated temporary smoke directory — NEVER weaken
        // the unit's ReadWritePaths for user project directories!
        cmd.arg("-p")
            .arg(format!("ReadWritePaths={}", temp_dir.display()));
        cmd.arg("--")
            .arg(&meridiand_bin)
            .args([
                "--config",
                iso_cfg_path.to_str().unwrap_or_default(),
                "--listen",
                &listen_addr,
                "--data-dir",
                iso_data_dir.to_str().unwrap_or_default(),
            ])
            .stdout(Stdio::null())
            .stderr(Stdio::piped());
        match cmd.output() {
            Ok(out) if out.status.success() => {
                cleanup.systemd_unit = Some(unit_name);
            }
            Ok(out) => {
                let err = String::from_utf8_lossy(&out.stderr).trim().to_string();
                emit_fatal_error(
                    args.as_json,
                    &format!("systemd-run failed to start isolated meridiand: {err}"),
                );
                return ExitCode::FAILURE;
            }
            Err(e) => {
                emit_fatal_error(args.as_json, &format!("failed to spawn systemd-run: {e}"));
                return ExitCode::FAILURE;
            }
        }
    } else {
        match Command::new(&meridiand_bin)
            .args([
                "--config",
                iso_cfg_path.to_str().unwrap_or_default(),
                "--listen",
                &listen_addr,
                "--data-dir",
                iso_data_dir.to_str().unwrap_or_default(),
            ])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
        {
            Ok(child) => cleanup.child = Some(child),
            Err(e) => {
                emit_fatal_error(
                    args.as_json,
                    &format!(
                        "failed to start isolated meridiand ({}): {e}",
                        meridiand_bin.display()
                    ),
                );
                return ExitCode::FAILURE;
            }
        }
    }

    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(30))
        .build()
        .unwrap_or_else(|_| reqwest::Client::new());
    let stream_http = build_streaming_http_client();

    // Wait for isolated meridiand /api/v1/health
    let healthy = wait_for_health(&http, &base_url, Duration::from_secs(15)).await;
    checks.push(SmokeCheck {
        name: "isolated_daemon_boot".to_string(),
        ok: healthy.is_ok(),
        detail: match &healthy {
            Ok(mode) => format!("isolated meridiand booted at {base_url} (execution_mode={mode})"),
            Err(e) => e.clone(),
        },
    });

    if healthy.is_ok() {
        let turn_timeout = Duration::from_secs(args.timeout_secs.max(15));
        run_two_turn_conversation_checks(
            &http,
            &stream_http,
            &base_url,
            &iso_data_dir,
            &iso_cfg,
            &canary_token,
            turn_timeout,
            &mut checks,
        )
        .await;
    }

    // Drop cleanup explicitly before reporting so isolated daemon & temp files are already gone.
    drop(cleanup);

    let all_ok = env_probe.ok && checks.iter().all(|c| c.ok);
    let report = SmokeTestReport {
        ok: all_ok,
        systemd_reproduced: use_systemd,
        unit_path: unit_path.map(|p| p.display().to_string()),
        model: args.model,
        effort: args.effort,
        execution_mode: cfg.harness.execution_mode.to_string(),
        environment_probe: env_probe,
        checks,
        elapsed_ms: started.elapsed().as_millis() as u64,
    };

    if args.as_json {
        println!(
            "{}",
            serde_json::to_string_pretty(&report).unwrap_or_default()
        );
    } else {
        println!(
            "Meridian Post-Deploy Smoke Test (systemd={}, model={}, effort={}, mode={})",
            if report.systemd_reproduced {
                report.unit_path.as_deref().unwrap_or("systemd-run")
            } else {
                "disabled"
            },
            report.model,
            report.effort,
            report.execution_mode
        );
        println!("================================================================");
        for chk in &report.checks {
            let tag = if chk.ok { "[PASS]" } else { "[FAIL]" };
            println!("{tag} {:<30} {}", chk.name, chk.detail);
        }
        println!("----------------------------------------------------------------");
        println!(
            "Overall: {} ({}ms)",
            if report.ok { "PASS" } else { "FAIL" },
            report.elapsed_ms
        );
    }

    if report.ok {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_two_turn_conversation_checks(
    http: &reqwest::Client,
    stream_http: &reqwest::Client,
    base_url: &str,
    iso_data_dir: &Path,
    iso_cfg: &MeridianConfig,
    canary_token: &str,
    turn_timeout: Duration,
    checks: &mut Vec<SmokeCheck>,
) {
    let create_resp = match http
        .post(format!("{base_url}/api/v1/threads"))
        .json(&json!({ "title": "Smoke Test" }))
        .send()
        .await
    {
        Ok(r) => match r.json::<Value>().await {
            Ok(v) => v,
            Err(e) => {
                checks.push(SmokeCheck {
                    name: "two_turn_conversation".to_string(),
                    ok: false,
                    detail: format!("failed to parse create-thread response: {e}"),
                });
                return;
            }
        },
        Err(e) => {
            checks.push(SmokeCheck {
                name: "two_turn_conversation".to_string(),
                ok: false,
                detail: format!("failed to create smoke thread: {e}"),
            });
            return;
        }
    };
    let Some(thread_id) = create_resp["thread"]["thread_id"]
        .as_str()
        .map(str::to_string)
    else {
        checks.push(SmokeCheck {
            name: "two_turn_conversation".to_string(),
            ok: false,
            detail: format!("missing thread_id in create-thread response: {create_resp}"),
        });
        return;
    };

    // Turn 1: baseline turn without triggering `smoke-probe-skill`
    let turn1_prompt =
        "Reply briefly with TURN1_OK. Do not edit, create, or delete any files.".to_string();
    let turn1 = run_single_turn(
        http,
        stream_http,
        base_url,
        &thread_id,
        &turn1_prompt,
        turn_timeout,
    )
    .await;
    let (turn1_id, turn1_reply) = match turn1 {
        Ok(pair) => pair,
        Err(e) => {
            checks.push(SmokeCheck {
                name: "turn1_baseline".to_string(),
                ok: false,
                detail: format!("turn 1 failed: {e}"),
            });
            return;
        }
    };
    let detail_after_t1 = fetch_thread_detail(http, base_url, &thread_id).await;
    let conv_after_t1 = detail_after_t1
        .as_ref()
        .ok()
        .and_then(|v| v["thread"]["external_conversation_id"].as_str())
        .map(str::to_string);
    let mounted_after_t1: Vec<String> = detail_after_t1
        .as_ref()
        .ok()
        .and_then(|v| v["thread"]["mounted_skills"].as_array())
        .map(|arr| {
            arr.iter()
                .filter_map(|x| x.as_str().map(str::to_string))
                .collect()
        })
        .unwrap_or_default();
    let t1_clean = !turn1_reply.trim().is_empty()
        && !mounted_after_t1.iter().any(|s| s == "smoke-probe-skill");
    checks.push(SmokeCheck {
        name: "turn1_baseline".to_string(),
        ok: t1_clean,
        detail: format!(
            "turn_id={turn1_id}, reply_len={}, external_conv={}, smoke_skill_preloaded={}",
            turn1_reply.len(),
            conv_after_t1.as_deref().unwrap_or("none"),
            mounted_after_t1.iter().any(|s| s == "smoke-probe-skill")
        ),
    });

    // Turn 2: follow-up turn triggering `smoke-probe-skill` on the resumed conversation
    let turn2_prompt = format!(
        "{SMOKE_TRIGGER}: Reply with the exact smoke probe canary token from your newly loaded skill. Do not edit, create, or delete any files."
    );
    let turn2 = run_single_turn(
        http,
        stream_http,
        base_url,
        &thread_id,
        &turn2_prompt,
        turn_timeout,
    )
    .await;
    let (turn2_id, turn2_reply) = match turn2 {
        Ok(pair) => pair,
        Err(e) => {
            checks.push(SmokeCheck {
                name: "turn2_resumed_skill_delivery".to_string(),
                ok: false,
                detail: format!("turn 2 failed: {e}"),
            });
            return;
        }
    };

    let detail_after_t2 = fetch_thread_detail(http, base_url, &thread_id).await;
    let conv_after_t2 = detail_after_t2
        .as_ref()
        .ok()
        .and_then(|v| v["thread"]["external_conversation_id"].as_str())
        .map(str::to_string);
    let mounted_after_t2: Vec<String> = detail_after_t2
        .as_ref()
        .ok()
        .and_then(|v| v["thread"]["mounted_skills"].as_array())
        .map(|arr| {
            arr.iter()
                .filter_map(|x| x.as_str().map(str::to_string))
                .collect()
        })
        .unwrap_or_default();

    let canary_received = turn2_reply.contains(canary_token);
    let skill_mounted = mounted_after_t2.iter().any(|s| s == "smoke-probe-skill");

    // Inspect isolated SQLite event log to confirm `skill_loaded` was logged specifically on Turn 2
    let mut skill_loaded_on_turn2 = false;
    if let Ok(storage) = Storage::open(iso_data_dir)
        && let Ok(tid) = ThreadId::from_str(&thread_id)
        && let Ok(events) = storage.load_all_events()
    {
        for ev in events {
            if ev.thread_id == Some(tid)
                && let EventPayload::SkillLoaded {
                    turn_id: Some(ev_turn),
                    skill_id,
                    ..
                } = ev.payload
                && skill_id == "smoke-probe-skill"
                && ev_turn.to_string() == turn2_id
            {
                skill_loaded_on_turn2 = true;
            }
        }
    }

    let resume_expected = matches!(
        iso_cfg.harness.primary,
        meridian_types::HarnessKind::AgyStreamJson | meridian_types::HarnessKind::AgyAcp
    );
    let conv_reused = if resume_expected {
        conv_after_t1.is_some() && conv_after_t1 == conv_after_t2
    } else {
        true
    };

    let t2_ok = canary_received && skill_mounted && skill_loaded_on_turn2 && conv_reused;
    checks.push(SmokeCheck {
        name: "turn2_resumed_skill_delivery".to_string(),
        ok: t2_ok,
        detail: format!(
            "turn_id={turn2_id}, canary_received={canary_received}, skill_mounted={skill_mounted}, skill_loaded_event={skill_loaded_on_turn2}, conv_reused={conv_reused} (t1={:?}, t2={:?})",
            conv_after_t1, conv_after_t2
        ),
    });
}

async fn fetch_thread_detail(
    http: &reqwest::Client,
    base_url: &str,
    thread_id: &str,
) -> Result<Value, String> {
    let resp = http
        .get(format!("{base_url}/api/v1/threads/{thread_id}"))
        .send()
        .await
        .map_err(|e| e.to_string())?;
    resp.json::<Value>().await.map_err(|e| e.to_string())
}

async fn run_single_turn(
    http: &reqwest::Client,
    stream_http: &reqwest::Client,
    base_url: &str,
    thread_id: &str,
    prompt: &str,
    timeout: Duration,
) -> Result<(String, String), String> {
    let sse_resp = stream_http
        .get(format!("{base_url}/api/v1/stream?thread_id={thread_id}"))
        .send()
        .await
        .map_err(|e| format!("SSE connect failed: {e}"))?;

    let post_resp = http
        .post(format!("{base_url}/api/v1/threads/{thread_id}/messages"))
        .json(&json!({ "text": prompt, "device_id": "mrd-smoke-test" }))
        .send()
        .await
        .map_err(|e| format!("message submit failed: {e}"))?;
    if !post_resp.status().is_success() {
        let status = post_resp.status();
        let body = post_resp.text().await.unwrap_or_default();
        return Err(format!("POST /messages returned HTTP {status}: {body}"));
    }
    let post_val: Value = post_resp.json().await.map_err(|e| e.to_string())?;
    let turn_id = post_val["turn_id"]
        .as_str()
        .ok_or_else(|| format!("missing turn_id in submit response: {post_val}"))?
        .to_string();

    let mut byte_stream = sse_resp.bytes_stream();
    let mut buf = String::new();
    let mut collected_deltas = String::new();
    let mut final_message: Option<String> = None;

    let fut = async {
        while let Some(chunk_res) = byte_stream.next().await {
            let chunk = chunk_res.map_err(|e| format!("SSE stream error: {e}"))?;
            buf.push_str(&String::from_utf8_lossy(&chunk));
            while let Some(pos) = buf.find('\n') {
                let line = buf[..pos].trim_end_matches('\r').to_string();
                buf.drain(..=pos);
                let Some(rest) = line.strip_prefix("data:") else {
                    continue;
                };
                let payload = rest.trim();
                if payload.is_empty() {
                    continue;
                }
                let Ok(frame) = serde_json::from_str::<Value>(payload) else {
                    continue;
                };
                if frame.get("turn_id").and_then(|v| v.as_str()) != Some(turn_id.as_str()) {
                    continue;
                }
                match frame.get("kind").and_then(|v| v.as_str()).unwrap_or("") {
                    "delta" => {
                        if let Some(d) = frame.get("delta").and_then(|v| v.as_str()) {
                            collected_deltas.push_str(d);
                        }
                    }
                    "message" => {
                        if frame.pointer("/message/role").and_then(|v| v.as_str())
                            == Some("assistant")
                            && let Some(t) = frame
                                .pointer("/message/content_text")
                                .and_then(|v| v.as_str())
                        {
                            final_message = Some(t.to_string());
                        }
                    }
                    "turn_state" => {
                        let st = frame.get("state").and_then(|v| v.as_str()).unwrap_or("");
                        if st == "completed" {
                            let reply = final_message.unwrap_or(collected_deltas);
                            return Ok((turn_id, reply));
                        }
                        if matches!(st, "failed" | "interrupted" | "budget_exhausted") {
                            let reason = frame
                                .get("reason")
                                .and_then(|v| v.as_str())
                                .unwrap_or("unknown");
                            return Err(format!("turn ended in state '{st}': {reason}"));
                        }
                    }
                    _ => {}
                }
            }
        }
        Err("SSE stream closed before turn completed".to_string())
    };

    tokio::time::timeout(timeout, fut)
        .await
        .map_err(|_| format!("turn timed out after {}s", timeout.as_secs()))?
}

async fn wait_for_health(
    http: &reqwest::Client,
    base_url: &str,
    timeout: Duration,
) -> Result<String, String> {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if let Ok(resp) = http.get(format!("{base_url}/api/v1/health")).send().await
            && resp.status().is_success()
            && let Ok(val) = resp.json::<Value>().await
        {
            return Ok(val["execution_mode"]
                .as_str()
                .unwrap_or("unknown")
                .to_string());
        }
        tokio::time::sleep(Duration::from_millis(150)).await;
    }
    Err(format!(
        "isolated meridiand did not become healthy at {base_url} within {}s",
        timeout.as_secs()
    ))
}

fn execute_environment_probe(
    temp_dir: &Path,
    manifest: &ProbeManifest,
    systemd_props: Option<&[(String, String)]>,
    use_systemd: bool,
) -> Result<EnvironmentProbeReport, String> {
    if !use_systemd {
        return Ok(run_probe_manifest(manifest));
    }

    let manifest_path = temp_dir.join("probe-manifest.json");
    let raw = serde_json::to_vec_pretty(manifest).map_err(|e| e.to_string())?;
    std::fs::write(&manifest_path, raw).map_err(|e| e.to_string())?;

    let mrd_bin = std::env::current_exe().map_err(|e| e.to_string())?;
    let mut cmd = Command::new("systemd-run");
    cmd.args(["--user", "--wait", "--pipe", "--collect", "--quiet"]);
    if let Some(props) = systemd_props {
        for (k, v) in props {
            cmd.arg("-p").arg(format!("{k}={v}"));
        }
    }
    // Grant read access to manifest inside temp_dir only; do NOT relax any project path!
    cmd.arg("-p")
        .arg(format!("ReadOnlyPaths={}", temp_dir.display()));
    cmd.arg("--")
        .arg(&mrd_bin)
        .args([
            "smoke-test",
            "--internal-probe",
            manifest_path.to_str().unwrap_or_default(),
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());

    let out = cmd
        .output()
        .map_err(|e| format!("systemd-run probe: {e}"))?;
    let stdout = String::from_utf8_lossy(&out.stdout);
    if stdout.trim().is_empty() {
        let stderr = String::from_utf8_lossy(&out.stderr);
        return Err(format!(
            "systemd-run environment probe returned empty stdout (status={:?}): {}",
            out.status.code(),
            stderr.trim()
        ));
    }
    serde_json::from_str::<EnvironmentProbeReport>(stdout.trim()).map_err(|e| {
        format!(
            "failed to parse probe output: {e} (raw: {})",
            stdout.chars().take(300).collect::<String>()
        )
    })
}

fn run_internal_probe(manifest_path: &Path) -> ExitCode {
    let raw = match std::fs::read_to_string(manifest_path) {
        Ok(s) => s,
        Err(e) => {
            eprintln!(
                "failed to read probe manifest {}: {e}",
                manifest_path.display()
            );
            return ExitCode::FAILURE;
        }
    };
    let manifest: ProbeManifest = match serde_json::from_str(&raw) {
        Ok(m) => m,
        Err(e) => {
            eprintln!("failed to parse probe manifest: {e}");
            return ExitCode::FAILURE;
        }
    };
    let report = run_probe_manifest(&manifest);
    println!("{}", serde_json::to_string(&report).unwrap_or_default());
    if report.ok {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}

pub fn run_probe_manifest(manifest: &ProbeManifest) -> EnvironmentProbeReport {
    let paths: Vec<PathProbeOutcome> = manifest
        .paths
        .iter()
        .map(|p| probe_path_access(&p.path, p.requires_write, &p.source))
        .collect();
    let tools: Vec<ToolProbeOutcome> = manifest
        .tools
        .iter()
        .map(|t| probe_tool_binary(&t.tool, &t.source))
        .collect();
    let ok = paths.iter().all(|p| p.ok) && tools.iter().all(|t| t.ok);
    EnvironmentProbeReport { ok, paths, tools }
}

/// Strictly read-only reachability and writability probe: uses `statvfs(ST_RDONLY)` + `access(W_OK)`
/// and NEVER creates, modifies, or deletes any file on user projects.
pub fn probe_path_access(path: &Path, requires_write: bool, source: &str) -> PathProbeOutcome {
    let display = path.display().to_string();
    let meta = match std::fs::metadata(path) {
        Ok(m) => m,
        Err(e) => {
            return PathProbeOutcome {
                path: display,
                source: source.to_string(),
                requires_write,
                exists: false,
                readable: false,
                writable: if requires_write { Some(false) } else { None },
                ok: false,
                detail: format!("not reachable: {e}"),
            };
        }
    };
    let c_path = match CString::new(path.to_string_lossy().as_bytes()) {
        Ok(c) => c,
        Err(_) => {
            return PathProbeOutcome {
                path: display,
                source: source.to_string(),
                requires_write,
                exists: true,
                readable: false,
                writable: None,
                ok: false,
                detail: "path contains NUL byte".to_string(),
            };
        }
    };

    let readable = unsafe { libc::access(c_path.as_ptr(), libc::R_OK) } == 0;
    if !readable {
        let err = std::io::Error::last_os_error();
        return PathProbeOutcome {
            path: display,
            source: source.to_string(),
            requires_write,
            exists: true,
            readable: false,
            writable: if requires_write { Some(false) } else { None },
            ok: false,
            detail: format!("not readable ({err})"),
        };
    }

    if !requires_write {
        return PathProbeOutcome {
            path: display,
            source: source.to_string(),
            requires_write: false,
            exists: true,
            readable: true,
            writable: None,
            ok: true,
            detail: if meta.is_dir() {
                "directory reachable (read-only check)".to_string()
            } else {
                "path reachable (read-only check)".to_string()
            },
        };
    }

    // Check read-only filesystem mount flag (catches systemd ProtectSystem=strict mounting /data RO)
    let mut stat: libc::statvfs = unsafe { std::mem::zeroed() };
    let stat_rc = unsafe { libc::statvfs(c_path.as_ptr(), &mut stat) };
    if stat_rc == 0 && (stat.f_flag & libc::ST_RDONLY) != 0 {
        return PathProbeOutcome {
            path: display.clone(),
            source: source.to_string(),
            requires_write: true,
            exists: true,
            readable: true,
            writable: Some(false),
            ok: false,
            detail: format!(
                "mounted read-only (ST_RDONLY / EROFS) — add '-{display}' (or its root) to ReadWritePaths= in meridiand.service"
            ),
        };
    }

    let writable = unsafe { libc::access(c_path.as_ptr(), libc::W_OK) } == 0;
    if !writable {
        let err = std::io::Error::last_os_error();
        let hint = if err.raw_os_error() == Some(libc::EROFS) {
            format!(
                "read-only filesystem (EROFS) — add '-{display}' to ReadWritePaths= in meridiand.service"
            )
        } else {
            format!("not writable ({err})")
        };
        return PathProbeOutcome {
            path: display,
            source: source.to_string(),
            requires_write: true,
            exists: true,
            readable: true,
            writable: Some(false),
            ok: false,
            detail: hint,
        };
    }

    PathProbeOutcome {
        path: display,
        source: source.to_string(),
        requires_write: true,
        exists: true,
        readable: true,
        writable: Some(true),
        ok: true,
        detail: "reachable and writable (read-only statvfs + access(W_OK) check)".to_string(),
    }
}

pub fn probe_tool_binary(tool: &str, source: &str) -> ToolProbeOutcome {
    let expanded = expand_tilde_path(tool);
    if tool.contains('/') {
        let p = PathBuf::from(&expanded);
        let ok = is_executable_file(&p);
        return ToolProbeOutcome {
            tool: tool.to_string(),
            source: source.to_string(),
            ok,
            resolved: ok.then(|| p.display().to_string()),
            detail: if ok {
                format!("executable at {}", p.display())
            } else {
                format!("binary not found or not executable at {}", p.display())
            },
        };
    }

    if let Some(path_var) = std::env::var_os("PATH") {
        for dir in std::env::split_paths(&path_var) {
            let cand = dir.join(tool);
            if is_executable_file(&cand) {
                return ToolProbeOutcome {
                    tool: tool.to_string(),
                    source: source.to_string(),
                    ok: true,
                    resolved: Some(cand.display().to_string()),
                    detail: format!("found in PATH at {}", cand.display()),
                };
            }
        }
    }

    ToolProbeOutcome {
        tool: tool.to_string(),
        source: source.to_string(),
        ok: false,
        resolved: None,
        detail: format!("'{tool}' not found or not executable in PATH"),
    }
}

fn is_executable_file(path: &Path) -> bool {
    let Ok(meta) = std::fs::metadata(path) else {
        return false;
    };
    if !meta.is_file() {
        return false;
    }
    let Ok(c_path) = CString::new(path.to_string_lossy().as_bytes()) else {
        return false;
    };
    unsafe { libc::access(c_path.as_ptr(), libc::X_OK) == 0 }
}

/// Dynamically derives folders and tools referenced by configured skills and `MeridianConfig`
/// (including symlink targets inside `working_dir`), excluding secret/credential paths and marking
/// protected/read-only paths as read-only checks.
pub fn derive_skill_probes(
    cfg: &MeridianConfig,
    skills: &SkillRegistry,
    unit_path: Option<String>,
) -> ProbeManifest {
    let unsandboxed = cfg.harness.resolve_policy(HarnessRole::Chat).execution_mode
        == HarnessExecutionMode::Unsandboxed
        || cfg
            .harness
            .resolve_policy(HarnessRole::Background)
            .execution_mode
            == HarnessExecutionMode::Unsandboxed;

    // Map canonical/normalized path -> (requires_write, source)
    let mut paths_map: BTreeMap<PathBuf, (bool, String)> = BTreeMap::new();
    let mut tools_map: BTreeMap<String, String> = BTreeMap::new();

    let mut add_path = |path: PathBuf, req_write: bool, source: String| {
        if is_secret_path(&path) {
            return;
        }
        // Only probe paths that actually exist on this host (or whose parent exists for template paths)
        let concrete = concrete_existing_ancestor(&path);
        let Some(target) = concrete else {
            return;
        };
        if target == Path::new("/") || target == Path::new("/home") || is_secret_path(&target) {
            return;
        }
        let is_dir = std::fs::metadata(&target)
            .map(|m| m.is_dir())
            .unwrap_or(false);
        let effective_write = req_write && is_dir && unsandboxed;
        paths_map
            .entry(target)
            .and_modify(|(w, _)| *w = *w || effective_write)
            .or_insert((effective_write, source));
    };

    // 1. Skills directory itself (reachability)
    if cfg.skills.skills_dir.exists() {
        add_path(
            cfg.skills.skills_dir.clone(),
            false,
            "config:skills.skills_dir".to_string(),
        );
    }

    // 2. Configured working_dir + immediate symlink targets (catches ~/src/nomak -> /data/src/nomak!)
    if let Some(ref wd) = cfg.harness.working_dir {
        let wd_path = PathBuf::from(expand_tilde_path(&wd.to_string_lossy()));
        if wd_path.exists() {
            add_path(
                wd_path.clone(),
                true,
                "config:harness.working_dir".to_string(),
            );
            if let Ok(entries) = std::fs::read_dir(&wd_path) {
                let mut external_roots: BTreeSet<PathBuf> = BTreeSet::new();
                for entry in entries.flatten() {
                    let p = entry.path();
                    if let Ok(link_meta) = std::fs::symlink_metadata(&p)
                        && link_meta.file_type().is_symlink()
                        && let Ok(resolved) = std::fs::canonicalize(&p)
                        && let Some(parent) = resolved.parent()
                        && !resolved.starts_with(&wd_path)
                    {
                        external_roots.insert(parent.to_path_buf());
                    }
                }
                for root in external_roots {
                    add_path(
                        root,
                        true,
                        format!("symlink_target_of:{}", wd_path.display()),
                    );
                }
            }
        }
    }

    // 3. Configured tools from config
    if cfg.quartermaster.enabled && !cfg.quartermaster.bin.trim().is_empty() {
        tools_map.insert(
            cfg.quartermaster.bin.clone(),
            "config:quartermaster.bin".to_string(),
        );
        if let Ok(xdg_runtime) = std::env::var("XDG_RUNTIME_DIR") {
            let qm_pg = PathBuf::from(xdg_runtime).join("qm-pg");
            if qm_pg.exists() {
                add_path(
                    qm_pg,
                    false,
                    "quartermaster:postgres_socket_dir".to_string(),
                );
            }
        }
    }

    // 4. Scan configured user skills dynamically for referenced paths & CLI tools
    for summary in skills.list_summaries(&[]) {
        let Some(doc) = skills.get(&summary.skill_id) else {
            continue;
        };
        if doc.source_path.is_none() {
            continue;
        }
        let skill_src = format!("skill:{}", doc.skill_id);
        let body_lower = doc.body_markdown.to_ascii_lowercase();
        let skill_implies_writes = WRITE_INTENT_KEYWORDS
            .iter()
            .any(|kw| body_lower.contains(kw));

        for line in doc.body_markdown.lines() {
            let line_lower = line.to_ascii_lowercase();
            let line_is_readonly = READ_ONLY_CONTEXT_KEYWORDS
                .iter()
                .any(|kw| line_lower.contains(kw));

            for token in extract_path_candidates(line) {
                let expanded = expand_tilde_path(&token);
                let pb = PathBuf::from(&expanded);
                if is_secret_path(&pb) {
                    continue;
                }
                // Check if this looks like an executable binary path (e.g. ~/.blood/bin/blood)
                if looks_like_binary_path(&pb) {
                    if pb.exists() {
                        tools_map
                            .entry(pb.display().to_string())
                            .or_insert_with(|| skill_src.clone());
                    }
                    continue;
                }
                let req_write = skill_implies_writes && !line_is_readonly;
                add_path(pb.clone(), req_write, skill_src.clone());
                if let Ok(resolved) = std::fs::canonicalize(&pb)
                    && resolved != pb
                {
                    add_path(resolved, req_write, format!("{skill_src}(symlink)"));
                }
            }

            for tool in extract_tool_candidates(line) {
                tools_map.entry(tool).or_insert_with(|| skill_src.clone());
            }
        }
    }

    ProbeManifest {
        paths: paths_map
            .into_iter()
            .map(|(path, (requires_write, source))| DerivedPathProbe {
                path,
                requires_write,
                source,
            })
            .collect(),
        tools: tools_map
            .into_iter()
            .map(|(tool, source)| DerivedToolProbe { tool, source })
            .collect(),
        unit_path,
    }
}

fn is_secret_path(path: &Path) -> bool {
    let lower = path.to_string_lossy().to_ascii_lowercase();
    SECRET_PATH_KEYWORDS.iter().any(|kw| lower.contains(kw))
}

fn looks_like_binary_path(path: &Path) -> bool {
    let s = path.to_string_lossy();
    (s.contains("/bin/") || s.contains("/sbin/"))
        && !s.ends_with('/')
        && !std::fs::metadata(path).map(|m| m.is_dir()).unwrap_or(false)
}

fn concrete_existing_ancestor(path: &Path) -> Option<PathBuf> {
    // Strip placeholder segments such as `/data/src/blood-<name>` or `/data/src/<repo>`
    let mut cur = PathBuf::new();
    for comp in path.components() {
        let s = comp.as_os_str().to_string_lossy();
        if s.contains('<')
            || s.contains('>')
            || s.contains('*')
            || s.contains('{')
            || s.contains('$')
        {
            break;
        }
        cur.push(comp);
    }
    while !cur.as_os_str().is_empty() {
        if cur.exists() {
            return Some(cur);
        }
        if !cur.pop() {
            break;
        }
    }
    None
}

fn extract_path_candidates(line: &str) -> Vec<String> {
    let mut out = Vec::new();
    for raw in line.split(|c: char| {
        c.is_whitespace()
            || matches!(
                c,
                '`' | '\'' | '"' | '(' | ')' | '[' | ']' | ',' | ';' | '|'
            )
    }) {
        let trimmed = raw.trim_end_matches(['.', ':', '!']);
        if trimmed.len() < 3 {
            continue;
        }
        if trimmed.starts_with("~/")
            || trimmed.starts_with("/data/")
            || trimmed.starts_with("/home/")
            || trimmed.starts_with("/run/")
            || trimmed.starts_with("/opt/")
            || trimmed.starts_with("/var/")
            || trimmed.starts_with("/tmp/")
        {
            out.push(trimmed.to_string());
        }
    }
    out
}

fn extract_tool_candidates(line: &str) -> Vec<String> {
    let mut out = Vec::new();
    // Look for backticked command invocations like `` `quartermaster-rs ...` `` or `` `blood build` ``
    let mut rest = line;
    while let Some(start) = rest.find('`') {
        let after = &rest[start + 1..];
        let Some(end) = after.find('`') else {
            break;
        };
        let span = after[..end].trim();
        if let Some(first) = span.split_whitespace().next() {
            let clean = first.trim_matches(['"', '\'', ';']);
            if is_known_cli_tool_token(clean) {
                out.push(clean.to_string());
            }
        }
        rest = &after[end + 1..];
    }
    out
}

fn is_known_cli_tool_token(tok: &str) -> bool {
    matches!(
        tok,
        "git"
            | "gh"
            | "cargo"
            | "rustc"
            | "pnpm"
            | "node"
            | "python3"
            | "blood"
            | "nomak"
            | "quartermaster-rs"
            | "mrd"
            | "agy"
            | "pi"
            | "rg"
            | "jq"
    )
}

/// Parses `[Service]` environment & hardening directives from a systemd unit file and any
/// lexicographically ordered `<unit>.d/*.conf` drop-ins, expanding `%h` and `%t`.
pub fn parse_systemd_unit_with_dropins(unit_path: &Path) -> Result<Vec<(String, String)>, String> {
    let mut files = vec![unit_path.to_path_buf()];
    let dropin_dir = PathBuf::from(format!("{}.d", unit_path.display()));
    if dropin_dir.is_dir()
        && let Ok(entries) = std::fs::read_dir(&dropin_dir)
    {
        let mut confs: Vec<PathBuf> = entries
            .flatten()
            .map(|e| e.path())
            .filter(|p| p.extension().and_then(|e| e.to_str()) == Some("conf"))
            .collect();
        confs.sort();
        files.extend(confs);
    }

    let home = std::env::var("HOME").unwrap_or_default();
    let runtime_dir = std::env::var("XDG_RUNTIME_DIR").unwrap_or_default();

    let mut props: Vec<(String, String)> = Vec::new();
    for file in files {
        let raw = std::fs::read_to_string(&file)
            .map_err(|e| format!("reading {}: {e}", file.display()))?;
        let mut in_service = false;
        for line in raw.lines() {
            let trimmed = line.trim();
            if trimmed.is_empty() || trimmed.starts_with('#') || trimmed.starts_with(';') {
                continue;
            }
            if trimmed.starts_with('[') && trimmed.ends_with(']') {
                in_service = trimmed == "[Service]";
                continue;
            }
            if !in_service {
                continue;
            }
            let Some((k_raw, v_raw)) = trimmed.split_once('=') else {
                continue;
            };
            let key = k_raw.trim();
            if !REPRODUCED_SYSTEMD_PROPERTIES.contains(&key) {
                continue;
            }
            let val = v_raw
                .trim()
                .replace("%h", &home)
                .replace("%t", &runtime_dir);
            if val.is_empty() {
                // Systemd empty-assignment reset clears earlier values for this key
                props.retain(|(ek, _)| ek != key);
            } else {
                props.push((key.to_string(), val));
            }
        }
    }
    Ok(props)
}

/// Checks whether a systemd unit with `ProtectSystem=strict` covers a required writable path
/// via `ReadWritePaths=` (used by `mrd doctor` as well as unit tests).
pub fn unit_covers_writable_path(unit_props: &[(String, String)], target: &Path) -> bool {
    let protect_strict = unit_props
        .iter()
        .rev()
        .find(|(k, _)| k == "ProtectSystem")
        .map(|(_, v)| v.eq_ignore_ascii_case("strict"))
        .unwrap_or(false);
    if !protect_strict {
        return true;
    }
    let private_tmp = unit_props
        .iter()
        .rev()
        .find(|(k, _)| k == "PrivateTmp")
        .map(|(_, v)| matches!(v.to_ascii_lowercase().as_str(), "yes" | "true" | "1"))
        .unwrap_or(false);
    if private_tmp
        && (target.starts_with(Path::new("/tmp")) || target.starts_with(Path::new("/var/tmp")))
    {
        return true;
    }
    let protect_home = unit_props
        .iter()
        .rev()
        .find(|(k, _)| k == "ProtectHome")
        .map(|(_, v)| v.as_str())
        .unwrap_or("no");
    if protect_home.eq_ignore_ascii_case("no")
        && let Ok(home) = std::env::var("HOME")
        && target.starts_with(Path::new(&home))
    {
        return true;
    }
    for (k, v) in unit_props {
        if k != "ReadWritePaths" {
            continue;
        }
        for tok in v.split_whitespace() {
            let clean = tok.trim_start_matches(['-', '+']);
            if target.starts_with(Path::new(clean)) {
                return true;
            }
        }
    }
    false
}

fn expand_tilde_path(raw: &str) -> String {
    if let Some(rest) = raw.strip_prefix("~/")
        && let Ok(home) = std::env::var("HOME")
    {
        return format!("{}/{rest}", home.trim_end_matches('/'));
    }
    raw.to_string()
}

fn resolve_unit_path(explicit: Option<&Path>) -> Option<PathBuf> {
    if let Some(p) = explicit {
        return Some(p.to_path_buf());
    }
    let user_unit = std::env::var("XDG_CONFIG_HOME")
        .map(PathBuf::from)
        .ok()
        .or_else(|| {
            std::env::var("HOME")
                .ok()
                .map(|h| PathBuf::from(h).join(".config"))
        })
        .map(|c| c.join("systemd/user/meridiand.service"));
    if let Some(u) = user_unit.filter(|p| p.exists()) {
        return Some(u);
    }
    let repo_unit = PathBuf::from("deploy/systemd/meridiand.service");
    if repo_unit.exists() {
        return Some(repo_unit);
    }
    None
}

fn resolve_meridiand_bin(explicit: Option<&Path>) -> Result<PathBuf, String> {
    if let Some(p) = explicit {
        if p.exists() {
            return Ok(p.to_path_buf());
        }
        return Err(format!("meridiand binary not found at {}", p.display()));
    }
    if let Ok(exe) = std::env::current_exe()
        && let Some(sibling) = exe.parent().map(|d| d.join("meridiand"))
        && sibling.exists()
    {
        return Ok(sibling);
    }
    if let Ok(home) = std::env::var("HOME") {
        let local_bin = PathBuf::from(home).join(".local/bin/meridiand");
        if local_bin.exists() {
            return Ok(local_bin);
        }
    }
    if let Some(path_var) = std::env::var_os("PATH") {
        for dir in std::env::split_paths(&path_var) {
            let cand = dir.join("meridiand");
            if is_executable_file(&cand) {
                return Ok(cand);
            }
        }
    }
    Err("could not locate meridiand binary (pass --meridiand-bin PATH)".to_string())
}

fn systemd_user_available() -> bool {
    Command::new("systemctl")
        .args(["--user", "show-environment"])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .map(|s| s.success())
        .unwrap_or(false)
}

fn create_isolated_smoke_dir() -> Result<PathBuf, std::io::Error> {
    let base = std::env::var("XDG_CACHE_HOME")
        .map(PathBuf::from)
        .ok()
        .or_else(|| {
            std::env::var("HOME")
                .ok()
                .map(|h| PathBuf::from(h).join(".cache"))
        })
        .unwrap_or_else(std::env::temp_dir);
    let dir = base
        .join("meridian-smoke")
        .join(format!("run-{}-{}", std::process::id(), now_ms()));
    std::fs::create_dir_all(&dir)?;
    Ok(dir)
}

fn copy_markdown_skills(src_dir: &Path, dst_dir: &Path) {
    let Ok(entries) = std::fs::read_dir(src_dir) else {
        return;
    };
    for entry in entries.flatten() {
        let p = entry.path();
        if p.is_file()
            && p.extension().and_then(|e| e.to_str()) == Some("md")
            && let Some(name) = p.file_name()
        {
            let _ = std::fs::copy(&p, dst_dir.join(name));
        }
    }
}

fn allocate_ephemeral_port() -> Result<u16, std::io::Error> {
    let listener = TcpListener::bind("127.0.0.1:0")?;
    Ok(listener.local_addr()?.port())
}

fn emit_fatal_error(as_json: bool, msg: &str) {
    if as_json {
        println!(
            "{}",
            serde_json::to_string_pretty(&json!({ "ok": false, "error": msg })).unwrap_or_default()
        );
    } else {
        eprintln!("smoke-test error: {msg}");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::{PermissionsExt, symlink};
    use tempfile::tempdir;

    #[test]
    fn derive_skill_probes_discovers_skill_paths_symlinks_tools_and_excludes_secrets() {
        let tmp = tempdir().unwrap();
        let data_root = tmp.path().join("data-root");
        let work_dir = tmp.path().join("src");
        let protected_dir = tmp.path().join("protected-repo");
        let skills_dir = tmp.path().join("skills");
        let bin_dir = tmp.path().join("fake-blood/bin");
        std::fs::create_dir_all(&data_root).unwrap();
        std::fs::create_dir_all(&work_dir).unwrap();
        std::fs::create_dir_all(&protected_dir).unwrap();
        std::fs::create_dir_all(&skills_dir).unwrap();
        std::fs::create_dir_all(&bin_dir).unwrap();

        // Symlink inside working_dir pointing to data_root/proj (mirrors ~/src/nomak -> /data/src/nomak)
        let target_proj = data_root.join("proj");
        std::fs::create_dir_all(&target_proj).unwrap();
        symlink(&target_proj, work_dir.join("proj")).unwrap();

        let fake_tool = bin_dir.join("blood");
        std::fs::write(&fake_tool, "#!/bin/sh\necho ok\n").unwrap();
        std::fs::set_permissions(&fake_tool, std::fs::Permissions::from_mode(0o755)).unwrap();

        // Skill referencing writable repo, protected never-modify repo, secret token path, and tool
        std::fs::write(
            skills_dir.join("dev-skill.md"),
            format!(
                "---\nid: dev-skill\ntitle: Dev Skill\n---\n\
                 Build packages in `{target}/<pkg>` using `{tool}` and `git`.\n\
                 Never modify `{protected}`.\n\
                 Never read `~/.local/state/mcp-mux/token` or `~/.ssh/id_rsa`.\n",
                target = data_root.display(),
                tool = fake_tool.display(),
                protected = protected_dir.display(),
            ),
        )
        .unwrap();

        let mut cfg = MeridianConfig::default();
        cfg.skills.skills_dir = skills_dir.clone();
        cfg.harness.working_dir = Some(work_dir.clone());
        cfg.harness.execution_mode = HarnessExecutionMode::Unsandboxed;
        cfg.quartermaster.enabled = false;

        let reg = SkillRegistry::load(Some(&skills_dir));
        let manifest = derive_skill_probes(&cfg, &reg, None);

        // Must discover symlink root `data_root` as writable!
        let dr = manifest
            .paths
            .iter()
            .find(|p| p.path == data_root)
            .expect("must derive symlink target root from working_dir");
        assert!(dr.requires_write);

        // Protected "Never modify" path must NOT require writes (even if matched)
        if let Some(prot) = manifest.paths.iter().find(|p| p.path == protected_dir) {
            assert!(!prot.requires_write);
        }

        // Secret paths must NEVER appear in derived probes
        for p in &manifest.paths {
            let s = p.path.to_string_lossy();
            assert!(
                !s.contains("mcp-mux"),
                "secret path leaked into probes: {s}"
            );
            assert!(!s.contains(".ssh"), "secret path leaked into probes: {s}");
        }

        // Tool `git` and custom binary path must be discovered
        assert!(manifest.tools.iter().any(|t| t.tool == "git"));
        assert!(
            manifest
                .tools
                .iter()
                .any(|t| t.tool == fake_tool.display().to_string())
        );
    }

    #[test]
    fn probe_path_access_detects_readonly_dir_without_writing_any_files() {
        let tmp = tempdir().unwrap();
        let rw_dir = tmp.path().join("rw");
        let ro_dir = tmp.path().join("ro");
        std::fs::create_dir_all(&rw_dir).unwrap();
        std::fs::create_dir_all(&ro_dir).unwrap();
        std::fs::set_permissions(&ro_dir, std::fs::Permissions::from_mode(0o555)).unwrap();

        let ok_res = probe_path_access(&rw_dir, true, "test");
        assert!(ok_res.ok, "rw dir should pass: {ok_res:?}");
        assert_eq!(ok_res.writable, Some(true));
        // Strictly read-only: zero files created inside probed directory!
        assert_eq!(std::fs::read_dir(&rw_dir).unwrap().count(), 0);

        let ro_res = probe_path_access(&ro_dir, true, "test");
        // Restore permissions before asserting so TempDir cleans up cleanly
        let _ = std::fs::set_permissions(&ro_dir, std::fs::Permissions::from_mode(0o755));
        assert!(
            !ro_res.ok,
            "0o555 dir must fail requires_write probe: {ro_res:?}"
        );
        assert_eq!(ro_res.writable, Some(false));
    }

    #[test]
    fn systemd_unit_parser_and_readonly_project_root_detection() {
        let tmp = tempdir().unwrap();
        let old_unit = tmp.path().join("old.service");
        std::fs::write(
            &old_unit,
            "[Service]\nProtectSystem=strict\nReadWritePaths=%h/.local/share/meridian -%h/.cache\n",
        )
        .unwrap();
        let old_props = parse_systemd_unit_with_dropins(&old_unit).unwrap();
        assert!(
            !unit_covers_writable_path(&old_props, Path::new("/data/src")),
            "old unit missing -/data/src must be flagged"
        );

        let new_unit = tmp.path().join("new.service");
        std::fs::write(
            &new_unit,
            "[Service]\nProtectSystem=strict\nReadWritePaths=%h/.local/share/meridian -%h/src -/data/src -%h/.cache\n",
        )
        .unwrap();
        let new_props = parse_systemd_unit_with_dropins(&new_unit).unwrap();
        assert!(
            unit_covers_writable_path(&new_props, Path::new("/data/src")),
            "updated unit with -/data/src must cover /data/src"
        );
        assert!(unit_covers_writable_path(
            &new_props,
            Path::new("/data/src/blood-flags")
        ));
    }
}
