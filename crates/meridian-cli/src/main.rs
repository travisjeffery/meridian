use clap::{Parser, Subcommand};
use futures_util::StreamExt;
use meridian_mcp::{McpMuxClient, McpPolicyError};
use meridian_storage::Storage;
use meridian_types::{McpConfig, SecurityLayer};
use serde_json::{Value, json};
use std::io::Write;
use std::path::PathBuf;
use std::process::{Command, ExitCode};

#[derive(Debug, Parser)]
#[command(name = "mrd", version, about = "Meridian CLI client and diagnostics")]
struct Cli {
    /// Base URL for local meridiand daemon
    #[arg(long, env = "MERIDIAN_URL", default_value = "http://127.0.0.1:8787")]
    url: String,

    #[command(subcommand)]
    command: Commands,
}

#[derive(Debug, Subcommand)]
enum Commands {
    /// Check daemon health and active configuration
    Status,
    /// Run environment, harness, mcp-mux, and 3-layer admitter exclusion checks
    Doctor {
        /// Optional Meridian data directory to verify SQLite WAL integrity
        #[arg(long)]
        data_dir: Option<PathBuf>,
    },
    /// List active chat threads
    Threads,
    /// List pending and recent Inbox approval drafts
    Inbox,
    /// Inspect live Task DAG nodes, workers, and concurrency limits
    Work,
    /// Send a chat message and stream the response from meridiand
    Chat {
        /// Existing thread ID (creates a new thread if omitted)
        #[arg(long)]
        thread: Option<String>,
        /// Optional harness override (agy_stream_json, pi_json, pi_rpc, mock)
        #[arg(long)]
        harness: Option<String>,
        /// Prompt text
        prompt: String,
    },
    /// Read-only MCP connector inspection
    Mcp {
        #[command(subcommand)]
        action: McpCommands,
    },
    /// Verify deterministic event-log replay equivalence on a Meridian data directory
    ReplayVerify {
        /// Path to Meridian data directory containing meridian.db
        data_dir: PathBuf,
    },
}

#[derive(Debug, Subcommand)]
enum McpCommands {
    /// List allowed MCP servers
    Servers,
    /// List tools for an allowed MCP server
    Tools { server: String },
}

#[tokio::main]
async fn main() -> ExitCode {
    let cli = Cli::parse();
    let base = cli.url.trim_end_matches('/').to_string();
    let http = reqwest::Client::new();

    match cli.command {
        Commands::Status => match http.get(format!("{base}/api/v1/health")).send().await {
            Ok(resp) => match resp.json::<Value>().await {
                Ok(v) => {
                    println!("{}", serde_json::to_string_pretty(&v).unwrap_or_default());
                    ExitCode::SUCCESS
                }
                Err(e) => {
                    eprintln!("invalid health response: {e}");
                    ExitCode::FAILURE
                }
            },
            Err(e) => {
                eprintln!("meridiand unreachable at {base}: {e}");
                ExitCode::FAILURE
            }
        },

        Commands::Doctor { data_dir } => run_doctor(data_dir),

        Commands::Threads => match http.get(format!("{base}/api/v1/threads")).send().await {
            Ok(resp) => match resp.json::<Value>().await {
                Ok(v) => {
                    if let Some(arr) = v.get("threads").and_then(|t| t.as_array()) {
                        for t in arr {
                            println!(
                                "{}  [{}]  {}",
                                t["thread_id"].as_str().unwrap_or(""),
                                t["harness_kind"].as_str().unwrap_or(""),
                                t["title"].as_str().unwrap_or("")
                            );
                        }
                    }
                    ExitCode::SUCCESS
                }
                Err(e) => {
                    eprintln!("failed to parse threads: {e}");
                    ExitCode::FAILURE
                }
            },
            Err(e) => {
                eprintln!("meridiand unreachable at {base}: {e}");
                ExitCode::FAILURE
            }
        },

        Commands::Inbox => match http.get(format!("{base}/api/v1/approvals")).send().await {
            Ok(resp) => {
                let v: Value = resp.json().await.unwrap_or(Value::Null);
                println!("{}", serde_json::to_string_pretty(&v).unwrap_or_default());
                ExitCode::SUCCESS
            }
            Err(e) => {
                eprintln!("meridiand unreachable at {base}: {e}");
                ExitCode::FAILURE
            }
        },

        Commands::Work => match http.get(format!("{base}/api/v1/work")).send().await {
            Ok(resp) => {
                let v: Value = resp.json().await.unwrap_or(Value::Null);
                println!("{}", serde_json::to_string_pretty(&v).unwrap_or_default());
                ExitCode::SUCCESS
            }
            Err(e) => {
                eprintln!("meridiand unreachable at {base}: {e}");
                ExitCode::FAILURE
            }
        },

        Commands::Chat {
            thread,
            harness,
            prompt,
        } => match run_chat(&http, &base, thread, harness, &prompt).await {
            Ok(()) => ExitCode::SUCCESS,
            Err(e) => {
                eprintln!("chat failed: {e}");
                ExitCode::FAILURE
            }
        },

        Commands::Mcp { action } => match action {
            McpCommands::Servers => {
                match http.get(format!("{base}/api/v1/mcp/servers")).send().await {
                    Ok(resp) => {
                        let v: Value = resp.json().await.unwrap_or(Value::Null);
                        println!("{}", serde_json::to_string_pretty(&v).unwrap_or_default());
                        ExitCode::SUCCESS
                    }
                    Err(e) => {
                        eprintln!("request failed: {e}");
                        ExitCode::FAILURE
                    }
                }
            }
            McpCommands::Tools { server } => {
                match http
                    .get(format!("{base}/api/v1/mcp/servers/{server}/tools"))
                    .send()
                    .await
                {
                    Ok(resp) => {
                        let status = resp.status();
                        let v: Value = resp.json().await.unwrap_or(Value::Null);
                        println!("{}", serde_json::to_string_pretty(&v).unwrap_or_default());
                        if status.is_success() {
                            ExitCode::SUCCESS
                        } else {
                            ExitCode::FAILURE
                        }
                    }
                    Err(e) => {
                        eprintln!("request failed: {e}");
                        ExitCode::FAILURE
                    }
                }
            }
        },

        Commands::ReplayVerify { data_dir } => match Storage::open(&data_dir) {
            Ok(storage) => match storage.compute_projection_hash() {
                Ok(before) => match storage.rebuild_projections() {
                    Ok(count) => match storage.compute_projection_hash() {
                        Ok(after) if before == after => {
                            println!("OK: replayed {count} events; projection hash {after}");
                            ExitCode::SUCCESS
                        }
                        Ok(after) => {
                            eprintln!("MISMATCH: before={before} after={after}");
                            ExitCode::FAILURE
                        }
                        Err(e) => {
                            eprintln!("hash failed: {e}");
                            ExitCode::FAILURE
                        }
                    },
                    Err(e) => {
                        eprintln!("rebuild failed: {e}");
                        ExitCode::FAILURE
                    }
                },
                Err(e) => {
                    eprintln!("hash failed: {e}");
                    ExitCode::FAILURE
                }
            },
            Err(e) => {
                eprintln!("failed to open {}: {e}", data_dir.display());
                ExitCode::FAILURE
            }
        },
    }
}

async fn run_chat(
    http: &reqwest::Client,
    base: &str,
    thread: Option<String>,
    harness: Option<String>,
    prompt: &str,
) -> Result<(), String> {
    let thread_id = match thread {
        Some(tid) => tid,
        None => {
            let mut body = json!({ "title": "CLI Chat" });
            if let Some(ref h) = harness {
                body["harness_kind"] = json!(h);
            }
            let resp = http
                .post(format!("{base}/api/v1/threads"))
                .json(&body)
                .send()
                .await
                .map_err(|e| e.to_string())?;
            let val: Value = resp.json().await.map_err(|e| e.to_string())?;
            val["thread"]["thread_id"]
                .as_str()
                .ok_or_else(|| format!("unexpected create thread response: {val}"))?
                .to_string()
        }
    };

    // Open SSE stream BEFORE submitting message so every streamed token is captured
    let sse_resp = http
        .get(format!("{base}/api/v1/stream?thread_id={thread_id}"))
        .send()
        .await
        .map_err(|e| e.to_string())?;

    let mut msg_body = json!({ "text": prompt, "device_id": "mrd-cli" });
    if let Some(ref h) = harness {
        msg_body["harness_override"] = json!(h);
    }
    let post_resp = http
        .post(format!("{base}/api/v1/threads/{thread_id}/messages"))
        .json(&msg_body)
        .send()
        .await
        .map_err(|e| e.to_string())?;
    if !post_resp.status().is_success() {
        let err_txt = post_resp.text().await.unwrap_or_default();
        return Err(format!("message submit failed: {err_txt}"));
    }
    let post_val: Value = post_resp.json().await.map_err(|e| e.to_string())?;
    let target_turn_id = post_val["turn_id"].as_str().unwrap_or_default().to_string();

    let mut byte_stream = sse_resp.bytes_stream();
    let mut buf = String::new();
    let mut printed_any = false;

    while let Some(chunk_res) = byte_stream.next().await {
        let chunk = chunk_res.map_err(|e| e.to_string())?;
        buf.push_str(&String::from_utf8_lossy(&chunk));

        while let Some(pos) = buf.find('\n') {
            let line = buf[..pos].trim_end_matches('\r').to_string();
            buf.drain(..=pos);

            if let Some(rest) = line.strip_prefix("data:") {
                let payload = rest.trim();
                if payload.is_empty() {
                    continue;
                }
                let Ok(frame) = serde_json::from_str::<Value>(payload) else {
                    continue;
                };
                if frame.get("turn_id").and_then(|v| v.as_str()) != Some(target_turn_id.as_str()) {
                    continue;
                }
                match frame.get("kind").and_then(|v| v.as_str()).unwrap_or("") {
                    "delta" => {
                        if let Some(d) = frame.get("delta").and_then(|v| v.as_str()) {
                            print!("{d}");
                            let _ = std::io::stdout().flush();
                            printed_any = true;
                        }
                    }
                    "message" => {
                        if !printed_any
                            && frame.pointer("/message/role").and_then(|v| v.as_str())
                                == Some("assistant")
                        {
                            if let Some(t) = frame
                                .pointer("/message/content_text")
                                .and_then(|v| v.as_str())
                            {
                                print!("{t}");
                                let _ = std::io::stdout().flush();
                                printed_any = true;
                            }
                        }
                    }
                    "turn_state" => {
                        let st = frame.get("state").and_then(|v| v.as_str()).unwrap_or("");
                        if matches!(
                            st,
                            "completed" | "interrupted" | "budget_exhausted" | "failed"
                        ) {
                            if printed_any {
                                println!();
                            }
                            if st == "failed" {
                                let reason = frame
                                    .get("reason")
                                    .and_then(|v| v.as_str())
                                    .unwrap_or("unknown");
                                return Err(format!("turn failed: {reason}"));
                            }
                            return Ok(());
                        }
                    }
                    _ => {}
                }
            }
        }
    }

    Ok(())
}

fn run_doctor(data_dir: Option<PathBuf>) -> ExitCode {
    let mut ok = true;

    for bin in ["agy", "pi"] {
        match Command::new(bin).arg("--version").output() {
            Ok(out) if out.status.success() => {
                let ver = String::from_utf8_lossy(&out.stdout).trim().to_string();
                println!("[OK] harness binary '{bin}': {ver}");
            }
            _ => {
                println!("[WARN] harness binary '{bin}' not found in PATH");
            }
        }
    }

    // Verify 3-layer admitter exclusion invariants
    let mut bad_cfg = McpConfig::default();
    bad_cfg.allowed_servers.insert("admitter".into());
    match McpMuxClient::from_config(&bad_cfg) {
        Err(McpPolicyError::SecurityPolicyViolation {
            layer: SecurityLayer::ConfigBoot,
            ..
        }) => println!("[OK] Layer 1 (config/boot) admitter exclusion active"),
        _ => {
            println!("[FAIL] Layer 1 admitter exclusion check failed");
            ok = false;
        }
    }

    let valid_cfg = McpConfig::default();
    match McpMuxClient::from_config(&valid_cfg) {
        Ok(client) => {
            println!(
                "[OK] mcp-mux client initialized (token_loaded={}, servers={})",
                client.has_token(),
                client.allowed_servers().len()
            );
            match client.resolve_upstream_url("admitter") {
                Err(McpPolicyError::SecurityPolicyViolation {
                    layer: SecurityLayer::Transport,
                    ..
                }) => println!("[OK] Layer 2 (transport) admitter exclusion active"),
                _ => {
                    println!("[FAIL] Layer 2 admitter exclusion check failed");
                    ok = false;
                }
            }
        }
        Err(e) => {
            println!("[WARN] mcp-mux client init warning: {e}");
        }
    }

    if let Some(dir) = data_dir {
        match Storage::open(&dir) {
            Ok(storage) => match storage.verify_integrity() {
                Ok(res) => println!("[OK] SQLite WAL integrity ({}): {res}", dir.display()),
                Err(e) => {
                    println!("[FAIL] SQLite integrity check failed: {e}");
                    ok = false;
                }
            },
            Err(e) => {
                println!("[FAIL] unable to open storage at {}: {e}", dir.display());
                ok = false;
            }
        }
    }

    if ok {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}
