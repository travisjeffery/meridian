mod smoke_test;

use clap::{Parser, Subcommand};
use futures_util::StreamExt;
use meridian_eval::{
    EvalSuiteKind, EvalThresholds, ReplayTape, export_turn_tape, rerun_tape_offline, run_eval_suite,
};
use meridian_kernel::{
    Kernel, KernelInput, KernelState, ProgressiveToolCatalog, SkillRegistry, SystemPromptLoadState,
    TIER0_MAX_TOKENS, TurnContextBundle, default_allowed_server_set, load_system_prompt,
};
use meridian_mcp::{McpMuxClient, McpPolicyError};
use meridian_storage::Storage;
use meridian_types::{
    BudgetEnvelope, CapabilityClass, HarnessExecutionMode, HarnessKind, HarnessRole, McpConfig,
    MediaEngineMode, MeridianConfig, MessageId, ModelTier, SecurityLayer, ThreadId, TimestampMs,
    TurnId,
};
use serde_json::{Value, json};
use std::ffi::CString;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Command, ExitCode};
use std::str::FromStr;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

#[derive(Debug, Parser)]
#[command(
    name = "mrd",
    version,
    about = "Meridian CLI: status, doctor, chat, inbox, work, web, watch, replay, backup, and evals"
)]
struct Cli {
    /// Base URL for local meridiand daemon (overrides MERIDIAN_URL and meridian.toml)
    #[arg(long, global = true)]
    url: Option<String>,

    /// Optional path to meridian.toml configuration file
    #[arg(long, global = true, env = "MERIDIAN_CONFIG")]
    config: Option<PathBuf>,

    /// Optional Meridian data directory override
    #[arg(long, global = true, env = "MERIDIAN_DATA_DIR")]
    data_dir: Option<PathBuf>,

    #[command(subcommand)]
    command: Commands,
}

#[derive(Debug, Subcommand)]
enum Commands {
    /// Check daemon health, local DB/CAS summary, and Tailscale Serve status
    Status,
    /// Run full system diagnostics (mcp-mux, 3-layer admitter exclusion, Tailscale Serve, SQLite integrity, disk, config)
    Doctor {
        /// Output machine-readable JSON report
        #[arg(long)]
        json: bool,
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
        /// Attach one or more image files to the message (repeatable)
        #[arg(long = "image")]
        images: Vec<PathBuf>,
        /// Prompt text (optional when --image is provided)
        #[arg(default_value = "")]
        prompt: String,
    },
    /// Upload and manage media attachments
    Media {
        #[command(subcommand)]
        action: MediaCommands,
    },
    /// Upload an audio clip for transcription and optionally send to a chat thread
    Voice {
        /// Path to audio file (wav, mp3, m4a, webm, ogg)
        file: PathBuf,
        /// Existing thread ID to send the voice memo + transcript to
        #[arg(long)]
        thread: Option<String>,
        /// Optional harness override when sending to a thread
        #[arg(long)]
        harness: Option<String>,
        /// Create a new thread and send if --thread is omitted
        #[arg(long)]
        send: bool,
        /// Output machine-readable JSON
        #[arg(long)]
        json: bool,
    },
    /// Synthesize speech (TTS) for a message ID or plain text
    Speak {
        /// Assistant/user message ID (ULID) or literal text to speak
        target: String,
        /// Optional output file path to download the generated audio clip
        #[arg(long)]
        out: Option<PathBuf>,
        /// Optional TTS voice override
        #[arg(long)]
        voice: Option<String>,
        /// Output machine-readable JSON
        #[arg(long)]
        json: bool,
    },
    /// Read-only MCP connector inspection
    Mcp {
        #[command(subcommand)]
        action: McpCommands,
    },
    /// Time-travel event inspection and deterministic offline replay
    Replay {
        #[command(subcommand)]
        action: ReplayCommands,
    },
    /// Atomic SQLite VACUUM INTO + CAS backup with BLAKE3 manifest
    Backup {
        /// Destination directory for atomic backup & manifest.json
        dest_dir: PathBuf,
    },
    /// Run the 5-axis Meridian golden evaluation suite
    Eval {
        #[command(subcommand)]
        action: EvalCommands,
    },
    /// Read-only SSRF-safe web search and page fetch via meridiand
    Web {
        #[command(subcommand)]
        action: WebCommands,
    },
    /// Manage generic background task watches (quartermaster, systemd_unit, meridian_run, github_pr)
    Watch {
        #[command(subcommand)]
        action: WatchCommands,
    },
    /// Convenience aliases for Quartermaster watches
    Qm {
        #[command(subcommand)]
        action: QmCommands,
    },
    /// Inspect and triage Inbox notifications & watch alerts
    Notifications {
        #[command(subcommand)]
        action: NotificationsCommands,
    },
    /// Verify deterministic event-log replay equivalence on a Meridian data directory
    ReplayVerify {
        /// Path to Meridian data directory containing meridian.db
        data_dir: PathBuf,
    },
    /// Run an isolated post-deploy 2-turn smoke test reproducing the systemd environment,
    /// skill/path/tool reachability (including read-only writability checks), and resumed skill delivery
    SmokeTest {
        /// Path to systemd user unit file to reproduce (default: ~/.config/systemd/user/meridiand.service)
        #[arg(long)]
        unit: Option<PathBuf>,
        /// Path to meridiand binary (default: sibling of mrd or ~/.local/bin/meridiand)
        #[arg(long)]
        meridiand_bin: Option<PathBuf>,
        /// Model override for smoke test turns (default: cheaper gemini-helium-medium)
        #[arg(long, default_value = smoke_test::DEFAULT_SMOKE_MODEL)]
        model: String,
        /// Effort override for smoke test turns
        #[arg(long, default_value = smoke_test::DEFAULT_SMOKE_EFFORT)]
        effort: String,
        /// Run directly without systemd-run --user (useful in CI/containers)
        #[arg(long)]
        no_systemd: bool,
        /// Per-turn timeout in seconds
        #[arg(long, default_value_t = 120)]
        timeout_secs: u64,
        /// Output machine-readable JSON report
        #[arg(long)]
        json: bool,
        /// Internal flag used inside systemd-run to execute read-only mount/tool probes
        #[arg(long, hide = true)]
        internal_probe: Option<PathBuf>,
    },
}

#[derive(Debug, Subcommand)]
enum WebCommands {
    /// Search the web (read-only; untrusted output)
    Search {
        /// Search query text
        query: String,
        /// Maximum number of results to return
        #[arg(long)]
        limit: Option<usize>,
        /// Output machine-readable JSON
        #[arg(long)]
        json: bool,
    },
    /// Fetch a web page as Markdown/text with strict SSRF protection
    Fetch {
        /// Public http:// or https:// URL to fetch
        #[arg(value_name = "URL")]
        target_url: String,
        /// Optional download cap in bytes
        #[arg(long)]
        max_bytes: Option<usize>,
        /// Output machine-readable JSON
        #[arg(long)]
        json: bool,
    },
}

#[derive(Debug, Subcommand)]
enum WatchCommands {
    /// Register a background task watch
    Add {
        /// Watch provider kind: quartermaster | systemd_unit | meridian_run | github_pr
        kind: String,
        /// Provider target (task id, systemd unit, node:/turn: ULID, or owner/repo#num / PR URL)
        target: String,
        /// Optional Meridian chat thread ID to receive status updates
        #[arg(long)]
        thread: Option<String>,
        /// Optional log file path (for systemd_unit bounded tail on completion/failure)
        #[arg(long)]
        log: Option<String>,
        /// Optional human label
        #[arg(long)]
        label: Option<String>,
        /// Optional follow-up prompt to run as a normal Meridian turn on matching state transitions
        #[arg(long = "on-complete")]
        on_complete: Option<String>,
        /// Comma-separated trigger states for follow-up (done,failed,needs_you,canceled,merged,closed,ci_passed,ci_failed)
        #[arg(long = "follow-up-on", value_delimiter = ',')]
        follow_up_on: Vec<String>,
        /// Optional target thread ID for the automated follow-up turn
        #[arg(long = "follow-up-thread")]
        follow_up_thread: Option<String>,
        /// Maximum number of follow-up runs for this watch (1..=3, default 1)
        #[arg(long = "follow-up-max-runs")]
        follow_up_max_runs: Option<u32>,
        /// Output machine-readable JSON
        #[arg(long)]
        json: bool,
    },
    /// List registered watches across kinds
    List {
        /// Optional kind filter (quartermaster, systemd_unit, meridian_run, github_pr)
        #[arg(long)]
        kind: Option<String>,
        /// Optional status filter (active, completed, expired, canceled, all)
        #[arg(long)]
        status: Option<String>,
        /// Output machine-readable JSON
        #[arg(long)]
        json: bool,
    },
    /// Cancel/remove an active watch by watch_id
    Remove {
        /// Watch ID (ULID)
        id: String,
        /// Output machine-readable JSON
        #[arg(long)]
        json: bool,
    },
}

#[derive(Debug, Subcommand)]
enum QmCommands {
    /// Watch a Quartermaster task by ID (alias for `mrd watch add quartermaster <task_id>`)
    Watch {
        /// Quartermaster task ID
        task_id: String,
        /// Optional Meridian chat thread ID
        #[arg(long)]
        thread: Option<String>,
        /// Optional human label
        #[arg(long)]
        label: Option<String>,
        /// Optional follow-up prompt to run as a normal Meridian turn on matching state transitions
        #[arg(long = "on-complete")]
        on_complete: Option<String>,
        /// Comma-separated trigger states for follow-up (default: done,failed,needs_you)
        #[arg(long = "follow-up-on", value_delimiter = ',')]
        follow_up_on: Vec<String>,
        /// Optional target thread ID for the automated follow-up turn
        #[arg(long = "follow-up-thread")]
        follow_up_thread: Option<String>,
        /// Maximum number of follow-up runs for this watch (1..=3, default 1)
        #[arg(long = "follow-up-max-runs")]
        follow_up_max_runs: Option<u32>,
        /// Output machine-readable JSON
        #[arg(long)]
        json: bool,
    },
    /// List Quartermaster watches (alias for `mrd watch list --kind quartermaster`)
    Watches {
        /// Optional status filter (active, completed, expired, canceled, all)
        #[arg(long)]
        status: Option<String>,
        /// Output machine-readable JSON
        #[arg(long)]
        json: bool,
    },
    /// Cancel a Quartermaster watch by task ID (or watch ID)
    Unwatch {
        /// Quartermaster task ID (or watch ID)
        task_id: String,
        /// Output machine-readable JSON
        #[arg(long)]
        json: bool,
    },
}

#[derive(Debug, Subcommand)]
enum NotificationsCommands {
    /// List notifications & watch alerts filtered by triage state
    List {
        /// Triage state filter: active | snoozed | resolved | dismissed | auto_cleared | all
        #[arg(long, default_value = "active")]
        state: String,
        /// Maximum number of notifications to return (1..=500)
        #[arg(long)]
        limit: Option<usize>,
        /// Output machine-readable JSON
        #[arg(long)]
        json: bool,
    },
    /// Create an Inbox notification with optional explicit validity conditions or deadline
    Create {
        /// Notification title
        #[arg(long)]
        title: String,
        /// Notification body
        #[arg(long)]
        body: String,
        /// Urgency: p0_critical | p1_action | p2_digest | p3_silent
        #[arg(long)]
        urgency: Option<String>,
        /// Optional target kind (e.g. github_pr, linear_issue, quartermaster)
        #[arg(long)]
        target_kind: Option<String>,
        /// Optional target ID (e.g. owner/repo#25, ENG-123, t-abc123)
        #[arg(long)]
        target_id: Option<String>,
        /// Optional RFC3339 expiration deadline
        #[arg(long)]
        expires_at: Option<String>,
        /// Optional reason shown when the deadline expires
        #[arg(long)]
        expires_reason: Option<String>,
        /// Explicit ValidityCondition JSON object (repeatable)
        #[arg(long = "condition")]
        conditions: Vec<String>,
        /// Output machine-readable JSON
        #[arg(long)]
        json: bool,
    },
    /// Undo an automatic Inbox clear and restore the notification to Active
    UndoClear {
        /// Notification ID (ULID)
        notification_id: String,
        /// Output machine-readable JSON
        #[arg(long)]
        json: bool,
    },
    /// Evaluate Inbox validity conditions on demand
    RefreshExpiry {
        /// Optional single Notification ID (ULID) to evaluate
        #[arg(long)]
        notification_id: Option<String>,
        /// Output machine-readable JSON
        #[arg(long)]
        json: bool,
    },
    /// Acknowledge a notification
    Acknowledge {
        /// Notification ID (ULID)
        notification_id: String,
        /// Output machine-readable JSON
        #[arg(long)]
        json: bool,
    },
    /// Dismiss a notification
    Dismiss {
        /// Notification ID (ULID)
        notification_id: String,
        /// Output machine-readable JSON
        #[arg(long)]
        json: bool,
    },
    /// Snooze a notification (--minutes, --until RFC3339, or --tomorrow)
    Snooze {
        /// Notification ID (ULID)
        notification_id: String,
        /// Duration in minutes (e.g. 60)
        #[arg(long, conflicts_with_all = ["until", "tomorrow"])]
        minutes: Option<u64>,
        /// Explicit RFC3339 timestamp (e.g. 2026-12-27T14:00:00Z)
        #[arg(long, conflicts_with_all = ["minutes", "tomorrow"])]
        until: Option<String>,
        /// Snooze until tomorrow 09:00 in server local time
        #[arg(long, conflicts_with_all = ["minutes", "until"])]
        tomorrow: bool,
        /// Output machine-readable JSON
        #[arg(long)]
        json: bool,
    },
    /// Resolve a notification
    Resolve {
        /// Notification ID (ULID)
        notification_id: String,
        /// Output machine-readable JSON
        #[arg(long)]
        json: bool,
    },
    /// Reopen a snoozed, resolved, or dismissed notification
    Reopen {
        /// Notification ID (ULID)
        notification_id: String,
        /// Output machine-readable JSON
        #[arg(long)]
        json: bool,
    },
    /// Open a notification in a pre-hydrated read-only Chat triage thread
    OpenInChat {
        /// Notification ID (ULID)
        notification_id: String,
        /// Optional prompt text
        #[arg(long)]
        prompt: Option<String>,
        /// Submit --prompt immediately as a user turn
        #[arg(long)]
        auto_send: bool,
        /// Output machine-readable JSON
        #[arg(long)]
        json: bool,
    },
    /// Cancel the watch linked to a notification and resolve the alert
    Unwatch {
        /// Notification ID (ULID)
        notification_id: String,
        /// Output machine-readable JSON
        #[arg(long)]
        json: bool,
    },
}

#[derive(Debug, Subcommand)]
enum MediaCommands {
    /// Upload an image or audio file to meridiand
    Upload {
        /// Path to image or audio file
        file: PathBuf,
        /// Optional thread ID to associate with the uploaded file
        #[arg(long)]
        thread: Option<String>,
        /// Output machine-readable JSON
        #[arg(long)]
        json: bool,
    },
}

#[derive(Debug, Subcommand)]
enum McpCommands {
    /// List allowed MCP servers (or list tools for a specific server)
    List {
        /// Optional MCP server name to list tools for
        server: Option<String>,
    },
    /// List allowed MCP servers
    Servers,
    /// List tools for an allowed MCP server
    Tools { server: String },
    /// Search bridged MCP tools across allowed servers
    Search {
        /// Search query (matches server name, tool name, or description)
        query: String,
        /// Optional single server filter
        #[arg(long)]
        server: Option<String>,
        /// Maximum number of results to return
        #[arg(long, default_value_t = 20)]
        limit: usize,
    },
    /// Invoke a bridged MCP tool through meridiand
    Call {
        /// Allowed MCP server name (admitter is permanently excluded)
        server: String,
        /// Tool name on the MCP server
        tool: String,
        /// JSON object of tool arguments
        #[arg(long, default_value = "{}")]
        args: String,
        /// Optional thread ID (enables Draft-Before-Send staging for W2 writes)
        #[arg(long, env = "MERIDIAN_THREAD_ID")]
        thread: Option<String>,
    },
}

#[derive(Debug, Subcommand)]
enum ReplayCommands {
    /// Inspect recorded events, Merkle prefix hashes, tool evidence, and compactions from SQLite + CAS
    Inspect {
        /// Filter to a specific thread ID
        #[arg(long)]
        thread: Option<String>,
        /// Filter to a specific turn ID
        #[arg(long)]
        turn: Option<String>,
        /// Reconstruct state up to a specific global_seq
        #[arg(long)]
        at_seq: Option<u64>,
        /// Optional path to export a self-contained offline replay tape JSON
        #[arg(long)]
        export_tape: Option<PathBuf>,
    },
    /// Deterministically replay a historical turn offline from a tape file or turn ID (zero live MCP calls)
    Rerun {
        /// Path to an exported replay tape JSON file, or a turn_id / thread_id / 'latest'
        #[arg(long)]
        tape: String,
        /// Fail with non-zero exit code if any hash/state diverges
        #[arg(long)]
        strict: bool,
    },
}

#[derive(Debug, Subcommand)]
enum EvalCommands {
    /// Execute golden eval axes against production Meridian engines
    Run {
        /// Suite to run: all | tool_accuracy | memory_bitemporal | compaction_recall | security_injection | kv_cache
        #[arg(long, default_value = "all")]
        suite: String,
        /// Exit non-zero if any axis falls below its threshold
        #[arg(long)]
        strict: bool,
        /// Emit machine-readable JSON output
        #[arg(long)]
        json: bool,
    },
}

#[tokio::main]
async fn main() -> ExitCode {
    let cli = Cli::parse();
    let env_url = std::env::var("MERIDIAN_URL").ok();
    let base = resolve_meridian_url(
        cli.url.as_deref(),
        env_url.as_deref(),
        cli.config.as_deref(),
    );
    let http = reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(10))
        .timeout(Duration::from_secs(30))
        .build()
        .unwrap_or_else(|_| reqwest::Client::new());
    // Dedicated streaming HTTP client with NO total request timeout so long SSE chat/voice
    // turns never abort at 30s with "error decoding response body".
    let stream_http = build_streaming_http_client();

    let loaded_cfg = load_config(cli.config.as_deref()).unwrap_or_default();
    let default_data_dir = cli
        .data_dir
        .clone()
        .unwrap_or_else(|| loaded_cfg.data_dir.clone());

    match cli.command {
        Commands::Status => run_status(&http, &base, &default_data_dir, &loaded_cfg).await,

        Commands::Doctor { json: as_json } => {
            run_doctor(
                &http,
                &base,
                cli.config.as_deref(),
                &default_data_dir,
                as_json,
            )
            .await
        }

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
            images,
            prompt,
        } => match run_chat(
            &http,
            &stream_http,
            &base,
            thread,
            harness,
            &images,
            &prompt,
        )
        .await
        {
            Ok(()) => ExitCode::SUCCESS,
            Err(e) => {
                eprintln!("chat failed: {e}");
                ExitCode::FAILURE
            }
        },

        Commands::Media { action } => match action {
            MediaCommands::Upload {
                file,
                thread,
                json: as_json,
            } => run_media_upload(&http, &base, &file, thread.as_deref(), as_json).await,
        },

        Commands::Voice {
            file,
            thread,
            harness,
            send,
            json: as_json,
        } => {
            run_voice(
                &http,
                &stream_http,
                &base,
                &file,
                thread,
                harness,
                send,
                as_json,
            )
            .await
        }

        Commands::Speak {
            target,
            out,
            voice,
            json: as_json,
        } => {
            run_speak(
                &http,
                &base,
                &target,
                out.as_deref(),
                voice.as_deref(),
                as_json,
            )
            .await
        }

        Commands::Mcp { action } => match action {
            McpCommands::List { server: None } | McpCommands::Servers => {
                match http.get(format!("{base}/api/v1/mcp/servers")).send().await {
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
            McpCommands::List {
                server: Some(server),
            }
            | McpCommands::Tools { server } => {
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
            McpCommands::Search {
                query,
                server,
                limit,
            } => {
                let mut req = http
                    .get(format!("{base}/api/v1/mcp/search"))
                    .query(&[("q", query.as_str()), ("limit", &limit.to_string())]);
                if let Some(ref srv) = server {
                    req = req.query(&[("server", srv.as_str())]);
                }
                match req.send().await {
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
            McpCommands::Call {
                server,
                tool,
                args,
                thread,
            } => {
                let parsed_args: Value = match serde_json::from_str(&args) {
                    Ok(v) => v,
                    Err(e) => {
                        eprintln!("invalid --args JSON: {e}");
                        return ExitCode::FAILURE;
                    }
                };
                let mut body = json!({
                    "server": server,
                    "tool": tool,
                    "arguments": parsed_args,
                });
                if let Some(tid) = thread {
                    body["thread_id"] = Value::String(tid);
                }
                match http
                    .post(format!("{base}/api/v1/mcp/call"))
                    .json(&body)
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

        Commands::Replay { action } => match action {
            ReplayCommands::Inspect {
                thread,
                turn,
                at_seq,
                export_tape,
            } => run_replay_inspect(
                &default_data_dir,
                thread.as_deref(),
                turn.as_deref(),
                at_seq,
                export_tape.as_deref(),
            ),
            ReplayCommands::Rerun { tape, strict } => {
                run_replay_rerun(&tape, &default_data_dir, strict)
            }
        },

        Commands::Backup { dest_dir } => run_backup(&default_data_dir, &dest_dir),

        Commands::Eval { action } => match action {
            EvalCommands::Run {
                suite,
                strict,
                json: as_json,
            } => run_eval_command(&suite, strict, as_json),
        },

        Commands::Web { action } => match action {
            WebCommands::Search {
                query,
                limit,
                json: as_json,
            } => run_web_search(&http, &base, &query, limit, as_json).await,
            WebCommands::Fetch {
                target_url,
                max_bytes,
                json: as_json,
            } => run_web_fetch(&http, &base, &target_url, max_bytes, as_json).await,
        },

        Commands::Watch { action } => match action {
            WatchCommands::Add {
                kind,
                target,
                thread,
                log,
                label,
                on_complete,
                follow_up_on,
                follow_up_thread,
                follow_up_max_runs,
                json: as_json,
            } => {
                run_watch_add(
                    &http,
                    &base,
                    &kind,
                    &target,
                    thread,
                    log,
                    label,
                    on_complete,
                    follow_up_on,
                    follow_up_thread,
                    follow_up_max_runs,
                    as_json,
                )
                .await
            }
            WatchCommands::List {
                kind,
                status,
                json: as_json,
            } => run_watch_list(&http, &base, kind, status, as_json).await,
            WatchCommands::Remove { id, json: as_json } => {
                run_watch_remove(&http, &base, &id, as_json).await
            }
        },

        Commands::Qm { action } => match action {
            QmCommands::Watch {
                task_id,
                thread,
                label,
                on_complete,
                follow_up_on,
                follow_up_thread,
                follow_up_max_runs,
                json: as_json,
            } => {
                run_watch_add(
                    &http,
                    &base,
                    "quartermaster",
                    &task_id,
                    thread,
                    None,
                    label,
                    on_complete,
                    follow_up_on,
                    follow_up_thread,
                    follow_up_max_runs,
                    as_json,
                )
                .await
            }
            QmCommands::Watches {
                status,
                json: as_json,
            } => {
                run_watch_list(
                    &http,
                    &base,
                    Some("quartermaster".to_string()),
                    status,
                    as_json,
                )
                .await
            }
            QmCommands::Unwatch {
                task_id,
                json: as_json,
            } => run_qm_unwatch(&http, &base, &task_id, as_json).await,
        },

        Commands::Notifications { action } => match action {
            NotificationsCommands::List {
                state,
                limit,
                json: as_json,
            } => run_notifications_list(&http, &base, &state, limit, as_json).await,
            NotificationsCommands::Create {
                title,
                body,
                urgency,
                target_kind,
                target_id,
                expires_at,
                expires_reason,
                conditions,
                json: as_json,
            } => {
                run_notification_create(
                    &http,
                    &base,
                    title,
                    body,
                    urgency,
                    target_kind,
                    target_id,
                    expires_at,
                    expires_reason,
                    conditions,
                    as_json,
                )
                .await
            }
            NotificationsCommands::UndoClear {
                notification_id,
                json: as_json,
            } => run_notification_undo_clear(&http, &base, &notification_id, as_json).await,
            NotificationsCommands::RefreshExpiry {
                notification_id,
                json: as_json,
            } => {
                run_notification_refresh_expiry(&http, &base, notification_id.as_deref(), as_json)
                    .await
            }
            NotificationsCommands::Acknowledge {
                notification_id,
                json: as_json,
            } => {
                run_notification_triage(
                    &http,
                    &base,
                    &notification_id,
                    json!({ "action": "acknowledge" }),
                    as_json,
                )
                .await
            }
            NotificationsCommands::Dismiss {
                notification_id,
                json: as_json,
            } => {
                run_notification_triage(
                    &http,
                    &base,
                    &notification_id,
                    json!({ "action": "dismiss" }),
                    as_json,
                )
                .await
            }
            NotificationsCommands::Snooze {
                notification_id,
                minutes,
                until,
                tomorrow,
                json: as_json,
            } => {
                let mut payload = serde_json::Map::new();
                payload.insert("action".into(), json!("snooze"));
                if tomorrow {
                    payload.insert("preset".into(), json!("tomorrow"));
                } else if let Some(u) = until {
                    payload.insert("snooze_until".into(), json!(u));
                } else {
                    payload.insert("duration_minutes".into(), json!(minutes.unwrap_or(60)));
                }
                run_notification_triage(
                    &http,
                    &base,
                    &notification_id,
                    Value::Object(payload),
                    as_json,
                )
                .await
            }
            NotificationsCommands::Resolve {
                notification_id,
                json: as_json,
            } => {
                run_notification_triage(
                    &http,
                    &base,
                    &notification_id,
                    json!({ "action": "resolve" }),
                    as_json,
                )
                .await
            }
            NotificationsCommands::Reopen {
                notification_id,
                json: as_json,
            } => {
                run_notification_triage(
                    &http,
                    &base,
                    &notification_id,
                    json!({ "action": "reopen" }),
                    as_json,
                )
                .await
            }
            NotificationsCommands::OpenInChat {
                notification_id,
                prompt,
                auto_send,
                json: as_json,
            } => {
                run_notification_open_in_chat(
                    &http,
                    &base,
                    &notification_id,
                    prompt,
                    auto_send,
                    as_json,
                )
                .await
            }
            NotificationsCommands::Unwatch {
                notification_id,
                json: as_json,
            } => run_notification_unwatch(&http, &base, &notification_id, as_json).await,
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

        Commands::SmokeTest {
            unit,
            meridiand_bin,
            model,
            effort,
            no_systemd,
            timeout_secs,
            json: as_json,
            internal_probe,
        } => {
            smoke_test::run_smoke_test(smoke_test::SmokeTestArgs {
                config_path: cli.config,
                unit_path: unit,
                meridiand_bin,
                model,
                effort,
                no_systemd,
                timeout_secs,
                as_json,
                internal_probe,
            })
            .await
        }
    }
}

pub(crate) fn build_streaming_http_client() -> reqwest::Client {
    reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(10))
        .tcp_keepalive(Duration::from_secs(30))
        .build()
        .unwrap_or_else(|_| reqwest::Client::new())
}

async fn run_status(
    http: &reqwest::Client,
    base: &str,
    data_dir: &Path,
    cfg: &MeridianConfig,
) -> ExitCode {
    let daemon = match http.get(format!("{base}/api/v1/health")).send().await {
        Ok(resp) if resp.status().is_success() => match resp.json::<Value>().await {
            Ok(v) => json!({ "reachable": true, "url": base, "health": v }),
            Err(e) => json!({ "reachable": false, "url": base, "error": e.to_string() }),
        },
        Ok(resp) => json!({ "reachable": false, "url": base, "status": resp.status().as_u16() }),
        Err(e) => json!({ "reachable": false, "url": base, "error": e.to_string() }),
    };

    let harness_policy = if daemon["reachable"].as_bool() == Some(true) {
        let health = &daemon["health"];
        let mut obj = serde_json::Map::new();
        obj.insert("source".into(), json!("daemon"));
        obj.insert(
            "execution_mode".into(),
            health
                .get("execution_mode")
                .cloned()
                .unwrap_or_else(|| json!(cfg.harness.execution_mode)),
        );
        if let Some(bg) = health.get("background_execution_mode") {
            obj.insert("background_execution_mode".into(), bg.clone());
        }
        if let Some(roles) = health.get("role_execution_modes") {
            obj.insert("role_execution_modes".into(), roles.clone());
        }
        Value::Object(obj)
    } else {
        let mut obj = serde_json::Map::new();
        obj.insert("source".into(), json!("config"));
        obj.insert("execution_mode".into(), json!(cfg.harness.execution_mode));
        if let Some(bg) = cfg.harness.background_execution_mode() {
            obj.insert("background_execution_mode".into(), json!(bg));
        }
        let roles = cfg.harness.role_execution_modes();
        if !roles.is_empty() {
            obj.insert("role_execution_modes".into(), json!(roles));
        }
        Value::Object(obj)
    };

    let db_path = data_dir.join("meridian.db");
    let storage_summary = if db_path.exists() {
        match Storage::open(data_dir) {
            Ok(st) => json!({
                "data_dir": data_dir.display().to_string(),
                "db_exists": true,
                "journal_mode": st.journal_mode().unwrap_or_else(|_| "unknown".into()),
                "events": st.event_count().unwrap_or(0),
                "threads": st.list_threads(true).map(|t| t.len()).unwrap_or(0),
                "artifacts": st.list_artifacts(None).map(|a| a.len()).unwrap_or(0),
                "cas_blobs": st.cas_blob_count().unwrap_or(0),
            }),
            Err(e) => json!({
                "data_dir": data_dir.display().to_string(),
                "db_exists": true,
                "error": e.to_string(),
            }),
        }
    } else {
        json!({
            "data_dir": data_dir.display().to_string(),
            "db_exists": false,
        })
    };

    let system_prompt = if daemon["reachable"].as_bool() == Some(true) {
        let health = &daemon["health"];
        json!({
            "source": "daemon",
            "system_prompt_file": health.get("system_prompt_file").cloned().unwrap_or(Value::Null),
            "system_prompt_loaded": health.get("system_prompt_loaded").and_then(|v| v.as_bool()).unwrap_or(false),
            "system_prompt_bytes": health.get("system_prompt_bytes").and_then(|v| v.as_u64()).unwrap_or(0),
            "system_prompt_estimated_tokens": health.get("system_prompt_estimated_tokens").and_then(|v| v.as_u64()).unwrap_or(0),
            "system_prompt_blake3": health.get("system_prompt_blake3").cloned().unwrap_or(Value::Null),
        })
    } else {
        let skill_catalog =
            SkillRegistry::load(Some(&cfg.skills.skills_dir)).render_tier0_catalog_block();
        let loaded = load_system_prompt(
            cfg.system_prompt_file.as_deref(),
            cfg.system_prompt_max_bytes,
            &cfg.mcp.allowed_servers,
            Some(&skill_catalog),
            TIER0_MAX_TOKENS,
        );
        let meta = loaded.metadata();
        json!({
            "source": "config",
            "system_prompt_file": meta.system_prompt_file,
            "system_prompt_loaded": meta.system_prompt_loaded,
            "system_prompt_bytes": meta.system_prompt_bytes,
            "system_prompt_estimated_tokens": meta.system_prompt_estimated_tokens,
            "system_prompt_blake3": meta.system_prompt_blake3,
            "state": meta.state,
        })
    };

    let tailscale = inspect_tailscale_serve();
    let summary = json!({
        "daemon": daemon,
        "harness_policy": harness_policy,
        "system_prompt": system_prompt,
        "storage": storage_summary,
        "tailscale_serve": tailscale,
    });
    println!(
        "{}",
        serde_json::to_string_pretty(&summary).unwrap_or_default()
    );

    if summary["daemon"]["reachable"].as_bool() == Some(true) {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}

async fn run_doctor(
    http: &reqwest::Client,
    base_url: &str,
    config_path: Option<&Path>,
    data_dir: &Path,
    as_json: bool,
) -> ExitCode {
    let mut checks: Vec<Value> = Vec::new();
    let mut all_ok = true;

    let mut record = |name: &str, status: &str, detail: String| {
        if status == "fail" {
            all_ok = false;
        }
        if !as_json {
            let tag = match status {
                "ok" => "[OK]",
                "warn" => "[WARN]",
                _ => "[FAIL]",
            };
            println!("{tag} {name}: {detail}");
        }
        checks.push(json!({ "check": name, "status": status, "detail": detail }));
    };

    // 1. Config sanity check
    let mut config_valid = false;
    let cfg = match load_config(config_path) {
        Ok(c) => match c.validate() {
            Ok(()) => {
                config_valid = true;
                record(
                    "config_sanity",
                    "ok",
                    format!(
                        "loopback={}, execution_mode={}, allowed_mcp_servers={}, admitter_absent=true",
                        c.server.listen_addr,
                        c.harness.execution_mode,
                        c.mcp.allowed_servers.len()
                    ),
                );
                c
            }
            Err(e) => {
                record("config_sanity", "fail", e.to_string());
                MeridianConfig::default()
            }
        },
        Err(e) => {
            record("config_sanity", "fail", e);
            MeridianConfig::default()
        }
    };

    // 1b. Harness execution policy visibility & invariant summary (never leaks secrets/env values)
    if config_valid {
        let chat_mode = cfg.harness.resolve_policy(HarnessRole::Chat).execution_mode;
        let bg_override = cfg.harness.background_execution_mode();
        let bg_effective = cfg
            .harness
            .resolve_policy(HarnessRole::Background)
            .execution_mode;
        let critic_mode = cfg
            .harness
            .resolve_policy(HarnessRole::Critic)
            .execution_mode;
        let bg_summary = match bg_override {
            Some(m) => format!("override({m})"),
            None => format!("inherited({bg_effective})"),
        };
        let role_overrides = cfg.harness.role_execution_modes();
        let roles_summary = if role_overrides.is_empty() {
            "none".to_string()
        } else {
            role_overrides
                .iter()
                .map(|(k, v)| format!("{k}={v}"))
                .collect::<Vec<_>>()
                .join(",")
        };
        let status = if critic_mode != HarnessExecutionMode::Strict {
            "warn"
        } else {
            "ok"
        };
        let any_relaxed = chat_mode != HarnessExecutionMode::Strict
            || bg_effective != HarnessExecutionMode::Strict
            || role_overrides
                .values()
                .any(|m| *m != HarnessExecutionMode::Strict);
        let caveat = if any_relaxed {
            "; unsandboxed/liberal allows local harness commands while MCP/admitter/W2 approvals & strict critic remain enforced"
        } else {
            ""
        };
        record(
            "harness_execution_policy",
            status,
            format!(
                "execution_mode={}, background_execution_mode={}, critic_execution_mode={}, role_overrides={}, agy_sandbox={}, harness_mcp_disabled=true, dangerously_skip_permissions=never{}",
                cfg.harness.execution_mode,
                bg_summary,
                critic_mode,
                roles_summary,
                chat_mode != HarnessExecutionMode::Unsandboxed,
                caveat
            ),
        );
    } else {
        record(
            "harness_execution_policy",
            "fail",
            "unable to evaluate harness execution policy because configuration failed validation"
                .to_string(),
        );
    }

    // 1c. File-driven Tier-0 system prompt validation (never exposes file contents)
    let system_prompt_report = if config_valid {
        let skill_catalog =
            SkillRegistry::load(Some(&cfg.skills.skills_dir)).render_tier0_catalog_block();
        let loaded = load_system_prompt(
            cfg.system_prompt_file.as_deref(),
            cfg.system_prompt_max_bytes,
            &cfg.mcp.allowed_servers,
            Some(&skill_catalog),
            TIER0_MAX_TOKENS,
        );
        let meta = loaded.metadata();
        let path_display = meta.system_prompt_file.as_deref().unwrap_or("null");
        match loaded.state {
            SystemPromptLoadState::Default => {
                record(
                    "system_prompt",
                    "ok",
                    format!(
                        "system_prompt_file=null, system_prompt_loaded=false, bytes=0, estimated_tokens=0, tier0_tokens={}/{}, safety_contract_enforced=true (using built-in default)",
                        meta.tier0_tokens, meta.tier0_max_tokens
                    ),
                );
            }
            SystemPromptLoadState::Loaded => {
                record(
                    "system_prompt",
                    "ok",
                    format!(
                        "system_prompt_file={}, system_prompt_loaded=true, bytes={}, estimated_tokens={}, tier0_tokens={}/{}, blake3={}, safety_contract_enforced=true",
                        path_display,
                        meta.system_prompt_bytes,
                        meta.system_prompt_estimated_tokens,
                        meta.tier0_tokens,
                        meta.tier0_max_tokens,
                        meta.system_prompt_blake3.as_deref().unwrap_or("n/a")
                    ),
                );
            }
            SystemPromptLoadState::Missing | SystemPromptLoadState::Empty => {
                record(
                    "system_prompt",
                    "warn",
                    format!(
                        "system_prompt_file={}, system_prompt_loaded=false, bytes=0, estimated_tokens=0, state={} ({})",
                        path_display,
                        loaded.state.as_str(),
                        meta.warning
                            .as_deref()
                            .unwrap_or("falling back to built-in default")
                    ),
                );
            }
            SystemPromptLoadState::Unreadable
            | SystemPromptLoadState::OverSizeCap
            | SystemPromptLoadState::OverTier0Budget => {
                record(
                    "system_prompt",
                    "fail",
                    format!(
                        "system_prompt_file={}, system_prompt_loaded=false, bytes=0, estimated_tokens=0, state={} ({})",
                        path_display,
                        loaded.state.as_str(),
                        meta.warning
                            .as_deref()
                            .unwrap_or("rejected; runtime falls back to built-in default")
                    ),
                );
            }
        }
        serde_json::to_value(&meta).unwrap_or(Value::Null)
    } else {
        record(
            "system_prompt",
            "fail",
            "unable to evaluate system_prompt_file because configuration failed validation"
                .to_string(),
        );
        Value::Null
    };

    // 2. Three-layer admitter exclusion verification (Layers 1, 2, 3)
    let mut bad_cfg = McpConfig::default();
    bad_cfg.allowed_servers.insert("admitter".into());
    let l1_ok = matches!(
        McpMuxClient::from_config(&bad_cfg),
        Err(McpPolicyError::SecurityPolicyViolation {
            layer: SecurityLayer::ConfigBoot,
            ..
        })
    );
    let valid_mcp = McpMuxClient::from_config(&cfg.mcp);
    let l2_ok = match &valid_mcp {
        Ok(client) => {
            matches!(
                client.resolve_upstream_url("admitter"),
                Err(McpPolicyError::SecurityPolicyViolation {
                    layer: SecurityLayer::Transport,
                    ..
                })
            ) && matches!(
                client.resolve_upstream_url("%61dmitter"),
                Err(McpPolicyError::SecurityPolicyViolation {
                    layer: SecurityLayer::Transport,
                    ..
                })
            )
        }
        Err(_) => false,
    };
    let l3_ok = verify_layer3_admitter_exclusion();
    if l1_ok && l2_ok && l3_ok {
        record(
            "admitter_exclusion_3_layer",
            "ok",
            "Layer 1 (config/boot), Layer 2 (transport URL), and Layer 3 (kernel + catalog + subprocess) all block admitter".to_string(),
        );
    } else {
        record(
            "admitter_exclusion_3_layer",
            "fail",
            format!("admitter exclusion incomplete (L1={l1_ok}, L2={l2_ok}, L3={l3_ok})"),
        );
    }

    // 3. mcp-mux token permissions & reachability
    match &valid_mcp {
        Ok(client) => {
            let tok_health = client.token_health(now_ms());
            let perm_status = if !tok_health.file_exists {
                "warn"
            } else if tok_health.permissions_ok_0600 {
                "ok"
            } else {
                "fail"
            };
            record(
                "mcp_mux_token",
                perm_status,
                format!(
                    "path={}, exists={}, loaded={}, mode={}, perms_0600_ok={}",
                    tok_health.token_path,
                    tok_health.file_exists,
                    tok_health.token_loaded,
                    tok_health.mode_octal.as_deref().unwrap_or("n/a"),
                    tok_health.permissions_ok_0600
                ),
            );
            let probe_url = format!("{}/health", cfg.mcp.base_url.trim_end_matches('/'));
            match http
                .get(&probe_url)
                .timeout(Duration::from_secs(2))
                .send()
                .await
            {
                Ok(resp) => record(
                    "mcp_mux_reachability",
                    "ok",
                    format!(
                        "{} responded HTTP {}",
                        cfg.mcp.base_url,
                        resp.status().as_u16()
                    ),
                ),
                Err(e) => record(
                    "mcp_mux_reachability",
                    "warn",
                    format!("{} unreachable ({e})", cfg.mcp.base_url),
                ),
            }
        }
        Err(e) => {
            record(
                "mcp_mux_token",
                "warn",
                format!("mcp-mux client init warning: {e}"),
            );
        }
    }

    // 4. Harness CLI binaries (agy & pi)
    for bin in ["agy", "pi"] {
        match Command::new(bin).arg("--version").output() {
            Ok(out) if out.status.success() => {
                let ver = String::from_utf8_lossy(&out.stdout).trim().to_string();
                record(&format!("harness_{bin}"), "ok", ver);
            }
            _ => {
                record(
                    &format!("harness_{bin}"),
                    "warn",
                    format!("'{bin}' not found in PATH"),
                );
            }
        }
    }

    // 4a. Media / STT / TTS engine readiness
    {
        let ffmpeg_ok = find_executable_in_path(&cfg.media.ffmpeg_bin).is_some();
        let ffprobe_ok = find_executable_in_path(&cfg.media.ffprobe_bin).is_some();
        let (stt_ok, stt_desc) = probe_stt_status(&cfg);
        let (tts_ok, tts_desc) = probe_tts_status(&cfg);
        let status = if !cfg.media.enabled {
            "warn"
        } else if stt_ok && tts_ok {
            "ok"
        } else {
            "warn"
        };
        record(
            "media_engines",
            status,
            format!(
                "enabled={}, ffmpeg={}, ffprobe={}, stt={}, tts={}",
                cfg.media.enabled, ffmpeg_ok, ffprobe_ok, stt_desc, tts_desc
            ),
        );
    }

    // 4b. Controlled Quartermaster bridge probe (non-fatal WARN when disabled or binary absent)
    if !cfg.quartermaster.enabled {
        record(
            "quartermaster",
            "warn",
            format!("bridge disabled in config (bin={})", cfg.quartermaster.bin),
        );
    } else {
        let probe_timeout = Duration::from_secs(cfg.quartermaster.timeout_secs.clamp(1, 10));
        let mut qm_cmd = tokio::process::Command::new(&cfg.quartermaster.bin);
        qm_cmd.env_clear();
        for key in [
            "PATH",
            "HOME",
            "USER",
            "LOGNAME",
            "TERM",
            "LANG",
            "LC_ALL",
            "TMPDIR",
            "XDG_CONFIG_HOME",
            "XDG_DATA_HOME",
            "XDG_STATE_HOME",
            "XDG_CACHE_HOME",
            "XDG_RUNTIME_DIR",
            "SSL_CERT_FILE",
            "SSL_CERT_DIR",
        ] {
            if let Ok(val) = std::env::var(key) {
                if !val.is_empty() {
                    qm_cmd.env(key, val);
                }
            }
        }
        qm_cmd
            .args(["catchup", "--json"])
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .kill_on_drop(true);
        match qm_cmd.spawn() {
            Ok(child) => {
                match tokio::time::timeout(probe_timeout, child.wait_with_output()).await {
                    Ok(Ok(out)) if out.status.success() => {
                        record(
                            "quartermaster",
                            "ok",
                            format!(
                                "bin={}, read-only catchup probe succeeded (require_approval_for_dispatch={})",
                                cfg.quartermaster.bin,
                                cfg.quartermaster.require_approval_for_dispatch
                            ),
                        );
                    }
                    Ok(Ok(out)) => {
                        let stderr = String::from_utf8_lossy(&out.stderr).trim().to_string();
                        let detail = if stderr.is_empty() {
                            format!("exit status {:?}", out.status.code())
                        } else {
                            stderr.chars().take(160).collect()
                        };
                        record(
                            "quartermaster",
                            "warn",
                            format!("'{}' probe failed ({detail})", cfg.quartermaster.bin),
                        );
                    }
                    Ok(Err(e)) => {
                        record(
                            "quartermaster",
                            "warn",
                            format!("'{}' probe I/O error: {e}", cfg.quartermaster.bin),
                        );
                    }
                    Err(_) => {
                        record(
                            "quartermaster",
                            "warn",
                            format!(
                                "'{}' probe timed out after {}s",
                                cfg.quartermaster.bin,
                                probe_timeout.as_secs()
                            ),
                        );
                    }
                }
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                record(
                    "quartermaster",
                    "warn",
                    format!("'{}' not found in PATH", cfg.quartermaster.bin),
                );
            }
            Err(e) => {
                record(
                    "quartermaster",
                    "warn",
                    format!("unable to spawn '{}': {e}", cfg.quartermaster.bin),
                );
            }
        }
    }

    // 5. Tailscale Serve status (never Funnel!)
    let ts = inspect_tailscale_serve();
    if ts["funnel_detected"].as_bool() == Some(true) {
        record(
            "tailscale_serve",
            "fail",
            "tailscale funnel detected; public internet exposure is prohibited (use tailscale serve only)".to_string(),
        );
    } else if ts["available"].as_bool() == Some(true) {
        record(
            "tailscale_serve",
            "ok",
            ts["summary"].as_str().unwrap_or("configured").to_string(),
        );
    } else {
        record(
            "tailscale_serve",
            "warn",
            ts["summary"]
                .as_str()
                .unwrap_or("tailscale CLI unavailable")
                .to_string(),
        );
    }

    // 6. SQLite PRAGMA integrity_check & WAL mode
    let db_path = data_dir.join("meridian.db");
    if db_path.exists() {
        match Storage::open(data_dir) {
            Ok(storage) => match storage.verify_integrity() {
                Ok(res) if res.trim() == "ok" => {
                    let mode = storage.journal_mode().unwrap_or_else(|_| "unknown".into());
                    let evs = storage.event_count().unwrap_or(0);
                    record(
                        "sqlite_integrity",
                        "ok",
                        format!(
                            "db={}, integrity=ok, journal_mode={mode}, events={evs}",
                            db_path.display()
                        ),
                    );
                }
                Ok(other) => record(
                    "sqlite_integrity",
                    "fail",
                    format!("PRAGMA integrity_check returned: {other}"),
                ),
                Err(e) => record("sqlite_integrity", "fail", e.to_string()),
            },
            Err(e) => record(
                "sqlite_integrity",
                "fail",
                format!("unable to open {}: {e}", data_dir.display()),
            ),
        }
    } else {
        record(
            "sqlite_integrity",
            "warn",
            format!("no database yet at {}", db_path.display()),
        );
    }

    // 7. Disk space check
    match check_disk_space(data_dir) {
        Some((avail_bytes, total_bytes)) => {
            let avail_gib = (avail_bytes as f64) / (1024.0 * 1024.0 * 1024.0);
            let total_gib = (total_bytes as f64) / (1024.0 * 1024.0 * 1024.0);
            let st = if avail_bytes < 100 * 1024 * 1024 {
                "fail"
            } else if avail_bytes < 1024 * 1024 * 1024 {
                "warn"
            } else {
                "ok"
            };
            record(
                "disk_space",
                st,
                format!("{avail_gib:.2} GiB free / {total_gib:.2} GiB total"),
            );
        }
        None => record("disk_space", "warn", "unable to query statvfs".to_string()),
    }

    // 8. Resolved MERIDIAN_URL reachability
    match tokio::time::timeout(
        Duration::from_secs(3),
        http.get(format!("{base_url}/api/v1/health")).send(),
    )
    .await
    {
        Ok(Ok(resp)) if resp.status().is_success() => {
            let body: Value = resp.json().await.unwrap_or(Value::Null);
            let ver = body["version"].as_str().unwrap_or("unknown");
            record(
                "daemon_reachability",
                "ok",
                format!("reachable at {base_url} (version={ver})"),
            );
        }
        Ok(Ok(resp)) => record(
            "daemon_reachability",
            "warn",
            format!("{base_url}/api/v1/health returned HTTP {}", resp.status()),
        ),
        Ok(Err(e)) => record(
            "daemon_reachability",
            "warn",
            format!("meridiand unreachable at {base_url}: {e}"),
        ),
        Err(_) => record(
            "daemon_reachability",
            "warn",
            format!("timed out reaching {base_url}/api/v1/health"),
        ),
    }

    // 9. agy model/effort consistency across [harness] and [proactive]
    {
        let chat = cfg.resolve_chat_agy_model();
        let pro = cfg.resolve_proactive_agy_model();
        let chat_res = meridian_types::validate_agy_model_effort(
            "[harness]",
            chat.agy_model.as_deref(),
            chat.agy_effort.as_deref(),
        );
        let pro_res = meridian_types::validate_agy_model_effort(
            "[proactive]",
            pro.agy_model.as_deref(),
            pro.agy_effort.as_deref(),
        );
        match (chat_res, pro_res) {
            (Ok(()), Ok(())) => record(
                "agy_model_effort",
                "ok",
                format!(
                    "chat=({:?}, {:?}) proactive=({:?}, {:?})",
                    chat.agy_model, chat.agy_effort, pro.agy_model, pro.agy_effort
                ),
            ),
            (Err(e), _) | (_, Err(e)) => record("agy_model_effort", "fail", e.to_string()),
        }
    }

    // 10. Systemd user unit hardening check (if installed)
    {
        let unit_path = std::env::var("XDG_CONFIG_HOME")
            .map(PathBuf::from)
            .ok()
            .or_else(|| {
                std::env::var("HOME")
                    .ok()
                    .map(|h| PathBuf::from(h).join(".config"))
            })
            .map(|c| c.join("systemd/user/meridiand.service"));
        if let Some(up) = unit_path.filter(|p| p.exists()) {
            match std::fs::read_to_string(&up) {
                Ok(content) => {
                    let mut issues: Vec<String> = Vec::new();
                    if let Some(line) = content
                        .lines()
                        .map(str::trim)
                        .find(|l| l.starts_with("RestrictNamespaces="))
                    {
                        let ns: Vec<&str> = line
                            .trim_start_matches("RestrictNamespaces=")
                            .split_whitespace()
                            .collect();
                        for req in ["user", "mnt", "pid", "uts", "net"] {
                            if !ns.contains(&req) {
                                issues.push(format!("RestrictNamespaces missing '{req}'"));
                            }
                        }
                    }
                    for bad in [
                        "ProtectKernelTunables=yes",
                        "ProtectKernelLogs=yes",
                        "ProtectHostname=yes",
                    ] {
                        if content.lines().map(str::trim).any(|l| l == bad) {
                            issues.push(format!("contains {bad} (blocks /proc mount)"));
                        }
                    }
                    if let Ok(unit_props) = smoke_test::parse_systemd_unit_with_dropins(&up) {
                        let skills_reg = SkillRegistry::load(Some(&cfg.skills.skills_dir));
                        let manifest = smoke_test::derive_skill_probes(&cfg, &skills_reg, None);
                        for probe in manifest.paths.into_iter().filter(|p| p.requires_write) {
                            if !smoke_test::unit_covers_writable_path(&unit_props, &probe.path) {
                                issues.push(format!(
                                    "ProtectSystem=strict leaves {} read-only (add -{} to ReadWritePaths=)",
                                    probe.path.display(),
                                    probe.path.display()
                                ));
                            }
                        }
                    }
                    if issues.is_empty() {
                        record(
                            "systemd_unit",
                            "ok",
                            format!(
                                "{} allows agy sandbox namespaces, /proc mount, and derived writable project roots",
                                up.display()
                            ),
                        );
                    } else {
                        record(
                            "systemd_unit",
                            "warn",
                            format!("{}: {}", up.display(), issues.join("; ")),
                        );
                    }
                }
                Err(e) => record(
                    "systemd_unit",
                    "warn",
                    format!("could not read {}: {e}", up.display()),
                ),
            }
        } else {
            record(
                "systemd_unit",
                "warn",
                "~/.config/systemd/user/meridiand.service not installed".to_string(),
            );
        }
    }

    // 11. Live MCP bridge tools/list probe
    if let Ok(mcp_client) = McpMuxClient::from_config(&cfg.mcp) {
        let first_server = mcp_client
            .allowed_servers()
            .into_iter()
            .next()
            .map(|s| s.name);
        if let Some(srv) = first_server {
            match tokio::time::timeout(Duration::from_secs(3), mcp_client.list_tools(&srv)).await {
                Ok(Ok(tools)) => record(
                    "mcp_bridge_live",
                    "ok",
                    format!("mcp-mux responded for '{srv}' ({} tools)", tools.len()),
                ),
                Ok(Err(e)) => record(
                    "mcp_bridge_live",
                    "warn",
                    format!("mcp-mux tools/list for '{srv}' failed: {e}"),
                ),
                Err(_) => record(
                    "mcp_bridge_live",
                    "warn",
                    format!("mcp-mux tools/list for '{srv}' timed out"),
                ),
            }
        } else {
            record(
                "mcp_bridge_live",
                "warn",
                "no allowed MCP servers configured".to_string(),
            );
        }
    }

    // 12. Backup timer status (non-fatal warning when systemd is not used)
    match Command::new("systemctl")
        .args(["--user", "is-active", "meridian-backup.timer"])
        .output()
    {
        Ok(out) if out.status.success() => {
            let state = String::from_utf8_lossy(&out.stdout).trim().to_string();
            record(
                "backup_timer",
                "ok",
                format!("meridian-backup.timer is {state}"),
            );
        }
        Ok(out) => {
            let state = String::from_utf8_lossy(&out.stdout).trim().to_string();
            record(
                "backup_timer",
                "warn",
                format!(
                    "meridian-backup.timer is {}",
                    if state.is_empty() { "inactive" } else { &state }
                ),
            );
        }
        Err(_) => record(
            "backup_timer",
            "warn",
            "systemctl unavailable; skipping meridian-backup.timer check".to_string(),
        ),
    }

    if as_json {
        println!(
            "{}",
            serde_json::to_string_pretty(&json!({
                "ok": all_ok,
                "system_prompt": system_prompt_report,
                "checks": checks
            }))
            .unwrap_or_default()
        );
    }

    if all_ok {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}

fn verify_layer3_admitter_exclusion() -> bool {
    let catalog = ProgressiveToolCatalog::with_defaults(default_allowed_server_set());
    if catalog.search_tools("admitter", None, &[], 5).is_ok() {
        return false;
    }
    let mut state = KernelState::with_defaults(303);
    let Ok(t) = Kernel::step(
        &mut state,
        KernelInput::CreateThread {
            title: "Doctor".into(),
            default_tier: ModelTier::T1Balanced,
            harness_kind: HarnessKind::Mock,
        },
        1_000,
    ) else {
        return false;
    };
    let Some(tid) = t.events[0].thread_id else {
        return false;
    };
    if Kernel::step(
        &mut state,
        KernelInput::SubmitUserMessage {
            thread_id: tid,
            text: "check".into(),
            attachment_hashes: vec![],
            budget: BudgetEnvelope::default(),
            device_id: "doctor".into(),
            harness_override: None,
            context: TurnContextBundle::default(),
        },
        2_000,
    )
    .is_err()
    {
        return false;
    }
    let Some(turn_id) = state.threads[&tid].active_turn_id else {
        return false;
    };
    let Ok(out) = Kernel::step(
        &mut state,
        KernelInput::RequestToolCall {
            thread_id: tid,
            turn_id,
            server: "admitter".into(),
            tool: "request_access".into(),
            cap: CapabilityClass::R2ReadExternal,
            args_json: "{}".into(),
        },
        2_500,
    ) else {
        return false;
    };
    !out.effects
        .iter()
        .any(|e| matches!(e, meridian_kernel::Effect::ExecuteMcpTool { .. }))
        && !state.security_violations.is_empty()
}

fn run_replay_inspect(
    data_dir: &Path,
    thread_filter: Option<&str>,
    turn_filter: Option<&str>,
    at_seq: Option<u64>,
    export_tape_path: Option<&Path>,
) -> ExitCode {
    let storage = match Storage::open(data_dir) {
        Ok(s) => s,
        Err(e) => {
            eprintln!("failed to open {}: {e}", data_dir.display());
            return ExitCode::FAILURE;
        }
    };
    let all_events = match storage.load_all_events() {
        Ok(e) => e,
        Err(e) => {
            eprintln!("failed to load events: {e}");
            return ExitCode::FAILURE;
        }
    };

    let target_thread = thread_filter.and_then(|s| ThreadId::from_str(s).ok());
    let target_turn = turn_filter.and_then(|s| TurnId::from_str(s).ok());

    let mut state = KernelState::with_defaults(0);
    let mut replayed = 0usize;
    for ev in &all_events {
        if let Some(limit) = at_seq {
            if ev.global_seq > limit {
                break;
            }
        }
        if let Err(e) = Kernel::apply_event(&mut state, ev) {
            eprintln!("replay error at seq {}: {e}", ev.global_seq);
            return ExitCode::FAILURE;
        }
        replayed += 1;
    }

    if let Some(out_path) = export_tape_path {
        let selector = turn_filter.or(thread_filter).unwrap_or("latest");
        match export_turn_tape(&storage, selector, now_ms()) {
            Ok(tape) => {
                let bytes = serde_json::to_vec_pretty(&tape).unwrap_or_default();
                if let Err(e) = std::fs::write(out_path, bytes) {
                    eprintln!("failed to write tape to {}: {e}", out_path.display());
                    return ExitCode::FAILURE;
                }
            }
            Err(e) => {
                eprintln!("failed to export replay tape: {e}");
                return ExitCode::FAILURE;
            }
        }
    }

    let threads: Vec<Value> = state
        .threads
        .values()
        .filter(|t| target_thread.is_none_or(|id| t.thread_id == id))
        .map(|t| {
            json!({
                "thread_id": t.thread_id,
                "title": t.title,
                "mounted_tools": t.mounted_tools,
                "mounted_skills": t.mounted_skills,
                "last_stream_seq": t.last_stream_seq,
                "compactions": state.compaction_nodes.get(&t.thread_id).map(|v| v.len()).unwrap_or(0),
            })
        })
        .collect();

    let turns: Vec<Value> = state
        .turns
        .values()
        .filter(|t| {
            target_thread.is_none_or(|id| t.thread_id == id)
                && target_turn.is_none_or(|id| t.turn_id == id)
        })
        .map(|t| {
            json!({
                "turn_id": t.turn_id,
                "thread_id": t.thread_id,
                "state": t.state,
                "prefix_hash_t0": t.prefix_hash_t0.map(|h| h.to_hex()),
                "prefix_hash_t1": t.prefix_hash_t1.map(|h| h.to_hex()),
                "prefix_hash_t2": t.prefix_hash_t2.map(|h| h.to_hex()),
                "usage": t.usage,
            })
        })
        .collect();

    let tool_calls: Vec<Value> = state
        .tool_calls
        .values()
        .filter(|tc| {
            target_thread.is_none_or(|id| tc.thread_id == id)
                && target_turn.is_none_or(|id| tc.turn_id == id)
        })
        .map(|tc| {
            json!({
                "call_id": tc.call_id,
                "turn_id": tc.turn_id,
                "server": tc.server,
                "tool": tc.tool_name,
                "state": tc.state,
                "output_cas_hash": tc.output_cas_hash.map(|h| h.to_hex()),
            })
        })
        .collect();

    let summary = json!({
        "data_dir": data_dir.display().to_string(),
        "events_inspected": replayed,
        "at_seq": at_seq,
        "canonical_state_hash": state.canonical_hash().to_hex(),
        "threads": threads,
        "turns": turns,
        "tool_calls": tool_calls,
        "artifacts": state.artifacts.len(),
        "exported_tape": export_tape_path.map(|p| p.display().to_string()),
    });
    println!(
        "{}",
        serde_json::to_string_pretty(&summary).unwrap_or_default()
    );
    ExitCode::SUCCESS
}

fn run_replay_rerun(tape_arg: &str, data_dir: &Path, strict: bool) -> ExitCode {
    let tape_path = Path::new(tape_arg);
    let tape: ReplayTape = if tape_path.exists() && tape_path.is_file() {
        match std::fs::read(tape_path) {
            Ok(bytes) => match serde_json::from_slice(&bytes) {
                Ok(t) => t,
                Err(e) => {
                    eprintln!("failed to parse replay tape {}: {e}", tape_path.display());
                    return ExitCode::FAILURE;
                }
            },
            Err(e) => {
                eprintln!("failed to read replay tape {}: {e}", tape_path.display());
                return ExitCode::FAILURE;
            }
        }
    } else {
        match Storage::open(data_dir) {
            Ok(storage) => match export_turn_tape(&storage, tape_arg, now_ms()) {
                Ok(t) => t,
                Err(e) => {
                    eprintln!(
                        "failed to load turn/thread '{tape_arg}' from {}: {e}",
                        data_dir.display()
                    );
                    return ExitCode::FAILURE;
                }
            },
            Err(e) => {
                eprintln!("failed to open {}: {e}", data_dir.display());
                return ExitCode::FAILURE;
            }
        }
    };

    match rerun_tape_offline(&tape) {
        Ok(report) => {
            println!(
                "{}",
                serde_json::to_string_pretty(&report).unwrap_or_default()
            );
            if report.reproducible || !strict {
                ExitCode::SUCCESS
            } else {
                eprintln!("replay rerun verification failed reproducibility check");
                ExitCode::FAILURE
            }
        }
        Err(e) => {
            eprintln!("offline replay rerun failed: {e}");
            ExitCode::FAILURE
        }
    }
}

fn run_backup(data_dir: &Path, dest_dir: &Path) -> ExitCode {
    let started = Instant::now();
    let storage = match Storage::open(data_dir) {
        Ok(s) => s,
        Err(e) => {
            eprintln!(
                "failed to open Meridian storage at {}: {e}",
                data_dir.display()
            );
            return ExitCode::FAILURE;
        }
    };
    match storage.backup_to_dir(dest_dir, now_ms()) {
        Ok(manifest) => {
            let out = json!({
                "status": "ok",
                "source_data_dir": data_dir.display().to_string(),
                "backup_dir": dest_dir.display().to_string(),
                "elapsed_ms": started.elapsed().as_millis() as u64,
                "manifest": manifest,
            });
            println!("{}", serde_json::to_string_pretty(&out).unwrap_or_default());
            ExitCode::SUCCESS
        }
        Err(e) => {
            eprintln!("backup failed: {e}");
            ExitCode::FAILURE
        }
    }
}

fn run_eval_command(suite_raw: &str, strict: bool, as_json: bool) -> ExitCode {
    let suite = match EvalSuiteKind::parse(suite_raw) {
        Ok(s) => s,
        Err(e) => {
            eprintln!("{e}");
            return ExitCode::from(64);
        }
    };
    let report = run_eval_suite(suite, EvalThresholds::default());
    if as_json {
        println!(
            "{}",
            serde_json::to_string_pretty(&report).unwrap_or_default()
        );
    } else {
        println!("Meridian 5-Axis Evaluation Suite ({suite_raw})");
        println!("================================================================");
        for axis in &report.axes {
            let status = if axis.passed { "PASS" } else { "FAIL" };
            println!(
                "[{status}] {:<26} score={:>6.2}%  threshold>={:>6.2}%  ({}/{} cases, {}ms)",
                axis.axis,
                axis.score * 100.0,
                axis.threshold * 100.0,
                axis.cases_passed,
                axis.cases_total,
                axis.elapsed_ms
            );
        }
        println!("----------------------------------------------------------------");
        println!(
            "Overall: {} (aggregate={:.2}%, elapsed={}ms)",
            if report.all_passed { "PASS" } else { "FAIL" },
            (report.aggregate_bps as f64) / 100.0,
            report.elapsed_ms
        );
    }

    if strict && !report.all_passed {
        ExitCode::FAILURE
    } else {
        ExitCode::SUCCESS
    }
}

fn inspect_tailscale_serve() -> Value {
    match Command::new("tailscale").args(["serve", "status"]).output() {
        Ok(out) => {
            let stdout = String::from_utf8_lossy(&out.stdout).trim().to_string();
            let stderr = String::from_utf8_lossy(&out.stderr).trim().to_string();
            let combined = format!("{stdout}\n{stderr}");
            let funnel_detected = combined.to_ascii_lowercase().contains("funnel on");
            let summary = if !stdout.is_empty() {
                stdout.lines().take(4).collect::<Vec<_>>().join(" | ")
            } else if !stderr.is_empty() {
                stderr
            } else {
                "no active tailscale serve config".to_string()
            };
            json!({
                "available": out.status.success(),
                "funnel_detected": funnel_detected,
                "summary": summary,
            })
        }
        Err(_) => json!({
            "available": false,
            "funnel_detected": false,
            "summary": "tailscale CLI not found in PATH",
        }),
    }
}

fn check_disk_space(path: &Path) -> Option<(u64, u64)> {
    let mut probe = path.to_path_buf();
    while !probe.exists() {
        if !probe.pop() {
            probe = PathBuf::from("/");
            break;
        }
    }
    let c_path = CString::new(probe.to_string_lossy().as_bytes()).ok()?;
    let mut stat: libc::statvfs = unsafe { std::mem::zeroed() };
    let rc = unsafe { libc::statvfs(c_path.as_ptr(), &mut stat) };
    if rc != 0 {
        return None;
    }
    let frsize = stat.f_frsize as u64;
    let avail = (stat.f_bavail as u64).saturating_mul(frsize);
    let total = (stat.f_blocks as u64).saturating_mul(frsize);
    Some((avail, total))
}

pub(crate) fn load_config(explicit: Option<&Path>) -> Result<MeridianConfig, String> {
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

pub(crate) fn now_ms() -> TimestampMs {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as TimestampMs
}

async fn run_chat(
    http: &reqwest::Client,
    stream_http: &reqwest::Client,
    base: &str,
    thread: Option<String>,
    harness: Option<String>,
    images: &[PathBuf],
    prompt: &str,
) -> Result<(), String> {
    if prompt.trim().is_empty() && images.is_empty() {
        return Err("provide a prompt or at least one --image attachment".to_string());
    }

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

    let mut media_ids = Vec::with_capacity(images.len());
    for img_path in images {
        let uploaded = upload_media_file(http, base, img_path, Some(&thread_id)).await?;
        let mid = uploaded["media_id"]
            .as_str()
            .ok_or_else(|| format!("upload response missing media_id: {uploaded}"))?
            .to_string();
        media_ids.push(mid);
    }

    submit_and_stream_chat(
        http,
        stream_http,
        base,
        &thread_id,
        harness.as_deref(),
        prompt,
        &media_ids,
    )
    .await
}

async fn submit_and_stream_chat(
    http: &reqwest::Client,
    stream_http: &reqwest::Client,
    base: &str,
    thread_id: &str,
    harness: Option<&str>,
    prompt: &str,
    media_ids: &[String],
) -> Result<(), String> {
    let sse_resp = stream_http
        .get(format!("{base}/api/v1/stream?thread_id={thread_id}"))
        .send()
        .await
        .map_err(|e| e.to_string())?;

    let mut msg_body = json!({ "text": prompt, "device_id": "mrd-cli" });
    if !media_ids.is_empty() {
        msg_body["media_ids"] = json!(media_ids);
    }
    if let Some(h) = harness {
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
    let mut target_turn_id = post_val["turn_id"]
        .as_str()
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let pending_queue_id = if post_val["queued"].as_bool() == Some(true) {
        let pos = post_val["queue_position"].as_u64().unwrap_or(1);
        eprintln!(
            "[meridian] queued behind an active background turn (position {pos}); waiting to start..."
        );
        post_val["queue_id"].as_str().map(str::to_string)
    } else {
        None
    };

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
                let kind = frame.get("kind").and_then(|v| v.as_str()).unwrap_or("");
                if target_turn_id.is_none() {
                    if kind == "queue_dispatched"
                        && frame.get("queue_id").and_then(|v| v.as_str())
                            == pending_queue_id.as_deref()
                        && let Some(tid) = frame.get("turn_id").and_then(|v| v.as_str())
                    {
                        target_turn_id = Some(tid.to_string());
                    }
                    continue;
                }
                if frame.get("turn_id").and_then(|v| v.as_str()) != target_turn_id.as_deref() {
                    continue;
                }
                match kind {
                    "delta" => {
                        if let Some(d) = frame.get("delta").and_then(|v| v.as_str()) {
                            print!("{d}");
                            let _ = std::io::stdout().flush();
                            printed_any = true;
                        }
                    }
                    "turn_backgrounded" => {
                        eprintln!(
                            "[meridian] turn moved to background; continuing to wait for final response..."
                        );
                    }
                    "message" => {
                        let role = frame.pointer("/message/role").and_then(|v| v.as_str());
                        if role == Some("system") {
                            if let Some(t) = frame
                                .pointer("/message/content_text")
                                .and_then(|v| v.as_str())
                            {
                                eprintln!("[meridian] {t}");
                            }
                        } else if !printed_any && role == Some("assistant") {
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
                            if st == "interrupted" {
                                let reason = frame
                                    .get("reason")
                                    .and_then(|v| v.as_str())
                                    .unwrap_or("interrupted");
                                return Err(format!("turn interrupted: {reason}"));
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

fn detect_cli_media_mime(path: &Path, bytes: &[u8]) -> Option<&'static str> {
    if bytes.len() >= 8 && &bytes[0..8] == b"\x89PNG\r\n\x1a\n" {
        return Some("image/png");
    }
    if bytes.len() >= 3 && bytes[0] == 0xFF && bytes[1] == 0xD8 && bytes[2] == 0xFF {
        return Some("image/jpeg");
    }
    if bytes.len() >= 6 && (&bytes[0..6] == b"GIF87a" || &bytes[0..6] == b"GIF89a") {
        return Some("image/gif");
    }
    if bytes.len() >= 12 && &bytes[0..4] == b"RIFF" && &bytes[8..12] == b"WEBP" {
        return Some("image/webp");
    }
    if bytes.len() >= 12 && &bytes[0..4] == b"RIFF" && &bytes[8..12] == b"WAVE" {
        return Some("audio/wav");
    }
    if bytes.len() >= 4 && bytes[0..4] == [0x1A, 0x45, 0xDF, 0xA3] {
        return Some("audio/webm");
    }
    if bytes.len() >= 8 && &bytes[4..8] == b"ftyp" {
        return Some("audio/mp4");
    }
    if bytes.len() >= 4 && &bytes[0..4] == b"OggS" {
        return Some("audio/ogg");
    }
    if (bytes.len() >= 3 && &bytes[0..3] == b"ID3")
        || (bytes.len() >= 2
            && bytes[0] == 0xFF
            && (bytes[1] & 0xE0) == 0xE0
            && (bytes[1] & 0x18) != 0x08
            && (bytes[1] & 0x06) != 0x00)
    {
        return Some("audio/mpeg");
    }
    let ext = path
        .extension()
        .and_then(|e| e.to_str())
        .map(|s| s.to_ascii_lowercase())?;
    match ext.as_str() {
        "png" => Some("image/png"),
        "jpg" | "jpeg" => Some("image/jpeg"),
        "webp" => Some("image/webp"),
        "gif" => Some("image/gif"),
        "webm" => Some("audio/webm"),
        "m4a" | "mp4" => Some("audio/mp4"),
        "mp3" => Some("audio/mpeg"),
        "ogg" => Some("audio/ogg"),
        "wav" => Some("audio/wav"),
        _ => None,
    }
}

async fn upload_media_file(
    http: &reqwest::Client,
    base: &str,
    path: &Path,
    thread_id: Option<&str>,
) -> Result<Value, String> {
    let bytes = std::fs::read(path).map_err(|e| format!("reading '{}': {e}", path.display()))?;
    if bytes.is_empty() {
        return Err(format!("file '{}' is empty", path.display()));
    }
    let mime = detect_cli_media_mime(path, &bytes).ok_or_else(|| {
        format!(
            "unsupported media file '{}': expected png, jpg, webp, gif, webm, m4a/mp4, mp3, ogg, or wav",
            path.display()
        )
    })?;
    let mut url = format!("{base}/api/v1/media/upload");
    if let Some(tid) = thread_id {
        url.push_str(&format!("?thread_id={tid}"));
    }
    let resp = http
        .post(&url)
        .header(reqwest::header::CONTENT_TYPE, mime)
        .body(bytes)
        .send()
        .await
        .map_err(|e| format!("upload failed: {e}"))?;
    let status = resp.status();
    let val: Value = resp.json().await.unwrap_or(Value::Null);
    if !status.is_success() {
        let detail = val["detail"]
            .as_str()
            .or_else(|| val["error"].as_str())
            .unwrap_or("upload rejected");
        return Err(format!("HTTP {}: {detail}", status.as_u16()));
    }
    Ok(val)
}

async fn run_media_upload(
    http: &reqwest::Client,
    base: &str,
    file: &Path,
    thread_id: Option<&str>,
    as_json: bool,
) -> ExitCode {
    match upload_media_file(http, base, file, thread_id).await {
        Ok(val) => {
            if as_json {
                println!("{}", serde_json::to_string_pretty(&val).unwrap_or_default());
            } else {
                println!(
                    "Uploaded {} ({}, {} bytes) -> {}",
                    val["media_id"].as_str().unwrap_or(""),
                    val["mime_type"].as_str().unwrap_or(""),
                    val["byte_size"].as_u64().unwrap_or(0),
                    val["url"].as_str().unwrap_or("")
                );
            }
            ExitCode::SUCCESS
        }
        Err(e) => {
            eprintln!("media upload failed: {e}");
            ExitCode::FAILURE
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_voice(
    http: &reqwest::Client,
    stream_http: &reqwest::Client,
    base: &str,
    file: &Path,
    thread: Option<String>,
    harness: Option<String>,
    send: bool,
    as_json: bool,
) -> ExitCode {
    let bytes = match std::fs::read(file) {
        Ok(b) if !b.is_empty() => b,
        Ok(_) => {
            eprintln!("voice file '{}' is empty", file.display());
            return ExitCode::FAILURE;
        }
        Err(e) => {
            eprintln!("failed to read '{}': {e}", file.display());
            return ExitCode::FAILURE;
        }
    };
    let Some(mime) = detect_cli_media_mime(file, &bytes) else {
        eprintln!("unsupported audio file '{}'", file.display());
        return ExitCode::FAILURE;
    };
    let mut url = format!("{base}/api/v1/media/voice");
    if let Some(ref tid) = thread {
        url.push_str(&format!("?thread_id={tid}"));
    }

    let resp = match http
        .post(&url)
        .header(reqwest::header::CONTENT_TYPE, mime)
        .body(bytes)
        .send()
        .await
    {
        Ok(r) => r,
        Err(e) => {
            eprintln!("meridiand unreachable at {base}: {e}");
            return ExitCode::FAILURE;
        }
    };
    let status = resp.status();
    let val: Value = resp.json().await.unwrap_or(Value::Null);
    if !status.is_success() {
        if as_json {
            println!("{}", serde_json::to_string_pretty(&val).unwrap_or_default());
        } else {
            let detail = val["detail"]
                .as_str()
                .or_else(|| val["error"].as_str())
                .unwrap_or("voice upload failed");
            eprintln!("error (HTTP {}): {detail}", status.as_u16());
        }
        return ExitCode::FAILURE;
    }

    let media_id = val["media_id"].as_str().unwrap_or("").to_string();
    let transcript = val["transcript"].as_str().map(str::to_string);
    let transcript_status = val["transcript_status"].as_str().unwrap_or("unknown");

    if as_json && thread.is_none() && !send {
        println!("{}", serde_json::to_string_pretty(&val).unwrap_or_default());
        return ExitCode::SUCCESS;
    }

    if !as_json {
        println!(
            "Voice clip {} stored ({}) -> {}",
            media_id,
            val["mime_type"].as_str().unwrap_or(""),
            val["url"].as_str().unwrap_or("")
        );
        if let Some(ref tr) = transcript {
            println!("Transcript: {tr}");
        } else {
            let reason = val["detail"]
                .as_str()
                .or_else(|| val["transcript_error"].as_str())
                .unwrap_or("transcript unavailable");
            println!("Transcript ({transcript_status}): {reason}");
        }
    }

    if thread.is_some() || send {
        let tid = match thread {
            Some(existing) => existing,
            None => {
                let mut body = json!({ "title": "Voice Memo" });
                if let Some(ref h) = harness {
                    body["harness_kind"] = json!(h);
                }
                match http
                    .post(format!("{base}/api/v1/threads"))
                    .json(&body)
                    .send()
                    .await
                {
                    Ok(r) => match r.json::<Value>().await {
                        Ok(tv) => match tv["thread"]["thread_id"].as_str() {
                            Some(s) => s.to_string(),
                            None => {
                                eprintln!("unexpected create thread response: {tv}");
                                return ExitCode::FAILURE;
                            }
                        },
                        Err(e) => {
                            eprintln!("failed to parse create thread response: {e}");
                            return ExitCode::FAILURE;
                        }
                    },
                    Err(e) => {
                        eprintln!("failed to create thread: {e}");
                        return ExitCode::FAILURE;
                    }
                }
            }
        };
        let msg_text = transcript
            .filter(|t| !t.trim().is_empty())
            .unwrap_or_else(|| "[voice memo]".to_string());
        if let Err(e) = submit_and_stream_chat(
            http,
            stream_http,
            base,
            &tid,
            harness.as_deref(),
            &msg_text,
            &[media_id],
        )
        .await
        {
            eprintln!("voice message submit failed: {e}");
            return ExitCode::FAILURE;
        }
    }

    ExitCode::SUCCESS
}

async fn run_speak(
    http: &reqwest::Client,
    base: &str,
    target: &str,
    out_path: Option<&Path>,
    voice: Option<&str>,
    as_json: bool,
) -> ExitCode {
    let mut payload = if MessageId::from_str(target.trim()).is_ok() {
        json!({ "message_id": target.trim() })
    } else {
        json!({ "text": target })
    };
    if let Some(v) = voice {
        payload["voice"] = json!(v);
    }

    let resp = match http
        .post(format!("{base}/api/v1/media/tts"))
        .json(&payload)
        .send()
        .await
    {
        Ok(r) => r,
        Err(e) => {
            eprintln!("meridiand unreachable at {base}: {e}");
            return ExitCode::FAILURE;
        }
    };
    let status = resp.status();
    let val: Value = resp.json().await.unwrap_or(Value::Null);
    if !status.is_success() {
        if as_json {
            println!("{}", serde_json::to_string_pretty(&val).unwrap_or_default());
        } else {
            let detail = val["detail"]
                .as_str()
                .or_else(|| val["error"].as_str())
                .unwrap_or("TTS failed");
            eprintln!("error (HTTP {}): {detail}", status.as_u16());
        }
        return ExitCode::FAILURE;
    }

    if let Some(dest) = out_path {
        let rel_url = val["url"].as_str().unwrap_or("");
        match http.get(format!("{base}{rel_url}")).send().await {
            Ok(audio_resp) if audio_resp.status().is_success() => match audio_resp.bytes().await {
                Ok(bytes) => {
                    if let Err(e) = std::fs::write(dest, &bytes) {
                        eprintln!("failed to write '{}': {e}", dest.display());
                        return ExitCode::FAILURE;
                    }
                }
                Err(e) => {
                    eprintln!("failed to read audio bytes: {e}");
                    return ExitCode::FAILURE;
                }
            },
            Ok(r) => {
                eprintln!(
                    "failed to download TTS audio (HTTP {})",
                    r.status().as_u16()
                );
                return ExitCode::FAILURE;
            }
            Err(e) => {
                eprintln!("failed to download TTS audio: {e}");
                return ExitCode::FAILURE;
            }
        }
    }

    if as_json {
        println!("{}", serde_json::to_string_pretty(&val).unwrap_or_default());
    } else {
        let saved = out_path
            .map(|p| format!(" -> saved to {}", p.display()))
            .unwrap_or_default();
        println!(
            "TTS {} ({}, {} bytes, cached={}){saved}",
            val["media_id"].as_str().unwrap_or(""),
            val["mime_type"].as_str().unwrap_or(""),
            val["byte_size"].as_u64().unwrap_or(0),
            val["cached"].as_bool().unwrap_or(false),
        );
    }
    ExitCode::SUCCESS
}

fn find_executable_in_path(bin: &str) -> Option<PathBuf> {
    let trimmed = bin.trim();
    if trimmed.is_empty() {
        return None;
    }
    let check = |p: &Path| -> bool {
        let Ok(meta) = std::fs::metadata(p) else {
            return false;
        };
        if !meta.is_file() {
            return false;
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            (meta.permissions().mode() & 0o111) != 0
        }
        #[cfg(not(unix))]
        {
            true
        }
    };
    let candidate = Path::new(trimmed);
    if trimmed.contains('/') || candidate.is_absolute() {
        return check(candidate).then(|| candidate.to_path_buf());
    }
    let path_var = std::env::var_os("PATH")?;
    for dir in std::env::split_paths(&path_var) {
        let full = dir.join(trimmed);
        if check(&full) {
            return Some(full);
        }
    }
    None
}

fn probe_stt_status(cfg: &MeridianConfig) -> (bool, String) {
    let stt = &cfg.media.stt;
    match stt.engine {
        MediaEngineMode::Disabled => (false, "disabled".into()),
        MediaEngineMode::Command => {
            if let Some(first) = stt.command.first()
                && find_executable_in_path(first).is_some()
            {
                return (true, format!("command({first})"));
            }
            (false, "command(missing)".into())
        }
        MediaEngineMode::Http => {
            if stt
                .endpoint
                .as_deref()
                .is_some_and(|s| !s.trim().is_empty())
            {
                (true, "http".into())
            } else {
                (false, "http(no_endpoint)".into())
            }
        }
        MediaEngineMode::Auto => {
            if let Some(first) = stt.command.first()
                && find_executable_in_path(first).is_some()
            {
                return (true, format!("command({first})"));
            }
            if stt
                .endpoint
                .as_deref()
                .is_some_and(|s| !s.trim().is_empty())
            {
                return (true, "http".into());
            }
            if find_executable_in_path(&stt.whisper_cli_bin).is_some() {
                return (true, "whisper-cli".into());
            }
            if find_executable_in_path(&stt.whisper_bin).is_some() {
                return (true, "whisper".into());
            }
            if find_executable_in_path(&stt.faster_whisper_bin).is_some() {
                return (true, "faster-whisper".into());
            }
            (false, "unavailable".into())
        }
    }
}

fn probe_tts_status(cfg: &MeridianConfig) -> (bool, String) {
    let tts = &cfg.media.tts;
    match tts.engine {
        MediaEngineMode::Disabled => (false, "disabled".into()),
        MediaEngineMode::Command => {
            if let Some(first) = tts.command.first()
                && find_executable_in_path(first).is_some()
            {
                return (true, format!("command({first})"));
            }
            (false, "command(missing)".into())
        }
        MediaEngineMode::Http => {
            if tts
                .endpoint
                .as_deref()
                .is_some_and(|s| !s.trim().is_empty())
            {
                (true, "http".into())
            } else {
                (false, "http(no_endpoint)".into())
            }
        }
        MediaEngineMode::Auto => {
            if let Some(first) = tts.command.first()
                && find_executable_in_path(first).is_some()
            {
                return (true, format!("command({first})"));
            }
            if tts
                .endpoint
                .as_deref()
                .is_some_and(|s| !s.trim().is_empty())
            {
                return (true, "http".into());
            }
            if find_executable_in_path(&tts.piper_bin).is_some()
                && tts.piper_model_path.as_ref().is_some_and(|p| p.is_file())
            {
                return (true, "piper".into());
            }
            if find_executable_in_path(&tts.espeak_bin).is_some()
                || find_executable_in_path("espeak").is_some()
            {
                return (true, "espeak-ng".into());
            }
            if find_executable_in_path(&tts.kokoro_bin).is_some() {
                return (true, "kokoro".into());
            }
            (false, "unavailable".into())
        }
    }
}

async fn run_web_search(
    http: &reqwest::Client,
    base: &str,
    query: &str,
    limit: Option<usize>,
    as_json: bool,
) -> ExitCode {
    let mut body = json!({ "query": query });
    if let Some(n) = limit {
        body["limit"] = json!(n);
    }
    match http
        .post(format!("{base}/api/v1/web/search"))
        .json(&body)
        .send()
        .await
    {
        Ok(resp) => {
            let status = resp.status();
            let val: Value = resp.json().await.unwrap_or(Value::Null);
            if as_json {
                println!("{}", serde_json::to_string_pretty(&val).unwrap_or_default());
            } else if status.is_success() {
                if let Some(notice) = val.get("untrusted_notice").and_then(Value::as_str) {
                    println!("[UNTRUSTED] {notice}\n");
                }
                let results = val
                    .get("results")
                    .and_then(Value::as_array)
                    .cloned()
                    .unwrap_or_default();
                if results.is_empty() {
                    println!("No results for '{}'.", query);
                } else {
                    for (idx, hit) in results.iter().enumerate() {
                        let title = hit.get("title").and_then(Value::as_str).unwrap_or("");
                        let url = hit.get("url").and_then(Value::as_str).unwrap_or("");
                        let snippet = hit.get("snippet").and_then(Value::as_str).unwrap_or("");
                        println!("{}. {}\n   {}", idx + 1, title, url);
                        if !snippet.is_empty() {
                            println!("   {snippet}");
                        }
                    }
                }
            } else {
                let err = val
                    .get("error")
                    .and_then(Value::as_str)
                    .unwrap_or("web search failed");
                eprintln!("error (HTTP {}): {err}", status.as_u16());
            }
            if status.is_success() {
                ExitCode::SUCCESS
            } else {
                ExitCode::FAILURE
            }
        }
        Err(e) => {
            eprintln!("meridiand unreachable at {base}: {e}");
            ExitCode::FAILURE
        }
    }
}

async fn run_web_fetch(
    http: &reqwest::Client,
    base: &str,
    url: &str,
    max_bytes: Option<usize>,
    as_json: bool,
) -> ExitCode {
    let mut body = json!({ "url": url });
    if let Some(n) = max_bytes {
        body["max_bytes"] = json!(n);
    }
    match http
        .post(format!("{base}/api/v1/web/fetch"))
        .json(&body)
        .send()
        .await
    {
        Ok(resp) => {
            let status = resp.status();
            let val: Value = resp.json().await.unwrap_or(Value::Null);
            if as_json {
                println!("{}", serde_json::to_string_pretty(&val).unwrap_or_default());
            } else if status.is_success() {
                let notice = val
                    .get("untrusted_notice")
                    .and_then(Value::as_str)
                    .unwrap_or("Untrusted external web content.");
                let final_url = val.get("final_url").and_then(Value::as_str).unwrap_or(url);
                let http_status = val.get("status").and_then(Value::as_u64).unwrap_or(0);
                let ct = val
                    .get("content_type")
                    .and_then(Value::as_str)
                    .unwrap_or("");
                println!("[UNTRUSTED] {notice}");
                println!("URL: {final_url} (HTTP {http_status}, {ct})");
                if let Some(title) = val.get("title").and_then(Value::as_str) {
                    println!("Title: {title}");
                }
                println!();
                if let Some(content) = val.get("content").and_then(Value::as_str) {
                    println!("{content}");
                }
            } else {
                let err = val
                    .get("error")
                    .and_then(Value::as_str)
                    .unwrap_or("web fetch failed");
                eprintln!("error (HTTP {}): {err}", status.as_u16());
            }
            if status.is_success() {
                ExitCode::SUCCESS
            } else {
                ExitCode::FAILURE
            }
        }
        Err(e) => {
            eprintln!("meridiand unreachable at {base}: {e}");
            ExitCode::FAILURE
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_watch_add(
    http: &reqwest::Client,
    base: &str,
    kind: &str,
    target: &str,
    thread: Option<String>,
    log: Option<String>,
    label: Option<String>,
    on_complete: Option<String>,
    follow_up_on: Vec<String>,
    follow_up_thread: Option<String>,
    follow_up_max_runs: Option<u32>,
    as_json: bool,
) -> ExitCode {
    let mut body = json!({
        "kind": kind,
        "target": target,
    });
    if let Some(t) = thread {
        body["thread_id"] = json!(t);
    }
    if let Some(l) = label {
        body["label"] = json!(l);
    }
    if let Some(lp) = log {
        body["options"] = json!({ "log_path": lp });
    }
    if let Some(prompt) = on_complete {
        body["follow_up_prompt"] = json!(prompt);
    }
    if !follow_up_on.is_empty() {
        body["follow_up_on"] = json!(follow_up_on);
    }
    if let Some(ft) = follow_up_thread {
        body["follow_up_thread_id"] = json!(ft);
    }
    if let Some(max) = follow_up_max_runs {
        body["follow_up_max_runs"] = json!(max);
    }
    match http
        .post(format!("{base}/api/v1/watches"))
        .json(&body)
        .send()
        .await
    {
        Ok(resp) => {
            let status = resp.status();
            let val: Value = resp.json().await.unwrap_or(Value::Null);
            if as_json {
                println!("{}", serde_json::to_string_pretty(&val).unwrap_or_default());
            } else if status.is_success() {
                let w = &val["watch"];
                let created = val["created"].as_bool().unwrap_or(true);
                let fu_note = if w["follow_up_prompt"].as_str().is_some() {
                    let triggers = w["follow_up_on"]
                        .as_array()
                        .map(|arr| {
                            arr.iter()
                                .filter_map(Value::as_str)
                                .collect::<Vec<_>>()
                                .join(",")
                        })
                        .unwrap_or_default();
                    let max = w["follow_up_max_runs"].as_u64().unwrap_or(1);
                    format!("  follow-up=[{triggers}] max={max}")
                } else {
                    String::new()
                };
                println!(
                    "{} watch {} [{}] {}{fu_note}",
                    if created { "Added" } else { "Existing" },
                    w["watch_id"].as_str().unwrap_or(""),
                    w["kind"].as_str().unwrap_or(kind),
                    w["target"].as_str().unwrap_or(target),
                );
            } else {
                let err = val
                    .get("error")
                    .and_then(Value::as_str)
                    .unwrap_or("failed to add watch");
                eprintln!("error (HTTP {}): {err}", status.as_u16());
            }
            if status.is_success() {
                ExitCode::SUCCESS
            } else {
                ExitCode::FAILURE
            }
        }
        Err(e) => {
            eprintln!("meridiand unreachable at {base}: {e}");
            ExitCode::FAILURE
        }
    }
}

async fn run_watch_list(
    http: &reqwest::Client,
    base: &str,
    kind: Option<String>,
    status_filter: Option<String>,
    as_json: bool,
) -> ExitCode {
    let mut req = http.get(format!("{base}/api/v1/watches"));
    let mut query: Vec<(&str, String)> = Vec::new();
    if let Some(k) = kind {
        query.push(("kind", k));
    }
    if let Some(s) = status_filter {
        query.push(("status", s));
    }
    if !query.is_empty() {
        req = req.query(&query);
    }
    match req.send().await {
        Ok(resp) => {
            let status = resp.status();
            let val: Value = resp.json().await.unwrap_or(Value::Null);
            if as_json {
                println!("{}", serde_json::to_string_pretty(&val).unwrap_or_default());
            } else if status.is_success() {
                let watches = val
                    .get("watches")
                    .and_then(Value::as_array)
                    .cloned()
                    .unwrap_or_default();
                if watches.is_empty() {
                    println!("No watches found.");
                } else {
                    for w in watches {
                        let id = w["watch_id"].as_str().unwrap_or("");
                        let k = w["kind"].as_str().unwrap_or("");
                        let target = w["target"].as_str().unwrap_or("");
                        let st = w["status"].as_str().unwrap_or("");
                        let last_state = w["last_state"].as_str().unwrap_or("");
                        let title = w["label"]
                            .as_str()
                            .or_else(|| w["title"].as_str())
                            .unwrap_or("");
                        let fu = if w["follow_up_prompt"].as_str().is_some() {
                            let runs = w["follow_up_runs_count"].as_u64().unwrap_or(0);
                            let max = w["follow_up_max_runs"].as_u64().unwrap_or(1);
                            match w["follow_up_last_run_id"].as_str() {
                                Some(last) => format!("  follow-up={runs}/{max}({last})"),
                                None => format!("  follow-up={runs}/{max}"),
                            }
                        } else {
                            String::new()
                        };
                        if title.is_empty() {
                            println!("{id}  [{k}]  {target}  status={st}  state={last_state}{fu}");
                        } else {
                            println!(
                                "{id}  [{k}]  {target}  status={st}  state={last_state}{fu}  — {title}"
                            );
                        }
                    }
                }
            } else {
                let err = val
                    .get("error")
                    .and_then(Value::as_str)
                    .unwrap_or("failed to list watches");
                eprintln!("error (HTTP {}): {err}", status.as_u16());
            }
            if status.is_success() {
                ExitCode::SUCCESS
            } else {
                ExitCode::FAILURE
            }
        }
        Err(e) => {
            eprintln!("meridiand unreachable at {base}: {e}");
            ExitCode::FAILURE
        }
    }
}

async fn run_watch_remove(http: &reqwest::Client, base: &str, id: &str, as_json: bool) -> ExitCode {
    match http
        .delete(format!("{base}/api/v1/watches/{id}"))
        .send()
        .await
    {
        Ok(resp) => {
            let status = resp.status();
            let val: Value = resp.json().await.unwrap_or(Value::Null);
            if as_json {
                println!("{}", serde_json::to_string_pretty(&val).unwrap_or_default());
            } else if status.is_success() {
                println!("Canceled watch {id}.");
            } else {
                let err = val
                    .get("error")
                    .and_then(Value::as_str)
                    .unwrap_or("failed to remove watch");
                eprintln!("error (HTTP {}): {err}", status.as_u16());
            }
            if status.is_success() {
                ExitCode::SUCCESS
            } else {
                ExitCode::FAILURE
            }
        }
        Err(e) => {
            eprintln!("meridiand unreachable at {base}: {e}");
            ExitCode::FAILURE
        }
    }
}

async fn run_qm_unwatch(
    http: &reqwest::Client,
    base: &str,
    task_id: &str,
    as_json: bool,
) -> ExitCode {
    match http
        .delete(format!("{base}/api/v1/quartermaster/watches/{task_id}"))
        .send()
        .await
    {
        Ok(resp) => {
            let status = resp.status();
            let val: Value = resp.json().await.unwrap_or(Value::Null);
            if as_json {
                println!("{}", serde_json::to_string_pretty(&val).unwrap_or_default());
            } else if status.is_success() {
                println!("Canceled Quartermaster watch for {task_id}.");
            } else {
                let err = val
                    .get("error")
                    .and_then(Value::as_str)
                    .unwrap_or("failed to unwatch quartermaster task");
                eprintln!("error (HTTP {}): {err}", status.as_u16());
            }
            if status.is_success() {
                ExitCode::SUCCESS
            } else {
                ExitCode::FAILURE
            }
        }
        Err(e) => {
            eprintln!("meridiand unreachable at {base}: {e}");
            ExitCode::FAILURE
        }
    }
}

async fn run_notifications_list(
    http: &reqwest::Client,
    base: &str,
    state_filter: &str,
    limit: Option<usize>,
    as_json: bool,
) -> ExitCode {
    let mut query: Vec<(&str, String)> = vec![("state", state_filter.to_string())];
    if let Some(l) = limit {
        query.push(("limit", l.to_string()));
    }
    match http
        .get(format!("{base}/api/v1/notifications"))
        .query(&query)
        .send()
        .await
    {
        Ok(resp) => {
            let status = resp.status();
            let val: Value = resp.json().await.unwrap_or(Value::Null);
            if as_json {
                println!("{}", serde_json::to_string_pretty(&val).unwrap_or_default());
            } else if status.is_success() {
                let counts = &val["counts"];
                println!(
                    "Notifications (state={state_filter}): active={} snoozed={} resolved={} auto_cleared={}",
                    counts["active"].as_u64().unwrap_or(0),
                    counts["snoozed"].as_u64().unwrap_or(0),
                    counts["resolved"].as_u64().unwrap_or(0),
                    counts["auto_cleared"].as_u64().unwrap_or(0),
                );
                let items = val
                    .get("notifications")
                    .and_then(Value::as_array)
                    .cloned()
                    .unwrap_or_default();
                if items.is_empty() {
                    println!("No notifications found.");
                } else {
                    for n in items {
                        let id = n["notification_id"].as_str().unwrap_or("");
                        let urg = n["urgency"].as_str().unwrap_or("");
                        let st = n["effective_triage_state"]
                            .as_str()
                            .or_else(|| n["triage_state"].as_str())
                            .unwrap_or("open");
                        let occ = n["occurrence_count"].as_u64().unwrap_or(1);
                        let occ_str = if occ > 1 {
                            format!(" x{occ}")
                        } else {
                            String::new()
                        };
                        let target = n["target_key"]
                            .as_str()
                            .map(|t| format!(" [{t}]"))
                            .unwrap_or_default();
                        let title = n["title"].as_str().unwrap_or("");
                        println!("{id}  ({urg}/{st}{occ_str}){target}  {title}");
                    }
                }
            } else {
                let err = val
                    .get("error")
                    .and_then(Value::as_str)
                    .unwrap_or("failed to list notifications");
                eprintln!("error (HTTP {}): {err}", status.as_u16());
            }
            if status.is_success() {
                ExitCode::SUCCESS
            } else {
                ExitCode::FAILURE
            }
        }
        Err(e) => {
            eprintln!("meridiand unreachable at {base}: {e}");
            ExitCode::FAILURE
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_notification_create(
    http: &reqwest::Client,
    base: &str,
    title: String,
    body: String,
    urgency: Option<String>,
    target_kind: Option<String>,
    target_id: Option<String>,
    expires_at: Option<String>,
    expires_reason: Option<String>,
    conditions_raw: Vec<String>,
    as_json: bool,
) -> ExitCode {
    let mut parsed_conditions: Vec<Value> = Vec::with_capacity(conditions_raw.len());
    for raw in &conditions_raw {
        match serde_json::from_str::<Value>(raw) {
            Ok(v) if v.is_object() => parsed_conditions.push(v),
            Ok(_) => {
                eprintln!("error: --condition must be a JSON object");
                return ExitCode::FAILURE;
            }
            Err(e) => {
                eprintln!("error: invalid --condition JSON: {e}");
                return ExitCode::FAILURE;
            }
        }
    }

    let mut payload = serde_json::Map::new();
    payload.insert("title".into(), json!(title));
    payload.insert("body".into(), json!(body));
    if let Some(u) = urgency {
        payload.insert("urgency".into(), json!(u));
    }
    if let Some(tk) = target_kind {
        payload.insert("target_kind".into(), json!(tk));
    }
    if let Some(tid) = target_id {
        payload.insert("target_id".into(), json!(tid));
    }
    if let Some(exp) = expires_at {
        payload.insert("expires_at".into(), json!(exp));
    }
    if let Some(r) = expires_reason {
        payload.insert("expires_reason".into(), json!(r));
    }
    if !parsed_conditions.is_empty() {
        payload.insert(
            "validity_conditions".into(),
            Value::Array(parsed_conditions),
        );
    }

    match http
        .post(format!("{base}/api/v1/notifications"))
        .json(&Value::Object(payload))
        .send()
        .await
    {
        Ok(resp) => {
            let status = resp.status();
            let val: Value = resp.json().await.unwrap_or(Value::Null);
            if as_json {
                println!("{}", serde_json::to_string_pretty(&val).unwrap_or_default());
            } else if status.is_success() {
                let id = val["notification"]["notification_id"]
                    .as_str()
                    .unwrap_or("");
                println!("Created notification {id}");
            } else {
                let err = val
                    .get("error")
                    .and_then(Value::as_str)
                    .unwrap_or("failed to create notification");
                eprintln!("error (HTTP {}): {err}", status.as_u16());
            }
            if status.is_success() {
                ExitCode::SUCCESS
            } else {
                ExitCode::FAILURE
            }
        }
        Err(e) => {
            eprintln!("meridiand unreachable at {base}: {e}");
            ExitCode::FAILURE
        }
    }
}

async fn run_notification_undo_clear(
    http: &reqwest::Client,
    base: &str,
    notification_id: &str,
    as_json: bool,
) -> ExitCode {
    match http
        .post(format!(
            "{base}/api/v1/notifications/{notification_id}/expiry/undo"
        ))
        .json(&json!({}))
        .send()
        .await
    {
        Ok(resp) => {
            let status = resp.status();
            let val: Value = resp.json().await.unwrap_or(Value::Null);
            if as_json {
                println!("{}", serde_json::to_string_pretty(&val).unwrap_or_default());
            } else if status.is_success() {
                println!("Restored auto-cleared notification {notification_id} to Active.");
            } else {
                let err = val
                    .get("error")
                    .and_then(Value::as_str)
                    .unwrap_or("failed to undo auto-clear");
                eprintln!("error (HTTP {}): {err}", status.as_u16());
            }
            if status.is_success() {
                ExitCode::SUCCESS
            } else {
                ExitCode::FAILURE
            }
        }
        Err(e) => {
            eprintln!("meridiand unreachable at {base}: {e}");
            ExitCode::FAILURE
        }
    }
}

async fn run_notification_refresh_expiry(
    http: &reqwest::Client,
    base: &str,
    notification_id: Option<&str>,
    as_json: bool,
) -> ExitCode {
    let body = match notification_id {
        Some(id) => json!({ "notification_id": id }),
        None => json!({}),
    };
    match http
        .post(format!("{base}/api/v1/notifications/expiry/refresh"))
        .json(&body)
        .send()
        .await
    {
        Ok(resp) => {
            let status = resp.status();
            let val: Value = resp.json().await.unwrap_or(Value::Null);
            if as_json {
                println!("{}", serde_json::to_string_pretty(&val).unwrap_or_default());
            } else if status.is_success() {
                if let Some(report) = val.get("report") {
                    println!(
                        "Evaluated {} item(s): {} auto-cleared, {} partially resolved, {} changed, {} model check(s).",
                        report["evaluated"].as_u64().unwrap_or(0),
                        report["auto_cleared"].as_u64().unwrap_or(0),
                        report["partially_resolved"].as_u64().unwrap_or(0),
                        report["changed"].as_u64().unwrap_or(0),
                        report["model_checks_run"].as_u64().unwrap_or(0),
                    );
                } else {
                    let outcome = val["outcome"].as_str().unwrap_or("active");
                    println!("Refreshed notification expiry -> {outcome}");
                }
            } else {
                let err = val
                    .get("error")
                    .and_then(Value::as_str)
                    .unwrap_or("failed to refresh notification expiry");
                eprintln!("error (HTTP {}): {err}", status.as_u16());
            }
            if status.is_success() {
                ExitCode::SUCCESS
            } else {
                ExitCode::FAILURE
            }
        }
        Err(e) => {
            eprintln!("meridiand unreachable at {base}: {e}");
            ExitCode::FAILURE
        }
    }
}

async fn run_notification_triage(
    http: &reqwest::Client,
    base: &str,
    notification_id: &str,
    payload: Value,
    as_json: bool,
) -> ExitCode {
    match http
        .post(format!(
            "{base}/api/v1/notifications/{notification_id}/triage"
        ))
        .json(&payload)
        .send()
        .await
    {
        Ok(resp) => {
            let status = resp.status();
            let val: Value = resp.json().await.unwrap_or(Value::Null);
            if as_json {
                println!("{}", serde_json::to_string_pretty(&val).unwrap_or_default());
            } else if status.is_success() {
                let st = val["notification"]["triage_state"]
                    .as_str()
                    .unwrap_or("updated");
                if let Some(until) = val["notification"]["snoozed_until"].as_str() {
                    println!("Notification {notification_id} -> {st} (until {until}).");
                } else {
                    println!("Notification {notification_id} -> {st}.");
                }
            } else {
                let err = val
                    .get("error")
                    .and_then(Value::as_str)
                    .unwrap_or("failed to triage notification");
                eprintln!("error (HTTP {}): {err}", status.as_u16());
            }
            if status.is_success() {
                ExitCode::SUCCESS
            } else {
                ExitCode::FAILURE
            }
        }
        Err(e) => {
            eprintln!("meridiand unreachable at {base}: {e}");
            ExitCode::FAILURE
        }
    }
}

async fn run_notification_open_in_chat(
    http: &reqwest::Client,
    base: &str,
    notification_id: &str,
    prompt: Option<String>,
    auto_send: bool,
    as_json: bool,
) -> ExitCode {
    let mut payload = serde_json::Map::new();
    if let Some(p) = prompt {
        payload.insert("prompt".into(), json!(p));
    }
    if auto_send {
        payload.insert("auto_send".into(), json!(true));
    }
    match http
        .post(format!(
            "{base}/api/v1/notifications/{notification_id}/open-in-chat"
        ))
        .json(&Value::Object(payload))
        .send()
        .await
    {
        Ok(resp) => {
            let status = resp.status();
            let val: Value = resp.json().await.unwrap_or(Value::Null);
            if as_json {
                println!("{}", serde_json::to_string_pretty(&val).unwrap_or_default());
            } else if status.is_success() {
                let tid = val["thread_id"].as_str().unwrap_or("");
                let msg = val["initial_message"].as_str().unwrap_or("");
                println!("Opened notification {notification_id} in thread {tid}");
                if !msg.is_empty() {
                    println!("Suggested prompt: {msg}");
                }
            } else {
                let err = val
                    .get("error")
                    .and_then(Value::as_str)
                    .unwrap_or("failed to open notification in chat");
                eprintln!("error (HTTP {}): {err}", status.as_u16());
            }
            if status.is_success() {
                ExitCode::SUCCESS
            } else {
                ExitCode::FAILURE
            }
        }
        Err(e) => {
            eprintln!("meridiand unreachable at {base}: {e}");
            ExitCode::FAILURE
        }
    }
}

async fn run_notification_unwatch(
    http: &reqwest::Client,
    base: &str,
    notification_id: &str,
    as_json: bool,
) -> ExitCode {
    match http
        .post(format!(
            "{base}/api/v1/notifications/{notification_id}/unwatch"
        ))
        .send()
        .await
    {
        Ok(resp) => {
            let status = resp.status();
            let val: Value = resp.json().await.unwrap_or(Value::Null);
            if as_json {
                println!("{}", serde_json::to_string_pretty(&val).unwrap_or_default());
            } else if status.is_success() {
                let wid = val["watch"]["watch_id"].as_str().unwrap_or("");
                println!("Unwatched {wid} and resolved notification {notification_id}.");
            } else {
                let err = val
                    .get("error")
                    .and_then(Value::as_str)
                    .unwrap_or("failed to unwatch notification");
                eprintln!("error (HTTP {}): {err}", status.as_u16());
            }
            if status.is_success() {
                ExitCode::SUCCESS
            } else {
                ExitCode::FAILURE
            }
        }
        Err(e) => {
            eprintln!("meridiand unreachable at {base}: {e}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn cli_parses_web_watch_and_qm_subcommands() {
        let cli = Cli::try_parse_from([
            "mrd",
            "web",
            "search",
            "rust async traits",
            "--limit",
            "5",
            "--json",
        ])
        .expect("parse mrd web search");
        match cli.command {
            Commands::Web {
                action: WebCommands::Search { query, limit, json },
            } => {
                assert_eq!(query, "rust async traits");
                assert_eq!(limit, Some(5));
                assert!(json);
            }
            other => panic!("unexpected command: {other:?}"),
        }

        let cli = Cli::try_parse_from([
            "mrd",
            "web",
            "fetch",
            "https://example.com",
            "--max-bytes",
            "65536",
            "--json",
        ])
        .expect("parse mrd web fetch");
        match cli.command {
            Commands::Web {
                action:
                    WebCommands::Fetch {
                        target_url,
                        max_bytes,
                        json,
                    },
            } => {
                assert_eq!(target_url, "https://example.com");
                assert_eq!(max_bytes, Some(65536));
                assert!(json);
            }
            other => panic!("unexpected command: {other:?}"),
        }

        let cli = Cli::try_parse_from([
            "mrd",
            "watch",
            "add",
            "systemd_unit",
            "backup.service",
            "--thread",
            "01JH0000000000000000000001",
            "--log",
            "/tmp/backup.log",
            "--json",
        ])
        .expect("parse mrd watch add");
        match cli.command {
            Commands::Watch {
                action:
                    WatchCommands::Add {
                        kind,
                        target,
                        thread,
                        log,
                        json,
                        ..
                    },
            } => {
                assert_eq!(kind, "systemd_unit");
                assert_eq!(target, "backup.service");
                assert_eq!(thread.as_deref(), Some("01JH0000000000000000000001"));
                assert_eq!(log.as_deref(), Some("/tmp/backup.log"));
                assert!(json);
            }
            other => panic!("unexpected command: {other:?}"),
        }

        let cli = Cli::try_parse_from(["mrd", "watch", "list", "--kind", "github_pr", "--json"])
            .expect("parse mrd watch list");
        assert!(matches!(
            cli.command,
            Commands::Watch {
                action: WatchCommands::List {
                    kind: Some(_),
                    json: true,
                    ..
                }
            }
        ));

        let cli = Cli::try_parse_from(["mrd", "watch", "remove", "01JH0000000000000000000099"])
            .expect("parse mrd watch remove");
        assert!(matches!(
            cli.command,
            Commands::Watch {
                action: WatchCommands::Remove { .. }
            }
        ));

        let cli = Cli::try_parse_from([
            "mrd",
            "qm",
            "watch",
            "t-12345",
            "--on-complete",
            "Independently review PR #9",
            "--follow-up-on",
            "done,failed,needs_you",
            "--follow-up-max-runs",
            "2",
            "--json",
        ])
        .expect("parse mrd qm watch with follow-up");
        match cli.command {
            Commands::Qm {
                action:
                    QmCommands::Watch {
                        task_id,
                        on_complete,
                        follow_up_on,
                        follow_up_max_runs,
                        json: true,
                        ..
                    },
            } => {
                assert_eq!(task_id, "t-12345");
                assert_eq!(on_complete.as_deref(), Some("Independently review PR #9"));
                assert_eq!(follow_up_on, vec!["done", "failed", "needs_you"]);
                assert_eq!(follow_up_max_runs, Some(2));
            }
            other => panic!("unexpected command: {other:?}"),
        }

        let cli = Cli::try_parse_from([
            "mrd",
            "--url",
            "http://127.0.0.1:8788",
            "watch",
            "add",
            "github_pr",
            "travisjeffery/meridian#9",
            "--on-complete",
            "Review PR and report status",
            "--follow-up-on",
            "ci_passed,ci_failed,merged",
            "--follow-up-thread",
            "01JH0000000000000000000001",
            "--follow-up-max-runs",
            "3",
        ])
        .expect("parse mrd watch add with follow-up");
        assert_eq!(cli.url.as_deref(), Some("http://127.0.0.1:8788"));
        match cli.command {
            Commands::Watch {
                action:
                    WatchCommands::Add {
                        kind,
                        target,
                        on_complete,
                        follow_up_on,
                        follow_up_thread,
                        follow_up_max_runs,
                        ..
                    },
            } => {
                assert_eq!(kind, "github_pr");
                assert_eq!(target, "travisjeffery/meridian#9");
                assert_eq!(on_complete.as_deref(), Some("Review PR and report status"));
                assert_eq!(follow_up_on, vec!["ci_passed", "ci_failed", "merged"]);
                assert_eq!(
                    follow_up_thread.as_deref(),
                    Some("01JH0000000000000000000001")
                );
                assert_eq!(follow_up_max_runs, Some(3));
            }
            other => panic!("unexpected command: {other:?}"),
        }

        let cli = Cli::try_parse_from(["mrd", "qm", "watches"]).expect("parse mrd qm watches");
        assert!(matches!(
            cli.command,
            Commands::Qm {
                action: QmCommands::Watches { .. }
            }
        ));

        let cli =
            Cli::try_parse_from(["mrd", "qm", "unwatch", "t-12345"]).expect("parse mrd qm unwatch");
        assert!(matches!(
            cli.command,
            Commands::Qm {
                action: QmCommands::Unwatch { .. }
            }
        ));
    }

    #[test]
    fn cli_web_fetch_target_does_not_override_daemon_url() {
        let cli = Cli::try_parse_from([
            "mrd",
            "--url",
            "http://127.0.0.1:8788",
            "web",
            "fetch",
            "https://example.com",
        ])
        .expect("parse mrd --url ... web fetch");
        assert_eq!(cli.url.as_deref(), Some("http://127.0.0.1:8788"));
        match cli.command {
            Commands::Web {
                action: WebCommands::Fetch { target_url, .. },
            } => {
                assert_eq!(target_url, "https://example.com");
            }
            other => panic!("unexpected command: {other:?}"),
        }
    }

    #[test]
    fn load_config_expands_tilde_in_skills_dir() {
        let home = std::env::var("HOME").expect("HOME must be set in test environment");
        let dir = tempdir().unwrap();
        let cfg_path = dir.path().join("meridian.toml");
        std::fs::write(
            &cfg_path,
            r#"
data_dir = "~/.local/share/meridian"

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
    }

    #[test]
    fn cli_parses_media_voice_speak_and_chat_image_subcommands() {
        let cli = Cli::try_parse_from([
            "mrd",
            "chat",
            "--thread",
            "01JH0000000000000000000001",
            "--image",
            "./photo.jpg",
            "what is this?",
        ])
        .expect("parse mrd chat --image");
        match cli.command {
            Commands::Chat {
                thread,
                images,
                prompt,
                ..
            } => {
                assert_eq!(thread.as_deref(), Some("01JH0000000000000000000001"));
                assert_eq!(images, vec![PathBuf::from("./photo.jpg")]);
                assert_eq!(prompt, "what is this?");
            }
            other => panic!("unexpected command: {other:?}"),
        }

        let cli = Cli::try_parse_from(["mrd", "chat", "--image", "./only-photo.png"])
            .expect("parse mrd chat --image without prompt");
        match cli.command {
            Commands::Chat { images, prompt, .. } => {
                assert_eq!(images, vec![PathBuf::from("./only-photo.png")]);
                assert!(prompt.is_empty());
            }
            other => panic!("unexpected command: {other:?}"),
        }

        let cli = Cli::try_parse_from([
            "mrd",
            "--url",
            "http://127.0.0.1:8788",
            "media",
            "upload",
            "./photo.png",
            "--json",
        ])
        .expect("parse mrd media upload");
        assert_eq!(cli.url.as_deref(), Some("http://127.0.0.1:8788"));
        assert!(matches!(
            cli.command,
            Commands::Media {
                action: MediaCommands::Upload { json: true, .. }
            }
        ));

        let cli = Cli::try_parse_from([
            "mrd",
            "voice",
            "./memo.wav",
            "--thread",
            "01JH0000000000000000000001",
        ])
        .expect("parse mrd voice");
        assert!(matches!(
            cli.command,
            Commands::Voice {
                thread: Some(_),
                ..
            }
        ));

        let cli = Cli::try_parse_from(["mrd", "speak", "hello world", "--out", "./reply.mp3"])
            .expect("parse mrd speak");
        match cli.command {
            Commands::Speak { target, out, .. } => {
                assert_eq!(target, "hello world");
                assert_eq!(out, Some(PathBuf::from("./reply.mp3")));
            }
            other => panic!("unexpected command: {other:?}"),
        }
    }

    #[test]
    fn cli_clap_command_tree_has_no_arg_id_collisions_and_parses_notifications() {
        use clap::CommandFactory;
        Cli::command().debug_assert();

        let cli = Cli::try_parse_from([
            "mrd",
            "notifications",
            "list",
            "--state",
            "snoozed",
            "--limit",
            "25",
            "--json",
        ])
        .expect("parse notifications list");
        assert!(matches!(
            cli.command,
            Commands::Notifications {
                action: NotificationsCommands::List {
                    ref state,
                    limit: Some(25),
                    json: true,
                }
            } if state == "snoozed"
        ));

        let cli = Cli::try_parse_from([
            "mrd",
            "notifications",
            "create",
            "--title",
            "Review PR #25",
            "--body",
            "Check PR",
            "--expires-at",
            "2026-12-28T15:00:00Z",
            "--condition",
            r#"{"kind":"source_state","source":"github_pr","target":"travisjeffery/meridian#25"}"#,
            "--json",
        ])
        .expect("parse notifications create");
        assert!(matches!(
            cli.command,
            Commands::Notifications {
                action: NotificationsCommands::Create {
                    expires_at: Some(_),
                    ref conditions,
                    json: true,
                    ..
                }
            } if conditions.len() == 1
        ));

        let cli = Cli::try_parse_from([
            "mrd",
            "notifications",
            "undo-clear",
            "01JH000000000000000000N001",
            "--json",
        ])
        .expect("parse notifications undo-clear");
        assert!(matches!(
            cli.command,
            Commands::Notifications {
                action: NotificationsCommands::UndoClear { json: true, .. }
            }
        ));

        let cli = Cli::try_parse_from(["mrd", "notifications", "refresh-expiry", "--json"])
            .expect("parse notifications refresh-expiry");
        assert!(matches!(
            cli.command,
            Commands::Notifications {
                action: NotificationsCommands::RefreshExpiry {
                    notification_id: None,
                    json: true
                }
            }
        ));

        let cli = Cli::try_parse_from([
            "mrd",
            "notifications",
            "snooze",
            "01JH000000000000000000N001",
            "--minutes",
            "60",
            "--json",
        ])
        .expect("parse notifications snooze --minutes");
        assert!(matches!(
            cli.command,
            Commands::Notifications {
                action: NotificationsCommands::Snooze {
                    minutes: Some(60),
                    until: None,
                    tomorrow: false,
                    json: true,
                    ..
                }
            }
        ));

        let cli = Cli::try_parse_from([
            "mrd",
            "notifications",
            "snooze",
            "01JH000000000000000000N001",
            "--until",
            "2026-12-27T14:00:00Z",
        ])
        .expect("parse notifications snooze --until");
        assert!(matches!(
            cli.command,
            Commands::Notifications {
                action: NotificationsCommands::Snooze {
                    until: Some(_),
                    minutes: None,
                    tomorrow: false,
                    ..
                }
            }
        ));

        let cli = Cli::try_parse_from([
            "mrd",
            "notifications",
            "dismiss",
            "01JH000000000000000000N001",
        ])
        .expect("parse notifications dismiss");
        assert!(matches!(
            cli.command,
            Commands::Notifications {
                action: NotificationsCommands::Dismiss { .. }
            }
        ));

        let cli = Cli::try_parse_from([
            "mrd",
            "notifications",
            "resolve",
            "01JH000000000000000000N001",
        ])
        .expect("parse notifications resolve");
        assert!(matches!(
            cli.command,
            Commands::Notifications {
                action: NotificationsCommands::Resolve { .. }
            }
        ));

        let cli = Cli::try_parse_from([
            "mrd",
            "notifications",
            "open-in-chat",
            "01JH000000000000000000N001",
            "--prompt",
            "Investigate blocker",
            "--auto-send",
        ])
        .expect("parse notifications open-in-chat");
        assert!(matches!(
            cli.command,
            Commands::Notifications {
                action: NotificationsCommands::OpenInChat {
                    prompt: Some(_),
                    auto_send: true,
                    ..
                }
            }
        ));

        let cli = Cli::try_parse_from([
            "mrd",
            "notifications",
            "unwatch",
            "01JH000000000000000000N001",
        ])
        .expect("parse notifications unwatch");
        assert!(matches!(
            cli.command,
            Commands::Notifications {
                action: NotificationsCommands::Unwatch { .. }
            }
        ));
    }
}

const DEFAULT_MERIDIAN_URL: &str = "http://127.0.0.1:8788";

fn normalize_base_url(raw: &str) -> String {
    let trimmed = raw.trim().trim_end_matches('/');
    if trimmed.starts_with("http://") || trimmed.starts_with("https://") {
        trimmed.to_string()
    } else {
        format!("http://{trimmed}")
    }
}

/// Resolves the Meridian daemon URL with precedence:
/// 1. --url CLI flag
/// 2. MERIDIAN_URL env var
/// 3. server.listen_addr (or server.bind) in --config or ~/.config/meridian/meridian.toml
/// 4. Default http://127.0.0.1:8788
fn resolve_meridian_url(
    cli_url: Option<&str>,
    env_url: Option<&str>,
    config_path: Option<&Path>,
) -> String {
    if let Some(u) = cli_url.map(str::trim).filter(|s| !s.is_empty()) {
        return normalize_base_url(u);
    }
    if let Some(u) = env_url.map(str::trim).filter(|s| !s.is_empty()) {
        return normalize_base_url(u);
    }
    let resolved_path = match config_path {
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
    if let Some(path) = resolved_path {
        if let Ok(content) = std::fs::read_to_string(&path) {
            if let Ok(doc) = toml::from_str::<toml::Value>(&content) {
                if let Some(server) = doc.get("server").and_then(|v| v.as_table()) {
                    if let Some(addr) = server
                        .get("listen_addr")
                        .or_else(|| server.get("bind"))
                        .and_then(|v| v.as_str())
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                    {
                        return normalize_base_url(addr);
                    }
                }
            }
        }
    }
    DEFAULT_MERIDIAN_URL.to_string()
}

#[cfg(test)]
mod url_resolution_tests {
    use super::*;

    #[test]
    fn resolves_url_with_exact_precedence() {
        let dir = tempfile::tempdir().unwrap();
        let cfg_path = dir.path().join("meridian.toml");
        std::fs::write(&cfg_path, "[server]\nlisten_addr = \"127.0.0.1:9999\"\n").unwrap();

        assert_eq!(
            resolve_meridian_url(
                Some("http://127.0.0.1:7777/"),
                Some("http://127.0.0.1:8888"),
                Some(&cfg_path)
            ),
            "http://127.0.0.1:7777"
        );
        assert_eq!(
            resolve_meridian_url(None, Some("http://127.0.0.1:8888/"), Some(&cfg_path)),
            "http://127.0.0.1:8888"
        );
        assert_eq!(
            resolve_meridian_url(None, None, Some(&cfg_path)),
            "http://127.0.0.1:9999"
        );
        let missing = dir.path().join("missing.toml");
        assert_eq!(
            resolve_meridian_url(None, None, Some(&missing)),
            "http://127.0.0.1:8788"
        );
    }
}
