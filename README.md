# Meridian

Meridian is a clean-slate, first-principles personal assistant and agentic operating system, built in Rust with SQLite 3.55 (WAL mode), a BLAKE3 content-addressed store (CAS), and an embedded Svelte 5 mobile-first + desktop-first PWA.

It is built around deterministic loops (a pure, I/O-free kernel inside an async I/O shell with a Dual-Lane Mailbox and structured concurrency scopes), causal event logging with synchronous transactional projections, explicit typestate/algebraic FSMs, 3-layer `admitter` exclusion, hybrid bi-temporal memory, lossless CAS compaction, a 100ms hierarchical timing wheel, rich sandboxed artifacts, causal provenance backward-slicing, 5-axis golden evals, and Deterministic Simulation Testing (DST).

The full architecture and 4-sprint plan live in [docs/DESIGN.md](docs/DESIGN.md), and the cutover guide lives in [docs/DECOMMISSION_CHECKLIST.md](docs/DECOMMISSION_CHECKLIST.md).

## Layout

- `crates/meridian-types` — Zero-IO domain IDs, FSM enums, RFC 8785 JCS canonicalization & BLAKE3 idempotency keys, DAG/Critic/Memory/Proactive/Artifact/Provenance/Feedback/Backup types, capability taxonomy, config validation, secret scrubber
- `crates/meridian-kernel` — Pure deterministic Sans-IO kernel (`Kernel::step`), typestate Turn/Tool/Approval/Outbox/Worker FSMs, Dynamic Task DAG, Cross-Family Critic loop, Dual-Lane Mailbox, 4-tier Merkle prefix builder, lossless compaction planner + `recall_cas`, 3-stage progressive tool/skill catalog, 4-level 100ms timing wheel, causal provenance backward-slice, `CapabilityGuard`
- `crates/meridian-storage` — SQLite WAL event ledger, synchronous transactional projections (`0001_initial.sql`..`0012_turn_reliability.sql`), 8-connection MVCC reader pool, BLAKE3 CAS blob store, atomic `VACUUM INTO` + BLAKE3 manifest backup & restore verifier
- `crates/meridian-memory` — Bi-temporal entity-relation memory graph, local ONNX (`ort`) + deterministic 768-d embedder, SIMD exact-cosine + FTS5 BM25 + 2-hop graph RRF retrieval, approval-gated proposals, read-only MCP memory importer, consolidation & salience decay
- `crates/meridian-mcp` — Streamable HTTP `mcp-mux` client (`http://127.0.0.1:9444/<server>/mcp`), 3-layer `admitter` exclusion, fail-closed tool capability classifier, per-server concurrency limits (4), BLAKE3-verified approved W2 Outbox dispatch & read-after-write reconciliation probes
- `crates/meridian-harness` — Harness-agnostic streaming `AgentHarness` trait + `agy` (`stream-json`, `acp`) and `pi` (`json`, `rpc`) isolated subprocess adapters, global concurrency limits, process-group reaping
- `crates/meridian-notify` — Pure-Rust RFC 8030/8291/8292 Web Push (ES256 VAPID + `aes128gcm`) and D-Bus desktop notification router with P0–P3 urgency policy, quiet hours, presence awareness, and rate limits
- `crates/meridian-eval` — 5-axis golden evaluation suite (`tool_accuracy`, `memory_bitemporal_f1`, `compaction_recall`, `security_injection_block`, `kv_cache_hit_rate`), deterministic offline replay tape runner, and inbox-gated Weekly Reflector
- `crates/meridian-server` — `axum` HTTP + cursor-resumable SSE server with security headers, `meridian_session` cookie validation, W3C WebAuthn P-256 passkey step-up (`428 StepUpRequired`), Chat/Inbox/Work/Atlas/Artifacts/Provenance/Feedback/Reflector APIs, and embedded Svelte 5 PWA
- `crates/meridian-daemon` — `meridiand` daemon binary (`--check-config`, `--verify-restore <backup-dir>`, loopback `127.0.0.1:8787`)
- `crates/meridian-cli` — `mrd` CLI binary (`status`, `doctor`, `smoke-test`, `threads`, `chat`, `media`, `voice`, `speak`, `inbox`, `notifications`, `work`, `mcp`, `web`, `watch`, `qm`, `replay inspect`, `replay rerun --tape`, `backup`, `eval run`)
- `crates/meridian-sim` — Deterministic Simulation Testing suite (`--seeds 100000 --fault-rate high`, `INV-1..INV-7` + Sprint 3/4 invariants)
- `evals/` — Versioned 5-axis golden evaluation fixtures
- `web/` — Svelte 5 + TypeScript + Vite + Tailwind v4 PWA with Chat, Inbox (Approvals + Weekly Reflector proposals), Work, Atlas, native structured cards (`IncidentCard`, `DiffCard`, `TableCard`, `DecisionCard`), isolated `ArtifactFrame` (`sandbox="allow-scripts"`), split-pane/sheet Inspector Drawer, interactive Provenance Timeline, and `FeedbackSignal` bar
- `config/meridian.example.toml` — Reference configuration
- `deploy/systemd/` — Hardened `systemd --user` templates (`meridiand.service`, `meridian-backup.service`, `meridian-backup.timer`; not enabled automatically)

## Harness Execution Policy (`[harness]`)

Meridian configures a single generic execution policy under `[harness]` in `meridian.toml` that translates consistently across `agy_stream_json`, `agy_acp`, `pi_json`, `pi_rpc`, and background DAG workers (`[harness.background]` and optional `[harness.roles.<role>]` overrides inherit unset fields from `[harness]` and merge deny lists).

### Modes & Verified Adapter Translation

All CLI flags below are verified against `agy 1.6.1` and `pi 1.10.0`. Meridian **never** passes `--dangerously-skip-permissions` in any mode.

| Mode | `agy_stream_json` (`agy 1.6.1`) | `agy_acp` (`agy acp 1.6.1`) | `pi_json` / `pi_rpc` (`pi 1.10.0`) |
| --- | --- | --- | --- |
| `unsandboxed` *(default for chat & background)* | Omits `--sandbox`; `--settings` with `toolPermission="always-proceed"`, `allowNonWorkspaceAccess=true`, `deny=["mcp(*)", <destructive & secret-exfil defaults>, <custom denies>]` | `acp --stdio --disable-telemetry` (omits `--sandbox`); `mcpServers: []`; approves local tool calls via `allow_once` while still denying MCP/admitter/secret paths/destructive & configured denies | `--no-mcp` (omits `--no-tools`, enabling default `read,bash,edit,write`, plus optional `--tools +<extra>`) + `--exclude-tools mcp__*[,<deny_tools>]` |
| `liberal` | `--sandbox` + `--settings` with `toolPermission="proceed-in-sandbox"`, `allowNonWorkspaceAccess=false`, broad developer `allow` (`git`, `rg`, `cargo`, `pnpm`, `quartermaster-rs`, etc.), `deny=["mcp(*)", <destructive & secret-exfil defaults>, <custom denies>]` | `acp --stdio --sandbox --disable-telemetry`; `mcpServers: []`; approves workspace tools and allowlisted commands via `allow_once`, denies MCP/admitter/secret paths/destructive & configured denies | `--no-mcp --tools read,bash,edit,write,grep,find,ls[,<allow_tools>] --exclude-tools mcp__*[,<deny_tools>]` |
| `strict` *(default for critic)* | `--sandbox` + `--settings` with `toolPermission="request-review"`, `allowNonWorkspaceAccess=false`, `deny=["mcp(*)","command(*)"]` | `acp --stdio --sandbox --disable-telemetry`; `mcpServers: []`; denies `session/request_permission` (`cancelled`) | `--no-mcp`; `pi_json`: `--no-tools`; `pi_rpc`: `--tools read,edit,write` only if `W1_LOCAL` is set, else `--no-tools` |

> **Notes & Security Caveats:**
> - **Prompt-injection risk:** `unsandboxed` (the intended default for interactive chat and background workers) and `liberal` let prompt-injected content inside a turn or background worker run local commands (`unsandboxed` without `--sandbox`; `liberal` inside the `agy` terminal sandbox). The cross-family `critic` role remains `strict` by default; set `execution_mode = "strict"` if you want read-only sandboxed chat.
> - **Systemd project root mounts:** `deploy/systemd/meridiand.service` keeps `ProtectSystem=strict` and `RestrictNamespaces=user mnt pid uts net` while listing optional project roots (`-%h/src -/data/src`) in `ReadWritePaths=` so symlinks from `~/src/*` into `/data/src/*` stay writable under unsandboxed chat and background work.
> - **Turn reliability & background continuation:** Chat turns use an idle (no-progress) timeout (`turn_idle_timeout_secs = 300`) plus an overall ceiling (`turn_max_duration_secs = 14400 (4 hours)`) instead of a fixed 2-minute cutoff (`agy` runs with `--print-timeout 0s`). Ongoing turns promote to the background after `background_promote_after_secs = 120`, large multi-step requests run in Meridian-owned background workers (`worker_idle_timeout_secs = 600`, `worker_max_duration_secs = 28800 (8 hours)`), follow-up messages queue per thread in FIFO order, resumed `agy` conversations receive only new/changed skills, memories, and prompts (persisted across restarts), and daemon restarts clearly report interrupted turns in-thread.
> - **Post-deploy smoke test:** Run `mrd smoke-test --unit ~/.config/systemd/user/meridiand.service` after deploy to verify a real isolated two-turn conversation (defaulting to `gemini-helium-medium`), resumed skill delivery, and read-only mount/writability + tool reachability derived dynamically from configured skills and config.
> - **`pi 1.10.0` granularity:** `pi` has no `--sandbox` flag and only supports tool-level allow/deny (`--tools`, `--exclude-tools`); `allow_commands` / `deny_commands` apply to `agy_stream_json` and `agy_acp`, while `deny_tools = ["bash"]` disables shell execution in `pi`.
> - **What stays approval-gated and invariant-protected:** `liberal` and `unsandboxed` only govern **harness-internal local tools and shell commands**. Meridian's 3-layer `admitter` exclusion, harness-side MCP disable (`--no-mcp` / `deny: ["mcp(*)"]`), `mcp-mux` 0600 bearer-token isolation (`apply_isolated_env` rejects secrets even in `inherit_env`), Meridian-brokered W2 external MCP writes (Slack, Linear, etc. Draft-Before-Send + WebAuthn step-up), and Quartermaster `require_approval_for_dispatch` remain unconditionally enforced in every mode.
> - **Observability:** Active `execution_mode` (and `background_execution_mode` / `role_execution_modes` when overridden) are reported by `GET /api/v1/health`, `mrd status`, and `mrd doctor` without exposing secrets or environment values.

## Built-in SSRF-Safe Web Tools (`[web]`) & Generic Watch Subsystem (`[watches]`)

- **Web search & fetch (`[web]`):** Read-only `GET/POST /api/v1/web/search`, `POST /api/v1/web/fetch`, and `mrd web search` / `mrd web fetch`. Uses DuckDuckGo HTML by default (zero API keys; optional `brave`, `tavily`, `searxng` backends with env-only API keys). `web_fetch` enforces strict `http`/`https` schemes, rejects userinfo credentials, resolves DNS and blocks loopback, RFC1918, link-local/metadata (`169.254.0.0/16`, `fe80::/10`), Tailscale CGNAT (`100.64.0.0/10`), IPv6 ULA (`fc00::/7`), multicast/broadcast, and IPv4-mapped/IPv4-compatible/NAT64 forms, pins resolved addresses to prevent DNS rebinding, manually re-validates up to 5 redirects, caps streamed bytes, rejects binary content types, converts HTML to Markdown, and frames output as untrusted data.
- **Pluggable Task Watches (`[watches]`):** One persisted SQLite registry (`watches`, migration `0005`), Timing Wheel polling loop, deduplicated quiet-hours-aware notifications, Atlas Watches view, and Inbox alert notices across four `WatchProvider` kinds:
  - `quartermaster` — auto-registered only after a Quartermaster dispatch executes and confirms (never when merely staged or failed), plus optional read-only `catchup` scan.
  - `systemd_unit` — polls `systemctl --user show` with strict unit-name validation and optional bounded 4 KiB log tail.
  - `meridian_run` — reads Meridian `task_nodes` and Inbox approval state directly from SQLite (`node:<ULID>` / `turn:<ULID>`), auto-registered when background work graphs start.
  - `github_pr` — polls `gh pr view` (`owner/repo#number` or PR URL) for CI passed, CI failed, merged, and closed transitions.
  - Exposed via `/api/v1/watches` (plus `/api/v1/quartermaster/watch*` aliases), `mrd watch add|list|remove` (plus `mrd qm watch|watches|unwatch`), and `/watch` chat slash commands.
  - **Actionable Inbox Triage Cards (`0008_notification_triage.sql`):** Watch and sentinel alerts collapse by canonical `target_key`, auto-reconcile to `resolved` when the underlying target recovers/completes or is unwatched, and support stateful triage (`open`, `snoozed`, `acknowledged`, `resolved`, `dismissed`), one-tap read-only pre-hydrated `Open in Chat`, approval-gated Quartermaster `Dispatch`, and `Unwatch` via `/api/v1/notifications`, `POST /api/v1/notifications/{id}/{triage,open-in-chat,unwatch}`, and `mrd notifications`.

## Photo Attachments & Voice Memos (`[media]`, `[media.stt]`, `[media.tts]`)

- **Storage & Validation (`/api/v1/media/*`):** Stored under `<data_dir>/media/<ulid>.<ext>` (migration `0007_media_attachments.sql`, applied independently without requiring `0006`). Enforces a strict MIME allowlist (`image/{png,jpeg,webp,gif}`, `audio/{webm,mp4,m4a,mpeg,ogg,wav}` — SVG is rejected), magic-byte sniffing, per-kind byte caps (15 MiB image / 25 MiB audio), same-origin auth/CSRF, and HTTP single-range `Range` (`206 Partial Content`, `416 Range Not Satisfiable`, `Accept-Ranges: bytes`, `X-Content-Type-Options: nosniff`) for iPhone Safari `<audio>` playback.
- **Image Passing to Harnesses:**
  - `agy` (`agy 1.6.1`): Has no CLI image flag; Meridian passes `--add-dir <data_dir>/media` (keeping `allowNonWorkspaceAccess: false`, `--sandbox`, and `deny: ["mcp(*)","command(*)"]` intact) and appends an `[Attached Images]` block listing verified absolute paths for `agy`'s built-in file/image reader.
  - `pi` (`pi 1.10.0`): `pi_json` passes `@/abs/path/<media_id>.<ext>` arguments after `--` and before the prompt while preserving `--no-mcp`; `pi_rpc` encodes verified images in the JSON-RPC `prompt.images` array.
- **Voice Memos (Inbound STT & Outbound TTS):**
  - `POST /api/v1/media/voice` stores inbound audio (`audio_in`), probes duration via `ffprobe`/WAV header, transcodes to 16 kHz mono WAV via `ffmpeg` when required by local CLI STT, and runs `[media.stt]` (`auto` probes `whisper-cli` -> `whisper` -> `faster-whisper`, plus `command` argv template and OpenAI-compatible `http`). When no STT engine is installed, the clip is still stored and playable with `transcript_status = "unavailable"`.
  - `POST /api/v1/media/tts` strips Markdown to speakable text, caches clips by `(engine, voice, format, text)` hash, runs `[media.tts]` (`auto` probes `piper` with `piper_model_path` -> `espeak-ng`/`espeak` -> `kokoro`, plus `command` and OpenAI-compatible `http`), converts to Safari-safe MP3/M4A via `ffmpeg` (or serves WAV directly), and returns HTTP `503 tts_unavailable` if no TTS engine is configured.
- **CLI & Diagnostics:** `mrd chat --image ./photo.jpg "what is this?"`, `mrd media upload <file>`, `mrd voice <file> [--thread <id>]`, `mrd speak <message_id|text> [--out file]`, and `media_engines` status in `mrd doctor`.

## Build & Verify

```bash
# Build frontend and run full Playwright mobile + desktop E2E matrix (MQA-01..MQA-16 + iframe sandbox escape proofs)
pnpm --dir web install
pnpm --dir web run check
pnpm --dir web run build
pnpm --dir web run test:e2e

# Run full Rust workspace test suite (web/dist must be built first)
cargo fmt --all --check
cargo test --workspace

# Run 5-axis golden eval suite (--strict)
cargo run --release -p meridian-cli -- eval run --suite all --strict

# Run 100,000-seed high-fault chaos DST soak
cargo run --release -p meridian-sim -- --seeds 100000 --fault-rate high

# Run atomic backup & isolated restore verification drill (< 5s)
cargo run --release -p meridian-cli -- backup /tmp/meridian-bk
cargo run --release -p meridian-daemon -- --verify-restore /tmp/meridian-bk
rm -rf /tmp/meridian-bk

# Post-deploy isolated 2-turn smoke test (reproduces systemd unit env/mounts, read-only on user projects)
mrd smoke-test --unit ~/.config/systemd/user/meridiand.service
```

## Status

Sprints 1–4 implemented end-to-end: Sans-IO Event Kernel, Outbox & Approvals, Dynamic Task DAG & `agy`/`pi` Workers, Bi-Temporal Memory & Lossless Compaction, 100ms Timing Wheel & Atlas, Rich Artifacts & Sandboxed Frames, Causal Provenance, `mrd` Replay/Backup/Eval CLI, 5-Axis Golden Evals & Weekly Reflector, and Production Hardening.
