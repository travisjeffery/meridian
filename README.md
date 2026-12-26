# Meridian

Meridian is a clean-slate, first-principles personal assistant and agentic operating system, built in Rust with SQLite (WAL mode) and an embedded Svelte 5 mobile-first + desktop-first PWA.

It is built around deterministic loops (a pure, I/O-free kernel inside an async I/O shell with a Dual-Lane Mailbox and structured concurrency scopes), causal event logging with transactional projections and a BLAKE3 content-addressed blob store, explicit typestate/algebraic Turn and Tool Call FSMs, 3-layer `admitter` exclusion, and Deterministic Simulation Testing (DST).

The full architecture and 4-sprint plan live in [docs/DESIGN.md](docs/DESIGN.md).

## Layout

- `crates/meridian-types` — Zero-IO domain IDs, FSM enums, RFC 8785 JCS canonicalization & BLAKE3 idempotency keys, DAG/Critic/Notification types, capability taxonomy, config validation, secret scrubber
- `crates/meridian-kernel` — Pure deterministic Sans-IO kernel (`Kernel::step`), typestate Turn/Tool/Approval/Outbox/Worker FSMs, Dynamic Task DAG (`OnSuccess`/`OnFailure`/`OnAny`/`Quorum`, cycle detection, priority ready queue, speculative RO, subtree cancel), Cross-Family Critic loop (max 2 revisions), Dual-Lane Mailbox, Merkle prefix builder, `CapabilityGuard`
- `crates/meridian-storage` — SQLite WAL event ledger, synchronous transactional projections (`0001_initial.sql` + `0002_sprint2.sql`), 8-connection MVCC reader pool, BLAKE3 CAS blob store, WebAuthn & Web Push persistence
- `crates/meridian-mcp` — Streamable HTTP `mcp-mux` client (`http://127.0.0.1:9444/<server>/mcp`), 3-layer `admitter` exclusion, fail-closed tool capability classifier, per-server concurrency limits (4), BLAKE3-verified approved W2 Outbox dispatch & read-after-write reconciliation probes
- `crates/meridian-harness` — Harness-agnostic streaming `AgentHarness` trait + `agy` (`stream-json`, `acp`) and `pi` (`json`, `rpc`) isolated subprocess adapters, global concurrency limits (8 LLM slots with 2 reserved for live chat, 4 subprocesses), process-group reaping
- `crates/meridian-notify` — Pure-Rust RFC 8030/8291/8292 Web Push (ES256 VAPID + `aes128gcm`) and D-Bus desktop notification router with P0–P3 urgency policy, quiet hours, presence awareness, and rate limits
- `crates/meridian-server` — `axum` HTTP + cursor-resumable SSE server with security headers, `meridian_session` cookie validation, W3C WebAuthn P-256 passkey registration/step-up (`428 StepUpRequired`), Inbox/Approvals/Work/Notifications APIs, and embedded Svelte 5 PWA
- `crates/meridian-daemon` — `meridiand` daemon binary (default loopback `127.0.0.1:8787`)
- `crates/meridian-cli` — `mrd` CLI binary (`status`, `doctor`, `threads`, `chat`, `inbox`, `work`, `mcp`, `replay-verify`)
- `crates/meridian-sim` — Deterministic Simulation Testing suite (`VirtualClock`, `SimMcpMesh`, Outbox Two-Generals crash recovery, Task DAG/Critic chaos, 5,000+ seeds, invariants `INV-1..INV-7`)
- `web/` — Svelte 5 + TypeScript + Vite + Tailwind v4 PWA with Chat, Inbox (BLAKE3-bound drafts, edit/approve/reject, WebAuthn step-up), and Work (live Task DAG & workers with steer/cancel) tabs engineered for iOS Safari (`visualViewport` keyboard sizing, `100dvh`, `safe-area-inset-*`, `>=16px` inputs, rotation-safe, zero horizontal overflow)
- `config/meridian.example.toml` — Reference configuration
- `deploy/meridiand.service` — `systemd --user` service template (not enabled by default)

## Build & Verify

```bash
# Build frontend and run Playwright mobile + desktop viewport tests (375x667, 390x844, 1440x900)
pnpm --dir web install
pnpm --dir web run check
pnpm --dir web run build
pnpm --dir web run test:mobile

# Run full Rust workspace test suite (web/dist must be built first)
cargo test --workspace

# Run standalone DST simulator (including Outbox crash-recovery & DAG/Critic chaos)
cargo run --release -p meridian-sim -- --seeds 5000
```

## Local Run

```bash
# Start daemon locally on loopback (defaults to 127.0.0.1:8787, primary backend: agy)
cargo run -p meridian-daemon -- --listen 127.0.0.1:8787

# In another terminal, check status, doctor, inbox, work, or stream a chat turn via CLI
cargo run -p meridian-cli -- status
cargo run -p meridian-cli -- doctor
cargo run -p meridian-cli -- inbox
cargo run -p meridian-cli -- work
cargo run -p meridian-cli -- chat "Hello Meridian!"
```

## Status

Sprint 2 (Approvals & Outbox FSMs, WebAuthn step-up & session cookies, Dynamic Task DAG & isolated `agy`/`pi` workers, Cross-Family Critic, live steering, `meridian-notify`, and PWA Inbox & Work views) implemented on `sprint-2/approvals-dag-workers`.
