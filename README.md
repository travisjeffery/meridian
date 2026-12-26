# Meridian

Meridian is a clean-slate, first-principles personal assistant and agentic operating system, built in Rust with SQLite (WAL mode) and an embedded Svelte 5 mobile-first + desktop-first PWA.

It is built around deterministic loops (a pure, I/O-free kernel inside an async I/O shell with a Dual-Lane Mailbox and structured concurrency scopes), causal event logging with transactional projections and a BLAKE3 content-addressed blob store, explicit typestate/algebraic Turn and Tool Call FSMs, 3-layer `admitter` exclusion, and Deterministic Simulation Testing (DST).

The full architecture and 4-sprint plan live in [docs/DESIGN.md](docs/DESIGN.md).

## Layout

- `crates/meridian-types` — Zero-IO domain IDs, FSM enums, capability taxonomy, config validation, secret scrubber
- `crates/meridian-kernel` — Pure deterministic Sans-IO kernel (`Kernel::step`), typestate Turn/Tool FSMs, Dual-Lane Mailbox, Merkle prefix builder, `CapabilityGuard`
- `crates/meridian-storage` — SQLite WAL event ledger, synchronous transactional projections, 8-connection MVCC reader pool, BLAKE3 CAS blob store
- `crates/meridian-mcp` — Read-only Streamable HTTP `mcp-mux` client (`http://127.0.0.1:9444/<server>/mcp`), 3-layer `admitter` exclusion, fail-closed tool capability classifier
- `crates/meridian-harness` — Harness-agnostic streaming `AgentHarness` trait + Sprint 1 `agy` (`stream-json`, `acp`) and `pi` (`json`, `rpc`) subprocess adapters (no API keys required, strict read-only chat turns)
- `crates/meridian-server` — `axum` HTTP + cursor-resumable SSE server with security headers, CSRF/Tailscale auth middleware, and embedded Svelte 5 PWA
- `crates/meridian-daemon` — `meridiand` daemon binary (default loopback `127.0.0.1:8787`)
- `crates/meridian-cli` — `mrd` CLI binary (`status`, `doctor`, `threads`, `chat`, `mcp`, `replay-verify`)
- `crates/meridian-sim` — Deterministic Simulation Testing suite (`VirtualClock`, `SimMcpMesh`, crash injection, 1,000+ seeds, invariants `INV-1..INV-7`)
- `web/` — Svelte 5 + TypeScript + Vite + Tailwind v4 PWA engineered for iOS Safari (`visualViewport` keyboard sizing, `100dvh`, `safe-area-inset-*`, `>=16px` inputs, zero horizontal overflow)
- `config/meridian.example.toml` — Reference configuration
- `deploy/meridiand.service` — `systemd --user` service template (not enabled by default)

## Build & Verify

```bash
# Build frontend and run Playwright mobile viewport tests (375x667, 390x844, 1440x900)
pnpm --dir web install
pnpm --dir web run check
pnpm --dir web run build
pnpm --dir web run test:mobile

# Run full Rust workspace test suite (includes 1,000-seed DST, replay equivalence, 3-layer admitter exclusion)
cargo test --workspace

# Run standalone DST simulator (optional extended seed count)
cargo run --release -p meridian-sim -- --seeds 1000
```

## Local Run

```bash
# Start daemon locally on loopback (defaults to 127.0.0.1:8787, primary backend: agy)
cargo run -p meridian-daemon -- --listen 127.0.0.1:8787

# In another terminal, check status, doctor, or stream a chat turn via CLI
cargo run -p meridian-cli -- status
cargo run -p meridian-cli -- doctor
cargo run -p meridian-cli -- chat "Hello Meridian!"
```

## Status

Sprint 1 vertical slice implemented on `sprint-1/vertical-slice`.
