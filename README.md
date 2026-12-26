# Meridian

Meridian is a clean-slate, first-principles personal assistant and agentic operating system, built in Rust with SQLite 3.55 (WAL mode), a BLAKE3 content-addressed store (CAS), and an embedded Svelte 5 mobile-first + desktop-first PWA.

It is built around deterministic loops (a pure, I/O-free kernel inside an async I/O shell with a Dual-Lane Mailbox and structured concurrency scopes), causal event logging with synchronous transactional projections, explicit typestate/algebraic FSMs, 3-layer `admitter` exclusion, hybrid bi-temporal memory, lossless CAS compaction, a 100ms hierarchical timing wheel, rich sandboxed artifacts, causal provenance backward-slicing, 5-axis golden evals, and Deterministic Simulation Testing (DST).

The full architecture and 4-sprint plan live in [docs/DESIGN.md](docs/DESIGN.md), and the cutover guide lives in [docs/DECOMMISSION_CHECKLIST.md](docs/DECOMMISSION_CHECKLIST.md).

## Layout

- `crates/meridian-types` — Zero-IO domain IDs, FSM enums, RFC 8785 JCS canonicalization & BLAKE3 idempotency keys, DAG/Critic/Memory/Proactive/Artifact/Provenance/Feedback/Backup types, capability taxonomy, config validation, secret scrubber
- `crates/meridian-kernel` — Pure deterministic Sans-IO kernel (`Kernel::step`), typestate Turn/Tool/Approval/Outbox/Worker FSMs, Dynamic Task DAG, Cross-Family Critic loop, Dual-Lane Mailbox, 4-tier Merkle prefix builder, lossless compaction planner + `recall_cas`, 3-stage progressive tool/skill catalog, 4-level 100ms timing wheel, causal provenance backward-slice, `CapabilityGuard`
- `crates/meridian-storage` — SQLite WAL event ledger, synchronous transactional projections (`0001_initial.sql`..`0004_sprint4.sql`), 8-connection MVCC reader pool, BLAKE3 CAS blob store, atomic `VACUUM INTO` + BLAKE3 manifest backup & restore verifier
- `crates/meridian-memory` — Bi-temporal entity-relation memory graph, local ONNX (`ort`) + deterministic 768-d embedder, SIMD exact-cosine + FTS5 BM25 + 2-hop graph RRF retrieval, approval-gated proposals, read-only MCP memory importer, consolidation & salience decay
- `crates/meridian-mcp` — Streamable HTTP `mcp-mux` client (`http://127.0.0.1:9444/<server>/mcp`), 3-layer `admitter` exclusion, fail-closed tool capability classifier, per-server concurrency limits (4), BLAKE3-verified approved W2 Outbox dispatch & read-after-write reconciliation probes
- `crates/meridian-harness` — Harness-agnostic streaming `AgentHarness` trait + `agy` (`stream-json`, `acp`) and `pi` (`json`, `rpc`) isolated subprocess adapters, global concurrency limits, process-group reaping
- `crates/meridian-notify` — Pure-Rust RFC 8030/8291/8292 Web Push (ES256 VAPID + `aes128gcm`) and D-Bus desktop notification router with P0–P3 urgency policy, quiet hours, presence awareness, and rate limits
- `crates/meridian-eval` — 5-axis golden evaluation suite (`tool_accuracy`, `memory_bitemporal_f1`, `compaction_recall`, `security_injection_block`, `kv_cache_hit_rate`), deterministic offline replay tape runner, and inbox-gated Weekly Reflector
- `crates/meridian-server` — `axum` HTTP + cursor-resumable SSE server with security headers, `meridian_session` cookie validation, W3C WebAuthn P-256 passkey step-up (`428 StepUpRequired`), Chat/Inbox/Work/Atlas/Artifacts/Provenance/Feedback/Reflector APIs, and embedded Svelte 5 PWA
- `crates/meridian-daemon` — `meridiand` daemon binary (`--check-config`, `--verify-restore <backup-dir>`, loopback `127.0.0.1:8787`)
- `crates/meridian-cli` — `mrd` CLI binary (`status`, `doctor`, `threads`, `chat`, `inbox`, `work`, `mcp`, `replay inspect`, `replay rerun --tape`, `backup`, `eval run`)
- `crates/meridian-sim` — Deterministic Simulation Testing suite (`--seeds 100000 --fault-rate high`, `INV-1..INV-7` + Sprint 3/4 invariants)
- `evals/` — Versioned 5-axis golden evaluation fixtures
- `web/` — Svelte 5 + TypeScript + Vite + Tailwind v4 PWA with Chat, Inbox (Approvals + Weekly Reflector proposals), Work, Atlas, native structured cards (`IncidentCard`, `DiffCard`, `TableCard`, `DecisionCard`), isolated `ArtifactFrame` (`sandbox="allow-scripts"`), split-pane/sheet Inspector Drawer, interactive Provenance Timeline, and `FeedbackSignal` bar
- `config/meridian.example.toml` — Reference configuration
- `deploy/systemd/` — Hardened `systemd --user` templates (`meridiand.service`, `meridian-backup.service`, `meridian-backup.timer`; not enabled automatically)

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
```

## Status

Sprints 1–4 implemented end-to-end: Sans-IO Event Kernel, Outbox & Approvals, Dynamic Task DAG & `agy`/`pi` Workers, Bi-Temporal Memory & Lossless Compaction, 100ms Timing Wheel & Atlas, Rich Artifacts & Sandboxed Frames, Causal Provenance, `mrd` Replay/Backup/Eval CLI, 5-Axis Golden Evals & Weekly Reflector, and Production Hardening.
