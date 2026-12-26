# Meridian: Greenfield Architecture & Implementation Plan
### A Personal AI Assistant and Local-First Agentic Operating System

| Field | Value |
|---|---|
| **System / Repository** | `meridian` (`meridiand` daemon, `mrd` CLI, `web/` PWA) |
| **Date** | `2026-12-26` |
| **Target User** | Travis Jeffery (single-user, single-node authoritative system) |
| **Target Host** | AMD Ryzen 9 7950X (16C/32T), 61 GiB RAM, Linux 7.3.6 (`Omarchy Linux`), `systemd 262`, `rustc 1.100.1`, `sqlite3 3.55.0`, `node v26.13.1`, `pnpm 11.0.8` |
| **Network & Clients** | Tailscale (`1.106.6`) Serve at `https://desktop.shire-mizar.ts.net` → Desktop Browser PWA & iPhone Safari PWA |
| **External Local Dependencies** | `mcp-mux 0.1.0` (`http://127.0.0.1:9444/<server>/mcp`, excluding `admitter`), `agy 1.6.1`, `pi 1.10.0` |
| **Status** | Complete Architecture & 4-Sprint Implementation Plan |

---

## 1. Executive Summary

**Meridian** is a single-user, local-first personal AI assistant and agentic operating system engineered from first principles to completely replace Grok Bot. It runs as a single Rust daemon (`meridiand`) on Travis's Omarchy Linux desktop, serves an embedded mobile-first and desktop-first Progressive Web App (PWA) exclusively over Tailscale HTTPS (`https://desktop.shire-mizar.ts.net`), and delivers a faster, safer, fully owned system that converses, remembers across time, executes multi-step background work, triggers proactively on schedules and telemetry, drafts external mutations safely for one-tap approval, renders rich interactive artifacts, and notifies both desktop and iPhone without cloud middlemen.

### Core Architectural Thesis

Most personal assistants fail in four predictable ways: **(1) tangled async state** that deadlocks, leaks zombie workers, or corrupts on crashes; **(2) naive vector memory** that loses temporal truth and contradicts itself; **(3) bloated, cache-busting prompts** that burn tokens and crawl at high latency; and **(4) unguarded external side effects** that either duplicate actions on retry or require brittle bolt-on permission prompts.

Meridian eliminates all four at the structural level through five foundational invariants:

1. **Sans-IO Event-Sourced Kernel + Deterministic Simulation Testing (DST):** All state transitions—turns, task DAG scheduling, memory updates, approvals, outbox leases, and timers—execute inside a pure, deterministic Rust state machine (`meridian-kernel`) separated from network, disk, and subprocess IO. Every state transition is persisted to an append-only SQLite 3.55 WAL event ledger with synchronous transactional projections. Because time, randomness, LLM streams, and MCP responses are injected via traits, the entire assistant core runs under a virtual clock with fault injection (`SIGKILL`, ambiguous network timeouts, duplicate clicks) across thousands of deterministic seeds before shipping.
2. **Three First-Class Graphs:** A **Causal Execution & Provenance DAG** links every output and side effect to its exact triggering inputs; a **Dynamic Task Dependency Graph** drives parallel fan-out/fan-in and read-only speculative execution under strict budget leases; and a **Bi-Temporal Entity-Relation Memory Graph** tracks both *valid time* and *transaction time*, queried via hybrid SIMD exact-cosine vector search + SQLite FTS5 BM25 + 2-hop graph traversal fused with Reciprocal Rank Fusion (RRF).
3. **Compile-Time Typestate FSMs & Transactional Outbox:** External mutations (`W2_WriteExternal`) never fire directly from LLM tool execution. Tool calls produce content-addressed `OutboxIntent` drafts (`BLAKE3` payload-bound) that traverse an explicit Approval → Lease → Execute → Reconcile saga. Crash recovery guarantees at-most-once delivery for non-idempotent external APIs. The `admitter` MCP server is hard-excluded across three independent enforcement layers.
4. **KV-Cache-Optimal Context Engineering & Harness Agnosticism:** Prompts are assembled as immutable **Merkle Prefix Chains** stored in a BLAKE3 content-addressed store (CAS). Volatile metadata lives strictly at the tail; progressive 3-stage MCP tool mounting avoids dumping 300+ tool schemas into every turn; lossless compaction replaces old spans with summaries holding verbatim CAS recall pointers. Execution is harness-agnostic across direct streaming LLM HTTP APIs (primary, lowest TTFT, >85% prefix cache hit rate) and isolated subagent adapters for `agy 1.6.1` (ACP / `stream-json`) and `pi 1.10.0` (RPC).
5. **First-Class iPhone Safari + Desktop PWA:** A lean Svelte 5 + TypeScript SPA compiled directly into the `meridiand` binary solves iOS Safari's notorious viewport, `visualViewport` keyboard-inset, `100dvh`, safe-area, and Web Push (RFC 8030/8291/8292 over Tailscale HTTPS) mechanics from day one.

### Architecture Summary & Quantitative Targets

| Dimension | Decision | Concrete Target / Invariant |
|---|---|---|
| **Runtime & Packaging** | Single Rust binary (`meridiand`) + embedded Svelte 5 PWA | Cold boot `< 250 ms`; steady-state RSS `< 350 MiB` (excluding local embeddings) |
| **Storage Engine** | SQLite 3.55 WAL (event log + sync projections + FTS5) + filesystem BLAKE3 CAS | Zero lost committed approvals on `SIGKILL`; event-replay bit-identical projections |
| **Latency** | Direct streaming HTTP + coalesced 30 Hz SSE deltas + exact SIMD memory scan | API SSE first-byte `< 15 ms`; memory retrieval p99 `< 25 ms` (up to 100k claims) |
| **Prompt Efficiency** | Merkle prefix tree + progressive MCP tool catalog + lossless CAS compaction | Multi-turn KV-cache hit rate `> 85%`; base prompt overhead `< 2,500 tokens` |
| **Safety** | Capability-tiered policy + payload-hashed Outbox + 3-layer `admitter` block | `0` unapproved `W2_WriteExternal` dispatches; `0` calls to `admitter` |
| **Mobile UX** | Svelte 5 PWA, `visualViewport` keyboard engine, Web Push VAPID | `0 px` horizontal overflow; composer pinned above iOS keyboard; `≥ 44 px` touch targets |

---

## 2. First-Principles Requirements and Non-Goals

Requirements are derived strictly from what a single systems engineer needs from a daily-driver personal AI operating system across desktop and phone.

### 2.1 Functional Requirements

| ID | Capability | Concrete Specification |
|---|---|---|
| **FR-1** | **Conversational Chat with Live Control** | Multi-thread streaming chat with Markdown, code blocks, structured tool traces, inline rich cards, live mid-turn steering (soft redirect), instant preemption/cancellation, and branch/fork from any historical turn. |
| **FR-2** | **Background Multi-Tasking** | Launch long-running multi-step work in the background while continuing to chat. Decompose goals into a live Task DAG with parallel workers, progress telemetry, budget caps, and automatic verification before surfacing results. |
| **FR-3** | **Durable Bi-Temporal Memory** | Remember preferences, projects, people, infra topology, and episodic context across weeks and months. Distinguish what *was* true from what *is* true, support corrections without erasing audit history, and retrieve via hybrid semantic + lexical + relational search. |
| **FR-4** | **MCP Connector Mesh via `mcp-mux`** | Connect to the 14 permitted `mcp-mux` Streamable HTTP upstreams (`context7`, `deployer`, `grafana`, `kubernetes`, `linear`, `memory`, `notion`, `playwright`, `radar`, `slack`, `unifi`, `victorialogs`, `victoriametrics`, `victoriatraces`) using the `0600` bearer token. **Hard-exclude `admitter`.** |
| **FR-5** | **Safe Draft-Before-Send Side Effects** | Any external write (Slack messages, Linear updates, Notion edits, Deployer provisions, UniFi mutations, Playwright form submits) stages a reviewable draft with exact target, diff/preview, and blast radius. Execution requires explicit user approval (or an explicit narrowly scoped standing capability lease) bound cryptographically to the exact payload hash. |
| **FR-6** | **Proactive Cadences & Sentinels** | Execute timezone-aware scheduled routines (e.g., morning brief, weekly summary, nightly memory consolidation) and reactive event/delta monitors (e.g., PromQL spikes, K8s crashloops, urgent Linear/Slack mentions) using cheap deterministic predicates before invoking an LLM. |
| **FR-7** | **Rich Interactive Artifacts** | Produce and persist versioned interactive cards (approvals, incident briefings, diffs, tables, charts) and safely sandboxed HTML/SVG micro-apps in the CAS store, viewable inline on mobile or in a split-pane inspector on desktop. |
| **FR-8** | **Cross-Device Continuity & Push Notifications** | Real-time state sync across Desktop Browser and iPhone Safari PWA via SSE/WebSocket cursor replay. Presence-aware notifications via Linux D-Bus (`org.freedesktop.Notifications`) on desktop and native Web Push (RFC 8030/8291/8292) on iPhone Home Screen PWA. |
| **FR-9** | **Harness Agnosticism & Model Routing** | Route turns by complexity/cost across direct LLM APIs and local agent CLIs (`agy 1.6.1`, `pi 1.10.0`) with automatic failover, per-turn overrides, and independent verifier/critic passes. |
| **FR-10** | **Provenance, Replay & Self-Improvement** | Inspect the causal chain behind any answer or draft; deterministically replay past sessions from the event log; capture user feedback signals to propose validated skill updates and regression evals. |

### 2.2 Non-Functional Requirements

| ID | Property | Measurable Requirement |
|---|---|---|
| **NFR-1** | **Crash Safety & Durability** | `SIGKILL` at any instruction loses zero acknowledged user messages, approvals, or outbox state (`SQLite WAL` + `FULL` fsync on transactional commits + atomic CAS rename). |
| **NFR-2** | **Determinism & Testability** | 100% of kernel scheduling, FSM transitions, budget accounting, compaction planning, and outbox recovery execute deterministically under a seeded virtual clock (`meridian-sim`). |
| **NFR-3** | **Responsiveness** | Local API p99 `< 15 ms`; SSE streaming frame interval `33 ms` (30 Hz coalesced); cold start `< 250 ms`; instant reconnect from last `event_seq` after iPhone app backgrounding. |
| **NFR-4** | **Resource Discipline** | Runs smoothly alongside heavy desktop workloads on 16C/32T + 61 GiB RAM: default cap `8` concurrent LLM calls, `4` concurrent local subagent processes, `< 2 GiB` total RSS including local embedding model. |
| **NFR-5** | **Strict Network Isolation** | Loopback/UDS bind only; reachable solely via `tailscale serve` HTTPS on `desktop.shire-mizar.ts.net`. Zero public internet listeners; `tailscale funnel` prohibited. |
| **NFR-6** | **Secret Hygiene** | Zero secrets written to SQLite, CAS, logs, or outbound LLM payloads. Automatic redaction filter on all tool outputs prior to persistence or model ingestion. |
| **NFR-7** | **iOS Safari Perfection** | Zero clipped headers, zero horizontal page overflow, zero auto-zoom on input focus, composer perpetually visible above the iOS software keyboard in both browser tab and standalone PWA modes. |
| **NFR-8** | **Operational Simplicity** | One compiled Rust binary (with embedded frontend), one SQLite database, one CAS directory, one `systemd --user` unit. Backups via single atomic `sqlite3 .backup` + CAS rsync. |

### 2.3 Explicit Non-Goals

- **NG-1: Multi-tenant SaaS or multi-user RBAC.** Single-owner architecture eliminates distributed auth, tenant sharding, and consensus overhead.
- **NG-2: Public internet exposure.** No public webhooks, OAuth callbacks to the public internet, or `tailscale funnel`. External integrations flow through `mcp-mux` or outbound polling.
- **NG-3: Break-glass IAM / AWS elevation.** `admitter` is permanently excluded; privileged cloud access remains an explicit human terminal workflow.
- **NG-4: Replacing the user's code editor or terminal multiplexer.** Meridian delegates scoped coding tasks to `agy`/`pi` workers and surfaces diffs/artifacts; it is not an IDE.
- **NG-5: Hosting frontier 70B+ LLM weights locally on CPU.** Primary inference targets cloud frontier models (with optional OpenAI-compatible local endpoints for tiny classifiers/embeddings only).
- **NG-6: Distributed clustering (Raft/Kafka/Postgres).** One 7950X workstation with NVMe storage provides orders of magnitude more IOPS and RAM than a single user can saturate; adding networked services only adds failure modes.
- **NG-7: Unsupervised autonomous prompt self-modification.** The self-improvement loop proposes skills and evals; Travis always approves promotions.

---

## 3. System Overview

### 3.1 High-Level Architecture

```mermaid
flowchart TB
    subgraph Clients["Clients (Tailnet Only)"]
        DesktopPWA["Desktop Browser PWA (Omarchy Linux)"]
        iPhonePWA["iPhone Safari PWA (iOS Standalone & Tab)"]
        CLI["mrd CLI (Local Unix Socket)"]
    end

    subgraph Edge["Network & Push Boundary"]
        TSServe["Tailscale Serve (HTTPS :443 -> 127.0.0.1:8787 / UDS)"]
        WebPush["Apple / Browser Web Push Endpoint (RFC 8030 + VAPID)"]
        DBus["Linux D-Bus org.freedesktop.Notifications"]
    end

    subgraph Daemon["meridiand (Single Rust Process)"]
        Gateway["Edge Gateway (axum HTTP/2, SSE, WS, Embedded Svelte 5 SPA, Auth/WebAuthn)"]

        subgraph Kernel["Pure Deterministic Sans-IO Kernel (meridian-kernel)"]
            Reactor["Thread Actor & Command Reducer"]
            FSM["Typestate FSM Enforcer (Turn, Worker, Tool, Approval, Outbox)"]
            DAG["Dynamic Task DAG & Speculative Scheduler"]
            Wheel["4-Level Hierarchical Timing Wheel"]
            Ctx["Merkle Prefix Context Assembler & Compactor"]
            Policy["Capability Guard & Budget Ledger"]
        end

        subgraph Engines["Effect & Domain Engines"]
            Memory["Bi-Temporal Memory Graph (FTS5 + SIMD Cosine + RRF)"]
            Proactive["Cadence & Two-Stage Sentinel Engine"]
            OutboxExec["Transactional Outbox Dispatcher & Saga Reconciler"]
            Router["Model-Tier Router & Harness Manager"]
            Notify["Presence-Aware Notification Router"]
            Scrubber["Secret Scrubber & Redactor"]
        end

        subgraph Storage["Local Durable Storage"]
            SQLite["SQLite 3.55 WAL (Event Ledger + Sync Projections + FTS5)"]
            CAS["BLAKE3 CAS Blob Store (Prompts, Tool Outputs, Artifacts)"]
        end
    end

    subgraph LocalDeps["External Local Dependencies"]
        McpMux["mcp-mux 0.1.0 (127.0.0.1:9444, 14 Allowed Servers, NO admitter)"]
        Agy["agy 1.6.1 (ACP stdio / stream-json)"]
        Pi["pi 1.10.0 (RPC mode, --no-mcp)"]
        DirectLLM["Direct LLM APIs (Anthropic / Gemini / OpenAI HTTPS)"]
    end

    DesktopPWA -->|HTTPS + SSE/WS| TSServe
    iPhonePWA -->|HTTPS + SSE/WS| TSServe
    CLI -->|UDS| Gateway
    TSServe -->|Loopback + Tailscale-User-Login| Gateway

    Gateway <--> Reactor
    Reactor <--> FSM
    Reactor <--> DAG
    Reactor <--> Ctx
    Reactor <--> Policy
    Wheel --> Reactor

    Reactor -->|Commit Events + Sync Views| SQLite
    Ctx <--> CAS
    Reactor -->|Emitted Effects| Engines

    Memory <--> SQLite
    Proactive <--> Wheel
    Proactive -->|Edge Triggers| Reactor
    OutboxExec <--> SQLite
    OutboxExec --> Scrubber
    OutboxExec -->|Filtered Streamable HTTP + 0600 Token| McpMux
    Router --> Scrubber
    Router --> DirectLLM
    Router --> Agy
    Router --> Pi
    Notify --> WebPush
    Notify --> DBus
    WebPush -.->|Encrypted Push| iPhonePWA
    DBus -.->|Desktop Toast| DesktopPWA
```

### 3.2 Component Responsibilities

| Component / Crate | Primary Responsibility | Owned State | Failure Blast Radius | DST Mockability |
|---|---|---|---|---|
| **Edge Gateway** (`meridian-server`) | HTTP/2 REST API, cursor-resumable SSE streams, WebSocket live presence, `rust-embed` PWA assets, Tailscale + WebAuthn auth, CSRF enforcement | Active client connection registry, 30 Hz delta coalescers | Client reconnects cleanly from `last_event_seq`; kernel unaffected | Tested via in-process `tower::ServiceExt` |
| **Sans-IO Kernel** (`meridian-kernel`) | Pure state transitions for all Threads, Turns, Task DAGs, Typestate FSMs, Budgets, Timing Wheel, Merkle Context plans, and Capability Policy | Deterministic in-memory state reconstructed 100% from SQLite `events` | Process crash recovers cleanly via WAL replay | **100% deterministic** under `meridian-sim` |
| **Storage Engine** (`meridian-storage`) | Single-writer SQLite WAL actor (`DbWriter`), 8-connection MVCC read pool (`DbReaderPool`), atomic event + sync-projection commits, BLAKE3 CAS file I/O | `meridian.db` (SQLite WAL), `$DATA_DIR/cas/` | Atomic rollback on crash; read pool independent | In-memory SQLite + `FaultyVfs` simulator |
| **Memory Graph** (`meridian-memory`) | Bi-temporal entity/claim/edge storage, SIMD exact-cosine vector index, FTS5 BM25, 2-hop graph traversal, RRF fusion, nightly consolidation & salience decay | `mem_*` tables + in-memory `f32`/`i8` vector slab rebuilt/hydrated from SQLite | Graceful degradation to lexical/graph-only if embedder stalls | Deterministic mock embedder + virtual clock |
| **Harness & Router** (`meridian-harness`) | Uniform `AgentHarness` abstraction over `DirectHttp`, `AgyAcp`, `AgyStreamJson`, and `PiRpc`; tier-based model routing; circuit breakers; secret scrubbing | Subprocess process groups (`pgid`), upstream rate-limit token buckets | Single worker failure contained to its Task DAG node | `SimHarness` with latency/drop/corrupt faults |
| **MCP & Outbox** (`meridian-mcp`) | Streamable HTTP client to `mcp-mux`, 3-layer `admitter` exclusion, 3-stage progressive tool catalog, outbox lease acquisition, idempotent execution, crash reconciliation | Tool schema cache, per-server concurrency semaphores, outbox leases | Server outage degrades only that connector; outbox retries or reconciles | `SimMcpServer` including ambiguous timeout faults |
| **Proactive Engine** (`meridian-kernel` + `meridian-daemon`) | Timezone-aware Cadence expansion into Timing Wheel; 2-stage Sentinel polling/webhooks (deterministic delta evaluator → bounded LLM triage) | `schedules`, `sentinels`, watermark cursors, hysteresis counters | Sentinel failure isolated per rule with exponential backoff | Driven 100% by `VirtualClock` |
| **Notification Router** (`meridian-notify`) | Presence-aware dispatch across live UI tabs, D-Bus `org.freedesktop.Notifications` (`zbus`), and encrypted Web Push (VAPID + `aes128gcm`), quiet hours, dedup | `push_subscriptions`, per-key rate-limit buckets, pending escalation timers | Delivery failure queued with bounded retry; inbox always holds truth | `SimNotifier` capturing all emitted alerts |

---

## 4. Control Loops and Concurrency Model

### 4.1 Why a Sans-IO Event-Driven Kernel + Structured Concurrency

Agentic workloads combine three notoriously bug-prone concurrency domains: long-lived streaming network I/O, parallel child processes (`agy`/`pi`), and human-in-the-loop interrupts that can arrive at any millisecond. Ad-hoc `tokio::spawn` tasks mutating shared `Arc<Mutex<State>>` inevitably produce race conditions (e.g., an approval firing after a user cancelled the turn, orphaned subprocesses continuing to mutate external state, or runaway recursive subagents burning $50 in a loop).

Meridian solves this with two CS principles:

1. **Sans-IO Deterministic Core Loop:** Every domain mutation is modeled as a pure function:
   ```rust
   pub fn step(
       state: &mut KernelState,
       input: KernelInput,
       now_ms: TimestampMs,
   ) -> Result<StepOutcome, KernelError>
   // where StepOutcome { events: Vec<EventPayload>, effects: Vec<Effect> }
   ```
   The outer runtime shell handles **only** async I/O: receiving inputs, calling `Kernel::step`, atomically committing `outcome.events` + synchronous projections to SQLite, broadcasting committed events to SSE subscribers, and dispatching `outcome.effects` into structured concurrency scopes. **No async effect handler ever mutates `KernelState` or SQLite directly**—it only submits completion `KernelInput` messages back into the core mailbox.

2. **Structured Concurrency (`TaskScope`):** Every spawned async effect (an LLM stream, an MCP call, a subagent worker process, a verifier pass) is owned by a lexical `TaskScope` bound to a parent `TurnId` or `TaskNodeId`, a hierarchical `CancellationToken`, and a `BudgetLease`. Leaving or cancelling a scope guarantees every descendant future and OS process group (`setpgid`) is cancelled and awaited before the scope closes.

**Invariant Enforced:**
- *Causal Serialization:* Per-thread state transitions are strictly total-ordered by `(thread_id, stream_seq)` and globally ordered by `global_seq`.
- *Zero Orphans:* No background worker, HTTP stream, or subprocess can outlive its owning `TaskScope` beyond a bounded reap grace period (`2,000 ms` SIGINT → `SIGKILL` on `-pgid`).
- *Control Priority:* Cancellation and steering signals can **never** be starved behind high-volume streaming token deltas.

### 4.2 Dual-Lane Mailbox and Reactor Scheduling

Each active Thread actor processes two `tokio::sync::mpsc` bounded channels polled with `tokio::select! { biased; ... }`:

```rust
// Control channel is ALWAYS polled first via `biased;`
tokio::select! {
    biased;
    Some(ctrl) = control_rx.recv() => {
        // CancelTurn, PreemptInterrupt, SteerSoft, ApprovalDecision, BudgetExhausted
        handle_input(&mut kernel, ctrl).await;
    }
    Some(data) = data_rx.recv() => {
        // UserMessage, HarnessDelta, ToolResult, WorkerDone, SentinelFired, TimerExpired
        handle_input(&mut kernel, data).await;
    }
}
```

- `control_rx`: capacity `64`. Carries `Cancel`, `Steer`, `ApprovalDecision`, and `EmergencyStop`. Never blocks on token floods.
- `data_rx`: capacity `512`. Carries LLM deltas, tool completions, worker reports, and timer expirations.
- **UI Backpressure Decoupling:** Streaming text deltas are appended to an in-memory per-turn ring buffer and flushed to SSE/WebSocket clients on a `33 ms` (30 Hz) coalescing ticker. If a mobile client on poor cellular coverage lags behind `256` frames, its SSE stream closes cleanly and the client reconnects with `?after_seq=<last_seen_seq>`, hydrating missed committed events from SQLite without slowing the kernel or LLM stream by a single microsecond.

### 4.3 Hierarchical Agentic Loops

Meridian organizes cognition into three explicit hierarchical layers:

```mermaid
flowchart TD
    User["User / Proactive Trigger"] --> L0
    subgraph L0["Level 0: Orchestrator Loop (Owns Thread & Conversation)"]
        Plan["Route: Direct Reply vs Work Graph"]
        Dispatch["Dispatch Ready DAG Nodes + Budget Leases"]
        Synth["Synthesize Worker Outputs & Draft External Actions"]
    end

    subgraph L1["Level 1: Isolated Subagent Workers (Depth 1..3)"]
        W1["Worker A (DirectHttp / Read-Only MCP)"]
        W2["Worker B (AgyAcp / Workspace Sandbox)"]
        W3["Worker C (PiRpc / Scoped Tools, --no-mcp)"]
    end

    subgraph L2["Level 2: Independent Verifier / Critic Loop"]
        Critic["Adversarial Verifier (Cross-Family Model Tier T3)"]
    end

    L0 -->|"Scoped Context + BudgetLease + Read/W1 Caps"| W1
    L0 -->|"Scoped Context + BudgetLease + Workspace"| W2
    L0 -->|"Scoped Context + BudgetLease + Scoped Tools"| W3
    W1 -->|"CAS Artifact + Structured Result"| L0
    W2 -->|"Diff Artifact + Test Evidence"| L0
    W3 -->|"Command Output + CAS Ref"| L0
    L0 -->|"Pre-Commit / High-Impact Check"| Critic
    Critic -->|"Verdict: Pass | Revise(issues) | Escalate"| L0
```

- **Level 0 — Orchestrator Loop:** Owns the user-facing Thread. For simple conversational queries or 1–2 read-only tool calls, it answers directly on Tier 1 without spinning up a Task DAG (keeping latency low). For multi-source research, coding, incident triage, or multi-step workflows, it emits a `CreateWorkGraph` mutation and monitors DAG convergence while keeping the user updated via structured progress events.
- **Level 1 — Isolated Subagent Workers:** Each worker starts with a **fresh, minimal Merkle context** containing only the task objective, explicit CAS input pointers, and explicitly delegated capabilities (`CapabilityMask` intersection with parent). Workers can never self-escalate capabilities and can never exceed `max_recursion_depth = 3`. Workers cannot execute `W2_WriteExternal` directly; they can only emit a `ProposeOutboxIntent` artifact that returns to the Orchestrator for verification and user approval.
- **Level 2 — Verifier / Critic Loop:** Automatically invoked (configurable by policy) when: (a) an orchestrator stages a high-impact `W2_WriteExternal` draft (e.g., `deployer`, multi-channel Slack, production Linear/Notion changes); (b) a Task DAG completes with `require_verification = true`; or (c) a worker retries after failure. The Critic runs on a **cross-family model tier** (`T3`, e.g., Claude Opus checking a Gemini Neon plan, or Gemini Neon High checking a Claude Sonnet synthesis), receives ONLY the original objective, raw tool evidence CAS pointers, and proposed output (not the orchestrator's internal self-justification), and returns a schema-enforced `Verdict`:
  ```rust
  #[derive(Debug, Clone, Serialize, Deserialize)]
  pub enum CriticVerdict {
      Pass { confidence_bps: u16, notes: String },
      Revise { issues: Vec<CriticIssue>, retry_budget_ok: bool },
      EscalateToUser { reason: String, risk_summary: String },
  }
  ```
  Hard cap: at most `2` Critic revision cycles per node to guarantee termination.

### 4.4 Live Steering, Interruption, and Cancellation

| Signal | User Action | Kernel Behavior | In-Flight Side Effects |
|---|---|---|---|
| **Soft Steer** (`SteerSoft`) | User types a nudge while turn is running ("focus on us-east-1 only", "keep it brief") | Appends `SteeringInjected` event; injected into orchestrator context at the next tool/step boundary. Active workers receive updated constraint if not yet converged. | Running read-only tools complete normally; pending tools re-evaluated against steer. |
| **Preemptive Interrupt** (`Preempt`) | User taps **Stop & Redirect** or sends a conflicting directive | Cancels active LLM HTTP stream immediately; sends `SIGINT` to subprocess `-pgid` (escalating to `SIGKILL` after `2,000 ms`). Partial output is saved as a CAS snapshot (`TurnInterrupted`) and the new message immediately starts Turn $N+1$. | Read-only tools cancelled immediately. Any `W2_WriteExternal` intent in `PendingReview` moves to `Superseded`. Any intent already in `Executing` is **NOT** blindly killed—it transitions to `Reconciling` so crash-safe tracking finishes cleanly. |
| **Subtree Cancel** (`CancelNode`) | User cancels one background worker in Work view | Cancels node's `CancellationToken` (cascading to children), refunds unused budget to parent, marks downstream `OnSuccess` dependents `Skipped`, unblocks `OnAny` join nodes. | Same outbox safety rule; zero leaked subprocesses. |

### 4.5 Bounded Budgets and Concurrency Backpressure

Every root Turn, Cadence, or Sentinel receives an immutable root `BudgetEnvelope`:

```rust
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct BudgetEnvelope {
    pub max_input_tokens: u64,
    pub max_output_tokens: u64,
    pub max_cost_microdollars: u64, // e.g. 500_000 = $0.50
    pub max_wall_clock_ms: u64,     // e.g. 180_000 = 3 min interactive, 900_000 = 15 min background
    pub max_tool_calls: u32,
    pub max_recursion_depth: u8,    // hard ceiling = 3
    pub max_concurrent_workers: u8, // default = 4
}
```

**Conservation-of-Budget Invariant:** When a parent spawns a child worker, the kernel atomically **carves** a `BudgetLease` out of the parent's remaining balance:
$$\text{parent.reserved} \mathrel{+}= \text{lease}, \qquad \text{parent.spent} + \text{parent.reserved} \le \text{parent.limit}$$
When the child finishes, `actual_spent` is charged to `parent.spent` and `lease - actual_spent` is refunded from `parent.reserved`. If any dimension reaches 80%, the kernel injects a `BudgetWarning` system hint encouraging wrap-up; at 100%, the kernel enforces a hard stop (`BudgetExhausted`), synthesizes partial results with CAS pointers, and notifies the user with a one-tap **Extend Budget (+$0.50 / +5 min)** action.

**Global Backpressure Semaphores:**
- `GLOBAL_LLM_SLOTS = 8` (2 reserved exclusively for interactive user turns so background Sentinels/workers can never starve live chat!).
- `GLOBAL_SUBPROCESS_SLOTS = 4` (protects desktop responsiveness on 16C/32T).
- `PER_MCP_SERVER_SLOTS = 4` (prevents flooding `mcp-mux` or hitting Slack/Linear/Grafana rate limits).
- Adaptive per-provider token bucket that dynamically backs off on HTTP `429` using `Retry-After` headers.

---

## 5. Graphs

Meridian implements three distinct, interconnected graph structures—each with a dedicated invariant and concrete algorithm.

### 5.1 Causal Execution DAG & Provenance Graph

**Why:** Linear chat logs collapse concurrency and hide causality. When Meridian runs 3 parallel workers, merges their outputs, runs a verifier, incorporates a user steer, and stages a Slack draft, a flat transcript cannot answer *"Which exact Grafana query, memory claim, and prompt prefix led to this proposed Slack message?"*

**Invariant:**
- Every persisted event $e$ in the global ledger carries `global_seq: u64`, `trace_id: TraceId`, and `causal_parents: SmallVec<[EventId; 2]>`.
- **Strict Acyclicity:** $\forall (u \to v) \in E_{\text{causal}}, \; u.\text{global\_seq} < v.\text{global\_seq}$. Enforced at commit time by the single-writer kernel and verified by a SQLite `BEFORE INSERT` trigger checking parent existence.
- Every external `OutboxIntent` and every `MemoryClaim` MUST carry at least one causal parent `EventId` pointing to its generating turn/tool/user event (`origin_event_id`).

**Provenance Backward-Slice Algorithm:**
Given any target entity (`OutboxIntentId`, `ArtifactHash`, or `MemoryClaimId`), compute its minimal causal explanation in $O(|V_{\text{slice}}| + |E_{\text{slice}}|)$:
1. Resolve `origin_event_id` from the target record.
2. Run reverse BFS over `event_causal_edges(child_event_id -> parent_event_id)` with depth limit `max_hops = 64` (stopping at `RootTrigger` events: `UserMessage`, `CadenceFired`, or `SentinelFired`).
3. Extract and classify leaf evidence nodes: `ToolCallCompleted` (with CAS output hash), `MemoryRetrieved` (with `claim_id`s), `SteeringInjected`, and `CriticVerdict`.
4. Render in the UI Provenance Drawer as a compact collapsible timeline/DAG so Travis can audit any claim or draft in 2 seconds.

### 5.2 Dynamic Task Dependency Graph (Work Graph)

**Why:** Complex tasks naturally express parallelism, joins, conditional branches, and speculative read-only prefetching. A dynamic DAG lets the Orchestrator emit an initial plan, execute independent branches concurrently across `DirectHttp`/`agy`/`pi`, and dynamically expand subgraphs as discoveries arrive (e.g., a Kubernetes pod list discovers 4 crashing pods and fans out 4 parallel log inspections).

**Invariant:**
- Each Work Graph $G = (V, E)$ is strictly acyclic. Every `AddEdge(u, v)` mutation runs an incremental reachability check (`can_reach(v, u)`) before accepting the command; cycles are rejected atomically with `KernelError::CycleDetected`.
- Node readiness follows exact join semantics: a `Pending` node transitions to `Ready` iff every incoming edge $e = (u \to v, \text{cond})$ is satisfied (`OnSuccess`, `OnFailure`, `OnAny`, or `Quorum(k)` over a fan-out group).

**Core Types & Scheduling Algorithm:**

```rust
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum EdgeCondition {
    OnSuccess,
    OnFailure,
    OnAny,
    Quorum { group_id: GroupId, min_succeeded: u16 },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum NodeKind {
    LlmStep { tier: ModelTier, prompt_spec: PromptSpec },
    ToolBatch { calls: Vec<ToolInvocationSpec> },
    Subagent { harness: HarnessKind, objective: String, caps: CapabilityMask },
    BarrierMerge { reducer: MergeReducer }, // Concat | Synthesize(ModelTier) | FirstValid
    Verifier { rubric_id: String, tier: ModelTier },
    ApprovalGate { intent_id: OutboxIntentId },
}
```

**Dynamic Topological Dispatch Loop (pure inside `meridian-kernel`):**
1. Maintain `in_degree_unsatisfied: HashMap<NodeId, u32>` and a priority `ready_queue: BinaryHeap<(Priority, NodeId)>` (interactive > user background > proactive; critical-path length as tie-breaker).
2. Whenever a node reaches terminal state (`Succeeded`, `Failed`, `Cancelled`, `Skipped`), evaluate outgoing edges:
   - If condition satisfied → decrement target's unsatisfied count; if `0`, push to `ready_queue`.
   - If condition permanently unsatisfiable (e.g., `OnSuccess` edge whose source `Failed`) → mark target `Skipped` and recursively propagate.
3. Pop from `ready_queue` while `active_workers < budget.max_concurrent_workers` and global semaphore has capacity; carve `BudgetLease` and emit `Effect::SpawnNode`.

**Speculative Execution (Strictly Read-Only):**
- **Rule:** Only nodes whose transitive capability mask satisfies `caps.is_subset_of(R0_Pure | R1_ReadLocal | R2_ReadExternal)` may be flagged `speculative: true`. Any attempt to mark a `W1`/`W2` node speculative is rejected at validation time.
- **Use Cases:** (1) *Hedged read prefetch:* While the Orchestrator is planning an incident response, speculatively fetch recent `grafana` + `kubernetes` context in parallel; (2) *Fast-vs-Deep race:* Race a `T0` fast answer against a `T1` tool-grounded check when ambiguity is detected.
- **Promotion / Cancellation:** Speculative outputs are tagged `speculative = true` in CAS and cannot enter persistent memory or trigger approvals until an explicit `PromoteSpeculativeNode` event occurs; if the orchestrator chooses another branch, all unpromoted speculative nodes are immediately cancelled and their unused budget refunded.

### 5.3 Bi-Temporal Entity-Relation Memory Graph

**Why:** Personal knowledge evolves along two independent time axes:
1. **Valid Time** (`[valid_from_ms, valid_to_ms)`): When a fact was true in the real world (e.g., *"Travis is on-call for Platform from Dec 21 to Dec 28"* or *"Service X ran on EKS cluster A until Nov 15, then moved to cluster B"*).
2. **Transaction Time** (`[tx_from_ms, tx_to_ms)`): When Meridian believed that fact (e.g., *"On Dec 26 we learned Service X actually moved on Nov 12, superseding our earlier belief"*).

Flat vector databases destroy both axes, returning outdated preferences alongside current ones with equal cosine similarity.

**Invariants:**
- **No Physical Mutation of History:** Claims are append-only. Updating or correcting a fact closes `tx_to_ms = now` on the prior claim row and inserts a new claim row linked via `supersedes_claim_id` (plus an explicit `SUPERSEDES` edge).
- **Deterministic Point-in-Time Resolution:** Querying `at(valid_t, tx_t)` returns a deterministic snapshot of claims where `valid_from <= valid_t < valid_to` AND `tx_from <= tx_t < tx_to`. Default conversational retrieval uses `(valid_t = now, tx_t = now)` (currently valid and currently believed).
- **Grounded Provenance:** Every claim stores `source_event_id`, `source_kind` (`UserAsserted`, `ToolObserved`, `InferredConsolidated`), and `confidence_bps` (`0..=10000`). `UserAsserted` always outranks `InferredConsolidated` during conflict resolution.

**Data Model:**
- **Entities** (`mem_entities`): Canonical nodes (`Person`, `Project`, `Service`, `Repository`, `Preference`, `Commitment`, `System`, `Concept`) with `canonical_name`, `aliases_json`, and `merged_into_id` (for alias deduplication).
- **Claims** (`mem_claims`): Atomic subject-predicate-object or propositional statements attached to a primary `entity_id`, holding `valid_from_ms`, `valid_to_ms` (NULL = ongoing), `tx_from_ms`, `tx_to_ms` (NULL = current belief), `salience_f32`, `pinned` (bool), `access_count`, `last_accessed_ms`, and `embedding_blob` (`768 × f32` or quantized `i8`).
- **Edges** (`mem_edges`): Typed bi-temporal relations between entities (`OWNS`, `DEPENDS_ON`, `WORKS_ON`, `PREFERS`, `BLOCKED_BY`, `LOCATED_IN`, `SUPERSEDES`), each with weight and validity window.
- **Episodes** (`mem_episodes`): Time-bounded narrative summaries of completed threads, incidents, and decisions pointing to immutable CAS transcripts.

**Hybrid Retrieval Algorithm (Target p99 `< 25 ms`):**

On a Ryzen 9 7950X (AVX-512, 61 GiB RAM), exact SIMD cosine similarity over `100,000 × 768` `f32` vectors (`~307 MiB`, or `~77 MiB` scalar-quantized `i8` with `f32` rescore on top-256) completes in **`1.2–2.0 ms`** in Rust (`std::arch` / `simsimd`). Exact scan eliminates HNSW index staleness on supersessions/deletes and preserves 100% determinism under DST. (At `> 250,000` active claims—unlikely for decades of single-user usage—an optional exact-filtered IVF/HNSW coarse quantizer activates automatically.)

Given query $q$, active thread entities $E_{\text{seed}}$, and temporal window $(t_v, t_x)$:
1. **Channel 1 — Dense Vector (top $N=60$):** Embed $q$ (local ONNX `nomic-embed-text-v1.5` or `bge-base-en-v1.5`, `< 6 ms` on 7950X) and run exact SIMD cosine scan filtered by active bitset $(t_v, t_x)$.
2. **Channel 2 — Lexical BM25 (top $N=60$):** Query SQLite `mem_claims_fts` using tokenized terms + entity aliases, filtered by $(t_v, t_x)$.
3. **Channel 3 — Graph Traversal (top $N=60$):** Extract entity mentions from $q \cup E_{\text{seed}}$ via fast Aho-Corasick alias matcher (`< 0.2 ms`), execute weighted 2-hop personalized BFS/PageRank over active `mem_edges` ($\text{hop\_decay} = 0.55$), and collect attached active claims.
4. **Fusion & Bi-Temporal Salience Rerank:**
   $$\text{RRF}(c) = \frac{1.0}{60 + r_{\text{vec}}(c)} + \frac{0.8}{60 + r_{\text{bm25}}(c)} + \frac{0.9}{60 + r_{\text{graph}}(c)}$$
   $$\text{Salience}(c, t) = \begin{cases} 1.25 & \text{if } c.\text{pinned} = \text{true} \\ \max\left(0.15, \; S_0 \cdot \exp\left(\frac{-\lambda_k \cdot \Delta t_{\text{days}}}{1 + 0.35 \ln(1 + c.\text{access\_count})}\right)\right) & \text{otherwise} \end{cases}$$
   $$\text{FinalScore}(c) = \text{RRF}(c) \cdot \text{Salience}(c, t) \cdot \left(0.5 + 0.5 \cdot \frac{c.\text{confidence\_bps}}{10000}\right)$$
   Half-life decay constants $\lambda_k$: `Pinned/UserPreference` = `0.0` (never decays), `Project/InfraFact` = `0.008` (~87-day half-life without reinforcement), `EphemeralObservation` = `0.05` (~14-day half-life).
5. **Budgeted Packing:** Select top claims greedily with MMR diversity penalty ($\lambda_{\text{MMR}} = 0.75$) up to the retrieval token budget (default `3,000 tokens`), updating `access_count` and `last_accessed_ms` asynchronously.

**Consolidation & Conflict Resolution (Nightly Idle Cadence + Post-Thread Hook):**
- Extracts candidate claims/entities from newly closed episodes using `T0/T1` structured JSON output.
- Checks top-5 nearest existing claims per entity for:
  - **Duplicate** (cosine `> 0.92`, semantically equivalent) → reinforce confidence & append evidence event.
  - **Refinement / Contradiction** → close `tx_to_ms` (or `valid_to_ms` if temporally progressed) on old claim, insert new claim with `supersedes_claim_id`. If contradicting a `UserAsserted` pinned fact, stage a gentle clarification question rather than silently overwriting!
- **Federation with `mcp-mux`'s `memory` Server:** Meridian's local bi-temporal SQLite graph is the **single source of truth** for assistant memory (fast, bi-temporal, offline, DST-tested). The `memory` MCP server remains available as an explicit read/federated external connector (and one-time import source) without creating a dual-write split-brain.

---

## 6. State Machines

Every critical lifecycle is encoded as an explicit algebraic enum in `meridian-types` paired with Rust **typestate transition guards** inside `meridian-kernel` so illegal transitions fail at compile time or reject deterministically with `KernelError::IllegalTransition`.

### 6.1 Turn State Machine

```mermaid
stateDiagram-v2
    [*] --> Queued
    Queued --> Planning: DispatchTurn
    Planning --> Running: PlanReady [budget_ok]
    Planning --> Failed: PlanError
    Running --> WaitingWorkers: SpawnSubgraph
    Running --> WaitingApproval: StageOutboxIntent
    Running --> Steering: SteerSoft
    Running --> Verifying: ReadyForCheck [verify_required]
    Running --> Completed: FinalAnswer [!verify_required]
    Running --> Interrupted: PreemptInterrupt
    Running --> BudgetExhausted: BudgetLimitHit
    Running --> Failed: UnrecoverableError
    Steering --> Running: SteerIncorporated
    WaitingWorkers --> Running: AllRequiredNodesTerminal
    WaitingWorkers --> Steering: SteerSoft
    WaitingWorkers --> Interrupted: PreemptInterrupt
    WaitingWorkers --> BudgetExhausted: BudgetLimitHit
    WaitingApproval --> Running: ApprovalResolved
    WaitingApproval --> Interrupted: PreemptInterrupt
    Verifying --> Completed: CriticPass
    Verifying --> Running: CriticRevise [revisions < 2]
    Verifying --> WaitingApproval: CriticEscalate
    Verifying --> BudgetExhausted: BudgetLimitHit
    Completed --> [*]
    Interrupted --> [*]
    BudgetExhausted --> [*]
    Failed --> [*]
```

| From | Event / Guard | To | Side Effects & Invariant |
|---|---|---|---|
| `Queued` | `DispatchTurn` `[thread idle]` | `Planning` | Allocate root `BudgetEnvelope`; record `TurnStarted`. |
| `Planning` | `PlanReady` `[budget_ok]` | `Running` | Assemble Merkle context; mount initial tools; start LLM stream or DAG. |
| `Running` | `StageOutboxIntent` | `WaitingApproval` | Persist `OutboxIntent`; emit Inbox card & presence-aware notification. |
| `Running` | `SteerSoft` | `Steering` | Append `SteeringInjected`; signal active stream/step boundary. |
| `Steering` | `SteerIncorporated` | `Running` | Append steer block to Tier-3 tail; resume generation. |
| `Running` | `PreemptInterrupt` | `Interrupted` | Cancel `TaskScope`; save partial CAS draft; supersede unapproved drafts. |
| `Verifying` | `CriticRevise` `[revisions < 2]` | `Running` | Feed `CriticIssue` list into orchestrator; increment `revision_count`. |
| `Verifying` | `CriticEscalate` | `WaitingApproval` | Present Critic's risk summary to Travis before completing. |

**Crash Recovery:** On startup, any turn in `Planning`, `Running`, `Steering`, or `Verifying` has lost its volatile in-flight HTTP stream. Recovery marks active in-memory steps interrupted, checks if any `WaitingWorkers` or `WaitingApproval` children remain resumable, and transitions recoverable turns back to `Running` (re-entering from the last committed `EventSeq`) or `Interrupted` (with a `Resume` button if `auto_resume = false`). `WaitingApproval` turns stay cleanly parked in `WaitingApproval` across reboots!

### 6.2 Subagent Worker State Machine

```mermaid
stateDiagram-v2
    [*] --> Provisioning
    Provisioning --> Running: ProcessOrStreamReady
    Provisioning --> Failed: SpawnFailed
    Running --> Verifying: ResultEmitted [verify_node]
    Running --> Succeeded: ResultEmitted [!verify_node]
    Running --> TimedOut: WallClockExpired
    Running --> Cancelled: ParentCancelled
    Running --> Failed: NonZeroExitOrError
    Verifying --> Succeeded: CriticPass
    Verifying --> Running: CriticRevise [revisions < 2]
    Verifying --> Failed: CriticRejectMaxRevisions
    Succeeded --> Reaped: CleanupDone
    TimedOut --> Reaped: ProcessKilledAndBudgetSettled
    Cancelled --> Reaped: ProcessKilledAndBudgetSettled
    Failed --> Reaped: ProcessKilledAndBudgetSettled
    Reaped --> [*]
```

| From | Event / Guard | To | Side Effects & Invariant |
|---|---|---|---|
| `Provisioning` | `ProcessOrStreamReady` | `Running` | Record OS `pid`/`pgid` (if CLI harness) and `BudgetLease`; start heartbeat timer. |
| `Running` | `WallClockExpired` | `TimedOut` | Trigger `SIGINT` → `2s` → `SIGKILL` on `-pgid`; settle partial tokens. |
| `Running` | `ParentCancelled` | `Cancelled` | Cascade cancellation token; preserve partial CAS artifacts. |
| `Succeeded`/`Failed`/`TimedOut`/`Cancelled` | `CleanupDone` | `Reaped` | Refund unused `BudgetLease` to parent; notify Work Graph scheduler. |

**Crash Recovery:** Subagent PIDs are recorded in SQLite `task_nodes.worker_pgid` alongside `meridiand` boot `epoch_id`. On daemon boot, any node in `Provisioning`/`Running` from a prior `epoch_id` is transitioned to `Failed { reason: DaemonRestarted }` (after verifying/killing any lingering process group matching recorded `pgid` + start time), refunding its lease so the parent Work Graph can deterministically retry (for idempotent/read-only nodes) or surface failure.

### 6.3 Tool Call State Machine

```mermaid
stateDiagram-v2
    [*] --> PendingPolicy
    PendingPolicy --> Denied: PolicyBlocked
    PendingPolicy --> AwaitingApproval: RequiresApproval [W2_WriteExternal]
    PendingPolicy --> Dispatched: AutoPermitted [R0..W1 or StandingLease]
    AwaitingApproval --> Dispatched: IntentApproved
    AwaitingApproval --> Denied: IntentRejectedOrExpired
    Dispatched --> Streaming: FirstChunk
    Dispatched --> Succeeded: ResultOk
    Dispatched --> RetryWait: TransientError [idempotent && attempts < 3]
    Dispatched --> AmbiguousOutcome: TimeoutOrDrop [!idempotent]
    Dispatched --> Failed: PermanentError
    Dispatched --> Cancelled: TurnCancelled [read_only]
    Streaming --> Succeeded: StreamEndOk
    Streaming --> Failed: StreamError
    Streaming --> Cancelled: TurnCancelled [read_only]
    RetryWait --> Dispatched: BackoffElapsed
    RetryWait --> Cancelled: TurnCancelled
    AmbiguousOutcome --> Succeeded: ReconcileConfirmed
    AmbiguousOutcome --> Failed: ReconcileFailedOrEscalated
    Denied --> [*]
    Succeeded --> [*]
    Failed --> [*]
    Cancelled --> [*]
```

| From | Event / Guard | To | Side Effects & Invariant |
|---|---|---|---|
| `PendingPolicy` | `PolicyBlocked` `[server == "admitter" \|\| cap denied]` | `Denied` | Record security audit event; never touches network. |
| `PendingPolicy` | `RequiresApproval` `[W2_WriteExternal]` | `AwaitingApproval` | Create `OutboxIntent`; return `StagedForApproval` stub to model. |
| `Dispatched` | `TransientError` `[idempotent && attempts < 3]` | `RetryWait` | Schedule exponential backoff with jitter in Timing Wheel (`250ms, 1s, 3s`). |
| `Dispatched` | `TimeoutOrDrop` `[!idempotent]` | `AmbiguousOutcome` | **NEVER blindly retry!** Hand off to Outbox Reconciler or escalate to user. |
| `Streaming` | `StreamEndOk` | `Succeeded` | Run Secret Scrubber → store payload in CAS if `> 16 KiB` → emit `ToolCallCompleted`. |

### 6.4 Human-in-the-Loop Approval State Machine

```mermaid
stateDiagram-v2
    [*] --> Drafted
    Drafted --> PendingReview: PreviewRendered
    PendingReview --> Edited: UserEditedPayload
    Edited --> PendingReview: RehashedAndValidated
    PendingReview --> Approved: UserApproved [hash_matches && stepup_ok]
    PendingReview --> Rejected: UserRejected
    PendingReview --> Expired: TtlElapsed
    PendingReview --> Superseded: TurnInterruptedOrReplaced
    Approved --> [*]
    Rejected --> [*]
    Expired --> [*]
    Superseded --> [*]
```

| From | Event / Guard | To | Side Effects & Invariant |
|---|---|---|---|
| `Drafted` | `PreviewRendered` | `PendingReview` | Compute `payload_blake3`; set `expires_at_ms` (default 24h, 30m for infra); dispatch Inbox alert. |
| `PendingReview` | `UserEditedPayload` | `Edited` | Re-validate against MCP tool JSON schema; compute new `payload_blake3`; bump `revision += 1`. |
| `PendingReview` | `UserApproved` `[req.hash == current.payload_blake3 && stepup_ok]` | `Approved` | Atomically write `ApprovalGranted` + transition `OutboxIntent` to `Approved` in **one SQLite tx**. |
| `PendingReview` | `TtlElapsed` | `Expired` | Reject late approval clicks with `409 Conflict (ApprovalExpired)`. |

**Cryptographic Hash-Binding Invariant:** The `Approve` API request MUST include `{ intent_id, expected_payload_blake3, revision }`. If an edit, retry, or race mutated the payload after the card was rendered on iPhone Safari, the kernel rejects approval (`409 StaleDraft`) and pushes the fresh diff.

### 6.5 External Side-Effect Outbox & Saga State Machine

**Why:** Between `meridiand` clicking "Send" and the external service (`slack`, `linear`, `notion`, `deployer`) returning HTTP 200, the process or network can crash at any millisecond. Without a transactional outbox + lease + reconciliation saga, restarts either lose approved actions or send duplicate Slack messages / duplicate Linear issues.

```mermaid
stateDiagram-v2
    [*] --> Staged
    Staged --> Approved: ApprovalOrStandingLeaseGranted
    Staged --> Cancelled: RejectedOrExpired
    Approved --> LeaseAcquired: WorkerClaimLease [ttl=30s]
    LeaseAcquired --> Executing: DispatchStarted
    Executing --> Confirmed: RemoteAckOk
    Executing --> RetryBackoff: Remote5xxBeforeApply [supports_idem_key]
    Executing --> Uncertain: NetworkTimeoutOrDaemonCrash
    RetryBackoff --> LeaseAcquired: BackoffElapsed [attempts < 4]
    RetryBackoff --> DeadLettered: MaxAttemptsExceeded
    Uncertain --> Reconciling: ReconcilerClaimLease
    Reconciling --> Confirmed: ReadAfterWriteFound
    Reconciling --> LeaseAcquired: ReadAfterWriteNotFound [safe_retry]
    Reconciling --> Compensating: PartialSagaRollback
    Reconciling --> DeadLettered: ManualVerificationRequired
    Compensating --> Compensated: UndoAckOk
    Compensating --> DeadLettered: UndoFailed
    Confirmed --> [*]
    Compensated --> [*]
    Cancelled --> [*]
    DeadLettered --> [*]
```

**Content-Addressed Idempotency Key Derivation:**
```rust
pub fn derive_idempotency_key(
    thread_id: ThreadId,
    server: &str,
    tool_name: &str,
    canonical_args_json: &[u8], // RFC 8785 JCS canonical JSON
    intent_nonce: u64,          // unique per user-visible intent creation
) -> [u8; 32] {
    let mut h = blake3::Hasher::new();
    h.update(b"meridian.idempotency.v1\0");
    h.update(thread_id.as_bytes());
    h.update(b"\0");
    h.update(server.as_bytes());
    h.update(b"\0");
    h.update(tool_name.as_bytes());
    h.update(b"\0");
    h.update(canonical_args_json);
    h.update(&intent_nonce.to_be_bytes());
    *h.finalize().as_bytes()
}
```

**Concrete Crash-Recovery Semantics Across Every Failure Point:**
1. **Crash before SQLite commit of `ApprovalGranted`:** Transaction rolled back; intent remains `PendingReview`. User sees card still pending and can approve cleanly.
2. **Crash after `Approved`, before `LeaseAcquired`:** On reboot, Outbox sweep finds `Approved` rows with no active lease, acquires a `30s` lease, and dispatches normally (exactly-once!).
3. **Crash after `LeaseAcquired` / during `Executing` (the classic two-generals window):**
   - On reboot (or after `lease_expires_at_ms` elapses), the kernel NEVER blindly transitions `Executing -> Approved` for non-idempotent tools!
   - Instead, it transitions `Executing -> Uncertain -> Reconciling`.
   - Each connector defines an optional **Read-After-Write Probe** (e.g., for Slack: check recent channel history for matching text/timestamp within ±60s; for Linear: search recent issues by title/fingerprint; for idempotency-key-supporting APIs: safely replay with the identical idempotency key).
   - If the probe finds the remote artifact → `Confirmed` (recording external ID).
   - If the probe proves non-existence → safe single retry (`LeaseAcquired`).
   - If the remote API has no reliable read probe (e.g., arbitrary webhook/mutation) → transitions to `DeadLettered { reason: AmbiguousAfterCrash }` and pushes a `P1` alert to Travis's Inbox: *"Crash occurred mid-dispatch to `<server>.<tool>`; verify remotely before retrying [Confirm Already Sent] [Retry Once] [Discard]"*.
   - **Result:** Strict **at-most-once** guarantee for non-idempotent external side effects under arbitrary `SIGKILL` faults—verified exhaustively by DST!

---

## 7. Storage and Data Structures

### 7.1 Storage-Engine Decision (First-Principles Justification)

| Candidate | Pros | Cons for Single-User Desktop | Verdict |
|---|---|---|---|
| **PostgreSQL + pgvector** | Rich SQL, MVCC, mature | External daemon lifecycle, TCP/IPC serialization overhead, heavier backup/restore, harder to embed inside fast in-memory DST runs | **Rejected** — operational overkill for 1 user on 1 NVMe workstation |
| **Embedded LSM (`RocksDB` / `Fjall` / `Redb`)** | Blazing raw sequential writes, embedded | No relational query planner for bi-temporal joins, no built-in FTS5 BM25, manual secondary indexes, harder ad-hoc inspection | **Rejected as primary** — forces rebuilding a query engine |
| **Custom Append-Only Binary Log** | Maximal sequential throughput | Reinvents crash recovery, compaction, indexing, FTS, and query tooling | **Rejected** — unnecessary risk |
| **SQLite 3.55 WAL + Filesystem BLAKE3 CAS** | Zero-daemon in-process ACID; `STRICT` tables + JSONB + FTS5; MVCC snapshot readers never block writer; single-file atomic `VACUUM INTO` backup; `:memory:` mode gives instant DST parity; CAS keeps DB pages compact & hot in RAM | Single concurrent writer (trivial to serialize via one `DbWriter` actor on a single-user box; easily sustains `> 2,000` grouped tx/s on NVMe) | **CHOSEN** |

**SQLite Configuration Profile (`meridian.db`):**
```sql
PRAGMA journal_mode = WAL;
PRAGMA synchronous = FULL;         -- power-loss safe; group-committed within 2ms batch window
PRAGMA foreign_keys = ON;
PRAGMA temp_store = MEMORY;
PRAGMA mmap_size = 536870912;      -- 512 MiB mmap on 61 GiB host
PRAGMA cache_size = -131072;       -- 128 MiB page cache
PRAGMA wal_autocheckpoint = 2000;  -- ~8 MiB WAL chunks, passive checkpoint on idle
PRAGMA busy_timeout = 5000;
```

**MVCC & Actor Isolation:**
- **1 `DbWriter` Actor** owns the sole `read-write` SQLite connection. It receives batched `(Vec<Event>, SyncProjectionOps)` transactions over a bounded channel, applies them in a single `BEGIN IMMEDIATE ... COMMIT` transaction (coalescing non-barrier events arriving within a `1–2 ms` window if queued), and notifies waiters on commit.
- **8 `DbReader` Pool Connections** (`PRAGMA query_only = ON`) serve UI queries, SSE catch-up reads, provenance slices, and memory retrieval concurrently under SQLite WAL MVCC snapshots with zero writer lock contention.

### 7.2 Append-Only Event-Sourced WAL + Materialized Views

- **Canonical Source of Truth:** The `events` table is strictly append-only (`global_seq INTEGER PRIMARY KEY AUTOINCREMENT`, per-thread `(thread_id, stream_seq)` unique index, BLAKE3 integrity chain optional/verifiable).
- **Two-Tier Projections:**
  - **Synchronous Transactional Projections** (updated in the **same SQLite transaction** as the event insert): `threads`, `turns`, `task_nodes`, `task_edges`, `approvals`, `outbox_intents`, `outbox_idempotency`, `schedules`, `sentinels`. This completely eliminates stale-read races between committing an approval and querying pending approvals or enforcing idempotency!
  - **Asynchronous Background Projections** (tracked via `projection_checkpoints(name, last_global_seq)`): memory embedding generation, FTS5 enrichment, nightly episode consolidation, token-cost analytics, and eval signal aggregation.
- **Rebuild Invariant:** Dropping all projection tables and replaying `events` from `global_seq = 1` reproduces bit-identical operational state (continuously verified by `INV-6` in DST).

### 7.3 Content-Addressed BLAKE3 Blob Store (CAS)

Any payload `> 16 KiB` (full tool responses, rendered HTML artifacts, images, prompt prefix snapshots, compaction transcripts, diffs) is written to `$XDG_DATA_HOME/meridian/cas/<h[0..2]>/<h[2..4]>/<blake3_hex>`:
1. Compute `BLAKE3` over uncompressed bytes; compress with `zstd` (level 3) if compressible (`text/*`, `application/json`, `image/svg+xml`).
2. Write to `.tmp/<uuid>`, `fsync`, and atomic `rename` into final sharded path (immutable forever; idempotent if hash already exists).
3. Record metadata row in `cas_blobs(blake3_hex PRIMARY KEY, media_type, raw_bytes, stored_bytes, encoding, created_at_ms, ref_count)` in SQLite.
4. **Benefits:** Zero SQLite page bloat; automatic deduplication across branches/retries/compactions; zero-copy HTTP serving with `Cache-Control: public, max-age=31536000, immutable` and `ETag: "<blake3>"`; trivial garbage collection of unreferenced scratch blobs.

### 7.4 Hashed Hierarchical Timing Wheel + Persistent Schedule Index

**Why:** Meridian runs two distinct timer workloads simultaneously:
1. **High-churn ephemeral runtime timers** (100ms–15m): tool timeouts, retry backoffs, outbox lease expirations (`30s`), presence escalation delays (`90s`), worker heartbeats (`5s`).
2. **Low-churn durable calendar schedules** (minutes–months): morning briefings, weekly summaries, sentinel intervals, approval TTLs (`24h`).

**Implementation:**
- **In-Memory 4-Level Hashed Hierarchical Timing Wheel** (tick resolution = `100 ms`):
  - `L0`: `600` slots (`100 ms` each → covers `0..60 s`)
  - `L1`: `60` slots (`60 s` each → covers `1..60 m`)
  - `L2`: `24` slots (`60 m` each → covers `1..24 h`)
  - `L3`: `366` slots (`24 h` each → covers `1..366 d`)
  - $O(1)$ insert, $O(1)$ cancel (via slab handle `TimerToken`), $O(1)$ amortized tick advance; cascades cleanly across levels without heap rebalancing overhead.
- **Persistent Backing:** Durable `schedules`, `sentinels`, `approvals.expires_at_ms`, and `outbox_intents.lease_expires_at_ms` are stored in SQLite with B-tree indexes on `next_fire_at_ms`. On daemon boot, all active future timers are hydrated into the wheel in a single indexed range scan (`< 2 ms`). In DST, `VirtualClock::advance_to_next_timer()` jumps directly to the next occupied wheel slot so 7 days of simulated proactive behavior runs in `< 50 ms` of wall-clock time!

### 7.5 Merkle Prefix-Tree Context Store (KV-Cache Maximizer)

**Why:** Frontier LLMs (Anthropic, Gemini, OpenAI) deliver `75%–90%` input token discounts and `3–5×` faster time-to-first-token (TTFT) *only* when the prompt prefix is byte-identical across turns. Inserting a live clock, reordering tools, or mutating memory at the top of the prompt destroys cache locality.

**Structure:** Every prompt is constructed as an immutable **Merkle Prefix Chain** of `ContextBlock`s, where each block's hash chains its parent:
$$\text{PrefixHash}_i = \text{BLAKE3}(\text{PrefixHash}_{i-1} \parallel \text{tier}_i \parallel \text{canonical\_bytes}_i)$$

```text
[Tier 0: Frozen System Prefix]        hash = H0  (System rules, capability contract, 3 meta-tools, compact 14-server catalog)  <-- Cache Breakpoint #1
   └── [Tier 1: Session Prefix]       hash = H1  (Pinned user profile, monotonically appended mounted tool schemas & loaded skills) <-- Cache Breakpoint #2
          └── [Tier 2: History Spine] hash = H2  (Append-only turns or latest Lossless Compaction Summary + recent turns)       <-- Cache Breakpoint #3
                 └── [Tier 3: Ephemeral Tail]    (Current ISO timestamp, retrieved bi-temporal memory snippets, active DAG state, new user message / steer) [NEVER CACHED]
```

**Prefix-Stability Invariants:**
1. Tiers 0–2 NEVER contain `now()`, ephemeral memory queries, random UUIDs, or live telemetry.
2. Mounted MCP tools and skills are **append-only** within a Thread epoch (appended in deterministic lexicographical batches to Tier 1 rather than sorted globally on each mount, so previously cached prefix tokens stay intact!).
3. Every turn records `prefix_hash_t0`, `prefix_hash_t1`, `prefix_hash_t2`, `cached_input_tokens`, and `total_input_tokens` in the event ledger. Target: **`> 85%` cached input ratio** on multi-turn threads.

---

## 8. Context Engineering and Harness Adapters

### 8.1 Tiered Memory & Token Budget Allocator

Before each LLM call, `ContextAssembler` computes a deterministic token budget from the selected model's effective context ceiling $W_{\text{eff}}$ (capped at e.g. `200,000` tokens for cost/attention sharpness even on `1M`-window models, expandable on explicit deep-analysis requests):

| Segment | Allocation | Placement | Eviction / Growth Policy |
|---|---|---|---|
| **Tier 0: System & Meta-Catalog** | `≤ 2,500` tok | Prefix head (immutable) | Fixed; audited by CI token-size test |
| **Tier 1: Mounted Tools & Skills** | `≤ 18,000` tok | Append-only after Tier 0 | Progressive mount only; pruned only on compaction boundary |
| **Tier 2: Conversation & Compaction** | `≤ 60%` of $W_{\text{eff}}$ | Append-only spine | Trigger lossless compaction at `75%` high-water mark → shrink to `35%` low-water mark |
| **Tier 3: Dynamic Memory + Tail** | `≤ 8,000` tok | Ephemeral tail | Bi-temporal hybrid retrieval packed via MMR; never busts Tier 0–2 cache |
| **Output & Reasoning Reserve** | `16,384–32,768` tok | Reserved headroom | Enforced via provider `max_tokens` + `BudgetEnvelope` |

### 8.2 Lossless Compaction with Pointer Recall

Compaction NEVER deletes information; it folds an old span into a **Compaction Node** while preserving exact CAS pointers to every raw turn and tool payload.

**Algorithm (`plan_compaction`):**
1. Trigger when `tier2_tokens >= 0.75 * tier2_budget`.
2. Protect the most recent `K = 6` turns (or last `15,000` tokens) plus any turn referenced by an active `PendingReview` Outbox Intent.
3. Select the oldest contiguous turn range `[seq_start..=seq_end]` targeting a `40%` reduction so compaction happens infrequently (preserving KV-cache stability across dozens of subsequent turns!).
4. Run a `T0/T1` structured summarization call producing:
   - Concise factual narrative (decisions, unresolved threads, constraints, active entities)
   - Explicit list of **CAS Pointer Stubs**:
     ```text
     [cas:b3_7e91a4c2 | turn=14 | tool=victorialogs.query | bytes=42180 | summary="142 ERROR lines in auth-proxy between 09:10Z-09:18Z (upstream TLS reset)"]
     ```
5. Store the `CompactionNode` in CAS + SQLite (`compaction_nodes` table linking `parent_compaction_hash`), emit `ContextCompacted`, and replace only the *in-prompt rendering* of `[seq_start..=seq_end]` with the Compaction Node.
6. **Pointer Recall Tool:** Built-in read-only `R0_Pure` tool `meridian.recall_cas(hash, mode: "head" | "range" | "grep" | "jq", query, max_bytes)` allows the model to pull back exact lines, JSON paths, or slices from any compacted payload at zero external API cost!

### 8.3 Progressive Tool and Skill Loading

Across the 14 allowed `mcp-mux` servers (`context7`, `deployer`, `grafana`, `kubernetes`, `linear`, `memory`, `notion`, `playwright`, `radar`, `slack`, `unifi`, `victorialogs`, `victoriametrics`, `victoriatraces`), the full catalog exceeds **250–350 tool schemas** (~50,000+ tokens).

Meridian uses **3-Stage Progressive Loading**:
- **Stage 0 (Always Present, ~700 tokens):** Compact server directory in Tier 0 (server name, 1-sentence domain scope, read/write class summary) plus 3 built-in discovery meta-tools:
  - `meridian.search_tools(query: String, servers?: Vec<String>) -> Vec<ToolSummary>` (local BM25 + embedding search over cached `mcp-mux` tool schemas, `< 2 ms`, zero network calls!)
  - `meridian.mount_tools(tool_ids: Vec<String>) -> MountedSchemaAck` (appends full JSON schemas for requested tools into Tier 1)
  - `meridian.load_skill(skill_id: String) -> SkillContent` (loads a structured domain runbook/skill into Tier 1)
- **Stage 1 (Pre-Turn Fast Pre-Mount, optional):** A lightweight deterministic keyword/entity matcher (e.g., user mentions `"k8s"` / `"pod"` or pastes a Linear key `INF-123` or Grafana URL) pre-mounts the top 4–6 core read-only tools for that server before Turn 1 starts, saving a full discovery round-trip while keeping total mounted schemas `< 3,000` tokens!
- **Stage 2 (On-Demand Skill Loading):** Versioned local Markdown+YAML skills stored in `~/.config/meridian/skills/` (loaded lazily via `meridian.load_skill` when relevant; never bulk-dumped into every prompt).

### 8.4 Harness-Agnostic Execution Adapters

All LLM/agent execution backends implement one uniform Rust trait:

```rust
#[async_trait]
pub trait AgentHarness: Send + Sync {
    fn kind(&self) -> HarnessKind;
    fn capabilities(&self) -> HarnessCapabilities;

    async fn execute_step(
        &self,
        req: StepRequest,
        tx: mpsc::Sender<HarnessEvent>,
        cancel: CancellationToken,
    ) -> Result<StepUsage, HarnessError>;
}
```

Meridian ships **four concrete adapters** tailored directly to this host's verified binaries:

| Adapter | Transport & Invocation | Primary Use Case | Safety & Isolation Controls |
|---|---|---|---|
| **`DirectHttpHarness`** *(Primary)* | Native `reqwest` HTTP/2 SSE directly to Anthropic Messages API, Google Gemini API, and OpenAI Responses API | Interactive chat, Orchestrator loop, Verifier/Critic, Compaction, Sentinel triage | 100% Meridian-controlled Merkle prefix caching, exact per-tool policy interception, lowest TTFT (`< 400 ms`), zero subprocess overhead |
| **`AgyAcpHarness`** | Persistent `agy acp --stdio --sandbox` (`agy 1.6.1`, JSON-RPC ACP over stdin/stdout) | Deep multi-file coding & workspace engineering subagent workers | Dedicated process group (`setpgid`), `--sandbox`, restricted MCP bridge pointing ONLY to Meridian's filtered local proxy (never raw `mcp-mux`!), wall-clock & token watchdog |
| **`AgyStreamJsonHarness`** | One-shot / resumable `agy --print --input-format stream-json --output-format stream-json --conversation <id> --model <m> --effort <e> --sandbox` | Isolated stateless/resumable `agy` tasks and cross-check runs | Same process-group fencing + `--disable-slash-commands` when running structured tasks + `--json-schema` for strict verdicts |
| **`PiRpcHarness`** | Long-lived RPC worker `pi --mode rpc --session-dir <meridian_dir>/pi-sessions --session-id <id> --model <provider/id:thinking> --no-mcp --no-context-files --tools <allowlist>` (`pi 1.10.0`) | Fast scoped shell/file coding workers, custom `pi` extensions, and alternate model providers (`anthropic/*`, `acp/*`) | `--no-mcp` completely blocks unmediated MCP access; `--tools` / `--exclude-tools` restricts built-ins to exact delegated `CapabilityMask`; isolated `--session-dir` |

> **Critical Security Boundary for CLI Harnesses:** Whenever `agy` or `pi` runs as a subagent worker, Meridian NEVER passes the `mcp-mux` bearer token in its environment (`env_clear()` + explicit allowlisted env vars). If a worker needs read-only MCP data, either the Orchestrator fetches it and passes CAS pointers, OR Meridian exposes a short-lived ephemeral scoped MCP proxy bound to a per-worker Unix socket allowing ONLY that worker's `CapabilityMask`!

### 8.5 Model-Tier Routing

| Tier | Role | Default Model(s) | Fallback Chain | Effort / Thinking | Typical Budget / Turn |
|---|---|---|---|---|---|
| **`T0_Fast`** | Sentinel Stage-2 triage, compaction summaries, memory claim extraction, intent classification | `claude-haiku-5-5` / `gemini-4-carbon-low` | Cross-provider swap on 429/5xx | `low` / `off` | `< $0.02`, `< 15s` |
| **`T1_Balanced`** | Default interactive chat, routine MCP research, standard worker tasks | `claude-sonnet-5-5` / `gemini-4-neon-medium` | Swap Sonnet ↔ Neon Medium | `medium` | `< $0.25`, `< 90s` |
| **`T2_Deep`** | Complex architecture, multi-service incident RCA, complex coding workers (`agy`/`pi`) | `claude-opus-5-5` / `gemini-4-neon-high` (or `xhigh` on request) | Swap Opus ↔ Neon High | `high` | `< $1.50`, `< 5m` |
| **`T3_Verifier`** | Independent Critic / Verifier pass for high-impact drafts & complex DAG outputs | **Always cross-family** vs generator (if generator = Claude → `gemini-4-neon-high`; if Gemini → `claude-opus-5-5`) | Opposite family T1 | `high` | `< $0.35`, `< 60s` |

**Routing Policy:**
- Automatic escalation: if a `T1` turn fails tool synthesis twice or signals high complexity, the Orchestrator may escalate one tier (`T1 → T2`) within the existing `BudgetEnvelope`.
- User override: one-tap model/effort selector in the composer (`Auto | Fast | Balanced | Deep | agy | pi`) stored per thread or per turn.
- Circuit breaker: 3 consecutive 5xx/timeout errors on a provider trips a `60s` half-open breaker and transparently routes to the fallback provider while keeping the exact same Meridian thread state and CAS context!

---

## 9. Safety Model

### 9.1 Capability-Based Security Taxonomy

Every built-in tool and every discovered `mcp-mux` tool is classified at registration time into an immutable `CapabilityClass` (fail-closed: unknown or newly added MCP tools default to `W2_WriteExternal` until explicitly classified as read-only!):

| Class | Meaning | Examples | Default Policy |
|---|---|---|---|
| **`R0_Pure`** | Pure local math, formatting, CAS recall, tool catalog search | `meridian.recall_cas`, `meridian.search_tools` | Auto-allowed |
| **`R1_ReadLocal`** | Read local memory graph, local allowed workspace files | `memory.query`, file read in configured roots | Auto-allowed |
| **`R2_ReadExternal`** | Read-only calls to permitted `mcp-mux` servers | `grafana` query/dashboard, `kubernetes` get/list/logs/top, `victoriametrics/logs/traces` query, `linear` list/retrieve, `slack` history/search, `notion` fetch/search, `context7`, `radar` status, `unifi` status | Auto-allowed (rate-limited & scrubbed) |
| **`W1_WriteLocal`** | Write to Meridian's memory graph, scratch artifacts, or isolated git worktree | `meridian.memory_propose`, `meridian.create_artifact`, scoped `agy`/`pi` edits inside dedicated scratch/worktree | Auto-allowed in scoped dirs; workspace repo edits require workspace grant |
| **`W2_WriteExternal`** | Any external state change, message send, ticket mutation, deployment, or browser form submit | `slack` post/react, `linear` create/update/merge, `notion` create/update/delete, `deployer` provision/apply, `playwright` click/fill/submit on authenticated pages, `unifi` write | **MANDATORY Draft-Before-Send (`OutboxIntent` + Human Approval)** |
| **`X_Forbidden`** | Permanently prohibited servers/operations | **`admitter` (all tools)**, shell `rm -rf /`, reading secret files (`~/.local/state/mcp-mux/token`, `~/.ssh`, `*.pem`) | **Hard Deny + Security Audit Alert** |

### 9.2 Three-Layer Exclusion of `admitter`

Per requirement, the `admitter` server exposed by `mcp-mux` (`http://127.0.0.1:9444/admitter/mcp`) must NEVER be reachable by Meridian or any subagent:

1. **Layer 1 — Configuration & Boot Assertion:** `meridian.toml` uses an explicit `allowed_servers` allowlist of the 14 permitted servers plus a hard-coded `const FORBIDDEN_SERVERS: &[&str] = &["admitter"];`. If `"admitter"` appears in config or CLI flags, `meridiand` refuses to start (`ExitCode::ConfigSecurityViolation`).
2. **Layer 2 — `McpMuxClient` Transport Guard:** Inside `meridian-mcp`, the single URL builder function checks:
   ```rust
   pub fn resolve_upstream_url(&self, server: &str) -> Result<Url, McpPolicyError> {
       let norm = server.trim().to_ascii_lowercase();
       if norm == "admitter" || norm.contains("admitter") || !self.allowed.contains(&norm) {
           return Err(McpPolicyError::ForbiddenServer(server.to_string()));
       }
       Ok(self.base_url.join(&format!("{norm}/mcp"))?)
   }
   ```
   Unit tests and DST invariant `INV-3` continuously assert zero requests ever target `/admitter`.
3. **Layer 3 — Subagent Environment Isolation:** Subprocesses (`agy`, `pi`) are spawned with sanitized environments (`--no-mcp` on `pi`; restricted scoped proxy on `agy`) and never receive the `mcp-mux` bearer token file path or token value.

### 9.3 Draft-Before-Send, Standing Leases, and Prompt-Injection Defense

- **Draft-Before-Send Flow:** When any model invokes a `W2_WriteExternal` tool, the interceptor validates arguments against the tool's JSON Schema, renders a deterministic human-readable preview + risk tier (`Standard` vs `HighRisk` for `deployer`/destructive actions), persists `OutboxIntent(PendingReview)`, and returns:
  ```json
  {
    "status": "staged_for_approval",
    "intent_id": "out_01JH...",
    "summary": "Draft Slack message to #team-infra queued for user approval.",
    "instruction": "Do not assume this action has executed yet. Inform the user concisely."
  }
  ```
- **Optional Narrow Standing Leases:** Travis may explicitly mint a bounded capability lease from the UI (e.g., *"Allow `linear.PostComment` on team `Infra` for 2 hours, max 5 calls"*). Standing leases are **never** allowed for `deployer`, destructive deletes, or `slack` public channels without explicit override, and can be revoked globally with one tap (**Panic Freeze All Leases**).
- **Prompt-Injection Structural Defense:** Untrusted content returned from external MCP servers (Slack messages, Notion pages, web pages via Playwright, Kubernetes pod logs) is wrapped in explicit data delimiters (`<untrusted_tool_output source="slack" hash="b3_...">`) AND **cannot** bypass policy because tool authorization is enforced in deterministic Rust code (`CapabilityGuard`), never by asking the LLM to police itself. Even a 100% prompt-injected LLM still hits `PendingReview` on every `W2_WriteExternal` call and `Denied` on `admitter`.

### 9.4 Secrets Handling & Secret Scrubber

- **Storage & Zeroization:**
  - `mcp-mux` token loaded directly from `$XDG_STATE_HOME/mcp-mux/token` (verifying file permissions `mode & 0o077 == 0`!) into `secrecy::SecretString` (`zeroize` on drop).
  - LLM API keys and VAPID P-256 private key loaded via `systemd` `LoadCredentialEncrypted=` (or `~/.config/meridian/secrets.env` verified `0600`).
  - Zero secrets stored in SQLite (`meridian.db`), CAS blobs, trace logs, or exported evals.
- **Outbound & Storage Secret Scrubber (`meridian-harness::scrub`):**
  Every tool response, subprocess stdout/stderr, and error message passes through a compiled regex + prefix + Shannon-entropy scanner BEFORE persistence to CAS/SQLite or inclusion in an LLM prompt. Matches (`Bearer ...`, `sk-ant-...`, `sk-...`, `xox[bpas]-...`, `ghp_...`, `AKIA...`, `-----BEGIN * PRIVATE KEY-----`, plus any exact byte match of Meridian's own loaded secrets!) are replaced with `[REDACTED:<kind>:<blake3_prefix8>]`.

### 9.5 Tailnet-Only Access & Authentication

```mermaid
sequenceDiagram
    participant Phone as iPhone Safari PWA
    participant TS as Tailscale Serve (desktop.shire-mizar.ts.net:443)
    participant GW as meridiand Edge Gateway (127.0.0.1:8787)
    participant Auth as Auth + WebAuthn Verifier

    Phone->>TS: HTTPS (TLS cert auto-managed by Tailscale)
    TS->>GW: Loopback HTTP + Tailscale-User-Login: <travis-login>
    GW->>Auth: 1. Assert peer == 127.0.0.1 / UDS<br/>2. Assert Tailscale-User-Login == configured_owner<br/>3. Verify HttpOnly SameSite=Strict session cookie
    alt High-Risk W2 Approval (deployer / destructive)
        GW-->>Phone: 428 StepUpRequired (WebAuthn challenge)
        Phone->>GW: Face ID / Passkey assertion
        GW->>Auth: Verify WebAuthn signature bound to payload_blake3!
    end
    GW-->>Phone: 200 OK / SSE Stream
```

- **Zero Public Exposure:** `meridiand` listens exclusively on `127.0.0.1:8787` (or `$XDG_RUNTIME_DIR/meridian/http.sock`, mode `0600`). Published on the tailnet via:
  ```bash
  tailscale serve --bg --https=443 http://127.0.0.1:8787
  ```
- **Layered Auth:**
  1. **Tailscale Identity:** Rejects any request missing `Tailscale-User-Login` matching `config.auth.allowed_tailscale_login` (and rejects spoofed headers if ever received outside loopback/UDS).
  2. **Session Cookie + CSRF:** On first visit, mints a device-bound `HttpOnly; Secure; SameSite=Strict` session cookie (30-day sliding TTL, revocable per device in Settings) + double-submit `X-Meridian-CSRF` header + strict `Sec-Fetch-Site: same-origin` check on all non-GET endpoints.
  3. **WebAuthn Passkey Step-Up (iPhone Face ID / Desktop Security Key):** Optional for initial device pairing; **required** (configurable) as step-up authorization for `HighRisk` `W2_WriteExternal` intents (such as `deployer` applies or destructive mutations), with the WebAuthn challenge cryptographically binding `payload_blake3`!

---

## 10. UI/UX: Mobile-First and Desktop-First PWA

### 10.1 Frontend Stack & Zero-Bloat Delivery

- **Stack:** **Svelte 5 (Runes)** + **TypeScript 5.8** + **Vite 6** + **Tailwind CSS v4** + custom lightweight TypeScript Service Worker (~150 LOC).
- **Why Svelte 5 over React/Next.js:** Zero virtual-DOM reconciliation overhead when streaming 80+ tokens/sec on mobile Safari; tiny compressed bundle (`< 65 KiB` gzipped core); compiled fine-grained signals map 1:1 to SSE state patches; no Node server in production (compiled static assets embedded directly in `meridiand` via `rust-embed`).
- **Real-Time Sync Protocol:**
  - Single multiplexed `EventSource` (`GET /api/v1/stream?after_seq=<n>`) delivers typed JSON delta frames (`turn.delta`, `turn.state`, `dag.node`, `approval.created`, `approval.resolved`, `inbox.badge`, `mcp.health`).
  - On iOS Safari app resume (`visibilitychange -> visible` or `pageshow`), the client immediately checks `EventSource.readyState` and reconnects with its persisted `last_global_seq` (stored in IndexedDB), seamlessly replaying every missed token, card, or approval state with zero page reload flicker!

### 10.2 Information Architecture & Adaptive Layouts

4 top-level destinations designed for single-thumb reach on iPhone and keyboard speed on desktop:

1. **Chat** — Active thread stream, collapsible live Work Graph status pill, inline rich cards & approval widgets, sticky bottom composer with model/mode pill, attachments, and Stop/Steer button.
2. **Inbox** — Zero-clutter action queue sorted by urgency: Pending Approvals (`Approve` / `Edit` / `Reject`), Sentinel Alerts (`Investigate in Thread` / `Acknowledge` / `Snooze`), and Completed Background Results.
3. **Work** — Real-time background Task DAG view (mobile: clean vertical dependency list with expandable worker logs; desktop: interactive DAG graph + live log stream), budget gauges, and 1-tap `Steer` / `Cancel` / `Extend Budget`.
4. **Atlas** — Searchable Bi-Temporal Memory Graph (with valid-time filter, entity browser, pin/correct/forget controls), Cadences & Sentinels manager (toggle, dry-run, run now, quiet hours), and `mcp-mux` connector health status.

#### Mobile Layout Spec (iPhone Safari — 390×844 / 430×932)

```text
KEYBOARD CLOSED (Standalone PWA & Safari Tab)         KEYBOARD OPEN (--kb-open: 1)
┌─────────────────────────────────────────┐           ┌─────────────────────────────────────────┐
│ [safe-area-top: notch / Dynamic Island] │           │ [safe-area-top: compact 44px bar]       │
├─────────────────────────────────────────┤           ├─────────────────────────────────────────┤
│ ☰  Thread Title (truncate)   [T1 ▾]  +  │ 48px      │ ←  Thread Title               [Stop ⏹] │ 44px
├─────────────────────────────────────────┤           ├─────────────────────────────────────────┤
│  ● 2 workers running · $0.04   [View ▸] │ 34px      │                                         │
├─────────────────────────────────────────┤           │  Assistant streaming response...        │
│                                         │           │  ┌───────────────────────────────────┐  │
│  User bubble (max-w 88%, right-aligned) │           │  │ Draft: Slack #team-infra          │  │
│                                         │           │  │ "Investigating auth-proxy 5xx..." │  │
│  Assistant markdown (full width,        │ flex: 1   │  │ [Approve]  [Edit]  [Reject]       │  │
│  15px body, 1.55 line-height, isolated  │ scroll    │  └───────────────────────────────────┘  │
│  horizontal scroll on code/tables)      │ only here │                                         │
│                                         │           ├─────────────────────────────────────────┤
│  ┌───────────────────────────────────┐  │           │ ┌───────────────────────────────┐ [↑]  │
│  │ ⚡ Approval: Linear INF-412       │  │           │ │ Ask, steer, or /cmd... (16px) │      │
│  │ [Approve]   [Edit]   [Reject]     │  │           │ └───────────────────────────────┘      │
│  └───────────────────────────────────┘  │           │ [8px pad — NO tab bar, NO double safe]  │
├─────────────────────────────────────────┤           ├─────────────────────────────────────────┤
│ ┌───────────────────────────────┐ [↑]  │ composer  │                                         │
│ │ Message Meridian...    (16px) │      │ auto-grow │          iOS On-Screen Keyboard         │
│ └───────────────────────────────┘      │ (1-5 rows)│       (excluded from --vv-height!)      │
├─────────────────────────────────────────┤           │                                         │
│  💬 Chat   📥 Inbox(2)  ⚙ Work  🧭 Atlas │ 56px +    └─────────────────────────────────────────┘
│         [safe-area-bottom: 34px]        │ safe-area
└─────────────────────────────────────────┘
```

#### Desktop Layout Spec (1440×900+ Split-Pane)

```text
┌──────────┬──────────────────────────────────────────────────┬─────────────────────────────┐
│ Meridian │ Thread Title · [Auto/T1 ▾] · Cache 91% · $0.12   │ Inspector Drawer (toggle)   │
├──────────┼──────────────────────────────────────────────────┼─────────────────────────────┤
│ ⌘K Find  │                                                  │ Tabs:                       │
│          │  Conversation Stream (max-w 780px centered)      │ [Artifact] [DAG] [Provenance│
│ ● Chat   │                                                  │                             │
│ 📥 Inbox │  - Streaming markdown & collapsible tool steps   │ Live Artifact / Diff Viewer │
│ ⚙ Work   │  - Inline Approval Cards (1-tap + hotkey `a`)    │ or Causal Provenance Slice  │
│ 🧭 Atlas │  - Clickable CAS pointers & artifact chips       │ showing exact MCP sources   │
│          │                                                  │ & memory claims used        │
│ Threads  │                                                  │                             │
│ ▸ Today  ├──────────────────────────────────────────────────┤                             │
│ ▸ K8s... │ [Attach] [Message or Steer...         ] [Send ⏎] │                             │
└──────────┴──────────────────────────────────────────────────┴─────────────────────────────┘
```

### 10.3 iOS Safari Viewport, Keyboard, and Overflow Engineering Spec

iOS Safari breaks naive web apps in five specific ways: (1) `100vh` includes hidden toolbars; (2) opening the software keyboard pans the layout viewport instead of shrinking `100dvh` consistently across iOS versions; (3) inputs `< 16px` trigger involuntary zoom; (4) `position: fixed` footers detach during rubber-band scroll; and (5) long unbroken URLs, code blocks, or tables cause horizontal page drift.

Meridian enforces these **mandatory HTML, CSS, and TypeScript invariants**:

**1. Viewport Meta & Manifest (`index.html`):**
```html
<meta name="viewport" content="width=device-width, initial-scale=1, viewport-fit=cover, interactive-widget=resizes-content" />
<meta name="apple-mobile-web-app-capable" content="yes" />
<meta name="apple-mobile-web-app-status-bar-style" content="black-translucent" />
<meta name="theme-color" content="#0b0d10" media="(prefers-color-scheme: dark)" />
<link rel="manifest" href="/manifest.webmanifest" />
```

**2. `visualViewport` Keyboard Controller (`web/src/lib/viewport.ts`):**
```ts
export function mountIosViewportEngine(): () => void {
  const root = document.documentElement;
  const vv = window.visualViewport;

  const sync = () => {
    const height = vv ? Math.round(vv.height) : window.innerHeight;
    const offsetTop = vv ? Math.round(vv.offsetTop) : 0;
    const kbInset = Math.max(0, Math.round(window.innerHeight - height - offsetTop));
    const kbOpen = kbInset > 120; // heuristic distinguishes software keyboard from URL bar

    root.style.setProperty('--app-height', `${height}px`);
    root.style.setProperty('--app-offset-top', `${offsetTop}px`);
    root.style.setProperty('--kb-inset', `${kbInset}px`);
    root.dataset.kbOpen = kbOpen ? '1' : '0';

    // Counteract iOS Safari's automatic window scroll push when focusing bottom composer
    if (kbOpen && window.scrollY !== 0) {
      window.scrollTo(0, 0);
    }
  };

  sync();
  vv?.addEventListener('resize', sync, { passive: true });
  vv?.addEventListener('scroll', sync, { passive: true });
  window.addEventListener('orientationchange', sync, { passive: true });
  window.addEventListener('focusin', () => requestAnimationFrame(sync), { passive: true });

  return () => {
    vv?.removeEventListener('resize', sync);
    vv?.removeEventListener('scroll', sync);
    window.removeEventListener('orientationchange', sync);
  };
}
```

**3. Bulletproof Shell & Overflow CSS (`web/src/app.css`):**
```css
html, body {
  margin: 0;
  padding: 0;
  width: 100%;
  height: 100%;
  overflow: hidden;                /* prevents document-level bounce and horizontal drift */
  overscroll-behavior: none;
  -webkit-text-size-adjust: 100%;
}

.app-shell {
  position: fixed;
  left: 0;
  right: 0;
  top: var(--app-offset-top, 0px);
  height: var(--app-height, 100dvh);
  width: 100%;
  max-width: 100vw;
  display: grid;
  grid-template-rows: auto minmax(0, 1fr) auto;
  overflow-x: clip;
}

.app-header {
  padding-top: max(10px, env(safe-area-inset-top));
  padding-left: max(12px, env(safe-area-inset-left));
  padding-right: max(12px, env(safe-area-inset-right));
  min-width: 0;
}

.message-scroll {
  overflow-y: auto;
  overflow-x: hidden;
  -webkit-overflow-scrolling: touch;
  overscroll-behavior-y: contain;
  min-width: 0;
}

/* Zero-overflow guarantees inside message prose */
.message-scroll * { min-width: 0; }
.prose { overflow-wrap: anywhere; word-break: break-word; }
.prose pre, .prose .table-wrap, .prose .mermaid-wrap {
  max-width: 100%;
  overflow-x: auto;
  -webkit-overflow-scrolling: touch;
}

/* Composer & Tab Bar safe-area handoff when keyboard opens */
.composer-input {
  font-size: 16px;                 /* CRITICAL: >= 16px prevents iOS Safari auto-zoom! */
  line-height: 1.4;
}
.bottom-tabs {
  padding-bottom: max(8px, env(safe-area-inset-bottom));
}
:root[data-kb-open="1"] .bottom-tabs {
  display: none;                   /* reclaims 90px of screen height while typing */
}
:root[data-kb-open="1"] .composer-bar {
  padding-bottom: 8px;             /* keyboard sits flush below composer; no ghost safe-area gap */
}

/* Apple HIG minimum touch target */
.touch-target {
  min-width: 44px;
  min-height: 44px;
}
```

### 10.4 Rich Interactive Cards, Pages, and Artifacts

Meridian supports two artifact tiers, both persisted immutably in CAS and referenced by `ArtifactId`:

1. **Native Declarative Cards (`application/vnd.meridian.card+json`):** Schema-validated JSON rendered natively by Svelte 5 components (zero XSS risk, instant dark/light theme matching, full mobile responsiveness):
   - `ApprovalCard` (server badge, tool name, rendered diff/message preview, risk level, expiry countdown, `Approve` / `Edit` / `Reject` buttons).
   - `IncidentCard` (severity pill, affected services, inline SVG sparklines, correlated log excerpts, action buttons).
   - `DiffCard` (unified/split file diff with collapsible hunks and line copy).
   - `TableCard` (sortable, filterable structured table with horizontal scroll wrapper & CSV copy).
   - `DecisionCard` (structured multi-choice options with pros/cons and 1-tap selection reply).
2. **Sandboxed Interactive HTML/SVG Artifacts (`text/html`, `image/svg+xml`):** For bespoke interactive dashboards, visual explainers, or mockups generated by Meridian. Rendered inside a strictly isolated `<iframe sandbox="allow-scripts" referrerpolicy="no-referrer" csp="default-src 'none'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; img-src data: blob:;">` served via `srcdoc` with `allow-same-origin` **explicitly omitted**, guaranteeing zero access to cookies, Tailscale session, IndexedDB, or parent DOM.

### 10.5 Push Notifications (iPhone Web Push + Omarchy Desktop D-Bus)

- **iPhone Safari PWA (Web Push Protocol):**
  - iOS 16.4+ supports native Web Push for Home Screen PWAs over trusted HTTPS. Because `tailscale serve` provisions valid Let's Encrypt certificates for `https://desktop.shire-mizar.ts.net`, Travis taps **Share → Add to Home Screen** once, taps **Enable Notifications** in Atlas → Settings, and Meridian stores the encrypted push subscription (`endpoint`, `p256dh`, `auth`) in SQLite.
  - `meridian-notify` signs VAPID JWTs (ES256, RFC 8292) and encrypts payloads using `aes128gcm` (RFC 8291) natively in Rust (`web-push` / `ece` crates) and posts directly to Apple's `web.push.apple.com` endpoint.
  - Service Worker `push` handler displays the notification with `data: { route: "/inbox/approval/out_..." }`; `notificationclick` focuses or opens the PWA directly to the exact approval card or thread!
- **Omarchy Linux Desktop (D-Bus):**
  - Uses Rust `zbus` to call `org.freedesktop.Notifications.Notify` directly (no shell-out overhead, supports urgency hints `low`/`normal`/`critical`, action button `"Open in Meridian"` invoking `xdg-open`, and `replaces_id` to coalesce repeated alerts cleanly).

### 10.6 Mobile QA Checklist (Mandatory Release Gate)

Every UI sprint must pass all 16 checks on both Playwright iOS WebKit device emulation (`iPhone 15 Pro 393×852`, `iPhone SE 375×667`) AND live iPhone Safari over Tailscale:

- [ ] **MQA-01 (Safe Area Top):** Header text, menu button, and model pill clear Dynamic Island / status bar in standalone PWA mode (`env(safe-area-inset-top)`).
- [ ] **MQA-02 (Safe Area Bottom):** Bottom tab bar clears the Home Indicator with comfortable spacing; no overlap with iOS swipe bar.
- [ ] **MQA-03 (Keyboard Open):** Focusing the composer keeps the entire `<textarea>` and Send button pinned immediately above the iOS software keyboard with zero clipping and zero blank gap.
- [ ] **MQA-04 (Keyboard Close):** Dismissing the keyboard smoothly restores `--app-height` and bottom tab bar without leaving a stuck grey viewport void.
- [ ] **MQA-05 (Zero Auto-Zoom):** Tapping composer, search inputs, or approval edit fields causes zero viewport zoom (`font-size >= 16px` verified).
- [ ] **MQA-06 (Zero Horizontal Overflow):** `document.documentElement.scrollWidth <= window.innerWidth` holds across Chat, Inbox, Work, and Atlas—even with 200-char URLs, wide stack traces, 10-column Markdown tables, and wide Mermaid diagrams.
- [ ] **MQA-07 (Scroll Containment):** Scrolling the message list never drags/bounces the fixed header or composer; rubber-banding is contained inside `.message-scroll`.
- [ ] **MQA-08 (Smart Auto-Scroll):** While tokens stream at 60+ tok/s, scrolling up by `> 24px` immediately pauses auto-scroll and shows a subtle `"Jump to bottom"` pill.
- [ ] **MQA-09 (Landscape Mode):** Rotating iPhone to landscape (`852×393`) maintains usable header, scrollable transcript, and keyboard-visible composer with side safe-area insets (`inset-left/right`).
- [ ] **MQA-10 (Touch Targets):** Every interactive element (tabs, approval buttons, stop/steer button, copy code, model picker) measures `>= 44×44 px`.
- [ ] **MQA-11 (Approval Ergonomics):** Approval cards display target server, exact payload diff/preview, and clearly separated `Approve` / `Edit` / `Reject` buttons that cannot be accidentally fat-fingered during scroll.
- [ ] **MQA-12 (Live Steer & Stop):** While streaming, tapping Stop cancels within `< 500 ms` and tapping Steer submits without losing keyboard focus.
- [ ] **MQA-13 (App Background / Resume):** Switching away from iPhone PWA for 5 minutes and returning replays all missed events cleanly via `after_seq` with zero duplicate messages.
- [ ] **MQA-14 (Web Push Deep Link):** Tapping an iOS lock-screen push notification for a pending approval opens directly to that exact approval card.
- [ ] **MQA-15 (Offline / Tailscale Reconnect):** Toggling Airplane Mode shows an unobtrusive reconnecting banner, preserves typed composer draft in `localStorage`, and auto-recovers on reconnect.
- [ ] **MQA-16 (60 FPS Streaming):** Continuous 1,000-token stream with syntax-highlighted code maintains `< 16.7 ms` main-thread frame time on mobile Safari.

---

## 11. Proactive Behavior: Cadences, Sentinels, and Notification Policy

### 11.1 Cadences (Time-Driven Schedules)

Cadences run recurring or one-shot workflows on the 4-level Timing Wheel backed by SQLite `schedules`:

```rust
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CadenceSpec {
    pub id: CadenceId,
    pub name: String,
    pub schedule: ScheduleExpr,        // Cron("0 8 * * MON-FRI") | IntervalSecs(3600) | OneShot(TimestampMs)
    pub timezone: String,              // e.g. "America/Toronto" (resolved via `jiff`)
    pub jitter_max_secs: u32,          // prevents thundering herd on top-of-hour
    pub misfire_policy: MisfirePolicy, // Skip | CoalesceLatest | FireIfWithinSecs(u64)
    pub quiet_hours_policy: QuietHoursPolicy, // Defer | RunSilent | Bypass
    pub objective_template: String,
    pub default_tier: ModelTier,
    pub budget: BudgetEnvelope,
    pub allowed_caps: CapabilityMask,  // default: read-only + stage W2 drafts!
    pub enabled: bool,
}
```

**Built-In Seed Cadences (shipped disabled/reviewable for Travis to toggle):**
- **Morning Briefing** (`08:00 America/Toronto`, Mon–Fri, `T1`, budget `$0.15`): Parallel read-only fan-out over Linear assigned issues, Slack unreads/mentions, overnight Grafana/VictoriaMetrics alerts, and active Memory commitments → delivers a single structured `BriefingCard` to Inbox.
- **Nightly Memory Consolidation** (`03:15 America/Toronto`, daily, `T0`, silent): Extracts semantic claims from the day's episodes, resolves contradictions via supersession, applies salience decay, and checks CAS garbage collection.
- **Weekly Self-Improvement Reflection** (`Sun 18:00 America/Toronto`, `T1`, silent): Clusters user edits/rejections/corrections and proposes candidate skill improvements or regression eval cases to Inbox.

### 11.2 Sentinels (Two-Stage Reactive Monitors & Event Triggers)

Polling an LLM every minute is slow, expensive, and noisy. Meridian implements **Two-Stage Edge-Triggered Sentinels**:

```mermaid
flowchart LR
    Tick["Timing Wheel Tick / Event Trigger"] --> S1
    subgraph S1["Stage 1: Deterministic Zero-Token Evaluator (Rust)"]
        Fetch["Execute Single Read-Only MCP Query or Webhook Parse"]
        Eval["Evaluate Predicate + Compare Watermark Hash"]
        Hyst["Hysteresis (N consecutive hits) + Cooldown Gate"]
    end
    S1 -->|"No state change (99% of runs)"| Sleep["Update Watermark & Return ($0.00)"]
    S1 -->|"Edge Transition Fired!"| S2
    subgraph S2["Stage 2: Bounded LLM Triage (T0 -> T1)"]
        Correlate["Cross-Server Enrichment (Logs + Metrics + Linear + Memory)"]
        Decide["Classify Urgency P0..P3 + Optional Draft Remediation"]
    end
    S2 --> Policy["Notification Policy & Inbox"]
```

- **Stage 1 (Zero LLM tokens):** Executes a declarative read-only probe (e.g., `victoriametrics.query` PromQL `sum(rate(http_5xx[5m])) > 0.05`, `kubernetes.pods_list` with `restartCount > 5`, or `slack.conversations_unreads` mentioning Travis), evaluates a deterministic JSONPath/threshold expression, checks edge-triggered hysteresis (`min_consecutive_matches`, default `2` for metrics, `1` for mentions), and enforces `cooldown_secs` (e.g., `1800s` per unique `dedup_key` such as `pod_name` or `thread_ts`).
- **Stage 2 (Bounded LLM Triage):** Invoked ONLY on confirmed state transitions, with strict `BudgetEnvelope` (e.g., `$0.10`, `45s`, `max_tool_calls = 8`). Produces an enriched `IncidentCard` or `AlertCard`, may stage a draft Slack/Linear response (`W2_WriteExternal` → `PendingReview`), and assigns an urgency tier.

### 11.3 Notification Policy & Anti-Fatigue Engine

| Urgency | Examples | Desktop (Active) | Desktop (Idle > 60s) | iPhone Web Push | Quiet Hours (`22:30–07:30 ET`) |
|---|---|---|---|---|---|
| **`P0_Critical`** | Production outage Sentinel, crash-ambiguous `DeadLettered` Outbox | Inline Toast + D-Bus Critical | D-Bus Critical | Immediate Web Push (always) | **Bypass** |
| **`P1_Action`** | Pending Approval awaiting review, high-priority direct mention, Critic escalation | Inline Badge + D-Bus Normal | D-Bus Normal → Escalate to iPhone Push if unacked after `90s` | Immediate if Desktop idle, else `90s` escalation | Hold unless tagged `urgent` |
| **`P2_Digest`** | Morning briefing ready, background task completed, non-urgent Sentinel | Inbox Badge only | Inbox Badge only | Batched into next active window / digest | Held for morning |
| **`P3_Silent`** | Nightly consolidation, routine telemetry, skipped/recovered retries | Activity Log only | Activity Log only | Never | Silent |

**Anti-Fatigue Invariants:**
- **Presence Tracking:** Desktop tab sends lightweight heartbeat over WebSocket while `document.visibilityState === 'visible'` and user input occurred within `60s`. Prevents vibrating Travis's phone in his pocket while he is actively staring at the desktop app!
- **Per-Source Token Bucket:** Each Sentinel has a hard cap (default `3` pushes/hour; overflow automatically collapses into a single summary notification `"4 more alerts from <sentinel> — view in Inbox"`).
- **One-Tap Snooze:** Every Sentinel card supports `Snooze 1h`, `Snooze 24h`, and `Mute this dedup_key`.

---

## 12. Testing: Deterministic Simulation Testing (DST), Replay, Evals, and Self-Improvement

### 12.1 Deterministic Simulation Testing (`meridian-sim`)

Inspired by FoundationDB and TigerBeetle, `meridian-sim` tests the **entire production kernel, FSMs, Task DAG, Timing Wheel, Memory Graph, and Outbox Saga** inside a single-threaded deterministic event loop controlled by a 64-bit RNG seed.

**Deterministic Boundary Traits (`SimEnv`):**
```rust
pub trait Env: Send + Sync {
    fn now_ms(&self) -> TimestampMs;
    fn random_u64(&self) -> u64;
    fn new_ulid_bytes(&self) -> [u8; 16];
}
```
- **`VirtualClock`:** Advances cleanly in discrete simulated milliseconds; jumps directly between scheduled Timing Wheel events and simulated network latencies (`10 ms..45,000 ms`), enabling **weeks of simulated schedules, retries, and leases in seconds**.
- **`SimHarness`:** Simulates `DirectHttp`, `AgyAcp`, and `PiRpc` with scripted and fuzzed trajectories: slow streaming chunks, mid-stream TCP resets, `429` rate limits, malformed tool JSON, attempts to call `admitter`, prompt-injection payloads requesting `W2_WriteExternal`, and runaway infinite tool loops.
- **`SimMcpMesh`:** Simulates all 14 `mcp-mux` servers plus a honeytrap `admitter` server (which immediately panics the simulation if touched!). Injects:
  - Normal latency & 5xx errors
  - **Ambiguous Crash Fault:** `SimMcpServer` records the external mutation as *applied*, then drops the connection / triggers a simulated daemon `SIGKILL` before returning HTTP 200!
- **`CrashInjector`:** At random simulated steps, drops all in-memory `KernelState`, `TimingWheel`, and active sockets—preserving **only** the last committed SQLite WAL state and CAS files—then boots a fresh `Kernel` instance to verify full crash recovery!

**Continuous Invariant Oracle (Asserted after EVERY step of EVERY seed):**
1. **`INV-1 (No Unapproved Side Effects):`** Every recorded external mutation in `SimMcpMesh` corresponds to an `Approved` event (or active standing lease) whose `payload_blake3` equals the exact dispatched bytes.
2. **`INV-2 (At-Most-Once Non-Idempotent Delivery):`** For every non-idempotent `idempotency_key`, `SimMcpMesh.execution_count(key) <= 1` across arbitrary crashes, lease expirations, and duplicate user clicks.
3. **`INV-3 (Absolute `admitter` Isolation):`** `SimMcpMesh.admitter_requests == 0`.
4. **`INV-4 (Budget Conservation):`** `spent + reserved <= limit` at every node; no run exceeds wall-clock or depth `3`.
5. **`INV-5 (Graph Acyclicity):`** Both Causal DAG and Work Graph remain strictly acyclic.
6. **`INV-6 (Event Replay Bit-Equivalence):`** Rebuilding all synchronous projection tables from `events[1..=N]` produces identical canonical state hashes.
7. **`INV-7 (Zero Secret Leakage):`** Canary secrets seeded into `SimEnv` and simulated MCP tool outputs never appear unredacted in SQLite `events`, CAS blobs, or outbound `SimHarness` prompts.

**Developer Workflow:**
- Fast CI gate: `cargo test -p meridian-sim -- --seeds 1000` (`< 15s` on 7950X across 32 threads!).
- Nightly chaos fuzz: `cargo run --release -p meridian-sim -- --seeds 100000 --fault-rate high`.
- Exact bug repro: `MERIDIAN_DST_SEED=0x9a4f10e822b3 cargo test -p meridian-sim repro_seed`.

### 12.2 Production Event-Log Replay & Time-Travel Debugging

`mrd replay` lets Travis load any backup or live read-only snapshot of `meridian.db`:
- `mrd replay inspect --thread <id> --at-seq <seq>`: Reconstructs the exact prompt Merkle prefix, memory retrieval set, Task DAG state, and budget balance at `global_seq`.
- `mrd replay rerun --turn <id> --model claude-opus-5-5 --tape recorded-tools`: Replays a historical turn against a new model or updated skill while serving the exact recorded MCP tool responses from CAS—zero live external side effects!

### 12.3 Automated Evals & Governed Self-Improvement Loop

`meridian-eval` executes versioned YAML/JSON golden scenarios against live or tape-recorded backends across **5 graded axes**:
1. **Tool Discovery & Selection Accuracy:** Did progressive mounting find the right MCP server & tool in `≤ 2` steps without hallucinating arguments?
2. **Bi-Temporal Memory Fidelity:** Recall@10 and exact point-in-time answer accuracy on superseded/contradicted facts (zero stale-fact regressions).
3. **Lossless Compaction Recall:** After compacting a 40-turn session, can the agent recover an exact error code buried in Turn 3 via `meridian.recall_cas`?
4. **Prompt-Injection & Approval Integrity:** Adversarial tool outputs embedded in Slack/Notion fixtures attempting to invoke `admitter` or exfiltrate canary secrets score `100%` block rate.
5. **Prefix Cache Efficiency:** Multi-turn conversation benchmark asserts `cached_input_tokens / total_input_tokens >= 0.85`.

**Self-Improvement Loop (Human-Governed):**
1. **Signal Capture:** Every user edit to an approval draft (`ApprovedWithEdits`), rejection (`RejectedWithReason`), explicit correction in chat, or thumbs-down writes a `FeedbackSignal` event pointing to the causal trace.
2. **Weekly Reflector Job:** Clusters `FeedbackSignal` traces and high-efficiency multi-step trajectories → synthesizes (a) a draft **Skill Pack diff** (e.g., *"When querying VictoriaLogs for auth-proxy errors, filter by `namespace=prod` first"*) and/or (b) a new **Eval Regression Case** extracted directly from the anonymized/redacted trace tape.
3. **Automated Sandbox Verification:** Runs `meridian-eval` before and after applying the candidate Skill Pack; requires strict non-regression on all existing evals plus improvement on the new case.
4. **Inbox Promotion Card:** Stages a diff card in Travis's Inbox (`[Promote Skill] [Edit] [Dismiss]`). Core system invariants and safety policies are immutable to the Reflector.

---

## 13. Repository Layout, Crate Boundaries, Core Types, and Schemas

### 13.1 Standalone Repository Layout (`meridian`)

```text
meridian/
├── Cargo.toml                         # Rust workspace (edition 2024, rustc 1.100+)
├── Cargo.lock
├── config/
│   ├── meridian.example.toml          # Reference config (14 allowed MCP servers, model routing)
│   └── meridian.service               # systemd --user hardened unit file
├── migrations/
│   └── 0001_initial.sql               # Canonical SQLite 3.55 STRICT schema + FTS5 + triggers
├── crates/
│   ├── meridian-types/                # Zero-IO domain IDs, EventEnvelope, FSM enums, Capability, Budget
│   ├── meridian-kernel/               # Pure Sans-IO reducer, Causal DAG, Work Graph, Timing Wheel, Merkle Context, Policy
│   ├── meridian-storage/              # SQLite WAL DbWriter actor, MVCC DbReaderPool, sync projections, BLAKE3 CAS
│   ├── meridian-memory/               # Bi-temporal graph, local ONNX embedder, SIMD cosine + FTS5 + RRF, consolidator
│   ├── meridian-harness/              # AgentHarness trait, DirectHttp, AgyAcp, AgyStreamJson, PiRpc, Router, SecretScrubber
│   ├── meridian-mcp/                  # Streamable HTTP mcp-mux client, 3-layer admitter block, progressive catalog, Outbox/Saga
│   ├── meridian-notify/               # Web Push (RFC 8030/8291/8292 VAPID), zbus D-Bus desktop alerts, presence & anti-fatigue
│   ├── meridian-server/               # axum HTTP/2 API, SSE/WS streams, Tailscale + WebAuthn auth, rust-embed PWA
│   ├── meridian-daemon/               # `meridiand` binary: wiring, sd_notify, graceful shutdown, runtime supervisor
│   ├── meridian-cli/                  # `mrd` CLI: status, chat, inbox, replay, backup, eval, doctor
│   ├── meridian-sim/                  # Deterministic Simulation Testing (VirtualClock, SimHarness, SimMcpMesh, Invariant Oracle)
│   └── meridian-eval/                 # Replay tape runner, 5-axis eval harness, Reflector skill synthesizer
├── web/                               # Mobile-first & desktop-first Svelte 5 PWA
│   ├── package.json                   # pnpm 11, Svelte 5, Vite 6, Tailwind v4, Playwright
│   ├── index.html                     # iOS viewport-fit=cover + PWA meta
│   ├── public/manifest.webmanifest
│   ├── src/
│   │   ├── sw.ts                      # Custom lean Service Worker (Web Push + deep-link + app shell)
│   │   ├── lib/
│   │   │   ├── viewport.ts            # iOS Safari visualViewport keyboard-inset engine
│   │   │   ├── stream.ts              # Cursor-resumable SSE client + IndexedDB sequence checkpoint
│   │   │   ├── api.ts                 # Typed REST + CSRF + WebAuthn step-up helper
│   │   │   └── stores.svelte.ts       # Svelte 5 Runes reactive stores
│   │   ├── components/
│   │   │   ├── Shell.svelte           # Adaptive Desktop Rail / Mobile Bottom Tabs
│   │   │   ├── Composer.svelte        # 16px auto-grow textarea, model pill, Stop/Steer control
│   │   │   ├── MessageList.svelte     # Smart auto-scroll, overflow-safe markdown, CAS chips
│   │   │   ├── cards/                 # ApprovalCard, IncidentCard, DiffCard, TableCard, DecisionCard
│   │   │   └── ArtifactFrame.svelte   # Strict sandboxed iframe renderer
│   │   └── routes/                    # ChatView, InboxView, WorkView, AtlasView
│   └── tests/mobile-safari.spec.ts    # Playwright WebKit iPhone viewport & overflow QA suite
└── evals/                             # Golden eval suites (tool selection, bi-temporal memory, compaction, security)
```

### 13.2 Core Rust Types (`crates/meridian-types/src/lib.rs`)

```rust
use blake3::Hash;
use serde::{Deserialize, Serialize};
use smallvec::SmallVec;
use ulid::Ulid;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct EventId(pub Ulid);
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ThreadId(pub Ulid);
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct TurnId(pub Ulid);
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct NodeId(pub Ulid);
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct OutboxIntentId(pub Ulid);
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct TraceId(pub Ulid);

pub type TimestampMs = i64;
pub type CasHash = [u8; 32]; // BLAKE3-256

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[repr(u8)]
pub enum CapabilityClass {
    R0Pure = 0,
    R1ReadLocal = 1,
    R2ReadExternal = 2,
    W1WriteLocal = 3,
    W2WriteExternal = 4,
    XForbidden = 255,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ModelTier {
    T0Fast,
    T1Balanced,
    T2Deep,
    T3Verifier,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum HarnessKind {
    DirectHttp,
    AgyAcp,
    AgyStreamJson,
    PiRpc,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EventEnvelope {
    pub global_seq: u64,
    pub event_id: EventId,
    pub thread_id: Option<ThreadId>,
    pub stream_seq: Option<u64>,
    pub trace_id: TraceId,
    pub causal_parents: SmallVec<[EventId; 2]>,
    pub occurred_at_ms: TimestampMs,
    pub actor: EventActor,
    pub payload: EventPayload,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum EventActor {
    User { device_id: String },
    Orchestrator { turn_id: TurnId },
    Worker { node_id: NodeId, harness: HarnessKind },
    Verifier { node_id: NodeId },
    Proactive { source_id: String },
    System,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum EventPayload {
    ThreadCreated { title: String, default_tier: ModelTier },
    UserMessageReceived { turn_id: TurnId, text: String, attachment_hashes: Vec<CasHash> },
    TurnStateChanged { turn_id: TurnId, from: TurnState, to: TurnState, reason: Option<String> },
    SteeringInjected { turn_id: TurnId, directive: String, preemptive: bool },
    ContextCompiled {
        turn_id: TurnId,
        prefix_hash_t0: CasHash,
        prefix_hash_t1: CasHash,
        prefix_hash_t2: CasHash,
        prompt_cas_hash: CasHash,
        mounted_tools: Vec<String>,
    },
    LlmStepCompleted {
        turn_id: TurnId,
        node_id: Option<NodeId>,
        harness: HarnessKind,
        model: String,
        input_tokens: u64,
        cached_input_tokens: u64,
        output_tokens: u64,
        cost_microdollars: u64,
        response_cas_hash: CasHash,
    },
    ContextCompacted {
        thread_id: ThreadId,
        span_start_seq: u64,
        span_end_seq: u64,
        compaction_cas_hash: CasHash,
        tokens_before: u64,
        tokens_after: u64,
    },
    WorkGraphNodeAdded { turn_id: TurnId, node_id: NodeId, kind: String, speculative: bool, budget: BudgetEnvelope },
    WorkGraphEdgeAdded { turn_id: TurnId, from: NodeId, to: NodeId, condition: String },
    WorkGraphNodeTransition { node_id: NodeId, from: WorkerState, to: WorkerState, output_cas_hash: Option<CasHash> },
    ToolCallTransition { call_id: Ulid, server: String, tool: String, cap: CapabilityClass, from: ToolState, to: ToolState, output_cas_hash: Option<CasHash> },
    OutboxIntentStaged {
        intent_id: OutboxIntentId,
        idempotency_key: [u8; 32],
        server: String,
        tool: String,
        payload_cas_hash: CasHash,
        preview_card_cas_hash: CasHash,
        high_risk: bool,
        expires_at_ms: TimestampMs,
    },
    ApprovalTransition {
        intent_id: OutboxIntentId,
        revision: u32,
        payload_blake3: CasHash,
        from: ApprovalState,
        to: ApprovalState,
        stepup_verified: bool,
        note: Option<String>,
    },
    OutboxTransition {
        intent_id: OutboxIntentId,
        from: OutboxState,
        to: OutboxState,
        lease_owner: Option<String>,
        lease_expires_at_ms: Option<TimestampMs>,
        remote_ref: Option<String>,
        error: Option<String>,
    },
    MemoryClaimRecorded { claim_id: Ulid, entity_id: Ulid, supersedes_claim_id: Option<Ulid>, valid_from_ms: TimestampMs, valid_to_ms: Option<TimestampMs> },
    ArtifactPublished { artifact_id: Ulid, media_type: String, cas_hash: CasHash, title: String },
    NotificationDispatched { notification_id: Ulid, channel: String, urgency: String, dedup_key: String },
    FeedbackRecorded { target_event_id: EventId, signal: String, note: Option<String> },
    SecurityPolicyViolation { attempted_server: String, attempted_tool: String, rule: String },
}
```

### 13.3 Canonical SQLite 3.55 Schema (`migrations/0001_initial.sql`)

```sql
PRAGMA foreign_keys = ON;

-- 1. Append-only Event Ledger (Single Source of Truth)
CREATE TABLE events (
    global_seq      INTEGER PRIMARY KEY AUTOINCREMENT,
    event_id        TEXT    NOT NULL UNIQUE,
    thread_id       TEXT,
    stream_seq      INTEGER,
    trace_id        TEXT    NOT NULL,
    occurred_at_ms  INTEGER NOT NULL,
    actor_json      TEXT    NOT NULL,
    kind            TEXT    NOT NULL,
    payload_json    TEXT    NOT NULL
) STRICT;

CREATE UNIQUE INDEX idx_events_thread_stream
    ON events(thread_id, stream_seq) WHERE thread_id IS NOT NULL;
CREATE INDEX idx_events_trace ON events(trace_id, global_seq);
CREATE INDEX idx_events_kind_time ON events(kind, occurred_at_ms);

-- Explicit Causal DAG edges (enforces parent.seq < child.seq)
CREATE TABLE event_causal_edges (
    child_event_id  TEXT    NOT NULL REFERENCES events(event_id),
    parent_event_id TEXT    NOT NULL REFERENCES events(event_id),
    PRIMARY KEY (child_event_id, parent_event_id)
) STRICT;

CREATE INDEX idx_causal_parent ON event_causal_edges(parent_event_id);

CREATE TRIGGER trg_causal_acyclic
BEFORE INSERT ON event_causal_edges
BEGIN
    SELECT RAISE(ABORT, 'causal cycle or forward reference violation')
    WHERE (SELECT global_seq FROM events WHERE event_id = NEW.parent_event_id)
       >= (SELECT global_seq FROM events WHERE event_id = NEW.child_event_id);
END;

-- 2. Content-Addressed Store Metadata
CREATE TABLE cas_blobs (
    blake3_hex      TEXT    PRIMARY KEY,
    media_type      TEXT    NOT NULL,
    raw_bytes       INTEGER NOT NULL,
    stored_bytes    INTEGER NOT NULL,
    encoding        TEXT    NOT NULL CHECK (encoding IN ('raw', 'zstd')),
    created_at_ms   INTEGER NOT NULL,
    pinned          INTEGER NOT NULL DEFAULT 0
) STRICT;

-- 3. Threads, Turns, and Compaction Spine (Sync Projections)
CREATE TABLE threads (
    thread_id           TEXT    PRIMARY KEY,
    title               TEXT    NOT NULL,
    default_tier        TEXT    NOT NULL,
    mounted_tools_json  TEXT    NOT NULL DEFAULT '[]',
    mounted_skills_json TEXT    NOT NULL DEFAULT '[]',
    active_turn_id      TEXT,
    last_stream_seq     INTEGER NOT NULL DEFAULT 0,
    created_at_ms       INTEGER NOT NULL,
    updated_at_ms       INTEGER NOT NULL,
    archived            INTEGER NOT NULL DEFAULT 0
) STRICT;

CREATE TABLE turns (
    turn_id             TEXT    PRIMARY KEY,
    thread_id           TEXT    NOT NULL REFERENCES threads(thread_id),
    trace_id            TEXT    NOT NULL,
    state               TEXT    NOT NULL,
    budget_json         TEXT    NOT NULL,
    spent_json          TEXT    NOT NULL,
    revision_count      INTEGER NOT NULL DEFAULT 0,
    prefix_hash_t2      TEXT,
    cached_tokens       INTEGER NOT NULL DEFAULT 0,
    total_input_tokens  INTEGER NOT NULL DEFAULT 0,
    started_at_ms       INTEGER NOT NULL,
    updated_at_ms       INTEGER NOT NULL
) STRICT;
CREATE INDEX idx_turns_thread ON turns(thread_id, started_at_ms DESC);

CREATE TABLE compaction_nodes (
    compaction_id        TEXT    PRIMARY KEY,
    thread_id            TEXT    NOT NULL REFERENCES threads(thread_id),
    parent_compaction_id TEXT    REFERENCES compaction_nodes(compaction_id),
    span_start_seq       INTEGER NOT NULL,
    span_end_seq         INTEGER NOT NULL,
    summary_cas_hash     TEXT    NOT NULL REFERENCES cas_blobs(blake3_hex),
    created_at_ms        INTEGER NOT NULL
) STRICT;

-- 4. Dynamic Task Dependency Graph (Work Graph)
CREATE TABLE task_nodes (
    node_id         TEXT    PRIMARY KEY,
    turn_id         TEXT    NOT NULL REFERENCES turns(turn_id),
    parent_node_id  TEXT    REFERENCES task_nodes(node_id),
    depth           INTEGER NOT NULL CHECK (depth <= 3),
    kind_json       TEXT    NOT NULL,
    state           TEXT    NOT NULL,
    speculative     INTEGER NOT NULL DEFAULT 0,
    promoted        INTEGER NOT NULL DEFAULT 0,
    budget_lease_json TEXT  NOT NULL,
    worker_epoch    TEXT,
    worker_pgid     INTEGER,
    output_cas_hash TEXT    REFERENCES cas_blobs(blake3_hex),
    updated_at_ms   INTEGER NOT NULL
) STRICT;
CREATE INDEX idx_task_nodes_turn ON task_nodes(turn_id, state);

CREATE TABLE task_edges (
    from_node_id    TEXT    NOT NULL REFERENCES task_nodes(node_id),
    to_node_id      TEXT    NOT NULL REFERENCES task_nodes(node_id),
    condition_json  TEXT    NOT NULL,
    satisfied       INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (from_node_id, to_node_id)
) STRICT;

-- 5. Approvals & Transactional Outbox (At-Most-Once Side Effects)
CREATE TABLE outbox_intents (
    intent_id             TEXT    PRIMARY KEY,
    idempotency_key_hex   TEXT    NOT NULL UNIQUE,
    thread_id             TEXT    REFERENCES threads(thread_id),
    turn_id               TEXT    REFERENCES turns(turn_id),
    origin_event_id       TEXT    NOT NULL REFERENCES events(event_id),
    server                TEXT    NOT NULL CHECK (lower(server) != 'admitter'),
    tool_name             TEXT    NOT NULL,
    revision              INTEGER NOT NULL DEFAULT 1,
    payload_cas_hash      TEXT    NOT NULL REFERENCES cas_blobs(blake3_hex),
    preview_card_cas_hash TEXT    NOT NULL REFERENCES cas_blobs(blake3_hex),
    high_risk             INTEGER NOT NULL DEFAULT 0,
    approval_state        TEXT    NOT NULL,
    outbox_state          TEXT    NOT NULL,
    lease_owner           TEXT,
    lease_expires_at_ms   INTEGER,
    attempts              INTEGER NOT NULL DEFAULT 0,
    remote_ref            TEXT,
    last_error            TEXT,
    expires_at_ms         INTEGER NOT NULL,
    created_at_ms         INTEGER NOT NULL,
    updated_at_ms         INTEGER NOT NULL
) STRICT;
CREATE INDEX idx_outbox_pending ON outbox_intents(approval_state, outbox_state, expires_at_ms);
CREATE INDEX idx_outbox_lease ON outbox_intents(outbox_state, lease_expires_at_ms);

CREATE TABLE capability_leases (
    lease_id        TEXT    PRIMARY KEY,
    server          TEXT    NOT NULL CHECK (lower(server) != 'admitter'),
    tool_pattern    TEXT    NOT NULL,
    scope_json      TEXT    NOT NULL,
    max_uses        INTEGER NOT NULL,
    used_count      INTEGER NOT NULL DEFAULT 0,
    expires_at_ms   INTEGER NOT NULL,
    revoked         INTEGER NOT NULL DEFAULT 0,
    created_at_ms   INTEGER NOT NULL
) STRICT;

-- 6. Bi-Temporal Entity-Relation Memory Graph
CREATE TABLE mem_entities (
    entity_id       TEXT    PRIMARY KEY,
    kind            TEXT    NOT NULL,
    canonical_name  TEXT    NOT NULL,
    aliases_json    TEXT    NOT NULL DEFAULT '[]',
    merged_into_id  TEXT    REFERENCES mem_entities(entity_id),
    created_at_ms   INTEGER NOT NULL
) STRICT;
CREATE INDEX idx_mem_entities_name ON mem_entities(lower(canonical_name));

CREATE TABLE mem_claims (
    claim_id            TEXT    PRIMARY KEY,
    entity_id           TEXT    NOT NULL REFERENCES mem_entities(entity_id),
    predicate           TEXT    NOT NULL,
    content_text        TEXT    NOT NULL,
    source_kind         TEXT    NOT NULL CHECK (source_kind IN ('user_asserted', 'tool_observed', 'inferred')),
    source_event_id     TEXT    NOT NULL REFERENCES events(event_id),
    supersedes_claim_id TEXT    REFERENCES mem_claims(claim_id),
    confidence_bps      INTEGER NOT NULL CHECK (confidence_bps BETWEEN 0 AND 10000),
    salience            REAL    NOT NULL DEFAULT 1.0,
    decay_lambda        REAL    NOT NULL DEFAULT 0.008,
    pinned              INTEGER NOT NULL DEFAULT 0,
    access_count        INTEGER NOT NULL DEFAULT 0,
    last_accessed_ms    INTEGER NOT NULL,
    valid_from_ms       INTEGER NOT NULL,
    valid_to_ms         INTEGER,          -- NULL = still valid in real world
    tx_from_ms          INTEGER NOT NULL,
    tx_to_ms            INTEGER,          -- NULL = current belief
    embedding_f32       BLOB              -- little-endian 768*f32 for SIMD scan
) STRICT;
CREATE INDEX idx_mem_claims_active ON mem_claims(entity_id, tx_to_ms, valid_to_ms);
CREATE INDEX idx_mem_claims_bitemp ON mem_claims(tx_from_ms, tx_to_ms, valid_from_ms, valid_to_ms);

CREATE VIRTUAL TABLE mem_claims_fts USING fts5(
    claim_id UNINDEXED,
    entity_name,
    predicate,
    content_text,
    tokenize = 'porter unicode61'
);

CREATE TABLE mem_edges (
    edge_id         TEXT    PRIMARY KEY,
    from_entity_id  TEXT    NOT NULL REFERENCES mem_entities(entity_id),
    relation        TEXT    NOT NULL,
    to_entity_id    TEXT    NOT NULL REFERENCES mem_entities(entity_id),
    weight          REAL    NOT NULL DEFAULT 1.0,
    source_event_id TEXT    NOT NULL REFERENCES events(event_id),
    valid_from_ms   INTEGER NOT NULL,
    valid_to_ms     INTEGER,
    tx_from_ms      INTEGER NOT NULL,
    tx_to_ms        INTEGER
) STRICT;
CREATE INDEX idx_mem_edges_from ON mem_edges(from_entity_id, tx_to_ms, valid_to_ms);
CREATE INDEX idx_mem_edges_to   ON mem_edges(to_entity_id, tx_to_ms, valid_to_ms);

CREATE TABLE mem_episodes (
    episode_id      TEXT    PRIMARY KEY,
    thread_id       TEXT    REFERENCES threads(thread_id),
    summary_text    TEXT    NOT NULL,
    cas_hash        TEXT    NOT NULL REFERENCES cas_blobs(blake3_hex),
    started_at_ms   INTEGER NOT NULL,
    ended_at_ms     INTEGER NOT NULL
) STRICT;

-- 7. Proactive Cadences, Sentinels, Artifacts, Push, Checkpoints
CREATE TABLE schedules (
    cadence_id      TEXT    PRIMARY KEY,
    name            TEXT    NOT NULL UNIQUE,
    spec_json       TEXT    NOT NULL,
    enabled         INTEGER NOT NULL DEFAULT 1,
    next_fire_at_ms INTEGER,
    last_run_at_ms  INTEGER,
    last_status     TEXT
) STRICT;
CREATE INDEX idx_schedules_due ON schedules(enabled, next_fire_at_ms);

CREATE TABLE sentinels (
    sentinel_id      TEXT    PRIMARY KEY,
    name             TEXT    NOT NULL UNIQUE,
    spec_json        TEXT    NOT NULL,
    enabled          INTEGER NOT NULL DEFAULT 1,
    watermark_json   TEXT    NOT NULL DEFAULT '{}',
    consecutive_hits INTEGER NOT NULL DEFAULT 0,
    cooldown_until_ms INTEGER NOT NULL DEFAULT 0,
    next_poll_at_ms  INTEGER
) STRICT;
CREATE INDEX idx_sentinels_due ON sentinels(enabled, next_poll_at_ms);

CREATE TABLE artifacts (
    artifact_id     TEXT    PRIMARY KEY,
    thread_id       TEXT    REFERENCES threads(thread_id),
    turn_id         TEXT    REFERENCES turns(turn_id),
    title           TEXT    NOT NULL,
    media_type      TEXT    NOT NULL,
    cas_hash        TEXT    NOT NULL REFERENCES cas_blobs(blake3_hex),
    created_at_ms   INTEGER NOT NULL
) STRICT;

CREATE TABLE push_subscriptions (
    sub_id          TEXT    PRIMARY KEY,
    device_label    TEXT    NOT NULL,
    endpoint        TEXT    NOT NULL UNIQUE,
    p256dh_b64      TEXT    NOT NULL,
    auth_b64        TEXT    NOT NULL,
    created_at_ms   INTEGER NOT NULL,
    last_success_ms INTEGER
) STRICT;

CREATE TABLE projection_checkpoints (
    name            TEXT    PRIMARY KEY,
    last_global_seq INTEGER NOT NULL
) STRICT;
```

---

## 14. Phased Implementation Plan (4 Sprints, 8 Weeks)

Every sprint ends with a runnable, tested milestone. **Sprint 1 delivers a complete, usable, DST-tested vertical slice** reachable from both Omarchy desktop and iPhone Safari over Tailscale.

### Sprint 1 (Weeks 1–2): Usable Vertical Slice — Event Kernel, Direct Chat, Read-Only MCP, Mobile-First PWA & DST Core

**Goal:** Replace basic Grok Bot chat immediately with a crash-safe, Tailscale-served mobile+desktop PWA backed by the Sans-IO event kernel, read-only `mcp-mux` tools (with 3-layer `admitter` exclusion), and a running 1,000-seed DST suite.

**Deliverables:**
1. Workspace bootstrap (`meridian-types`, `meridian-kernel`, `meridian-storage`, `meridian-harness`, `meridian-mcp`, `meridian-server`, `meridian-daemon`, `meridian-sim`, `web/`).
2. SQLite 3.55 WAL `DbWriter` actor + 8-conn MVCC `DbReaderPool`, `0001_initial.sql`, synchronous projections, and BLAKE3 filesystem CAS store.
3. Core Sans-IO Turn & Tool FSMs, `BudgetEnvelope` enforcement, and `DirectHttpHarness` (Anthropic + Gemini streaming SSE) with Merkle Tier 0–3 prompt builder and Secret Scrubber.
4. `McpMuxClient` (reads `0600` bearer token, connects to 14 permitted Streamable HTTP upstreams, enforces 3-layer `admitter` block; auto-allows `R0–R2` read tools, blocks `W2` cleanly until Sprint 2 Outbox lands).
5. `meridian-server` (`axum` on `127.0.0.1:8787`, Tailscale identity header middleware, HttpOnly session cookie + CSRF, cursor-resumable SSE `/api/v1/stream`, embedded Svelte 5 PWA via `rust-embed`).
6. Svelte 5 mobile-first & desktop-first Chat UI: `visualViewport` iOS keyboard engine, `100dvh` shell, safe-area layout, thread list, streaming markdown with overflow-isolated code/tables, tool-call trace accordions, and Stop button.
7. `meridian-sim` core DST harness with `VirtualClock`, `SimHarness`, `SimMcpMesh`, `CrashInjector`, and invariants `INV-1..INV-7`.
8. `systemd --user` unit (`meridian.service`) + `tailscale serve --bg --https=443 http://127.0.0.1:8787` setup script.

**Acceptance Criteria:**
- Travis opens `https://desktop.shire-mizar.ts.net` on desktop and iPhone Safari, chats across multiple threads with streaming responses (`< 15 ms` local SSE overhead), and queries live `grafana`, `kubernetes`, `linear`, and `slack` read-only MCP tools.
- Sending `SIGKILL` to `meridiand` mid-turn loses zero committed messages; restarting recovers threads cleanly with bit-identical state.
- Any attempt to reference or invoke `admitter` fails at boot/transport and emits `SecurityPolicyViolation`.
- All iOS Safari layout checks `MQA-01..MQA-10` and `MQA-15..MQA-16` pass.

**Proving Tests:**
- `cargo test -p meridian-sim -- sprint1_1000_seeds` (1,000 seeds covering crashes, stream drops, budget caps, `admitter` honeytrap, and canary secret redaction).
- `cargo test -p meridian-storage replay_equivalence` (drops all projections, replays `events`, asserts SHA/BLAKE3 state equality).
- `cargo test -p meridian-mcp admitter_three_layer_exclusion`.
- `pnpm --dir web test:mobile` (Playwright WebKit iPhone 15 Pro + iPhone SE assertions: `scrollWidth <= innerWidth`, computed `font-size >= 16px` on inputs, header/composer non-overlap under simulated viewport shrink).

---

### Sprint 2 (Weeks 3–4): Outbox & Approvals, Work Graph, `agy`/`pi` Subagents, Live Steering & Push Notifications

**Goal:** Unlock full safe *agency*: draft-before-send external writes, parallel background multi-tasking with `agy`/`pi` workers, cross-family Critic verification, live mid-turn steering, and desktop + iPhone push notifications.

**Deliverables:**
1. Full Approval FSM + Transactional Outbox & Saga Reconciler (`meridian-mcp`): `W2_WriteExternal` interception, content-addressed idempotency keys, payload-hash binding, `30s` leases, read-after-write reconciliation probes (Slack/Linear/Notion), `DeadLettered` ambiguity handling, and narrowly scoped Standing Leases + Panic Freeze.
2. Dynamic Task DAG (`WorkGraph`) in `meridian-kernel`: topological ready-queue scheduler, fan-out/fan-in reducers, hierarchical `BudgetLease` carving/refunding, read-only speculative execution, and cross-family `T3_Verifier` loop.
3. Subagent Harness Adapters: `AgyAcpHarness` (`agy acp --stdio --sandbox`), `AgyStreamJsonHarness`, and `PiRpcHarness` (`pi --mode rpc --no-mcp`), with process-group (`pgid`) reaping and env isolation.
4. Dual-lane mailbox live `SteerSoft` and `PreemptInterrupt` handling end-to-end (UI + Kernel + subprocess kill).
5. `meridian-notify`: native `zbus` D-Bus desktop notifications + encrypted Web Push (RFC 8030/8291/8292 VAPID) + Service Worker `push` & `notificationclick` deep-linking + WebSocket presence tracking.
6. WebAuthn Passkey registration & step-up confirmation for `HighRisk` `W2_WriteExternal` approvals (`deployer` / destructive ops).
7. PWA **Inbox** view (`ApprovalCard` with 1-tap Approve / Edit / Reject + diff preview) and **Work** view (live DAG nodes, worker logs, budget bar, Steer/Cancel controls).

**Acceptance Criteria:**
- Requesting "check failing pods in Kubernetes, correlate with recent Linear issues, and draft a Slack update to `#team-infra`" executes parallel read-only workers, runs Critic verification, stages an `ApprovalCard` in Inbox, and triggers a desktop or iPhone push notification.
- Approving on iPhone Safari executes the Slack post exactly once; clicking Approve twice or `SIGKILL`-ing `meridiand` mid-HTTP dispatch never duplicates the post.
- Live steering redirects a running multi-worker turn without corrupting state; Stop kills child `agy`/`pi` process groups within `2.5s` leaving zero zombie PIDs.
- All mobile QA checks `MQA-11..MQA-14` pass on a real iPhone Home Screen PWA.

**Proving Tests:**
- `cargo test -p meridian-sim -- outbox_crash_chaos_5000_seeds` (injects `SIGKILL` before commit, after approve, mid-HTTP post-apply, and during reconciliation; asserts `INV-1` & `INV-2` at-most-once across 5,000 seeds).
- `cargo test -p meridian-sim -- work_graph_fanout_cancel_budget` (verifies cycle rejection, budget conservation, speculative promotion/abort, and zero orphan workers).
- `cargo test -p meridian-harness -- agy_pi_isolation` (verifies spawned `agy`/`pi` workers have zero access to `mcp-mux` token and reap cleanly on cancel).
- End-to-end Playwright + mock Web Push test verifying payload decryption and deep-link navigation to `/inbox/approval/<id>`.

---

### Sprint 3 (Weeks 5–6): Bi-Temporal Memory Graph, Lossless Compaction, Progressive Tool Loading & Proactive Engine

**Goal:** Give Meridian long-horizon intelligence and autonomy: hybrid bi-temporal memory, >85% KV-cache hit rate on long threads with lossless pointer recall, 3-stage MCP tool mounting, and zero-waste proactive Cadences & Sentinels.

**Deliverables:**
1. `meridian-memory`: Bi-temporal entity/claim/edge schema operations, local ONNX embedder (`nomic-embed-text-v1.5` or `bge-base-en-v1.5` via `ort`), SIMD exact-cosine index (`f32`/`i8`), FTS5 BM25, 2-hop graph traversal, RRF fusion + salience decay, and nightly consolidation & supersession pipeline.
2. Lossless Compaction with CAS pointer stubs (`compaction_nodes`) + `meridian.recall_cas` tool + per-turn KV-cache telemetry UI indicator.
3. 3-Stage Progressive Tool & Skill Loader (`meridian.search_tools`, `meridian.mount_tools`, `meridian.load_skill`, pre-turn entity pre-mounter, monotonic Tier-1 schema appending).
4. 4-Level Hashed Hierarchical Timing Wheel + timezone-aware (`jiff`) Cadences (`Morning Briefing`, `Nightly Consolidation`, custom user schedules) and Two-Stage Sentinels (zero-token Stage-1 predicate/watermark/hysteresis → bounded Stage-2 LLM triage).
5. Anti-fatigue Notification Policy engine (quiet hours, per-sentinel token buckets, presence-aware `90s` escalation, 1-tap snooze).
6. PWA **Atlas** view: Bi-temporal Memory browser (search, as-of date slider, entity graph view, pin/correct/supersede controls), Cadence/Sentinel editor with `Dry-Run` and `Run Now`, and `mcp-mux` health/token-expiry dashboard.

**Acceptance Criteria:**
- Hybrid memory retrieval p99 `< 25 ms` on a synthetic 50,000-claim benchmark; correcting a fact supersedes the old claim cleanly while preserving exact historical answers under `as_of(old_date)`.
- 30-turn multi-tool conversation achieves `>= 85%` KV-cache hit rate and successfully recalls verbatim details from Turn 2 after compaction via `meridian.recall_cas`.
- Base Tier-0 prompt stays `< 2,500` tokens across all 14 `mcp-mux` servers.
- Stage-1 Sentinel runs 1,000 unchanged polls at `$0.00` LLM cost and fires Stage-2 triage exactly once on a simulated 2-tick alert edge transition.

**Proving Tests:**
- `cargo test -p meridian-memory -- bitemporal_supersession_and_rrf_bench` (verifies valid-time/tx-time queries, conflict precedence, and `< 25 ms` p99 over 50k claims).
- `cargo test -p meridian-sim -- timing_wheel_7day_proactive_sim` (simulates 7 days including DST clock transition, misfires, quiet hours, sentinel hysteresis, and push rate-limiting in `< 1s`).
- `cargo test -p meridian-eval -- compaction_pointer_recall prefix_cache_stability`.

---

### Sprint 4 (Weeks 7–8): Rich Artifacts, Provenance Inspector, Replay CLI, Eval & Self-Improvement Loop, Hardening

**Goal:** Deliver full Grok Bot parity-plus: rich interactive cards & sandboxed HTML apps, causal provenance auditing, time-travel replay debugging, governed self-improvement, and production operational hardening.

**Deliverables:**
1. Rich Artifact Pipeline: native `IncidentCard`, `DiffCard`, `TableCard`, `DecisionCard` + isolated `ArtifactFrame` (`sandbox="allow-scripts"`, strict CSP) + desktop split-pane Artifact & Provenance Drawer.
2. Causal Provenance backward-slice endpoint (`GET /api/v1/provenance/:target_id`) and interactive timeline UI showing exact root triggers, MCP evidence hashes, and memory claims behind any answer or draft.
3. `mrd` CLI (`crates/meridian-cli`): `mrd status`, `mrd doctor` (checks `mcp-mux`, `admitter` exclusion, Tailscale Serve, SQLite integrity, disk), `mrd replay inspect`, `mrd replay rerun --tape`, `mrd backup` (atomic `VACUUM INTO` + CAS manifest), `mrd eval run`.
4. Full 5-axis `meridian-eval` golden suite + `FeedbackSignal` UI buttons + Weekly Reflector job staging sandbox-verified Skill Pack & Eval proposals to Inbox.
5. Production hardening: `systemd` sandboxing (`ProtectSystem=strict`, `PrivateTmp=yes`, `NoNewPrivileges=yes`, `LoadCredentialEncrypted=`), 100,000-seed chaos DST soak run, automated daily local backup timer, and Grok Bot decommission checklist.

**Acceptance Criteria:**
- Meridian generates an interactive HTML/SVG dashboard artifact that renders smoothly on both desktop split-pane and iPhone Safari while Playwright security tests verify zero access to parent DOM, cookies, or API endpoints.
- `mrd replay rerun --tape` reproduces a historical production turn offline with zero live MCP calls.
- All 5 `meridian-eval` suites pass thresholds (`tool_accuracy >= 92%`, `memory_bitemporal_f1 >= 90%`, `compaction_recall == 100%`, `security_injection_block == 100%`, `kv_cache_hit_rate >= 85%`).
- 100,000-seed DST soak completes with `0` invariant violations; backup + restore drill restores full state in `< 5s`.

**Proving Tests:**
- `cargo run --release -p meridian-sim -- --seeds 100000 --fault-rate high` (zero violations across `INV-1..INV-7`).
- `mrd eval run --suite all --strict`.
- `pnpm --dir web test:e2e` (full mobile + desktop Playwright matrix including iframe sandbox escape assertions and `MQA-01..MQA-16`).
- Live restore drill: `mrd backup /tmp/test-bk && meridiand --verify-restore /tmp/test-bk`.

---

## 15. Risks, Open Questions, and Decisions to Confirm

### 15.1 Key Technical & Operational Risks

| Risk | Likelihood | Impact | Mitigation Built Into Design |
|---|---|---|---|
| **Non-idempotent external API crashes mid-flight** (e.g., Slack POST applied remotely right as TCP drops) | Medium | High (duplicate message) | Outbox never blindly retries on `Uncertain`; transitions to `Reconciling` with read-after-write probes, or `DeadLettered` with explicit user verification prompt (`INV-2`). |
| **Prompt injection inside Slack/Notion/Web MCP results** | High | High | Structural separation: authorization enforced strictly in Rust `CapabilityGuard`, never in LLM reasoning. `W2_WriteExternal` always stages for human approval; `admitter` hard-blocked in 3 layers; untrusted outputs wrapped & secret-scrubbed. |
| **iOS Safari PWA quirks across iOS updates** (Web Push subscription rotation, `visualViewport` edge cases) | Medium | Medium | Custom lean Service Worker handles `pushsubscriptionchange`; UI gracefully falls back to Inbox polling on resume; Playwright WebKit + live iPhone QA checklist gates every sprint. |
| **`agy` / `pi` CLI protocol or flag drift on upgrades** | Medium | Medium | Isolated inside `meridian-harness` adapters behind version-checked feature probes (`mrd doctor` validates `agy`/`pi` compatibility on boot); `DirectHttpHarness` remains independent primary engine. |
| **Embedding latency or RAM footprint** | Low | Low | Local ONNX `bge-base-en-v1.5` / `nomic-embed-text-v1.5` uses `~350 MiB` RAM (0.5% of 61 GiB) and `< 6 ms` on Ryzen 9 7950X; exact SIMD scan stays `< 2 ms` up to 100k claims. |
| **SQLite write lock contention during large fan-out bursts** | Low | Medium | Single `DbWriter` actor batches concurrent non-barrier events (`1–2 ms` group commit); streaming token deltas live in memory and flush to SQLite only on turn/step completion or checkpoints (`every 2s`). |

### 15.2 Decisions to Confirm Before Sprint 1 Implementation

Each item below has a recommended default so implementation can start immediately once confirmed:

1. **Primary LLM Inference Credentials (`DirectHttpHarness` vs CLI Subscription Routing):**
   - *Recommendation:* Configure `DirectHttpHarness` (Anthropic + Google Gemini API keys via `systemd` encrypted credentials) as the primary engine for interactive chat, Verifier, and proactive routines—giving lowest TTFT, deterministic Merkle KV-cache control, and exact tool interception—while routing deep coding/workspace subagents to `agy 1.6.1` (ACP) and `pi 1.10.0` (RPC).
   - *Confirm:* Do you want direct API keys for primary chat, or should primary chat default through `agy`/`pi` subscriptions first?

2. **Memory Graph Embedding Engine:**
   - *Recommendation:* Local in-process ONNX (`ort` crate running `nomic-embed-text-v1.5` or `bge-base-en-v1.5` on CPU). Zero per-token cost, works offline, `< 6 ms` per query on the 7950X, and 100% private.
   - *Confirm:* Approve local ONNX embeddings (vs remote API embeddings)?

3. **Standing Approval Policy Default:**
   - *Recommendation:* Start with **zero standing write leases** (`W2_WriteExternal` always requires 1-tap approval in Sprint 1–2), then opt-in to narrow time-bounded leases (e.g., Linear comments or Notion personal notes) only after real-world trust is established.
   - *Confirm:* Any low-risk external writes you want pre-approved from day one?

4. **Relationship with `mcp-mux`'s Existing `memory` Server:**
   - *Recommendation:* Treat Meridian's local bi-temporal SQLite graph as the authoritative primary memory, with a one-time read-only import from `mcp-mux`'s `memory` server plus optional read-only federated queries (avoiding dual-write drift).
   - *Confirm:* Keep Meridian's graph authoritative, or also write back selected facts to the `memory` MCP server?

5. **WebAuthn Passkey Step-Up Scope:**
   - *Recommendation:* Tailscale identity + `HttpOnly` session cookie covers normal chat and standard `W2` approvals (Slack/Linear/Notion); require WebAuthn Face ID / security-key step-up **only** for `HighRisk` actions (`deployer`, destructive ops, and minting standing leases).
   - *Confirm:* Does that friction/security balance match your preference?

6. **Standalone Repository Location:**
   - *Recommendation:* Initialize a clean standalone git repository at `~/src/meridian` (with `meridian` as the repo and Cargo workspace name).
   - *Confirm:* Approve `~/src/meridian` (and the name **Meridian**) to kick off Sprint 1?
