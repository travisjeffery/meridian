# Meridian

Meridian is a clean-slate, first-principles personal assistant and agentic operating system, built in Rust with SQLite and a Svelte 5 PWA.

It is designed from scratch around deterministic loops (a pure, I/O-free kernel inside an async I/O shell), graphs (causal provenance, task DAGs, bi-temporal memory), explicit state machines (turns, tool calls, approvals, outbox), and modern agentic harness techniques, with deterministic simulation testing as a first-class requirement.

The full architecture and sprint plan live in [docs/DESIGN.md](docs/DESIGN.md).

## Layout

- `crates/` — Rust workspace (`meridiand` daemon and `mrd` CLI)
- `web/` — Svelte 5 + TypeScript + Vite + Tailwind v4 mobile-first PWA, embedded into `meridiand`
- `deploy/` — systemd user service template
- `docs/DESIGN.md` — design document

## Status

Sprint 1 (vertical slice) is in progress on `sprint-1/vertical-slice`.
