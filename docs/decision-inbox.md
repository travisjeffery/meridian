# Decision Inbox Design

> Best-in-class human-in-the-loop triage for tasks requiring attention in Meridian's Inbox, optimized for one-tap mobile decisions and keyboard-first desktop flow.

## 1. Problem & Design Goals

Previously, Meridian's Inbox rendered actionable alerts (such as Quartermaster `needs_me` escalations) as generic notices ("Quartermaster task `t-…` needs your attention") with five equal-weight housekeeping buttons (`Open in Chat`, `Dispatch`, `Snooze`, `Dismiss`, `Unwatch`). Answering a task required opening Chat, reading raw notes, and manually formulating a follow-up — even when the waiting task already posed a concrete 1–3 option decision.

The Decision Inbox turns each attention item into a **self-contained decision card** so an operator can understand the decision in one glance, pick the recommended choice or an alternative in a single tap/keystroke (or write a free-text reply inline), deliver that answer durably to the waiting source, and advance immediately to the next item.

### Interaction Principles (Grounded in Leading Tools)

| Reference Pattern | What We Adopt in Meridian |
|---|---|
| **Claude Code / Codex approval prompts** | Lead with the plain-language question, show numbered concrete options (typically 1–2, up to 3 when the source enumerates 3) with exactly one visually primary recommended/suggested default, plus an always-available inline `"Something else…"` free-text reply. |
| **Superhuman / Linear / GitHub triage** | Keyboard-first desktop navigation (`j`/`k` move between cards, `1`/`2`/`3` choose an option, `Enter` confirms the recommended option only when card-focused and no text field is focused, `r` focuses reply, `e` toggles overflow menu), optimistic removal with instant advance-to-next focus/scroll, and honest Undo toasts for reversible local triage (`Snooze`, `Dismiss`). |
| **iOS Notification Actions & Mobile HIG** | Scannable hierarchy above the fold on 375×667 and 390×844 viewports, `>= 44px` touch targets, zero horizontal overflow, long prose tucked behind an expandable **Details** toggle, and secondary housekeeping moved into an overflow menu (`⋯`) so it never competes with the decision. |

---

## 2. Decision Card Anatomy

Every active attention card follows a strict vertical hierarchy:

1. **Meta header**: urgency badge (`P1 Action`), compact target pill (`qm · t-…`, `pr · owner/repo#n`), occurrence badge (`x3` if collapsed), relative timestamp, and overflow trigger (`⋯`, desktop hint `E`).
2. **Question headline**: plain-language decision question with noisy machine prefixes (`CRITICAL:`, `STOP:`, `QUESTION:`, `Needs Attention: t-…`) stripped while preserving substance.
3. **Constraint callout** *(when present)*: short amber/rose line surfacing `STOP:` / sign-off rules (e.g., *"Approving a high-risk PR requires explicit human sign-off"*).
4. **Decision context** *(inline, no Chat hop required)*: task title (when distinct from the question), clickable PR links (`owner/repo#num`), short + full exact head SHA (`140a292`), and concise per-item reasons. Long raw notes and descriptions collapse under an expandable **Details** button.
5. **Options (`1`..`3`)**:
   - Kept in their source numeric order so keyboard keys (`1`, `2`, `3`) match the recorded option number unambiguously.
   - Exactly **one** option is visually primary:
     - **Recommended** (`recommendation_source = "source_explicit"`): source explicitly included a `Recommendation:` marker.
     - **Suggested** (`recommendation_source = "conservative_default"` or `"helium_suggested"`): source gave no recommendation; Meridian selects conservatively, preferring the non-destructive / reversible option and never suggesting approval of a high-risk PR flagged with `STOP:` or unwaived findings.
   - **Delivery-effect footnote**: whenever an option implies an external write (approve PR, post comment, merge, deploy, etc.), the card explicitly states what tapping it will do (e.g., *"Records your answer on `t-…`; does not approve/comment on GitHub or dispatch a worker without approval"*).
6. **Inline free-text reply**: always available right below the options (`"Something else…"` + Send), and rendered as the primary control when the task has no structured options or while background option derivation is in flight.
7. **Overflow menu (`⋯`)**: holds secondary housekeeping (`Open in Chat`, `Dispatch (stages approval)` for Quartermaster tasks, `Snooze: 1h / Tomorrow`, `Dismiss`, `Unwatch`).

### Undo & Optimistic Error Recovery

- **Reversible local triage (`Snooze`, `Dismiss`)**: optimistically removes the card, advances focus to the next card, and displays an **Undo** toast that calls `POST /api/v1/notifications/{id}/triage` with `{ "action": "reopen" }`.
- **Irreversible Quartermaster delivery (`note`, `decision answer`)**: never fakes undo. Submits immediately with optimistic UI feedback; on success resolves the card and advances focus to the next active card; on failure restores the card in place, preserves any typed free text, displays the scrubbed error inline, and offers a one-tap **Retry** action.

---

## 3. Delivery Mapping per Attention Source

| Source | Detection | Delivery Mechanism | Result & Audit |
|---|---|---|---|
| **Quartermaster task with open `qm.decisions` row** | `target_kind = "quartermaster"` and read-only `decision list --json --task <id>` returns an open operator decision (`decide` / `critical` / `run`) | `quartermaster-rs decision answer --json --actor TJ --via meridian-inbox -- <dec-id> <answer>` | Moves `qm.decisions` `open -> answered`; appends `NotificationAnswered` WAL event; resolves Inbox card. Does not dispatch worker or execute external writes. |
| **Quartermaster `needs_me` task (note-based question)** | `target_kind = "quartermaster"`, task in `needs_me` (or waiting/blocked) with no open `qm.decisions` row | `quartermaster-rs note --json --actor TJ -- <task-id> "NEEDS_ME ANSWERED: …"` | Appends canonical `NEEDS_ME ANSWERED:` note with option number + text (or `free text`), 8-char content hash `[xxxxxxxx]`, and `by TJ via meridian inbox`; does not implicitly change task status or dispatch; resolves Inbox card. |
| **W2 Pending Approvals / Outbox Drafts** (`quartermaster.dispatch`, MCP writes) | `OutboxIntentRecord` in `pending_review` | Existing `POST /api/v1/approvals/{id}/approve|edit|reject` | Preserves BLAKE3 canonical payload digest binding, revision locking, and WebAuthn passkey step-up (`HTTP 428`). |
| **Non-writable Watch Alerts** (`github_pr`, `systemd_unit`, `meridian_run`, watch errors, closed QM tasks, disabled bridge) | No direct answer write API on source | **Labeled Chat fallback (`chat_fallback`)** via `POST /api/v1/notifications/{id}/answer` | UI clearly labels buttons as **Reply in Chat** / **Draft in Chat** (never pretends to deliver). Creates/reuses the triage Chat thread with read-only context, records `delivery_status = "fallback"` without falsely resolving the alert, and prefills the Chat composer (`auto_send = false`). |
| **Weekly Reflector Proposals** | `ReflectorProposalRecord` | Existing `/api/v1/reflector/proposals/{id}/promote|dismiss` | Unchanged; explicit approval gate preserved. |

### `NEEDS_ME ANSWERED:` Note Convention

```text
NEEDS_ME ANSWERED: 3 Skip and close to Which action should be taken for example/backend#19546? [a1b2c3d4] by TJ via meridian inbox
NEEDS_ME ANSWERED: free text to How should we disposition backend#19551 and backend#19529? [e5f60718] by TJ via meridian inbox: Hold #19551 for doc fix; approve #19529 after prerequisite apply
```

---

## 4. Option Parsing & Async Helium Derivation

1. **Deterministic structured parsing (zero latency, synchronous)**:
   - Scans Quartermaster task notes newest-first (ignoring trailing `NEEDS_ME ANSWERED:` notes while recording if an answer note already exists).
   - Extracts `CRITICAL:` / `STOP:` constraints, PR URLs + `@ <40-hex-sha>` references + per-item `Reason:` lines, `QUESTION:`, numbered `OPTIONS:` (`1.`..`3.`), and optional `Recommendation:` markers.
   - Splits verbose parenthetical explanations into concise button labels + secondary detail lines.
   - Applies conservative recommendation scoring when the source does not specify a recommendation.
2. **Non-blocking background derivation (prose-only items)**:
   - Only runs when deterministic parsing yields zero options for an active prose-only alert, and no cached entry exists in `decision_options_cache` for that `content_hash`.
   - Uses the `[proactive]` Helium backend via `runtime.resolve_proactive_agy_model()` (`agy_model = "gemini-helium-medium"`, `agy_effort = "medium"`), `ModelTier::T0Fast`, `LlmPriority::Background`, and `CapabilityMask::READ_ONLY`.
   - Explicitly refuses to run if the live resolved proactive model/effort is Neon or `xhigh`/`max`.
   - Bounded by `[proactive].decision_options_timeout_secs` (default `12s`), spawned outside request handling (matching `maybe_spawn_auto_title`), and never blocks `GET /api/v1/notifications`.
   - Wraps source text inside untrusted-data delimiters; derived options are strictly validated (1–2 concise options, conservative recommendation) and treated as suggestions only — never auto-executed.
   - Cached by BLAKE3 `content_hash` in SQLite (`decision_options_cache`) and broadcast via SSE `notification_updated` when ready. On failure or timeout, the card continues showing the question and inline free-text reply cleanly.

---

## 5. Safety Invariants

- **Narrow typed bridge allowlist**: adds only `decision list` (read-only), `note` (human-initiated Inbox answer), and `decision answer` (human-initiated Inbox answer) to `QuartermasterBridge`. Model directives (`meridian-qm`) and `/qm` slash commands keep their existing allowlist and cannot invoke `note` or `decision answer`.
- **Strict input validation & argv-only execution**: task IDs match `^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$`, decision IDs match `^dec-[0-9a-f]{12}$`, `actor`/`via`/text lengths are strictly bounded (`<= 2000` chars for note/answer text, no NUL bytes), leading `-` is rejected across IDs, options, and write payloads, and `--` separates flags from positional arguments. Never invokes a shell; forwards only `ALLOWED_QM_ENV_VARS`; scrubs secrets from stdout/stderr.
- **Draft-Before-Send & Dispatch gates preserved**: answering a Quartermaster task records the decision on the task; it never approves/comments on GitHub directly and never calls `quartermaster-rs dispatch` implicitly. Staging a Dispatch from the overflow menu still routes through `/api/v1/quartermaster/dispatch` and creates a BLAKE3-bound `OutboxIntent` approval card.
- **3-layer `admitter` exclusion**: untouched across config, catalog, and `CapabilityGuard`.
- **Idempotency & auditability**: concurrent double-submits are guarded by an atomic SQLite `IMMEDIATE` transaction in `notification_decision_deliveries` (`delivered` returns idempotently without re-invoking the CLI; in-flight `pending` returns `409 Conflict`; `failed` and `fallback` remain retryable). Every answer attempt appends an immutable `NotificationAnswered` event to the SQLite event log for causal provenance and replay determinism.

---

## 6. Additive Migration & Lazy Backfill

- **Migration `0010_decision_inbox.sql`** adds three strictly additive operational tables without altering or mutating existing `notifications_log` or `events` rows:
  - `decision_context_cache` (parsed card payloads cached per `target_key` + `content_hash`).
  - `decision_options_cache` (background Helium-derived options cached per `content_hash`).
  - `notification_decision_deliveries` (atomic idempotency lock and latest delivery outcome per `notification_id`).
- **Replay determinism preserved**: `notifications_log` mutations from answering go exclusively through `EventPayload::NotificationAnswered`, so `mrd replay-verify` produces a bit-identical projection hash before and after rebuild.
- **Lazy, idempotent backfill**: existing live open alerts with `metadata_json = "{}"` (and `watch_id = null`) are enriched automatically on `GET /api/v1/notifications` (bounded concurrency and timeout, read-only Quartermaster lookup) and during Quartermaster watch polls, caching the parsed card in `decision_context_cache` with zero manual DB edits.

---

## 7. Generic Auto-Expiry & Validity Conditions

Inbox items can carry one or more generic **validity conditions** persisted in operational tables via migration `0013_inbox_expiry.sql` (`inbox_expiry_state`, `inbox_source_state_cache`, `inbox_model_check_log`). Evaluation runs off the HTTP request path (background loop + on-demand `POST /api/v1/notifications/expiry/refresh`).

### Condition Kinds

1. **`source_state`** *(zero tokens)*: read-only adapter lookup against a referenced source.
   - `github_pr`: read-only `gh api` (merged, closed, already approved via `/reviews`, and head SHA change).
   - `linear_issue`: read-only `mcp-mux` `"linear"` server tools only (`get_issue` / `list_issues` / `RetrieveEntities`; never writes).
   - `quartermaster_task`: read-only `QuartermasterBridge` (`closed` or no longer `needs_me`, plus decision state).
   - **Extension point**: implement `meridian_server::SourceStateAdapter` and register it on `SourceStateRegistry` to add read-only adapters such as `grafana_alert` (recovered) or `deploy`.
2. **`deadline`** *(zero tokens)*: expires at an RFC3339 timestamp (`expires_at`).
3. **`model_check`** *(fallback only)*: runs ONLY when an item has ZERO `source_state` and ZERO `deadline` conditions, using the read-only Helium backend (`[inbox_expiry]` or `[proactive]`, defaulting to `gemini-helium-medium` / `medium`), throttled per item (`model_check_min_interval_secs`, default 4h), only when related context changed, and capped globally (`model_checks_per_hour`, default 6). Uncertain, malformed, failed, or timed-out checks leave the item unchanged.

### Explicit Creation Format

`POST /api/v1/notifications` (and `mrd notifications create`, watch `options.validity_conditions`, or `NotificationMeta.validity_conditions`) accepts:

```json
{
  "title": "Review PR #25",
  "body": "Please review travisjeffery/meridian#25",
  "expires_at": "2026-12-28T15:00:00Z",
  "expires_reason": "Standup started",
  "validity_conditions": [
    {
      "kind": "source_state",
      "source": "github_pr",
      "target": "travisjeffery/meridian#25",
      "resolved_when": ["merged", "closed", "approved"],
      "expected_head_sha": "abcdef1234567"
    },
    {
      "kind": "source_state",
      "source": "linear_issue",
      "target": "ENG-123",
      "resolved_when": ["done", "canceled"]
    }
  ]
}
```

When omitted, Meridian infers default conditions from GitHub PR, Linear issue, and Quartermaster task references and backfills existing open items lazily without rewriting unrelated data. Inferred conditions describe what the decision is about: when the decision subject is one or more pull requests, a Linear key that appears only inside a PR title, description, or findings is not treated as a separate subject. A Linear issue named in the question, titles, target, metadata, or card references still gets a Linear condition. Already-persisted inferred conditions are recomputed once when the inference rule changes; explicit creator-set conditions are never overridden. Already-approved clears a PR only for review, approval, or disposition requests, not for a request to merge an approved PR.

### Outcomes, Recheck on Answer & Safety Boundaries

- **Fully resolved or expired**: moves the item into the collapsed **"Cleared automatically"** section with reason, cleared timestamp, and **Undo** (`POST /api/v1/notifications/{id}/expiry/undo`). Undo suppresses immediate re-clearing (`until_condition_change` by default, or configurable `cooldown`). Auto-clearing NEVER mutates Quartermaster tasks, Linear issues, or PRs.
- **Partially resolved**: when multiple peer references exist and only some finish, finished references are dropped and noted compactly while keeping the card active for the remaining ones. If dropping them would leave no visible references while the item stays open, the references stay visible with their resolved-state labels and the dropped-resolved note is not shown.
- **Changed (e.g. new PR head)**: stale approval options are disabled immediately and async Helium option refresh runs for the new state.
- **Recheck on answer**: `POST /api/v1/notifications/{id}/answer` performs a freshness-bounded zero-token recheck (`answer_recheck_max_age_secs`, default 15s) before recording or dispatching. Stale items return `409 Conflict` (`stale: true`) with an inline explanation on the card and zero external writes or dispatch; still-valid items keep immediate dispatch by default (`skip_dispatch` opt-out preserved).
- **Failed follow-ups**: answering resolves the notification, but a card whose follow-up failed stays in the active Inbox with **Retry dispatch**. Those cards go through the same expiry evaluation, including recomputing stale inferred conditions. If the item is no longer needed, the card moves into **Cleared automatically** with its reason and **Undo**; Undo restores the failed-follow-up card and does not immediately re-clear it. Auto-clear only changes Meridian's Inbox state and leaves the follow-up row and the Quartermaster task untouched. Cards are not auto-cleared while a follow-up worker is running, a dispatch is in flight or awaiting approval, a retry is in flight, or the answer was saved without dispatch. A failed follow-up whose item is still relevant stays visible.
- **Recheck on retry**: `POST /api/v1/notifications/{id}/followup/retry` rechecks validity first (freshness-bounded, zero model calls). If the item is resolved, expired, or its source changed, or it was auto-cleared and then undone while still resolved, the retry returns `409 Conflict` (`stale: true`, `stale_reason`) and does not dispatch.
