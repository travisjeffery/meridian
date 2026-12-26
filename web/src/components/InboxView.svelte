<script lang="ts">
  import {
    approveIntent,
    dismissReflectorProposal,
    editApprovalDraft,
    isStepUpRequiredError,
    panicFreezeLeases,
    promoteReflectorProposal,
    rejectIntent,
    resolveDeadLetter,
    runReflector,
  } from '../lib/api';
  import type {
    CapabilityLeaseRecord,
    NotificationRecord,
    OutboxIntentRecord,
    ReflectorProposalRecord,
    StepUpRequiredError,
  } from '../lib/types';
  import {
    enableWebPushNotifications,
    performWebAuthnStepUp,
    registerPasskey,
  } from '../lib/webauthn';

  interface Props {
    approvals: OutboxIntentRecord[];
    leases: CapabilityLeaseRecord[];
    notifications?: NotificationRecord[];
    reflectorProposals?: ReflectorProposalRecord[];
    highlightedIntentId: string | null;
    vapidPublicKey: string;
    webauthnEnrolled: boolean;
    onRefresh: () => Promise<void>;
    onRefreshReflector?: () => Promise<void>;
    onInspectProvenance?: (targetId: string) => void;
    onPasskeyEnrolled: () => void;
  }

  let {
    approvals,
    leases,
    notifications = [],
    reflectorProposals = [],
    highlightedIntentId,
    vapidPublicKey,
    webauthnEnrolled,
    onRefresh,
    onRefreshReflector,
    onInspectProvenance,
    onPasskeyEnrolled,
  }: Props = $props();

  let filter = $state<'pending' | 'all' | 'dead_lettered'>('pending');
  let editingId = $state<string | null>(null);
  let editJsonText = $state('');
  let editNote = $state('');
  let rejectingId = $state<string | null>(null);
  let rejectReason = $state('');
  let busyId = $state<string | null>(null);
  let feedback = $state<{ tone: 'ok' | 'err'; text: string } | null>(null);
  let stepUpModal = $state<{
    intent: OutboxIntentRecord;
    info: StepUpRequiredError;
  } | null>(null);

  const activeLeases = $derived(leases.filter((l) => !l.revoked));

  const filteredApprovals = $derived.by(() => {
    if (filter === 'pending') {
      return approvals.filter((a) => a.approval_state === 'pending_review');
    }
    if (filter === 'dead_lettered') {
      return approvals.filter((a) => a.outbox_state === 'dead_lettered');
    }
    return approvals;
  });

  function formatJsonPretty(raw: string): string {
    try {
      return JSON.stringify(JSON.parse(raw), null, 2);
    } catch {
      return raw;
    }
  }

  function shortHash(hex: string): string {
    return hex.length > 14 ? `b3:${hex.slice(0, 12)}…` : `b3:${hex}`;
  }

  function formatExpiry(ms: number): string {
    const diff = ms - Date.now();
    if (diff <= 0) return 'Expired';
    const mins = Math.round(diff / 60_000);
    if (mins < 60) return `Expires in ${mins}m`;
    const hrs = Math.round(mins / 60);
    return `Expires in ${hrs}h`;
  }

  function startEdit(item: OutboxIntentRecord) {
    editingId = item.intent_id;
    editJsonText = formatJsonPretty(item.payload_json);
    editNote = '';
    rejectingId = null;
    feedback = null;
  }

  async function submitEdit(item: OutboxIntentRecord) {
    busyId = item.intent_id;
    feedback = null;
    try {
      JSON.parse(editJsonText);
      const updated = await editApprovalDraft(
        item.intent_id,
        editJsonText,
        editNote.trim() || undefined,
      );
      editingId = null;
      feedback = {
        tone: 'ok',
        text: `Updated draft to rev ${updated.revision} (${shortHash(updated.payload_blake3)}). Stale previews cannot be approved.`,
      };
      await onRefresh();
    } catch (e) {
      feedback = {
        tone: 'err',
        text: e instanceof Error ? e.message : 'Invalid JSON payload.',
      };
    } finally {
      busyId = null;
    }
  }

  async function handleApprove(item: OutboxIntentRecord) {
    busyId = item.intent_id;
    feedback = null;
    try {
      if (item.high_risk && webauthnEnrolled) {
        const assertion = await performWebAuthnStepUp(
          item.intent_id,
          item.payload_blake3,
          item.revision,
        );
        await approveIntent(item.intent_id, item.payload_blake3, item.revision, {
          stepupAssertion: assertion,
        });
      } else {
        await approveIntent(item.intent_id, item.payload_blake3, item.revision);
      }
      feedback = {
        tone: 'ok',
        text: `Approved ${item.server}.${item.tool_name} (rev ${item.revision}) — dispatched via Outbox.`,
      };
      await onRefresh();
    } catch (e) {
      if (isStepUpRequiredError(e)) {
        stepUpModal = { intent: item, info: e.data };
      } else {
        feedback = {
          tone: 'err',
          text: e instanceof Error ? e.message : String(e),
        };
      }
    } finally {
      busyId = null;
    }
  }

  async function handleStepUpConfirm() {
    if (!stepUpModal) return;
    const { intent } = stepUpModal;
    busyId = intent.intent_id;
    feedback = null;
    try {
      const assertion = await performWebAuthnStepUp(
        intent.intent_id,
        intent.payload_blake3,
        intent.revision,
      );
      await approveIntent(intent.intent_id, intent.payload_blake3, intent.revision, {
        stepupAssertion: assertion,
      });
      stepUpModal = null;
      feedback = {
        tone: 'ok',
        text: `WebAuthn passkey verified for ${shortHash(intent.payload_blake3)} — action approved.`,
      };
      await onRefresh();
    } catch (e) {
      feedback = {
        tone: 'err',
        text: e instanceof Error ? e.message : String(e),
      };
    } finally {
      busyId = null;
    }
  }

  async function handleRegisterPasskey() {
    feedback = null;
    try {
      const cred = await registerPasskey(
        navigator.userAgent.includes('iPhone') ? 'iPhone Face ID' : 'Desktop Passkey',
      );
      onPasskeyEnrolled();
      feedback = {
        tone: 'ok',
        text: `Passkey '${cred.device_label}' enrolled for high-risk step-up approvals.`,
      };
    } catch (e) {
      feedback = {
        tone: 'err',
        text: e instanceof Error ? e.message : String(e),
      };
    }
  }

  async function handleEnablePush() {
    feedback = null;
    if (!vapidPublicKey) {
      feedback = { tone: 'err', text: 'VAPID public key unavailable from server.' };
      return;
    }
    try {
      await enableWebPushNotifications(vapidPublicKey);
      feedback = { tone: 'ok', text: 'Web Push notifications enabled for this device.' };
    } catch (e) {
      feedback = {
        tone: 'err',
        text: e instanceof Error ? e.message : String(e),
      };
    }
  }

  async function handleReject(item: OutboxIntentRecord) {
    busyId = item.intent_id;
    feedback = null;
    try {
      await rejectIntent(item.intent_id, rejectReason.trim() || undefined);
      rejectingId = null;
      rejectReason = '';
      feedback = { tone: 'ok', text: `Rejected draft ${item.server}.${item.tool_name}.` };
      await onRefresh();
    } catch (e) {
      feedback = { tone: 'err', text: e instanceof Error ? e.message : String(e) };
    } finally {
      busyId = null;
    }
  }

  async function handleResolveDeadLetter(
    item: OutboxIntentRecord,
    action: 'confirm_already_sent' | 'retry_once' | 'discard',
  ) {
    busyId = item.intent_id;
    feedback = null;
    try {
      if (action === 'confirm_already_sent') {
        await resolveDeadLetter(item.intent_id, {
          action: 'confirm_already_sent',
          remote_ref: 'verified_manually',
        });
      } else if (action === 'retry_once') {
        await resolveDeadLetter(item.intent_id, { action: 'retry_once' });
      } else {
        await resolveDeadLetter(item.intent_id, {
          action: 'discard',
          reason: 'discarded_in_inbox',
        });
      }
      feedback = { tone: 'ok', text: `Resolved ambiguous outbox item (${action}).` };
      await onRefresh();
    } catch (e) {
      feedback = { tone: 'err', text: e instanceof Error ? e.message : String(e) };
    } finally {
      busyId = null;
    }
  }

  async function handlePanicFreeze() {
    feedback = null;
    try {
      await panicFreezeLeases();
      feedback = { tone: 'ok', text: 'All standing capability leases frozen immediately.' };
      await onRefresh();
    } catch (e) {
      feedback = { tone: 'err', text: e instanceof Error ? e.message : String(e) };
    }
  }

  let reflectorBusy = $state(false);
  const pendingReflectorProposals = $derived(
    reflectorProposals.filter((p) => p.status === 'pending'),
  );

  async function handleRunReflector() {
    reflectorBusy = true;
    feedback = null;
    try {
      const res = await runReflector();
      feedback = {
        tone: 'ok',
        text: `Weekly Reflector analyzed ${res.report.feedback_analyzed} signal(s) and staged ${res.staged_proposals.length} sandbox-verified proposal(s).`,
      };
      await onRefreshReflector?.();
    } catch (e) {
      feedback = { tone: 'err', text: e instanceof Error ? e.message : String(e) };
    } finally {
      reflectorBusy = false;
    }
  }

  async function handlePromoteProposal(item: ReflectorProposalRecord) {
    busyId = item.proposal_id;
    feedback = null;
    try {
      await promoteReflectorProposal(item.proposal_id, 'Promoted from Inbox');
      feedback = {
        tone: 'ok',
        text: `Promoted skill refinement '${item.title}' after explicit review.`,
      };
      await onRefreshReflector?.();
    } catch (e) {
      feedback = { tone: 'err', text: e instanceof Error ? e.message : String(e) };
    } finally {
      busyId = null;
    }
  }

  async function handleDismissProposal(item: ReflectorProposalRecord) {
    busyId = item.proposal_id;
    feedback = null;
    try {
      await dismissReflectorProposal(item.proposal_id, 'Dismissed in Inbox');
      feedback = { tone: 'ok', text: `Dismissed reflector proposal '${item.title}'.` };
      await onRefreshReflector?.();
    } catch (e) {
      feedback = { tone: 'err', text: e instanceof Error ? e.message : String(e) };
    } finally {
      busyId = null;
    }
  }

  function stateBadgeTone(state: string): string {
    switch (state) {
      case 'pending_review':
      case 'staged':
        return 'border-amber-500/40 bg-amber-500/15 text-amber-200';
      case 'approved':
      case 'confirmed':
        return 'border-teal-500/40 bg-teal-500/15 text-teal-200';
      case 'executing':
      case 'lease_acquired':
      case 'reconciling':
        return 'border-sky-500/40 bg-sky-500/15 text-sky-200';
      case 'dead_lettered':
      case 'uncertain':
      case 'rejected':
      case 'expired':
      case 'superseded':
        return 'border-rose-500/40 bg-rose-500/15 text-rose-200';
      default:
        return 'border-slate-700 bg-slate-800/80 text-slate-300';
    }
  }
</script>

<div class="mx-auto flex w-full max-w-3xl flex-col gap-3 py-4" data-testid="inbox-view">
  <!-- Compact controls & WebAuthn / Web Push status -->
  <div class="flex flex-wrap items-center justify-between gap-2 rounded-2xl border border-slate-800/80 bg-[#10151f] p-3">
    <div class="flex flex-wrap items-center gap-1.5">
      <button
        type="button"
        data-testid="inbox-filter-pending"
        class="touch-target rounded-xl border px-3 text-xs font-medium transition {filter === 'pending'
          ? 'border-teal-400/70 bg-teal-500/15 text-teal-200'
          : 'border-slate-700/80 bg-slate-900/70 text-slate-300'}"
        onclick={() => (filter = 'pending')}
      >
        Pending ({approvals.filter((a) => a.approval_state === 'pending_review').length})
      </button>
      <button
        type="button"
        data-testid="inbox-filter-all"
        class="touch-target rounded-xl border px-3 text-xs font-medium transition {filter === 'all'
          ? 'border-teal-400/70 bg-teal-500/15 text-teal-200'
          : 'border-slate-700/80 bg-slate-900/70 text-slate-300'}"
        onclick={() => (filter = 'all')}
      >
        All ({approvals.length})
      </button>
      <button
        type="button"
        data-testid="inbox-filter-dead"
        class="touch-target rounded-xl border px-3 text-xs font-medium transition {filter === 'dead_lettered'
          ? 'border-rose-400/70 bg-rose-500/15 text-rose-200'
          : 'border-slate-700/80 bg-slate-900/70 text-slate-300'}"
        onclick={() => (filter = 'dead_lettered')}
      >
        Ambiguous ({approvals.filter((a) => a.outbox_state === 'dead_lettered').length})
      </button>
    </div>

    <div class="flex flex-wrap items-center gap-1.5">
      <button
        type="button"
        data-testid="register-passkey-button"
        class="touch-target rounded-xl border border-slate-700/80 bg-slate-900/70 px-3 text-xs font-medium text-slate-200 hover:border-teal-400/60"
        onclick={handleRegisterPasskey}
      >
        {webauthnEnrolled ? 'Passkey Ready' : '+ Passkey'}
      </button>
      <button
        type="button"
        data-testid="enable-push-button"
        class="touch-target rounded-xl border border-slate-700/80 bg-slate-900/70 px-3 text-xs font-medium text-slate-200 hover:border-teal-400/60"
        onclick={handleEnablePush}
      >
        Push Alerts
      </button>
      {#if activeLeases.length > 0}
        <button
          type="button"
          data-testid="panic-freeze-button"
          class="touch-target rounded-xl border border-rose-500/50 bg-rose-500/15 px-3 text-xs font-semibold text-rose-200"
          onclick={handlePanicFreeze}
        >
          Freeze Leases ({activeLeases.length})
        </button>
      {/if}
    </div>
  </div>

  {#if feedback}
    <div
      role="status"
      data-testid="inbox-feedback"
      class="flex items-center justify-between gap-2 rounded-xl border px-3 py-2 text-xs {feedback.tone === 'ok'
        ? 'border-teal-500/40 bg-teal-500/10 text-teal-200'
        : 'border-rose-500/40 bg-rose-500/10 text-rose-200'}"
    >
      <span class="min-w-0 flex-1 break-words">{feedback.text}</span>
      <button type="button" class="touch-target shrink-0 px-2" onclick={() => (feedback = null)}>
        ✕
      </button>
    </div>
  {/if}

  {#if filteredApprovals.length === 0}
    <div class="rounded-2xl border border-slate-800/80 bg-[#10151f]/80 p-6 text-center space-y-1.5">
      <div class="text-sm font-semibold text-slate-200">Inbox Clear</div>
      <p class="text-xs text-slate-400">
        All external writes (`W2_WriteExternal`) stage a BLAKE3 payload-bound draft here before executing.
      </p>
    </div>
  {:else}
    {#each filteredApprovals as item (item.intent_id)}
      <article
        data-testid="approval-card"
        data-intent-id={item.intent_id}
        class="w-full max-w-full rounded-2xl border p-4 space-y-3 transition {highlightedIntentId === item.intent_id
          ? 'border-teal-400/80 bg-[#121a26] ring-1 ring-teal-400/40'
          : 'border-slate-800 bg-[#10151f]'}"
      >
        <!-- Header row: server.tool, risk badge, BLAKE3 digest & revision badge -->
        <div class="flex flex-col gap-2 sm:flex-row sm:items-start sm:justify-between">
          <div class="min-w-0 sm:flex-1 space-y-1">
            <div class="flex flex-wrap items-center gap-1.5">
              <span
                data-testid="approval-tool-pill"
                class="max-w-full break-all rounded-md border border-slate-700 bg-slate-900 px-2 py-0.5 font-mono text-xs font-semibold text-teal-200"
              >
                {item.server}.{item.tool_name}
              </span>
              {#if item.high_risk}
                <span
                  data-testid="high-risk-badge"
                  class="rounded-md border border-rose-500/50 bg-rose-500/15 px-2 py-0.5 text-[11px] font-semibold text-rose-200"
                >
                  High Risk · Passkey
                </span>
              {:else}
                <span class="rounded-md border border-slate-700 bg-slate-800/80 px-2 py-0.5 text-[11px] text-slate-300">
                  Standard W2
                </span>
              {/if}
            </div>

            <div class="flex flex-wrap items-center gap-1.5 text-[11px] text-slate-400">
              <span
                data-testid="digest-revision-badge"
                title={item.payload_blake3}
                class="rounded bg-black/40 px-1.5 py-0.5 font-mono text-slate-300"
              >
                rev {item.revision} · {shortHash(item.payload_blake3)}
              </span>
              <span>· {formatExpiry(item.expires_at_ms)}</span>
              {#if item.stepup_verified}
                <span class="text-teal-300">· Passkey Verified</span>
              {/if}
            </div>
          </div>

          <div class="flex flex-wrap items-center gap-1.5 sm:shrink-0">
            <span
              data-testid="approval-status-badge"
              class="rounded-md border px-2 py-0.5 text-[11px] font-medium {stateBadgeTone(item.approval_state)}"
            >
              {item.approval_state}
            </span>
            <span
              data-testid="approval-outbox-badge"
              class="rounded-md border px-2 py-0.5 text-[11px] font-medium {stateBadgeTone(item.outbox_state)}"
            >
              outbox:{item.outbox_state}
            </span>
          </div>
        </div>

        <!-- Payload Preview or Inline JSON Editor -->
        {#if editingId === item.intent_id}
          <div class="space-y-2 rounded-xl border border-teal-500/40 bg-[#0a0e14] p-3">
            <label
              for="edit-payload-{item.intent_id}"
              class="block text-[11px] uppercase tracking-wider text-teal-300"
            >
              Edit Canonical JSON Payload (recomputes BLAKE3 &amp; bumps revision)
            </label>
            <textarea
              id="edit-payload-{item.intent_id}"
              data-testid="approval-edit-textarea"
              bind:value={editJsonText}
              rows="5"
              class="mobile-safe-input w-full rounded-xl border border-slate-700 bg-[#111620] p-2.5 font-mono text-slate-100 focus:border-teal-400 focus:outline-none"
            ></textarea>
            <input
              type="text"
              bind:value={editNote}
              placeholder="Optional edit note..."
              aria-label="Edit note"
              class="mobile-safe-input w-full rounded-xl border border-slate-700 bg-[#111620] px-3 py-2 text-slate-100 placeholder-slate-400 focus:border-teal-400 focus:outline-none"
            />
            <div class="flex flex-wrap items-center gap-2">
              <button
                type="button"
                data-testid="save-draft-edit-button"
                disabled={busyId === item.intent_id}
                class="touch-target rounded-xl bg-teal-400 px-4 text-xs font-semibold text-slate-950 hover:bg-teal-300 disabled:opacity-40"
                onclick={() => submitEdit(item)}
              >
                Save Revision
              </button>
              <button
                type="button"
                class="touch-target rounded-xl border border-slate-700 px-4 text-xs text-slate-300"
                onclick={() => (editingId = null)}
              >
                Cancel
              </button>
            </div>
          </div>
        {:else}
          <div class="rounded-xl border border-slate-800 bg-[#080b10] overflow-hidden">
            <div class="flex items-center justify-between border-b border-slate-800/80 px-3 py-1.5 text-[11px] text-slate-400">
              <span>Canonical Payload Preview</span>
              <span class="font-mono truncate max-w-[55%]">idem:{item.idempotency_key_hex.slice(0, 12)}</span>
            </div>
            <pre
              data-testid="approval-payload-preview"
              class="max-h-52 max-w-full overflow-x-auto overflow-y-auto p-3 font-mono text-[12.5px] leading-relaxed text-slate-200"
            >{formatJsonPretty(item.payload_json)}</pre>
          </div>
        {/if}

        {#if item.last_error}
          <div class="rounded-xl border border-rose-500/35 bg-rose-500/10 px-3 py-2 text-xs text-rose-200 break-words">
            {item.last_error}
          </div>
        {/if}

        {#if item.remote_ref}
          <div class="rounded-xl border border-teal-500/35 bg-teal-500/10 px-3 py-2 text-xs font-mono text-teal-200 break-all">
            Confirmed ref: {item.remote_ref}
          </div>
        {/if}

        <!-- Reject inline reason input -->
        {#if rejectingId === item.intent_id}
          <div class="flex flex-wrap items-center gap-2 rounded-xl border border-rose-500/40 bg-rose-500/5 p-2.5">
            <input
              type="text"
              bind:value={rejectReason}
              placeholder="Optional rejection reason..."
              aria-label="Rejection reason"
              class="mobile-safe-input min-w-0 flex-1 rounded-xl border border-slate-700 bg-[#111620] px-3 py-2 text-slate-100 placeholder-slate-400"
            />
            <button
              type="button"
              data-testid="confirm-reject-button"
              disabled={busyId === item.intent_id}
              class="touch-target rounded-xl bg-rose-500 px-4 text-xs font-semibold text-white"
              onclick={() => handleReject(item)}
            >
              Confirm Reject
            </button>
            <button
              type="button"
              class="touch-target rounded-xl border border-slate-700 px-3 text-xs text-slate-300"
              onclick={() => (rejectingId = null)}
            >
              Back
            </button>
          </div>
        {/if}

        <!-- Action Buttons (Apple HIG >= 44px, clearly separated) -->
        {#if item.approval_state === 'pending_review' && editingId !== item.intent_id && rejectingId !== item.intent_id}
          <div class="flex flex-wrap items-center justify-between gap-2 pt-1">
            <button
              type="button"
              data-testid="approve-button"
              disabled={busyId === item.intent_id}
              class="touch-target flex-1 rounded-xl px-4 text-xs font-semibold transition disabled:opacity-40 {item.high_risk
                ? 'bg-amber-400 text-slate-950 hover:bg-amber-300'
                : 'bg-teal-400 text-slate-950 hover:bg-teal-300'}"
              onclick={() => handleApprove(item)}
            >
              {item.high_risk ? 'Verify & Approve' : 'Approve & Send'}
            </button>
            <button
              type="button"
              data-testid="edit-draft-button"
              disabled={busyId === item.intent_id}
              class="touch-target rounded-xl border border-slate-700 bg-slate-900/80 px-4 text-xs font-medium text-slate-200 hover:border-teal-400/60"
              onclick={() => startEdit(item)}
            >
              Edit
            </button>
            <button
              type="button"
              data-testid="reject-button"
              disabled={busyId === item.intent_id}
              class="touch-target rounded-xl border border-rose-500/40 bg-rose-500/10 px-4 text-xs font-medium text-rose-200 hover:bg-rose-500/20"
              onclick={() => (rejectingId = item.intent_id)}
            >
              Reject
            </button>
            {#if onInspectProvenance}
              <button
                type="button"
                data-testid="approval-provenance-btn"
                class="touch-target rounded-xl border border-slate-700/80 bg-slate-900/70 px-3 text-xs font-medium text-teal-200 hover:border-teal-400/60"
                onclick={() => onInspectProvenance?.(item.intent_id)}
              >
                Provenance
              </button>
            {/if}
          </div>
        {:else if item.outbox_state === 'dead_lettered'}
          <div class="flex flex-wrap items-center gap-2 pt-1">
            <button
              type="button"
              data-testid="confirm-already-sent-button"
              class="touch-target flex-1 rounded-xl border border-teal-500/40 bg-teal-500/15 px-3 text-xs font-medium text-teal-200"
              onclick={() => handleResolveDeadLetter(item, 'confirm_already_sent')}
            >
              Confirm Already Sent
            </button>
            <button
              type="button"
              data-testid="retry-once-button"
              class="touch-target flex-1 rounded-xl border border-amber-500/40 bg-amber-500/15 px-3 text-xs font-medium text-amber-200"
              onclick={() => handleResolveDeadLetter(item, 'retry_once')}
            >
              Retry Once
            </button>
            <button
              type="button"
              data-testid="discard-dead-letter-button"
              class="touch-target rounded-xl border border-rose-500/40 bg-rose-500/10 px-3 text-xs font-medium text-rose-200"
              onclick={() => handleResolveDeadLetter(item, 'discard')}
            >
              Discard
            </button>
          </div>
        {/if}
      </article>
    {/each}
  {/if}

  <!-- Recent Watch & Sentinel Alerts -->
  {#if notifications.length > 0}
    <section
      data-testid="inbox-notifications-section"
      class="rounded-2xl border border-slate-800/80 bg-[#10151f] p-3.5 space-y-2.5"
    >
      <div class="flex flex-wrap items-center justify-between gap-2">
        <div class="text-xs font-semibold text-slate-100">
          Recent Alerts &amp; Watch Notices ({notifications.length})
        </div>
        <span class="text-[11px] text-slate-400">
          Deduplicated · respects quiet hours
        </span>
      </div>
      <div class="space-y-2">
        {#each notifications.slice(0, 12) as note (note.notification_id)}
          <article
            data-testid="inbox-notification-card"
            class="rounded-xl border border-slate-800 bg-[#0b0e13] p-2.5 space-y-1"
          >
            <div class="flex flex-wrap items-center justify-between gap-1.5 text-xs">
              <span class="font-semibold text-slate-100 break-words">{note.title}</span>
              <div class="flex items-center gap-1.5 font-mono text-[10px] text-slate-400">
                <span class="rounded border border-slate-700 px-1.5 py-0.5 uppercase">
                  {note.urgency}
                </span>
                <span>{new Date(note.created_at_ms).toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' })}</span>
              </div>
            </div>
            <p class="text-xs text-slate-300 break-words">{note.body}</p>
          </article>
        {/each}
      </div>
    </section>
  {/if}

  <!-- Weekly Reflector Self-Improvement Proposals (Inbox-Gated Promotion) -->
  <section
    data-testid="reflector-proposals-section"
    class="rounded-2xl border border-slate-800/80 bg-[#10151f] p-3.5 space-y-3"
  >
    <div class="flex flex-wrap items-center justify-between gap-2">
      <div class="min-w-0">
        <div class="text-xs font-semibold text-slate-100">
          Weekly Reflector · Skill &amp; Eval Proposals ({pendingReflectorProposals.length} pending)
        </div>
        <div class="text-[11px] text-slate-400">
          Sandbox-verified against 5-axis evals; never promoted without explicit approval.
        </div>
      </div>
      <button
        type="button"
        data-testid="run-reflector-btn"
        disabled={reflectorBusy}
        class="touch-target shrink-0 rounded-xl border border-teal-400/60 bg-teal-500/15 px-3 text-xs font-semibold text-teal-100 hover:bg-teal-500/25 disabled:opacity-40"
        onclick={() => void handleRunReflector()}
      >
        {reflectorBusy ? 'Analyzing...' : 'Run Reflector'}
      </button>
    </div>

    {#if reflectorProposals.length === 0}
      <p class="text-xs text-slate-400">
        No skill or eval proposals staged yet. Capture thumbs-down or correction feedback in Chat, then run the Weekly Reflector.
      </p>
    {:else}
      <div class="space-y-2.5">
        {#each reflectorProposals as prop (prop.proposal_id)}
          <article
            data-testid="reflector-proposal-card"
            class="rounded-xl border border-slate-800 bg-[#0b0e13] p-3 space-y-2"
          >
            <div class="flex flex-wrap items-start justify-between gap-2">
              <div class="min-w-0 flex-1 space-y-1">
                <div class="flex flex-wrap items-center gap-1.5">
                  <span class="rounded border border-teal-500/40 bg-teal-500/10 px-2 py-0.5 font-mono text-[10px] font-semibold text-teal-200">
                    {prop.sandbox_verified ? 'Sandbox Verified ✓' : 'Unverified'}
                  </span>
                  <span class="font-mono text-[10px] text-slate-400">
                    eval {(prop.baseline_pass_bps / 100).toFixed(1)}% → {(prop.candidate_pass_bps / 100).toFixed(1)}%
                  </span>
                  <span class="rounded border px-1.5 py-0.5 text-[10px] uppercase {stateBadgeTone(prop.status)}">
                    {prop.status}
                  </span>
                </div>
                <div class="text-xs font-semibold text-slate-100 break-words">{prop.title}</div>
                <p class="text-xs text-slate-300 break-words">{prop.summary}</p>
              </div>
              {#if onInspectProvenance}
                <button
                  type="button"
                  data-testid="reflector-provenance-btn"
                  class="touch-target shrink-0 rounded-xl border border-slate-700/80 bg-slate-900/70 px-3 text-xs font-medium text-teal-200"
                  onclick={() => onInspectProvenance?.(prop.proposal_id)}
                >
                  Provenance
                </button>
              {/if}
            </div>

            {#if prop.skill_diff_text}
              <pre class="max-h-40 max-w-full overflow-x-auto rounded-lg border border-slate-800 bg-[#080b10] p-2 font-mono text-[11px] leading-relaxed text-emerald-200">{prop.skill_diff_text}</pre>
            {/if}

            {#if prop.status === 'pending'}
              <div class="flex flex-wrap items-center gap-2 pt-0.5">
                <button
                  type="button"
                  data-testid="reflector-promote-btn"
                  disabled={busyId === prop.proposal_id}
                  class="touch-target rounded-xl bg-teal-400 px-3.5 text-xs font-semibold text-slate-950 hover:bg-teal-300 disabled:opacity-40"
                  onclick={() => void handlePromoteProposal(prop)}
                >
                  Promote Skill
                </button>
                <button
                  type="button"
                  data-testid="reflector-dismiss-btn"
                  disabled={busyId === prop.proposal_id}
                  class="touch-target rounded-xl border border-rose-500/40 bg-rose-500/10 px-3.5 text-xs font-medium text-rose-200"
                  onclick={() => void handleDismissProposal(prop)}
                >
                  Dismiss
                </button>
              </div>
            {/if}
          </article>
        {/each}
      </div>
    {/if}
  </section>
</div>

<!-- WebAuthn Passkey Step-Up Modal (HTTP 428 StepUpRequired) -->
{#if stepUpModal}
  <div
    class="fixed inset-0 z-50 flex items-end justify-center bg-black/70 p-3 backdrop-blur-xs sm:items-center"
    role="dialog"
    aria-modal="true"
    aria-label="WebAuthn Passkey Step-Up"
    data-testid="webauthn-stepup-modal"
  >
    <div class="w-full max-w-md rounded-2xl border border-amber-500/50 bg-[#10151f] p-5 space-y-4 shadow-2xl">
      <div class="space-y-1">
        <h2 class="text-sm font-semibold text-amber-200">Passkey Confirmation Required</h2>
        <p class="text-xs text-slate-300">{stepUpModal.info.message}</p>
      </div>

      <div class="rounded-xl border border-slate-800 bg-[#080b10] p-3 text-xs space-y-1">
        <div class="text-slate-400">
          Action: <span class="font-mono text-slate-100">{stepUpModal.intent.server}.{stepUpModal.intent.tool_name}</span>
        </div>
        <div class="text-slate-400 break-all">
          Digest: <span class="font-mono text-teal-300">rev {stepUpModal.info.revision} · {stepUpModal.info.payload_blake3}</span>
        </div>
      </div>

      <div class="flex flex-wrap items-center gap-2">
        {#if stepUpModal.info.has_registered_passkeys || webauthnEnrolled}
          <button
            type="button"
            data-testid="stepup-verify-button"
            disabled={busyId === stepUpModal.intent.intent_id}
            class="touch-target flex-1 rounded-xl bg-amber-400 px-4 text-xs font-semibold text-slate-950 hover:bg-amber-300"
            onclick={handleStepUpConfirm}
          >
            Confirm with Passkey
          </button>
        {:else}
          <button
            type="button"
            data-testid="stepup-enroll-button"
            class="touch-target flex-1 rounded-xl bg-teal-400 px-4 text-xs font-semibold text-slate-950 hover:bg-teal-300"
            onclick={handleRegisterPasskey}
          >
            Register Passkey First
          </button>
        {/if}
        <button
          type="button"
          data-testid="stepup-cancel-button"
          class="touch-target rounded-xl border border-slate-700 px-4 text-xs text-slate-300"
          onclick={() => (stepUpModal = null)}
        >
          Cancel
        </button>
      </div>
    </div>
  </div>
{/if}
