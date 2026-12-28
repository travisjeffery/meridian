<script lang="ts">
  import type {
    DecisionCardPayload,
    DecisionChoice,
    NotificationMetadata,
    NotificationRecord,
    NotificationTriageState,
  } from '../lib/types';

  interface Props {
    note: NotificationRecord;
    meta: NotificationMetadata;
    decision: DecisionCardPayload;
    targetPill: string | null;
    timestamp: { label: string; iso: string };
    stateNow: NotificationTriageState;
    activeCard: boolean;
    occCount: number;
    isBusy: boolean;
    isFocused: boolean;
    overflowOpen: boolean;
    snoozeOpen: boolean;
    cardError: string | null;
    canRetry: boolean;
    draftText: string;
    formatSnoozedUntil: (iso?: string | null) => string;
    onFocusCard: () => void;
    onToggleOverflow: () => void;
    onToggleSnooze: () => void;
    onDraftChange: (value: string) => void;
    onSelectOption: (choice: DecisionChoice) => void;
    onSubmitReply: (text: string) => void;
    onRetryDelivery: () => void;
    onOpenInChat: () => void;
    onDispatch: () => void;
    onSnooze: (preset: '1h' | 'tomorrow') => void;
    onDismiss: () => void;
    onReopen: () => void;
    onUnwatch: () => void;
    onApproveFollowup?: () => void;
    onRejectFollowup?: () => void;
    onRetryFollowup?: () => void;
    skipDispatch?: boolean;
    onToggleSkipDispatch?: () => void;
    staleOnAnswerReason?: string | null;
    onRefreshStaleCard?: () => void;
  }

  let {
    note,
    meta,
    decision,
    targetPill,
    timestamp,
    stateNow,
    activeCard,
    occCount,
    isBusy,
    isFocused,
    overflowOpen,
    snoozeOpen,
    cardError,
    canRetry,
    draftText,
    formatSnoozedUntil,
    onFocusCard,
    onToggleOverflow,
    onToggleSnooze,
    onDraftChange,
    onSelectOption,
    onSubmitReply,
    onRetryDelivery,
    onOpenInChat,
    onDispatch,
    onSnooze,
    onDismiss,
    onReopen,
    onUnwatch,
    onApproveFollowup,
    onRejectFollowup,
    onRetryFollowup,
    skipDispatch = false,
    onToggleSkipDispatch,
    staleOnAnswerReason = null,
    onRefreshStaleCard,
  }: Props = $props();

  let detailsExpanded = $state(false);

  const isFallback = $derived(decision.delivery_mode === 'chat_fallback');
  const hasOptions = $derived(decision.options.length > 0);
  const anyExternalWrite = $derived(decision.options.some((o) => o.implies_external_write));
  // Only an explicit recommendation from the task itself is labelled "Recommended".
  // A conservative pick Meridian made because the source gave none is labelled as
  // Meridian's safe default, and model-drafted picks as an AI suggestion.
  const recBadgeText = $derived(
    decision.recommendation_source === 'source_explicit'
      ? 'Recommended'
      : decision.recommendation_source === 'helium_suggested'
        ? 'AI suggestion'
        : "Meridian's safe default",
  );
  const recBadgeTitle = $derived(
    decision.recommendation_source === 'source_explicit'
      ? 'Recommended by the task'
      : decision.recommendation_source === 'helium_suggested'
        ? 'Suggested by Meridian from the alert context; the task gave no recommendation'
        : 'Meridian picked this safe default because the task gave no recommendation',
  );
  const effectiveError = $derived(
    cardError ??
      (decision.last_delivery?.status === 'failed' ? decision.last_delivery.error ?? null : null),
  );
  const expiry = $derived(note.expiry ?? null);
  const partialResolutionNotice = $derived.by(() => {
    if (!expiry) return null;
    if (expiry.partial_resolution_note?.trim()) return expiry.partial_resolution_note.trim();
    if (expiry.dropped_references && expiry.dropped_references.length > 0) {
      return `Dropped resolved: ${expiry.dropped_references.map((d) => d.reason || d.label).join('; ')}`;
    }
    return null;
  });
  const changedSources = $derived(expiry?.changed_sources ?? []);
  const effectiveStaleOnAnswer = $derived(
    staleOnAnswerReason?.trim() || expiry?.stale_on_answer_reason?.trim() || null,
  );
  // Option details, including conditions such as "once" / "only if" / "unless", stay on the option.
  const hiddenOptionDetails = $derived([] as typeof decision.options);
  const contextLine = $derived.by(() => {
    const title = decision.context_title?.trim();
    if (title) return shortenShas(title);
    if (decision.references.length === 0 && decision.summary?.trim()) {
      return shortenShas(decision.summary.trim());
    }
    return null;
  });

  const SHORT_OPTION_DETAIL_CHARS = 72;

  function shortenShas(text: string): string {
    return text.replace(/\b[0-9a-fA-F]{12,64}\b/g, (m) =>
      /[0-9]/.test(m) && /[a-fA-F]/.test(m) ? m.slice(0, 7) : m,
    );
  }

  function optionDetailIsShort(detail?: string | null): boolean {
    if (!detail) return true;
    const s = shortenShas(detail.trim());
    return s.length <= SHORT_OPTION_DETAIL_CHARS && !s.includes('\n');
  }
  const safeReferences = $derived(
    decision.references.map((ref) => ({
      ...ref,
      href: safeExternalUrl(ref.url),
    })),
  );
  const referenceSummaries = $derived(
    safeReferences.filter((r) => Boolean(r.summary?.trim())),
  );
  const hasDetailsContent = $derived(
    Boolean(decision.details?.trim()) ||
      Boolean(decision.recommendation_reason?.trim()) ||
      decision.references.some((r) => Boolean(r.head_sha)) ||
      referenceSummaries.length > 0 ||
      hiddenOptionDetails.length > 0,
  );
  const showBlockerLine = $derived(
    Boolean(meta.blocker?.trim()) &&
      !hasOptions &&
      decision.references.length === 0 &&
      meta.blocker!.trim().toLowerCase() !== decision.question.trim().toLowerCase(),
  );

  function urgencyBadgeTone(urgency: string): string {
    switch (urgency) {
      case 'p0_critical':
        return 'border-rose-500/50 bg-rose-500/15 text-rose-200';
      case 'p1_action':
        return 'border-amber-500/50 bg-amber-500/15 text-amber-200';
      case 'p2_digest':
        return 'border-sky-500/40 bg-sky-500/15 text-sky-200';
      default:
        return 'border-slate-700 bg-slate-800/80 text-slate-300';
    }
  }

  function formatUrgencyLabel(urgency: string): string {
    switch (urgency) {
      case 'p0_critical':
        return 'P0 Critical';
      case 'p1_action':
        return 'P1 Action';
      case 'p2_digest':
        return 'P2 Digest';
      case 'p3_silent':
        return 'P3 Silent';
      default:
        return urgency;
    }
  }

  function shortSha(sha: string): string {
    return sha.length > 7 ? sha.slice(0, 7) : sha;
  }

  function safeExternalUrl(url?: string | null): string | null {
    if (!url) return null;
    const trimmed = url.trim();
    if (trimmed.startsWith('https://') || trimmed.startsWith('http://')) {
      return trimmed;
    }
    return null;
  }

  function handleReplySubmit(ev: SubmitEvent) {
    ev.preventDefault();
    const trimmed = draftText.trim();
    if (!trimmed || isBusy) return;
    onSubmitReply(trimmed);
  }
</script>

<!-- svelte-ignore a11y_no_noninteractive_tabindex -->
<article
  tabindex={activeCard ? 0 : -1}
  data-testid="inbox-alert-card"
  data-notification-id={note.notification_id}
  data-triage-state={stateNow}
  data-delivery-mode={decision.delivery_mode}
  data-focused={isFocused && activeCard ? 'true' : 'false'}
  aria-label={decision.question}
  onpointerdown={onFocusCard}
  onfocusin={onFocusCard}
  class="w-full max-w-full rounded-xl border p-3.5 transition outline-none {activeCard
    ? isFocused
      ? 'border-teal-400/70 bg-selected ring-1 ring-teal-400/35'
      : note.urgency === 'p0_critical'
        ? 'border-rose-500/45 bg-danger-surface'
        : note.urgency === 'p1_action'
          ? 'border-amber-500/35 bg-raised'
          : 'border-slate-800 bg-base'
    : 'border-slate-800/80 bg-base/85'}"
>
  <div data-testid="inbox-notification-card" class="space-y-2.5">
    <!-- Top meta bar: severity, target, occurrences, fallback pill, timestamp & overflow trigger -->
    <div class="flex items-start justify-between gap-2">
      <div class="min-w-0 flex-1 flex flex-wrap items-center gap-1.5 pt-0.5">
        <span
          data-testid="alert-severity-badge"
          class="rounded-md border px-2 py-0.5 text-[10px] font-semibold uppercase tracking-wide {urgencyBadgeTone(note.urgency)}"
        >
          {formatUrgencyLabel(note.urgency)}
        </span>
        {#if targetPill}
          <span
            data-testid="alert-target-pill"
            class="max-w-full break-all rounded-md border border-slate-700/80 bg-slate-900 px-2 py-0.5 font-mono text-[10.5px] text-teal-200"
          >
            {targetPill}
          </span>
        {/if}
        {#if occCount > 1}
          <span
            data-testid="alert-occurrence-pill"
            class="rounded-md border border-indigo-400/40 bg-indigo-500/15 px-1.5 py-0.5 font-mono text-[10.5px] font-semibold text-indigo-200"
          >
            x{occCount}
          </span>
        {/if}
        {#if activeCard && isFallback}
          <span
            data-testid="decision-fallback-badge"
            class="rounded-md border border-sky-500/40 bg-sky-500/10 px-1.5 py-0.5 text-[10px] font-medium text-sky-200"
          >
            Replies in Chat
          </span>
        {/if}
        {#if stateNow !== 'open' && !(decision.followup && decision.followup.status !== 'done')}
          <span
            data-testid="alert-state-badge"
            class="rounded-md border border-slate-700 bg-slate-800/90 px-1.5 py-0.5 text-[10px] uppercase text-slate-300"
          >
            {stateNow}
          </span>
        {/if}
      </div>

      <div class="flex shrink-0 items-center gap-1">
        <time
          datetime={timestamp.iso}
          title={timestamp.iso}
          class="font-mono text-[11px] text-slate-400 pr-0.5"
        >
          {timestamp.label}
        </time>
        {#if activeCard}
          <button
            type="button"
            data-testid="alert-overflow-trigger"
            aria-label="More actions"
            aria-expanded={overflowOpen}
            aria-haspopup="menu"
            disabled={isBusy}
            class="touch-target inline-flex items-center justify-center gap-1 rounded-xl border px-2.5 text-xs font-semibold transition disabled:opacity-40 {overflowOpen
              ? 'border-teal-400/60 bg-teal-500/15 text-teal-100'
              : 'border-slate-700/80 bg-slate-900/70 text-slate-300 hover:border-slate-500 hover:text-slate-100'}"
            onclick={(ev) => {
              ev.stopPropagation();
              onFocusCard();
              onToggleOverflow();
            }}
          >
            <span aria-hidden="true">⋯</span>
            {#if isFocused}
              <kbd
                class="hidden sm:inline-flex items-center rounded border border-slate-600/80 bg-slate-800/90 px-1 font-mono text-[10px] text-slate-300"
              >
                E
              </kbd>
            {/if}
          </button>
        {/if}
      </div>
    </div>

    <!-- Overflow menu (secondary housekeeping: Open in Chat, Dispatch, Snooze, Dismiss, Unwatch) -->
    {#if activeCard && overflowOpen}
      <div
        role="menu"
        data-testid="alert-overflow-menu"
        class="rounded-xl border border-slate-700/90 bg-inset p-2 space-y-2"
      >
        <div class="flex flex-wrap items-center gap-1.5">
          <button
            type="button"
            role="menuitem"
            data-testid="alert-open-in-chat"
            disabled={isBusy}
            class="touch-target rounded-xl border border-teal-500/40 bg-teal-500/10 px-3 text-xs font-semibold text-teal-100 hover:bg-teal-500/20 disabled:opacity-40"
            onclick={() => onOpenInChat()}
          >
            Open in Chat
          </button>

          {#if note.target_kind === 'quartermaster' && note.target_id}
            <button
              type="button"
              role="menuitem"
              data-testid="alert-dispatch"
              disabled={isBusy}
              class="touch-target rounded-xl border border-amber-400/50 bg-amber-500/15 px-3 text-xs font-semibold text-amber-100 hover:bg-amber-500/25 disabled:opacity-40"
              onclick={() => onDispatch()}
            >
              Dispatch
            </button>
          {/if}

          {#if decision.delivery_mode !== 'chat_fallback'}
            <button
              type="button"
              role="menuitemcheckbox"
              aria-checked={skipDispatch}
              data-testid="alert-skip-dispatch"
              disabled={isBusy}
              class="touch-target rounded-xl border border-slate-700 bg-slate-900/80 px-3 text-xs font-medium text-slate-200 hover:border-teal-400/60 disabled:opacity-40"
              onclick={() => onToggleSkipDispatch?.()}
            >
              {skipDispatch ? 'Start a worker when I answer' : 'Save answer without starting a worker'}
            </button>
          {/if}

          <button
            type="button"
            role="menuitem"
            data-testid="alert-snooze"
            disabled={isBusy}
            aria-expanded={snoozeOpen}
            class="touch-target rounded-xl border border-slate-700 bg-slate-900/90 px-3 text-xs font-medium text-slate-200 hover:border-amber-400/60 disabled:opacity-40"
            onclick={() => onToggleSnooze()}
          >
            Snooze
          </button>

          <button
            type="button"
            role="menuitem"
            data-testid="alert-dismiss"
            disabled={isBusy}
            class="touch-target rounded-xl border border-slate-700 bg-slate-900/90 px-3 text-xs font-medium text-slate-300 hover:border-rose-400/60 hover:text-rose-200 disabled:opacity-40"
            onclick={() => onDismiss()}
          >
            Dismiss
          </button>

          {#if note.watch_active}
            <button
              type="button"
              role="menuitem"
              data-testid="alert-unwatch"
              disabled={isBusy}
              class="touch-target rounded-xl border border-rose-500/35 bg-rose-500/10 px-3 text-xs font-medium text-rose-200 hover:bg-rose-500/20 disabled:opacity-40"
              onclick={() => onUnwatch()}
            >
              Unwatch
            </button>
          {/if}
        </div>

        {#if snoozeOpen}
          <div
            data-testid="alert-snooze-options"
            class="flex flex-wrap items-center gap-1.5 rounded-lg border border-amber-500/30 bg-amber-500/5 p-2"
          >
            <span class="px-1 text-[11px] font-medium text-amber-200">Snooze:</span>
            <button
              type="button"
              data-testid="alert-snooze-1h"
              disabled={isBusy}
              class="touch-target rounded-xl border border-amber-400/50 bg-amber-500/15 px-3 text-xs font-semibold text-amber-100 hover:bg-amber-500/25 disabled:opacity-40"
              onclick={() => onSnooze('1h')}
            >
              1h
            </button>
            <button
              type="button"
              data-testid="alert-snooze-tomorrow"
              disabled={isBusy}
              class="touch-target rounded-xl border border-amber-400/50 bg-amber-500/15 px-3 text-xs font-semibold text-amber-100 hover:bg-amber-500/25 disabled:opacity-40"
              onclick={() => onSnooze('tomorrow')}
            >
              Tomorrow
            </button>
            <button
              type="button"
              class="touch-target rounded-xl border border-slate-700 px-3 text-xs text-slate-300"
              onclick={() => onToggleSnooze()}
            >
              Cancel
            </button>
          </div>
        {/if}
      </div>
    {/if}

    <!-- Question-first headline & optional task title subtitle -->
    <div class="space-y-1">
      <h3
        data-testid="decision-question"
        class="text-[14px] font-semibold leading-snug text-slate-100 break-words"
      >
        {shortenShas(decision.question)}
      </h3>
      {#if contextLine}
        <div
          data-testid="decision-context-line"
          title={contextLine}
          class="truncate text-[11.5px] leading-snug text-slate-400"
        >
          {contextLine}
        </div>
      {/if}
    </div>

    <!-- STOP / safety constraint callout -->
    {#if decision.warning}
      <div
        data-testid="decision-warning"
        class="rounded-lg border border-amber-500/40 bg-amber-500/10 px-2.5 py-1.5 text-xs font-medium leading-snug text-amber-100 break-words"
      >
        {decision.warning}
      </div>
    {/if}

    <!-- Inline context summary (only when no references already convey it) -->
    {#if decision.summary && decision.references.length === 0}
      <p
        data-testid="decision-summary"
        class="line-clamp-2 text-xs leading-relaxed text-slate-300 break-words"
      >
        {shortenShas(decision.summary)}
      </p>
    {/if}

    <!-- Compact PR links + short head SHAs; long per-PR reasons live behind Details -->
    {#if decision.references.length > 0}
      <ul data-testid="decision-references" class="flex flex-wrap items-center gap-1.5">
        {#each safeReferences as ref, idx (`${ref.label}-${idx}`)}
          <li
            class="inline-flex max-w-full flex-wrap items-center gap-1.5 rounded-lg border border-slate-800/90 bg-inset px-2 py-1 text-xs"
          >
            {#if ref.href}
              <a
                href={ref.href}
                target="_blank"
                rel="noopener noreferrer"
                class="font-mono text-[11.5px] font-semibold text-teal-300 underline decoration-teal-500/50 underline-offset-2 hover:text-teal-200 break-all"
                onclick={(ev) => ev.stopPropagation()}
              >
                {ref.label}
              </a>
            {:else}
              <span class="font-mono text-[11.5px] font-semibold text-teal-200 break-all">
                {ref.label}
              </span>
            {/if}
            {#if ref.head_sha}
              <span
                data-testid="decision-ref-sha"
                title={ref.head_sha}
                class="rounded bg-slate-900 border border-slate-700/80 px-1.5 py-0.5 font-mono text-[10.5px] text-slate-300"
              >
                @{shortSha(ref.head_sha)}
              </span>
            {/if}
            {#if ref.stale_reason}
              <span
                data-testid="decision-ref-stale"
                class="rounded-md border border-rose-400/60 bg-rose-500/15 px-1.5 py-0.5 text-[10.5px] font-semibold text-rose-100"
              >
                {ref.stale_reason}
              </span>
            {:else if ref.live_state}
              <span
                data-testid="decision-ref-live"
                class="rounded-md border border-slate-700 px-1.5 py-0.5 text-[10.5px] text-slate-300"
              >
                {ref.live_state}
              </span>
            {/if}
          </li>
        {/each}
      </ul>
    {/if}

    {#if showBlockerLine && meta.blocker}
      <div
        data-testid="alert-blocker"
        class="rounded-lg border border-amber-500/25 bg-amber-500/5 px-2.5 py-1.5 text-xs text-amber-100/95 break-words"
      >
        <span class="font-semibold text-amber-300">Blocker:</span>
        {meta.blocker}
      </div>
    {/if}

    <!-- Compact partial-resolution notice (dropped resolved references; remaining stay active) -->
    {#if partialResolutionNotice}
      <div
        data-testid="decision-partial-resolution"
        class="rounded-lg border border-teal-500/35 bg-teal-500/10 px-2.5 py-1.5 text-[11.5px] leading-snug text-teal-100 break-words"
      >
        <span class="font-semibold text-teal-300">Partial update:</span>
        {shortenShas(partialResolutionNotice)}
      </div>
    {/if}

    <!-- Compact changed-state notice (e.g. new PR head invalidated prior review) -->
    {#if changedSources.length > 0}
      <div
        data-testid="decision-changed-state"
        class="rounded-lg border border-amber-500/40 bg-amber-500/10 px-2.5 py-1.5 text-[11.5px] leading-snug text-amber-100 break-words"
      >
        <span class="font-semibold text-amber-300">Changed since review:</span>
        {changedSources.map((c) => shortenShas(c.reason)).join('; ')}
        {#if decision.deriving_options}
          <span class="ml-1 text-amber-200/80 italic">· Refreshing options…</span>
        {:else if expiry?.options_refreshed}
          <span class="ml-1 text-teal-200">· Options refreshed for new state</span>
        {/if}
      </div>
    {/if}

    <!-- Stale-on-answer explanation (blocked before dispatch on recheck) -->
    {#if effectiveStaleOnAnswer}
      <div
        role="alert"
        data-testid="decision-stale-on-answer"
        class="flex flex-wrap items-center justify-between gap-2 rounded-lg border border-rose-500/50 bg-rose-500/15 px-2.5 py-2 text-xs text-rose-100"
      >
        <span class="min-w-0 flex-1 break-words">
          <span class="font-semibold text-rose-200">Not dispatched — item is stale:</span>
          {shortenShas(effectiveStaleOnAnswer)}
        </span>
        {#if onRefreshStaleCard}
          <button
            type="button"
            data-testid="decision-stale-refresh-button"
            disabled={isBusy}
            class="touch-target shrink-0 rounded-lg border border-rose-400/60 bg-rose-500/20 px-3 text-xs font-semibold text-rose-100 hover:bg-rose-500/30 disabled:opacity-40"
            onclick={(ev) => {
              ev.stopPropagation();
              onRefreshStaleCard?.();
            }}
          >
            Refresh
          </button>
        {/if}
      </div>
    {/if}

    {#if activeCard && decision.already_answered_note}
      <div
        data-testid="decision-already-answered"
        class="rounded-lg border border-sky-500/35 bg-sky-500/10 px-2.5 py-1.5 text-[11.5px] text-sky-100 break-words"
      >
        <span class="font-semibold text-sky-300">Note already on task:</span>
        {decision.already_answered_note}
      </div>
    {/if}

    <!-- Delivered / fallback outcome summary (visible on resolved or handoff cards) -->
    {#if decision.last_delivery && decision.last_delivery.status === 'delivered'}
      <div
        data-testid="decision-outcome-banner"
        class="rounded-lg border border-teal-500/35 bg-teal-500/10 px-2.5 py-1.5 text-xs text-teal-100 break-words"
      >
        <span class="font-semibold text-teal-300">Delivered</span>
        {#if decision.last_delivery.target_ref}
          <span class="font-mono text-[11px] text-teal-200/90">
            ({decision.last_delivery.target_ref})
          </span>
        {/if}
        {#if decision.last_delivery.answer_text}
          — {decision.last_delivery.answer_text}
        {/if}
      </div>
    {:else if decision.last_delivery && decision.last_delivery.status === 'fallback'}
      <div
        data-testid="decision-outcome-banner"
        class="rounded-lg border border-sky-500/30 bg-sky-500/10 px-2.5 py-1.5 text-xs text-sky-100 break-words"
      >
        <span class="font-semibold text-sky-300">Opened in Chat</span>
        {#if decision.last_delivery.answer_text}
          — {decision.last_delivery.answer_text}
        {/if}
      </div>
    {/if}

    {#if stateNow === 'snoozed' && note.snoozed_until}
      <div
        data-testid="alert-snoozed-until"
        class="text-[11px] font-mono text-amber-300/90"
      >
        Snoozed until {formatSnoozedUntil(note.snoozed_until)}
      </div>
    {/if}

    <!-- Delivery or triage error banner with Retry action -->
    {#if effectiveError && !effectiveStaleOnAnswer}
      <div
        role="alert"
        data-testid="alert-error"
        class="flex flex-wrap items-center justify-between gap-2 rounded-lg border border-rose-500/45 bg-rose-500/10 px-2.5 py-2 text-xs text-rose-200"
      >
        <span class="min-w-0 flex-1 break-words">{effectiveError}</span>
        {#if activeCard && canRetry}
          <button
            type="button"
            data-testid="decision-retry-button"
            disabled={isBusy}
            class="touch-target shrink-0 rounded-lg border border-rose-400/60 bg-rose-500/20 px-3 text-xs font-semibold text-rose-100 hover:bg-rose-500/30 disabled:opacity-40"
            onclick={() => onRetryDelivery()}
          >
            Retry
          </button>
        {/if}
      </div>
    {/if}


    {#if decision.followup}
      <div
        data-testid="decision-followup"
        data-followup-status={decision.followup.status}
        class="rounded-xl border px-3 py-2.5 space-y-2 {decision.followup.status === 'awaiting_dispatch_approval'
          ? 'border-amber-400/80 bg-amber-400/15'
          : decision.followup.status === 'failed'
            ? 'border-rose-400/70 bg-rose-500/10'
            : 'border-sky-400/60 bg-sky-500/10'}"
      >
        <div class="text-[12.5px] font-semibold leading-snug text-slate-100 break-words">
          {decision.followup.status === 'awaiting_dispatch_approval'
            ? 'Answer saved — waiting for dispatch approval'
            : decision.followup.status === 'working'
              ? 'Answer saved — working'
              : decision.followup.status === 'worker_attached'
                ? 'Answer saved — worker already attached'
                : decision.followup.status === 'failed'
                  ? 'Answer saved — follow-up failed'
                  : decision.followup.status === 'answer_saved'
                    ? 'Answer saved — no worker started'
                    : 'Answer saved'}
        </div>
        {#if decision.followup.answer_text}
          <div class="text-[11.5px] text-slate-200 break-words">Your answer: {decision.followup.answer_text}</div>
        {/if}
        <div data-testid="decision-followup-message" class="text-[11.5px] leading-snug text-slate-100 break-words">
          {decision.followup.message}
        </div>
        {#if decision.followup.error}
          <div data-testid="decision-followup-error" class="text-[11.5px] text-rose-100 break-words">{decision.followup.error}</div>
        {/if}
        {#if decision.followup.status === 'failed'}
          <button
            type="button"
            data-testid="decision-followup-retry"
            disabled={isBusy}
            class="touch-target rounded-xl bg-amber-400 px-4 text-xs font-semibold text-slate-950 hover:bg-amber-300 disabled:opacity-40"
            onclick={(ev) => {
              ev.stopPropagation();
              onRetryFollowup?.();
            }}
          >
            Retry dispatch of {decision.followup.task_id}
          </button>
        {/if}
        {#if decision.followup.status === 'awaiting_dispatch_approval' && decision.followup.intent_id}
          <div class="flex flex-wrap gap-2">
            <button
              type="button"
              data-testid="decision-followup-approve"
              disabled={isBusy}
              class="touch-target flex-1 rounded-xl bg-amber-400 px-4 text-xs font-semibold text-slate-950 hover:bg-amber-300 disabled:opacity-40"
              onclick={(ev) => {
                ev.stopPropagation();
                onApproveFollowup?.();
              }}
            >
              Approve dispatch of {decision.followup.task_id}
            </button>
            <button
              type="button"
              data-testid="decision-followup-reject"
              disabled={isBusy}
              class="touch-target rounded-xl border border-rose-500/40 bg-rose-500/10 px-4 text-xs font-medium text-rose-100"
              onclick={(ev) => {
                ev.stopPropagation();
                onRejectFollowup?.();
              }}
            >
              Don't dispatch
            </button>
          </div>
        {/if}
      </div>
    {/if}

    <!-- Active decision choices + inline free-text reply -->

    {#if activeCard}
      {#if hasOptions}
        <div data-testid="decision-options" class="space-y-1.5 pt-0.5">
          {#each decision.options as opt (opt.id)}
            <button
              type="button"
              data-testid={`decision-option-${opt.id}`}
              data-recommended={opt.recommended ? 'true' : 'false'}
              data-external-write={opt.implies_external_write ? 'true' : 'false'}
              data-disabled={opt.disabled ? 'true' : 'false'}
              disabled={isBusy || Boolean(opt.disabled)}
              title={opt.disabled ? opt.disabled_reason ?? 'Stale option disabled' : undefined}
              class="touch-target group flex w-full items-start gap-2.5 rounded-xl border px-3 py-2.5 text-left transition disabled:opacity-45 {opt.disabled
                ? 'cursor-not-allowed border-slate-800 bg-inset/60 text-slate-400'
                : opt.recommended
                  ? 'border-teal-400/90 bg-teal-400/15 text-slate-100 ring-1 ring-teal-400/35 hover:bg-teal-400/22'
                  : 'border-slate-700/90 bg-inset text-slate-100 hover:border-teal-400/50 hover:bg-elevated'}"
              onclick={(ev) => {
                ev.stopPropagation();
                if (opt.disabled) return;
                onFocusCard();
                onSelectOption(opt);
              }}
            >
              <span
                class="mt-0.5 inline-flex h-5 w-5 shrink-0 items-center justify-center rounded-md border font-mono text-[11px] font-bold {opt.recommended && !opt.disabled
                  ? 'border-teal-300/80 bg-teal-400 text-slate-950'
                  : 'border-slate-600/80 bg-slate-800/90 text-slate-300'}"
              >
                {opt.number}
              </span>
              <span class="min-w-0 flex-1 space-y-0.5">
                <span class="flex flex-wrap items-center gap-1.5">
                  <span class="text-[12.5px] font-semibold leading-snug break-words {opt.disabled ? 'line-through' : ''}">
                    {opt.label}
                  </span>
                  {#if opt.disabled}
                    <span
                      data-testid="decision-option-stale-badge"
                      class="rounded-md border border-rose-400/50 bg-rose-500/15 px-1.5 py-0.5 text-[10px] font-semibold uppercase tracking-wide text-rose-200"
                    >
                      Stale
                    </span>
                  {:else if opt.recommended}
                    <span
                      data-testid="decision-recommended-badge"
                      data-recommendation-source={decision.recommendation_source ?? 'conservative_default'}
                      title={recBadgeTitle}
                      class="rounded-md bg-teal-400 px-1.5 py-0.5 text-[10px] font-bold uppercase tracking-wide text-slate-950"
                    >
                      {recBadgeText}
                    </span>
                    {#if isFocused}
                      <kbd
                        class="hidden sm:inline-flex items-center rounded border border-teal-300/60 bg-teal-500/20 px-1 font-mono text-[10px] text-teal-100"
                      >
                        ↵
                      </kbd>
                    {/if}
                  {/if}
                  {#if isFallback}
                    <span class="rounded border border-sky-500/40 bg-sky-500/10 px-1.5 py-0.5 text-[10px] font-medium text-sky-200">
                      → Chat
                    </span>
                  {/if}
                </span>
                {#if opt.disabled && opt.disabled_reason?.trim()}
                  <span
                    data-testid="decision-option-disabled-reason"
                    class="block text-[11px] leading-snug text-rose-200/90 break-words"
                  >
                    {shortenShas(opt.disabled_reason)}
                  </span>
                {:else if opt.detail?.trim()}
                  <span
                    data-testid="decision-option-detail"
                    class="block text-[11px] leading-snug text-slate-300/90 break-words"
                  >
                    {shortenShas(opt.detail)}
                  </span>
                {/if}
              </span>
            </button>
          {/each}
        </div>
      {:else if decision.deriving_options}
        <div
          data-testid="decision-deriving-hint"
          class="text-[11px] text-slate-400 italic"
        >
          Drafting suggested options in background…
        </div>
      {/if}

      <!-- Clear delivery effect notice (especially when an option implies an external write) -->
      <div
        data-testid="decision-delivery-effect"
        class="text-[11px] leading-snug break-words {isFallback
          ? 'text-sky-300/90'
          : anyExternalWrite
            ? 'text-amber-200/85'
            : 'text-slate-400'}"
      >
        {skipDispatch && decision.delivery_mode !== 'chat_fallback'
          ? 'Saves your answer only. No worker will be started.'
          : decision.delivery_effect}
      </div>

      <!-- Inline free-text reply (always available; primary when no options) -->
      <form
        data-testid="decision-reply-form"
        class="flex items-stretch gap-1.5 pt-0.5"
        onsubmit={handleReplySubmit}
      >
        <div class="relative min-w-0 flex-1">
          <input
            type="text"
            data-testid="decision-reply-input"
            value={draftText}
            disabled={isBusy}
            placeholder={hasOptions
              ? isFallback
                ? 'Something else… (prefills in Chat)'
                : 'Something else…'
              : isFallback
                ? 'Reply in Chat…'
                : 'Write your reply…'}
            aria-label={`Reply to ${decision.question}`}
            class="mobile-safe-input min-h-[44px] w-full rounded-xl border border-slate-700/90 bg-elevated px-3 py-2 text-slate-100 placeholder-slate-400 focus:border-teal-400 focus:outline-none disabled:opacity-50"
            onfocus={() => onFocusCard()}
            oninput={(ev) => onDraftChange((ev.currentTarget as HTMLInputElement).value)}
          />
          {#if isFocused && !draftText}
            <kbd
              aria-hidden="true"
              class="pointer-events-none hidden sm:inline-flex absolute right-2.5 top-1/2 -translate-y-1/2 items-center rounded border border-slate-700 bg-slate-800/90 px-1.5 py-0.5 font-mono text-[10px] text-slate-400"
            >
              R
            </kbd>
          {/if}
        </div>
        <button
          type="submit"
          data-testid="decision-reply-submit"
          disabled={isBusy || !draftText.trim()}
          class="touch-target shrink-0 rounded-xl px-3.5 text-xs font-semibold transition disabled:opacity-40 {isFallback
            ? 'border border-sky-400/60 bg-sky-500/20 text-sky-100 hover:bg-sky-500/30'
            : hasOptions
              ? 'border border-slate-600 bg-slate-800 text-slate-100 hover:border-teal-400/70 hover:text-teal-100'
              : 'bg-teal-400 text-slate-950 hover:bg-teal-300'}"
        >
          {isFallback ? 'Reply in Chat' : 'Send'}
        </button>
      </form>
    {:else}
      <!-- Snoozed / Resolved action bar -->
      <div class="flex flex-wrap items-center gap-1.5 pt-0.5">
        <button
          type="button"
          data-testid="alert-reopen"
          disabled={isBusy}
          class="touch-target rounded-xl border border-teal-400/60 bg-teal-500/15 px-3.5 text-xs font-semibold text-teal-100 hover:bg-teal-500/25 disabled:opacity-40"
          onclick={() => onReopen()}
        >
          Reopen
        </button>
        <button
          type="button"
          data-testid="alert-open-in-chat"
          disabled={isBusy}
          class="touch-target rounded-xl border border-slate-700 bg-slate-900/80 px-3 text-xs font-medium text-slate-200 hover:border-teal-400/60 disabled:opacity-40"
          onclick={() => onOpenInChat()}
        >
          Open in Chat
        </button>
        {#if note.watch_active}
          <button
            type="button"
            data-testid="alert-unwatch"
            disabled={isBusy}
            class="touch-target rounded-xl border border-rose-500/35 bg-rose-500/10 px-3 text-xs font-medium text-rose-200 hover:bg-rose-500/20 disabled:opacity-40"
            onclick={() => onUnwatch()}
          >
            Unwatch
          </button>
        {/if}
      </div>
    {/if}

    <!-- Expandable Details disclosure (keeps cards scannable while full evidence stays 1 tap away) -->
    {#if hasDetailsContent}
      <div class="pt-0.5">
        <button
          type="button"
          data-testid="decision-details-toggle"
          aria-expanded={detailsExpanded}
          class="touch-target inline-flex items-center gap-1.5 rounded-lg px-2 text-[11.5px] font-medium text-slate-400 hover:text-slate-200"
          onclick={(ev) => {
            ev.stopPropagation();
            detailsExpanded = !detailsExpanded;
          }}
        >
          <span>{detailsExpanded ? '▾ Hide details' : '▸ Details'}</span>
          {#if decision.option_source === 'helium_derived'}
            <span class="rounded border border-slate-700/80 bg-slate-900 px-1.5 py-0.5 text-[10px] text-slate-400">
              AI-suggested options
            </span>
          {/if}
        </button>

        {#if detailsExpanded}
          <div
            data-testid="decision-details-panel"
            class="mt-1.5 space-y-2 rounded-xl border border-slate-800 bg-inset p-3 text-xs text-slate-300"
          >
            {#if decision.recommendation_reason}
              <div class="text-[11px] text-teal-200/90 break-words">
                <span class="font-semibold text-teal-300">Default choice:</span>
                {decision.recommendation_reason}
              </div>
            {/if}
            {#if decision.references.some((r) => Boolean(r.head_sha))}
              <div class="space-y-1">
                <div class="text-[10.5px] uppercase tracking-wide text-slate-400">
                  Exact Head SHAs
                </div>
                {#each decision.references as ref, idx (`sha-${idx}`)}
                  {#if ref.head_sha}
                    <div class="font-mono text-[11px] text-slate-200 break-all">
                      {ref.label}: {ref.head_sha}
                    </div>
                  {/if}
                {/each}
              </div>
            {/if}
            {#if referenceSummaries.length > 0}
              <ul data-testid="decision-reference-summaries" class="space-y-1.5">
                {#each referenceSummaries as ref, idx (`detail-ref-${idx}`)}
                  <li class="text-[11.5px] leading-snug break-words">
                    <span class="font-mono font-semibold text-teal-200">{ref.label}</span>
                    <span class="text-slate-300"> — {shortenShas(ref.summary ?? '')}</span>
                  </li>
                {/each}
              </ul>
            {/if}
            {#if hiddenOptionDetails.length > 0}
              <ul data-testid="decision-option-details" class="space-y-1">
                {#each hiddenOptionDetails as opt (opt.id)}
                  <li class="text-[11.5px] leading-snug break-words">
                    <span class="font-semibold text-slate-200">{opt.number}. {opt.label}:</span>
                    <span class="text-slate-300"> {shortenShas(opt.detail ?? '')}</span>
                  </li>
                {/each}
              </ul>
            {/if}
            {#if decision.details}
              <pre
                class="max-h-60 max-w-full overflow-y-auto whitespace-pre-wrap break-words font-mono text-[11.5px] leading-relaxed text-slate-300"
              >{decision.details}</pre>
            {/if}
          </div>
        {/if}
      </div>
    {/if}
  </div>
</article>
