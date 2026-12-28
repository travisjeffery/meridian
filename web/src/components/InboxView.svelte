<script lang="ts">
  import { tick } from 'svelte';
  import {
    answerNotification,
    retryDecisionFollowup,
    approveIntent,
    dismissReflectorProposal,
    dispatchQuartermaster,
    editApprovalDraft,
    isStaleAnswerError,
    isStepUpRequiredError,
    openNotificationInChat,
    panicFreezeLeases,
    promoteReflectorProposal,
    rejectIntent,
    resolveDeadLetter,
    runReflector,
    triageNotification,
    undoAutoClearedNotification,
    unwatchNotification,
  } from '../lib/api';
  import type {
    CapabilityLeaseRecord,
    DecisionCardPayload,
    DecisionChoice,
    NotificationCounts,
    NotificationMetadata,
    NotificationRecord,
    NotificationTriageState,
    OpenNotificationInChatResponse,
    OutboxIntentRecord,
    ReflectorProposalRecord,
    StepUpRequiredError,
  } from '../lib/types';
  import {
    enableWebPushNotifications,
    performWebAuthnStepUp,
    registerPasskey,
  } from '../lib/webauthn';
  import DecisionInboxCard from './DecisionInboxCard.svelte';

  interface Props {
    approvals: OutboxIntentRecord[];
    leases: CapabilityLeaseRecord[];
    notifications?: NotificationRecord[];
    autoClearedNotifications?: NotificationRecord[];
    notificationCounts?: NotificationCounts;
    alertFilter?: 'active' | 'snoozed' | 'resolved';
    reflectorProposals?: ReflectorProposalRecord[];
    highlightedIntentId: string | null;
    vapidPublicKey: string;
    webauthnEnrolled: boolean;
    onRefresh: () => Promise<void>;
    onAlertFilterChange?: (state: 'active' | 'snoozed' | 'resolved') => Promise<void>;
    onOpenAlertInChat?: (result: OpenNotificationInChatResponse) => Promise<void>;
    onRefreshReflector?: () => Promise<void>;
    onInspectProvenance?: (targetId: string) => void;
    onPasskeyEnrolled: () => void;
  }

  let {
    approvals,
    leases,
    notifications = [],
    autoClearedNotifications = [],
    notificationCounts,
    alertFilter = 'active',
    reflectorProposals = [],
    highlightedIntentId,
    vapidPublicKey,
    webauthnEnrolled,
    onRefresh,
    onAlertFilterChange,
    onOpenAlertInChat,
    onRefreshReflector,
    onInspectProvenance,
    onPasskeyEnrolled,
  }: Props = $props();

  let filter = $state<'pending' | 'all' | 'dead_lettered'>('pending');
  let approvalsToolsOpen = $state(false);
  let editingId = $state<string | null>(null);
  let editJsonText = $state('');
  let editNote = $state('');
  let rejectingId = $state<string | null>(null);
  let rejectReason = $state('');
  let busyId = $state<string | null>(null);
  let alertBusyId = $state<string | null>(null);
  let overflowMenuId = $state<string | null>(null);
  let snoozeMenuId = $state<string | null>(null);
  let focusedNotificationId = $state<string | null>(null);
  let optimisticHiddenIds = $state<Record<string, boolean>>({});
  let draftReplies = $state<Record<string, string>>({});
  let failedAttempts = $state<
    Record<string, { option_id?: string; free_text?: string; expected_content_hash?: string }>
  >({});
  let alertErrors = $state<Record<string, string>>({});
  let staleOnAnswerReasons = $state<Record<string, string>>({});
  let staleNotificationOverrides = $state<Record<string, NotificationRecord>>({});
  let autoClearedOpen = $state(false);
  let autoClearedBusyId = $state<string | null>(null);
  let feedback = $state<{
    tone: 'ok' | 'err';
    text: string;
    undo?: { notificationId: string; label: string };
  } | null>(null);
  let stepUpModal = $state<{
    intent: OutboxIntentRecord;
    info: StepUpRequiredError;
  } | null>(null);

  const activeLeases = $derived(leases.filter((l) => !l.revoked));
  const pendingApprovalCount = $derived(
    approvals.filter((a) => a.approval_state === 'pending_review').length,
  );
  const ambiguousApprovalCount = $derived(
    approvals.filter((a) => a.outbox_state === 'dead_lettered').length,
  );
  // Approvals that need a human stay prominent. Otherwise the approvals filters,
  // the empty approvals panel, Passkey and Push Alerts collapse into one secondary row.
  const approvalsNeedAttention = $derived(
    pendingApprovalCount > 0 || ambiguousApprovalCount > 0 || activeLeases.length > 0,
  );
  const approvalsToolsVisible = $derived(approvalsNeedAttention || approvalsToolsOpen);

  const optimisticHiddenCount = $derived(
    alertFilter === 'active'
      ? notifications.filter((n) => Boolean(optimisticHiddenIds[n.notification_id])).length
      : 0,
  );

  const resolvedCounts = $derived.by<NotificationCounts>(() => {
    if (notificationCounts) {
      return {
        ...notificationCounts,
        active: Math.max(0, notificationCounts.active - optimisticHiddenCount),
      };
    }
    const now = Date.now();
    const counts: NotificationCounts = { active: 0, snoozed: 0, resolved: 0, dismissed: 0 };
    for (const n of notifications) {
      if (optimisticHiddenIds[n.notification_id]) continue;
      const st = effectiveAlertState(n, now);
      if (st === 'resolved' || st === 'dismissed') {
        counts.resolved += 1;
        if (st === 'dismissed') counts.dismissed = (counts.dismissed ?? 0) + 1;
      } else if (st === 'snoozed') {
        counts.snoozed += 1;
      } else {
        counts.active += 1;
      }
    }
    return counts;
  });

  const totalAlertCount = $derived(
    resolvedCounts.active +
      resolvedCounts.snoozed +
      resolvedCounts.resolved +
      Math.max(resolvedCounts.auto_cleared ?? 0, autoClearedNotifications.length),
  );

  const alertCards = $derived(
    notifications
      .filter((note) => !(alertFilter === 'active' && optimisticHiddenIds[note.notification_id]))
      .map((rawNote) => {
        const note = staleNotificationOverrides[rawNote.notification_id] ?? rawNote;
        const meta = parseAlertMeta(note.metadata_json);
        const stateNow = effectiveAlertState(note);
        const decision = resolveCardDecision(note, meta);
        return {
          note,
          meta,
          decision,
          targetPill: formatTargetPill(note),
          ts: formatAlertTimestamp(note),
          stateNow,
          activeCard:
            (stateNow === 'open' || stateNow === 'acknowledged') && !decision.followup,
          occCount: note.occurrence_count ?? 1,
          isBusy: alertBusyId === note.notification_id,
          cardError: alertErrors[note.notification_id] ?? null,
          staleOnAnswerReason:
            staleOnAnswerReasons[note.notification_id] ??
            note.expiry?.stale_on_answer_reason ??
            null,
          canRetry:
            Boolean(failedAttempts[note.notification_id]) ||
            decision.last_delivery?.status === 'failed',
        };
      }),
  );

  const autoClearedRows = $derived(
    autoClearedNotifications.map((note) => {
      const meta = parseAlertMeta(note.metadata_json);
      const decision = resolveCardDecision(note, meta);
      const clearedAtMs = note.expiry?.cleared_at_ms ?? note.created_at_ms;
      return {
        note,
        title: decision.question || note.title,
        targetPill: formatTargetPill(note),
        reason: note.expiry?.clear_reason ?? 'Condition resolved',
        clearedTs: formatRelativeTimestamp(clearedAtMs),
        isBusy: autoClearedBusyId === note.notification_id,
      };
    }),
  );

  const activeAlertCards = $derived(alertCards.filter((c) => c.activeCard));

  $effect(() => {
    if (alertFilter !== 'active' || activeAlertCards.length === 0) {
      if (focusedNotificationId !== null) {
        focusedNotificationId = null;
      }
      return;
    }
    if (
      !focusedNotificationId ||
      !activeAlertCards.some((c) => c.note.notification_id === focusedNotificationId)
    ) {
      focusedNotificationId = activeAlertCards[0].note.notification_id;
    }
  });

  function resolveCardDecision(
    note: NotificationRecord,
    meta: NotificationMetadata,
  ): DecisionCardPayload {
    if (note.decision) {
      return note.decision;
    }
    const blocker = meta.blocker?.trim();
    const title = note.title.trim();
    const body = note.body.trim();
    const question =
      blocker && blocker.length > 0 && blocker.toLowerCase() !== title.toLowerCase()
        ? blocker
        : title || body;
    const contextTitle =
      title && title.toLowerCase() !== question.toLowerCase() ? title : null;
    const summary =
      body &&
      body.toLowerCase() !== question.toLowerCase() &&
      body.toLowerCase() !== (contextTitle ?? '').toLowerCase()
        ? body
        : null;
    const deliveryEffect = note.target_id
      ? `No direct answer channel for ${note.target_id} — reply prefills in Chat.`
      : 'No direct answer channel — reply prefills in Chat.';
    return {
      question,
      context_title: contextTitle,
      summary,
      references: [],
      options: [],
      details: [body, blocker && blocker !== body ? `Blocker: ${blocker}` : null]
        .filter(Boolean)
        .join('\n\n') || null,
      delivery_mode: 'chat_fallback',
      delivery_effect: deliveryEffect,
      delivery_target: note.target_id ?? null,
      content_hash: note.notification_id,
      deriving_options: false,
      last_delivery: meta.last_delivery ?? null,
    };
  }

  function effectiveAlertState(note: NotificationRecord, nowMs = Date.now()): NotificationTriageState {
    if (note.effective_triage_state) return note.effective_triage_state;
    const raw = note.triage_state ?? 'open';
    if (raw === 'snoozed') {
      if (note.snooze_expired) return 'open';
      const until = note.snoozed_until ? Date.parse(note.snoozed_until) : 0;
      if (!until || until <= nowMs) return 'open';
    }
    return raw;
  }

  function parseAlertMeta(raw?: string): NotificationMetadata {
    if (!raw) return {};
    try {
      const parsed = JSON.parse(raw);
      return parsed && typeof parsed === 'object' ? (parsed as NotificationMetadata) : {};
    } catch {
      return {};
    }
  }

  function formatTargetPill(note: NotificationRecord): string | null {
    if (!note.target_id) return null;
    const shortKind =
      note.target_kind === 'quartermaster'
        ? 'qm'
        : note.target_kind === 'github_pr'
          ? 'pr'
          : note.target_kind === 'linear_issue' || note.target_kind === 'linear'
            ? 'linear'
            : note.target_kind === 'systemd_unit'
              ? 'systemd'
              : note.target_kind === 'meridian_run'
                ? 'run'
                : note.target_kind ?? 'target';
    return `${shortKind} · ${note.target_id}`;
  }

  function formatRelativeTimestamp(ms: number): { label: string; iso: string } {
    const validMs = Number.isFinite(ms) ? ms : Date.now();
    const iso = new Date(validMs).toISOString();
    const diffSec = Math.max(0, Math.floor((Date.now() - validMs) / 1000));
    if (diffSec < 60) return { label: 'just now', iso };
    if (diffSec < 3600) return { label: `${Math.floor(diffSec / 60)}m ago`, iso };
    if (diffSec < 86_400) return { label: `${Math.floor(diffSec / 3600)}h ago`, iso };
    return {
      label: new Date(validMs).toLocaleDateString([], { month: 'short', day: 'numeric' }),
      iso,
    };
  }

  function formatAlertTimestamp(note: NotificationRecord): { label: string; iso: string } {
    const ms = note.last_seen_at ? Date.parse(note.last_seen_at) : note.created_at_ms;
    return formatRelativeTimestamp(Number.isFinite(ms) ? ms : note.created_at_ms);
  }

  function formatSnoozedUntil(iso?: string | null): string {
    if (!iso) return '';
    const ms = Date.parse(iso);
    if (!Number.isFinite(ms)) return iso;
    return new Date(ms).toLocaleString([], {
      month: 'short',
      day: 'numeric',
      hour: '2-digit',
      minute: '2-digit',
    });
  }

  function clearAlertError(id: string) {
    if (alertErrors[id]) {
      const next = { ...alertErrors };
      delete next[id];
      alertErrors = next;
    }
  }

  function setAlertError(id: string, msg: string) {
    alertErrors = { ...alertErrors, [id]: msg };
    feedback = { tone: 'err', text: msg };
  }

  function hideCardOptimistically(id: string) {
    optimisticHiddenIds = { ...optimisticHiddenIds, [id]: true };
  }

  function restoreOptimisticCard(id: string) {
    if (optimisticHiddenIds[id]) {
      const next = { ...optimisticHiddenIds };
      delete next[id];
      optimisticHiddenIds = next;
    }
  }

  function nextFocusTargetAfter(removedId: string): string | null {
    const list = activeAlertCards;
    const idx = list.findIndex((c) => c.note.notification_id === removedId);
    if (idx === -1) return list[0]?.note.notification_id ?? null;
    return list[idx + 1]?.note.notification_id ?? list[idx - 1]?.note.notification_id ?? null;
  }

  async function focusCardDom(notificationId: string | null) {
    focusedNotificationId = notificationId;
    if (!notificationId) return;
    await tick();
    const el = document.querySelector<HTMLElement>(
      `[data-testid="inbox-alert-card"][data-notification-id="${CSS.escape(notificationId)}"]`,
    );
    if (el) {
      el.focus({ preventScroll: true });
      el.scrollIntoView({ behavior: 'smooth', block: 'nearest' });
    }
  }

  // Focus moves that happen when an async action finishes (answer, retry, snooze,
  // dismiss, undo, unwatch) must not yank focus away from a reply the user has
  // started typing in the meantime. Otherwise Enter in the reply box lands on the
  // card and submits the recommended option instead of the typed reply.
  async function focusCardDomAfterAction(notificationId: string | null) {
    if (isEditableElement(document.activeElement)) return;
    focusedNotificationId = notificationId;
    if (!notificationId) return;
    await tick();
    if (isEditableElement(document.activeElement)) return;
    const el = document.querySelector<HTMLElement>(
      `[data-testid="inbox-alert-card"][data-notification-id="${CSS.escape(notificationId)}"]`,
    );
    if (el) {
      el.focus({ preventScroll: true });
      el.scrollIntoView({ behavior: 'smooth', block: 'nearest' });
    }
  }

  async function focusReplyInputFor(notificationId: string) {
    focusedNotificationId = notificationId;
    await tick();
    const input = document.querySelector<HTMLInputElement>(
      `[data-testid="inbox-alert-card"][data-notification-id="${CSS.escape(notificationId)}"] [data-testid="decision-reply-input"]`,
    );
    if (input) {
      input.focus();
      input.scrollIntoView({ behavior: 'smooth', block: 'nearest' });
    }
  }

  function setDraftReply(id: string, val: string) {
    draftReplies = { ...draftReplies, [id]: val };
  }

  async function handleAlertFilter(next: 'active' | 'snoozed' | 'resolved') {
    overflowMenuId = null;
    snoozeMenuId = null;
    optimisticHiddenIds = {};
    if (onAlertFilterChange) {
      await onAlertFilterChange(next);
    }
  }

  let skipDispatchIds = $state<Record<string, boolean>>({});

  async function handleRetryFollowup(note: NotificationRecord) {
    alertBusyId = note.notification_id;
    clearAlertError(note.notification_id);
    try {
      await retryDecisionFollowup(note.notification_id);
      await onRefresh();
    } catch (e) {
      const id = note.notification_id;
      if (isStaleAnswerError(e)) {
        const reason = e.data.stale_reason ?? e.message;
        staleOnAnswerReasons = { ...staleOnAnswerReasons, [id]: reason };
        if (e.data.notification) {
          staleNotificationOverrides = {
            ...staleNotificationOverrides,
            [id]: e.data.notification,
          };
        }
        feedback = { tone: 'err', text: 'Retry not dispatched — ' + reason };
        await onRefresh();
      } else {
        setAlertError(id, e instanceof Error ? e.message : String(e));
      }
    } finally {
      alertBusyId = null;
    }
  }

  async function handleSubmitDecisionAnswer(
    note: NotificationRecord,
    decision: DecisionCardPayload,
    payload: { option_id?: string; free_text?: string; optionLabel?: string },
  ) {
    const skipDispatch = Boolean(skipDispatchIds[note.notification_id]);
    const id = note.notification_id;
    const isDirectDelivery = decision.delivery_mode !== 'chat_fallback';
    const nextFocusId = isDirectDelivery ? nextFocusTargetAfter(id) : id;
    const requestPayload = {
      option_id: payload.option_id,
      free_text: payload.free_text,
      expected_content_hash: decision.content_hash,
      skip_dispatch: skipDispatch,
    };

    alertBusyId = id;
    overflowMenuId = null;
    snoozeMenuId = null;
    clearAlertError(id);
    feedback = null;

    if (isDirectDelivery && alertFilter === 'active') {
      hideCardOptimistically(id);
      void focusCardDomAfterAction(nextFocusId);
    }

    try {
      const res = await answerNotification(id, requestPayload);
      const nextFailed = { ...failedAttempts };
      delete nextFailed[id];
      failedAttempts = nextFailed;

      if (res.delivery_status === 'fallback' && res.chat_handoff) {
        restoreOptimisticCard(id);
        if (payload.free_text) {
          setDraftReply(id, '');
        }
        if (onOpenAlertInChat) {
          await onOpenAlertInChat({
            thread_id: res.chat_handoff.thread_id,
            initial_message: res.chat_handoff.initial_message,
            notification: res.notification,
            reused: res.chat_handoff.reused,
            turn_id: null,
          });
        } else {
          await onRefresh();
        }
        return;
      }

      if (payload.free_text) {
        setDraftReply(id, '');
      }

      const targetLabel =
        res.delivery?.target_ref ?? decision.delivery_target ?? note.target_id ?? note.title;
      const choiceText = payload.optionLabel ?? payload.free_text ?? 'Answer recorded';
      // Quartermaster delivery is durable and non-undoable: show clear confirmation without fake Undo.
      feedback = {
        tone: 'ok',
        text: res.already_delivered
          ? `Already recorded on ${targetLabel}.`
          : `Recorded on ${targetLabel}: ${choiceText}`,
      };
      await onRefresh();
      restoreOptimisticCard(id);
      if (nextFocusId) {
        await focusCardDomAfterAction(nextFocusId);
      }
    } catch (e) {
      // Restore card immediately on failure, keep draft intact.
      restoreOptimisticCard(id);
      if (isStaleAnswerError(e)) {
        const reason = e.data.stale_reason ?? e.message;
        staleOnAnswerReasons = { ...staleOnAnswerReasons, [id]: reason };
        if (e.data.notification) {
          staleNotificationOverrides = {
            ...staleNotificationOverrides,
            [id]: e.data.notification,
          };
        }
        const nextFailed = { ...failedAttempts };
        delete nextFailed[id];
        failedAttempts = nextFailed;
        feedback = { tone: 'err', text: `Not dispatched — ${reason}` };
      } else {
        failedAttempts = { ...failedAttempts, [id]: requestPayload };
        setAlertError(id, e instanceof Error ? e.message : String(e));
      }
      await focusCardDomAfterAction(id);
    } finally {
      alertBusyId = null;
    }
  }

  async function handleRefreshAfterStale(notificationId: string) {
    const nextReasons = { ...staleOnAnswerReasons };
    delete nextReasons[notificationId];
    staleOnAnswerReasons = nextReasons;
    const nextOverrides = { ...staleNotificationOverrides };
    delete nextOverrides[notificationId];
    staleNotificationOverrides = nextOverrides;
    feedback = null;
    await onRefresh();
  }

  async function handleUndoAutoCleared(note: NotificationRecord) {
    const id = note.notification_id;
    autoClearedBusyId = id;
    feedback = null;
    try {
      await undoAutoClearedNotification(id);
      const nextReasons = { ...staleOnAnswerReasons };
      delete nextReasons[id];
      staleOnAnswerReasons = nextReasons;
      const nextOverrides = { ...staleNotificationOverrides };
      delete nextOverrides[id];
      staleNotificationOverrides = nextOverrides;
      feedback = { tone: 'ok', text: `Restored "${note.title}" to Active.` };
      await onRefresh();
    } catch (e) {
      feedback = { tone: 'err', text: e instanceof Error ? e.message : String(e) };
    } finally {
      autoClearedBusyId = null;
    }
  }

  async function handleRetryDecisionDelivery(
    note: NotificationRecord,
    decision: DecisionCardPayload,
  ) {
    const id = note.notification_id;
    const saved = failedAttempts[id];
    if (saved) {
      const opt = saved.option_id
        ? decision.options.find((o) => o.id === saved.option_id)
        : undefined;
      await handleSubmitDecisionAnswer(note, decision, {
        option_id: saved.option_id,
        free_text: saved.free_text,
        optionLabel: opt?.label,
      });
      return;
    }
    const prev = decision.last_delivery;
    if (prev?.selected_option_id || prev?.answer_text) {
      await handleSubmitDecisionAnswer(note, decision, {
        option_id: prev.selected_option_id ?? undefined,
        free_text: prev.selected_option_id ? undefined : prev.answer_text ?? undefined,
        optionLabel: prev.selected_option_label ?? undefined,
      });
    }
  }

  async function handleOpenAlertInChat(note: NotificationRecord) {
    alertBusyId = note.notification_id;
    overflowMenuId = null;
    snoozeMenuId = null;
    clearAlertError(note.notification_id);
    feedback = null;
    try {
      const res = await openNotificationInChat(note.notification_id);
      if (onOpenAlertInChat) {
        await onOpenAlertInChat(res);
      } else {
        await onRefresh();
      }
    } catch (e) {
      setAlertError(note.notification_id, e instanceof Error ? e.message : String(e));
    } finally {
      alertBusyId = null;
    }
  }


  async function handleFollowupApproval(note: NotificationRecord, decision: DecisionCardPayload, approve: boolean) {
    const fu = decision.followup;
    if (!fu?.intent_id || !fu.payload_blake3 || fu.revision == null) return;
    alertBusyId = note.notification_id;
    feedback = null;
    try {
      if (approve) {
        await approveIntent(fu.intent_id, fu.payload_blake3, fu.revision);
        feedback = { tone: 'ok', text: 'Dispatch approved for ' + fu.task_id + '. A worker will carry out your answer.' };
      } else {
        await rejectIntent(fu.intent_id, 'Declined from Decision Inbox follow-up');
        feedback = { tone: 'ok', text: 'Dispatch declined for ' + fu.task_id + '. Your answer stays saved on the task.' };
      }
      await onRefresh();
    } catch (e) {
      setAlertError(note.notification_id, e instanceof Error ? e.message : String(e));
    } finally {
      alertBusyId = null;
    }
  }

  async function handleDispatchFromAlert(note: NotificationRecord) {

    if (note.target_kind !== 'quartermaster' || !note.target_id) return;
    alertBusyId = note.notification_id;
    overflowMenuId = null;
    snoozeMenuId = null;
    clearAlertError(note.notification_id);
    feedback = null;
    try {
      const res = await dispatchQuartermaster({ id: note.target_id });
      feedback = {
        tone: 'ok',
        text: res.staged_for_approval
          ? `Staged an approval draft for ${note.target_id}; review it under Approvals.`
          : `Dispatched Quartermaster task ${note.target_id}.`,
      };
      await onRefresh();
    } catch (e) {
      setAlertError(note.notification_id, e instanceof Error ? e.message : String(e));
    } finally {
      alertBusyId = null;
    }
  }

  async function handleSnoozeAlert(note: NotificationRecord, preset: '1h' | 'tomorrow') {
    const id = note.notification_id;
    const nextFocusId = nextFocusTargetAfter(id);
    alertBusyId = id;
    overflowMenuId = null;
    snoozeMenuId = null;
    clearAlertError(id);
    feedback = null;
    if (alertFilter === 'active') {
      hideCardOptimistically(id);
      void focusCardDomAfterAction(nextFocusId);
    }
    try {
      const res = await triageNotification(
        id,
        preset === '1h'
          ? { action: 'snooze', duration_minutes: 60 }
          : { action: 'snooze', preset: 'tomorrow' },
      );
      const untilLabel = formatSnoozedUntil(res.notification.snoozed_until);
      feedback = {
        tone: 'ok',
        text: untilLabel
          ? `Snoozed "${note.title}" until ${untilLabel}.`
          : `Snoozed "${note.title}".`,
        undo: { notificationId: id, label: 'Undo' },
      };
      await onRefresh();
      restoreOptimisticCard(id);
      if (nextFocusId) {
        await focusCardDomAfterAction(nextFocusId);
      }
    } catch (e) {
      restoreOptimisticCard(id);
      setAlertError(id, e instanceof Error ? e.message : String(e));
      await focusCardDomAfterAction(id);
    } finally {
      alertBusyId = null;
    }
  }

  async function handleTriageAlert(
    note: NotificationRecord,
    action: 'dismiss' | 'reopen' | 'acknowledge' | 'resolve',
  ) {
    const id = note.notification_id;
    const willLeaveActive =
      alertFilter === 'active' && (action === 'dismiss' || action === 'resolve');
    const nextFocusId = willLeaveActive ? nextFocusTargetAfter(id) : null;
    alertBusyId = id;
    overflowMenuId = null;
    snoozeMenuId = null;
    clearAlertError(id);
    feedback = null;
    if (willLeaveActive) {
      hideCardOptimistically(id);
      void focusCardDomAfterAction(nextFocusId);
    }
    try {
      await triageNotification(id, { action });
      const verb =
        action === 'dismiss'
          ? 'Dismissed'
          : action === 'reopen'
            ? 'Reopened'
            : action === 'resolve'
              ? 'Resolved'
              : 'Acknowledged';
      feedback = {
        tone: 'ok',
        text: `${verb} "${note.title}".`,
        undo: action === 'dismiss' ? { notificationId: id, label: 'Undo' } : undefined,
      };
      await onRefresh();
      restoreOptimisticCard(id);
      if (nextFocusId) {
        await focusCardDomAfterAction(nextFocusId);
      }
    } catch (e) {
      restoreOptimisticCard(id);
      setAlertError(id, e instanceof Error ? e.message : String(e));
      if (willLeaveActive) {
        await focusCardDomAfterAction(id);
      }
    } finally {
      alertBusyId = null;
    }
  }

  async function handleUndoLocalTriage(notificationId: string) {
    alertBusyId = notificationId;
    feedback = null;
    try {
      await triageNotification(notificationId, { action: 'reopen' });
      restoreOptimisticCard(notificationId);
      feedback = { tone: 'ok', text: 'Restored alert to Active.' };
      await onRefresh();
      if (alertFilter === 'active') {
        await focusCardDomAfterAction(notificationId);
      }
    } catch (e) {
      feedback = { tone: 'err', text: e instanceof Error ? e.message : String(e) };
    } finally {
      alertBusyId = null;
    }
  }

  async function handleUnwatchAlert(note: NotificationRecord) {
    const id = note.notification_id;
    const nextFocusId = alertFilter === 'active' ? nextFocusTargetAfter(id) : null;
    alertBusyId = id;
    overflowMenuId = null;
    snoozeMenuId = null;
    clearAlertError(id);
    feedback = null;
    try {
      await unwatchNotification(id);
      feedback = {
        tone: 'ok',
        text: `Stopped watching ${note.target_id ?? note.title} and resolved alert.`,
      };
      await onRefresh();
      if (nextFocusId) {
        await focusCardDomAfterAction(nextFocusId);
      }
    } catch (e) {
      setAlertError(id, e instanceof Error ? e.message : String(e));
    } finally {
      alertBusyId = null;
    }
  }

  function isEditableElement(el: Element | null): boolean {
    if (!el) return false;
    const tag = el.tagName;
    if (tag === 'INPUT' || tag === 'TEXTAREA' || tag === 'SELECT') return true;
    return (el as HTMLElement).isContentEditable;
  }

  function handleWindowKeydown(ev: KeyboardEvent) {
    if (ev.metaKey || ev.ctrlKey || ev.altKey) return;
    if (stepUpModal || editingId || rejectingId) return;
    if (alertFilter !== 'active' || activeAlertCards.length === 0) return;

    const activeEl = document.activeElement;
    if (ev.key === 'Escape') {
      if (overflowMenuId || snoozeMenuId) {
        ev.preventDefault();
        overflowMenuId = null;
        snoozeMenuId = null;
      } else if (isEditableElement(activeEl) && focusedNotificationId) {
        ev.preventDefault();
        void focusCardDom(focusedNotificationId);
      }
      return;
    }

    if (isEditableElement(activeEl)) return;

    const currentIdx = Math.max(
      0,
      activeAlertCards.findIndex((c) => c.note.notification_id === focusedNotificationId),
    );
    const current = activeAlertCards[currentIdx];
    if (!current || current.isBusy) return;

    const key = ev.key.toLowerCase();
    if (key === 'j' || ev.key === 'ArrowDown') {
      ev.preventDefault();
      const nextIdx = Math.min(activeAlertCards.length - 1, currentIdx + 1);
      void focusCardDom(activeAlertCards[nextIdx].note.notification_id);
      return;
    }
    if (key === 'k' || ev.key === 'ArrowUp') {
      ev.preventDefault();
      const prevIdx = Math.max(0, currentIdx - 1);
      void focusCardDom(activeAlertCards[prevIdx].note.notification_id);
      return;
    }
    if (key === 'r') {
      ev.preventDefault();
      void focusReplyInputFor(current.note.notification_id);
      return;
    }
    if (key === 'e') {
      ev.preventDefault();
      const id = current.note.notification_id;
      overflowMenuId = overflowMenuId === id ? null : id;
      if (overflowMenuId !== id) snoozeMenuId = null;
      return;
    }
    if (ev.key === '1' || ev.key === '2' || ev.key === '3') {
      const idx = Number.parseInt(ev.key, 10) - 1;
      const opt = current.decision.options[idx];
      if (opt && !opt.disabled) {
        ev.preventDefault();
        void handleSubmitDecisionAnswer(current.note, current.decision, {
          option_id: opt.id,
          optionLabel: opt.label,
        });
      }
      return;
    }
    // Enter confirms the recommended option ONLY when focus is directly on the card itself
    // (never when focus is inside a text field, link, or button).
    if (
      ev.key === 'Enter' &&
      activeEl instanceof HTMLElement &&
      activeEl.dataset.testid === 'inbox-alert-card' &&
      activeEl.dataset.notificationId === current.note.notification_id
    ) {
      const rec = current.decision.options.find((o) => o.recommended && !o.disabled);
      if (rec) {
        ev.preventDefault();
        void handleSubmitDecisionAnswer(current.note, current.decision, {
          option_id: rec.id,
          optionLabel: rec.label,
        });
      }
    }
  }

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

<svelte:window onkeydown={handleWindowKeydown} />

<div class="mx-auto flex w-full max-w-3xl flex-col gap-3 py-4" data-testid="inbox-view">
  <!-- Approvals controls & WebAuthn / Web Push status (secondary when nothing is pending) -->
  {#if !approvalsToolsVisible}
    <div
      data-testid="inbox-approvals-secondary"
      class="order-2 flex flex-wrap items-center justify-between gap-2 rounded-xl border border-slate-800/70 bg-raised/60 px-3 py-1.5"
    >
      <span class="text-[11.5px] text-slate-400">
        Approvals · {pendingApprovalCount} pending{#if approvals.length > 0} · {approvals.length} total{/if}
      </span>
      <button
        type="button"
        data-testid="inbox-approvals-tools-toggle"
        aria-expanded="false"
        class="touch-target rounded-lg border border-slate-700/80 bg-slate-900/60 px-2.5 text-[11.5px] font-medium text-slate-300 hover:border-teal-400/60"
        onclick={() => (approvalsToolsOpen = true)}
      >
        Approvals &amp; alerts ▸
      </button>
    </div>
  {:else}
  <div
    data-testid="inbox-approvals-controls"
    class="order-2 flex flex-wrap items-center justify-between gap-2 rounded-2xl border border-slate-800/80 bg-raised p-3"
  >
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
    {#if !approvalsNeedAttention}
      <button
        type="button"
        data-testid="inbox-approvals-tools-toggle"
        aria-expanded="true"
        class="touch-target rounded-lg border border-slate-700/80 px-2.5 text-[11.5px] text-slate-400"
        onclick={() => (approvalsToolsOpen = false)}
      >
        Hide
      </button>
    {/if}
  </div>
  {/if}

  {#if feedback}
    <div
      role="status"
      data-testid="inbox-feedback"
      class="order-0 flex items-center justify-between gap-2 rounded-xl border px-3 py-2 text-xs {feedback.tone === 'ok'
        ? 'border-teal-500/40 bg-teal-500/10 text-teal-200'
        : 'border-rose-500/40 bg-rose-500/10 text-rose-200'}"
    >
      <span class="min-w-0 flex-1 break-words">{feedback.text}</span>
      {#if feedback.undo}
        <button
          type="button"
          data-testid="inbox-undo-button"
          class="touch-target shrink-0 rounded-lg border border-teal-400/60 bg-teal-500/20 px-3 text-xs font-semibold text-teal-100 hover:bg-teal-500/30"
          onclick={() => feedback?.undo && void handleUndoLocalTriage(feedback.undo.notificationId)}
        >
          {feedback.undo.label}
        </button>
      {/if}
      <button type="button" class="touch-target shrink-0 px-2" onclick={() => (feedback = null)}>
        ✕
      </button>
    </div>
  {/if}

  {#if filteredApprovals.length === 0}
    {#if approvalsToolsOpen && !approvalsNeedAttention}
      <div
        data-testid="inbox-approvals-empty"
        class="order-2 rounded-xl border border-slate-800/70 bg-raised/60 px-3 py-2 text-center text-[11.5px] text-slate-400"
      >
        No approvals waiting.
      </div>
    {:else if approvalsNeedAttention}
      <div
        data-testid="inbox-approvals-empty"
        class="order-2 rounded-2xl border border-slate-800/80 bg-raised/80 p-4 text-center text-xs text-slate-400"
      >
        No approvals match this filter.
      </div>
    {:else if resolvedCounts.active === 0 && alertCards.length === 0}
      <div
        data-testid="inbox-approvals-empty"
        class="order-2 rounded-2xl border border-slate-800/80 bg-raised/80 p-6 text-center space-y-1.5"
      >
        <div class="text-sm font-semibold text-slate-200">Inbox Clear</div>
        <p class="text-xs text-slate-400">
          No decisions or approvals are waiting. External actions are staged here for your approval before they run.
        </p>
      </div>
    {/if}
  {:else}
  <div class="order-2 space-y-3">
    {#each filteredApprovals as item (item.intent_id)}
      <article
        data-testid="approval-card"
        data-intent-id={item.intent_id}
        class="w-full max-w-full rounded-2xl border p-4 space-y-3 transition {highlightedIntentId === item.intent_id
          ? 'border-teal-400/80 bg-selected ring-1 ring-teal-400/40'
          : 'border-slate-800 bg-raised'}"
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
                  Standard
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
          <div class="space-y-2 rounded-xl border border-teal-500/40 bg-inset p-3">
            <label
              for="edit-payload-{item.intent_id}"
              class="block text-[11px] uppercase tracking-wider text-teal-300"
            >
              Edit JSON payload (saving bumps the revision)
            </label>
            <textarea
              id="edit-payload-{item.intent_id}"
              data-testid="approval-edit-textarea"
              bind:value={editJsonText}
              rows="5"
              class="mobile-safe-input w-full rounded-xl border border-slate-700 bg-elevated p-2.5 font-mono text-slate-100 focus:border-teal-400 focus:outline-none"
            ></textarea>
            <input
              type="text"
              bind:value={editNote}
              placeholder="Optional edit note..."
              aria-label="Edit note"
              class="mobile-safe-input w-full rounded-xl border border-slate-700 bg-elevated px-3 py-2 text-slate-100 placeholder-slate-400 focus:border-teal-400 focus:outline-none"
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
          <div class="rounded-xl border border-slate-800 bg-inset overflow-hidden">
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
              class="mobile-safe-input min-w-0 flex-1 rounded-xl border border-slate-700 bg-elevated px-3 py-2 text-slate-100 placeholder-slate-400"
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
  </div>
  {/if}

  <!-- Actionable Decision Inbox Cards & Watch Notices -->
  {#if totalAlertCount > 0 || notifications.length > 0 || alertFilter !== 'active'}
    <section
      data-testid="inbox-notifications-section"
      class="order-1 w-full max-w-full rounded-2xl border border-slate-800/80 bg-raised p-3.5 space-y-3"
    >
      <div class="flex flex-wrap items-center justify-between gap-2">
        <div class="min-w-0">
          <div class="text-xs font-semibold text-slate-100">
            Needs Attention &amp; Decisions ({alertCards.length})
          </div>
          <div class="text-[11px] text-slate-400">
            One-tap decisions &amp; inline replies · clears itself when the task is resolved
          </div>
          {#if alertFilter === 'active' && activeAlertCards.length > 0}
            <div
              data-testid="decision-keyboard-hints"
              class="hidden sm:flex flex-wrap items-center gap-x-2 gap-y-0.5 pt-1 text-[10.5px] font-mono text-slate-500"
            >
              <span>J/K navigate</span>
              <span>·</span>
              <span>1–3 choose</span>
              <span>·</span>
              <span>↵ confirm default</span>
              <span>·</span>
              <span>R reply</span>
              <span>·</span>
              <span>E more</span>
            </div>
          {/if}
        </div>
        <div class="flex flex-wrap items-center gap-1.5">
          <button
            type="button"
            data-testid="alert-filter-active"
            class="touch-target rounded-xl border px-3 text-xs font-medium transition {alertFilter === 'active'
              ? 'border-teal-400/70 bg-teal-500/15 text-teal-200'
              : 'border-slate-700/80 bg-slate-900/70 text-slate-300'}"
            onclick={() => void handleAlertFilter('active')}
          >
            Active ({resolvedCounts.active})
          </button>
          <button
            type="button"
            data-testid="alert-filter-snoozed"
            class="touch-target rounded-xl border px-3 text-xs font-medium transition {alertFilter === 'snoozed'
              ? 'border-amber-400/70 bg-amber-500/15 text-amber-200'
              : 'border-slate-700/80 bg-slate-900/70 text-slate-300'}"
            onclick={() => void handleAlertFilter('snoozed')}
          >
            Snoozed ({resolvedCounts.snoozed})
          </button>
          <button
            type="button"
            data-testid="alert-filter-resolved"
            class="touch-target rounded-xl border px-3 text-xs font-medium transition {alertFilter === 'resolved'
              ? 'border-slate-400/70 bg-slate-700/40 text-slate-100'
              : 'border-slate-700/80 bg-slate-900/70 text-slate-300'}"
            onclick={() => void handleAlertFilter('resolved')}
          >
            Resolved ({resolvedCounts.resolved})
          </button>
        </div>
      </div>

      {#if alertCards.length === 0}
        <div
          data-testid="inbox-alerts-empty"
          class="rounded-xl border border-slate-800/80 bg-base px-4 py-5 text-center text-xs text-slate-400"
        >
          {#if alertFilter === 'active'}
            Inbox Zero — no active decisions or alerts.
          {:else if alertFilter === 'snoozed'}
            No snoozed alerts.
          {:else}
            No resolved or dismissed alerts yet.
          {/if}
        </div>
      {:else}
        <div class="space-y-2.5">
          {#each alertCards as card (card.note.notification_id)}
            <DecisionInboxCard
              note={card.note}
              meta={card.meta}
              decision={card.decision}
              targetPill={card.targetPill}
              timestamp={card.ts}
              stateNow={card.stateNow}
              activeCard={card.activeCard}
              occCount={card.occCount}
              isBusy={card.isBusy}
              isFocused={focusedNotificationId === card.note.notification_id}
              overflowOpen={overflowMenuId === card.note.notification_id}
              snoozeOpen={snoozeMenuId === card.note.notification_id}
              cardError={card.cardError}
              staleOnAnswerReason={card.staleOnAnswerReason}
              onRefreshStaleCard={() => void handleRefreshAfterStale(card.note.notification_id)}
              canRetry={card.canRetry}
              draftText={draftReplies[card.note.notification_id] ?? ''}
              {formatSnoozedUntil}
              onFocusCard={() => {
                if (card.activeCard) {
                  focusedNotificationId = card.note.notification_id;
                }
              }}
              onToggleOverflow={() => {
                const id = card.note.notification_id;
                overflowMenuId = overflowMenuId === id ? null : id;
                if (overflowMenuId !== id) snoozeMenuId = null;
              }}
              onToggleSnooze={() => {
                const id = card.note.notification_id;
                snoozeMenuId = snoozeMenuId === id ? null : id;
              }}
              onDraftChange={(val) => setDraftReply(card.note.notification_id, val)}
              onSelectOption={(choice) =>
                void handleSubmitDecisionAnswer(card.note, card.decision, {
                  option_id: choice.id,
                  optionLabel: choice.label,
                })}
              onSubmitReply={(text) =>
                void handleSubmitDecisionAnswer(card.note, card.decision, {
                  free_text: text,
                })}
              onRetryDelivery={() => void handleRetryDecisionDelivery(card.note, card.decision)}
              onOpenInChat={() => void handleOpenAlertInChat(card.note)}
              onDispatch={() => void handleDispatchFromAlert(card.note)}
              onApproveFollowup={() => void handleFollowupApproval(card.note, card.decision, true)}
              onRejectFollowup={() => void handleFollowupApproval(card.note, card.decision, false)}
              onRetryFollowup={() => void handleRetryFollowup(card.note)}
              skipDispatch={Boolean(skipDispatchIds[card.note.notification_id])}
              onToggleSkipDispatch={() => {
                const id = card.note.notification_id;
                skipDispatchIds = { ...skipDispatchIds, [id]: !skipDispatchIds[id] };
              }}
              onSnooze={(preset) => void handleSnoozeAlert(card.note, preset)}
              onDismiss={() => void handleTriageAlert(card.note, 'dismiss')}
              onReopen={() => void handleTriageAlert(card.note, 'reopen')}
              onUnwatch={() => void handleUnwatchAlert(card.note)}
            />
          {/each}
        </div>
      {/if}

      <!-- Collapsed "Cleared automatically" section (Meridian-only auto-clear with reason & Undo) -->
      {#if alertFilter === 'active' && autoClearedRows.length > 0}
        <div
          data-testid="inbox-auto-cleared-section"
          class="rounded-xl border border-slate-800/80 bg-base/80 overflow-hidden"
        >
          <button
            type="button"
            data-testid="inbox-auto-cleared-toggle"
            aria-expanded={autoClearedOpen}
            class="touch-target flex w-full items-center justify-between gap-2 px-3 py-2 text-left text-xs font-medium text-slate-300 hover:bg-elevated/60"
            onclick={() => (autoClearedOpen = !autoClearedOpen)}
          >
            <span class="flex items-center gap-1.5 min-w-0">
              <span aria-hidden="true" class="text-slate-400">{autoClearedOpen ? '▾' : '▸'}</span>
              <span class="truncate">Cleared automatically ({autoClearedRows.length})</span>
            </span>
            <span class="shrink-0 text-[10.5px] text-slate-400">
              {autoClearedOpen ? 'Hide' : 'Show'}
            </span>
          </button>

          {#if autoClearedOpen}
            <ul
              data-testid="inbox-auto-cleared-list"
              class="divide-y divide-slate-800/70 border-t border-slate-800/80"
            >
              {#each autoClearedRows as item (item.note.notification_id)}
                <li
                  data-testid="inbox-auto-cleared-item"
                  data-notification-id={item.note.notification_id}
                  class="flex flex-wrap items-center justify-between gap-2 px-3 py-2 text-xs"
                >
                  <div class="min-w-0 flex-1 space-y-0.5">
                    <div class="flex flex-wrap items-center gap-1.5">
                      {#if item.targetPill}
                        <span class="rounded border border-slate-700/80 bg-slate-900 px-1.5 py-0.5 font-mono text-[10px] text-teal-200">
                          {item.targetPill}
                        </span>
                      {/if}
                      <span class="font-medium text-slate-200 break-words">
                        {item.title}
                      </span>
                    </div>
                    <div class="flex flex-wrap items-center gap-x-2 gap-y-0.5 text-[11px] text-slate-400">
                      <span data-testid="auto-cleared-reason" class="text-slate-300 break-words">
                        {item.reason}
                      </span>
                      <span aria-hidden="true">·</span>
                      <time
                        data-testid="auto-cleared-time"
                        datetime={item.clearedTs.iso}
                        title={item.clearedTs.iso}
                        class="font-mono text-[10.5px] text-slate-400"
                      >
                        Cleared {item.clearedTs.label}
                      </time>
                    </div>
                  </div>
                  <button
                    type="button"
                    data-testid="auto-cleared-undo"
                    disabled={item.isBusy}
                    class="touch-target shrink-0 rounded-xl border border-teal-400/60 bg-teal-500/15 px-3 text-xs font-semibold text-teal-100 hover:bg-teal-500/25 disabled:opacity-40"
                    onclick={() => void handleUndoAutoCleared(item.note)}
                  >
                    Undo
                  </button>
                </li>
              {/each}
            </ul>
          {/if}
        </div>
      {/if}
    </section>
  {/if}

  <!-- Weekly Reflector Self-Improvement Proposals (Inbox-Gated Promotion) -->
  <section
    data-testid="reflector-proposals-section"
    class="order-3 rounded-2xl border border-slate-800/80 bg-raised p-3.5 space-y-3"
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
            class="rounded-xl border border-slate-800 bg-base p-3 space-y-2"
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
              <pre class="max-h-40 max-w-full overflow-x-auto rounded-lg border border-slate-800 bg-inset p-2 font-mono text-[11px] leading-relaxed text-emerald-200">{prop.skill_diff_text}</pre>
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
    <div class="w-full max-w-md rounded-2xl border border-amber-500/50 bg-raised p-5 space-y-4 shadow-2xl">
      <div class="space-y-1">
        <h2 class="text-sm font-semibold text-amber-200">Passkey Confirmation Required</h2>
        <p class="text-xs text-slate-300">{stepUpModal.info.message}</p>
      </div>

      <div class="rounded-xl border border-slate-800 bg-inset p-3 text-xs space-y-1">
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
