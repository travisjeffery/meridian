<script lang="ts">
  import { onMount } from 'svelte';
  import {
    archiveThread,
    callMcpTool,
    compactThread,
    createThread,
    dispatchQuartermaster,
    getHealth,
    getProvenance,
    getThreadContext,
    getThreadDetail,
    getWork,
    listApprovals,
    listArtifacts,
    listMemoryProposals,
    listNotifications,
    listReflectorProposals,
    listThreads,
    reportDesktopPresence,
    sendMessage,
    steerTurn,
    stopTurn,
    subscribeEventStream,
  } from './lib/api';
  import { renderMarkdown } from './lib/markdown';
  import { isQmSlashCommand, parseQmSlashCommand } from './lib/qm';
  import type {
    AppTab,
    ArtifactRecord,
    CapabilityLeaseRecord,
    ChatMessage,
    ConcurrencyLimits,
    CriticVerdictRecord,
    HarnessKind,
    HealthResponse,
    KvCacheTelemetry,
    NotificationRecord,
    OutboxIntentRecord,
    ProvenanceSlice,
    ReflectorProposalRecord,
    StreamFrame,
    TaskEdgeRecord,
    TaskNodeRecord,
    ThreadContextResponse,
    ThreadSummary,
    ToolCallTrace,
    TurnSummary,
  } from './lib/types';
  import { mountIosViewportEngine } from './lib/viewport';
  import ArtifactFrame from './components/ArtifactFrame.svelte';
  import AtlasView from './components/AtlasView.svelte';
  import FeedbackBar from './components/FeedbackBar.svelte';
  import InboxView from './components/InboxView.svelte';
  import InspectorDrawer from './components/InspectorDrawer.svelte';
  import McpDrawer from './components/McpDrawer.svelte';
  import ToolTraceAccordion from './components/ToolTraceAccordion.svelte';
  import WorkView from './components/WorkView.svelte';
  import DecisionCard from './components/cards/DecisionCard.svelte';
  import DiffCard from './components/cards/DiffCard.svelte';
  import IncidentCard from './components/cards/IncidentCard.svelte';
  import TableCard from './components/cards/TableCard.svelte';

  let activeTab = $state<AppTab>('chat');
  let health = $state<HealthResponse | null>(null);
  let threads = $state<ThreadSummary[]>([]);
  let activeThreadId = $state<string | null>(null);
  let messages = $state<ChatMessage[]>([]);
  let turns = $state<TurnSummary[]>([]);
  let toolCalls = $state<ToolCallTrace[]>([]);

  // Inbox state
  let approvals = $state<OutboxIntentRecord[]>([]);
  let leases = $state<CapabilityLeaseRecord[]>([]);
  let inboxNotifications = $state<NotificationRecord[]>([]);
  let highlightedIntentId = $state<string | null>(null);
  let webauthnEnrolled = $state(false);

  // Work state
  let workNodes = $state<TaskNodeRecord[]>([]);
  let workEdges = $state<TaskEdgeRecord[]>([]);
  let criticVerdicts = $state<CriticVerdictRecord[]>([]);
  let workTurns = $state<TurnSummary[]>([]);
  let workLimits = $state<ConcurrencyLimits | null>(null);

  // Atlas & KV-Cache state
  let pendingMemoryProposals = $state(0);
  let threadContext = $state<ThreadContextResponse | null>(null);
  let latestKvTelemetry = $state<KvCacheTelemetry | null>(null);
  let atlasViewRef: { refreshActiveSubTab: () => Promise<void> } | undefined = $state();

  // Sprint 4: Artifacts, Split-Pane / Sheet Inspector Drawer, Provenance & Weekly Reflector
  let artifacts = $state<ArtifactRecord[]>([]);
  let reflectorProposals = $state<ReflectorProposalRecord[]>([]);
  let inspectorOpen = $state(false);
  let inspectorMode = $state<'artifacts' | 'provenance'>('artifacts');
  let selectedArtifactId = $state<string | null>(null);
  let provenanceSlice = $state<ProvenanceSlice | null>(null);
  let provenanceLoading = $state(false);
  let provenanceError = $state<string | null>(null);

  let streamingTurnId = $state<string | null>(null);
  let streamingText = $state('');
  let streamingThinking = $state('');
  let selectedHarness = $state<HarnessKind>('agy_stream_json');

  let composerText = $state('');
  let sending = $state(false);
  let bannerError = $state<string | null>(null);
  let notificationToast = $state<{ title: string; body: string; route?: string | null } | null>(
    null,
  );
  let sseConnected = $state(false);
  let lastGlobalSeq = $state(0);

  let sidebarOpen = $state(false);
  let mcpOpen = $state(false);
  let headerMenuOpen = $state(false);
  let autoScroll = $state(true);

  let scrollEl: HTMLElement | undefined = $state();
  let textareaEl: HTMLTextAreaElement | undefined = $state();

  const activeThread = $derived(threads.find((t) => t.thread_id === activeThreadId) ?? null);
  const isTurnRunning = $derived(
    Boolean(streamingTurnId) || Boolean(activeThread?.active_turn_id),
  );
  const pendingApprovalCount = $derived(
    approvals.filter((a) => a.approval_state === 'pending_review').length,
  );
  const activeWorkCount = $derived(
    workNodes.filter(
      (n) =>
        n.state === 'pending' ||
        n.state === 'ready' ||
        n.state === 'provisioning' ||
        n.state === 'running' ||
        n.state === 'verifying',
    ).length,
  );

  const tracesByTurn = $derived.by(() => {
    const map = new Map<string, ToolCallTrace[]>();
    for (const tc of toolCalls) {
      const list = map.get(tc.turn_id) ?? [];
      list.push(tc);
      map.set(tc.turn_id, list);
    }
    return map;
  });

  const orphanTraces = $derived.by(() => {
    const msgTurnIds = new Set(messages.map((m) => m.turn_id));
    return toolCalls.filter((tc) => !msgTurnIds.has(tc.turn_id));
  });

  const threadArtifacts = $derived.by(() => {
    if (!activeThreadId) return artifacts;
    return artifacts.filter((a) => !a.thread_id || a.thread_id === activeThreadId);
  });

  const pendingReflectorCount = $derived(
    reflectorProposals.filter((p) => p.status === 'pending').length,
  );
  const totalInboxBadgeCount = $derived(pendingApprovalCount + pendingReflectorCount);

  async function refreshArtifacts(threadId?: string | null) {
    try {
      const list = await listArtifacts(threadId ?? undefined);
      artifacts = list;
      if (selectedArtifactId && !list.some((a) => a.artifact_id === selectedArtifactId)) {
        selectedArtifactId = list[0]?.artifact_id ?? null;
      } else if (!selectedArtifactId && list.length > 0) {
        selectedArtifactId = list[0].artifact_id;
      }
    } catch {
      // keep previous snapshot
    }
  }

  async function refreshReflectorProposals() {
    try {
      const res = await listReflectorProposals();
      reflectorProposals = res.proposals;
    } catch {
      // keep previous snapshot
    }
  }

  function openArtifactInspector(artifactId?: string) {
    if (artifactId) {
      selectedArtifactId = artifactId;
    }
    inspectorMode = 'artifacts';
    inspectorOpen = true;
  }

  async function openProvenanceFor(targetId: string) {
    inspectorMode = 'provenance';
    inspectorOpen = true;
    provenanceLoading = true;
    provenanceError = null;
    try {
      provenanceSlice = await getProvenance(targetId);
    } catch (e) {
      provenanceSlice = null;
      provenanceError = e instanceof Error ? e.message : String(e);
    } finally {
      provenanceLoading = false;
    }
  }

  async function handleDecisionOptionSelected(
    artifactId: string,
    optionId: string,
    label: string,
  ) {
    notificationToast = {
      title: 'Decision recorded',
      body: `Selected "${label}" (${optionId}) on artifact ${artifactId.slice(0, 10)}…`,
    };
  }

  function scrollToBottom(force = false) {
    if (!scrollEl || activeTab !== 'chat') return;
    if (force || autoScroll) {
      requestAnimationFrame(() => {
        if (scrollEl && activeTab === 'chat') {
          scrollEl.scrollTop = scrollEl.scrollHeight;
        }
      });
    }
  }

  function onScrollMessages() {
    if (!scrollEl || activeTab !== 'chat') return;
    const distance = scrollEl.scrollHeight - scrollEl.scrollTop - scrollEl.clientHeight;
    autoScroll = distance < 36;
  }

  function autoResizeTextarea() {
    if (!textareaEl) return;
    textareaEl.style.height = 'auto';
    const next = Math.min(textareaEl.scrollHeight, 140);
    textareaEl.style.height = `${Math.max(44, next)}px`;
  }

  function navigateToRoute(route: string, pushHistory = true) {
    const clean = route.split('?')[0] || '/';
    if (clean.startsWith('/inbox/approval/')) {
      const id = decodeURIComponent(clean.slice('/inbox/approval/'.length));
      activeTab = 'inbox';
      highlightedIntentId = id || null;
      void refreshInbox();
    } else if (clean.startsWith('/inbox')) {
      activeTab = 'inbox';
      highlightedIntentId = null;
      void refreshInbox();
    } else if (clean.startsWith('/work')) {
      activeTab = 'work';
      highlightedIntentId = null;
      void refreshWork();
    } else if (clean.startsWith('/atlas')) {
      activeTab = 'atlas';
      highlightedIntentId = null;
      void refreshPendingProposals();
    } else {
      activeTab = 'chat';
      highlightedIntentId = null;
    }
    if (pushHistory && window.location.pathname !== clean) {
      window.history.pushState({}, '', clean);
    }
    sidebarOpen = false;
    headerMenuOpen = false;
  }

  function switchTab(tab: AppTab) {
    if (tab === 'chat') {
      navigateToRoute('/');
    } else if (tab === 'inbox') {
      navigateToRoute('/inbox');
    } else if (tab === 'work') {
      navigateToRoute('/work');
    } else {
      navigateToRoute('/atlas');
    }
  }

  async function refreshPendingProposals() {
    try {
      const res = await listMemoryProposals();
      pendingMemoryProposals = res.pending_count;
    } catch {
      // keep previous snapshot
    }
  }

  async function refreshThreadContext(threadId: string) {
    try {
      const ctx = await getThreadContext(threadId);
      if (activeThreadId === threadId) {
        threadContext = ctx;
        latestKvTelemetry = ctx.telemetry;
      }
    } catch {
      // non-fatal
    }
  }

  async function handleCompactChatThread() {
    if (!activeThreadId) return;
    try {
      const res = await compactThread(activeThreadId, true);
      await refreshThreadContext(activeThreadId);
      notificationToast = {
        title: res.compacted ? 'Context compacted losslessly' : 'Compaction skipped',
        body: res.compacted
          ? `${res.compaction_nodes.length} CAS pointer node(s) stored; recallable via meridian.recall_cas.`
          : 'Thread is already within budget.',
      };
    } catch (e) {
      bannerError = e instanceof Error ? e.message : String(e);
    }
  }

  async function refreshNotifications() {
    try {
      inboxNotifications = await listNotifications();
    } catch {
      // non-fatal if notifications endpoint unavailable
    }
  }

  async function refreshInbox() {
    try {
      const res = await listApprovals();
      approvals = res.approvals;
      leases = res.leases;
    } catch {
      // keep previous snapshot on transient failure
    }
    void refreshNotifications();
  }

  async function refreshWork() {
    try {
      const res = await getWork();
      workNodes = res.nodes;
      workEdges = res.edges;
      criticVerdicts = res.critic_verdicts;
      workTurns = res.turns;
      workLimits = res.limits;
    } catch {
      // keep previous snapshot on transient failure
    }
  }

  async function refreshThreadsAndSelect(preferId?: string) {
    const list = await listThreads();
    threads = list;
    const target =
      preferId && list.some((t) => t.thread_id === preferId)
        ? preferId
        : activeThreadId && list.some((t) => t.thread_id === activeThreadId)
          ? activeThreadId
          : list[0]?.thread_id ?? null;

    if (target) {
      await selectThread(target);
    } else {
      activeThreadId = null;
      messages = [];
      turns = [];
      toolCalls = [];
      threadContext = null;
      latestKvTelemetry = null;
    }
  }

  async function selectThread(threadId: string) {
    activeThreadId = threadId;
    sidebarOpen = false;
    headerMenuOpen = false;
    bannerError = null;
    try {
      const detail = await getThreadDetail(threadId);
      messages = detail.messages;
      turns = detail.turns;
      toolCalls = detail.tool_calls;
      streamingTurnId = detail.thread.active_turn_id;
      if (!streamingTurnId) {
        streamingText = '';
        streamingThinking = '';
      }
      selectedHarness = detail.thread.harness_kind;
      autoScroll = true;
      scrollToBottom(true);
      void refreshThreadContext(threadId);
      void refreshArtifacts(threadId);
    } catch (e) {
      bannerError = e instanceof Error ? e.message : String(e);
    }
  }

  function refreshActiveTab() {
    if (activeTab === 'inbox') void refreshInbox();
    else if (activeTab === 'work') void refreshWork();
    else if (activeTab === 'atlas') void atlasViewRef?.refreshActiveSubTab();
  }

  async function handleNewThread() {
    headerMenuOpen = false;
    bannerError = null;
    try {
      const created = await createThread('New conversation', selectedHarness);
      threads = [created, ...threads];
      activeTab = 'chat';
      await selectThread(created.thread_id);
      textareaEl?.focus();
    } catch (e) {
      bannerError = e instanceof Error ? e.message : String(e);
    }
  }

  async function handleArchive(threadId: string, ev: MouseEvent) {
    ev.stopPropagation();
    try {
      await archiveThread(threadId);
      await refreshThreadsAndSelect();
    } catch (e) {
      bannerError = e instanceof Error ? e.message : String(e);
    }
  }

  async function handleSubmit() {
    const text = composerText.trim();
    if (!text || sending) return;

    bannerError = null;

    // If a turn is running, Enter / submit performs a live Soft Steer
    if (isTurnRunning && activeThreadId) {
      await handleLiveSteer(false);
      return;
    }

    sending = true;
    try {
      let tid = activeThreadId;
      if (!tid) {
        const created = await createThread('New conversation', selectedHarness);
        threads = [created, ...threads];
        tid = created.thread_id;
        activeThreadId = tid;
      }

      // Built-in `/mcp <server> <tool> [json]` shortcut (R2 executes, W2 stages Inbox draft)
      if (text.startsWith('/mcp ')) {
        const parts = text.slice(5).trim().split(/\s+/);
        const server = parts[0] ?? '';
        const tool = parts[1] ?? '';
        const rawArgs = parts.slice(2).join(' ').trim();
        let parsedArgs: Record<string, unknown> = {};
        if (rawArgs) {
          parsedArgs = JSON.parse(rawArgs);
        }
        composerText = '';
        autoResizeTextarea();
        const res = await callMcpTool(tid, server, tool, parsedArgs);
        if (res.staged_for_approval && res.intent_id) {
          await refreshInbox();
          notificationToast = {
            title: 'Draft staged in Inbox',
            body: `${server}.${tool} awaits explicit approval.`,
            route: `/inbox/approval/${res.intent_id}`,
          };
        } else if (!res.ok && res.error) {
          bannerError = res.error;
        }
        await selectThread(tid);
        return;
      }

      // Built-in `/qm <catchup|tasks|task|dispatch> [options]` controlled Quartermaster bridge shortcut
      if (isQmSlashCommand(text)) {
        const parsed = parseQmSlashCommand(text);
        if (!parsed.ok) {
          bannerError = parsed.error;
          return;
        }
        composerText = '';
        autoResizeTextarea();
        if (parsed.command.action === 'dispatch') {
          const res = await dispatchQuartermaster({
            id: parsed.command.id,
            agent: parsed.command.agent,
            model: parsed.command.model,
            actor: parsed.command.actor,
            ttl: parsed.command.ttl,
            verify: parsed.command.verify,
            candidates: parsed.command.candidates,
            thread_id: tid,
            source_command: text,
          });
          if (res.staged_for_approval && res.intent_id) {
            await refreshInbox();
            notificationToast = {
              title: 'Draft staged in Inbox',
              body: `quartermaster.dispatch (${parsed.command.id}) awaits explicit approval.`,
              route: `/inbox/approval/${res.intent_id}`,
            };
          }
          await selectThread(tid);
          return;
        }

        // Read-only /qm catchup|tasks|task executes server-side in the thread and streams completion
        streamingText = '';
        streamingThinking = '';
        const res = await sendMessage(tid, text, selectedHarness);
        streamingTurnId = res.turn_id;
        await selectThread(tid);
        scrollToBottom(true);
        return;
      }

      composerText = '';
      autoResizeTextarea();
      streamingText = '';
      streamingThinking = '';

      const res = await sendMessage(tid, text, selectedHarness);
      streamingTurnId = res.turn_id;
      await selectThread(tid);
      streamingTurnId = res.turn_id;
      scrollToBottom(true);
    } catch (e) {
      bannerError = e instanceof Error ? e.message : String(e);
    } finally {
      sending = false;
    }
  }

  async function handleLiveSteer(preemptive: boolean) {
    const text = composerText.trim();
    if (!activeThreadId || !text || sending) return;
    sending = true;
    bannerError = null;
    try {
      await steerTurn(activeThreadId, text, preemptive);
      composerText = '';
      autoResizeTextarea();
      notificationToast = {
        title: preemptive ? 'Preemptive interrupt sent' : 'Live steer queued',
        body: text,
      };
      void refreshWork();
    } catch (e) {
      bannerError = e instanceof Error ? e.message : String(e);
    } finally {
      sending = false;
    }
  }

  async function handleStop() {
    if (!activeThreadId) return;
    try {
      await stopTurn(activeThreadId);
    } catch (e) {
      bannerError = e instanceof Error ? e.message : String(e);
    }
  }

  function handleKeydown(ev: KeyboardEvent) {
    if (ev.key === 'Enter' && !ev.shiftKey && window.innerWidth >= 768) {
      ev.preventDefault();
      void handleSubmit();
    }
  }

  function handleStreamFrame(frame: StreamFrame) {
    if (typeof frame.global_seq === 'number' && frame.global_seq > lastGlobalSeq) {
      lastGlobalSeq = frame.global_seq;
    }

    switch (frame.kind) {
      case 'delta': {
        if (frame.thread_id === activeThreadId && frame.delta) {
          streamingTurnId = frame.turn_id ?? streamingTurnId;
          streamingText += frame.delta;
          scrollToBottom();
        }
        break;
      }
      case 'thinking': {
        if (frame.thread_id === activeThreadId && frame.delta) {
          streamingThinking += frame.delta;
        }
        break;
      }
      case 'message': {
        if (frame.message && frame.thread_id === activeThreadId) {
          const msg = frame.message;
          if (!messages.some((m) => m.message_id === msg.message_id)) {
            messages = [...messages, msg];
          }
          if (msg.role === 'assistant') {
            streamingText = '';
            streamingThinking = '';
          }
          scrollToBottom();
        }
        break;
      }
      case 'tool_call': {
        if (frame.tool_call && frame.thread_id === activeThreadId) {
          const tc = frame.tool_call;
          const idx = toolCalls.findIndex((x) => x.call_id === tc.call_id);
          if (idx >= 0) {
            const copy = [...toolCalls];
            copy[idx] = tc;
            toolCalls = copy;
          } else {
            toolCalls = [...toolCalls, tc];
          }
          scrollToBottom();
        }
        break;
      }
      case 'turn_state': {
        if (frame.thread_id) {
          const isTerminal =
            frame.state === 'completed' ||
            frame.state === 'interrupted' ||
            frame.state === 'budget_exhausted' ||
            frame.state === 'failed';
          threads = threads.map((t) =>
            t.thread_id === frame.thread_id
              ? { ...t, active_turn_id: isTerminal ? null : frame.turn_id ?? t.active_turn_id }
              : t,
          );
          if (frame.thread_id === activeThreadId) {
            if (isTerminal) {
              streamingTurnId = null;
              streamingText = '';
              streamingThinking = '';
              if (frame.state === 'failed' && frame.reason) {
                bannerError = `Turn failed: ${frame.reason}`;
              }
              void selectThread(frame.thread_id);
            } else if (frame.turn_id) {
              streamingTurnId = frame.turn_id;
            }
          }
          void refreshWork();
        }
        break;
      }
      case 'turn_steered': {
        void refreshWork();
        break;
      }
      case 'approval_updated': {
        void refreshInbox();
        break;
      }
      case 'work_node_updated':
      case 'work_edge_updated': {
        void refreshWork();
        break;
      }
      case 'notification': {
        if (frame.notification) {
          notificationToast = {
            title: frame.notification.title,
            body: frame.notification.body,
            route: frame.notification.route,
          };
          inboxNotifications = [
            {
              notification_id: `live-${Date.now()}-${Math.random().toString(36).slice(2, 8)}`,
              urgency: frame.notification.urgency ?? 'p2_digest',
              channel: 'inline',
              title: frame.notification.title,
              body: frame.notification.body,
              route: frame.notification.route ?? null,
              dedup_key: '',
              status: 'delivered',
              created_at_ms: Date.now(),
            },
            ...inboxNotifications.slice(0, 49),
          ];
        }
        break;
      }
      case 'security_violation': {
        bannerError = `Security policy blocked ${frame.server ?? 'unknown'}.${frame.tool ?? '*'}: ${frame.rule ?? 'forbidden'}`;
        break;
      }
      case 'thread_updated': {
        void listThreads().then((list) => {
          threads = list;
        });
        break;
      }
      case 'kv_telemetry': {
        if (frame.thread_id === activeThreadId) {
          const t =
            frame.telemetry ??
            (frame.message as unknown as KvCacheTelemetry | undefined);
          if (t && typeof t.cache_hit_ratio_bps === 'number') {
            latestKvTelemetry = t;
          }
        }
        break;
      }
      case 'artifact_published': {
        void refreshArtifacts(activeThreadId);
        break;
      }
      case 'reflector_proposal_updated': {
        void refreshReflectorProposals();
        break;
      }
      case 'resync': {
        if (lastGlobalSeq === 0) {
          void refreshThreadsAndSelect();
        }
        void refreshInbox();
        void refreshWork();
        void refreshPendingProposals();
        void refreshArtifacts(activeThreadId);
        void refreshReflectorProposals();
        break;
      }
      case 'ping':
        break;
    }
  }

  function harnessLabel(k: HarnessKind): string {
    switch (k) {
      case 'agy_stream_json':
        return 'agy';
      case 'agy_acp':
        return 'agy-acp';
      case 'pi_json':
        return 'pi';
      case 'pi_rpc':
        return 'pi-rpc';
      case 'direct_http':
        return 'http';
      case 'mock':
        return 'mock';
    }
  }

  onMount(() => {
    const cleanupViewport = mountIosViewportEngine();
    let streamHandle: { close: () => void } | null = null;

    // Initial deep-link routing (/inbox, /inbox/approval/<id>, /work)
    navigateToRoute(window.location.pathname, false);

    const onPopState = () => navigateToRoute(window.location.pathname, false);
    window.addEventListener('popstate', onPopState);

    const onEscape = (ev: KeyboardEvent) => {
      if (ev.key === 'Escape' && headerMenuOpen) {
        headerMenuOpen = false;
      }
    };
    window.addEventListener('keydown', onEscape);

    const onSwMessage = (ev: MessageEvent) => {
      if (ev.data?.type === 'meridian-navigate' && typeof ev.data.route === 'string') {
        navigateToRoute(ev.data.route, true);
      }
    };
    navigator.serviceWorker?.addEventListener('message', onSwMessage);

    // Lightweight desktop presence heartbeat for smart D-Bus vs Web Push routing
    let lastPresenceSent = 0;
    const sendPresence = (recentInput: boolean) => {
      const now = Date.now();
      if (recentInput && now - lastPresenceSent < 20_000) return;
      lastPresenceSent = now;
      void reportDesktopPresence(document.visibilityState === 'visible', recentInput);
    };
    const onVisibility = () => sendPresence(false);
    const onUserActivity = () => sendPresence(true);
    document.addEventListener('visibilitychange', onVisibility);
    window.addEventListener('pointerdown', onUserActivity, { passive: true });
    window.addEventListener('keydown', onUserActivity, { passive: true });

    (async () => {
      try {
        health = await getHealth();
        selectedHarness = health.primary_harness;
        webauthnEnrolled = Boolean(health.webauthn_enrolled);
      } catch (e) {
        bannerError = e instanceof Error ? e.message : 'Unable to reach meridiand';
      }

      try {
        await Promise.all([
          refreshThreadsAndSelect(),
          refreshInbox(),
          refreshWork(),
          refreshPendingProposals(),
        ]);
      } catch {
        // handled by bannerError
      }

      void refreshArtifacts(activeThreadId);
      void refreshReflectorProposals();

      streamHandle = subscribeEventStream(
        () => lastGlobalSeq,
        handleStreamFrame,
        (connected) => {
          sseConnected = connected;
        },
      );
    })();

    return () => {
      cleanupViewport();
      streamHandle?.close();
      window.removeEventListener('popstate', onPopState);
      window.removeEventListener('keydown', onEscape);
      navigator.serviceWorker?.removeEventListener('message', onSwMessage);
      document.removeEventListener('visibilitychange', onVisibility);
      window.removeEventListener('pointerdown', onUserActivity);
      window.removeEventListener('keydown', onUserActivity);
    };
  });
</script>

<div class="app-shell">
  <!-- Desktop persistent sidebar + Mobile slide-over drawer -->
  {#if sidebarOpen}
    <button
      type="button"
      class="fixed inset-0 z-30 bg-black/60 md:hidden"
      aria-label="Close navigation drawer"
      onclick={() => (sidebarOpen = false)}
    ></button>
  {/if}

  <aside
    class="sidebar-panel fixed inset-y-0 left-0 z-40 flex w-72 max-w-[82vw] flex-col border-r border-slate-800/80 bg-[#0d1118] transition-transform duration-200 md:static md:translate-x-0 {sidebarOpen
      ? 'translate-x-0'
      : '-translate-x-full'}"
    aria-label="Threads"
  >
    <div class="flex items-center justify-between gap-2 px-3 pb-3">
      <div class="flex items-center gap-2 min-w-0">
        <span
          class="inline-block h-2.5 w-2.5 shrink-0 rounded-full {sseConnected
            ? 'bg-teal-400 shadow-[0_0_8px_rgba(45,212,191,0.7)]'
            : 'bg-amber-400'}"
          title={sseConnected ? 'Connected' : 'Reconnecting'}
        ></span>
        <span class="truncate text-sm font-semibold tracking-tight text-slate-100">Meridian</span>
      </div>
      <button
        type="button"
        class="touch-target rounded-lg border border-slate-700/80 bg-slate-800/60 px-3 text-xs font-medium text-teal-200 hover:border-teal-400/60"
        onclick={handleNewThread}
      >
        + New
      </button>
    </div>

    <!-- Desktop & Drawer Primary Workspace Tabs (Chat | Inbox | Work | Atlas) -->
    <nav class="grid grid-cols-4 gap-1 px-2 pb-3" aria-label="Workspace sections">
      <button
        type="button"
        data-testid="sidebar-tab-chat"
        class="touch-target flex flex-col items-center justify-center rounded-xl border px-1 text-[11px] font-medium transition {activeTab === 'chat'
          ? 'border-teal-400/60 bg-teal-500/15 text-teal-100'
          : 'border-slate-800 bg-slate-900/50 text-slate-300 hover:border-slate-700'}"
        onclick={() => switchTab('chat')}
      >
        <span>Chat</span>
      </button>
      <button
        type="button"
        data-testid="sidebar-tab-inbox"
        class="touch-target relative flex flex-col items-center justify-center rounded-xl border px-1 text-[11px] font-medium transition {activeTab === 'inbox'
          ? 'border-teal-400/60 bg-teal-500/15 text-teal-100'
          : 'border-slate-800 bg-slate-900/50 text-slate-300 hover:border-slate-700'}"
        onclick={() => switchTab('inbox')}
      >
        <span>Inbox</span>
        {#if totalInboxBadgeCount > 0}
          <span
            data-testid="inbox-badge-count"
            class="mt-0.5 rounded-full bg-amber-400 px-1.5 text-[10px] font-bold text-slate-950"
          >
            {totalInboxBadgeCount}
          </span>
        {/if}
      </button>
      <button
        type="button"
        data-testid="sidebar-tab-work"
        class="touch-target relative flex flex-col items-center justify-center rounded-xl border px-1 text-[11px] font-medium transition {activeTab === 'work'
          ? 'border-teal-400/60 bg-teal-500/15 text-teal-100'
          : 'border-slate-800 bg-slate-900/50 text-slate-300 hover:border-slate-700'}"
        onclick={() => switchTab('work')}
      >
        <span>Work</span>
        {#if activeWorkCount > 0}
          <span
            data-testid="work-badge-count"
            class="mt-0.5 rounded-full bg-sky-400 px-1.5 text-[10px] font-bold text-slate-950"
          >
            {activeWorkCount}
          </span>
        {/if}
      </button>
      <button
        type="button"
        data-testid="sidebar-tab-atlas"
        class="touch-target relative flex flex-col items-center justify-center rounded-xl border px-1 text-[11px] font-medium transition {activeTab === 'atlas'
          ? 'border-teal-400/60 bg-teal-500/15 text-teal-100'
          : 'border-slate-800 bg-slate-900/50 text-slate-300 hover:border-slate-700'}"
        onclick={() => switchTab('atlas')}
      >
        <span>Atlas</span>
        {#if pendingMemoryProposals > 0}
          <span
            data-testid="atlas-badge-count"
            class="mt-0.5 rounded-full bg-amber-400 px-1.5 text-[10px] font-bold text-slate-950"
          >
            {pendingMemoryProposals}
          </span>
        {/if}
      </button>
    </nav>

    <div class="flex-1 overflow-y-auto px-2 space-y-1">
      {#if threads.length === 0}
        <p class="px-2 py-4 text-xs text-slate-400">No threads yet. Start typing below.</p>
      {/if}
      {#each threads as t (t.thread_id)}
        <div
          class="group flex items-center gap-1 rounded-xl px-2 transition {activeTab === 'chat' &&
          t.thread_id === activeThreadId
            ? 'bg-teal-500/15 text-teal-100 ring-1 ring-teal-400/30'
            : 'text-slate-300 hover:bg-white/[0.04]'}"
        >
          <button
            type="button"
            class="touch-target flex min-w-0 flex-1 items-center gap-2 py-2 text-left text-sm"
            onclick={() => {
              activeTab = 'chat';
              void selectThread(t.thread_id);
            }}
          >
            <span class="truncate">{t.title}</span>
          </button>
          <button
            type="button"
            class="touch-target shrink-0 rounded-lg px-2 text-xs text-slate-500 hover:text-rose-300 md:opacity-0 md:group-hover:opacity-100"
            title="Archive thread"
            aria-label="Archive thread"
            onclick={(ev) => handleArchive(t.thread_id, ev)}
          >
            ✕
          </button>
        </div>
      {/each}
    </div>

    <div class="border-t border-slate-800/80 px-3 pt-2.5 text-[11px] text-slate-400">
      <div>Sprint 4 · Artifacts, Provenance &amp; Evals</div>
      <div class="text-slate-500">Sandboxed frames · admitter excluded</div>
    </div>
  </aside>

  <!-- Main Workspace Column -->
  <div class="chat-column">
    <header class="app-header" data-testid="app-header">
      <button
        type="button"
        data-testid="header-drawer-btn"
        class="touch-target flex shrink-0 items-center justify-center rounded-xl border border-slate-800 bg-slate-900/70 text-slate-200 md:hidden"
        aria-label="Open threads"
        onclick={() => {
          headerMenuOpen = false;
          sidebarOpen = true;
        }}
      >
        ☰
      </button>

      <div class="min-w-0 flex-1" data-testid="header-title-wrap">
        {#if activeTab === 'chat'}
          <div class="truncate text-sm font-semibold text-slate-100" data-testid="header-title">
            {activeThread?.title ?? 'Meridian'}
          </div>
          <div class="flex items-center gap-1.5 text-[11px] text-slate-400">
            <span class="truncate">
              {health?.mcp_read_only ? 'Read-only' : 'Draft-before-send'} · {harnessLabel(selectedHarness)}
            </span>
            {#if !sseConnected}
              <span class="shrink-0 text-amber-300">· reconnecting</span>
            {/if}
          </div>
        {:else if activeTab === 'inbox'}
          <div class="truncate text-sm font-semibold text-slate-100" data-testid="header-title">
            Inbox · Approvals &amp; Outbox
          </div>
          <div class="truncate text-[11px] text-slate-400">
            BLAKE3 payload-bound · {pendingApprovalCount} pending
          </div>
        {:else if activeTab === 'work'}
          <div class="truncate text-sm font-semibold text-slate-100" data-testid="header-title">
            Work · Dynamic Task DAG
          </div>
          <div class="truncate text-[11px] text-slate-400">
            {activeWorkCount} active · isolated agy/pi workers
          </div>
        {:else}
          <div class="truncate text-sm font-semibold text-slate-100" data-testid="header-title">
            Atlas · Memory, Timing &amp; Tools
          </div>
          <div class="truncate text-[11px] text-slate-400">
            Bi-temporal graph · 100ms wheel · {pendingMemoryProposals} proposals
          </div>
        {/if}
      </div>

      {#if activeTab === 'chat'}
        <label class="sr-only" for="harness-select">Chat backend</label>
        <select
          id="harness-select"
          class="mobile-safe-input touch-target hidden sm:block rounded-xl border border-slate-700/80 bg-[#121721] px-2 text-slate-200"
          bind:value={selectedHarness}
          aria-label="Chat backend"
        >
          <option value="agy_stream_json">agy</option>
          <option value="pi_json">pi</option>
          <option value="pi_rpc">pi-rpc</option>
          {#if health?.available_harnesses.includes('mock')}
            <option value="mock">mock</option>
          {/if}
        </select>
      {:else}
        <button
          type="button"
          data-testid="header-refresh-btn"
          class="touch-target hidden sm:inline-flex shrink-0 items-center justify-center rounded-xl border border-slate-700/80 bg-[#121721] px-2.5 text-xs font-medium text-slate-200 hover:border-teal-400/60"
          onclick={refreshActiveTab}
        >
          Refresh
        </button>
      {/if}

      <button
        type="button"
        data-testid="inspector-toggle-btn"
        class="touch-target shrink-0 rounded-xl border px-2.5 text-xs font-medium transition {inspectorOpen
          ? 'border-teal-400/70 bg-teal-500/15 text-teal-100'
          : 'border-slate-700/80 bg-[#121721] text-slate-200 hover:border-teal-400/60'}"
        onclick={() => {
          headerMenuOpen = false;
          inspectorOpen = !inspectorOpen;
        }}
      >
        Inspect{#if threadArtifacts.length > 0} ({threadArtifacts.length}){/if}
      </button>

      <button
        type="button"
        data-testid="header-mcp-btn"
        class="touch-target hidden sm:inline-flex shrink-0 items-center justify-center rounded-xl border border-slate-700/80 bg-[#121721] px-2.5 text-xs font-medium text-teal-200 hover:border-teal-400/60"
        onclick={() => (mcpOpen = true)}
      >
        MCP
      </button>

      <button
        type="button"
        data-testid="header-new-thread-btn"
        class="touch-target hidden sm:inline-flex shrink-0 items-center justify-center rounded-xl border border-slate-700/80 bg-[#121721] px-2.5 text-base font-medium text-slate-100 hover:border-teal-400/60"
        aria-label="New thread"
        onclick={handleNewThread}
      >
        +
      </button>

      <button
        type="button"
        data-testid="header-overflow-btn"
        class="touch-target inline-flex sm:hidden shrink-0 items-center justify-center rounded-xl border px-2 text-base font-semibold transition {headerMenuOpen
          ? 'border-teal-400/70 bg-teal-500/15 text-teal-100'
          : 'border-slate-700/80 bg-[#121721] text-slate-200 hover:border-teal-400/60'}"
        aria-label="More header actions"
        aria-haspopup="true"
        aria-expanded={headerMenuOpen}
        onclick={() => (headerMenuOpen = !headerMenuOpen)}
      >
        ⋯
      </button>
    </header>

    <main
      class="message-scroll relative"
      bind:this={scrollEl}
      onscroll={onScrollMessages}
      data-testid="message-scroll"
    >
      {#if notificationToast}
        <div class="mx-auto mt-3 w-full max-w-3xl">
          <div
            class="flex items-center justify-between gap-2 rounded-xl border border-teal-500/40 bg-teal-500/10 px-3 py-2 text-xs text-teal-100"
            role="status"
          >
            <button
              type="button"
              class="min-w-0 flex-1 text-left"
              onclick={() => {
                if (notificationToast?.route) {
                  navigateToRoute(notificationToast.route);
                }
                notificationToast = null;
              }}
            >
              <div class="font-semibold">{notificationToast.title}</div>
              <div class="truncate text-teal-200/90">{notificationToast.body}</div>
            </button>
            <button
              type="button"
              class="touch-target shrink-0 px-2 text-teal-200"
              aria-label="Dismiss notification"
              onclick={() => (notificationToast = null)}
            >
              ✕
            </button>
          </div>
        </div>
      {/if}

      {#if activeTab === 'inbox'}
        <InboxView
          {approvals}
          {leases}
          notifications={inboxNotifications}
          {reflectorProposals}
          {highlightedIntentId}
          vapidPublicKey={health?.vapid_public_key ?? ''}
          {webauthnEnrolled}
          onRefresh={refreshInbox}
          onRefreshReflector={refreshReflectorProposals}
          onInspectProvenance={(id) => void openProvenanceFor(id)}
          onPasskeyEnrolled={() => {
            webauthnEnrolled = true;
          }}
        />
      {:else if activeTab === 'work'}
        <WorkView
          nodes={workNodes}
          edges={workEdges}
          {criticVerdicts}
          turns={workTurns}
          limits={workLimits}
          onRefresh={refreshWork}
          onInspectProvenance={(id) => void openProvenanceFor(id)}
        />
      {:else if activeTab === 'atlas'}
        <AtlasView
          bind:this={atlasViewRef}
          {activeThreadId}
          onPendingProposalsChange={(count) => {
            pendingMemoryProposals = count;
          }}
          onThreadContextChanged={(ctx) => {
            threadContext = ctx;
            latestKvTelemetry = ctx.telemetry;
          }}
          onInspectProvenance={(id) => void openProvenanceFor(id)}
        />
      {:else}
        <div class="mx-auto flex w-full max-w-3xl flex-col gap-3 py-4">
          {#if latestKvTelemetry}
            <div
              data-testid="kv-cache-pill"
              class="flex flex-wrap items-center justify-between gap-2 rounded-xl border border-slate-800/80 bg-[#10151f]/90 px-3 py-1.5 text-[11px] text-slate-300"
            >
              <div class="flex flex-wrap items-center gap-x-2.5 gap-y-0.5 font-mono">
                <span class="font-semibold text-teal-300">
                  KV Cache {(latestKvTelemetry.cache_hit_ratio_bps / 100).toFixed(0)}%
                </span>
                <span class="text-slate-400">
                  T0:{latestKvTelemetry.tier0_tokens} T1:{latestKvTelemetry.tier1_tokens} T2:{latestKvTelemetry.tier2_tokens} T3:{latestKvTelemetry.tier3_tokens}
                </span>
                {#if threadContext}
                  <span class="text-slate-500">
                    tools:{threadContext.mounted_tools.length} · compact:{threadContext.compaction_nodes.length}
                  </span>
                {/if}
              </div>
              {#if activeThreadId}
                <button
                  type="button"
                  data-testid="chat-compact-btn"
                  class="touch-target rounded-lg border border-slate-700/80 bg-slate-900/70 px-3 text-xs font-medium text-slate-200 hover:border-teal-400/60"
                  onclick={() => void handleCompactChatThread()}
                >
                  Compact
                </button>
              {/if}
            </div>
          {/if}
          {#if bannerError}
            <div
              class="flex items-center justify-between gap-2 rounded-xl border border-rose-500/40 bg-rose-500/10 px-3 py-2 text-xs text-rose-200"
              role="alert"
            >
              <span class="min-w-0 flex-1 break-words">{bannerError}</span>
              <button
                type="button"
                class="touch-target shrink-0 px-2 text-rose-300"
                onclick={() => (bannerError = null)}
              >
                ✕
              </button>
            </div>
          {/if}

          {#if messages.length === 0 && !streamingText && orphanTraces.length === 0}
            <div class="my-8 rounded-2xl border border-slate-800/80 bg-[#111620]/80 p-5 text-center space-y-2">
              <div class="text-base font-semibold text-slate-100">Meridian Ready</div>
              <p class="text-sm text-slate-400">
                Local-first event-sourced assistant powered by <span class="font-mono text-teal-300">agy</span> / <span class="font-mono text-teal-300">pi</span> with draft-before-send <span class="font-mono text-slate-200">mcp-mux</span> tools and dynamic DAG workers.
              </p>
              <p class="text-xs text-slate-500">
                Tip: Ask a question directly, open <strong>MCP</strong>, or type <code class="font-mono text-slate-300">/mcp kubernetes pods_list</code>.
              </p>
            </div>
          {/if}

          {#each messages as msg (msg.message_id)}
            {#if msg.role === 'user'}
              <div class="flex justify-end">
                <div
                  class="max-w-[88%] rounded-2xl rounded-br-md border border-teal-500/25 bg-teal-500/12 px-3.5 py-2.5 text-[15px] leading-relaxed text-slate-100 break-words whitespace-pre-wrap"
                >
                  {msg.content_text}
                </div>
              </div>
            {:else}
              <article class="w-full max-w-full space-y-1.5">
                {#if (tracesByTurn.get(msg.turn_id) ?? []).length > 0}
                  <div class="space-y-1">
                    {#each tracesByTurn.get(msg.turn_id) ?? [] as tc (tc.call_id)}
                      <ToolTraceAccordion trace={tc} />
                    {/each}
                  </div>
                {/if}
                <div class="prose">
                  {@html renderMarkdown(msg.content_text)}
                </div>
                <div class="flex items-center gap-2 text-[11px] text-slate-500">
                  {#if msg.model}
                    <span class="font-mono">{msg.model}</span>
                  {/if}
                  {#if msg.harness_kind}
                    <span>· {harnessLabel(msg.harness_kind)}</span>
                  {/if}
                </div>
                <FeedbackBar
                  targetId={msg.message_id}
                  threadId={msg.thread_id}
                  turnId={msg.turn_id}
                  onInspectProvenance={(id) => void openProvenanceFor(id)}
                />
              </article>
            {/if}
          {/each}

          {#if threadArtifacts.length > 0}
            <div data-testid="chat-artifacts-inline" class="space-y-3 pt-1">
              <div class="flex items-center justify-between gap-2 text-[11px] font-semibold uppercase tracking-wide text-slate-400">
                <span>Thread Artifacts ({threadArtifacts.length})</span>
                <button
                  type="button"
                  data-testid="open-artifacts-drawer-btn"
                  class="touch-target rounded-xl border border-slate-700/80 bg-slate-900/70 px-3 text-xs font-medium normal-case text-teal-200 hover:border-teal-400/60"
                  onclick={() => openArtifactInspector(threadArtifacts[0]?.artifact_id)}
                >
                  Open in Inspector
                </button>
              </div>
              {#each threadArtifacts as art (art.artifact_id)}
                {#if art.card?.card_type === 'incident_card'}
                  <IncidentCard
                    card={art.card}
                    artifactId={art.artifact_id}
                    onInspectProvenance={(id) => void openProvenanceFor(id)}
                  />
                {:else if art.card?.card_type === 'diff_card'}
                  <DiffCard
                    card={art.card}
                    artifactId={art.artifact_id}
                    onInspectProvenance={(id) => void openProvenanceFor(id)}
                  />
                {:else if art.card?.card_type === 'table_card'}
                  <TableCard
                    card={art.card}
                    artifactId={art.artifact_id}
                    onInspectProvenance={(id) => void openProvenanceFor(id)}
                  />
                {:else if art.card?.card_type === 'decision_card'}
                  <DecisionCard
                    card={art.card}
                    artifactId={art.artifact_id}
                    onInspectProvenance={(id) => void openProvenanceFor(id)}
                    onSelectOption={(optId, label) =>
                      void handleDecisionOptionSelected(art.artifact_id, optId, label)}
                  />
                {:else if art.content || art.media_type.includes('html') || art.media_type.includes('svg')}
                  <div class="space-y-1.5">
                    <ArtifactFrame
                      artifactId={art.artifact_id}
                      title={art.title}
                      mediaType={art.media_type}
                      content={art.content}
                      casHash={art.cas_hash}
                      heightPx={260}
                    />
                    <div class="flex flex-wrap items-center gap-2">
                      <button
                        type="button"
                        class="touch-target rounded-xl border border-slate-700/80 bg-slate-900/70 px-3 text-xs font-medium text-slate-200 hover:border-teal-400/60"
                        onclick={() => openArtifactInspector(art.artifact_id)}
                      >
                        Expand in Drawer
                      </button>
                      <button
                        type="button"
                        class="touch-target rounded-xl border border-slate-700/80 bg-slate-900/70 px-3 text-xs font-medium text-teal-200 hover:border-teal-400/60"
                        onclick={() => void openProvenanceFor(art.artifact_id)}
                      >
                        Provenance
                      </button>
                    </div>
                  </div>
                {/if}
              {/each}
            </div>
          {/if}

          {#if orphanTraces.length > 0}
            <div class="space-y-1">
              {#each orphanTraces as tc (tc.call_id)}
                <ToolTraceAccordion trace={tc} />
              {/each}
            </div>
          {/if}

          {#if isTurnRunning}
            <article class="w-full max-w-full rounded-2xl border border-slate-800/80 bg-[#10151f] p-3.5 space-y-2">
              <div class="flex items-center gap-2 text-xs text-teal-300">
                <span class="h-2 w-2 rounded-full bg-teal-400 animate-pulse"></span>
                <span>Streaming via {harnessLabel(selectedHarness)}...</span>
              </div>
              {#if streamingThinking}
                <div class="rounded-lg border border-slate-800 bg-black/30 p-2 text-xs text-slate-400 font-mono whitespace-pre-wrap">
                  {streamingThinking}
                </div>
              {/if}
              {#if streamingText}
                <div class="prose">
                  {@html renderMarkdown(streamingText)}
                  <span class="streaming-cursor" aria-hidden="true"></span>
                </div>
              {:else}
                <div class="text-xs text-slate-400">
                  Waiting for first token<span class="streaming-cursor" aria-hidden="true"></span>
                </div>
              {/if}
            </article>
          {/if}
        </div>

        {#if !autoScroll}
          <button
            type="button"
            class="touch-target sticky bottom-3 left-1/2 -translate-x-1/2 rounded-full border border-teal-400/40 bg-[#0d121a]/95 px-4 text-xs font-medium text-teal-200 shadow-lg"
            onclick={() => {
              autoScroll = true;
              scrollToBottom(true);
            }}
          >
            Jump to bottom ↓
          </button>
        {/if}
      {/if}
    </main>

    <div class="bottom-dock">
      {#if activeTab === 'chat'}
        <footer class="composer-bar" data-testid="composer-bar">
          <form
            class="mx-auto flex w-full max-w-3xl items-end gap-2"
            onsubmit={(ev) => {
              ev.preventDefault();
              void handleSubmit();
            }}
          >
            <textarea
              bind:this={textareaEl}
              bind:value={composerText}
              oninput={autoResizeTextarea}
              onkeydown={handleKeydown}
              rows="1"
              placeholder={isTurnRunning
                ? 'Live steer or preempt running turn...'
                : 'Message Meridian...'}
              aria-label="Message Meridian"
              data-testid="composer-input"
              class="composer-input min-w-0 flex-1 resize-none rounded-2xl border border-slate-700/80 bg-[#121721] px-3.5 py-2.5 text-slate-100 placeholder-slate-400 focus:border-teal-400/70 focus:outline-none"
            ></textarea>

            {#if isTurnRunning}
              {#if composerText.trim()}
                <button
                  type="button"
                  data-testid="steer-button"
                  disabled={sending}
                  class="touch-target shrink-0 rounded-2xl border border-teal-400/60 bg-teal-500/20 px-3 text-xs font-semibold text-teal-200 hover:bg-teal-500/30"
                  onclick={() => void handleLiveSteer(false)}
                >
                  Steer
                </button>
                <button
                  type="button"
                  data-testid="preempt-button"
                  disabled={sending}
                  class="touch-target shrink-0 rounded-2xl border border-amber-500/60 bg-amber-500/20 px-3 text-xs font-semibold text-amber-200 hover:bg-amber-500/30"
                  onclick={() => void handleLiveSteer(true)}
                >
                  Preempt
                </button>
              {/if}
              <button
                type="button"
                data-testid="stop-button"
                class="touch-target shrink-0 rounded-2xl border border-rose-500/60 bg-rose-500/20 px-4 text-sm font-semibold text-rose-200 hover:bg-rose-500/30"
                onclick={handleStop}
              >
                Stop
              </button>
            {:else}
              <button
                type="submit"
                data-testid="send-button"
                disabled={sending || !composerText.trim()}
                class="touch-target shrink-0 rounded-2xl bg-teal-400 px-4 text-sm font-semibold text-slate-950 transition hover:bg-teal-300 disabled:opacity-40"
              >
                Send
              </button>
            {/if}
          </form>
        </footer>
      {/if}

      <!-- Mobile Bottom Tab Bar (auto-hidden when iOS software keyboard opens: data-kb-open="1") -->
      <nav class="bottom-tabs" data-testid="bottom-tabs" aria-label="Primary tabs">
        <button
          type="button"
          data-testid="tab-chat"
          class="touch-target flex items-center justify-center gap-1.5 rounded-xl text-xs font-semibold transition {activeTab === 'chat'
            ? 'bg-teal-500/15 text-teal-200 ring-1 ring-teal-400/40'
            : 'text-slate-400 hover:text-slate-200'}"
          aria-current={activeTab === 'chat' ? 'page' : undefined}
          onclick={() => switchTab('chat')}
        >
          <span>Chat</span>
        </button>

        <button
          type="button"
          data-testid="tab-inbox"
          class="touch-target flex items-center justify-center gap-1.5 rounded-xl text-xs font-semibold transition {activeTab === 'inbox'
            ? 'bg-teal-500/15 text-teal-200 ring-1 ring-teal-400/40'
            : 'text-slate-400 hover:text-slate-200'}"
          aria-current={activeTab === 'inbox' ? 'page' : undefined}
          onclick={() => switchTab('inbox')}
        >
          <span>Inbox</span>
          {#if totalInboxBadgeCount > 0}
            <span class="rounded-full bg-amber-400 px-1.5 py-0.5 text-[10px] font-bold leading-none text-slate-950">
              {totalInboxBadgeCount}
            </span>
          {/if}
        </button>

        <button
          type="button"
          data-testid="tab-work"
          class="touch-target flex items-center justify-center gap-1 rounded-xl px-1 text-xs font-semibold transition {activeTab === 'work'
            ? 'bg-teal-500/15 text-teal-200 ring-1 ring-teal-400/40'
            : 'text-slate-400 hover:text-slate-200'}"
          aria-current={activeTab === 'work' ? 'page' : undefined}
          onclick={() => switchTab('work')}
        >
          <span>Work</span>
          {#if activeWorkCount > 0}
            <span class="rounded-full bg-sky-400 px-1.5 py-0.5 text-[10px] font-bold leading-none text-slate-950">
              {activeWorkCount}
            </span>
          {/if}
        </button>

        <button
          type="button"
          data-testid="tab-atlas"
          class="touch-target flex items-center justify-center gap-1 rounded-xl px-1 text-xs font-semibold transition {activeTab === 'atlas'
            ? 'bg-teal-500/15 text-teal-200 ring-1 ring-teal-400/40'
            : 'text-slate-400 hover:text-slate-200'}"
          aria-current={activeTab === 'atlas' ? 'page' : undefined}
          onclick={() => switchTab('atlas')}
        >
          <span>Atlas</span>
          {#if pendingMemoryProposals > 0}
            <span class="rounded-full bg-amber-400 px-1.5 py-0.5 text-[10px] font-bold leading-none text-slate-950">
              {pendingMemoryProposals}
            </span>
          {/if}
        </button>
      </nav>
    </div>
  </div>

  <!-- Desktop Split-Pane / Mobile Full-Sheet Artifact & Provenance Inspector -->
  <InspectorDrawer
    open={inspectorOpen}
    mode={inspectorMode}
    artifacts={threadArtifacts.length > 0 ? threadArtifacts : artifacts}
    {selectedArtifactId}
    provenance={provenanceSlice}
    {provenanceLoading}
    {provenanceError}
    onClose={() => (inspectorOpen = false)}
    onModeChange={(m) => (inspectorMode = m)}
    onSelectArtifact={(id) => (selectedArtifactId = id)}
    onInspectProvenance={(id) => void openProvenanceFor(id)}
    onDecisionSelect={(aid, optId, label) => void handleDecisionOptionSelected(aid, optId, label)}
  />
</div>

{#if headerMenuOpen}
  <button
    type="button"
    data-testid="header-overflow-backdrop"
    class="fixed inset-0 z-30 bg-black/40 sm:hidden"
    aria-label="Close header actions"
    onclick={() => (headerMenuOpen = false)}
  ></button>
  <div
    data-testid="header-overflow-menu"
    role="dialog"
    aria-label="More header actions"
    class="fixed right-3 z-40 w-56 max-w-[calc(100vw-24px)] rounded-2xl border border-slate-700/80 bg-[#10151f] p-2 shadow-2xl space-y-1.5 sm:hidden"
    style="top: calc(var(--app-offset-top, 0px) + max(8px, env(safe-area-inset-top)) + 52px);"
  >
    {#if activeTab === 'chat'}
      <div class="px-1.5 py-1">
        <label class="mb-1 block text-[11px] font-medium text-slate-400" for="mobile-harness-select">
          Chat backend
        </label>
        <select
          id="mobile-harness-select"
          data-testid="mobile-harness-select"
          class="mobile-safe-input touch-target w-full rounded-xl border border-slate-700/80 bg-[#121721] px-2.5 text-slate-200"
          bind:value={selectedHarness}
          aria-label="Chat backend"
          onchange={() => (headerMenuOpen = false)}
        >
          <option value="agy_stream_json">agy</option>
          <option value="pi_json">pi</option>
          <option value="pi_rpc">pi-rpc</option>
          {#if health?.available_harnesses.includes('mock')}
            <option value="mock">mock</option>
          {/if}
        </select>
      </div>
    {:else}
      <button
        type="button"
        data-testid="mobile-header-refresh-btn"
        class="touch-target flex w-full items-center justify-between rounded-xl border border-slate-800 bg-slate-900/60 px-3 text-left text-xs font-medium text-slate-200 hover:border-teal-400/60"
        onclick={() => {
          headerMenuOpen = false;
          refreshActiveTab();
        }}
      >
        <span>Refresh</span>
        <span class="text-slate-400" aria-hidden="true">↻</span>
      </button>
    {/if}

    <button
      type="button"
      data-testid="mobile-header-mcp-btn"
      class="touch-target flex w-full items-center justify-between rounded-xl border border-slate-800 bg-slate-900/60 px-3 text-left text-xs font-medium text-teal-200 hover:border-teal-400/60"
      onclick={() => {
        headerMenuOpen = false;
        mcpOpen = true;
      }}
    >
      <span>MCP</span>
      <span class="text-[11px] text-slate-400">Connectors</span>
    </button>

    <button
      type="button"
      data-testid="mobile-header-new-thread-btn"
      class="touch-target flex w-full items-center justify-between rounded-xl border border-slate-800 bg-slate-900/60 px-3 text-left text-xs font-medium text-slate-100 hover:border-teal-400/60"
      onclick={() => {
        headerMenuOpen = false;
        void handleNewThread();
      }}
    >
      <span>New thread</span>
      <span class="text-base leading-none text-slate-300" aria-hidden="true">+</span>
    </button>
  </div>
{/if}

<McpDrawer
  open={mcpOpen}
  {activeThreadId}
  readOnlyMode={Boolean(health?.mcp_read_only)}
  onClose={() => (mcpOpen = false)}
  onToolExecuted={() => {
    if (activeThreadId) void selectThread(activeThreadId);
  }}
  onDraftStaged={(intentId) => {
    mcpOpen = false;
    navigateToRoute(`/inbox/approval/${intentId}`);
  }}
/>
