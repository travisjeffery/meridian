<script lang="ts">
  import { onMount, tick } from 'svelte';
  import {
    archiveThread,
    callMcpTool,
    cancelQueuedMessage,
    cancelTurn,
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
    renameThread,
    reportDesktopPresence,
    sendMessage,
    steerTurn,
    stopTurn,
    subscribeEventStream,
    synthesizeTts,
    uploadMedia,
    uploadVoiceMemo,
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
    MediaAttachment,
    NotificationCounts,
    NotificationRecord,
    OpenNotificationInChatResponse,
    OutboxIntentRecord,
    ProvenanceSlice,
    QueuedMessage,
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
  import ImageLightbox from './components/ImageLightbox.svelte';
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
  let editingThreadId = $state<string | null>(null);
  let editingThreadTitle = $state('');
  let renamingThread = $state(false);
  let messages = $state<ChatMessage[]>([]);
  let turns = $state<TurnSummary[]>([]);
  let toolCalls = $state<ToolCallTrace[]>([]);
  let queuedMessages = $state<QueuedMessage[]>([]);
  let backgroundedTurnIds = $state<string[]>([]);
  let cancellingBackground = $state(false);

  // Inbox state
  let approvals = $state<OutboxIntentRecord[]>([]);
  let leases = $state<CapabilityLeaseRecord[]>([]);
  let inboxNotifications = $state<NotificationRecord[]>([]);
  let autoClearedNotifications = $state<NotificationRecord[]>([]);
  let notificationCounts = $state<NotificationCounts>({
    active: 0,
    snoozed: 0,
    resolved: 0,
    dismissed: 0,
    auto_cleared: 0,
  });
  let alertFilter = $state<'active' | 'snoozed' | 'resolved'>('active');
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
  type ThemePref = 'system' | 'light' | 'dark';
  let themePref = $state<ThemePref>('system');
  const THEME_STORAGE_KEY = 'meridian-theme';

  function resolvedTheme(pref: ThemePref): 'light' | 'dark' {
    if (pref === 'light' || pref === 'dark') return pref;
    return window.matchMedia('(prefers-color-scheme: dark)').matches ? 'dark' : 'light';
  }

  function applyTheme(pref: ThemePref) {
    themePref = pref;
    const root = document.documentElement;
    if (pref === 'system') root.removeAttribute('data-theme');
    else root.setAttribute('data-theme', pref);
    try {
      if (pref === 'system') window.localStorage.removeItem(THEME_STORAGE_KEY);
      else window.localStorage.setItem(THEME_STORAGE_KEY, pref);
    } catch {
      // storage unavailable; theme still applies for this session
    }
    const color = resolvedTheme(pref) === 'dark' ? '#252523' : '#faf6ea';
    for (const meta of document.querySelectorAll('meta[name="theme-color"]')) {
      meta.removeAttribute('media');
      meta.setAttribute('content', color);
    }
  }

  function cycleTheme() {
    const order: ThemePref[] = ['system', 'light', 'dark'];
    applyTheme(order[(order.indexOf(themePref) + 1) % order.length]);
  }

  const themeLabel = $derived(
    themePref === 'system' ? 'System' : themePref === 'light' ? 'Light' : 'Dark',
  );
  let autoScroll = $state(true);

  let scrollEl: HTMLElement | undefined = $state();
  let textareaEl: HTMLTextAreaElement | undefined = $state();
  let photoInputEl: HTMLInputElement | undefined = $state();

  // Photo attachments + inbound voice recording + outbound TTS state
  interface PendingAttachment {
    localId: string;
    kind: 'image' | 'audio_in';
    name: string;
    previewUrl: string;
    status: 'uploading' | 'ready' | 'error';
    error?: string;
    media?: MediaAttachment;
  }

  const VOICE_REPLY_STORAGE_KEY = 'meridian.voiceReply';
  let pendingAttachments = $state<PendingAttachment[]>([]);
  let dragOverActive = $state(false);
  let dragDepth = 0;
  let lightboxSrc = $state<string | null>(null);
  let lightboxAlt = $state('Attached photo preview');

  let isRecording = $state(false);
  let voiceUploading = $state(false);
  let recordingSeconds = $state(0);
  let recordingTimerId: ReturnType<typeof setInterval> | null = null;
  let recordingStartedAtMs = 0;
  let mediaRecorder: MediaRecorder | null = null;
  let mediaStream: MediaStream | null = null;
  let recordedChunks: Blob[] = [];
  let recordingCancelled = false;

  let voiceReplyEnabled = $state(false);
  let voiceReplyTurns = new Set<string>();
  let autoSpokenMessages = new Set<string>();
  let ttsLoadingByMsg = $state<Record<string, boolean>>({});
  let ttsErrorByMsg = $state<Record<string, string>>({});
  let ttsAudioByMsg = $state<Record<string, MediaAttachment>>({});

  const readyPendingAttachments = $derived(
    pendingAttachments.filter((a) => a.status === 'ready' && Boolean(a.media)),
  );
  const hasUploadingAttachments = $derived(
    pendingAttachments.some((a) => a.status === 'uploading') || voiceUploading,
  );
  const canSendComposer = $derived(
    !sending &&
      !hasUploadingAttachments &&
      !isRecording &&
      (composerText.trim().length > 0 || readyPendingAttachments.length > 0),
  );

  const activeThread = $derived(threads.find((t) => t.thread_id === activeThreadId) ?? null);
  const activeTurnId = $derived(streamingTurnId ?? activeThread?.active_turn_id ?? null);
  const activeTurnRecord = $derived(
    activeTurnId ? turns.find((t) => t.turn_id === activeTurnId) ?? null : null,
  );
  const isTurnRunning = $derived(Boolean(activeTurnId));
  const isBackgroundTurn = $derived(
    Boolean(
      activeTurnId &&
        (activeTurnRecord?.backgrounded || backgroundedTurnIds.includes(activeTurnId)),
    ),
  );
  const isForegroundTurnRunning = $derived(isTurnRunning && !isBackgroundTurn);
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

  const assistantTurnIds = $derived(
    new Set(messages.filter((m) => m.role === 'assistant').map((m) => m.turn_id)),
  );

  const failedTurnById = $derived.by(() => {
    const map = new Map<string, TurnSummary>();
    for (const t of turns) {
      if (
        (t.state === 'failed' || t.state === 'budget_exhausted') &&
        !assistantTurnIds.has(t.turn_id)
      ) {
        map.set(t.turn_id, t);
      }
    }
    return map;
  });

  const threadArtifacts = $derived.by(() => {
    if (!activeThreadId) return artifacts;
    return artifacts.filter((a) => !a.thread_id || a.thread_id === activeThreadId);
  });

  const pendingReflectorCount = $derived(
    reflectorProposals.filter((p) => p.status === 'pending').length,
  );
  const totalInboxBadgeCount = $derived(
    pendingApprovalCount + pendingReflectorCount + notificationCounts.active,
  );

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

  async function refreshNotifications(nextFilter: 'active' | 'snoozed' | 'resolved' = alertFilter) {
    try {
      const res = await listNotifications(nextFilter);
      inboxNotifications = res.notifications;
      autoClearedNotifications = res.auto_cleared ?? [];
      notificationCounts = res.counts;
    } catch {
      // non-fatal if notifications endpoint unavailable
    }
  }

  async function handleAlertFilterChange(nextFilter: 'active' | 'snoozed' | 'resolved') {
    alertFilter = nextFilter;
    await refreshNotifications(nextFilter);
  }

  async function handleOpenAlertInChat(result: OpenNotificationInChatResponse) {
    activeTab = 'chat';
    await refreshThreadsAndSelect(result.thread_id);
    composerText = result.initial_message ?? '';
    void refreshNotifications(alertFilter);
    await tick();
    autoResizeTextarea();
    textareaEl?.focus();
  }

  async function refreshInbox() {
    try {
      const res = await listApprovals();
      approvals = res.approvals;
      leases = res.leases;
    } catch {
      // keep previous snapshot on transient failure
    }
    await refreshNotifications(alertFilter);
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
      queuedMessages = [];
      threadContext = null;
      latestKvTelemetry = null;
    }
  }

  async function selectThread(threadId: string, opts?: { preserveBanner?: boolean }) {
    activeThreadId = threadId;
    sidebarOpen = false;
    headerMenuOpen = false;
    if (!opts?.preserveBanner) {
      bannerError = null;
    }
    try {
      const detail = await getThreadDetail(threadId);
      messages = detail.messages;
      turns = detail.turns;
      toolCalls = detail.tool_calls;
      queuedMessages = detail.queued_messages ?? [];
      backgroundedTurnIds = detail.turns
        .filter((t) => t.backgrounded)
        .map((t) => t.turn_id);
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

  function startRenameThread(t: ThreadSummary, ev: MouseEvent) {
    ev.stopPropagation();
    editingThreadId = t.thread_id;
    editingThreadTitle = t.title;
  }

  function cancelRenameThread() {
    editingThreadId = null;
    editingThreadTitle = '';
  }

  async function submitRenameThread(threadId: string) {
    const trimmed = editingThreadTitle.trim();
    if (!trimmed || renamingThread) return;
    renamingThread = true;
    bannerError = null;
    try {
      const updated = await renameThread(threadId, trimmed);
      threads = threads.map((x) => (x.thread_id === updated.thread_id ? updated : x));
      editingThreadId = null;
      editingThreadTitle = '';
    } catch (e) {
      bannerError = e instanceof Error ? e.message : String(e);
    } finally {
      renamingThread = false;
    }
  }

  async function handleArchive(threadId: string, ev: MouseEvent) {
    ev.stopPropagation();
    if (editingThreadId === threadId) {
      cancelRenameThread();
    }
    try {
      await archiveThread(threadId);
      await refreshThreadsAndSelect();
    } catch (e) {
      bannerError = e instanceof Error ? e.message : String(e);
    }
  }

  function formatDuration(secsOrMs: number, isMs = false): string {
    const totalSecs = Math.max(0, Math.floor(isMs ? secsOrMs / 1000 : secsOrMs));
    const mins = Math.floor(totalSecs / 60);
    const secs = totalSecs % 60;
    return `${mins}:${String(secs).padStart(2, '0')}`;
  }

  function toggleVoiceReply() {
    voiceReplyEnabled = !voiceReplyEnabled;
    try {
      window.localStorage.setItem(VOICE_REPLY_STORAGE_KEY, voiceReplyEnabled ? '1' : '0');
    } catch {
      // ignore storage quota/privacy failures
    }
  }

  const imagesByMsg = $derived.by(() => {
    const map = new Map<string, MediaAttachment[]>();
    for (const msg of messages) {
      const imgs = (msg.attachments ?? []).filter((a) => a.kind === 'image');
      if (imgs.length > 0) map.set(msg.message_id, imgs);
    }
    return map;
  });

  const audiosByMsg = $derived.by(() => {
    const map = new Map<string, MediaAttachment[]>();
    for (const msg of messages) {
      const list: MediaAttachment[] = [];
      const seen = new Set<string>();
      for (const att of msg.attachments ?? []) {
        if (att.kind === 'audio_in' || att.kind === 'audio_out') {
          seen.add(att.media_id);
          list.push(att);
        }
      }
      const localTts = ttsAudioByMsg[msg.message_id];
      if (localTts && !seen.has(localTts.media_id)) {
        list.push(localTts);
      }
      if (list.length > 0) map.set(msg.message_id, list);
    }
    return map;
  });

  function openLightbox(src: string, alt = 'Attachment preview') {
    lightboxSrc = src;
    lightboxAlt = alt;
  }

  function closeLightbox() {
    lightboxSrc = null;
  }

  function clearPendingAttachments() {
    for (const item of pendingAttachments) {
      if (item.previewUrl.startsWith('blob:')) {
        URL.revokeObjectURL(item.previewUrl);
      }
    }
    pendingAttachments = [];
  }

  function removePendingAttachment(localId: string) {
    const found = pendingAttachments.find((a) => a.localId === localId);
    if (found?.previewUrl.startsWith('blob:')) {
      URL.revokeObjectURL(found.previewUrl);
    }
    pendingAttachments = pendingAttachments.filter((a) => a.localId !== localId);
  }

  async function uploadImageFiles(fileList: File[] | FileList) {
    const files = Array.from(fileList);
    const imageFiles = files.filter((f) => f.type.startsWith('image/'));
    if (imageFiles.length === 0) {
      if (files.length > 0) {
        bannerError = 'Only image files (PNG, JPEG, WebP, GIF) can be attached as photos.';
      }
      return;
    }
    bannerError = null;
    for (const file of imageFiles) {
      const localId = `att-${Date.now()}-${Math.random().toString(36).slice(2, 8)}`;
      const previewUrl = URL.createObjectURL(file);
      pendingAttachments = [
        ...pendingAttachments,
        {
          localId,
          kind: 'image',
          name: file.name || 'photo',
          previewUrl,
          status: 'uploading',
        },
      ];
      try {
        const uploaded = await uploadMedia(file, { threadId: activeThreadId });
        pendingAttachments = pendingAttachments.map((item) =>
          item.localId === localId
            ? { ...item, status: 'ready', media: uploaded }
            : item,
        );
      } catch (e) {
        const msg = e instanceof Error ? e.message : String(e);
        pendingAttachments = pendingAttachments.map((item) =>
          item.localId === localId
            ? { ...item, status: 'error', error: msg }
            : item,
        );
      }
    }
  }

  function handlePhotoInputChange(ev: Event) {
    const input = ev.currentTarget as HTMLInputElement;
    if (input.files && input.files.length > 0) {
      void uploadImageFiles(input.files);
    }
    input.value = '';
  }

  function handleComposerPaste(ev: ClipboardEvent) {
    const dt = ev.clipboardData;
    if (!dt) return;
    const files: File[] = [];
    if (dt.items) {
      for (const item of Array.from(dt.items)) {
        if (item.kind === 'file' && item.type.startsWith('image/')) {
          const f = item.getAsFile();
          if (f) files.push(f);
        }
      }
    }
    if (files.length === 0 && dt.files) {
      for (const f of Array.from(dt.files)) {
        if (f.type.startsWith('image/')) files.push(f);
      }
    }
    if (files.length > 0) {
      ev.preventDefault();
      void uploadImageFiles(files);
    }
  }

  function handleDragEnter(ev: DragEvent) {
    if (activeTab !== 'chat') return;
    if (ev.dataTransfer?.types?.includes('Files')) {
      ev.preventDefault();
      dragDepth += 1;
      dragOverActive = true;
    }
  }

  function handleDragOver(ev: DragEvent) {
    if (activeTab !== 'chat') return;
    if (ev.dataTransfer?.types?.includes('Files')) {
      ev.preventDefault();
      if (ev.dataTransfer) ev.dataTransfer.dropEffect = 'copy';
      dragOverActive = true;
    }
  }

  function handleDragLeave(ev: DragEvent) {
    if (activeTab !== 'chat') return;
    if (ev.dataTransfer?.types?.includes('Files')) {
      dragDepth = Math.max(0, dragDepth - 1);
      if (dragDepth === 0) dragOverActive = false;
    }
  }

  function handleDrop(ev: DragEvent) {
    if (activeTab !== 'chat') return;
    ev.preventDefault();
    dragDepth = 0;
    dragOverActive = false;
    const files = ev.dataTransfer?.files;
    if (files && files.length > 0) {
      void uploadImageFiles(files);
    }
  }

  function negotiateRecorderMimeType(): string | undefined {
    if (typeof MediaRecorder === 'undefined' || typeof MediaRecorder.isTypeSupported !== 'function') {
      return undefined;
    }
    const preferred = ['audio/webm;codecs=opus', 'audio/webm', 'audio/mp4'];
    for (const candidate of preferred) {
      try {
        if (MediaRecorder.isTypeSupported(candidate)) {
          return candidate;
        }
      } catch {
        // continue
      }
    }
    return undefined;
  }

  function releaseMicrophoneTracks() {
    if (recordingTimerId !== null) {
      clearInterval(recordingTimerId);
      recordingTimerId = null;
    }
    if (mediaStream) {
      for (const track of mediaStream.getTracks()) {
        try {
          track.stop();
        } catch {
          // ignore
        }
      }
      mediaStream = null;
    }
  }

  async function startVoiceRecording() {
    if (isRecording || voiceUploading) return;
    bannerError = null;
    if (!window.isSecureContext) {
      bannerError =
        'Microphone recording requires HTTPS (or localhost). Open Meridian over your HTTPS tailnet URL to record voice memos.';
      return;
    }
    if (!navigator.mediaDevices?.getUserMedia || typeof MediaRecorder === 'undefined') {
      bannerError = 'Voice recording (MediaRecorder / getUserMedia) is not supported in this browser.';
      return;
    }
    try {
      const stream = await navigator.mediaDevices.getUserMedia({ audio: true });
      mediaStream = stream;
      const negotiatedMime = negotiateRecorderMimeType();
      const recorder = negotiatedMime
        ? new MediaRecorder(stream, { mimeType: negotiatedMime })
        : new MediaRecorder(stream);

      mediaRecorder = recorder;
      recordedChunks = [];
      recordingCancelled = false;
      recordingSeconds = 0;
      recordingStartedAtMs = Date.now();
      isRecording = true;

      recorder.ondataavailable = (ev: BlobEvent) => {
        if (ev.data && ev.data.size > 0) {
          recordedChunks.push(ev.data);
        }
      };

      recorder.onerror = () => {
        isRecording = false;
        releaseMicrophoneTracks();
        bannerError = 'Audio recorder encountered an error.';
      };

      recorder.onstop = () => {
        const cancelled = recordingCancelled;
        const chunks = recordedChunks;
        const mimeType = recorder.mimeType || negotiatedMime || 'audio/webm';
        const elapsedMs = Math.max(100, Date.now() - recordingStartedAtMs);
        mediaRecorder = null;
        recordedChunks = [];
        isRecording = false;
        releaseMicrophoneTracks();

        if (cancelled) return;
        const blob = new Blob(chunks, { type: mimeType });
        if (blob.size === 0) {
          bannerError = 'Recorded voice memo was empty.';
          return;
        }
        void handleVoiceMemoUploaded(blob, elapsedMs);
      };

      recordingTimerId = setInterval(() => {
        recordingSeconds += 1;
      }, 1000);

      recorder.start();
    } catch (e) {
      releaseMicrophoneTracks();
      isRecording = false;
      const errMsg = e instanceof Error ? e.message : String(e);
      bannerError = `Microphone access denied or unavailable: ${errMsg}`;
    }
  }

  function cancelVoiceRecording() {
    recordingCancelled = true;
    if (mediaRecorder && mediaRecorder.state !== 'inactive') {
      try {
        mediaRecorder.stop();
      } catch {
        releaseMicrophoneTracks();
        isRecording = false;
      }
    } else {
      releaseMicrophoneTracks();
      isRecording = false;
    }
    recordingSeconds = 0;
  }

  function stopVoiceRecording() {
    recordingCancelled = false;
    if (mediaRecorder && mediaRecorder.state !== 'inactive') {
      mediaRecorder.stop();
    } else {
      releaseMicrophoneTracks();
      isRecording = false;
    }
  }

  async function handleVoiceMemoUploaded(blob: Blob, durationMs: number) {
    voiceUploading = true;
    bannerError = null;
    try {
      const uploaded = await uploadVoiceMemo(blob, {
        threadId: activeThreadId,
        durationMs,
      });

      const transcript = uploaded.transcript?.trim() ?? '';
      if (uploaded.transcript_status === 'ok' && transcript.length > 0 && !isTurnRunning) {
        let tid = activeThreadId;
        if (!tid) {
          const created = await createThread('New conversation', selectedHarness);
          threads = [created, ...threads];
          tid = created.thread_id;
          activeThreadId = tid;
        }
        const mediaIds = [
          ...readyPendingAttachments.map((a) => a.media!.media_id),
          uploaded.media_id,
        ];
        clearPendingAttachments();
        streamingText = '';
        streamingThinking = '';
        const res = await sendMessage(tid, transcript, selectedHarness, mediaIds);
        if (voiceReplyEnabled && res.turn_id) {
          voiceReplyTurns.add(res.turn_id);
        }
        if (res.turn_id) {
          streamingTurnId = res.turn_id;
        }
        await selectThread(tid);
        if (res.turn_id) {
          streamingTurnId = res.turn_id;
        }
        scrollToBottom(true);
      } else {
        // Transcription unavailable/failed: keep stored playable clip attached so user can
        // review/play it, type accompanying text, or send immediately as "[voice memo]".
        const reason =
          uploaded.detail ??
          uploaded.transcript_error ??
          'Transcript unavailable; you can type text or send the voice memo as-is.';
        const localId = `voice-${Date.now()}-${Math.random().toString(36).slice(2, 8)}`;
        pendingAttachments = [
          ...pendingAttachments,
          {
            localId,
            kind: 'audio_in',
            name: 'Voice memo',
            previewUrl: uploaded.url,
            status: 'ready',
            error: reason,
            media: uploaded,
          },
        ];
      }
    } catch (e) {
      bannerError = e instanceof Error ? e.message : String(e);
    } finally {
      voiceUploading = false;
    }
  }

  async function requestTtsForMessage(msg: ChatMessage) {
    if (ttsLoadingByMsg[msg.message_id]) return;
    ttsLoadingByMsg = { ...ttsLoadingByMsg, [msg.message_id]: true };
    const nextErrs = { ...ttsErrorByMsg };
    delete nextErrs[msg.message_id];
    ttsErrorByMsg = nextErrs;
    try {
      const clip = await synthesizeTts({ message_id: msg.message_id });
      ttsAudioByMsg = { ...ttsAudioByMsg, [msg.message_id]: clip };
      messages = messages.map((m) => {
        if (m.message_id !== msg.message_id) return m;
        const existing = m.attachments ?? [];
        if (existing.some((a) => a.media_id === clip.media_id)) return m;
        return { ...m, attachments: [...existing, clip] };
      });
    } catch (e) {
      const errMsg = e instanceof Error ? e.message : String(e);
      ttsErrorByMsg = { ...ttsErrorByMsg, [msg.message_id]: errMsg };
    } finally {
      ttsLoadingByMsg = { ...ttsLoadingByMsg, [msg.message_id]: false };
    }
  }

  async function handleSubmit() {
    const rawText = composerText.trim();
    const ready = readyPendingAttachments;
    if ((!rawText && ready.length === 0) || sending || hasUploadingAttachments) return;

    bannerError = null;

    // If a foreground turn is running, Enter / submit performs a live Soft Steer.
    // When a turn is running in the background, submit queues the message safely in order!
    if (isForegroundTurnRunning && activeThreadId) {
      await handleLiveSteer(false);
      return;
    }

    // Optional `/voice <prompt>` prefix forces an outbound TTS voice reply for this turn
    let wantVoiceForTurn = voiceReplyEnabled;
    let text = rawText;
    if (text === '/voice' || text.startsWith('/voice ')) {
      wantVoiceForTurn = true;
      text = text.slice(6).trim();
    }

    // If user sends a voice memo clip without typed text or transcript, supply "[voice memo]"
    const hasImage = ready.some((a) => a.kind === 'image');
    const hasAudio = ready.some((a) => a.kind === 'audio_in');
    if (!text && hasAudio && !hasImage) {
      text = '[voice memo]';
    }
    if (!text && !hasImage && !hasAudio) {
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
      if (ready.length === 0 && text.startsWith('/mcp ')) {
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
      if (ready.length === 0 && isQmSlashCommand(text)) {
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
        if (res.turn_id) {
          streamingTurnId = res.turn_id;
        }
        await selectThread(tid);
        scrollToBottom(true);
        return;
      }

      const mediaIds = ready.map((a) => a.media!.media_id);
      composerText = '';
      clearPendingAttachments();
      autoResizeTextarea();
      if (!isBackgroundTurn) {
        streamingText = '';
        streamingThinking = '';
      }

      const res = await sendMessage(tid, text, selectedHarness, mediaIds);
      if (res.queued) {
        notificationToast = {
          title: 'Message queued',
          body: `Queued #${res.queue_position ?? 1} — will run automatically once the background turn finishes.`,
        };
        await selectThread(tid, { preserveBanner: true });
        scrollToBottom(true);
      } else if (res.turn_id) {
        if (wantVoiceForTurn) {
          voiceReplyTurns.add(res.turn_id);
        }
        streamingTurnId = res.turn_id;
        await selectThread(tid);
        streamingTurnId = res.turn_id;
        scrollToBottom(true);
      }
    } catch (e) {
      bannerError = e instanceof Error ? e.message : String(e);
    } finally {
      sending = false;
    }
  }

  async function handleCancelBackgroundTurn() {
    if (!activeThreadId || !activeTurnId || cancellingBackground) return;
    cancellingBackground = true;
    bannerError = null;
    try {
      await cancelTurn(activeThreadId, activeTurnId, 'user_cancel_background');
    } catch (e) {
      bannerError = e instanceof Error ? e.message : String(e);
    } finally {
      cancellingBackground = false;
    }
  }

  async function handleCancelQueuedMessage(queueId: string) {
    if (!activeThreadId) return;
    bannerError = null;
    try {
      await cancelQueuedMessage(activeThreadId, queueId);
      queuedMessages = queuedMessages.filter((q) => q.queue_id !== queueId);
    } catch (e) {
      bannerError = e instanceof Error ? e.message : String(e);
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
            const shouldAutoSpeak =
              (voiceReplyEnabled || voiceReplyTurns.has(msg.turn_id)) &&
              !autoSpokenMessages.has(msg.message_id);
            if (shouldAutoSpeak) {
              autoSpokenMessages.add(msg.message_id);
              voiceReplyTurns.delete(msg.turn_id);
              void requestTtsForMessage(msg);
            }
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
              if (frame.turn_id) {
                backgroundedTurnIds = backgroundedTurnIds.filter((id) => id !== frame.turn_id);
              }
              streamingTurnId = null;
              streamingText = '';
              streamingThinking = '';
              const preserveBanner =
                frame.state === 'failed' || frame.state === 'budget_exhausted';
              if (frame.state === 'failed') {
                bannerError = `Turn failed: ${frame.reason || 'Unexpected harness error'}`;
              } else if (frame.state === 'budget_exhausted') {
                bannerError = `Turn stopped: ${frame.reason || 'Budget exhausted'}`;
              }
              void selectThread(frame.thread_id, { preserveBanner });
            } else if (frame.turn_id) {
              streamingTurnId = frame.turn_id;
            }
          }
          void refreshWork();
        }
        break;
      }
      case 'turn_backgrounded': {
        if (frame.turn_id) {
          if (!backgroundedTurnIds.includes(frame.turn_id)) {
            backgroundedTurnIds = [...backgroundedTurnIds, frame.turn_id];
          }
          turns = turns.map((t) =>
            t.turn_id === frame.turn_id ? { ...t, backgrounded: true } : t,
          );
          if (frame.thread_id === activeThreadId) {
            streamingTurnId = frame.turn_id;
            scrollToBottom();
          }
        }
        break;
      }
      case 'queue_updated': {
        if (frame.thread_id === activeThreadId && Array.isArray(frame.queued_messages)) {
          queuedMessages = frame.queued_messages;
        }
        break;
      }
      case 'queue_dispatched': {
        if (frame.thread_id === activeThreadId) {
          if (Array.isArray(frame.queued_messages)) {
            queuedMessages = frame.queued_messages;
          } else if (frame.queue_id) {
            queuedMessages = queuedMessages.filter((q) => q.queue_id !== frame.queue_id);
          }
          if (frame.turn_id) {
            streamingTurnId = frame.turn_id;
          }
          void selectThread(frame.thread_id, { preserveBanner: true });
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
        if (frame.notification?.title) {
          notificationToast = {
            title: frame.notification.title,
            body: frame.notification.body ?? '',
            route: frame.notification.route,
          };
        }
        void refreshNotifications(alertFilter);
        break;
      }
      case 'notification_updated': {
        void refreshNotifications(alertFilter);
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
    try {
      const savedTheme = window.localStorage.getItem(THEME_STORAGE_KEY);
      applyTheme(savedTheme === 'light' || savedTheme === 'dark' ? savedTheme : 'system');
    } catch {
      applyTheme('system');
    }
    const themeMedia = window.matchMedia('(prefers-color-scheme: dark)');
    const onThemeMedia = () => {
      if (themePref === 'system') applyTheme('system');
    };
    themeMedia.addEventListener('change', onThemeMedia);
    let streamHandle: { close: () => void } | null = null;

    try {
      voiceReplyEnabled = window.localStorage.getItem(VOICE_REPLY_STORAGE_KEY) === '1';
    } catch {
      voiceReplyEnabled = false;
    }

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
      themeMedia.removeEventListener('change', onThemeMedia);
      releaseMicrophoneTracks();
      clearPendingAttachments();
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
    class="sidebar-panel fixed inset-y-0 left-0 z-40 flex w-72 max-w-[82vw] flex-col border-r border-slate-800/80 bg-inset transition-transform duration-200 md:static md:translate-x-0 {sidebarOpen
      ? 'translate-x-0'
      : '-translate-x-full'}"
    aria-label="Threads"
  >
    <div class="flex items-center justify-between gap-2 px-3 pb-3">
      <div class="flex items-center gap-2 min-w-0">
        <span
          class="inline-block h-2.5 w-2.5 shrink-0 rounded-full {sseConnected
            ? 'bg-teal-400 shadow-[0_0_8px_var(--accent)]'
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
          data-testid="sidebar-thread-row"
          data-thread-id={t.thread_id}
          class="group flex items-center gap-1 rounded-xl px-2 transition {activeTab === 'chat' &&
          t.thread_id === activeThreadId
            ? 'bg-teal-500/15 text-teal-100 ring-1 ring-teal-400/30'
            : 'text-slate-300 hover:bg-white/[0.04]'}"
        >
          {#if editingThreadId === t.thread_id}
            <form
              class="flex min-w-0 flex-1 items-center gap-1 py-1"
              onsubmit={(ev) => {
                ev.preventDefault();
                void submitRenameThread(t.thread_id);
              }}
            >
              <input
                type="text"
                data-testid="rename-thread-input"
                aria-label="New thread title"
                maxlength="120"
                class="mobile-safe-input min-w-0 flex-1 rounded-lg border border-teal-400/50 bg-inset px-2 py-1 text-slate-100 outline-none"
                bind:value={editingThreadTitle}
                onkeydown={(ev) => {
                  if (ev.key === 'Escape') {
                    ev.preventDefault();
                    cancelRenameThread();
                  }
                }}
              />
              <button
                type="submit"
                data-testid="rename-thread-save"
                disabled={renamingThread || !editingThreadTitle.trim()}
                class="touch-target shrink-0 rounded-lg px-2 text-xs text-teal-300 hover:text-teal-200 disabled:opacity-40"
                title="Save title"
                aria-label="Save title"
              >
                ✓
              </button>
              <button
                type="button"
                data-testid="rename-thread-cancel"
                class="touch-target shrink-0 rounded-lg px-2 text-xs text-slate-400 hover:text-slate-200"
                title="Cancel rename"
                aria-label="Cancel rename"
                onclick={cancelRenameThread}
              >
                ✕
              </button>
            </form>
          {:else}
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
              data-testid="rename-thread-btn"
              class="touch-target shrink-0 rounded-lg px-1.5 text-xs text-slate-500 hover:text-teal-300 md:opacity-0 md:group-hover:opacity-100"
              title="Rename thread"
              aria-label="Rename thread"
              onclick={(ev) => startRenameThread(t, ev)}
            >
              ✎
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
          {/if}
        </div>
      {/each}
    </div>

    <div class="border-t border-slate-800/80 px-3 pt-2.5 text-[11px] text-slate-400">
      <div>Sprint 4 · Artifacts, Provenance &amp; Evals</div>
      <div class="text-slate-500">Sandboxed frames · admitter excluded</div>
    </div>
  </aside>

  <!-- Main Workspace Column -->
  <!-- svelte-ignore a11y_no_static_element_interactions -->
  <div
    class="chat-column relative {dragOverActive ? 'ring-2 ring-inset ring-teal-400/70' : ''}"
    ondragenter={handleDragEnter}
    ondragover={handleDragOver}
    ondragleave={handleDragLeave}
    ondrop={handleDrop}
  >
    {#if dragOverActive && activeTab === 'chat'}
      <div
        data-testid="drop-zone-overlay"
        class="pointer-events-none absolute inset-2 z-30 flex items-center justify-center rounded-2xl border-2 border-dashed border-teal-400/80 bg-teal-950/70 backdrop-blur-xs"
      >
        <div class="rounded-xl border border-teal-400/40 bg-inset/90 px-4 py-2 text-sm font-semibold text-teal-200">
          Drop photo(s) to attach
        </div>
      </div>
    {/if}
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
            {notificationCounts.active} decision{notificationCounts.active === 1 ? '' : 's'} · {pendingApprovalCount} approval{pendingApprovalCount === 1 ? '' : 's'} pending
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
          class="mobile-safe-input touch-target hidden sm:block rounded-xl border border-slate-700/80 bg-surface px-2 text-slate-200"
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
          class="touch-target hidden sm:inline-flex shrink-0 items-center justify-center rounded-xl border border-slate-700/80 bg-surface px-2.5 text-xs font-medium text-slate-200 hover:border-teal-400/60"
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
          : 'border-slate-700/80 bg-surface text-slate-200 hover:border-teal-400/60'}"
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
        class="touch-target hidden sm:inline-flex shrink-0 items-center justify-center rounded-xl border border-slate-700/80 bg-surface px-2.5 text-xs font-medium text-teal-200 hover:border-teal-400/60"
        onclick={() => (mcpOpen = true)}
      >
        MCP
      </button>

      <button
        type="button"
        data-testid="header-new-thread-btn"
        class="touch-target hidden sm:inline-flex shrink-0 items-center justify-center rounded-xl border border-slate-700/80 bg-surface px-2.5 text-base font-medium text-slate-100 hover:border-teal-400/60"
        aria-label="New thread"
        onclick={handleNewThread}
      >
        +
      </button>

      <button
        type="button"
        data-testid="theme-toggle-btn"
        class="theme-toggle touch-target hidden sm:inline-flex shrink-0 rounded-xl border border-slate-700/80 bg-surface px-2.5 text-xs font-medium text-slate-200 hover:border-teal-400/60"
        aria-label="Theme: {themeLabel}. Switch theme"
        title="Theme: {themeLabel}"
        onclick={cycleTheme}
      >
        <span aria-hidden="true">{themePref === 'dark' ? '☾' : themePref === 'light' ? '☀' : '◐'}</span>
        <span>{themeLabel}</span>
      </button>

      <button
        type="button"
        data-testid="header-overflow-btn"
        class="touch-target inline-flex sm:hidden shrink-0 items-center justify-center rounded-xl border px-2 text-base font-semibold transition {headerMenuOpen
          ? 'border-teal-400/70 bg-teal-500/15 text-teal-100'
          : 'border-slate-700/80 bg-surface text-slate-200 hover:border-teal-400/60'}"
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
          {autoClearedNotifications}
          {notificationCounts}
          {alertFilter}
          {reflectorProposals}
          {highlightedIntentId}
          vapidPublicKey={health?.vapid_public_key ?? ''}
          {webauthnEnrolled}
          onRefresh={refreshInbox}
          onAlertFilterChange={handleAlertFilterChange}
          onOpenAlertInChat={handleOpenAlertInChat}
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
              class="flex flex-wrap items-center justify-between gap-2 rounded-xl border border-slate-800/80 bg-raised/90 px-3 py-1.5 text-[11px] text-slate-300"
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
            <div class="my-8 rounded-2xl border border-slate-800/80 bg-elevated/80 p-5 text-center space-y-2">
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
                  class="max-w-[88%] space-y-2 rounded-2xl rounded-br-md border border-teal-500/25 bg-teal-500/12 px-3.5 py-2.5 text-[15px] leading-relaxed text-slate-100 break-words"
                >
                  {#if (imagesByMsg.get(msg.message_id) ?? []).length > 0}
                    <div class="flex flex-wrap gap-2" data-testid="message-image-grid">
                      {#each imagesByMsg.get(msg.message_id) ?? [] as img (img.media_id)}
                        <button
                          type="button"
                          data-testid="message-image-btn"
                          class="overflow-hidden rounded-xl border border-teal-400/30 bg-black/30 transition hover:border-teal-300/80"
                          aria-label="Expand attached image"
                          onclick={() => openLightbox(img.url, 'User attachment')}
                        >
                          <img
                            src={img.url}
                            alt="User attachment"
                            loading="lazy"
                            class="max-h-48 max-w-[220px] object-cover"
                          />
                        </button>
                      {/each}
                    </div>
                  {/if}
                  {#if (audiosByMsg.get(msg.message_id) ?? []).length > 0}
                    <div class="space-y-1.5" data-testid="user-audio-list">
                      {#each audiosByMsg.get(msg.message_id) ?? [] as aud (aud.media_id)}
                        <div class="rounded-xl border border-teal-500/30 bg-black/25 p-2 space-y-1">
                          <audio
                            controls
                            preload="metadata"
                            src={aud.url}
                            data-testid="message-audio-player"
                            class="h-9 w-full max-w-[260px]"
                          ></audio>
                          <div class="flex flex-wrap items-center gap-2 text-[11px] text-slate-300">
                            <span>Voice memo</span>
                            {#if typeof aud.duration_ms === 'number' && aud.duration_ms > 0}
                              <span class="font-mono text-slate-400">
                                {formatDuration(aud.duration_ms, true)}
                              </span>
                            {/if}
                            {#if aud.transcript_status === 'unavailable' || aud.transcript_status === 'failed'}
                              <span class="text-amber-300" data-testid="transcript-unavailable-note">
                                Transcript unavailable{#if aud.transcript_error || aud.detail}: {aud.transcript_error || aud.detail}{/if}
                              </span>
                            {/if}
                          </div>
                        </div>
                      {/each}
                    </div>
                  {/if}
                  {#if msg.content_text}
                    <div class="whitespace-pre-wrap">{msg.content_text}</div>
                  {/if}
                </div>
              </div>
              {#if failedTurnById.has(msg.turn_id)}
                <div
                  role="alert"
                  data-testid="turn-error-card"
                  class="w-full max-w-full rounded-2xl border border-rose-500/40 bg-rose-950/35 px-3.5 py-2.5 text-xs text-rose-200 space-y-1"
                >
                  <div class="font-semibold text-rose-100">
                    {failedTurnById.get(msg.turn_id)?.state === 'budget_exhausted'
                      ? 'Turn stopped (budget exhausted)'
                      : 'Turn failed'}
                  </div>
                  <div class="break-words text-rose-200/90">
                    {failedTurnById.get(msg.turn_id)?.reason ||
                      'The assistant could not complete this turn.'}
                  </div>
                </div>
              {/if}
            {:else if msg.role === 'system'}
              <div
                role="status"
                data-testid="system-notice-card"
                data-notice-model={msg.model ?? ''}
                class="w-full max-w-full rounded-2xl border border-amber-500/35 bg-amber-500/10 px-3.5 py-2.5 text-xs leading-relaxed text-amber-100 break-words"
              >
                <div class="flex items-center gap-2 font-semibold text-amber-200 mb-0.5">
                  <span class="h-2 w-2 shrink-0 rounded-full bg-amber-400"></span>
                  <span>
                    {#if msg.model === 'system:background_promoted'}
                      Running in background
                    {:else if msg.model === 'system:background_cancelled'}
                      Background turn cancelled
                    {:else if msg.model === 'system:background_failed'}
                      Background turn failed
                    {:else if msg.model === 'system:daemon_restart' || msg.model === 'system:daemon_restart_queue_cleared'}
                      Interrupted by daemon restart
                    {:else}
                      Meridian status
                    {/if}
                  </span>
                </div>
                <div class="whitespace-pre-wrap text-amber-100/95">{msg.content_text}</div>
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
                {#if (imagesByMsg.get(msg.message_id) ?? []).length > 0}
                  <div class="flex flex-wrap gap-2" data-testid="assistant-image-grid">
                    {#each imagesByMsg.get(msg.message_id) ?? [] as img (img.media_id)}
                      <button
                        type="button"
                        data-testid="message-image-btn"
                        class="overflow-hidden rounded-xl border border-slate-700/80 bg-black/30 transition hover:border-teal-400/70"
                        aria-label="Expand attached image"
                        onclick={() => openLightbox(img.url, 'Assistant attachment')}
                      >
                        <img
                          src={img.url}
                          alt="Assistant attachment"
                          loading="lazy"
                          class="max-h-56 max-w-[260px] object-cover"
                        />
                      </button>
                    {/each}
                  </div>
                {/if}
                <div class="prose">
                  {@html renderMarkdown(msg.content_text)}
                </div>
                {#if (audiosByMsg.get(msg.message_id) ?? []).length > 0}
                  <div class="space-y-1.5 pt-1" data-testid="assistant-audio-list">
                    {#each audiosByMsg.get(msg.message_id) ?? [] as aud (aud.media_id)}
                      <div class="inline-flex max-w-full flex-col gap-1 rounded-xl border border-teal-500/30 bg-raised px-3 py-2">
                        <div class="flex items-center gap-2 text-[11px] font-medium text-teal-200">
                          <span>Voice reply</span>
                          {#if typeof aud.duration_ms === 'number' && aud.duration_ms > 0}
                            <span class="font-mono text-slate-400">
                              {formatDuration(aud.duration_ms, true)}
                            </span>
                          {/if}
                        </div>
                        <audio
                          controls
                          preload="metadata"
                          src={aud.url}
                          data-testid="assistant-audio-player"
                          class="h-9 w-64 max-w-full"
                        ></audio>
                      </div>
                    {/each}
                  </div>
                {/if}
                {#if ttsErrorByMsg[msg.message_id]}
                  <div
                    data-testid="tts-inline-error"
                    role="alert"
                    class="rounded-xl border border-amber-500/40 bg-amber-500/10 px-3 py-1.5 text-xs text-amber-200 break-words"
                  >
                    Voice reply unavailable: {ttsErrorByMsg[msg.message_id]}
                  </div>
                {/if}
                <div class="flex flex-wrap items-center gap-2 text-[11px] text-slate-500">
                  {#if msg.model}
                    <span class="font-mono">{msg.model}</span>
                  {/if}
                  {#if msg.harness_kind}
                    <span>· {harnessLabel(msg.harness_kind)}</span>
                  {/if}
                  <button
                    type="button"
                    data-testid="speak-message-btn"
                    disabled={Boolean(ttsLoadingByMsg[msg.message_id])}
                    class="touch-target rounded-xl border border-slate-700/80 bg-slate-900/70 px-2.5 text-xs font-medium text-teal-200 transition hover:border-teal-400/60 disabled:opacity-50"
                    aria-label="Play or speak this response"
                    onclick={() => void requestTtsForMessage(msg)}
                  >
                    {#if ttsLoadingByMsg[msg.message_id]}
                      Speaking…
                    {:else}
                      Play / Speak
                    {/if}
                  </button>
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
            <article
              data-testid={isBackgroundTurn ? 'background-turn-card' : 'streaming-turn-card'}
              class="w-full max-w-full rounded-2xl border {isBackgroundTurn
                ? 'border-amber-500/40 bg-amber-500/8'
                : 'border-slate-800/80 bg-raised'} p-3.5 space-y-2"
            >
              <div class="flex flex-wrap items-center justify-between gap-2 text-xs">
                <div class="flex items-center gap-2 {isBackgroundTurn ? 'text-amber-200' : 'text-teal-300'}">
                  <span
                    class="h-2 w-2 rounded-full {isBackgroundTurn ? 'bg-amber-400' : 'bg-teal-400'} animate-pulse"
                  ></span>
                  <span>
                    {isBackgroundTurn
                      ? `Working in background via ${harnessLabel(selectedHarness)}...`
                      : `Streaming via ${harnessLabel(selectedHarness)}...`}
                  </span>
                </div>
                {#if isBackgroundTurn}
                  <button
                    type="button"
                    data-testid="cancel-background-turn-inline-btn"
                    disabled={cancellingBackground}
                    class="touch-target rounded-xl border border-rose-500/50 bg-rose-500/15 px-3 text-xs font-semibold text-rose-200 hover:bg-rose-500/25 disabled:opacity-40"
                    onclick={() => void handleCancelBackgroundTurn()}
                  >
                    {cancellingBackground ? 'Cancelling…' : 'Cancel'}
                  </button>
                {/if}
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
                  {isBackgroundTurn
                    ? 'Background work in progress — you can keep sending messages below'
                    : 'Waiting for first token'}<span class="streaming-cursor" aria-hidden="true"></span>
                </div>
              {/if}
            </article>
          {/if}
        </div>

        {#if !autoScroll}
          <button
            type="button"
            class="touch-target sticky bottom-3 left-1/2 -translate-x-1/2 rounded-full border border-teal-400/40 bg-surface/95 px-4 text-xs font-medium text-teal-200 shadow-lg"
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
          <!-- File input intentionally omits `capture` so iPhone Safari offers Photo Library, Take Photo, and Choose File -->
          <input
            bind:this={photoInputEl}
            type="file"
            accept="image/*"
            multiple
            class="hidden"
            data-testid="photo-file-input"
            onchange={handlePhotoInputChange}
          />

          <div class="mx-auto flex w-full max-w-3xl flex-col gap-1.5">
            {#if isBackgroundTurn}
              <div
                data-testid="background-turn-banner"
                role="status"
                class="flex flex-wrap items-center justify-between gap-2 rounded-2xl border border-amber-500/40 bg-amber-500/10 px-3 py-1.5 text-xs text-amber-100"
              >
                <div class="flex min-w-0 flex-1 items-center gap-2">
                  <span class="h-2 w-2 shrink-0 rounded-full bg-amber-400 animate-pulse"></span>
                  <span class="min-w-0 break-words">
                    Turn running in background — follow-up messages will queue automatically.
                  </span>
                </div>
                <button
                  type="button"
                  data-testid="cancel-background-turn-btn"
                  disabled={cancellingBackground}
                  class="touch-target shrink-0 rounded-xl border border-rose-500/60 bg-rose-500/20 px-3 text-xs font-semibold text-rose-200 hover:bg-rose-500/30 disabled:opacity-40"
                  onclick={() => void handleCancelBackgroundTurn()}
                >
                  {cancellingBackground ? 'Cancelling…' : 'Cancel background turn'}
                </button>
              </div>
            {/if}

            {#if queuedMessages.length > 0}
              <div
                data-testid="queued-messages-list"
                class="space-y-1 rounded-2xl border border-slate-700/80 bg-raised/90 px-3 py-2 text-xs text-slate-200"
              >
                <div class="text-[11px] font-semibold text-slate-400">
                  Queued ({queuedMessages.length}) — runs in order when current turn finishes
                </div>
                {#each queuedMessages as q, idx (q.queue_id)}
                  <div
                    data-testid="queued-message-item"
                    data-queue-id={q.queue_id}
                    class="flex items-center justify-between gap-2 rounded-xl border border-slate-800/80 bg-surface/80 px-2.5 py-1.5"
                  >
                    <div class="min-w-0 flex-1 truncate text-slate-200">
                      <span class="mr-1.5 font-mono text-[11px] text-amber-300">#{idx + 1}</span>
                      <span>{q.text}</span>
                    </div>
                    <button
                      type="button"
                      data-testid="cancel-queued-msg-btn"
                      class="touch-target shrink-0 rounded-lg px-2 text-xs text-slate-400 hover:text-rose-300"
                      aria-label="Cancel queued message"
                      onclick={() => void handleCancelQueuedMessage(q.queue_id)}
                    >
                      Cancel
                    </button>
                  </div>
                {/each}
              </div>
            {/if}

            {#if pendingAttachments.length > 0}
              <div
                data-testid="pending-attachments"
                class="flex flex-wrap items-center gap-2 pb-0.5"
              >
                {#each pendingAttachments as att (att.localId)}
                  <div
                    data-testid="attachment-chip"
                    class="flex max-w-full items-center gap-2 rounded-xl border px-2 py-1 text-xs {att.status === 'error'
                      ? 'border-rose-500/50 bg-rose-500/10 text-rose-200'
                      : 'border-slate-700/80 bg-surface text-slate-200'}"
                  >
                    {#if att.kind === 'image'}
                      <img
                        src={att.previewUrl}
                        alt={att.name}
                        class="h-10 w-10 shrink-0 rounded-lg object-cover"
                      />
                      <div class="min-w-0 max-w-[140px]">
                        <div class="truncate font-medium">{att.name}</div>
                        {#if att.status === 'uploading'}
                          <div class="text-[10px] text-teal-300" data-testid="attachment-uploading">
                            Uploading…
                          </div>
                        {:else if att.status === 'error'}
                          <div class="truncate text-[10px] text-rose-300" data-testid="attachment-error">
                            {att.error ?? 'Upload failed'}
                          </div>
                        {:else}
                          <div class="text-[10px] text-slate-400">Ready</div>
                        {/if}
                      </div>
                    {:else}
                      <div class="min-w-0 max-w-[230px] space-y-1">
                        <audio
                          controls
                          preload="metadata"
                          src={att.previewUrl}
                          data-testid="pending-voice-player"
                          class="h-8 w-full max-w-[220px]"
                        ></audio>
                        {#if att.error}
                          <div
                            class="text-[10px] text-amber-300 break-words"
                            data-testid="pending-transcript-unavailable"
                          >
                            Transcript unavailable: {att.error}
                          </div>
                        {/if}
                      </div>
                    {/if}
                    <button
                      type="button"
                      data-testid="attachment-chip-remove"
                      class="touch-target shrink-0 rounded-lg px-2 text-xs text-slate-400 hover:text-rose-300"
                      aria-label="Remove attachment"
                      onclick={() => removePendingAttachment(att.localId)}
                    >
                      ✕
                    </button>
                  </div>
                {/each}
              </div>
            {/if}

            {#if isRecording}
              <div
                data-testid="voice-recording-bar"
                class="flex flex-wrap items-center justify-between gap-2 rounded-2xl border border-rose-500/50 bg-rose-500/10 px-3 py-1.5 text-xs text-rose-100"
              >
                <div class="flex items-center gap-2">
                  <span class="h-2.5 w-2.5 rounded-full bg-rose-500 animate-pulse"></span>
                  <span class="font-semibold">Recording</span>
                  <span class="font-mono text-rose-200" data-testid="voice-record-timer">
                    {formatDuration(recordingSeconds)}
                  </span>
                </div>
                <div class="flex items-center gap-1.5">
                  <button
                    type="button"
                    data-testid="voice-cancel-btn"
                    class="touch-target rounded-xl border border-slate-700/80 bg-slate-900/70 px-3 text-xs font-medium text-slate-200 hover:border-slate-500"
                    onclick={cancelVoiceRecording}
                  >
                    Cancel
                  </button>
                  <button
                    type="button"
                    data-testid="voice-stop-btn"
                    class="touch-target rounded-xl bg-rose-500 px-3 text-xs font-semibold text-white hover:bg-rose-400"
                    onclick={stopVoiceRecording}
                  >
                    Stop &amp; Send
                  </button>
                </div>
              </div>
            {/if}

            <form
              class="flex w-full items-end gap-2"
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
                onpaste={handleComposerPaste}
                rows="1"
                placeholder={isForegroundTurnRunning
                  ? 'Live steer or preempt running turn...'
                  : isBackgroundTurn
                    ? 'Message Meridian (queues behind background turn)...'
                    : 'Message Meridian...'}
                aria-label="Message Meridian"
                data-testid="composer-input"
                class="composer-input min-w-0 flex-1 resize-none rounded-2xl border border-slate-700/80 bg-surface px-3.5 py-2.5 text-slate-100 placeholder-slate-400 focus:border-teal-400/70 focus:outline-none"
              ></textarea>

              {#if isForegroundTurnRunning}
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
                  disabled={!canSendComposer}
                  class="touch-target shrink-0 rounded-2xl bg-teal-400 px-4 text-sm font-semibold text-slate-950 transition hover:bg-teal-300 disabled:opacity-40"
                >
                  {isBackgroundTurn ? 'Queue' : 'Send'}
                </button>
              {/if}
            </form>

            <div class="flex flex-wrap items-center gap-1.5">
              <button
                type="button"
                data-testid="attach-photo-btn"
                disabled={sending || isRecording}
                class="touch-target inline-flex items-center gap-1.5 rounded-xl border border-slate-700/80 bg-surface px-2.5 text-xs font-medium text-slate-200 hover:border-teal-400/60 disabled:opacity-40"
                aria-label="Attach photo"
                onclick={() => photoInputEl?.click()}
              >
                <span>Photo</span>
              </button>

              <button
                type="button"
                data-testid="voice-record-btn"
                disabled={sending || voiceUploading}
                class="touch-target inline-flex items-center gap-1.5 rounded-xl border px-2.5 text-xs font-medium transition disabled:opacity-40 {isRecording
                  ? 'border-rose-500/70 bg-rose-500/20 text-rose-100'
                  : 'border-slate-700/80 bg-surface text-slate-200 hover:border-teal-400/60'}"
                aria-label={isRecording ? 'Stop recording voice memo' : 'Record voice memo'}
                onclick={() => (isRecording ? stopVoiceRecording() : void startVoiceRecording())}
              >
                <span>{#if voiceUploading}Uploading…{:else if isRecording}Stop{:else}Voice{/if}</span>
              </button>

              <button
                type="button"
                data-testid="voice-reply-toggle"
                aria-pressed={voiceReplyEnabled}
                class="touch-target inline-flex items-center gap-1.5 rounded-xl border px-2.5 text-xs font-medium transition {voiceReplyEnabled
                  ? 'border-teal-400/70 bg-teal-500/15 text-teal-100'
                  : 'border-slate-700/80 bg-surface text-slate-300 hover:border-teal-400/60'}"
                onclick={toggleVoiceReply}
              >
                <span>Voice reply: {voiceReplyEnabled ? 'On' : 'Off'}</span>
              </button>
            </div>
          </div>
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
    class="fixed right-3 z-40 w-56 max-w-[calc(100vw-24px)] rounded-2xl border border-slate-700/80 bg-raised p-2 shadow-2xl space-y-1.5 sm:hidden"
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
          class="mobile-safe-input touch-target w-full rounded-xl border border-slate-700/80 bg-surface px-2.5 text-slate-200"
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
      data-testid="mobile-theme-toggle-btn"
      class="touch-target flex w-full items-center justify-between rounded-xl border border-slate-800 bg-slate-900/60 px-3 text-left text-xs font-medium text-slate-200 hover:border-teal-400/60"
      aria-label="Theme: {themeLabel}. Switch theme"
      onclick={cycleTheme}
    >
      <span>Theme</span>
      <span class="text-[11px] text-slate-400">{themeLabel}</span>
    </button>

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

<ImageLightbox src={lightboxSrc} alt={lightboxAlt} onClose={closeLightbox} />
