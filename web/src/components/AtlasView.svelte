<script lang="ts">
  import { onMount } from 'svelte';
  import {
    approveMemoryProposal,
    compactThread,
    correctMemoryClaim,
    createCadence,
    createMemoryClaim,
    createWatch,
    deleteWatch,
    getMcpHealth,
    getMemoryGraph,
    getThreadContext,
    importMcpMemory,
    listCadences,
    listCatalogSkills,
    listMemoryProposals,
    listProactiveRuns,
    listSentinels,
    listWatches,
    loadThreadSkill,
    mountThreadTools,
    pinMemoryClaim,
    rejectMemoryProposal,
    runCadence,
    runMemoryConsolidation,
    runSentinel,
    searchCatalogTools,
    searchMemory,
    snoozeSentinel,
    toggleCadence,
    toggleSentinel,
  } from '../lib/api';
  import type {
    CadenceRecord,
    CatalogToolsResponse,
    EntityKind,
    McpHealthResponse,
    MemoryClaim,
    MemoryGraphSnapshot,
    MemoryProposal,
    MemorySearchHit,
    ProactiveRunRecord,
    SentinelRecord,
    SkillSummary,
    ThreadContextResponse,
    TimingWheelStats,
    WakeBudgetSnapshot,
    WatchKind,
    WatchRecord,
  } from '../lib/types';

  type AtlasSubTab = 'memory' | 'proactive' | 'watches' | 'tools' | 'mcp';

  interface Props {
    activeThreadId: string | null;
    pendingProposalCount?: number;
    onPendingProposalsChange?: (count: number) => void;
    onThreadContextChanged?: (ctx: ThreadContextResponse) => void;
    onInspectProvenance?: (targetId: string) => void;
  }

  let {
    activeThreadId,
    onPendingProposalsChange,
    onThreadContextChanged,
    onInspectProvenance,
  }: Props = $props();

  let subTab = $state<AtlasSubTab>('memory');
  let loading = $state(false);
  let busyKey = $state<string | null>(null);
  let feedback = $state<{ tone: 'ok' | 'err'; text: string } | null>(null);

  // Memory state
  let searchQuery = $state('');
  let asOfInput = $state('');
  let includeSuperseded = $state(false);
  let selectedEntityId = $state<string | null>(null);
  let searchHits = $state<MemorySearchHit[] | null>(null);
  let searchLatencyMs = $state<number | null>(null);
  let graphSnapshot = $state<MemoryGraphSnapshot | null>(null);
  let proposals = $state<MemoryProposal[]>([]);
  let showAddFact = $state(false);
  let newFactEntity = $state('');
  let newFactKind = $state<EntityKind>('concept');
  let newFactPredicate = $state('');
  let newFactContent = $state('');
  let newFactPinned = $state(true);
  let correctingClaimId = $state<string | null>(null);
  let correctionText = $state('');

  // Proactive state
  let cadences = $state<CadenceRecord[]>([]);
  let sentinels = $state<SentinelRecord[]>([]);
  let proactiveRuns = $state<ProactiveRunRecord[]>([]);
  let wheelStats = $state<TimingWheelStats | null>(null);
  let wakeBudget = $state<WakeBudgetSnapshot | null>(null);
  let showAddCadence = $state(false);
  let newCadenceName = $state('');
  let newCadenceCron = $state('0 9 * * 1-5');
  let newCadenceTz = $state('America/Toronto');
  let newCadenceObjective = $state('');

  // Progressive Tools & Skills state
  let toolSearch = $state('');
  let toolServerFilter = $state('');
  let catalogTools = $state<CatalogToolsResponse | null>(null);
  let catalogSkills = $state<SkillSummary[]>([]);
  let threadContext = $state<ThreadContextResponse | null>(null);

  // MCP Health state
  let mcpHealth = $state<McpHealthResponse | null>(null);

  // Watches state
  const WATCH_FOLLOW_UP_TRIGGER_OPTIONS = [
    'done',
    'failed',
    'needs_you',
    'canceled',
    'ci_passed',
    'ci_failed',
    'merged',
    'closed',
  ] as const;
  let watches = $state<WatchRecord[]>([]);
  let watchKindFilter = $state<WatchKind | ''>('');
  let watchStatusFilter = $state<'active' | 'all'>('active');
  let showAddWatch = $state(false);
  let newWatchKind = $state<WatchKind>('quartermaster');
  let newWatchTarget = $state('');
  let newWatchLabel = $state('');
  let newWatchLogPath = $state('');
  let newWatchFollowUpPrompt = $state('');
  let newWatchFollowUpOn = $state<string[]>(['done', 'failed', 'needs_you']);
  let newWatchFollowUpMaxRuns = $state<number>(1);

  const activeWatchCount = $derived(watches.filter((w) => w.status === 'active').length);

  const pendingProposals = $derived(proposals.filter((p) => p.status === 'pending'));

  const displayedClaims = $derived.by(
    (): Array<{ claim: MemoryClaim; hit?: MemorySearchHit }> => {
      if (searchHits !== null) {
        return searchHits
          .filter((h) => !selectedEntityId || h.claim.entity_id === selectedEntityId)
          .map((h) => ({ claim: h.claim, hit: h }));
      }
      const raw = graphSnapshot?.claims ?? [];
      return raw
        .filter((c) => !selectedEntityId || c.entity_id === selectedEntityId)
        .map((claim) => ({ claim }));
    },
  );

  // Compute clean circular SVG layout for entity graph (responsive viewBox 600x210)
  const graphLayout = $derived.by(() => {
    const entities = (graphSnapshot?.entities ?? []).slice(0, 10);
    const count = entities.length;
    const cx = 300;
    const cy = 105;
    const rx = count <= 2 ? 120 : 210;
    const ry = count <= 2 ? 0 : 68;
    const posById = new Map<string, { x: number; y: number; name: string; kind: EntityKind }>();
    const nodes = entities.map((e, i) => {
      let x: number;
      let y: number;
      if (count === 1) {
        x = cx;
        y = cy;
      } else if (count === 2) {
        x = i === 0 ? cx - rx : cx + rx;
        y = cy;
      } else {
        const angle = (Math.PI * 2 * i) / count - Math.PI / 2;
        x = Math.round(cx + rx * Math.cos(angle));
        y = Math.round(cy + ry * Math.sin(angle));
      }
      posById.set(e.entity_id, { x, y, name: e.canonical_name, kind: e.kind });
      return { entity: e, x, y };
    });
    const edges = (graphSnapshot?.edges ?? [])
      .map((edge) => {
        const from = posById.get(edge.from_entity_id);
        const to = posById.get(edge.to_entity_id);
        if (!from || !to) return null;
        return {
          edge,
          x1: from.x,
          y1: from.y,
          x2: to.x,
          y2: to.y,
          mx: Math.round((from.x + to.x) / 2),
          my: Math.round((from.y + to.y) / 2),
        };
      })
      .filter((x): x is NonNullable<typeof x> => x !== null);
    return { nodes, edges };
  });

  function parsedAsOfMs(): number | null {
    if (!asOfInput.trim()) return null;
    const ms = Date.parse(asOfInput);
    return Number.isFinite(ms) ? ms : null;
  }

  function formatTs(ms: number | null | undefined): string {
    if (!ms) return '—';
    try {
      return new Date(ms).toLocaleString(undefined, {
        month: 'short',
        day: 'numeric',
        hour: '2-digit',
        minute: '2-digit',
      });
    } catch {
      return String(ms);
    }
  }

  function formatSchedule(cadence: CadenceRecord): string {
    const s = cadence.spec.schedule;
    if (s.kind === 'cron') return `cron ${s.expr}`;
    if (s.kind === 'interval_secs') return `every ${s.secs}s`;
    return `once @ ${formatTs(s.at_ms)}`;
  }

  function tokenStatusTone(status: string): string {
    switch (status) {
      case 'healthy':
        return 'border-teal-500/40 bg-teal-500/15 text-teal-200';
      case 'expiring_soon':
      case 'not_configured':
        return 'border-amber-500/40 bg-amber-500/15 text-amber-200';
      default:
        return 'border-rose-500/40 bg-rose-500/15 text-rose-200';
    }
  }

  async function refreshMemoryData() {
    const asOf = parsedAsOfMs();
    const [graphRes, propRes] = await Promise.all([
      getMemoryGraph({
        asOfValidMs: asOf,
        asOfTxMs: asOf,
        includeSuperseded,
      }),
      listMemoryProposals(),
    ]);
    graphSnapshot = graphRes.snapshot;
    proposals = propRes.proposals;
    onPendingProposalsChange?.(propRes.pending_count);
    if (searchQuery.trim()) {
      const searchRes = await searchMemory({
        q: searchQuery.trim(),
        asOfValidMs: asOf,
        asOfTxMs: asOf,
        limit: 20,
      });
      searchHits = searchRes.hits;
      searchLatencyMs = searchRes.latency_ms;
    } else {
      searchHits = null;
      searchLatencyMs = null;
    }
  }

  async function refreshProactiveData() {
    const [cadRes, sentRes, runsRes] = await Promise.all([
      listCadences(),
      listSentinels(),
      listProactiveRuns(),
    ]);
    cadences = cadRes.cadences;
    sentinels = sentRes.sentinels;
    proactiveRuns = runsRes.runs;
    wheelStats = runsRes.wheel ?? cadRes.wheel;
    wakeBudget = runsRes.wake_budget ?? cadRes.wake_budget;
  }

  async function refreshToolsData() {
    const [toolsRes, skillsRes, ctxRes] = await Promise.all([
      searchCatalogTools({
        q: toolSearch.trim() || undefined,
        server: toolServerFilter || undefined,
        threadId: activeThreadId,
      }),
      listCatalogSkills(activeThreadId),
      activeThreadId ? getThreadContext(activeThreadId).catch(() => null) : Promise.resolve(null),
    ]);
    catalogTools = toolsRes;
    catalogSkills = skillsRes;
    threadContext = ctxRes;
    if (ctxRes) onThreadContextChanged?.(ctxRes);
  }

  async function refreshMcpHealthData() {
    mcpHealth = await getMcpHealth();
  }

  async function refreshWatchesData() {
    const res = await listWatches({
      kind: watchKindFilter || undefined,
      status: watchStatusFilter,
    });
    watches = res.watches ?? [];
  }

  function watchTargetPlaceholder(kind: WatchKind): string {
    switch (kind) {
      case 'quartermaster':
        return 'Task ID (e.g. t-abc123)';
      case 'systemd_unit':
        return 'Unit name (e.g. nightly-build.service)';
      case 'meridian_run':
        return 'turn:<ULID> or node:<ULID>';
      case 'github_pr':
        return 'owner/repo#number or PR URL';
    }
  }

  function watchStateBadgeTone(state: string): string {
    switch (state) {
      case 'succeeded':
      case 'ci_passed':
      case 'merged':
        return 'border-teal-500/40 bg-teal-500/15 text-teal-200';
      case 'needs_attention':
      case 'ci_failed':
        return 'border-amber-500/40 bg-amber-500/15 text-amber-200';
      case 'failed':
        return 'border-rose-500/40 bg-rose-500/15 text-rose-200';
      case 'running':
        return 'border-sky-500/40 bg-sky-500/15 text-sky-200';
      default:
        return 'border-slate-700 bg-slate-800 text-slate-300';
    }
  }

  function toggleWatchFollowUpTrigger(trigger: string) {
    if (newWatchFollowUpOn.includes(trigger)) {
      newWatchFollowUpOn = newWatchFollowUpOn.filter((t) => t !== trigger);
    } else {
      newWatchFollowUpOn = [...newWatchFollowUpOn, trigger];
    }
  }

  async function handleAddWatch() {
    if (!newWatchTarget.trim()) return;
    busyKey = 'add-watch';
    feedback = null;
    try {
      const options: Record<string, unknown> = {};
      if (newWatchKind === 'systemd_unit' && newWatchLogPath.trim()) {
        options.log_path = newWatchLogPath.trim();
      }
      const trimmedFollowUp = newWatchFollowUpPrompt.trim();
      const res = await createWatch({
        kind: newWatchKind,
        target: newWatchTarget.trim(),
        thread_id: activeThreadId,
        label: newWatchLabel.trim() || undefined,
        options,
        ...(trimmedFollowUp
          ? {
              follow_up_prompt: trimmedFollowUp,
              follow_up_on:
                newWatchFollowUpOn.length > 0
                  ? newWatchFollowUpOn
                  : ['done', 'failed', 'needs_you'],
              follow_up_max_runs: newWatchFollowUpMaxRuns,
            }
          : {}),
      });
      newWatchTarget = '';
      newWatchLabel = '';
      newWatchLogPath = '';
      newWatchFollowUpPrompt = '';
      newWatchFollowUpOn = ['done', 'failed', 'needs_you'];
      newWatchFollowUpMaxRuns = 1;
      showAddWatch = false;
      feedback = {
        tone: 'ok',
        text: res.created
          ? `Registered ${res.watch.kind} watch for ${res.watch.target}.`
          : `Already watching ${res.watch.kind} ${res.watch.target}.`,
      };
      await refreshWatchesData();
    } catch (e) {
      feedback = { tone: 'err', text: e instanceof Error ? e.message : String(e) };
    } finally {
      busyKey = null;
    }
  }

  async function handleCancelWatch(watch: WatchRecord) {
    busyKey = `watch-cancel:${watch.watch_id}`;
    feedback = null;
    try {
      await deleteWatch(watch.watch_id);
      feedback = { tone: 'ok', text: `Canceled watch for ${watch.target}.` };
      await refreshWatchesData();
    } catch (e) {
      feedback = { tone: 'err', text: e instanceof Error ? e.message : String(e) };
    } finally {
      busyKey = null;
    }
  }

  export async function refreshActiveSubTab() {
    loading = true;
    try {
      if (subTab === 'memory') await refreshMemoryData();
      else if (subTab === 'proactive') await refreshProactiveData();
      else if (subTab === 'watches') await refreshWatchesData();
      else if (subTab === 'tools') await refreshToolsData();
      else await refreshMcpHealthData();
    } catch (e) {
      feedback = { tone: 'err', text: e instanceof Error ? e.message : String(e) };
    } finally {
      loading = false;
    }
  }

  async function switchSubTab(next: AtlasSubTab) {
    subTab = next;
    feedback = null;
    await refreshActiveSubTab();
  }

  async function handleMemorySearch() {
    busyKey = 'search';
    feedback = null;
    try {
      await refreshMemoryData();
    } catch (e) {
      feedback = { tone: 'err', text: e instanceof Error ? e.message : String(e) };
    } finally {
      busyKey = null;
    }
  }

  async function handleAddFact() {
    if (!newFactEntity.trim() || !newFactPredicate.trim() || !newFactContent.trim()) return;
    busyKey = 'add-fact';
    feedback = null;
    try {
      await createMemoryClaim({
        entity_name: newFactEntity.trim(),
        entity_kind: newFactKind,
        predicate: newFactPredicate.trim(),
        content_text: newFactContent.trim(),
        pinned: newFactPinned,
      });
      newFactEntity = '';
      newFactPredicate = '';
      newFactContent = '';
      showAddFact = false;
      feedback = { tone: 'ok', text: 'Recorded bi-temporal memory claim.' };
      await refreshMemoryData();
    } catch (e) {
      feedback = { tone: 'err', text: e instanceof Error ? e.message : String(e) };
    } finally {
      busyKey = null;
    }
  }

  async function handlePinClaim(claim: MemoryClaim) {
    busyKey = `pin:${claim.claim_id}`;
    feedback = null;
    try {
      await pinMemoryClaim(claim.claim_id, !claim.pinned);
      feedback = { tone: 'ok', text: claim.pinned ? 'Unpinned claim.' : 'Pinned claim.' };
      await refreshMemoryData();
    } catch (e) {
      feedback = { tone: 'err', text: e instanceof Error ? e.message : String(e) };
    } finally {
      busyKey = null;
    }
  }

  async function handleSaveCorrection(claimId: string) {
    if (!correctionText.trim()) return;
    busyKey = `correct:${claimId}`;
    feedback = null;
    try {
      await correctMemoryClaim(claimId, correctionText.trim());
      correctingClaimId = null;
      correctionText = '';
      feedback = {
        tone: 'ok',
        text: 'Claim superseded cleanly; historical truth preserved under prior as-of dates.',
      };
      await refreshMemoryData();
    } catch (e) {
      feedback = { tone: 'err', text: e instanceof Error ? e.message : String(e) };
    } finally {
      busyKey = null;
    }
  }

  async function handleConsolidate() {
    busyKey = 'consolidate';
    feedback = null;
    try {
      const report = await runMemoryConsolidation();
      feedback = {
        tone: 'ok',
        text: `Consolidation complete: ${report.duplicates_reinforced} reinforced, ${report.claims_superseded} superseded, ${report.claims_decayed} decayed.`,
      };
      await refreshMemoryData();
    } catch (e) {
      feedback = { tone: 'err', text: e instanceof Error ? e.message : String(e) };
    } finally {
      busyKey = null;
    }
  }

  async function handleImportMcpMemory() {
    busyKey = 'import-mcp';
    feedback = null;
    try {
      const { report } = await importMcpMemory(true);
      feedback = {
        tone: 'ok',
        text: `Read-only MCP import: ${report.imported_count} staged as pending proposals (${report.skipped_duplicates} already imported).`,
      };
      await refreshMemoryData();
    } catch (e) {
      feedback = { tone: 'err', text: e instanceof Error ? e.message : String(e) };
    } finally {
      busyKey = null;
    }
  }

  async function handleProposalDecision(proposalId: string, approve: boolean) {
    busyKey = `prop:${proposalId}`;
    feedback = null;
    try {
      if (approve) {
        await approveMemoryProposal(proposalId);
        feedback = { tone: 'ok', text: 'Proposal approved and promoted to active memory graph.' };
      } else {
        await rejectMemoryProposal(proposalId);
        feedback = { tone: 'ok', text: 'Proposal rejected; excluded from retrieval.' };
      }
      await refreshMemoryData();
    } catch (e) {
      feedback = { tone: 'err', text: e instanceof Error ? e.message : String(e) };
    } finally {
      busyKey = null;
    }
  }

  async function handleCreateCadence() {
    if (!newCadenceName.trim() || !newCadenceCron.trim() || !newCadenceObjective.trim()) return;
    busyKey = 'create-cadence';
    feedback = null;
    try {
      await createCadence({
        name: newCadenceName.trim(),
        schedule: { kind: 'cron', expr: newCadenceCron.trim() },
        timezone: newCadenceTz.trim() || 'America/Toronto',
        objective_template: newCadenceObjective.trim(),
        enabled: true,
      });
      newCadenceName = '';
      newCadenceObjective = '';
      showAddCadence = false;
      feedback = { tone: 'ok', text: 'Scheduled new cadence in 100ms timing wheel.' };
      await refreshProactiveData();
    } catch (e) {
      feedback = { tone: 'err', text: e instanceof Error ? e.message : String(e) };
    } finally {
      busyKey = null;
    }
  }

  async function handleToggleCadence(c: CadenceRecord) {
    busyKey = `cad-toggle:${c.spec.id}`;
    feedback = null;
    try {
      await toggleCadence(c.spec.id, !c.spec.enabled);
      await refreshProactiveData();
    } catch (e) {
      feedback = { tone: 'err', text: e instanceof Error ? e.message : String(e) };
    } finally {
      busyKey = null;
    }
  }

  async function handleRunCadence(c: CadenceRecord, dryRun: boolean) {
    busyKey = `cad-run:${c.spec.id}:${dryRun}`;
    feedback = null;
    try {
      const { run } = await runCadence(c.spec.id, dryRun);
      feedback = {
        tone: 'ok',
        text: `${c.spec.name} (${dryRun ? 'Dry-Run' : 'Run Now'}): ${run.summary}`,
      };
      await refreshProactiveData();
    } catch (e) {
      feedback = { tone: 'err', text: e instanceof Error ? e.message : String(e) };
    } finally {
      busyKey = null;
    }
  }

  async function handleToggleSentinel(s: SentinelRecord) {
    busyKey = `sent-toggle:${s.spec.id}`;
    feedback = null;
    try {
      await toggleSentinel(s.spec.id, !s.spec.enabled);
      await refreshProactiveData();
    } catch (e) {
      feedback = { tone: 'err', text: e instanceof Error ? e.message : String(e) };
    } finally {
      busyKey = null;
    }
  }

  async function handleRunSentinel(s: SentinelRecord, dryRun: boolean) {
    busyKey = `sent-run:${s.spec.id}:${dryRun}`;
    feedback = null;
    try {
      const { run } = await runSentinel(s.spec.id, dryRun);
      feedback = {
        tone: 'ok',
        text: `${s.spec.name} (${dryRun ? 'Dry-Run' : 'Run Now'}): ${run.summary}`,
      };
      await refreshProactiveData();
    } catch (e) {
      feedback = { tone: 'err', text: e instanceof Error ? e.message : String(e) };
    } finally {
      busyKey = null;
    }
  }

  async function handleSnoozeSentinel(s: SentinelRecord, secs: number) {
    busyKey = `sent-snooze:${s.spec.id}`;
    feedback = null;
    try {
      await snoozeSentinel(s.spec.id, secs);
      feedback = {
        tone: 'ok',
        text: `Snoozed ${s.spec.name} for ${Math.round(secs / 3600)}h.`,
      };
      await refreshProactiveData();
    } catch (e) {
      feedback = { tone: 'err', text: e instanceof Error ? e.message : String(e) };
    } finally {
      busyKey = null;
    }
  }

  async function handleMountTool(toolId: string) {
    if (!activeThreadId) {
      feedback = { tone: 'err', text: 'Select or start a Chat thread first to mount tools.' };
      return;
    }
    busyKey = `mount:${toolId}`;
    feedback = null;
    try {
      await mountThreadTools(activeThreadId, [toolId]);
      feedback = { tone: 'ok', text: `Monotonically mounted ${toolId} into Tier-1 prefix.` };
      await refreshToolsData();
    } catch (e) {
      feedback = { tone: 'err', text: e instanceof Error ? e.message : String(e) };
    } finally {
      busyKey = null;
    }
  }

  async function handleLoadSkill(skillId: string) {
    if (!activeThreadId) {
      feedback = { tone: 'err', text: 'Select or start a Chat thread first to load a skill.' };
      return;
    }
    busyKey = `skill:${skillId}`;
    feedback = null;
    try {
      await loadThreadSkill(activeThreadId, skillId);
      feedback = { tone: 'ok', text: `Loaded skill ${skillId} into thread context.` };
      await refreshToolsData();
    } catch (e) {
      feedback = { tone: 'err', text: e instanceof Error ? e.message : String(e) };
    } finally {
      busyKey = null;
    }
  }

  async function handleCompactActiveThread() {
    if (!activeThreadId) return;
    busyKey = 'compact-thread';
    feedback = null;
    try {
      const res = await compactThread(activeThreadId, true);
      feedback = {
        tone: 'ok',
        text: res.compacted
          ? `Compacted thread into ${res.compaction_nodes.length} lossless CAS node(s).`
          : 'Thread is already within budget or has fewer than 7 turns.',
      };
      await refreshToolsData();
    } catch (e) {
      feedback = { tone: 'err', text: e instanceof Error ? e.message : String(e) };
    } finally {
      busyKey = null;
    }
  }

  onMount(() => {
    void refreshMemoryData();
    void listWatches({ status: 'active' })
      .then((res) => {
        watches = res.watches ?? [];
      })
      .catch(() => {
        // non-fatal if watches endpoint unavailable in mocks
      });
  });
</script>

<div class="mx-auto flex w-full max-w-4xl flex-col gap-3 py-4" data-testid="atlas-view">
  <!-- Atlas Sub-Navigation (2-col mobile, 5-col desktop, >=44px touch targets) -->
  <div class="grid grid-cols-2 gap-1.5 sm:grid-cols-5" role="tablist" aria-label="Atlas sections">
    <button
      type="button"
      role="tab"
      aria-selected={subTab === 'memory'}
      data-testid="atlas-subtab-memory"
      class="touch-target flex items-center justify-center gap-1.5 rounded-xl border px-2 text-xs font-semibold transition {subTab === 'memory'
        ? 'border-teal-400/60 bg-teal-500/15 text-teal-100'
        : 'border-slate-800 bg-[#121721] text-slate-300 hover:border-slate-700'}"
      onclick={() => void switchSubTab('memory')}
    >
      <span>Memory</span>
      {#if pendingProposals.length > 0}
        <span
          data-testid="atlas-memory-pending-badge"
          class="rounded-full bg-amber-400 px-1.5 py-0.5 text-[10px] font-bold leading-none text-slate-950"
        >
          {pendingProposals.length}
        </span>
      {/if}
    </button>

    <button
      type="button"
      role="tab"
      aria-selected={subTab === 'proactive'}
      data-testid="atlas-subtab-proactive"
      class="touch-target flex items-center justify-center rounded-xl border px-2 text-xs font-semibold transition {subTab === 'proactive'
        ? 'border-teal-400/60 bg-teal-500/15 text-teal-100'
        : 'border-slate-800 bg-[#121721] text-slate-300 hover:border-slate-700'}"
      onclick={() => void switchSubTab('proactive')}
    >
      Proactive
    </button>

    <button
      type="button"
      role="tab"
      aria-selected={subTab === 'watches'}
      data-testid="atlas-subtab-watches"
      class="touch-target flex items-center justify-center gap-1.5 rounded-xl border px-2 text-xs font-semibold transition {subTab === 'watches'
        ? 'border-teal-400/60 bg-teal-500/15 text-teal-100'
        : 'border-slate-800 bg-[#121721] text-slate-300 hover:border-slate-700'}"
      onclick={() => void switchSubTab('watches')}
    >
      <span>Watches</span>
      {#if activeWatchCount > 0}
        <span
          data-testid="atlas-watches-active-badge"
          class="rounded-full bg-teal-400 px-1.5 py-0.5 text-[10px] font-bold leading-none text-slate-950"
        >
          {activeWatchCount}
        </span>
      {/if}
    </button>

    <button
      type="button"
      role="tab"
      aria-selected={subTab === 'tools'}
      data-testid="atlas-subtab-tools"
      class="touch-target flex items-center justify-center rounded-xl border px-2 text-xs font-semibold transition {subTab === 'tools'
        ? 'border-teal-400/60 bg-teal-500/15 text-teal-100'
        : 'border-slate-800 bg-[#121721] text-slate-300 hover:border-slate-700'}"
      onclick={() => void switchSubTab('tools')}
    >
      Tools &amp; Skills
    </button>

    <button
      type="button"
      role="tab"
      aria-selected={subTab === 'mcp'}
      data-testid="atlas-subtab-mcp"
      class="touch-target flex items-center justify-center rounded-xl border px-2 text-xs font-semibold transition {subTab === 'mcp'
        ? 'border-teal-400/60 bg-teal-500/15 text-teal-100'
        : 'border-slate-800 bg-[#121721] text-slate-300 hover:border-slate-700'}"
      onclick={() => void switchSubTab('mcp')}
    >
      MCP Health
    </button>
  </div>

  {#if feedback}
    <div
      class="flex items-center justify-between gap-2 rounded-xl border px-3 py-2 text-xs {feedback.tone === 'ok'
        ? 'border-teal-500/40 bg-teal-500/10 text-teal-100'
        : 'border-rose-500/40 bg-rose-500/10 text-rose-200'}"
      role="status"
      data-testid="atlas-feedback"
    >
      <span class="min-w-0 flex-1 break-words">{feedback.text}</span>
      <button
        type="button"
        class="touch-target shrink-0 px-2"
        aria-label="Dismiss message"
        onclick={() => (feedback = null)}
      >
        ✕
      </button>
    </div>
  {/if}

  <!-- ====================================================================== -->
  <!-- SUB-TAB 1: BI-TEMPORAL MEMORY GRAPH & PROPOSAL GATING                  -->
  <!-- ====================================================================== -->
  {#if subTab === 'memory'}
    <section class="space-y-3" data-testid="atlas-memory-section">
      <!-- Search + As-Of Controls -->
      <div class="rounded-2xl border border-slate-800 bg-[#121721] p-3 space-y-2.5">
        <form
          class="flex flex-col gap-2 sm:flex-row"
          onsubmit={(ev) => {
            ev.preventDefault();
            void handleMemorySearch();
          }}
        >
          <input
            type="search"
            bind:value={searchQuery}
            placeholder="Hybrid search (Vector + BM25 + 2-hop graph)..."
            aria-label="Search bi-temporal memory"
            data-testid="memory-search-input"
            class="mobile-safe-input min-w-0 flex-1 rounded-xl border border-slate-700/80 bg-[#0b0e13] px-3 py-2 text-slate-100 placeholder-slate-400 focus:border-teal-400/70 focus:outline-none"
          />
          <button
            type="submit"
            data-testid="memory-search-btn"
            disabled={busyKey === 'search'}
            class="touch-target shrink-0 rounded-xl bg-teal-400 px-4 text-xs font-semibold text-slate-950 hover:bg-teal-300 disabled:opacity-50"
          >
            Search
          </button>
        </form>

        <div class="flex flex-col gap-2 sm:flex-row sm:items-center">
          <div class="flex min-w-0 flex-1 items-center gap-2">
            <label for="atlas-as-of" class="shrink-0 text-xs font-medium text-slate-400">
              As-Of
            </label>
            <input
              id="atlas-as-of"
              type="datetime-local"
              bind:value={asOfInput}
              onchange={() => void handleMemorySearch()}
              data-testid="memory-asof-input"
              class="mobile-safe-input min-w-0 flex-1 rounded-xl border border-slate-700/80 bg-[#0b0e13] px-2.5 py-2 text-slate-100 focus:border-teal-400/70 focus:outline-none"
            />
          </div>
          <div class="flex flex-wrap items-center gap-1.5">
            <button
              type="button"
              data-testid="memory-asof-now-btn"
              class="touch-target rounded-xl border border-slate-700/80 bg-slate-900/70 px-3 text-xs font-medium text-slate-200 hover:border-teal-400/60"
              onclick={() => {
                asOfInput = '';
                void handleMemorySearch();
              }}
            >
              Now
            </button>
            <button
              type="button"
              data-testid="memory-superseded-toggle"
              class="touch-target rounded-xl border px-3 text-xs font-medium transition {includeSuperseded
                ? 'border-amber-400/60 bg-amber-500/15 text-amber-200'
                : 'border-slate-700/80 bg-slate-900/70 text-slate-300'}"
              onclick={() => {
                includeSuperseded = !includeSuperseded;
                void handleMemorySearch();
              }}
            >
              {includeSuperseded ? 'History: Shown' : 'History: Active'}
            </button>
          </div>
        </div>

        <div class="flex flex-wrap items-center gap-1.5 text-[11px] text-slate-400">
          <span class="rounded-full border border-slate-700/80 bg-slate-900/80 px-2.5 py-0.5 font-mono">
            embedder: {graphSnapshot?.embedder_backend ?? 'local'}
          </span>
          <span class="rounded-full border border-slate-700/80 bg-slate-900/80 px-2.5 py-0.5 font-mono">
            vectors: {graphSnapshot?.indexed_vectors ?? 0}
          </span>
          {#if searchLatencyMs !== null}
            <span
              data-testid="memory-search-latency"
              class="rounded-full border border-teal-500/40 bg-teal-500/10 px-2.5 py-0.5 font-mono text-teal-200"
            >
              {searchLatencyMs.toFixed(2)} ms
            </span>
          {/if}
        </div>

        <div class="flex flex-wrap gap-2 pt-1">
          <button
            type="button"
            data-testid="memory-add-fact-toggle"
            class="touch-target rounded-xl border border-teal-500/40 bg-teal-500/10 px-3 text-xs font-semibold text-teal-200 hover:bg-teal-500/20"
            onclick={() => (showAddFact = !showAddFact)}
          >
            {showAddFact ? 'Close Form' : '+ Add Fact'}
          </button>
          <button
            type="button"
            data-testid="memory-consolidate-btn"
            disabled={busyKey === 'consolidate'}
            class="touch-target rounded-xl border border-slate-700/80 bg-slate-900/70 px-3 text-xs font-medium text-slate-200 hover:border-teal-400/60"
            onclick={() => void handleConsolidate()}
          >
            Run Consolidation
          </button>
          <button
            type="button"
            data-testid="memory-import-mcp-btn"
            disabled={busyKey === 'import-mcp'}
            class="touch-target rounded-xl border border-sky-500/40 bg-sky-500/10 px-3 text-xs font-medium text-sky-200 hover:bg-sky-500/20"
            onclick={() => void handleImportMcpMemory()}
          >
            Import MCP Memory (RO)
          </button>
        </div>

        {#if showAddFact}
          <form
            class="mt-2 space-y-2 rounded-xl border border-slate-700/80 bg-[#0b0e13] p-3"
            onsubmit={(ev) => {
              ev.preventDefault();
              void handleAddFact();
            }}
          >
            <div class="grid grid-cols-1 gap-2 sm:grid-cols-3">
              <input
                type="text"
                bind:value={newFactEntity}
                placeholder="Entity (e.g. Meridian)"
                aria-label="Entity name"
                class="mobile-safe-input rounded-xl border border-slate-700 bg-[#121721] px-3 py-2 text-slate-100"
              />
              <select
                bind:value={newFactKind}
                aria-label="Entity kind"
                class="mobile-safe-input rounded-xl border border-slate-700 bg-[#121721] px-3 py-2 text-slate-100"
              >
                <option value="project">project</option>
                <option value="service">service</option>
                <option value="person">person</option>
                <option value="repository">repository</option>
                <option value="preference">preference</option>
                <option value="commitment">commitment</option>
                <option value="system">system</option>
                <option value="concept">concept</option>
              </select>
              <input
                type="text"
                bind:value={newFactPredicate}
                placeholder="Predicate (e.g. primary_db)"
                aria-label="Predicate"
                class="mobile-safe-input rounded-xl border border-slate-700 bg-[#121721] px-3 py-2 text-slate-100"
              />
            </div>
            <textarea
              rows="2"
              bind:value={newFactContent}
              placeholder="Claim content..."
              aria-label="Claim content"
              class="mobile-safe-input w-full rounded-xl border border-slate-700 bg-[#121721] px-3 py-2 text-slate-100"
            ></textarea>
            <div class="flex flex-wrap items-center justify-between gap-2">
              <label class="flex items-center gap-2 text-xs text-slate-300">
                <input type="checkbox" bind:checked={newFactPinned} class="h-4 w-4 accent-teal-400" />
                <span>Pin as UserAsserted (protected from decay)</span>
              </label>
              <button
                type="submit"
                disabled={busyKey === 'add-fact'}
                class="touch-target rounded-xl bg-teal-400 px-4 text-xs font-semibold text-slate-950"
              >
                Save Claim
              </button>
            </div>
          </form>
        {/if}
      </div>

      <!-- Pending Memory Proposals (Approval Gating) -->
      {#if pendingProposals.length > 0}
        <div
          class="rounded-2xl border border-amber-500/40 bg-amber-500/5 p-3 space-y-2"
          data-testid="memory-proposals-section"
        >
          <div class="flex flex-wrap items-center justify-between gap-2">
            <h2 class="text-xs font-semibold uppercase tracking-wide text-amber-200">
              Pending Memory Proposals ({pendingProposals.length})
            </h2>
            <span class="text-[11px] text-amber-200/80">
              Gated · excluded from retrieval until approved
            </span>
          </div>
          <div class="space-y-2">
            {#each pendingProposals as prop (prop.proposal_id)}
              <div
                data-testid="memory-proposal-card"
                class="rounded-xl border border-amber-500/30 bg-[#121721] p-3 space-y-2"
              >
                <div class="flex flex-wrap items-center gap-1.5 text-xs">
                  <span class="font-semibold text-slate-100">{prop.entity_name}</span>
                  <span class="rounded-md bg-slate-800 px-1.5 py-0.5 font-mono text-[11px] text-teal-200">
                    {prop.predicate}
                  </span>
                  <span class="rounded-full border border-amber-400/40 bg-amber-500/15 px-2 py-0.5 text-[10px] font-medium text-amber-200">
                    {prop.source_kind}
                  </span>
                </div>
                <p class="text-sm text-slate-200 break-words">{prop.content_text}</p>
                <div class="flex flex-wrap items-center gap-2">
                  <button
                    type="button"
                    data-testid="proposal-approve-btn"
                    disabled={busyKey === `prop:${prop.proposal_id}`}
                    class="touch-target rounded-xl bg-teal-400 px-3.5 text-xs font-semibold text-slate-950 hover:bg-teal-300"
                    onclick={() => void handleProposalDecision(prop.proposal_id, true)}
                  >
                    Approve
                  </button>
                  <button
                    type="button"
                    data-testid="proposal-reject-btn"
                    disabled={busyKey === `prop:${prop.proposal_id}`}
                    class="touch-target rounded-xl border border-rose-500/50 bg-rose-500/15 px-3.5 text-xs font-semibold text-rose-200 hover:bg-rose-500/25"
                    onclick={() => void handleProposalDecision(prop.proposal_id, false)}
                  >
                    Reject
                  </button>
                </div>
              </div>
            {/each}
          </div>
        </div>
      {/if}

      <!-- Entity Graph View -->
      <div
        class="rounded-2xl border border-slate-800 bg-[#121721] p-3 space-y-2"
        data-testid="memory-entity-graph"
      >
        <div class="flex flex-wrap items-center justify-between gap-2">
          <h2 class="text-xs font-semibold uppercase tracking-wide text-slate-300">
            Entity Graph ({graphSnapshot?.entities.length ?? 0} entities · {graphSnapshot?.edges.length ?? 0} edges)
          </h2>
          {#if selectedEntityId}
            <button
              type="button"
              class="touch-target rounded-lg border border-slate-700 px-2.5 text-xs text-teal-200"
              onclick={() => (selectedEntityId = null)}
            >
              Clear Filter
            </button>
          {/if}
        </div>

        {#if graphLayout.nodes.length > 0}
          <div class="w-full overflow-hidden rounded-xl border border-slate-800/80 bg-[#0b0e13]">
            <svg
              viewBox="0 0 600 210"
              class="block h-auto w-full max-w-full"
              role="img"
              aria-label="Bi-temporal entity graph"
            >
              {#each graphLayout.edges as e (e.edge.edge_id)}
                <line
                  x1={e.x1}
                  y1={e.y1}
                  x2={e.x2}
                  y2={e.y2}
                  stroke="rgba(45, 212, 191, 0.35)"
                  stroke-width="1.5"
                />
                <text
                  x={e.mx}
                  y={e.my - 4}
                  text-anchor="middle"
                  fill="#94a3b8"
                  font-size="10"
                >
                  {e.edge.relation}
                </text>
              {/each}
              {#each graphLayout.nodes as n (n.entity.entity_id)}
                <g
                  data-testid="entity-graph-node"
                  class="cursor-pointer"
                  role="button"
                  tabindex="0"
                  onclick={() =>
                    (selectedEntityId =
                      selectedEntityId === n.entity.entity_id ? null : n.entity.entity_id)}
                  onkeydown={(ev) => {
                    if (ev.key === 'Enter' || ev.key === ' ') {
                      selectedEntityId =
                        selectedEntityId === n.entity.entity_id ? null : n.entity.entity_id;
                    }
                  }}
                >
                  <circle
                    cx={n.x}
                    cy={n.y}
                    r="16"
                    fill={selectedEntityId === n.entity.entity_id ? '#14b8a6' : '#18202d'}
                    stroke="#2dd4bf"
                    stroke-width="1.5"
                  />
                  <text
                    data-testid="entity-graph-label"
                    x={n.x}
                    y={n.y + 28}
                    text-anchor="middle"
                    fill="#e2e8f0"
                    font-size="11"
                    font-weight="600"
                  >
                    {n.entity.canonical_name.slice(0, 18)}
                  </text>
                </g>
              {/each}
            </svg>
          </div>
          <div class="flex flex-wrap gap-1.5">
            {#each graphSnapshot?.entities ?? [] as ent (ent.entity_id)}
              <button
                type="button"
                class="touch-target rounded-xl border px-2.5 text-xs font-medium transition {selectedEntityId === ent.entity_id
                  ? 'border-teal-400 bg-teal-500/20 text-teal-100'
                  : 'border-slate-800 bg-slate-900/70 text-slate-300 hover:border-slate-700'}"
                onclick={() =>
                  (selectedEntityId =
                    selectedEntityId === ent.entity_id ? null : ent.entity_id)}
              >
                {ent.canonical_name}
                <span class="ml-1 text-[10px] text-slate-400">({ent.kind})</span>
              </button>
            {/each}
          </div>
        {:else}
          <p class="text-xs text-slate-400">
            No entities match the current as-of timestamp. Add a fact or import from MCP memory.
          </p>
        {/if}
      </div>

      <!-- Claims Inspector -->
      <div class="space-y-2" data-testid="memory-claims-list">
        <div class="flex items-center justify-between text-xs text-slate-400 px-1">
          <span>
            {searchHits !== null
              ? `Hybrid Search Results (${displayedClaims.length})`
              : `Bi-Temporal Claims (${displayedClaims.length})`}
          </span>
          {#if loading}
            <span>Refreshing...</span>
          {/if}
        </div>

        {#if displayedClaims.length === 0}
          <div class="rounded-2xl border border-slate-800 bg-[#121721] p-4 text-xs text-slate-400">
            No matching claims for this query and as-of time window.
          </div>
        {/if}

        {#each displayedClaims as item (item.claim.claim_id)}
          <article
            data-testid="memory-claim-card"
            class="rounded-2xl border bg-[#121721] p-3 space-y-2 {item.claim.tx_to_ms
              ? 'border-slate-800/70 opacity-75'
              : item.claim.pinned
                ? 'border-teal-500/40'
                : 'border-slate-800'}"
          >
            <div class="flex flex-wrap items-center gap-1.5 text-xs">
              <span class="font-semibold text-slate-100 break-words">{item.claim.entity_name}</span>
              <span class="rounded-md bg-slate-800 px-1.5 py-0.5 font-mono text-[11px] text-teal-200">
                {item.claim.predicate}
              </span>
              <span class="rounded-full border border-slate-700 bg-slate-900 px-2 py-0.5 text-[10px] text-slate-300">
                {item.claim.source_kind}
              </span>
              {#if item.claim.pinned}
                <span
                  data-testid="claim-pinned-badge"
                  class="rounded-full border border-teal-400/50 bg-teal-500/15 px-2 py-0.5 text-[10px] font-semibold text-teal-200"
                >
                  Pinned
                </span>
              {/if}
              {#if item.claim.tx_to_ms}
                <span
                  data-testid="claim-superseded-badge"
                  class="rounded-full border border-amber-400/50 bg-amber-500/15 px-2 py-0.5 text-[10px] font-semibold text-amber-200"
                >
                  Superseded
                </span>
              {/if}
            </div>

            <p class="text-sm text-slate-100 break-words">{item.claim.content_text}</p>

            <div class="flex flex-wrap gap-x-3 gap-y-1 text-[11px] text-slate-400 font-mono">
              <span>valid: {formatTs(item.claim.valid_from_ms)} → {item.claim.valid_to_ms ? formatTs(item.claim.valid_to_ms) : '∞'}</span>
              <span>belief: {formatTs(item.claim.tx_from_ms)} → {item.claim.tx_to_ms ? formatTs(item.claim.tx_to_ms) : 'active'}</span>
              <span>salience: {item.claim.salience.toFixed(2)}</span>
              {#if item.hit}
                <span class="text-teal-300">
                  rrf={item.hit.final_score.toFixed(3)} (v={item.hit.vec_score.toFixed(2)}, bm25={item.hit.bm25_score.toFixed(2)}, g={item.hit.graph_score.toFixed(2)})
                </span>
              {/if}
            </div>

            <div class="flex flex-wrap items-center gap-2 pt-0.5">
              <button
                type="button"
                data-testid="claim-pin-btn"
                disabled={busyKey === `pin:${item.claim.claim_id}`}
                class="touch-target rounded-xl border border-slate-700/80 bg-slate-900/70 px-3 text-xs font-medium text-slate-200 hover:border-teal-400/60"
                onclick={() => void handlePinClaim(item.claim)}
              >
                {item.claim.pinned ? 'Unpin' : 'Pin'}
              </button>
              {#if !item.claim.tx_to_ms}
                <button
                  type="button"
                  data-testid="claim-correct-btn"
                  class="touch-target rounded-xl border border-amber-500/40 bg-amber-500/10 px-3 text-xs font-medium text-amber-200 hover:bg-amber-500/20"
                  onclick={() => {
                    if (correctingClaimId === item.claim.claim_id) {
                      correctingClaimId = null;
                      correctionText = '';
                    } else {
                      correctingClaimId = item.claim.claim_id;
                      correctionText = item.claim.content_text;
                    }
                  }}
                >
                  Correct / Supersede
                </button>
              {/if}
              {#if onInspectProvenance}
                <button
                  type="button"
                  data-testid="claim-provenance-btn"
                  class="touch-target rounded-xl border border-slate-700/80 bg-slate-900/70 px-3 text-xs font-medium text-teal-200 hover:border-teal-400/60"
                  onclick={() => onInspectProvenance?.(item.claim.claim_id)}
                >
                  Provenance
                </button>
              {/if}
            </div>

            {#if correctingClaimId === item.claim.claim_id}
              <form
                class="mt-2 space-y-2 rounded-xl border border-amber-500/30 bg-[#0b0e13] p-2.5"
                onsubmit={(ev) => {
                  ev.preventDefault();
                  void handleSaveCorrection(item.claim.claim_id);
                }}
              >
                <textarea
                  rows="2"
                  bind:value={correctionText}
                  aria-label="Corrected claim content"
                  data-testid="claim-correct-input"
                  class="mobile-safe-input w-full rounded-xl border border-slate-700 bg-[#121721] px-3 py-2 text-slate-100"
                ></textarea>
                <div class="flex flex-wrap gap-2">
                  <button
                    type="submit"
                    data-testid="claim-correct-save-btn"
                    disabled={busyKey === `correct:${item.claim.claim_id}`}
                    class="touch-target rounded-xl bg-amber-400 px-3.5 text-xs font-semibold text-slate-950"
                  >
                    Supersede Claim
                  </button>
                  <button
                    type="button"
                    class="touch-target rounded-xl border border-slate-700 px-3 text-xs text-slate-300"
                    onclick={() => {
                      correctingClaimId = null;
                      correctionText = '';
                    }}
                  >
                    Cancel
                  </button>
                </div>
              </form>
            {/if}
          </article>
        {/each}
      </div>
    </section>

  <!-- ====================================================================== -->
  <!-- SUB-TAB 2: PROACTIVE CADENCES, TWO-STAGE SENTINELS & TIMING WHEEL      -->
  <!-- ====================================================================== -->
  {:else if subTab === 'proactive'}
    <section class="space-y-3" data-testid="atlas-proactive-section">
      <!-- Timing Wheel & Wake Budget Strip -->
      <div class="grid grid-cols-1 gap-2 sm:grid-cols-2">
        <div class="rounded-2xl border border-slate-800 bg-[#121721] p-3 space-y-1">
          <div class="text-xs font-semibold text-slate-200">
            4-Level 100ms Timing Wheel
          </div>
          <div class="flex flex-wrap gap-1.5 font-mono text-[11px] text-slate-300">
            <span>active: {wheelStats?.active_timers ?? 0}</span>
            <span>L0: {wheelStats?.l0_count ?? 0}</span>
            <span>L1: {wheelStats?.l1_count ?? 0}</span>
            <span>L2: {wheelStats?.l2_count ?? 0}</span>
            <span>L3: {wheelStats?.l3_count ?? 0}</span>
          </div>
          <div class="text-[11px] text-slate-400">
            Next fire: {formatTs(wheelStats?.next_fire_at_ms)}
          </div>
        </div>

        <div class="rounded-2xl border border-slate-800 bg-[#121721] p-3 space-y-1">
          <div class="text-xs font-semibold text-slate-200">
            Wake-Storm &amp; Cost Budget Guard
          </div>
          <div class="flex flex-wrap gap-2 font-mono text-[11px] text-slate-300">
            <span>
              wakes/hr: {wakeBudget?.wakes_last_hour ?? 0}/{wakeBudget?.max_wakes_per_hour ?? 12}
            </span>
            <span>
              stage2/hr: {wakeBudget?.stage2_last_hour ?? 0}/{wakeBudget?.max_stage2_per_hour ?? 6}
            </span>
          </div>
          <div class="text-[11px] text-slate-400 font-mono">
            daily spend: ${((wakeBudget?.daily_cost_microdollars ?? 0) / 1_000_000).toFixed(2)} / ${((wakeBudget?.max_daily_cost_microdollars ?? 2_000_000) / 1_000_000).toFixed(2)}
          </div>
        </div>
      </div>

      <!-- Cadences -->
      <div class="space-y-2" data-testid="cadences-list">
        <div class="flex flex-wrap items-center justify-between gap-2">
          <h2 class="text-xs font-semibold uppercase tracking-wide text-slate-300">
            Scheduled Cadences ({cadences.length})
          </h2>
          <button
            type="button"
            data-testid="cadence-add-toggle"
            class="touch-target rounded-xl border border-teal-500/40 bg-teal-500/10 px-3 text-xs font-semibold text-teal-200"
            onclick={() => (showAddCadence = !showAddCadence)}
          >
            {showAddCadence ? 'Close' : '+ Custom Cadence'}
          </button>
        </div>

        {#if showAddCadence}
          <form
            class="rounded-2xl border border-slate-700 bg-[#121721] p-3 space-y-2"
            onsubmit={(ev) => {
              ev.preventDefault();
              void handleCreateCadence();
            }}
          >
            <div class="grid grid-cols-1 gap-2 sm:grid-cols-3">
              <input
                type="text"
                bind:value={newCadenceName}
                placeholder="Cadence name"
                aria-label="Cadence name"
                class="mobile-safe-input rounded-xl border border-slate-700 bg-[#0b0e13] px-3 py-2 text-slate-100"
              />
              <input
                type="text"
                bind:value={newCadenceCron}
                placeholder="0 9 * * 1-5"
                aria-label="Cron expression"
                class="mobile-safe-input rounded-xl border border-slate-700 bg-[#0b0e13] px-3 py-2 font-mono text-slate-100"
              />
              <input
                type="text"
                bind:value={newCadenceTz}
                placeholder="America/Toronto"
                aria-label="Timezone"
                class="mobile-safe-input rounded-xl border border-slate-700 bg-[#0b0e13] px-3 py-2 font-mono text-slate-100"
              />
            </div>
            <input
              type="text"
              bind:value={newCadenceObjective}
              placeholder="Objective template..."
              aria-label="Objective template"
              class="mobile-safe-input w-full rounded-xl border border-slate-700 bg-[#0b0e13] px-3 py-2 text-slate-100"
            />
            <button
              type="submit"
              disabled={busyKey === 'create-cadence'}
              class="touch-target rounded-xl bg-teal-400 px-4 text-xs font-semibold text-slate-950"
            >
              Schedule Cadence
            </button>
          </form>
        {/if}

        {#each cadences as cad (cad.spec.id)}
          <article
            data-testid="cadence-card"
            class="rounded-2xl border border-slate-800 bg-[#121721] p-3 space-y-2"
          >
            <div class="flex flex-wrap items-center justify-between gap-2">
              <div class="min-w-0">
                <div class="text-sm font-semibold text-slate-100 break-words">{cad.spec.name}</div>
                <div class="flex flex-wrap gap-2 text-[11px] text-slate-400 font-mono">
                  <span>{formatSchedule(cad)}</span>
                  <span>· {cad.spec.timezone}</span>
                  <span>· {cad.spec.urgency}</span>
                </div>
              </div>
              <span
                class="shrink-0 rounded-full border px-2 py-0.5 text-[10px] font-semibold {cad.spec.enabled
                  ? 'border-teal-500/40 bg-teal-500/15 text-teal-200'
                  : 'border-slate-700 bg-slate-800 text-slate-400'}"
              >
                {cad.spec.enabled ? 'Enabled' : 'Paused'}
              </span>
            </div>

            <p class="text-xs text-slate-300 break-words">{cad.spec.objective_template}</p>

            <div class="flex flex-wrap gap-x-3 gap-y-1 text-[11px] text-slate-400">
              <span>Next: {formatTs(cad.next_fire_at_ms)}</span>
              <span>Last: {formatTs(cad.last_run_at_ms)} ({cad.last_status ?? 'never'})</span>
            </div>

            <div class="flex flex-wrap gap-2">
              <button
                type="button"
                data-testid="cadence-toggle-btn"
                disabled={busyKey === `cad-toggle:${cad.spec.id}`}
                class="touch-target rounded-xl border border-slate-700 bg-slate-900/70 px-3 text-xs font-medium text-slate-200"
                onclick={() => void handleToggleCadence(cad)}
              >
                {cad.spec.enabled ? 'Pause' : 'Enable'}
              </button>
              <button
                type="button"
                data-testid="cadence-dry-run-btn"
                disabled={busyKey === `cad-run:${cad.spec.id}:true`}
                class="touch-target rounded-xl border border-sky-500/40 bg-sky-500/10 px-3 text-xs font-semibold text-sky-200"
                onclick={() => void handleRunCadence(cad, true)}
              >
                Dry-Run
              </button>
              <button
                type="button"
                data-testid="cadence-run-now-btn"
                disabled={busyKey === `cad-run:${cad.spec.id}:false`}
                class="touch-target rounded-xl bg-teal-400 px-3 text-xs font-semibold text-slate-950"
                onclick={() => void handleRunCadence(cad, false)}
              >
                Run Now
              </button>
            </div>
          </article>
        {/each}
      </div>

      <!-- Two-Stage Sentinels -->
      <div class="space-y-2" data-testid="sentinels-list">
        <h2 class="text-xs font-semibold uppercase tracking-wide text-slate-300">
          Two-Stage Sentinels ({sentinels.length})
        </h2>

        {#each sentinels as sent (sent.spec.id)}
          <article
            data-testid="sentinel-card"
            class="rounded-2xl border border-slate-800 bg-[#121721] p-3 space-y-2"
          >
            <div class="flex flex-wrap items-center justify-between gap-2">
              <div class="min-w-0">
                <div class="text-sm font-semibold text-slate-100 break-words">{sent.spec.name}</div>
                <div class="flex flex-wrap gap-2 text-[11px] text-slate-400 font-mono">
                  <span>every {sent.spec.poll_interval_secs}s</span>
                  <span>· hysteresis {sent.spec.min_consecutive_matches}x</span>
                  <span>· {sent.spec.urgency}</span>
                </div>
              </div>
              <span
                class="shrink-0 rounded-full border px-2 py-0.5 text-[10px] font-semibold {sent.spec.enabled
                  ? 'border-teal-500/40 bg-teal-500/15 text-teal-200'
                  : 'border-slate-700 bg-slate-800 text-slate-400'}"
              >
                {sent.spec.enabled ? 'Armed' : 'Paused'}
              </span>
            </div>

            <div class="flex flex-wrap gap-x-3 gap-y-1 text-[11px] font-mono text-slate-300">
              <span>Stage-1 polls ($0): {sent.stage1_polls}</span>
              <span>Stage-2 triggers: {sent.stage2_triggers}</span>
              {#if sent.snoozed_until_ms}
                <span class="text-amber-300">Snoozed until {formatTs(sent.snoozed_until_ms)}</span>
              {/if}
            </div>

            {#if sent.last_summary}
              <p class="text-xs text-slate-400 break-words">{sent.last_summary}</p>
            {/if}

            <div class="flex flex-wrap gap-2">
              <button
                type="button"
                data-testid="sentinel-toggle-btn"
                disabled={busyKey === `sent-toggle:${sent.spec.id}`}
                class="touch-target rounded-xl border border-slate-700 bg-slate-900/70 px-3 text-xs font-medium text-slate-200"
                onclick={() => void handleToggleSentinel(sent)}
              >
                {sent.spec.enabled ? 'Pause' : 'Arm'}
              </button>
              <button
                type="button"
                data-testid="sentinel-dry-run-btn"
                disabled={busyKey === `sent-run:${sent.spec.id}:true`}
                class="touch-target rounded-xl border border-sky-500/40 bg-sky-500/10 px-3 text-xs font-semibold text-sky-200"
                onclick={() => void handleRunSentinel(sent, true)}
              >
                Dry-Run
              </button>
              <button
                type="button"
                data-testid="sentinel-run-now-btn"
                disabled={busyKey === `sent-run:${sent.spec.id}:false`}
                class="touch-target rounded-xl bg-teal-400 px-3 text-xs font-semibold text-slate-950"
                onclick={() => void handleRunSentinel(sent, false)}
              >
                Run Now
              </button>
              <button
                type="button"
                data-testid="sentinel-snooze-btn"
                disabled={busyKey === `sent-snooze:${sent.spec.id}`}
                class="touch-target rounded-xl border border-amber-500/40 bg-amber-500/10 px-3 text-xs font-medium text-amber-200"
                onclick={() => void handleSnoozeSentinel(sent, 3600)}
              >
                Snooze 1h
              </button>
            </div>
          </article>
        {/each}
      </div>

      <!-- Recent Proactive Runs -->
      {#if proactiveRuns.length > 0}
        <div
          class="rounded-2xl border border-slate-800 bg-[#121721] p-3 space-y-2"
          data-testid="proactive-runs-list"
        >
          <h2 class="text-xs font-semibold uppercase tracking-wide text-slate-300">
            Recent Proactive Runs
          </h2>
          <div class="space-y-1.5">
            {#each proactiveRuns.slice(0, 8) as run (run.run_id)}
              <div class="rounded-xl border border-slate-800/80 bg-[#0b0e13] px-2.5 py-2 text-xs">
                <div class="flex flex-wrap items-center justify-between gap-1">
                  <span class="font-semibold text-slate-200">{run.source_name}</span>
                  <span class="font-mono text-[10px] text-slate-400">
                    {run.dry_run ? 'dry-run' : run.status} · {formatTs(run.finished_at_ms)}
                  </span>
                </div>
                <div class="text-slate-400 break-words">{run.summary}</div>
              </div>
            {/each}
          </div>
        </div>
      {/if}
    </section>

  <!-- ====================================================================== -->
  <!-- SUB-TAB 3: UNIFIED TASK WATCHES (ALL PROVIDERS)                        -->
  <!-- ====================================================================== -->
  {:else if subTab === 'watches'}
    <section class="space-y-3" data-testid="atlas-watches-section">
      <div class="rounded-2xl border border-slate-800 bg-[#121721] p-3 space-y-2.5">
        <div class="flex flex-wrap items-center justify-between gap-2">
          <div>
            <h2 class="text-xs font-semibold uppercase tracking-wide text-slate-200">
              Task Watches ({watches.length})
            </h2>
            <p class="text-[11px] text-slate-400">
              Unified watcher across Quartermaster, systemd --user units, Meridian DAG runs, and GitHub PRs.
            </p>
          </div>
          <button
            type="button"
            data-testid="watch-add-toggle"
            class="touch-target shrink-0 rounded-xl border border-teal-500/40 bg-teal-500/10 px-3 text-xs font-semibold text-teal-200 hover:bg-teal-500/20"
            onclick={() => (showAddWatch = !showAddWatch)}
          >
            {showAddWatch ? 'Close' : '+ Add Watch'}
          </button>
        </div>

        <div class="flex flex-col gap-2 sm:flex-row sm:items-center">
          <select
            bind:value={watchKindFilter}
            onchange={() => void refreshWatchesData()}
            aria-label="Filter watches by kind"
            data-testid="watch-kind-filter"
            class="mobile-safe-input rounded-xl border border-slate-700/80 bg-[#0b0e13] px-3 py-2 text-slate-100"
          >
            <option value="">All kinds</option>
            <option value="quartermaster">quartermaster</option>
            <option value="systemd_unit">systemd_unit</option>
            <option value="meridian_run">meridian_run</option>
            <option value="github_pr">github_pr</option>
          </select>

          <div class="flex flex-wrap gap-1.5">
            <button
              type="button"
              data-testid="watch-status-active-btn"
              class="touch-target rounded-xl border px-3 text-xs font-medium transition {watchStatusFilter === 'active'
                ? 'border-teal-400/60 bg-teal-500/15 text-teal-100'
                : 'border-slate-700/80 bg-slate-900/70 text-slate-300'}"
              onclick={() => {
                watchStatusFilter = 'active';
                void refreshWatchesData();
              }}
            >
              Active
            </button>
            <button
              type="button"
              data-testid="watch-status-all-btn"
              class="touch-target rounded-xl border px-3 text-xs font-medium transition {watchStatusFilter === 'all'
                ? 'border-teal-400/60 bg-teal-500/15 text-teal-100'
                : 'border-slate-700/80 bg-slate-900/70 text-slate-300'}"
              onclick={() => {
                watchStatusFilter = 'all';
                void refreshWatchesData();
              }}
            >
              All History
            </button>
          </div>
        </div>

        {#if showAddWatch}
          <form
            data-testid="watch-add-form"
            class="space-y-2 rounded-xl border border-slate-700/80 bg-[#0b0e13] p-3"
            onsubmit={(ev) => {
              ev.preventDefault();
              void handleAddWatch();
            }}
          >
            <div class="grid grid-cols-1 gap-2 sm:grid-cols-2">
              <select
                bind:value={newWatchKind}
                aria-label="Watch kind"
                data-testid="watch-add-kind"
                class="mobile-safe-input rounded-xl border border-slate-700 bg-[#121721] px-3 py-2 text-slate-100"
              >
                <option value="quartermaster">quartermaster</option>
                <option value="systemd_unit">systemd_unit</option>
                <option value="meridian_run">meridian_run</option>
                <option value="github_pr">github_pr</option>
              </select>
              <input
                type="text"
                bind:value={newWatchTarget}
                placeholder={watchTargetPlaceholder(newWatchKind)}
                aria-label="Watch target"
                data-testid="watch-add-target"
                class="mobile-safe-input rounded-xl border border-slate-700 bg-[#121721] px-3 py-2 font-mono text-slate-100 placeholder-slate-400"
              />
            </div>
            <div class="grid grid-cols-1 gap-2 sm:grid-cols-2">
              <input
                type="text"
                bind:value={newWatchLabel}
                placeholder="Optional label..."
                aria-label="Watch label"
                data-testid="watch-add-label"
                class="mobile-safe-input rounded-xl border border-slate-700 bg-[#121721] px-3 py-2 text-slate-100 placeholder-slate-400"
              />
              {#if newWatchKind === 'systemd_unit'}
                <input
                  type="text"
                  bind:value={newWatchLogPath}
                  placeholder="Optional log file path (4 KiB tail)..."
                  aria-label="Log file path"
                  data-testid="watch-add-log-path"
                  class="mobile-safe-input rounded-xl border border-slate-700 bg-[#121721] px-3 py-2 font-mono text-slate-100 placeholder-slate-400"
                />
              {/if}
            </div>
            <div class="space-y-2 rounded-xl border border-slate-800 bg-[#121721]/60 p-2.5">
              <div class="flex flex-wrap items-center justify-between gap-2">
                <label
                  for="watch-followup-prompt-input"
                  class="text-[11px] font-semibold uppercase tracking-wide text-slate-300"
                >
                  Optional Follow-up Action
                </label>
                <div class="flex items-center gap-1.5">
                  <label for="watch-followup-max-runs" class="text-[11px] text-slate-400">
                    Max runs
                  </label>
                  <select
                    id="watch-followup-max-runs"
                    bind:value={newWatchFollowUpMaxRuns}
                    aria-label="Follow-up max runs"
                    data-testid="watch-add-followup-max-runs"
                    class="mobile-safe-input rounded-lg border border-slate-700 bg-[#0b0e13] px-2 py-1 text-slate-100"
                  >
                    <option value={1}>1</option>
                    <option value={2}>2</option>
                    <option value={3}>3</option>
                  </select>
                </div>
              </div>
              <textarea
                id="watch-followup-prompt-input"
                rows={2}
                bind:value={newWatchFollowUpPrompt}
                placeholder="Optional follow-up prompt to run as a Meridian turn on trigger (e.g. Review this PR and report blockers)..."
                aria-label="Follow-up prompt"
                data-testid="watch-add-followup-prompt"
                class="mobile-safe-input w-full rounded-xl border border-slate-700 bg-[#0b0e13] px-3 py-2 text-slate-100 placeholder-slate-400"
              ></textarea>
              <div class="space-y-1">
                <div class="text-[11px] text-slate-400">Trigger states</div>
                <div
                  class="flex flex-wrap gap-1.5"
                  data-testid="watch-add-followup-triggers"
                >
                  {#each WATCH_FOLLOW_UP_TRIGGER_OPTIONS as trig}
                    <button
                      type="button"
                      data-testid={`watch-trigger-${trig}`}
                      aria-pressed={newWatchFollowUpOn.includes(trig)}
                      class="touch-target rounded-lg border px-2.5 font-mono text-[11px] font-medium transition {newWatchFollowUpOn.includes(
                        trig,
                      )
                        ? 'border-violet-400/60 bg-violet-500/20 text-violet-100'
                        : 'border-slate-700/80 bg-[#0b0e13] text-slate-400'}"
                      onclick={() => toggleWatchFollowUpTrigger(trig)}
                    >
                      {trig}
                    </button>
                  {/each}
                </div>
              </div>
            </div>
            <button
              type="submit"
              data-testid="watch-add-submit-btn"
              disabled={busyKey === 'add-watch' || !newWatchTarget.trim()}
              class="touch-target rounded-xl bg-teal-400 px-4 text-xs font-semibold text-slate-950 hover:bg-teal-300 disabled:opacity-40"
            >
              Start Watching
            </button>
          </form>
        {/if}
      </div>

      {#if watches.length === 0}
        <div
          data-testid="watches-empty"
          class="rounded-2xl border border-slate-800 bg-[#121721] p-4 text-xs text-slate-400"
        >
          No watches match this filter. Watches are auto-registered on Quartermaster dispatches and background DAG runs, or added manually above.
        </div>
      {:else}
        <div class="space-y-2" data-testid="watches-list">
          {#each watches as w (w.watch_id)}
            <article
              data-testid="watch-card"
              class="rounded-2xl border border-slate-800 bg-[#121721] p-3 space-y-2"
            >
              <div class="flex flex-wrap items-start justify-between gap-2">
                <div class="min-w-0 flex-1 space-y-1">
                  <div class="flex flex-wrap items-center gap-1.5 text-xs">
                    <span class="rounded-md border border-slate-700 bg-slate-900 px-2 py-0.5 font-mono text-[10px] font-semibold text-teal-200">
                      {w.kind}
                    </span>
                    <span
                      data-testid="watch-state-badge"
                      class="rounded-full border px-2 py-0.5 text-[10px] font-semibold {watchStateBadgeTone(w.last_state)}"
                    >
                      {w.last_state}
                    </span>
                    <span class="rounded-full border border-slate-700/80 bg-slate-900/70 px-2 py-0.5 text-[10px] text-slate-400">
                      {w.status} · {w.source}
                    </span>
                    {#if w.follow_up_prompt}
                      <span
                        data-testid="watch-followup-badge"
                        class="rounded-full border px-2 py-0.5 text-[10px] font-semibold {w.follow_up_runs_count > 0
                          ? 'border-amber-400/50 bg-amber-500/15 text-amber-200'
                          : 'border-violet-400/50 bg-violet-500/15 text-violet-200'}"
                      >
                        {#if w.follow_up_runs_count > 0}
                          follow-up triggered ({w.follow_up_runs_count}/{w.follow_up_max_runs})
                        {:else}
                          follow-up configured
                        {/if}
                      </span>
                    {/if}
                  </div>
                  <div class="font-mono text-xs font-semibold text-slate-100 break-all">
                    {w.target}
                  </div>
                  {#if w.label || w.title}
                    <div class="text-xs text-slate-300 break-words">
                      {w.label ?? w.title}
                    </div>
                  {/if}
                </div>

                {#if w.status === 'active'}
                  <button
                    type="button"
                    data-testid="watch-cancel-btn"
                    disabled={busyKey === `watch-cancel:${w.watch_id}`}
                    class="touch-target shrink-0 rounded-xl border border-rose-500/40 bg-rose-500/10 px-3 text-xs font-medium text-rose-200 hover:bg-rose-500/20 disabled:opacity-40"
                    onclick={() => void handleCancelWatch(w)}
                  >
                    Cancel
                  </button>
                {/if}
              </div>

              {#if w.follow_up_prompt}
                <div
                  data-testid="watch-followup-details"
                  class="rounded-xl border border-violet-500/25 bg-violet-500/5 px-2.5 py-2 space-y-1 text-[11px] text-slate-300"
                >
                  <div class="flex flex-wrap items-center gap-x-2 gap-y-0.5 font-mono text-[10px] text-violet-200">
                    <span>on: {(w.follow_up_on ?? []).join(', ') || 'done, failed, needs_you'}</span>
                    <span>runs: {w.follow_up_runs_count}/{w.follow_up_max_runs}</span>
                    {#if w.follow_up_last_run_id}
                      <span data-testid="watch-followup-last-run" class="text-amber-200 break-all">
                        last run: {w.follow_up_last_run_id}
                      </span>
                    {/if}
                  </div>
                  <p class="break-words text-slate-300">{w.follow_up_prompt}</p>
                </div>
              {/if}

              {#if w.last_summary}
                <p class="text-xs text-slate-300 break-words">{w.last_summary}</p>
              {/if}
              {#if w.last_error}
                <p class="rounded-lg border border-rose-500/30 bg-rose-500/10 px-2.5 py-1.5 text-[11px] text-rose-200 break-words">
                  Poll error ({w.consecutive_errors}): {w.last_error}
                </p>
              {/if}

              <div class="flex flex-wrap gap-x-3 gap-y-1 font-mono text-[11px] text-slate-400">
                <span>polled: {formatTs(w.last_polled_at_ms)}</span>
                <span>expires: {formatTs(w.expires_at_ms)}</span>
                <span>every {w.poll_interval_secs}s</span>
              </div>
            </article>
          {/each}
        </div>
      {/if}
    </section>

  <!-- ====================================================================== -->
  <!-- SUB-TAB 4: PROGRESSIVE TOOLS, SKILLS & COMPACTION/KV-CACHE             -->
  <!-- ====================================================================== -->
  {:else if subTab === 'tools'}
    <section class="space-y-3" data-testid="atlas-tools-section">
      <!-- Tier-0 Budget & Thread Compaction Card -->
      <div class="rounded-2xl border border-slate-800 bg-[#121721] p-3 space-y-2">
        <div class="flex flex-wrap items-center justify-between gap-2">
          <div>
            <div class="text-xs font-semibold text-slate-100">
              3-Stage Progressive Tool &amp; Skill Loading
            </div>
            <div class="text-[11px] text-slate-400 font-mono">
              Tier-0 base prompt: {catalogTools?.tier0_tokens ?? 0} / {catalogTools?.tier0_max_tokens ?? 2500} tokens ({catalogTools?.server_directory.length ?? 0} servers)
            </div>
          </div>
          <span class="rounded-full border border-teal-500/40 bg-teal-500/15 px-2.5 py-0.5 text-[10px] font-semibold text-teal-200">
            admitter excluded (3 layers)
          </span>
        </div>

        {#if threadContext}
          <div class="flex flex-wrap items-center justify-between gap-2 rounded-xl border border-slate-800 bg-[#0b0e13] px-3 py-2 text-xs">
            <div class="space-y-0.5">
              <div class="font-mono text-teal-200">
                KV-Cache Hit: {(threadContext.telemetry.cache_hit_ratio_bps / 100).toFixed(1)}% ·
                T0:{threadContext.telemetry.tier0_tokens} T1:{threadContext.telemetry.tier1_tokens} T2:{threadContext.telemetry.tier2_tokens} T3:{threadContext.telemetry.tier3_tokens}
              </div>
              <div class="text-[11px] text-slate-400">
                Mounted tools: {threadContext.mounted_tools.length} · Skills: {threadContext.mounted_skills.length} · Compaction nodes: {threadContext.compaction_nodes.length}
              </div>
            </div>
            <button
              type="button"
              data-testid="atlas-compact-thread-btn"
              disabled={busyKey === 'compact-thread'}
              class="touch-target rounded-xl border border-slate-700 bg-slate-900 px-3 text-xs font-medium text-slate-200 hover:border-teal-400/60"
              onclick={() => void handleCompactActiveThread()}
            >
              Compact Thread
            </button>
          </div>
        {/if}

        <form
          class="flex flex-col gap-2 sm:flex-row"
          onsubmit={(ev) => {
            ev.preventDefault();
            void refreshToolsData();
          }}
        >
          <input
            type="search"
            bind:value={toolSearch}
            placeholder="Search tools across 14 mcp-mux servers..."
            aria-label="Search progressive tools"
            data-testid="catalog-tool-search"
            class="mobile-safe-input min-w-0 flex-1 rounded-xl border border-slate-700/80 bg-[#0b0e13] px-3 py-2 text-slate-100 placeholder-slate-400"
          />
          <select
            bind:value={toolServerFilter}
            onchange={() => void refreshToolsData()}
            aria-label="Filter by server"
            class="mobile-safe-input rounded-xl border border-slate-700/80 bg-[#0b0e13] px-3 py-2 text-slate-100"
          >
            <option value="">All servers</option>
            {#each catalogTools?.server_directory ?? [] as srv (srv.name)}
              <option value={srv.name}>{srv.name}</option>
            {/each}
          </select>
          <button
            type="submit"
            class="touch-target shrink-0 rounded-xl bg-teal-400 px-4 text-xs font-semibold text-slate-950"
          >
            Filter
          </button>
        </form>
      </div>

      <!-- Tool List -->
      <div class="space-y-2">
        <h2 class="text-xs font-semibold uppercase tracking-wide text-slate-300 px-1">
          Tools ({catalogTools?.tools.length ?? 0})
        </h2>
        {#each (catalogTools?.tools ?? []).slice(0, 24) as t (t.tool_id)}
          <div
            data-testid="catalog-tool-card"
            class="flex flex-wrap items-center justify-between gap-2 rounded-2xl border border-slate-800 bg-[#121721] p-3"
          >
            <div class="min-w-0 flex-1 space-y-0.5">
              <div class="flex flex-wrap items-center gap-1.5">
                <span class="font-mono text-xs font-semibold text-slate-100 break-all">
                  {t.tool_id}
                </span>
                <span class="rounded-md bg-slate-800 px-1.5 py-0.5 font-mono text-[10px] text-slate-300">
                  {t.capability}
                </span>
                <span class="font-mono text-[10px] text-slate-500">~{t.estimated_tokens} tok</span>
              </div>
              <p class="text-xs text-slate-400 break-words">{t.description}</p>
            </div>
            <button
              type="button"
              data-testid="catalog-mount-btn"
              disabled={t.mounted || busyKey === `mount:${t.tool_id}`}
              class="touch-target shrink-0 rounded-xl px-3 text-xs font-semibold {t.mounted
                ? 'border border-teal-500/40 bg-teal-500/15 text-teal-200'
                : 'border border-slate-700 bg-slate-900 text-slate-100 hover:border-teal-400/60'}"
              onclick={() => void handleMountTool(t.tool_id)}
            >
              {t.mounted ? 'Mounted' : 'Mount'}
            </button>
          </div>
        {/each}
      </div>

      <!-- Progressive Skills -->
      <div class="space-y-2">
        <h2 class="text-xs font-semibold uppercase tracking-wide text-slate-300 px-1">
          Progressive Skills ({catalogSkills.length})
        </h2>
        {#each catalogSkills as sk (sk.skill_id)}
          <div
            data-testid="catalog-skill-card"
            class="flex flex-wrap items-center justify-between gap-2 rounded-2xl border border-slate-800 bg-[#121721] p-3"
          >
            <div class="min-w-0 flex-1 space-y-1">
              <div class="flex flex-wrap items-center gap-1.5">
                <span class="text-sm font-semibold text-slate-100">{sk.title}</span>
                <span class="font-mono text-[10px] text-slate-400">~{sk.estimated_tokens} tok</span>
              </div>
              <p class="text-xs text-slate-400 break-words">{sk.description}</p>
              <div class="flex flex-wrap gap-1">
                {#each sk.tags as tag (tag)}
                  <span class="rounded-full bg-slate-800 px-2 py-0.5 text-[10px] text-slate-300">
                    {tag}
                  </span>
                {/each}
              </div>
            </div>
            <button
              type="button"
              data-testid="catalog-load-skill-btn"
              disabled={sk.loaded || busyKey === `skill:${sk.skill_id}`}
              class="touch-target shrink-0 rounded-xl px-3 text-xs font-semibold {sk.loaded
                ? 'border border-teal-500/40 bg-teal-500/15 text-teal-200'
                : 'border border-sky-500/40 bg-sky-500/10 text-sky-200 hover:bg-sky-500/20'}"
              onclick={() => void handleLoadSkill(sk.skill_id)}
            >
              {sk.loaded ? 'Loaded' : 'Load Skill'}
            </button>
          </div>
        {/each}
      </div>
    </section>

  <!-- ====================================================================== -->
  <!-- SUB-TAB 4: MCP-MUX HEALTH & TOKEN-EXPIRY DASHBOARD                     -->
  <!-- ====================================================================== -->
  {:else}
    <section class="space-y-3" data-testid="atlas-mcp-section">
      <!-- Token Health & Security Card -->
      <div
        class="rounded-2xl border border-slate-800 bg-[#121721] p-3 space-y-2"
        data-testid="mcp-token-health-card"
      >
        <div class="flex flex-wrap items-center justify-between gap-2">
          <div>
            <h2 class="text-sm font-semibold text-slate-100">mcp-mux Bearer Token Health</h2>
            <div class="font-mono text-[11px] text-slate-400 break-all">
              {mcpHealth?.base_url ?? 'http://127.0.0.1:4150'}
            </div>
          </div>
          <span
            data-testid="mcp-token-expiry-badge"
            class="rounded-full border px-2.5 py-0.5 text-[11px] font-semibold {tokenStatusTone(
              mcpHealth?.token_health.expiry_status ?? 'not_configured',
            )}"
          >
            {mcpHealth?.token_health.expiry_status ?? 'loading'}
          </span>
        </div>

        <div class="grid grid-cols-1 gap-2 text-xs sm:grid-cols-3">
          <div class="rounded-xl border border-slate-800 bg-[#0b0e13] p-2.5">
            <div class="text-[11px] text-slate-400">Token Permissions</div>
            <div class="font-mono text-slate-100">
              {mcpHealth?.token_health.mode_octal ?? '—'} ·
              {mcpHealth?.token_health.permissions_ok_0600 ? '0600 OK' : 'Check chmod 600'}
            </div>
          </div>
          <div class="rounded-xl border border-slate-800 bg-[#0b0e13] p-2.5">
            <div class="text-[11px] text-slate-400">Token Age</div>
            <div class="font-mono text-slate-100">
              {mcpHealth?.token_health.age_hours != null
                ? `${mcpHealth.token_health.age_hours.toFixed(1)}h`
                : 'n/a'}
            </div>
          </div>
          <div class="rounded-xl border border-slate-800 bg-[#0b0e13] p-2.5">
            <div class="text-[11px] text-slate-400">Admitter Boundary</div>
            <div class="font-mono text-teal-200">
              {mcpHealth?.admitter_excluded_layers ?? 3}-Layer Hard Exclude
            </div>
          </div>
        </div>
      </div>

      <!-- 14 Allowed Servers Grid -->
      <div class="grid grid-cols-1 gap-2 sm:grid-cols-2">
        {#each mcpHealth?.servers ?? [] as srv (srv.name)}
          <div
            data-testid="mcp-server-health-card"
            class="rounded-2xl border border-slate-800 bg-[#121721] p-3 space-y-1.5"
          >
            <div class="flex flex-wrap items-center justify-between gap-2">
              <span class="font-mono text-sm font-semibold text-slate-100">{srv.name}</span>
              <span
                class="rounded-full border px-2 py-0.5 text-[10px] font-semibold {srv.reachable
                  ? 'border-teal-500/40 bg-teal-500/15 text-teal-200'
                  : 'border-amber-500/40 bg-amber-500/15 text-amber-200'}"
              >
                {srv.reachable ? 'Healthy' : 'Degraded'}
              </span>
            </div>
            <div class="flex flex-wrap gap-3 font-mono text-[11px] text-slate-400">
              <span>permits: {srv.available_permits}/{srv.max_permits}</span>
              <span>tools: {srv.cached_tool_count}</span>
              <span>{srv.allowed ? 'allowlisted' : 'blocked'}</span>
            </div>
          </div>
        {/each}
      </div>
    </section>
  {/if}
</div>
