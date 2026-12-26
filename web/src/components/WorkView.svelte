<script lang="ts">
  import {
    cancelWorkNode,
    promoteWorkNode,
    steerTurn,
    steerWorkNode,
  } from '../lib/api';
  import type {
    ConcurrencyLimits,
    CriticVerdictRecord,
    TaskEdgeRecord,
    TaskNodeRecord,
    TurnSummary,
  } from '../lib/types';

  interface Props {
    nodes: TaskNodeRecord[];
    edges: TaskEdgeRecord[];
    criticVerdicts: CriticVerdictRecord[];
    turns: TurnSummary[];
    limits: ConcurrencyLimits | null;
    onRefresh: () => Promise<void>;
    onInspectProvenance?: (targetId: string) => void;
  }

  let { nodes, edges, criticVerdicts, turns, limits, onRefresh, onInspectProvenance }: Props =
    $props();

  let steerTextByNode = $state<Record<string, string>>({});
  let turnSteerText = $state('');
  let expandedNodeIds = $state<Record<string, boolean>>({});
  let busyId = $state<string | null>(null);
  let feedback = $state<{ tone: 'ok' | 'err'; text: string } | null>(null);

  const turnById = $derived.by(() => {
    const map = new Map<string, TurnSummary>();
    for (const t of turns) map.set(t.turn_id, t);
    return map;
  });

  const groupedByTurn = $derived.by(() => {
    const map = new Map<string, TaskNodeRecord[]>();
    for (const n of nodes) {
      const list = map.get(n.turn_id) ?? [];
      list.push(n);
      map.set(n.turn_id, list);
    }
    return Array.from(map.entries()).map(([turnId, turnNodes]) => {
      const turn = turnById.get(turnId) ?? null;
      const turnEdges = edges.filter((e) => e.turn_id === turnId);
      const sortedNodes = [...turnNodes]
        .sort((a, b) => a.depth - b.depth || b.priority - a.priority)
        .map((node) => ({
          node,
          incomingEdges: turnEdges.filter((e) => e.to_node_id === node.node_id),
        }));
      const budgetSpent =
        turn?.budget && turn?.usage
          ? turn.usage.cost_microdollars + turn.usage.reserved_cost_microdollars
          : null;
      const budgetMax = turn?.budget ? turn.budget.max_cost_microdollars : null;
      const budgetPercent =
        budgetSpent !== null && budgetMax !== null ? budgetPct(budgetSpent, budgetMax) : 0;

      return {
        turnId,
        threadId: turn?.thread_id ?? '',
        turn,
        budgetSpent,
        budgetMax,
        budgetPercent,
        nodes: sortedNodes,
        edges: turnEdges,
        verdicts: criticVerdicts.filter((v) => v.turn_id === turnId),
      };
    });
  });

  function formatCondition(e: TaskEdgeRecord): string {
    switch (e.condition.type) {
      case 'on_success':
        return 'OnSuccess';
      case 'on_failure':
        return 'OnFailure';
      case 'on_any':
        return 'OnAny';
      case 'quorum':
        return `Quorum(${e.condition.min_succeeded ?? 1}/${e.condition.group_id ?? 'group'})`;
    }
  }

  function nodeTitle(n: TaskNodeRecord): string {
    switch (n.node_kind.kind) {
      case 'subagent':
        return `${n.node_kind.harness ?? 'worker'}: ${n.node_kind.objective ?? 'Subagent'}`;
      case 'llm_step':
        return `LLM (${n.node_kind.tier ?? 't1'}): ${n.node_kind.prompt ?? 'Step'}`;
      case 'tool_batch':
        return `Tool Batch (${n.node_kind.calls?.length ?? 0} read calls)`;
      case 'barrier_merge':
        return 'Barrier Merge / Synthesize';
      case 'verifier':
        return `Critic (${n.node_kind.critic_family ?? 'cross-family'})`;
      case 'approval_gate':
        return `Approval Gate (${n.node_kind.intent_id ?? ''})`;
    }
  }

  function workerBadgeTone(state: string): string {
    switch (state) {
      case 'running':
      case 'provisioning':
        return 'border-sky-500/40 bg-sky-500/15 text-sky-200';
      case 'verifying':
        return 'border-purple-500/40 bg-purple-500/15 text-purple-200';
      case 'succeeded':
      case 'reaped':
        return 'border-teal-500/40 bg-teal-500/15 text-teal-200';
      case 'failed':
      case 'timed_out':
      case 'cancelled':
        return 'border-rose-500/40 bg-rose-500/15 text-rose-200';
      case 'ready':
        return 'border-amber-500/40 bg-amber-500/15 text-amber-200';
      default:
        return 'border-slate-700 bg-slate-800/80 text-slate-300';
    }
  }

  function isNodeActive(n: TaskNodeRecord): boolean {
    return (
      n.state === 'pending' ||
      n.state === 'ready' ||
      n.state === 'provisioning' ||
      n.state === 'running' ||
      n.state === 'verifying'
    );
  }

  function formatUsd(micro: number): string {
    return `$${(micro / 1_000_000).toFixed(4)}`;
  }

  function budgetPct(used: number, max: number): number {
    if (max <= 0) return 0;
    return Math.min(100, Math.round((used / max) * 100));
  }

  async function handleSteerNode(node: TaskNodeRecord, threadId: string) {
    const directive = (steerTextByNode[node.node_id] ?? '').trim();
    if (!directive) return;
    busyId = node.node_id;
    feedback = null;
    try {
      await steerWorkNode(node.node_id, threadId, node.turn_id, directive);
      steerTextByNode = { ...steerTextByNode, [node.node_id]: '' };
      feedback = { tone: 'ok', text: `Live steer delivered to worker ${node.node_id.slice(-6)}.` };
      await onRefresh();
    } catch (e) {
      feedback = { tone: 'err', text: e instanceof Error ? e.message : String(e) };
    } finally {
      busyId = null;
    }
  }

  async function handleCancelNode(node: TaskNodeRecord, threadId: string) {
    busyId = node.node_id;
    feedback = null;
    try {
      await cancelWorkNode(node.node_id, threadId, node.turn_id);
      feedback = {
        tone: 'ok',
        text: `Cancelled worker subtree ${node.node_id.slice(-6)} and refunded unused budget.`,
      };
      await onRefresh();
    } catch (e) {
      feedback = { tone: 'err', text: e instanceof Error ? e.message : String(e) };
    } finally {
      busyId = null;
    }
  }

  async function handlePromoteNode(node: TaskNodeRecord, threadId: string) {
    busyId = node.node_id;
    feedback = null;
    try {
      await promoteWorkNode(node.node_id, threadId, node.turn_id);
      feedback = { tone: 'ok', text: `Promoted speculative node ${node.node_id.slice(-6)}.` };
      await onRefresh();
    } catch (e) {
      feedback = { tone: 'err', text: e instanceof Error ? e.message : String(e) };
    } finally {
      busyId = null;
    }
  }

  async function handleSteerTurn(threadId: string, preemptive: boolean) {
    const directive = turnSteerText.trim();
    if (!directive) return;
    feedback = null;
    try {
      await steerTurn(threadId, directive, preemptive);
      turnSteerText = '';
      feedback = {
        tone: 'ok',
        text: preemptive ? 'Preemptive interrupt dispatched.' : 'Soft steer injected into active work graph.',
      };
      await onRefresh();
    } catch (e) {
      feedback = { tone: 'err', text: e instanceof Error ? e.message : String(e) };
    }
  }
</script>

<div class="mx-auto flex w-full max-w-4xl flex-col gap-3 py-4" data-testid="work-view">
  <!-- Global Concurrency Limit Gauges (8 LLM / 2 interactive reserve, 4 subprocesses, 4 per MCP) -->
  {#if limits}
    <section
      data-testid="concurrency-limits-bar"
      class="grid grid-cols-1 gap-2 rounded-2xl border border-slate-800/80 bg-[#10151f] p-3 sm:grid-cols-3"
    >
      <div class="rounded-xl border border-slate-800 bg-[#0a0e14] p-2.5">
        <div class="text-[11px] text-slate-400">LLM Slots (2 Chat Reserved)</div>
        <div class="mt-0.5 font-mono text-sm font-semibold text-teal-200">
          {limits.available_shared_llm + limits.available_interactive_reserve} / {limits.global_llm_slots} free
        </div>
      </div>
      <div class="rounded-xl border border-slate-800 bg-[#0a0e14] p-2.5">
        <div class="text-[11px] text-slate-400">agy / pi Subprocesses</div>
        <div class="mt-0.5 font-mono text-sm font-semibold text-sky-200">
          {limits.available_subprocesses} / {limits.global_subprocess_slots} free
        </div>
      </div>
      <div class="rounded-xl border border-slate-800 bg-[#0a0e14] p-2.5">
        <div class="text-[11px] text-slate-400">Per-MCP Server Limit</div>
        <div class="mt-0.5 font-mono text-sm font-semibold text-slate-200">
          max {limits.per_mcp_server_slots} concurrent
        </div>
      </div>
    </section>
  {/if}

  {#if feedback}
    <div
      role="status"
      data-testid="work-feedback"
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

  {#if groupedByTurn.length === 0}
    <div class="rounded-2xl border border-slate-800/80 bg-[#10151f]/80 p-6 text-center space-y-1.5">
      <div class="text-sm font-semibold text-slate-200">No Active Task DAGs</div>
      <p class="text-xs text-slate-400">
        Multi-step background workflows, isolated <span class="font-mono text-teal-300">agy</span>/<span class="font-mono text-teal-300">pi</span> workers (depth ≤ 3), and cross-family Critic passes appear here live.
      </p>
    </div>
  {:else}
    {#each groupedByTurn as graph (graph.turnId)}
      <section
        data-testid="work-graph-card"
        class="rounded-2xl border border-slate-800 bg-[#10151f] p-4 space-y-3"
      >
        <div class="flex flex-wrap items-center justify-between gap-2">
          <div class="min-w-0">
            <div class="flex flex-wrap items-center gap-1.5">
              <span class="font-mono text-xs font-semibold text-slate-100">
                Work Graph · {graph.turnId.slice(-8)}
              </span>
              {#if graph.turn}
                <span class="rounded-md border border-slate-700 bg-slate-900 px-2 py-0.5 text-[11px] text-teal-200">
                  turn:{graph.turn.state}
                </span>
              {/if}
            </div>
            <div class="mt-0.5 text-[11px] text-slate-400">
              {graph.nodes.length} nodes · {graph.edges.length} edges · {graph.verdicts.length} critic verdicts
            </div>
          </div>

          {#if graph.budgetSpent !== null && graph.budgetMax !== null}
            <div class="w-full sm:w-52 space-y-1">
              <div class="flex justify-between text-[11px] text-slate-400">
                <span>Budget (spent+leased)</span>
                <span class="font-mono text-slate-200">
                  {formatUsd(graph.budgetSpent)} / {formatUsd(graph.budgetMax)}
                </span>
              </div>
              <div class="h-1.5 w-full overflow-hidden rounded-full bg-slate-800">
                <div
                  class="h-full rounded-full {graph.budgetPercent >= 80 ? 'bg-amber-400' : 'bg-teal-400'}"
                  style="width: {graph.budgetPercent}%"
                ></div>
              </div>
            </div>
          {/if}
        </div>

        <!-- Turn-level live Steer & Preempt bar when active -->
        {#if graph.threadId && graph.turn && !['completed', 'interrupted', 'budget_exhausted', 'failed'].includes(graph.turn.state)}
          <div
            data-testid="work-turn-steer-bar"
            class="flex flex-wrap items-center gap-2 rounded-xl border border-slate-800 bg-[#0a0e14] p-2.5"
          >
            <input
              type="text"
              data-testid="work-turn-steer-input"
              bind:value={turnSteerText}
              placeholder="Live steer active DAG..."
              aria-label="Live steer active work graph"
              class="mobile-safe-input w-full sm:w-auto sm:min-w-0 sm:flex-1 rounded-xl border border-slate-700 bg-[#111620] px-3 py-2 text-slate-100 placeholder-slate-400 focus:border-teal-400 focus:outline-none"
            />
            <button
              type="button"
              data-testid="work-turn-steer-button"
              class="touch-target rounded-xl border border-teal-400/50 bg-teal-500/15 px-3 text-xs font-semibold text-teal-200"
              onclick={() => handleSteerTurn(graph.threadId, false)}
            >
              Soft Steer
            </button>
            <button
              type="button"
              data-testid="work-turn-preempt-button"
              class="touch-target rounded-xl border border-rose-500/50 bg-rose-500/15 px-3 text-xs font-semibold text-rose-200"
              onclick={() => handleSteerTurn(graph.threadId, true)}
            >
              Preempt
            </button>
          </div>
        {/if}

        <!-- Topological DAG Node List (responsive 1-col mobile, 2-col desktop) -->
        <div class="grid grid-cols-1 gap-2.5 lg:grid-cols-2">
          {#each graph.nodes as item (item.node.node_id)}
            <article
              data-testid="work-dag-node"
              data-node-id={item.node.node_id}
              class="flex flex-col justify-between gap-2.5 rounded-xl border border-slate-800 bg-[#0b0f17] p-3"
            >
              <div class="space-y-2">
                <div class="flex flex-wrap items-start justify-between gap-2">
                  <div class="min-w-0 flex-1">
                    <div class="text-xs font-semibold text-slate-100 break-words">
                      {nodeTitle(item.node)}
                    </div>
                    <div class="mt-0.5 flex flex-wrap items-center gap-1.5 text-[11px] text-slate-400">
                      <span class="font-mono">depth {item.node.depth}/3</span>
                      <span>· prio {item.node.priority}</span>
                      {#if item.node.worker_pgid}
                        <span class="font-mono">· pgid {item.node.worker_pgid}</span>
                      {/if}
                      {#if item.node.require_verification}
                        <span class="text-purple-300">· Critic rev {item.node.revision_count}/2</span>
                      {/if}
                    </div>
                  </div>
                  <div class="flex flex-wrap items-center gap-1 shrink-0">
                    {#if item.node.speculative}
                      <span class="rounded border border-amber-500/40 bg-amber-500/10 px-1.5 py-0.5 text-[10px] font-medium text-amber-200">
                        {item.node.promoted ? 'Promoted' : 'Speculative RO'}
                      </span>
                    {/if}
                    <span
                      data-testid="node-state-badge"
                      class="rounded border px-1.5 py-0.5 text-[10px] font-medium {workerBadgeTone(item.node.outcome_state ?? item.node.state)}"
                    >
                      {item.node.outcome_state ?? item.node.state}
                    </span>
                  </div>
                </div>

                {#if item.incomingEdges.length > 0}
                  <div class="flex flex-wrap gap-1">
                    {#each item.incomingEdges as e (`${e.from_node_id}-${e.to_node_id}`)}
                      <span
                        class="rounded border px-1.5 py-0.5 font-mono text-[10px] {e.satisfied
                          ? 'border-teal-500/40 bg-teal-500/10 text-teal-200'
                          : 'border-slate-700 bg-slate-900 text-slate-400'}"
                      >
                        ← {e.from_node_id.slice(-4)} ({formatCondition(e)})
                      </span>
                    {/each}
                  </div>
                {/if}

                {#if item.node.steering_directives.length > 0}
                  <div class="rounded-lg border border-teal-500/30 bg-teal-500/10 px-2.5 py-1.5 text-[11px] text-teal-200 break-words">
                    Steers: {item.node.steering_directives.join(' · ')}
                  </div>
                {/if}

                {#if item.node.error_text}
                  <div class="rounded-lg border border-rose-500/35 bg-rose-500/10 px-2.5 py-1.5 text-[11px] text-rose-200 break-words">
                    {item.node.error_text}
                  </div>
                {/if}

                {#if item.node.output_preview}
                  <div>
                    <button
                      type="button"
                      class="touch-target rounded-lg border border-slate-800 px-2.5 text-[11px] text-slate-300"
                      onclick={() =>
                        (expandedNodeIds = {
                          ...expandedNodeIds,
                          [item.node.node_id]: !expandedNodeIds[item.node.node_id],
                        })}
                    >
                      {expandedNodeIds[item.node.node_id] ? 'Hide Output ▴' : 'Show Output ▾'}
                    </button>
                    {#if expandedNodeIds[item.node.node_id]}
                      <pre class="mt-1.5 max-h-40 max-w-full overflow-auto rounded-lg border border-slate-800 bg-black/40 p-2 font-mono text-[11.5px] text-teal-100">{item.node.output_preview}</pre>
                    {/if}
                  </div>
                {/if}
              </div>

              <!-- Per-node live Steer / Cancel / Promote Controls -->
              {#if graph.threadId && (isNodeActive(item.node) || (item.node.speculative && !item.node.promoted))}
                <div class="space-y-2 border-t border-slate-800/80 pt-2">
                  {#if isNodeActive(item.node)}
                    <div class="flex items-center gap-1.5">
                      <input
                        type="text"
                        data-testid="worker-steer-input"
                        value={steerTextByNode[item.node.node_id] ?? ''}
                        oninput={(ev) => {
                          steerTextByNode = {
                            ...steerTextByNode,
                            [item.node.node_id]: (ev.currentTarget as HTMLInputElement).value,
                          };
                        }}
                        placeholder="Steer worker..."
                        aria-label="Steer worker"
                        class="mobile-safe-input min-w-0 flex-1 rounded-xl border border-slate-700 bg-[#111620] px-2.5 py-1.5 text-slate-100 placeholder-slate-400"
                      />
                      <button
                        type="button"
                        data-testid="worker-steer-button"
                        disabled={busyId === item.node.node_id}
                        class="touch-target shrink-0 rounded-xl border border-teal-400/50 bg-teal-500/15 px-3 text-xs font-medium text-teal-200"
                        onclick={() => handleSteerNode(item.node, graph.threadId)}
                      >
                        Steer
                      </button>
                    </div>
                  {/if}
                  <div class="flex flex-wrap items-center gap-1.5">
                    {#if isNodeActive(item.node)}
                      <button
                        type="button"
                        data-testid="worker-cancel-button"
                        disabled={busyId === item.node.node_id}
                        class="touch-target flex-1 rounded-xl border border-rose-500/40 bg-rose-500/10 px-3 text-xs font-medium text-rose-200"
                        onclick={() => handleCancelNode(item.node, graph.threadId)}
                      >
                        Cancel Subtree
                      </button>
                    {/if}
                    {#if item.node.speculative && !item.node.promoted}
                      <button
                        type="button"
                        data-testid="worker-promote-button"
                        disabled={busyId === item.node.node_id}
                        class="touch-target flex-1 rounded-xl border border-amber-500/40 bg-amber-500/15 px-3 text-xs font-medium text-amber-200"
                        onclick={() => handlePromoteNode(item.node, graph.threadId)}
                      >
                        Promote Result
                      </button>
                    {/if}
                    {#if onInspectProvenance}
                      <button
                        type="button"
                        data-testid="worker-provenance-button"
                        class="touch-target rounded-xl border border-slate-700/80 bg-slate-900/70 px-3 text-xs font-medium text-teal-200 hover:border-teal-400/60"
                        onclick={() => onInspectProvenance?.(item.node.node_id)}
                      >
                        Provenance
                      </button>
                    {/if}
                  </div>
                </div>
              {/if}
            </article>
          {/each}
        </div>

        <!-- Cross-Family Critic Audit Trail -->
        {#if graph.verdicts.length > 0}
          <div class="rounded-xl border border-purple-500/30 bg-purple-500/5 p-3 space-y-1.5">
            <div class="text-[11px] font-semibold uppercase tracking-wider text-purple-200">
              Cross-Family Critic Loop
            </div>
            {#each graph.verdicts as v (v.event_id)}
              <div class="flex flex-wrap items-center justify-between gap-2 text-xs text-slate-300">
                <span class="font-mono text-[11px]">
                  {v.critic_family} → {v.generator_family} (round {v.revision_round}/2)
                </span>
                <span class="rounded bg-purple-500/20 px-2 py-0.5 font-mono text-[11px] text-purple-200">
                  {v.verdict.verdict}
                </span>
              </div>
            {/each}
          </div>
        {/if}
      </section>
    {/each}
  {/if}
</div>
