<script lang="ts">
  import type { ProvenanceSlice } from '../lib/types';

  interface Props {
    slice: ProvenanceSlice | null;
    loading: boolean;
    error: string | null;
    onSelectArtifact?: (artifactId: string) => void;
  }

  let { slice, loading, error, onSelectArtifact }: Props = $props();

  let expandedIds = $state<Record<string, boolean>>({});

  function toggleNode(id: string) {
    expandedIds = { ...expandedIds, [id]: !expandedIds[id] };
  }

  function categoryTone(cat: string): string {
    switch (cat) {
      case 'root_trigger':
        return 'border-teal-400/60 bg-teal-500/15 text-teal-200';
      case 'mcp_evidence':
        return 'border-sky-400/50 bg-sky-500/15 text-sky-200';
      case 'memory':
        return 'border-violet-400/50 bg-violet-500/15 text-violet-200';
      case 'compaction':
        return 'border-indigo-400/50 bg-indigo-500/15 text-indigo-200';
      case 'outbox':
        return 'border-amber-400/50 bg-amber-500/15 text-amber-200';
      case 'artifact':
        return 'border-emerald-400/50 bg-emerald-500/15 text-emerald-200';
      case 'skill':
        return 'border-cyan-400/50 bg-cyan-500/15 text-cyan-200';
      case 'critic':
      case 'steering':
        return 'border-rose-400/50 bg-rose-500/15 text-rose-200';
      default:
        return 'border-slate-700 bg-slate-800/80 text-slate-300';
    }
  }

  function formatTime(ms: number): string {
    try {
      return new Date(ms).toLocaleTimeString([], {
        hour: '2-digit',
        minute: '2-digit',
        second: '2-digit',
      });
    } catch {
      return String(ms);
    }
  }
</script>

<div data-testid="provenance-timeline" class="w-full max-w-full min-w-0 space-y-3">
  {#if loading}
    <div class="rounded-xl border border-slate-800 bg-[#10151f] p-4 text-xs text-slate-400">
      Computing causal backward-slice...
    </div>
  {:else if error}
    <div class="rounded-xl border border-rose-500/40 bg-rose-500/10 p-3 text-xs text-rose-200 break-words">
      {error}
    </div>
  {:else if !slice}
    <div class="rounded-xl border border-slate-800 bg-[#10151f] p-4 text-xs text-slate-400">
      Select any answer, artifact, approval, worker node, or memory claim to inspect its causal backward-slice.
    </div>
  {:else}
    <!-- Target summary header -->
    <div class="rounded-xl border border-slate-800 bg-[#10151f] p-3 space-y-1.5">
      <div class="flex flex-wrap items-center gap-1.5">
        <span class="rounded-md border border-teal-400/50 bg-teal-500/15 px-2 py-0.5 font-mono text-[11px] font-semibold text-teal-200">
          {slice.target_kind}
        </span>
        <span class="font-mono text-[11px] text-slate-400">
          {slice.timeline.length} events · {slice.edges.length} edges
        </span>
        {#if slice.truncated}
          <span class="rounded bg-amber-500/20 px-1.5 py-0.5 text-[10px] text-amber-200">
            hop-capped ({slice.max_hops})
          </span>
        {/if}
      </div>
      <div class="font-mono text-[11px] text-slate-300 break-all">
        target: {slice.target_id}
      </div>
      <div class="font-mono text-[10px] text-slate-500 break-all">
        origin: {slice.origin_event_id} · trace: {slice.trace_id}
      </div>
    </div>

    <!-- Root Triggers -->
    {#if slice.root_triggers.length > 0}
      <div class="space-y-1.5">
        <div class="text-[11px] font-semibold uppercase tracking-wide text-teal-300">
          Root Triggers
        </div>
        {#each slice.root_triggers as rt (rt.event_id)}
          <div
            data-testid="provenance-root-trigger"
            class="rounded-xl border border-teal-500/40 bg-teal-500/10 p-2.5 text-xs space-y-1"
          >
            <div class="flex flex-wrap items-center justify-between gap-1 font-mono text-[10px] text-teal-200">
              <span>seq #{rt.global_seq} · {rt.kind}</span>
              <span>{rt.actor_label}</span>
            </div>
            <div class="text-slate-100 break-words">{rt.summary}</div>
          </div>
        {/each}
      </div>
    {/if}

    <!-- MCP Evidence CAS hashes -->
    {#if slice.mcp_evidence.length > 0}
      <div class="space-y-1.5">
        <div class="text-[11px] font-semibold uppercase tracking-wide text-sky-300">
          MCP Evidence ({slice.mcp_evidence.length})
        </div>
        {#each slice.mcp_evidence as ev (ev.event_id)}
          <div
            data-testid="provenance-mcp-evidence"
            class="rounded-xl border border-slate-800 bg-[#0d1118] p-2.5 text-xs space-y-1"
          >
            <div class="flex flex-wrap items-center gap-1.5 font-mono text-[11px]">
              <span class="text-sky-200 font-semibold">{ev.server}.{ev.tool}</span>
              <span class="rounded bg-slate-800 px-1.5 py-0.5 text-[10px] text-slate-300">
                {ev.capability_class}
              </span>
              {#if ev.output_cas_hash}
                <span class="text-[10px] text-teal-300">
                  b3:{ev.output_cas_hash.slice(0, 12)}
                </span>
              {/if}
            </div>
            {#if ev.output_preview}
              <p class="text-[11px] text-slate-300 break-words">{ev.output_preview}</p>
            {/if}
          </div>
        {/each}
      </div>
    {/if}

    <!-- Memory Claims -->
    {#if slice.memory_claims.length > 0}
      <div class="space-y-1.5">
        <div class="text-[11px] font-semibold uppercase tracking-wide text-violet-300">
          Memory Claims ({slice.memory_claims.length})
        </div>
        {#each slice.memory_claims as mc (mc.claim_id)}
          <div class="rounded-xl border border-slate-800 bg-[#0d1118] p-2.5 text-xs space-y-0.5">
            <div class="font-mono text-[11px] text-violet-200">
              {mc.entity_name}.{mc.predicate} ({mc.source_kind})
            </div>
            <div class="text-slate-300 break-words">{mc.content_text}</div>
          </div>
        {/each}
      </div>
    {/if}

    <!-- Compaction Pointers -->
    {#if slice.compaction_pointers.length > 0}
      <div class="space-y-1.5">
        <div class="text-[11px] font-semibold uppercase tracking-wide text-indigo-300">
          Compaction Pointers ({slice.compaction_pointers.length})
        </div>
        {#each slice.compaction_pointers as cp (cp.compaction_id)}
          <div class="rounded-xl border border-slate-800 bg-[#0d1118] p-2.5 font-mono text-[11px] text-slate-300">
            seq {cp.span_start_seq}..={cp.span_end_seq} · {cp.tokens_before}→{cp.tokens_after} tok · {cp.pointer_count} stubs · b3:{cp.summary_cas_hash.slice(0, 10)}
          </div>
        {/each}
      </div>
    {/if}

    <!-- Approval / Outbox Records -->
    {#if slice.outbox_records.length > 0}
      <div class="space-y-1.5">
        <div class="text-[11px] font-semibold uppercase tracking-wide text-amber-300">
          Approval &amp; Outbox Records ({slice.outbox_records.length})
        </div>
        {#each slice.outbox_records as ob (ob.intent_id)}
          <div class="rounded-xl border border-slate-800 bg-[#0d1118] p-2.5 text-xs space-y-1">
            <div class="flex flex-wrap items-center gap-1.5 font-mono text-[11px]">
              <span class="font-semibold text-amber-200">{ob.server}.{ob.tool_name}</span>
              <span class="rounded bg-slate-800 px-1.5 py-0.5 text-[10px] text-slate-200">
                rev {ob.revision}
              </span>
              <span class="rounded bg-slate-800 px-1.5 py-0.5 text-[10px] text-teal-200">
                {ob.approval_state} / {ob.outbox_state}
              </span>
            </div>
            <div class="font-mono text-[10px] text-slate-400 break-all">
              digest b3:{ob.payload_blake3.slice(0, 16)}{ob.remote_ref ? ` · ref=${ob.remote_ref}` : ''}
            </div>
          </div>
        {/each}
      </div>
    {/if}

    <!-- Linked Artifacts -->
    {#if slice.artifacts.length > 0}
      <div class="space-y-1.5">
        <div class="text-[11px] font-semibold uppercase tracking-wide text-emerald-300">
          Artifacts ({slice.artifacts.length})
        </div>
        <div class="flex flex-wrap gap-1.5">
          {#each slice.artifacts as art (art.artifact_id)}
            <button
              type="button"
              class="touch-target rounded-xl border border-emerald-500/40 bg-emerald-500/10 px-3 text-xs font-medium text-emerald-100 hover:bg-emerald-500/20"
              onclick={() => onSelectArtifact?.(art.artifact_id)}
            >
              {art.title}
            </button>
          {/each}
        </div>
      </div>
    {/if}

    <!-- Interactive Chronological Causal Timeline -->
    <div class="space-y-1.5">
      <div class="text-[11px] font-semibold uppercase tracking-wide text-slate-400">
        Causal Timeline ({slice.timeline.length})
      </div>
      <ol class="space-y-1.5">
        {#each slice.timeline as node (node.event_id)}
          <li
            data-testid="provenance-timeline-node"
            class="rounded-xl border border-slate-800 bg-[#0d1118] overflow-hidden"
          >
            <button
              type="button"
              class="touch-target flex w-full flex-col items-start gap-1 px-3 py-2 text-left hover:bg-white/[0.03]"
              onclick={() => toggleNode(node.event_id)}
            >
              <div class="flex w-full flex-wrap items-center justify-between gap-1.5">
                <div class="flex flex-wrap items-center gap-1.5 min-w-0">
                  <span
                    class="rounded border px-1.5 py-0.5 font-mono text-[10px] font-semibold {categoryTone(
                      node.category,
                    )}"
                  >
                    {node.category}
                  </span>
                  <span class="font-mono text-[11px] text-slate-200">
                    #{node.global_seq} {node.kind}
                  </span>
                </div>
                <span class="font-mono text-[10px] text-slate-500">
                  {formatTime(node.occurred_at_ms)}
                </span>
              </div>
              <div class="w-full text-xs text-slate-300 break-words">{node.summary}</div>
            </button>

            {#if expandedIds[node.event_id]}
              <div class="border-t border-slate-800/80 bg-black/30 px-3 py-2 font-mono text-[10px] text-slate-400 space-y-1 break-all">
                <div>event_id: {node.event_id}</div>
                <div>actor: {node.actor_label} · hop: {node.hop_distance}</div>
                {#if node.causal_parents.length > 0}
                  <div>parents: {node.causal_parents.join(', ')}</div>
                {/if}
                {#if node.cas_hashes.length > 0}
                  <div class="text-teal-300">cas: {node.cas_hashes.map((h) => `b3:${h.slice(0, 12)}`).join(', ')}</div>
                {/if}
              </div>
            {/if}
          </li>
        {/each}
      </ol>
    </div>
  {/if}
</div>
