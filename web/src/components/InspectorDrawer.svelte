<script lang="ts">
  import type { ArtifactRecord, ProvenanceSlice } from '../lib/types';
  import ArtifactFrame from './ArtifactFrame.svelte';
  import DecisionCard from './cards/DecisionCard.svelte';
  import DiffCard from './cards/DiffCard.svelte';
  import IncidentCard from './cards/IncidentCard.svelte';
  import TableCard from './cards/TableCard.svelte';
  import ProvenanceTimeline from './ProvenanceTimeline.svelte';

  interface Props {
    open: boolean;
    mode: 'artifacts' | 'provenance';
    artifacts: ArtifactRecord[];
    selectedArtifactId: string | null;
    provenance: ProvenanceSlice | null;
    provenanceLoading: boolean;
    provenanceError: string | null;
    onClose: () => void;
    onModeChange: (mode: 'artifacts' | 'provenance') => void;
    onSelectArtifact: (artifactId: string) => void;
    onInspectProvenance: (targetId: string) => void;
    onDecisionSelect?: (artifactId: string, optionId: string, label: string) => void;
  }

  let {
    open,
    mode,
    artifacts,
    selectedArtifactId,
    provenance,
    provenanceLoading,
    provenanceError,
    onClose,
    onModeChange,
    onSelectArtifact,
    onInspectProvenance,
    onDecisionSelect,
  }: Props = $props();

  const selectedArtifact = $derived.by(() => {
    if (selectedArtifactId) {
      const match = artifacts.find((a) => a.artifact_id === selectedArtifactId);
      if (match) return match;
    }
    return artifacts[0] ?? null;
  });
</script>

{#if open}
  <!-- Mobile backdrop -->
  <button
    type="button"
    class="fixed inset-0 z-40 bg-black/65 lg:hidden"
    aria-label="Close inspector drawer"
    onclick={onClose}
  ></button>

  <aside
    data-testid="inspector-drawer"
    aria-label="Artifact and Provenance Inspector"
    class="inspector-drawer fixed inset-0 z-50 flex flex-col bg-[#0b0e13] lg:static lg:z-auto lg:w-[430px] lg:shrink-0 lg:border-l lg:border-slate-800/80 lg:bg-[#0d1118]"
  >
    <div
      class="flex items-center justify-between gap-2 border-b border-slate-800/80 px-3 pb-2.5"
      style="padding-top: max(10px, env(safe-area-inset-top));"
    >
      <div class="flex items-center gap-1.5 min-w-0">
        <button
          type="button"
          data-testid="inspector-tab-artifacts"
          class="touch-target rounded-xl border px-3 text-xs font-semibold transition {mode ===
          'artifacts'
            ? 'border-teal-400/70 bg-teal-500/15 text-teal-100'
            : 'border-slate-800 bg-slate-900/60 text-slate-300'}"
          onclick={() => onModeChange('artifacts')}
        >
          Artifacts ({artifacts.length})
        </button>
        <button
          type="button"
          data-testid="inspector-tab-provenance"
          class="touch-target rounded-xl border px-3 text-xs font-semibold transition {mode ===
          'provenance'
            ? 'border-teal-400/70 bg-teal-500/15 text-teal-100'
            : 'border-slate-800 bg-slate-900/60 text-slate-300'}"
          onclick={() => onModeChange('provenance')}
        >
          Provenance
        </button>
      </div>

      <button
        type="button"
        data-testid="inspector-close-btn"
        aria-label="Close inspector"
        class="touch-target shrink-0 rounded-xl border border-slate-700/80 bg-slate-900/70 px-3 text-xs font-semibold text-slate-200 hover:border-teal-400/60"
        onclick={onClose}
      >
        Close ✕
      </button>
    </div>

    <div
      class="flex-1 overflow-y-auto overflow-x-hidden p-3 space-y-3 min-w-0"
      style="padding-bottom: max(16px, env(safe-area-inset-bottom));"
    >
      {#if mode === 'artifacts'}
        {#if artifacts.length === 0}
          <div class="rounded-xl border border-slate-800 bg-[#10151f] p-4 text-xs text-slate-400">
            No artifacts stored yet. Structured cards (Incident, Diff, Table, Decision) and sandboxed HTML/SVG dashboards appear here.
          </div>
        {:else}
          <!-- Artifact selector strip -->
          <div class="flex flex-wrap gap-1.5">
            {#each artifacts as art (art.artifact_id)}
              <button
                type="button"
                data-testid={`artifact-chip-${art.artifact_id}`}
                class="touch-target max-w-full rounded-xl border px-2.5 text-left text-xs font-medium transition {selectedArtifact?.artifact_id ===
                art.artifact_id
                  ? 'border-teal-400/70 bg-teal-500/15 text-teal-100'
                  : 'border-slate-800 bg-[#10151f] text-slate-300 hover:border-slate-700'}"
                onclick={() => onSelectArtifact(art.artifact_id)}
              >
                <span class="block truncate max-w-[200px]">{art.title}</span>
              </button>
            {/each}
          </div>

          {#if selectedArtifact}
            <div class="space-y-2.5 min-w-0">
              <div class="flex flex-wrap items-center justify-between gap-2 rounded-xl border border-slate-800 bg-[#10151f] px-3 py-2 text-[11px]">
                <div class="min-w-0">
                  <div class="truncate font-semibold text-slate-100">{selectedArtifact.title}</div>
                  <div class="font-mono text-[10px] text-slate-400">
                    {selectedArtifact.media_type} · b3:{selectedArtifact.cas_hash.slice(0, 12)} · {selectedArtifact.raw_bytes} B
                  </div>
                </div>
                <button
                  type="button"
                  data-testid="drawer-artifact-provenance-btn"
                  class="touch-target shrink-0 rounded-xl border border-slate-700 bg-slate-900 px-3 text-xs font-medium text-teal-200 hover:border-teal-400/60"
                  onclick={() => onInspectProvenance(selectedArtifact.artifact_id)}
                >
                  Provenance
                </button>
              </div>

              {#if selectedArtifact.card?.card_type === 'incident_card'}
                <IncidentCard
                  card={selectedArtifact.card}
                  artifactId={selectedArtifact.artifact_id}
                  {onInspectProvenance}
                />
              {:else if selectedArtifact.card?.card_type === 'diff_card'}
                <DiffCard
                  card={selectedArtifact.card}
                  artifactId={selectedArtifact.artifact_id}
                  {onInspectProvenance}
                />
              {:else if selectedArtifact.card?.card_type === 'table_card'}
                <TableCard
                  card={selectedArtifact.card}
                  artifactId={selectedArtifact.artifact_id}
                  {onInspectProvenance}
                />
              {:else if selectedArtifact.card?.card_type === 'decision_card'}
                <DecisionCard
                  card={selectedArtifact.card}
                  artifactId={selectedArtifact.artifact_id}
                  {onInspectProvenance}
                  onSelectOption={(optId, label) =>
                    onDecisionSelect?.(selectedArtifact.artifact_id, optId, label)}
                />
              {:else if selectedArtifact.content || selectedArtifact.media_type.includes('html') || selectedArtifact.media_type.includes('svg')}
                <ArtifactFrame
                  artifactId={selectedArtifact.artifact_id}
                  title={selectedArtifact.title}
                  mediaType={selectedArtifact.media_type}
                  content={selectedArtifact.content}
                  casHash={selectedArtifact.cas_hash}
                  heightPx={360}
                />
              {/if}
            </div>
          {/if}
        {/if}
      {:else}
        <ProvenanceTimeline
          slice={provenance}
          loading={provenanceLoading}
          error={provenanceError}
          onSelectArtifact={(aid) => {
            onSelectArtifact(aid);
            onModeChange('artifacts');
          }}
        />
      {/if}
    </div>
  </aside>
{/if}
