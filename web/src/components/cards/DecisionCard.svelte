<script lang="ts">
  import type { DecisionCardData } from '../../lib/types';

  interface Props {
    card: DecisionCardData;
    artifactId?: string;
    onSelectOption?: (optionId: string, label: string) => void;
    onInspectProvenance?: (targetId: string) => void;
  }

  let { card, artifactId, onSelectOption, onInspectProvenance }: Props = $props();

  let localChoice = $state<string | null>(null);
  const selectedId = $derived(localChoice ?? card.selected_option_id ?? null);

  function choose(optionId: string, label: string) {
    localChoice = optionId;
    onSelectOption?.(optionId, label);
  }
</script>

<section
  data-testid="card-decision"
  class="w-full max-w-full min-w-0 rounded-2xl border border-slate-800 bg-[#10151f] p-3.5 space-y-3"
>
  <div class="flex flex-wrap items-start justify-between gap-2">
    <div class="min-w-0 flex-1 space-y-1">
      <div class="flex flex-wrap items-center gap-1.5">
        <span
          class="rounded-md border px-2 py-0.5 text-[11px] font-semibold uppercase {selectedId
            ? 'border-teal-400/50 bg-teal-500/15 text-teal-200'
            : 'border-amber-400/50 bg-amber-500/15 text-amber-200'}"
        >
          {selectedId ? 'Decided' : card.status}
        </span>
        <span class="text-[11px] text-slate-400">Decision Card</span>
      </div>
      <h3 class="text-sm font-semibold text-slate-100 break-words">{card.title}</h3>
      <p class="text-xs leading-relaxed text-slate-300 break-words">{card.prompt}</p>
    </div>

    {#if artifactId && onInspectProvenance}
      <button
        type="button"
        class="touch-target shrink-0 rounded-xl border border-slate-700/80 bg-slate-900/70 px-3 text-xs font-medium text-teal-200 hover:border-teal-400/60"
        onclick={() => onInspectProvenance?.(artifactId)}
      >
        Provenance
      </button>
    {/if}
  </div>

  <div class="space-y-2">
    {#each card.options as opt (opt.id)}
      <div
        data-testid={`decision-option-${opt.id}`}
        class="rounded-xl border p-3 space-y-2 transition {selectedId === opt.id
          ? 'border-teal-400/80 bg-teal-500/10'
          : 'border-slate-800 bg-[#0a0e14]'}"
      >
        <div class="flex flex-wrap items-center justify-between gap-2">
          <div class="flex flex-wrap items-center gap-1.5 min-w-0">
            <span class="text-xs font-semibold text-slate-100 break-words">{opt.label}</span>
            {#if opt.recommended}
              <span class="rounded-md border border-teal-400/40 bg-teal-500/15 px-1.5 py-0.5 text-[10px] font-semibold text-teal-200">
                Recommended
              </span>
            {/if}
          </div>
          <button
            type="button"
            data-testid={`decision-select-${opt.id}`}
            class="touch-target shrink-0 rounded-xl border px-3 text-xs font-semibold transition {selectedId === opt.id
              ? 'border-teal-400 bg-teal-400 text-slate-950'
              : 'border-slate-700 bg-slate-900 text-slate-200 hover:border-teal-400/60'}"
            onclick={() => choose(opt.id, opt.label)}
          >
            {selectedId === opt.id ? 'Selected ✓' : 'Select'}
          </button>
        </div>

        <p class="text-xs text-slate-300 break-words">{opt.summary}</p>

        {#if opt.pros.length > 0 || opt.cons.length > 0}
          <div class="grid grid-cols-1 gap-2 sm:grid-cols-2 text-[11px]">
            {#if opt.pros.length > 0}
              <ul class="space-y-0.5 text-emerald-300">
                {#each opt.pros as pro, i (i)}
                  <li class="break-words">+ {pro}</li>
                {/each}
              </ul>
            {/if}
            {#if opt.cons.length > 0}
              <ul class="space-y-0.5 text-rose-300">
                {#each opt.cons as con, i (i)}
                  <li class="break-words">- {con}</li>
                {/each}
              </ul>
            {/if}
          </div>
        {/if}
      </div>
    {/each}
  </div>
</section>
