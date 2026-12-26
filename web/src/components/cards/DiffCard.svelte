<script lang="ts">
  import type { DiffCardData } from '../../lib/types';

  interface Props {
    card: DiffCardData;
    artifactId?: string;
    onInspectProvenance?: (targetId: string) => void;
  }

  let { card, artifactId, onInspectProvenance }: Props = $props();

  let collapsedHunks = $state<Record<number, boolean>>({});
  let copied = $state(false);

  function toggleHunk(idx: number) {
    collapsedHunks = { ...collapsedHunks, [idx]: !collapsedHunks[idx] };
  }

  async function copyDiff() {
    const lines: string[] = [`--- ${card.base_ref ?? 'a'}/${card.file_path}`, `+++ ${card.head_ref ?? 'b'}/${card.file_path}`];
    for (const h of card.hunks) {
      lines.push(h.header);
      for (const l of h.lines) {
        const prefix = l.kind === 'add' ? '+' : l.kind === 'del' ? '-' : ' ';
        lines.push(`${prefix}${l.text}`);
      }
    }
    try {
      await navigator.clipboard?.writeText(lines.join('\n'));
      copied = true;
      setTimeout(() => {
        copied = false;
      }, 1500);
    } catch {
      // clipboard unavailable in headless context
    }
  }
</script>

<section
  data-testid="card-diff"
  class="w-full max-w-full min-w-0 rounded-2xl border border-slate-800 bg-[#10151f] p-3.5 space-y-2.5"
>
  <div class="flex flex-wrap items-start justify-between gap-2">
    <div class="min-w-0 flex-1 space-y-1">
      <div class="flex flex-wrap items-center gap-1.5">
        <span class="rounded-md border border-slate-700 bg-slate-900 px-2 py-0.5 font-mono text-[11px] font-semibold text-emerald-300">
          +{card.additions}
        </span>
        <span class="rounded-md border border-slate-700 bg-slate-900 px-2 py-0.5 font-mono text-[11px] font-semibold text-rose-300">
          -{card.deletions}
        </span>
        {#if card.base_ref && card.head_ref}
          <span class="font-mono text-[11px] text-slate-400">
            {card.base_ref} → {card.head_ref}
          </span>
        {/if}
      </div>
      <h3 class="text-sm font-semibold text-slate-100 break-words">{card.title}</h3>
      <div class="font-mono text-xs text-teal-300 break-all">{card.file_path}</div>
    </div>

    <div class="flex flex-wrap items-center gap-1.5">
      <button
        type="button"
        data-testid="diff-copy-btn"
        class="touch-target rounded-xl border border-slate-700/80 bg-slate-900/70 px-3 text-xs font-medium text-slate-200 hover:border-teal-400/60"
        onclick={() => void copyDiff()}
      >
        {copied ? 'Copied' : 'Copy'}
      </button>
      {#if artifactId && onInspectProvenance}
        <button
          type="button"
          class="touch-target rounded-xl border border-slate-700/80 bg-slate-900/70 px-3 text-xs font-medium text-teal-200 hover:border-teal-400/60"
          onclick={() => onInspectProvenance?.(artifactId)}
        >
          Provenance
        </button>
      {/if}
    </div>
  </div>

  <div class="space-y-2">
    {#each card.hunks as hunk, idx (idx)}
      <div class="max-w-full overflow-hidden rounded-xl border border-slate-800 bg-[#080b10]">
        <button
          type="button"
          class="touch-target flex w-full items-center justify-between gap-2 border-b border-slate-800/80 bg-slate-900/70 px-3 text-left font-mono text-[11px] text-sky-300"
          onclick={() => toggleHunk(idx)}
        >
          <span class="truncate">{hunk.header}</span>
          <span class="shrink-0 text-slate-400">{collapsedHunks[idx] ? 'Expand' : 'Collapse'}</span>
        </button>
        {#if !collapsedHunks[idx]}
          <div class="max-w-full overflow-x-auto p-2 font-mono text-xs leading-relaxed">
            {#each hunk.lines as line, lidx (lidx)}
              <div
                class="flex gap-2 whitespace-pre px-1.5 py-0.5 rounded {line.kind === 'add'
                  ? 'bg-emerald-500/12 text-emerald-200'
                  : line.kind === 'del'
                    ? 'bg-rose-500/12 text-rose-200'
                    : 'text-slate-300'}"
              >
                <span class="w-8 shrink-0 select-none text-right text-slate-500">
                  {line.old_line ?? ''}
                </span>
                <span class="w-8 shrink-0 select-none text-right text-slate-500">
                  {line.new_line ?? ''}
                </span>
                <span class="w-3 shrink-0 select-none font-bold">
                  {line.kind === 'add' ? '+' : line.kind === 'del' ? '-' : ' '}
                </span>
                <span>{line.text}</span>
              </div>
            {/each}
          </div>
        {/if}
      </div>
    {/each}
  </div>
</section>
