<script lang="ts">
  import type { TableCardData } from '../../lib/types';

  interface Props {
    card: TableCardData;
    artifactId?: string;
    onInspectProvenance?: (targetId: string) => void;
  }

  let { card, artifactId, onInspectProvenance }: Props = $props();

  let filterText = $state('');
  let sortCol = $state<number | null>(null);
  let sortAsc = $state(true);
  let copiedCsv = $state(false);

  const visibleRows = $derived.by(() => {
    const q = filterText.trim().toLowerCase();
    let rows = card.rows.filter((r) =>
      q === '' ? true : r.some((cell) => cell.toLowerCase().includes(q)),
    );
    if (sortCol !== null && sortCol >= 0 && sortCol < card.columns.length) {
      const idx = sortCol;
      const numeric = Boolean(card.columns[idx]?.numeric);
      rows = [...rows].sort((a, b) => {
        const av = a[idx] ?? '';
        const bv = b[idx] ?? '';
        let cmp: number;
        if (numeric) {
          const an = parseFloat(av.replace(/[^0-9.-]/g, ''));
          const bn = parseFloat(bv.replace(/[^0-9.-]/g, ''));
          cmp = (Number.isNaN(an) ? 0 : an) - (Number.isNaN(bn) ? 0 : bn);
        } else {
          cmp = av.localeCompare(bv);
        }
        return sortAsc ? cmp : -cmp;
      });
    }
    return rows;
  });

  function toggleSort(colIdx: number) {
    if (card.sortable === false) return;
    if (sortCol === colIdx) {
      sortAsc = !sortAsc;
    } else {
      sortCol = colIdx;
      sortAsc = true;
    }
  }

  async function copyCsv() {
    const esc = (v: string) => `"${v.replaceAll('"', '""')}"`;
    const lines = [
      card.columns.map((c) => esc(c.label)).join(','),
      ...visibleRows.map((r) => r.map(esc).join(',')),
    ];
    try {
      await navigator.clipboard?.writeText(lines.join('\n'));
      copiedCsv = true;
      setTimeout(() => {
        copiedCsv = false;
      }, 1500);
    } catch {
      // ignore
    }
  }
</script>

<section
  data-testid="card-table"
  class="w-full max-w-full min-w-0 rounded-2xl border border-slate-800 bg-[#10151f] p-3.5 space-y-2.5"
>
  <div class="flex flex-wrap items-start justify-between gap-2">
    <div class="min-w-0 flex-1">
      <h3 class="text-sm font-semibold text-slate-100 break-words">{card.title}</h3>
      {#if card.subtitle}
        <p class="text-xs text-slate-400 break-words">{card.subtitle}</p>
      {/if}
    </div>
    <div class="flex flex-wrap items-center gap-1.5">
      <button
        type="button"
        data-testid="table-copy-csv-btn"
        class="touch-target rounded-xl border border-slate-700/80 bg-slate-900/70 px-3 text-xs font-medium text-slate-200 hover:border-teal-400/60"
        onclick={() => void copyCsv()}
      >
        {copiedCsv ? 'CSV Copied' : 'Copy CSV'}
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

  {#if card.filterable !== false}
    <input
      type="search"
      data-testid="table-card-filter"
      bind:value={filterText}
      placeholder="Filter rows..."
      aria-label="Filter table rows"
      class="mobile-safe-input w-full rounded-xl border border-slate-700/80 bg-[#0a0e14] px-3 py-2 text-slate-100 placeholder-slate-400 focus:border-teal-400/70 focus:outline-none"
    />
  {/if}

  <div class="max-w-full overflow-x-auto rounded-xl border border-slate-800 bg-[#0a0e14]">
    <table class="w-max min-w-full border-collapse text-left text-xs">
      <thead>
        <tr class="border-b border-slate-800 bg-slate-900/80">
          {#each card.columns as col, idx (col.key)}
            <th class="p-0 whitespace-nowrap">
              <button
                type="button"
                data-testid={`table-sort-col-${idx}`}
                class="touch-target flex w-full items-center gap-1 px-3 text-xs font-semibold text-slate-200 hover:text-teal-200"
                onclick={() => toggleSort(idx)}
              >
                <span>{col.label}</span>
                {#if sortCol === idx}
                  <span class="text-teal-300">{sortAsc ? '↑' : '↓'}</span>
                {/if}
              </button>
            </th>
          {/each}
        </tr>
      </thead>
      <tbody>
        {#each visibleRows as row, ridx (ridx)}
          <tr class="border-b border-slate-800/60 last:border-none hover:bg-white/[0.02]">
            {#each row as cell, cidx (cidx)}
              <td class="whitespace-nowrap px-3 py-2 font-mono text-slate-300">{cell}</td>
            {/each}
          </tr>
        {/each}
      </tbody>
    </table>
  </div>

  <div class="text-[11px] text-slate-400">
    Showing {visibleRows.length} of {card.rows.length} rows
  </div>
</section>
