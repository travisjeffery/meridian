<script lang="ts">
  import type { IncidentCardData } from '../../lib/types';

  interface Props {
    card: IncidentCardData;
    artifactId?: string;
    onInspectProvenance?: (targetId: string) => void;
    onAction?: (actionId: string, payload?: string | null) => void;
  }

  let { card, artifactId, onInspectProvenance, onAction }: Props = $props();

  const severityTone = $derived.by(() => {
    switch (card.severity.toLowerCase()) {
      case 'p0':
      case 'critical':
        return 'border-rose-500/60 bg-rose-500/20 text-rose-200';
      case 'p1':
      case 'high':
        return 'border-amber-500/60 bg-amber-500/20 text-amber-200';
      case 'p2':
      case 'medium':
        return 'border-sky-500/60 bg-sky-500/20 text-sky-200';
      default:
        return 'border-slate-700 bg-slate-800/80 text-slate-200';
    }
  });

  const sparklineGeometry = $derived.by(() => {
    const pts = card.sparkline_points ?? [];
    if (pts.length === 0) return null;
    const width = 240;
    const height = 44;
    const pad = 4;
    const min = Math.min(...pts);
    const max = Math.max(...pts);
    const span = max - min || 1;
    const stepX = pts.length > 1 ? (width - pad * 2) / (pts.length - 1) : 0;
    const coords = pts.map((v, i) => {
      const x = pad + i * stepX;
      const y = height - pad - ((v - min) / span) * (height - pad * 2);
      return { x: Number(x.toFixed(1)), y: Number(y.toFixed(1)) };
    });
    const polyline = coords.map((c) => `${c.x},${c.y}`).join(' ');
    const area = `${pad},${height - pad} ${polyline} ${coords[coords.length - 1].x},${height - pad}`;
    return {
      polyline,
      area,
      min,
      max,
      latest: pts[pts.length - 1],
    };
  });
</script>

<section
  data-testid="card-incident"
  class="w-full max-w-full min-w-0 rounded-2xl border border-slate-800 bg-[#10151f] p-3.5 space-y-3"
>
  <div class="flex flex-wrap items-start justify-between gap-2">
    <div class="min-w-0 flex-1 space-y-1">
      <div class="flex flex-wrap items-center gap-1.5">
        <span
          class="rounded-md border px-2 py-0.5 font-mono text-[11px] font-bold uppercase {severityTone}"
        >
          {card.severity}
        </span>
        <span class="text-[11px] font-medium uppercase tracking-wide text-slate-400">
          Incident Briefing
        </span>
      </div>
      <h3 class="text-sm font-semibold text-slate-100 break-words">{card.title}</h3>
      <p class="text-xs leading-relaxed text-slate-300 break-words">{card.summary}</p>
    </div>

    {#if artifactId && onInspectProvenance}
      <button
        type="button"
        data-testid="incident-provenance-btn"
        class="touch-target shrink-0 rounded-xl border border-slate-700/80 bg-slate-900/70 px-3 text-xs font-medium text-teal-200 hover:border-teal-400/60"
        onclick={() => onInspectProvenance?.(artifactId)}
      >
        Provenance
      </button>
    {/if}
  </div>

  {#if card.affected_services.length > 0}
    <div class="flex flex-wrap gap-1.5">
      {#each card.affected_services as svc (svc)}
        <span
          class="rounded-md border border-slate-700/80 bg-slate-900/80 px-2 py-0.5 font-mono text-[11px] text-slate-200"
        >
          {svc}
        </span>
      {/each}
    </div>
  {/if}

  {#if sparklineGeometry}
    <div class="rounded-xl border border-slate-800/90 bg-[#0a0e14] p-2.5 space-y-1">
      <div class="flex items-center justify-between gap-2 text-[11px] text-slate-400">
        <span class="truncate font-medium text-slate-300">
          {card.sparkline_label ?? 'Telemetry Trend'}
        </span>
        <span class="shrink-0 font-mono text-teal-300">
          latest {sparklineGeometry.latest.toFixed(2)} · peak {sparklineGeometry.max.toFixed(2)}
        </span>
      </div>
      <svg
        data-testid="incident-sparkline"
        viewBox="0 0 240 44"
        class="h-11 w-full overflow-visible"
        role="img"
        aria-label={card.sparkline_label ?? 'Incident telemetry sparkline'}
      >
        <polygon points={sparklineGeometry.area} fill="rgba(45, 212, 191, 0.14)" />
        <polyline
          points={sparklineGeometry.polyline}
          fill="none"
          stroke="#2dd4bf"
          stroke-width="2"
          stroke-linecap="round"
          stroke-linejoin="round"
        />
      </svg>
    </div>
  {/if}

  {#if card.log_excerpts.length > 0}
    <div class="space-y-1.5">
      <div class="text-[11px] font-medium text-slate-400">Correlated Log Excerpts</div>
      <div class="max-w-full overflow-x-auto rounded-xl border border-slate-800 bg-[#080b10] p-2">
        <div class="space-y-1 font-mono text-[11px] leading-relaxed">
          {#each card.log_excerpts as entry, idx (idx)}
            <div class="flex items-baseline gap-2 whitespace-nowrap">
              <span class="shrink-0 text-slate-500">{entry.timestamp}</span>
              <span
                class="shrink-0 font-bold {entry.level.toUpperCase() === 'ERROR' ||
                entry.level.toUpperCase() === 'FATAL'
                  ? 'text-rose-400'
                  : 'text-amber-300'}"
              >
                {entry.level}
              </span>
              <span class="shrink-0 text-teal-300">[{entry.source}]</span>
              <span class="text-slate-200">{entry.message}</span>
            </div>
          {/each}
        </div>
      </div>
    </div>
  {/if}

  {#if card.actions && card.actions.length > 0}
    <div class="flex flex-wrap gap-2 pt-1">
      {#each card.actions as act (act.id)}
        <button
          type="button"
          class="touch-target rounded-xl border border-teal-400/50 bg-teal-500/15 px-3 text-xs font-semibold text-teal-100 hover:bg-teal-500/25"
          onclick={() => onAction?.(act.id, act.payload)}
        >
          {act.label}
        </button>
      {/each}
    </div>
  {/if}
</section>
