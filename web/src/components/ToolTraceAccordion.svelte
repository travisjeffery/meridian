<script lang="ts">
  import type { ToolCallTrace } from '../lib/types';

  interface Props {
    trace: ToolCallTrace;
  }

  let { trace }: Props = $props();
  let open = $state(false);

  const badgeTone = $derived.by(() => {
    if (trace.capability_class === 'x_forbidden') {
      return 'bg-rose-500/20 text-rose-300 border-rose-500/40';
    }
    if (trace.capability_class === 'w2_write_external' || trace.state === 'denied') {
      return 'bg-amber-500/20 text-amber-300 border-amber-500/40';
    }
    if (trace.state === 'succeeded') {
      return 'bg-teal-500/15 text-teal-300 border-teal-500/35';
    }
    if (trace.state === 'failed' || trace.state === 'cancelled') {
      return 'bg-rose-500/15 text-rose-300 border-rose-500/35';
    }
    return 'bg-sky-500/15 text-sky-300 border-sky-500/35';
  });

  const capLabel = $derived.by(() => {
    switch (trace.capability_class) {
      case 'r0_pure':
        return 'R0 Pure';
      case 'r1_read_local':
        return 'R1 Local';
      case 'r2_read_external':
        return 'R2 Read';
      case 'w1_write_local':
        return 'W1 Local';
      case 'w2_write_external':
        return trace.state === 'denied' ? 'W2 Blocked' : 'W2 External';
      case 'x_forbidden':
        return 'X Forbidden';
    }
  });
</script>

<div
  class="my-2 w-full max-w-full rounded-xl border border-slate-700/60 bg-[#10151e] overflow-hidden"
  data-testid="tool-trace-accordion"
>
  <button
    type="button"
    class="touch-target flex w-full items-center justify-between gap-2 px-3 py-2 text-left text-sm hover:bg-white/[0.03] focus:outline-none focus-visible:ring-2 focus-visible:ring-teal-400/60"
    aria-expanded={open}
    onclick={() => (open = !open)}
  >
    <div class="flex min-w-0 flex-1 items-center gap-2">
      <span class="shrink-0 text-xs text-slate-400" aria-hidden="true">{open ? '▾' : '▸'}</span>
      <span class="truncate font-mono text-xs text-slate-100">
        {trace.server}.{trace.tool_name}
      </span>
    </div>
    <div class="flex shrink-0 items-center gap-1.5">
      <span class="rounded-md border px-1.5 py-0.5 text-[11px] font-medium {badgeTone}">
        {capLabel}
      </span>
      <span class="rounded-md bg-slate-800 px-1.5 py-0.5 text-[11px] text-slate-300">
        {trace.state}
      </span>
    </div>
  </button>

  {#if open}
    <div class="border-t border-slate-700/50 bg-[#0a0e14] px-3 py-2.5 text-xs space-y-2">
      <div>
        <div class="mb-1 text-[11px] uppercase tracking-wider text-slate-400">Arguments</div>
        <pre class="max-w-full overflow-x-auto rounded-lg border border-slate-800 bg-black/40 p-2 font-mono text-[12px] text-slate-200">{trace.args_json || '{}'}</pre>
      </div>

      {#if trace.error_text}
        <div>
          <div class="mb-1 text-[11px] uppercase tracking-wider text-amber-300">Policy / Error</div>
          <div class="rounded-lg border border-amber-500/30 bg-amber-500/10 p-2 font-mono text-[12px] text-amber-200 break-words">
            {trace.error_text}
          </div>
        </div>
      {/if}

      {#if trace.output_preview}
        <div>
          <div class="mb-1 text-[11px] uppercase tracking-wider text-slate-400">Output</div>
          <pre class="max-h-56 max-w-full overflow-auto rounded-lg border border-slate-800 bg-black/40 p-2 font-mono text-[12px] text-teal-100">{trace.output_preview}</pre>
        </div>
      {/if}
    </div>
  {/if}
</div>
