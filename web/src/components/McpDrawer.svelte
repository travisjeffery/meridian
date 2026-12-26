<script lang="ts">
  import { callMcpTool, listMcpServers, listMcpTools } from '../lib/api';
  import type { McpServerStatus, McpToolInfo } from '../lib/types';

  interface Props {
    open: boolean;
    activeThreadId: string | null;
    readOnlyMode?: boolean;
    onClose: () => void;
    onToolExecuted: () => void;
    onDraftStaged?: (intentId: string) => void;
  }

  let {
    open,
    activeThreadId,
    readOnlyMode = false,
    onClose,
    onToolExecuted,
    onDraftStaged,
  }: Props = $props();

  let servers = $state<McpServerStatus[]>([]);
  let selectedServer = $state<string | null>(null);
  let tools = $state<McpToolInfo[]>([]);
  let loading = $state(false);
  let error = $state<string | null>(null);
  let statusMsg = $state<string | null>(null);

  $effect(() => {
    if (open && servers.length === 0) {
      loading = true;
      error = null;
      listMcpServers()
        .then((list) => {
          servers = list;
        })
        .catch((e) => {
          error = e instanceof Error ? e.message : String(e);
        })
        .finally(() => {
          loading = false;
        });
    }
  });

  async function selectServer(name: string) {
    selectedServer = name;
    tools = [];
    error = null;
    statusMsg = null;
    loading = true;
    try {
      tools = await listMcpTools(name);
    } catch (e) {
      error = e instanceof Error ? e.message : String(e);
    } finally {
      loading = false;
    }
  }

  async function runTool(tool: McpToolInfo) {
    if (!activeThreadId) {
      error = 'Create or select a thread first.';
      return;
    }
    error = null;
    statusMsg = `Running ${tool.server}.${tool.name}...`;
    try {
      const res = await callMcpTool(activeThreadId, tool.server, tool.name, {});
      if (res.staged_for_approval && res.intent_id) {
        statusMsg = `Staged draft for ${tool.server}.${tool.name} (rev ${res.revision ?? 1}) in Inbox for explicit approval.`;
        onDraftStaged?.(res.intent_id);
      } else if (res.ok) {
        statusMsg = `Completed ${tool.server}.${tool.name} — recorded in thread trace.`;
      } else {
        statusMsg = res.error ?? 'Tool blocked by policy.';
      }
      onToolExecuted();
    } catch (e) {
      error = e instanceof Error ? e.message : String(e);
      statusMsg = null;
    }
  }
</script>

{#if open}
  <div
    class="fixed inset-0 z-50 flex items-end justify-center bg-black/65 backdrop-blur-xs sm:items-center p-3 sm:p-4"
    role="dialog"
    aria-modal="true"
    aria-label="MCP Connectors"
    data-testid="mcp-drawer-modal"
  >
    <div
      data-testid="mcp-drawer-panel"
      class="flex max-h-[85dvh] w-full max-w-2xl flex-col overflow-hidden rounded-2xl border border-slate-700/70 bg-[#111620] shadow-2xl"
    >
      <div class="flex items-start justify-between gap-3 border-b border-slate-700/60 px-4 py-3.5 sm:items-center sm:px-5">
        <div class="min-w-0 flex-1 pr-1">
          <h2 class="truncate text-sm font-semibold text-slate-100">
            {readOnlyMode ? 'Read-Only MCP Mesh' : 'MCP Mesh (Draft-Before-Send)'}
          </h2>
          <p class="mt-0.5 text-xs text-slate-400 break-words">
            14 permitted servers · W2 writes stage Inbox drafts · <span class="text-rose-300">admitter excluded (3 layers)</span>
          </p>
        </div>
        <button
          type="button"
          data-testid="mcp-drawer-close-btn"
          class="touch-target shrink-0 mr-1 rounded-lg border border-slate-700 px-3.5 text-xs font-medium text-slate-200 hover:bg-slate-800"
          onclick={onClose}
        >
          Close
        </button>
      </div>

      <div class="flex-1 overflow-y-auto p-4 space-y-3">
        {#if error}
          <div class="rounded-lg border border-rose-500/40 bg-rose-500/10 p-2.5 text-xs text-rose-200">
            {error}
          </div>
        {/if}
        {#if statusMsg}
          <div class="rounded-lg border border-teal-500/40 bg-teal-500/10 p-2.5 text-xs text-teal-200">
            {statusMsg}
          </div>
        {/if}

        <div class="flex flex-wrap gap-2">
          {#each servers as s (s.name)}
            <button
              type="button"
              class="touch-target rounded-lg border px-3 py-1.5 font-mono text-xs transition {selectedServer === s.name
                ? 'border-teal-400/70 bg-teal-500/15 text-teal-200'
                : 'border-slate-700/70 bg-slate-900/70 text-slate-300 hover:border-slate-500'}"
              onclick={() => selectServer(s.name)}
            >
              {s.name}
            </button>
          {/each}
        </div>

        {#if loading}
          <p class="text-xs text-slate-400">Querying mcp-mux...</p>
        {:else if selectedServer && tools.length === 0 && !error}
          <p class="text-xs text-slate-400">No tools returned by {selectedServer}.</p>
        {:else if tools.length > 0}
          <div class="space-y-2">
            {#each tools as t (t.name)}
              <div class="flex items-start justify-between gap-2 rounded-xl border border-slate-800 bg-[#0b0f17] p-3">
                <div class="min-w-0 flex-1">
                  <div class="flex flex-wrap items-center gap-1.5">
                    <span class="font-mono text-xs font-medium text-slate-100">{t.name}</span>
                    <span
                      class="rounded px-1.5 py-0.5 text-[10px] font-medium {t.capability.startsWith('r')
                        ? 'bg-teal-500/15 text-teal-300'
                        : 'bg-amber-500/15 text-amber-300'}"
                    >
                      {t.capability.startsWith('r')
                        ? 'R2 Read'
                        : readOnlyMode
                          ? 'W2 Blocked'
                          : 'W2 Draft (Inbox)'}
                    </span>
                  </div>
                  {#if t.description}
                    <p class="mt-1 line-clamp-2 text-xs text-slate-400">{t.description}</p>
                  {/if}
                </div>
                <button
                  type="button"
                  class="touch-target shrink-0 rounded-lg border border-slate-700 px-3 text-xs text-slate-200 hover:border-teal-400/60 hover:text-teal-200"
                  onclick={() => runTool(t)}
                >
                  Run
                </button>
              </div>
            {/each}
          </div>
        {/if}
      </div>
    </div>
  </div>
{/if}
