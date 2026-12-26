<script lang="ts">
  import { onMount } from 'svelte';
  import {
    archiveThread,
    callMcpTool,
    createThread,
    getHealth,
    getThreadDetail,
    listThreads,
    sendMessage,
    stopTurn,
    subscribeEventStream,
  } from './lib/api';
  import { renderMarkdown } from './lib/markdown';
  import type {
    ChatMessage,
    HarnessKind,
    HealthResponse,
    StreamFrame,
    ThreadSummary,
    ToolCallTrace,
    TurnSummary,
  } from './lib/types';
  import { mountIosViewportEngine } from './lib/viewport';
  import McpDrawer from './components/McpDrawer.svelte';
  import ToolTraceAccordion from './components/ToolTraceAccordion.svelte';

  let health = $state<HealthResponse | null>(null);
  let threads = $state<ThreadSummary[]>([]);
  let activeThreadId = $state<string | null>(null);
  let messages = $state<ChatMessage[]>([]);
  let turns = $state<TurnSummary[]>([]);
  let toolCalls = $state<ToolCallTrace[]>([]);

  let streamingTurnId = $state<string | null>(null);
  let streamingText = $state('');
  let streamingThinking = $state('');
  let selectedHarness = $state<HarnessKind>('agy_stream_json');

  let composerText = $state('');
  let sending = $state(false);
  let bannerError = $state<string | null>(null);
  let sseConnected = $state(false);
  let lastGlobalSeq = $state(0);

  let sidebarOpen = $state(false);
  let mcpOpen = $state(false);
  let autoScroll = $state(true);

  let scrollEl: HTMLElement | undefined = $state();
  let textareaEl: HTMLTextAreaElement | undefined = $state();

  const activeThread = $derived(threads.find((t) => t.thread_id === activeThreadId) ?? null);
  const isTurnRunning = $derived(
    Boolean(streamingTurnId) || Boolean(activeThread?.active_turn_id),
  );

  const tracesByTurn = $derived.by(() => {
    const map = new Map<string, ToolCallTrace[]>();
    for (const tc of toolCalls) {
      const list = map.get(tc.turn_id) ?? [];
      list.push(tc);
      map.set(tc.turn_id, list);
    }
    return map;
  });

  const orphanTraces = $derived.by(() => {
    const msgTurnIds = new Set(messages.map((m) => m.turn_id));
    return toolCalls.filter((tc) => !msgTurnIds.has(tc.turn_id));
  });

  function scrollToBottom(force = false) {
    if (!scrollEl) return;
    if (force || autoScroll) {
      requestAnimationFrame(() => {
        if (scrollEl) {
          scrollEl.scrollTop = scrollEl.scrollHeight;
        }
      });
    }
  }

  function onScrollMessages() {
    if (!scrollEl) return;
    const distance = scrollEl.scrollHeight - scrollEl.scrollTop - scrollEl.clientHeight;
    autoScroll = distance < 36;
  }

  function autoResizeTextarea() {
    if (!textareaEl) return;
    textareaEl.style.height = 'auto';
    const next = Math.min(textareaEl.scrollHeight, 140);
    textareaEl.style.height = `${Math.max(44, next)}px`;
  }

  async function refreshThreadsAndSelect(preferId?: string) {
    const list = await listThreads();
    threads = list;
    const target =
      preferId && list.some((t) => t.thread_id === preferId)
        ? preferId
        : activeThreadId && list.some((t) => t.thread_id === activeThreadId)
          ? activeThreadId
          : list[0]?.thread_id ?? null;

    if (target) {
      await selectThread(target);
    } else {
      activeThreadId = null;
      messages = [];
      turns = [];
      toolCalls = [];
    }
  }

  async function selectThread(threadId: string) {
    activeThreadId = threadId;
    sidebarOpen = false;
    bannerError = null;
    try {
      const detail = await getThreadDetail(threadId);
      messages = detail.messages;
      turns = detail.turns;
      toolCalls = detail.tool_calls;
      streamingTurnId = detail.thread.active_turn_id;
      if (!streamingTurnId) {
        streamingText = '';
        streamingThinking = '';
      }
      selectedHarness = detail.thread.harness_kind;
      autoScroll = true;
      scrollToBottom(true);
    } catch (e) {
      bannerError = e instanceof Error ? e.message : String(e);
    }
  }

  async function handleNewThread() {
    bannerError = null;
    try {
      const created = await createThread('New conversation', selectedHarness);
      threads = [created, ...threads];
      await selectThread(created.thread_id);
      textareaEl?.focus();
    } catch (e) {
      bannerError = e instanceof Error ? e.message : String(e);
    }
  }

  async function handleArchive(threadId: string, ev: MouseEvent) {
    ev.stopPropagation();
    try {
      await archiveThread(threadId);
      await refreshThreadsAndSelect();
    } catch (e) {
      bannerError = e instanceof Error ? e.message : String(e);
    }
  }

  async function handleSubmit() {
    const text = composerText.trim();
    if (!text || sending) return;

    bannerError = null;
    sending = true;
    try {
      let tid = activeThreadId;
      if (!tid) {
        const created = await createThread('New conversation', selectedHarness);
        threads = [created, ...threads];
        tid = created.thread_id;
        activeThreadId = tid;
      }

      // Built-in `/mcp <server> <tool> [json]` read-only shortcut
      if (text.startsWith('/mcp ')) {
        const parts = text.slice(5).trim().split(/\s+/);
        const server = parts[0] ?? '';
        const tool = parts[1] ?? '';
        const rawArgs = parts.slice(2).join(' ').trim();
        let parsedArgs: Record<string, unknown> = {};
        if (rawArgs) {
          parsedArgs = JSON.parse(rawArgs);
        }
        composerText = '';
        autoResizeTextarea();
        const res = await callMcpTool(tid, server, tool, parsedArgs);
        if (!res.ok && res.error) {
          bannerError = res.error;
        }
        await selectThread(tid);
        return;
      }

      composerText = '';
      autoResizeTextarea();
      streamingText = '';
      streamingThinking = '';

      const res = await sendMessage(tid, text, selectedHarness);
      streamingTurnId = res.turn_id;
      await selectThread(tid);
      streamingTurnId = res.turn_id;
      scrollToBottom(true);
    } catch (e) {
      bannerError = e instanceof Error ? e.message : String(e);
    } finally {
      sending = false;
    }
  }

  async function handleStop() {
    if (!activeThreadId) return;
    try {
      await stopTurn(activeThreadId);
    } catch (e) {
      bannerError = e instanceof Error ? e.message : String(e);
    }
  }

  function handleKeydown(ev: KeyboardEvent) {
    if (ev.key === 'Enter' && !ev.shiftKey && window.innerWidth >= 768) {
      ev.preventDefault();
      void handleSubmit();
    }
  }

  function handleStreamFrame(frame: StreamFrame) {
    if (typeof frame.global_seq === 'number' && frame.global_seq > lastGlobalSeq) {
      lastGlobalSeq = frame.global_seq;
    }

    switch (frame.kind) {
      case 'delta': {
        if (frame.thread_id === activeThreadId && frame.delta) {
          streamingTurnId = frame.turn_id ?? streamingTurnId;
          streamingText += frame.delta;
          scrollToBottom();
        }
        break;
      }
      case 'thinking': {
        if (frame.thread_id === activeThreadId && frame.delta) {
          streamingThinking += frame.delta;
        }
        break;
      }
      case 'message': {
        if (frame.message && frame.thread_id === activeThreadId) {
          const msg = frame.message;
          if (!messages.some((m) => m.message_id === msg.message_id)) {
            messages = [...messages, msg];
          }
          if (msg.role === 'assistant') {
            streamingText = '';
            streamingThinking = '';
          }
          scrollToBottom();
        }
        break;
      }
      case 'tool_call': {
        if (frame.tool_call && frame.thread_id === activeThreadId) {
          const tc = frame.tool_call;
          const idx = toolCalls.findIndex((x) => x.call_id === tc.call_id);
          if (idx >= 0) {
            const copy = [...toolCalls];
            copy[idx] = tc;
            toolCalls = copy;
          } else {
            toolCalls = [...toolCalls, tc];
          }
          scrollToBottom();
        }
        break;
      }
      case 'turn_state': {
        if (frame.thread_id) {
          const isTerminal =
            frame.state === 'completed' ||
            frame.state === 'interrupted' ||
            frame.state === 'budget_exhausted' ||
            frame.state === 'failed';
          threads = threads.map((t) =>
            t.thread_id === frame.thread_id
              ? { ...t, active_turn_id: isTerminal ? null : frame.turn_id ?? t.active_turn_id }
              : t,
          );
          if (frame.thread_id === activeThreadId) {
            if (isTerminal) {
              streamingTurnId = null;
              streamingText = '';
              streamingThinking = '';
              if (frame.state === 'failed' && frame.reason) {
                bannerError = `Turn failed: ${frame.reason}`;
              }
              void selectThread(frame.thread_id);
            } else if (frame.turn_id) {
              streamingTurnId = frame.turn_id;
            }
          }
        }
        break;
      }
      case 'security_violation': {
        bannerError = `Security policy blocked ${frame.server ?? 'unknown'}.${frame.tool ?? '*'}: ${frame.rule ?? 'forbidden'}`;
        break;
      }
      case 'thread_updated': {
        void listThreads().then((list) => {
          threads = list;
        });
        break;
      }
      case 'resync': {
        if (lastGlobalSeq === 0) {
          void refreshThreadsAndSelect();
        }
        break;
      }
      case 'ping':
        break;
    }
  }

  function harnessLabel(k: HarnessKind): string {
    switch (k) {
      case 'agy_stream_json':
        return 'agy';
      case 'agy_acp':
        return 'agy-acp';
      case 'pi_json':
        return 'pi';
      case 'pi_rpc':
        return 'pi-rpc';
      case 'direct_http':
        return 'http';
      case 'mock':
        return 'mock';
    }
  }

  onMount(() => {
    const cleanupViewport = mountIosViewportEngine();
    let streamHandle: { close: () => void } | null = null;

    (async () => {
      try {
        health = await getHealth();
        selectedHarness = health.primary_harness;
      } catch (e) {
        bannerError = e instanceof Error ? e.message : 'Unable to reach meridiand';
      }

      try {
        await refreshThreadsAndSelect();
      } catch {
        // handled by bannerError
      }

      streamHandle = subscribeEventStream(
        () => lastGlobalSeq,
        handleStreamFrame,
        (connected) => {
          sseConnected = connected;
        },
      );
    })();

    return () => {
      cleanupViewport();
      streamHandle?.close();
    };
  });
</script>

<div class="app-shell">
  <!-- Desktop persistent sidebar + Mobile slide-over drawer -->
  {#if sidebarOpen}
    <button
      type="button"
      class="fixed inset-0 z-30 bg-black/60 md:hidden"
      aria-label="Close threads drawer"
      onclick={() => (sidebarOpen = false)}
    ></button>
  {/if}

  <aside
    class="sidebar-panel fixed inset-y-0 left-0 z-40 flex w-72 max-w-[82vw] flex-col border-r border-slate-800/80 bg-[#0d1118] transition-transform duration-200 md:static md:translate-x-0 {sidebarOpen
      ? 'translate-x-0'
      : '-translate-x-full'}"
    aria-label="Threads"
  >
    <div class="flex items-center justify-between gap-2 px-3 pb-3">
      <div class="flex items-center gap-2 min-w-0">
        <span
          class="inline-block h-2.5 w-2.5 shrink-0 rounded-full {sseConnected
            ? 'bg-teal-400 shadow-[0_0_8px_rgba(45,212,191,0.7)]'
            : 'bg-amber-400'}"
          title={sseConnected ? 'Connected' : 'Reconnecting'}
        ></span>
        <span class="truncate text-sm font-semibold tracking-tight text-slate-100">Meridian</span>
      </div>
      <button
        type="button"
        class="touch-target rounded-lg border border-slate-700/80 bg-slate-800/60 px-3 text-xs font-medium text-teal-200 hover:border-teal-400/60"
        onclick={handleNewThread}
      >
        + New
      </button>
    </div>

    <div class="flex-1 overflow-y-auto px-2 space-y-1">
      {#if threads.length === 0}
        <p class="px-2 py-4 text-xs text-slate-400">No threads yet. Start typing below.</p>
      {/if}
      {#each threads as t (t.thread_id)}
        <div
          class="group flex items-center gap-1 rounded-xl px-2 transition {t.thread_id === activeThreadId
            ? 'bg-teal-500/15 text-teal-100 ring-1 ring-teal-400/30'
            : 'text-slate-300 hover:bg-white/[0.04]'}"
        >
          <button
            type="button"
            class="touch-target flex min-w-0 flex-1 items-center gap-2 py-2 text-left text-sm"
            onclick={() => selectThread(t.thread_id)}
          >
            <span class="truncate">{t.title}</span>
          </button>
          <button
            type="button"
            class="touch-target shrink-0 rounded-lg px-2 text-xs text-slate-500 hover:text-rose-300 md:opacity-0 md:group-hover:opacity-100"
            title="Archive thread"
            aria-label="Archive thread"
            onclick={(ev) => handleArchive(t.thread_id, ev)}
          >
            ✕
          </button>
        </div>
      {/each}
    </div>

    <div class="border-t border-slate-800/80 px-3 pt-2.5 text-[11px] text-slate-400">
      <div>Sprint 1 · Read-Only Mode</div>
      <div class="text-slate-500">W2 writes blocked · admitter excluded</div>
    </div>
  </aside>

  <!-- Main Chat Column -->
  <div class="chat-column">
    <header class="app-header" data-testid="app-header">
      <button
        type="button"
        class="touch-target flex items-center justify-center rounded-xl border border-slate-800 bg-slate-900/70 text-slate-200 md:hidden"
        aria-label="Open threads"
        onclick={() => (sidebarOpen = true)}
      >
        ☰
      </button>

      <div class="min-w-0 flex-1">
        <div class="truncate text-sm font-semibold text-slate-100">
          {activeThread?.title ?? 'Meridian'}
        </div>
        <div class="flex items-center gap-1.5 text-[11px] text-slate-400">
          <span class="truncate">Read-only · {harnessLabel(selectedHarness)}</span>
          {#if !sseConnected}
            <span class="shrink-0 text-amber-300">· reconnecting</span>
          {/if}
        </div>
      </div>

      <label class="sr-only" for="harness-select">Chat backend</label>
      <select
        id="harness-select"
        class="mobile-safe-input touch-target rounded-xl border border-slate-700/80 bg-[#121721] px-2 text-slate-200"
        bind:value={selectedHarness}
        aria-label="Chat backend"
      >
        <option value="agy_stream_json">agy</option>
        <option value="pi_json">pi</option>
        <option value="pi_rpc">pi-rpc</option>
        {#if health?.available_harnesses.includes('mock')}
          <option value="mock">mock</option>
        {/if}
      </select>

      <button
        type="button"
        class="touch-target shrink-0 rounded-xl border border-slate-700/80 bg-[#121721] px-2.5 text-xs font-medium text-teal-200 hover:border-teal-400/60"
        onclick={() => (mcpOpen = true)}
      >
        MCP
      </button>

      <button
        type="button"
        class="touch-target shrink-0 rounded-xl border border-slate-700/80 bg-[#121721] px-2.5 text-base font-medium text-slate-100 hover:border-teal-400/60"
        aria-label="New thread"
        onclick={handleNewThread}
      >
        +
      </button>
    </header>

    <main
      class="message-scroll relative"
      bind:this={scrollEl}
      onscroll={onScrollMessages}
      data-testid="message-scroll"
    >
      <div class="mx-auto flex w-full max-w-3xl flex-col gap-3 py-4">
        {#if bannerError}
          <div
            class="flex items-center justify-between gap-2 rounded-xl border border-rose-500/40 bg-rose-500/10 px-3 py-2 text-xs text-rose-200"
            role="alert"
          >
            <span class="min-w-0 flex-1 break-words">{bannerError}</span>
            <button
              type="button"
              class="touch-target shrink-0 px-2 text-rose-300"
              onclick={() => (bannerError = null)}
            >
              ✕
            </button>
          </div>
        {/if}

        {#if messages.length === 0 && !streamingText && orphanTraces.length === 0}
          <div class="my-8 rounded-2xl border border-slate-800/80 bg-[#111620]/80 p-5 text-center space-y-2">
            <div class="text-base font-semibold text-slate-100">Meridian Ready</div>
            <p class="text-sm text-slate-400">
              Local-first event-sourced assistant powered by <span class="font-mono text-teal-300">agy</span> / <span class="font-mono text-teal-300">pi</span> with read-only <span class="font-mono text-slate-200">mcp-mux</span> tools.
            </p>
            <p class="text-xs text-slate-500">
              Tip: Ask a question directly, open <strong>MCP</strong>, or type <code class="font-mono text-slate-300">/mcp kubernetes pods_list</code>.
            </p>
          </div>
        {/if}

        {#each messages as msg (msg.message_id)}
          {#if msg.role === 'user'}
            <div class="flex justify-end">
              <div
                class="max-w-[88%] rounded-2xl rounded-br-md border border-teal-500/25 bg-teal-500/12 px-3.5 py-2.5 text-[15px] leading-relaxed text-slate-100 break-words whitespace-pre-wrap"
              >
                {msg.content_text}
              </div>
            </div>
          {:else}
            <article class="w-full max-w-full space-y-1.5">
              {#if (tracesByTurn.get(msg.turn_id) ?? []).length > 0}
                <div class="space-y-1">
                  {#each tracesByTurn.get(msg.turn_id) ?? [] as tc (tc.call_id)}
                    <ToolTraceAccordion trace={tc} />
                  {/each}
                </div>
              {/if}
              <div class="prose">
                {@html renderMarkdown(msg.content_text)}
              </div>
              <div class="flex items-center gap-2 text-[11px] text-slate-500">
                {#if msg.model}
                  <span class="font-mono">{msg.model}</span>
                {/if}
                {#if msg.harness_kind}
                  <span>· {harnessLabel(msg.harness_kind)}</span>
                {/if}
              </div>
            </article>
          {/if}
        {/each}

        {#if orphanTraces.length > 0}
          <div class="space-y-1">
            {#each orphanTraces as tc (tc.call_id)}
              <ToolTraceAccordion trace={tc} />
            {/each}
          </div>
        {/if}

        {#if isTurnRunning}
          <article class="w-full max-w-full rounded-2xl border border-slate-800/80 bg-[#10151f] p-3.5 space-y-2">
            <div class="flex items-center gap-2 text-xs text-teal-300">
              <span class="h-2 w-2 rounded-full bg-teal-400 animate-pulse"></span>
              <span>Streaming via {harnessLabel(selectedHarness)}...</span>
            </div>
            {#if streamingThinking}
              <div class="rounded-lg border border-slate-800 bg-black/30 p-2 text-xs text-slate-400 font-mono whitespace-pre-wrap">
                {streamingThinking}
              </div>
            {/if}
            {#if streamingText}
              <div class="prose">
                {@html renderMarkdown(streamingText)}
                <span class="streaming-cursor" aria-hidden="true"></span>
              </div>
            {:else}
              <div class="text-xs text-slate-400">
                Waiting for first token<span class="streaming-cursor" aria-hidden="true"></span>
              </div>
            {/if}
          </article>
        {/if}
      </div>

      {#if !autoScroll}
        <button
          type="button"
          class="touch-target sticky bottom-3 left-1/2 -translate-x-1/2 rounded-full border border-teal-400/40 bg-[#0d121a]/95 px-4 text-xs font-medium text-teal-200 shadow-lg"
          onclick={() => {
            autoScroll = true;
            scrollToBottom(true);
          }}
        >
          Jump to bottom ↓
        </button>
      {/if}
    </main>

    <footer class="composer-bar" data-testid="composer-bar">
      <form
        class="mx-auto flex w-full max-w-3xl items-end gap-2"
        onsubmit={(ev) => {
          ev.preventDefault();
          void handleSubmit();
        }}
      >
        <textarea
          bind:this={textareaEl}
          bind:value={composerText}
          oninput={autoResizeTextarea}
          onkeydown={handleKeydown}
          rows="1"
          placeholder="Message Meridian..."
          aria-label="Message Meridian"
          data-testid="composer-input"
          class="composer-input min-w-0 flex-1 resize-none rounded-2xl border border-slate-700/80 bg-[#121721] px-3.5 py-2.5 text-slate-100 placeholder-slate-400 focus:border-teal-400/70 focus:outline-none"
        ></textarea>

        {#if isTurnRunning}
          <button
            type="button"
            data-testid="stop-button"
            class="touch-target shrink-0 rounded-2xl border border-rose-500/60 bg-rose-500/20 px-4 text-sm font-semibold text-rose-200 hover:bg-rose-500/30"
            onclick={handleStop}
          >
            Stop
          </button>
        {:else}
          <button
            type="submit"
            data-testid="send-button"
            disabled={sending || !composerText.trim()}
            class="touch-target shrink-0 rounded-2xl bg-teal-400 px-4 text-sm font-semibold text-slate-950 transition hover:bg-teal-300 disabled:opacity-40"
          >
            Send
          </button>
        {/if}
      </form>
    </footer>
  </div>
</div>

<McpDrawer
  open={mcpOpen}
  {activeThreadId}
  onClose={() => (mcpOpen = false)}
  onToolExecuted={() => {
    if (activeThreadId) void selectThread(activeThreadId);
  }}
/>
