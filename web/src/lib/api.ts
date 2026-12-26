import type {
  HarnessKind,
  HealthResponse,
  McpServerStatus,
  McpToolInfo,
  StreamFrame,
  ThreadDetailResponse,
  ThreadSummary,
} from './types';

let csrfToken = '';

export function setCsrfToken(token: string) {
  csrfToken = token;
}

async function apiFetch<T>(path: string, init: RequestInit = {}): Promise<T> {
  const headers = new Headers(init.headers ?? {});
  if (init.body && !headers.has('Content-Type')) {
    headers.set('Content-Type', 'application/json');
  }
  if (csrfToken && init.method && init.method !== 'GET') {
    headers.set('X-Meridian-CSRF', csrfToken);
  }
  const res = await fetch(path, {
    ...init,
    headers,
    credentials: 'same-origin',
  });
  if (!res.ok) {
    let msg = `HTTP ${res.status}`;
    try {
      const body = await res.json();
      if (body?.error) msg = String(body.error);
    } catch {
      // ignore json parse failure
    }
    throw new Error(msg);
  }
  return (await res.json()) as T;
}

export async function getHealth(): Promise<HealthResponse> {
  const h = await apiFetch<HealthResponse>('/api/v1/health');
  if (h.csrf_token) setCsrfToken(h.csrf_token);
  return h;
}

export async function listThreads(): Promise<ThreadSummary[]> {
  const data = await apiFetch<{ threads: ThreadSummary[] }>('/api/v1/threads');
  return data.threads;
}

export async function createThread(
  title = 'New conversation',
  harness_kind?: HarnessKind,
): Promise<ThreadSummary> {
  const data = await apiFetch<{ thread: ThreadSummary }>('/api/v1/threads', {
    method: 'POST',
    body: JSON.stringify({ title, harness_kind }),
  });
  return data.thread;
}

export async function getThreadDetail(threadId: string): Promise<ThreadDetailResponse> {
  return apiFetch<ThreadDetailResponse>(`/api/v1/threads/${encodeURIComponent(threadId)}`);
}

export async function archiveThread(threadId: string): Promise<void> {
  await apiFetch<{ ok: boolean }>(`/api/v1/threads/${encodeURIComponent(threadId)}`, {
    method: 'DELETE',
  });
}

export async function sendMessage(
  threadId: string,
  text: string,
  harnessOverride?: HarnessKind,
): Promise<{ turn_id: string }> {
  return apiFetch<{ turn_id: string }>(
    `/api/v1/threads/${encodeURIComponent(threadId)}/messages`,
    {
      method: 'POST',
      body: JSON.stringify({
        text,
        harness_override: harnessOverride,
      }),
    },
  );
}

export async function stopTurn(threadId: string): Promise<void> {
  await apiFetch<{ ok: boolean }>(`/api/v1/threads/${encodeURIComponent(threadId)}/stop`, {
    method: 'POST',
    body: JSON.stringify({ reason: 'user_stop' }),
  });
}

export async function listMcpServers(): Promise<McpServerStatus[]> {
  const data = await apiFetch<{ servers: McpServerStatus[] }>('/api/v1/mcp/servers');
  return data.servers;
}

export async function listMcpTools(server: string): Promise<McpToolInfo[]> {
  const data = await apiFetch<{ tools: McpToolInfo[] }>(
    `/api/v1/mcp/servers/${encodeURIComponent(server)}/tools`,
  );
  return data.tools;
}

export async function callMcpTool(
  threadId: string,
  server: string,
  tool: string,
  argumentsJson: Record<string, unknown>,
): Promise<{
  ok: boolean;
  call_id?: string;
  output?: string;
  error?: string;
  error_kind?: string;
}> {
  return apiFetch('/api/v1/mcp/call', {
    method: 'POST',
    body: JSON.stringify({
      thread_id: threadId,
      server,
      tool,
      arguments: argumentsJson,
    }),
  });
}

export interface StreamHandle {
  close: () => void;
}

function parsePositiveSeq(raw: string | undefined): number | null {
  if (!raw) return null;
  const trimmed = raw.trim();
  if (!/^\d+$/.test(trimmed)) return null;
  const parsed = Number.parseInt(trimmed, 10);
  return Number.isSafeInteger(parsed) && parsed > 0 ? parsed : null;
}

export function subscribeEventStream(
  getAfterSeq: () => number,
  onFrame: (frame: StreamFrame) => void,
  onStatus: (connected: boolean) => void,
): StreamHandle {
  let es: EventSource | null = null;
  let closed = false;
  let retryTimer: ReturnType<typeof setTimeout> | null = null;
  let lastSeenSeq = Math.max(0, getAfterSeq());

  const currentAfterSeq = () => {
    const external = getAfterSeq();
    if (Number.isSafeInteger(external) && external > lastSeenSeq) {
      lastSeenSeq = external;
    }
    return lastSeenSeq;
  };

  const clearRetryTimer = () => {
    if (retryTimer) {
      clearTimeout(retryTimer);
      retryTimer = null;
    }
  };

  const scheduleReconnect = (delayMs: number) => {
    if (closed) return;
    clearRetryTimer();
    retryTimer = setTimeout(() => {
      retryTimer = null;
      connect();
    }, delayMs);
  };

  const connect = () => {
    if (closed) return;
    clearRetryTimer();
    if (es) {
      es.close();
      es = null;
    }
    const seq = currentAfterSeq();
    const url = `/api/v1/stream?after_seq=${encodeURIComponent(String(seq))}`;
    const currentEs = new EventSource(url);
    es = currentEs;

    currentEs.onopen = () => {
      if (closed || es !== currentEs) return;
      onStatus(true);
    };

    currentEs.onmessage = (ev) => {
      if (closed || es !== currentEs) return;
      try {
        const parsed = JSON.parse(ev.data) as StreamFrame;
        const frameSeq =
          typeof parsed.global_seq === 'number' &&
          Number.isSafeInteger(parsed.global_seq) &&
          parsed.global_seq > 0
            ? parsed.global_seq
            : null;

        if (frameSeq !== null) {
          if (frameSeq <= lastSeenSeq) {
            return;
          }
          lastSeenSeq = frameSeq;
        } else {
          // Ephemeral frames (deltas/thinking/pings) have no global_seq; never reset cursor tracking.
          const idSeq = parsePositiveSeq(ev.lastEventId);
          if (idSeq !== null && idSeq > lastSeenSeq) {
            lastSeenSeq = idSeq;
          }
        }

        onFrame(parsed);
      } catch {
        // ignore malformed keepalive frame
      }
    };

    currentEs.addEventListener('resync', (ev) => {
      if (closed || es !== currentEs) return;
      let parsed: StreamFrame = { kind: 'resync', reason: 'lagged' };
      try {
        if (ev instanceof MessageEvent && typeof ev.data === 'string' && ev.data) {
          parsed = JSON.parse(ev.data) as StreamFrame;
        }
      } catch {
        // fall back to default lagged resync frame
      }
      onFrame(parsed);
      onStatus(false);
      currentEs.close();
      es = null;
      scheduleReconnect(50);
    });

    currentEs.onerror = () => {
      if (closed || es !== currentEs) return;
      onStatus(false);
      currentEs.close();
      es = null;
      scheduleReconnect(1500);
    };
  };

  const onVis = () => {
    if (document.visibilityState === 'visible' && (!es || es.readyState === EventSource.CLOSED)) {
      connect();
    }
  };

  document.addEventListener('visibilitychange', onVis);
  connect();

  return {
    close: () => {
      closed = true;
      document.removeEventListener('visibilitychange', onVis);
      clearRetryTimer();
      es?.close();
      es = null;
    },
  };
}
