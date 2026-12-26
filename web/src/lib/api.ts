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
): Promise<{ ok: boolean; call_id?: string; output?: string; error?: string }> {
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

export function subscribeEventStream(
  getAfterSeq: () => number,
  onFrame: (frame: StreamFrame) => void,
  onStatus: (connected: boolean) => void,
): StreamHandle {
  let es: EventSource | null = null;
  let closed = false;
  let retryTimer: ReturnType<typeof setTimeout> | null = null;

  const connect = () => {
    if (closed) return;
    if (es) {
      es.close();
      es = null;
    }
    const seq = getAfterSeq();
    const url = `/api/v1/stream?after_seq=${encodeURIComponent(String(seq))}`;
    es = new EventSource(url);

    es.onopen = () => {
      onStatus(true);
    };

    es.onmessage = (ev) => {
      try {
        const parsed = JSON.parse(ev.data) as StreamFrame;
        onFrame(parsed);
      } catch {
        // ignore malformed keepalive frame
      }
    };

    es.onerror = () => {
      onStatus(false);
      es?.close();
      es = null;
      if (!closed && !retryTimer) {
        retryTimer = setTimeout(() => {
          retryTimer = null;
          connect();
        }, 1500);
      }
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
      if (retryTimer) clearTimeout(retryTimer);
      es?.close();
      es = null;
    },
  };
}
