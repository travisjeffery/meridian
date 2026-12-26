import type {
  ApprovalsListResponse,
  HarnessKind,
  HealthResponse,
  McpServerStatus,
  McpToolInfo,
  OutboxIntentRecord,
  StepUpAssertionPayload,
  StepUpRequiredError,
  StreamFrame,
  ThreadDetailResponse,
  ThreadSummary,
  WebAuthnCredentialRecord,
  WorkResponse,
} from './types';

let csrfToken = '';

export function setCsrfToken(token: string) {
  csrfToken = token;
}

export class ApiError extends Error {
  status: number;
  data: Record<string, unknown> | null;

  constructor(message: string, status: number, data: Record<string, unknown> | null = null) {
    super(message);
    this.status = status;
    this.data = data;
  }
}

export function isStepUpRequiredError(err: unknown): err is ApiError & {
  data: StepUpRequiredError;
} {
  return err instanceof ApiError && err.status === 428 && Boolean(err.data?.intent_id);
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
    let data: Record<string, unknown> | null = null;
    try {
      const body = (await res.json()) as Record<string, unknown>;
      data = body;
      if (typeof body?.message === 'string') msg = body.message;
      else if (typeof body?.error === 'string') msg = body.error;
    } catch {
      // ignore json parse failure
    }
    throw new ApiError(msg, res.status, data);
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

export async function steerTurn(
  threadId: string,
  directive: string,
  preemptive = false,
): Promise<void> {
  await apiFetch<{ ok: boolean }>(`/api/v1/threads/${encodeURIComponent(threadId)}/steer`, {
    method: 'POST',
    body: JSON.stringify({ directive, preemptive }),
  });
}

// =============================================================================
// Inbox: Approvals, Outbox & Standing Leases
// =============================================================================

export async function listApprovals(state?: string): Promise<ApprovalsListResponse> {
  const qs = state ? `?state=${encodeURIComponent(state)}` : '';
  return apiFetch<ApprovalsListResponse>(`/api/v1/approvals${qs}`);
}

export async function editApprovalDraft(
  intentId: string,
  argsJson: string,
  note?: string,
): Promise<OutboxIntentRecord> {
  const data = await apiFetch<{ approval: OutboxIntentRecord }>(
    `/api/v1/approvals/${encodeURIComponent(intentId)}/edit`,
    {
      method: 'POST',
      body: JSON.stringify({ args_json: argsJson, note }),
    },
  );
  return data.approval;
}

export async function approveIntent(
  intentId: string,
  expectedPayloadBlake3: string,
  revision: number,
  opts?: {
    stepupToken?: string;
    stepupAssertion?: StepUpAssertionPayload;
    note?: string;
  },
): Promise<OutboxIntentRecord> {
  const data = await apiFetch<{ approval: OutboxIntentRecord }>(
    `/api/v1/approvals/${encodeURIComponent(intentId)}/approve`,
    {
      method: 'POST',
      body: JSON.stringify({
        expected_payload_blake3: expectedPayloadBlake3,
        revision,
        stepup_token: opts?.stepupToken,
        stepup_assertion: opts?.stepupAssertion,
        note: opts?.note,
      }),
    },
  );
  return data.approval;
}

export async function rejectIntent(
  intentId: string,
  reason?: string,
): Promise<OutboxIntentRecord> {
  const data = await apiFetch<{ approval: OutboxIntentRecord }>(
    `/api/v1/approvals/${encodeURIComponent(intentId)}/reject`,
    {
      method: 'POST',
      body: JSON.stringify({ reason }),
    },
  );
  return data.approval;
}

export async function resolveDeadLetter(
  intentId: string,
  payload:
    | { action: 'confirm_already_sent'; remote_ref: string }
    | { action: 'retry_once' }
    | { action: 'discard'; reason: string },
): Promise<OutboxIntentRecord> {
  const data = await apiFetch<{ approval: OutboxIntentRecord }>(
    `/api/v1/approvals/${encodeURIComponent(intentId)}/resolve-dead-letter`,
    {
      method: 'POST',
      body: JSON.stringify(payload),
    },
  );
  return data.approval;
}

export async function panicFreezeLeases(): Promise<void> {
  await apiFetch<{ frozen: boolean }>('/api/v1/leases/panic-freeze', {
    method: 'POST',
    body: JSON.stringify({}),
  });
}

// =============================================================================
// WebAuthn Passkeys
// =============================================================================

export async function listWebAuthnCredentials(): Promise<{
  credentials: WebAuthnCredentialRecord[];
  rp_id: string;
}> {
  return apiFetch('/api/v1/auth/webauthn/credentials');
}

export async function startWebAuthnRegister(): Promise<{
  challenge_id: string;
  challenge: string;
  rp: { name: string; id: string };
  user: { id: string; name: string; displayName: string };
  pubKeyCredParams: Array<{ type: 'public-key'; alg: number }>;
  authenticatorSelection: AuthenticatorSelectionCriteria;
  timeout: number;
  attestation: AttestationConveyancePreference;
}> {
  return apiFetch('/api/v1/auth/webauthn/register/start', {
    method: 'POST',
    body: JSON.stringify({}),
  });
}

export async function finishWebAuthnRegister(payload: {
  challenge_id: string;
  credential_id: string;
  device_label: string;
  client_data_json_b64: string;
  attestation_object_b64?: string;
  public_key_spki_b64?: string;
  public_key_sec1_b64?: string;
}): Promise<WebAuthnCredentialRecord> {
  const data = await apiFetch<{ credential: WebAuthnCredentialRecord }>(
    '/api/v1/auth/webauthn/register/finish',
    {
      method: 'POST',
      body: JSON.stringify(payload),
    },
  );
  return data.credential;
}

export async function startWebAuthnStepUp(
  intentId: string,
  expectedPayloadBlake3: string,
  revision: number,
): Promise<{
  challenge_id: string;
  challenge: string;
  rpId: string;
  allowCredentials: Array<{ type: 'public-key'; id: string }>;
  userVerification: UserVerificationRequirement;
  timeout: number;
  intent_id: string;
  payload_blake3: string;
  revision: number;
}> {
  return apiFetch('/api/v1/auth/webauthn/stepup/start', {
    method: 'POST',
    body: JSON.stringify({
      intent_id: intentId,
      expected_payload_blake3: expectedPayloadBlake3,
      revision,
    }),
  });
}

// =============================================================================
// Work: Dynamic Task DAG & Workers
// =============================================================================

export async function getWork(): Promise<WorkResponse> {
  return apiFetch<WorkResponse>('/api/v1/work');
}

export async function cancelWorkNode(
  nodeId: string,
  threadId: string,
  turnId: string,
  reason = 'user_cancelled_node',
): Promise<void> {
  await apiFetch<{ cancelled: boolean }>(
    `/api/v1/work/nodes/${encodeURIComponent(nodeId)}/cancel`,
    {
      method: 'POST',
      body: JSON.stringify({ thread_id: threadId, turn_id: turnId, reason }),
    },
  );
}

export async function steerWorkNode(
  nodeId: string,
  threadId: string,
  turnId: string,
  directive: string,
): Promise<void> {
  await apiFetch<{ steered: boolean }>(
    `/api/v1/work/nodes/${encodeURIComponent(nodeId)}/steer`,
    {
      method: 'POST',
      body: JSON.stringify({ thread_id: threadId, turn_id: turnId, directive }),
    },
  );
}

export async function promoteWorkNode(
  nodeId: string,
  threadId: string,
  turnId: string,
): Promise<void> {
  await apiFetch<{ promoted: boolean }>(
    `/api/v1/work/nodes/${encodeURIComponent(nodeId)}/promote`,
    {
      method: 'POST',
      body: JSON.stringify({ thread_id: threadId, turn_id: turnId }),
    },
  );
}

// =============================================================================
// Notifications & Presence
// =============================================================================

export async function subscribeWebPush(payload: {
  device_label: string;
  endpoint: string;
  p256dh_b64: string;
  auth_b64: string;
}): Promise<void> {
  await apiFetch('/api/v1/notifications/subscriptions', {
    method: 'POST',
    body: JSON.stringify(payload),
  });
}

export async function reportDesktopPresence(visible: boolean, recentInput: boolean): Promise<void> {
  try {
    await apiFetch('/api/v1/notifications/presence', {
      method: 'POST',
      body: JSON.stringify({ visible, recent_input: recentInput }),
    });
  } catch {
    // non-fatal heartbeat
  }
}

// =============================================================================
// MCP Tools
// =============================================================================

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
  staged_for_approval?: boolean;
  intent_id?: string;
  payload_blake3?: string;
  revision?: number;
  high_risk?: boolean;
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

// =============================================================================
// Cursor-Resumable SSE Event Stream
// =============================================================================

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
