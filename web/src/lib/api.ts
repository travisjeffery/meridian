import type {
  AnswerNotificationResponse,
  ApprovalsListResponse,
  ArtifactRecord,
  CadenceRecord,
  CatalogToolsResponse,
  CompactionNode,
  ConsolidationReport,
  EntityKind,
  FeedbackRecord,
  FeedbackSignalKind,
  HarnessKind,
  HealthResponse,
  McpHealthResponse,
  McpServerStatus,
  McpToolInfo,
  MediaAttachment,
  MemoryClaim,
  MemoryGraphSnapshot,
  MemoryProposal,
  MemorySearchResponse,
  MeridianCard,
  NotificationCounts,
  NotificationFilterState,
  NotificationRecord,
  NotificationTriageAction,
  NotificationTriageResponse,
  NotificationsListResponse,
  OpenNotificationInChatResponse,
  OutboxIntentRecord,
  ProactiveRunRecord,
  ProvenanceSlice,
  ReflectorProposalRecord,
  ReflectorRunReport,
  ScheduleExpr,
  SendMessageResponse,
  SentinelRecord,
  SkillSummary,
  StepUpAssertionPayload,
  StepUpRequiredError,
  StreamFrame,
  ThreadContextResponse,
  ThreadDetailResponse,
  UnwatchNotificationResponse,
  ThreadSummary,
  TimingWheelStats,
  UndoAutoClearResponse,
  ValidityCondition,
  WakeBudgetSnapshot,
  WatchKind,
  WatchRecord,
  WatchStatus,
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

export function isStaleAnswerError(err: unknown): err is ApiError & {
  data: {
    stale: true;
    stale_outcome?: string;
    stale_reason?: string;
    error?: string;
    notification?: NotificationRecord;
    counts?: NotificationCounts;
  };
} {
  return err instanceof ApiError && err.status === 409 && err.data?.stale === true;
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

export async function renameThread(threadId: string, title: string): Promise<ThreadSummary> {
  const data = await apiFetch<{ thread: ThreadSummary }>(
    `/api/v1/threads/${encodeURIComponent(threadId)}`,
    {
      method: 'PATCH',
      body: JSON.stringify({ title }),
    },
  );
  return data.thread;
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
  mediaIds?: string[],
  queueIfBusy = false,
): Promise<SendMessageResponse> {
  const payload: Record<string, unknown> = {
    text,
    harness_override: harnessOverride,
  };
  if (mediaIds && mediaIds.length > 0) {
    payload.media_ids = mediaIds;
  }
  if (queueIfBusy) {
    payload.queue_if_busy = true;
  }
  return apiFetch<SendMessageResponse>(
    `/api/v1/threads/${encodeURIComponent(threadId)}/messages`,
    {
      method: 'POST',
      body: JSON.stringify(payload),
    },
  );
}

export async function cancelQueuedMessage(
  threadId: string,
  queueId: string,
): Promise<{ ok: boolean; cancelled: boolean; queue_id: string }> {
  return apiFetch<{ ok: boolean; cancelled: boolean; queue_id: string }>(
    `/api/v1/threads/${encodeURIComponent(threadId)}/queue/${encodeURIComponent(queueId)}`,
    { method: 'DELETE' },
  );
}

export async function cancelTurn(
  threadId: string,
  turnId: string,
  reason = 'user_cancel_background',
): Promise<{ ok: boolean; thread_id: string; turn_id: string }> {
  return apiFetch<{ ok: boolean; thread_id: string; turn_id: string }>(
    `/api/v1/threads/${encodeURIComponent(threadId)}/turns/${encodeURIComponent(turnId)}/cancel`,
    {
      method: 'POST',
      body: JSON.stringify({ reason }),
    },
  );
}

// =============================================================================
// Media Attachments, Voice Memos (STT) & Speech Synthesis (TTS)
// =============================================================================

export async function uploadMedia(
  file: File | Blob,
  opts?: { threadId?: string | null; filename?: string },
): Promise<MediaAttachment> {
  const form = new FormData();
  const filename =
    opts?.filename ?? (file instanceof File && file.name ? file.name : 'upload.bin');
  form.append('file', file, filename);
  if (opts?.threadId) {
    form.append('thread_id', opts.threadId);
  }
  const headers = new Headers();
  if (csrfToken) {
    headers.set('X-Meridian-CSRF', csrfToken);
  }
  const res = await fetch('/api/v1/media/upload', {
    method: 'POST',
    headers,
    body: form,
    credentials: 'same-origin',
  });
  let body: Record<string, unknown> | null = null;
  try {
    body = (await res.json()) as Record<string, unknown>;
  } catch {
    body = null;
  }
  if (!res.ok) {
    const msg =
      (typeof body?.detail === 'string' && body.detail) ||
      (typeof body?.error === 'string' && body.error) ||
      `Upload failed (HTTP ${res.status})`;
    throw new ApiError(msg, res.status, body);
  }
  return body as unknown as MediaAttachment;
}

export async function uploadVoiceMemo(
  blob: Blob,
  opts?: { threadId?: string | null; durationMs?: number; filename?: string },
): Promise<MediaAttachment> {
  const form = new FormData();
  const ext = blob.type.includes('mp4')
    ? 'm4a'
    : blob.type.includes('ogg')
      ? 'ogg'
      : blob.type.includes('wav')
        ? 'wav'
        : 'webm';
  const filename = opts?.filename ?? `voice-memo.${ext}`;
  form.append('file', blob, filename);
  if (opts?.threadId) {
    form.append('thread_id', opts.threadId);
  }
  if (typeof opts?.durationMs === 'number' && Number.isFinite(opts.durationMs)) {
    form.append('duration_ms', String(Math.max(0, Math.round(opts.durationMs))));
  }
  const headers = new Headers();
  if (csrfToken) {
    headers.set('X-Meridian-CSRF', csrfToken);
  }
  const res = await fetch('/api/v1/media/voice', {
    method: 'POST',
    headers,
    body: form,
    credentials: 'same-origin',
  });
  let body: Record<string, unknown> | null = null;
  try {
    body = (await res.json()) as Record<string, unknown>;
  } catch {
    body = null;
  }
  // If STT returned 503 while still persisting and returning media_id + url, treat as degraded success
  if (!res.ok && !(res.status === 503 && body && typeof body.media_id === 'string')) {
    const msg =
      (typeof body?.detail === 'string' && body.detail) ||
      (typeof body?.error === 'string' && body.error) ||
      `Voice upload failed (HTTP ${res.status})`;
    throw new ApiError(msg, res.status, body);
  }
  return body as unknown as MediaAttachment;
}

export async function synthesizeTts(payload: {
  message_id?: string;
  text?: string;
  voice?: string;
}): Promise<MediaAttachment> {
  const headers = new Headers({ 'Content-Type': 'application/json' });
  if (csrfToken) {
    headers.set('X-Meridian-CSRF', csrfToken);
  }
  const res = await fetch('/api/v1/media/tts', {
    method: 'POST',
    headers,
    body: JSON.stringify(payload),
    credentials: 'same-origin',
  });
  let body: Record<string, unknown> | null = null;
  try {
    body = (await res.json()) as Record<string, unknown>;
  } catch {
    body = null;
  }
  if (!res.ok) {
    const msg =
      (typeof body?.detail === 'string' && body.detail) ||
      (typeof body?.error === 'string' && body.error) ||
      `TTS failed (HTTP ${res.status})`;
    throw new ApiError(msg, res.status, body);
  }
  return body as unknown as MediaAttachment;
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
// Controlled Quartermaster Bridge
// =============================================================================

export async function getQuartermasterCatchup(): Promise<{
  ok: boolean;
  action: string;
  data: unknown;
  raw_output: string;
  summary: string;
  truncated: boolean;
}> {
  return apiFetch('/api/v1/quartermaster/catchup');
}

export async function getQuartermasterTasks(params?: {
  status?: string;
  repo?: string;
  limit?: number;
}): Promise<{
  ok: boolean;
  action: string;
  data: unknown;
  raw_output: string;
  summary: string;
  truncated: boolean;
}> {
  const qs = new URLSearchParams();
  if (params?.status) qs.set('status', params.status);
  if (params?.repo) qs.set('repo', params.repo);
  if (params?.limit != null) qs.set('limit', String(params.limit));
  const suffix = qs.toString() ? `?${qs.toString()}` : '';
  return apiFetch(`/api/v1/quartermaster/tasks${suffix}`);
}

export async function getQuartermasterTask(
  id: string,
  notesLimit?: number,
): Promise<{
  ok: boolean;
  action: string;
  data: unknown;
  raw_output: string;
  summary: string;
  truncated: boolean;
}> {
  const qs = notesLimit != null ? `?notes_limit=${encodeURIComponent(String(notesLimit))}` : '';
  return apiFetch(`/api/v1/quartermaster/tasks/${encodeURIComponent(id)}${qs}`);
}

export async function dispatchQuartermaster(payload: {
  id: string;
  agent?: string;
  model?: string;
  actor?: string;
  ttl?: string;
  verify?: boolean;
  candidates?: number;
  thread_id?: string;
  source_command?: string;
}): Promise<{
  ok: boolean;
  staged_for_approval: boolean;
  intent_id?: string;
  payload_blake3?: string;
  revision?: number;
  approval?: OutboxIntentRecord;
  summary: string;
  data?: unknown;
}> {
  return apiFetch('/api/v1/quartermaster/dispatch', {
    method: 'POST',
    body: JSON.stringify(payload),
  });
}

// =============================================================================
// Sprint 3: Atlas (Bi-Temporal Memory, Compaction, Progressive Tools & Proactive)
// =============================================================================

export async function searchMemory(params: {
  q: string;
  asOfValidMs?: number | null;
  asOfTxMs?: number | null;
  limit?: number;
}): Promise<MemorySearchResponse> {
  const qs = new URLSearchParams();
  qs.set('q', params.q);
  if (params.asOfValidMs != null) qs.set('as_of_valid_ms', String(params.asOfValidMs));
  if (params.asOfTxMs != null) qs.set('as_of_tx_ms', String(params.asOfTxMs));
  if (params.limit != null) qs.set('limit', String(params.limit));
  return apiFetch<MemorySearchResponse>(`/api/v1/memory/search?${qs.toString()}`);
}

export async function getMemoryGraph(params?: {
  asOfValidMs?: number | null;
  asOfTxMs?: number | null;
  includeSuperseded?: boolean;
}): Promise<{ snapshot: MemoryGraphSnapshot; as_of_valid_ms: number; as_of_tx_ms: number }> {
  const qs = new URLSearchParams();
  if (params?.asOfValidMs != null) qs.set('as_of_valid_ms', String(params.asOfValidMs));
  if (params?.asOfTxMs != null) qs.set('as_of_tx_ms', String(params.asOfTxMs));
  if (params?.includeSuperseded) qs.set('include_superseded', 'true');
  const suffix = qs.toString() ? `?${qs.toString()}` : '';
  return apiFetch(`/api/v1/memory/graph${suffix}`);
}

export async function createMemoryClaim(payload: {
  entity_name: string;
  entity_kind: EntityKind;
  predicate: string;
  content_text: string;
  pinned?: boolean;
}): Promise<MemoryClaim> {
  const res = await apiFetch<{ claim: MemoryClaim }>('/api/v1/memory/claims', {
    method: 'POST',
    body: JSON.stringify(payload),
  });
  return res.claim;
}

export async function pinMemoryClaim(claimId: string, pinned: boolean): Promise<MemoryClaim> {
  const res = await apiFetch<{ claim: MemoryClaim }>(
    `/api/v1/memory/claims/${encodeURIComponent(claimId)}/pin`,
    {
      method: 'POST',
      body: JSON.stringify({ pinned }),
    },
  );
  return res.claim;
}

export async function correctMemoryClaim(
  claimId: string,
  newContentText: string,
  newPredicate?: string,
): Promise<MemoryClaim> {
  const res = await apiFetch<{ claim: MemoryClaim }>(
    `/api/v1/memory/claims/${encodeURIComponent(claimId)}/correct`,
    {
      method: 'POST',
      body: JSON.stringify({
        new_content_text: newContentText,
        new_predicate: newPredicate,
      }),
    },
  );
  return res.claim;
}

export async function runMemoryConsolidation(): Promise<ConsolidationReport> {
  const res = await apiFetch<{ report: ConsolidationReport }>('/api/v1/memory/consolidate', {
    method: 'POST',
    body: JSON.stringify({}),
  });
  return res.report;
}

export async function listMemoryProposals(): Promise<{
  proposals: MemoryProposal[];
  pending_count: number;
}> {
  return apiFetch('/api/v1/memory/proposals');
}

export async function approveMemoryProposal(
  proposalId: string,
  note?: string,
): Promise<{ proposal: MemoryProposal; claim: MemoryClaim }> {
  return apiFetch(`/api/v1/memory/proposals/${encodeURIComponent(proposalId)}/approve`, {
    method: 'POST',
    body: JSON.stringify({ note }),
  });
}

export async function rejectMemoryProposal(
  proposalId: string,
  note?: string,
): Promise<{ proposal: MemoryProposal }> {
  return apiFetch(`/api/v1/memory/proposals/${encodeURIComponent(proposalId)}/reject`, {
    method: 'POST',
    body: JSON.stringify({ note }),
  });
}

export async function importMcpMemory(stageAsProposals = true): Promise<{
  report: {
    source_server: string;
    fetched_count: number;
    imported_count: number;
    skipped_duplicates: number;
    gated_as_proposals: boolean;
    read_only_verified: boolean;
  };
}> {
  return apiFetch('/api/v1/memory/import-mcp', {
    method: 'POST',
    body: JSON.stringify({ stage_as_proposals: stageAsProposals }),
  });
}

export async function getThreadContext(threadId: string): Promise<ThreadContextResponse> {
  return apiFetch(`/api/v1/threads/${encodeURIComponent(threadId)}/context`);
}

export async function compactThread(
  threadId: string,
  force = true,
): Promise<{ compacted: boolean; compaction_nodes: CompactionNode[] }> {
  return apiFetch(`/api/v1/threads/${encodeURIComponent(threadId)}/compact`, {
    method: 'POST',
    body: JSON.stringify({ force }),
  });
}

export async function mountThreadTools(
  threadId: string,
  toolIds: string[],
): Promise<{ mounted_tools: string[]; monotonic: boolean }> {
  return apiFetch(`/api/v1/threads/${encodeURIComponent(threadId)}/mount-tools`, {
    method: 'POST',
    body: JSON.stringify({ tool_ids: toolIds }),
  });
}

export async function loadThreadSkill(
  threadId: string,
  skillId: string,
): Promise<{ mounted_skills: string[] }> {
  return apiFetch(`/api/v1/threads/${encodeURIComponent(threadId)}/load-skill`, {
    method: 'POST',
    body: JSON.stringify({ skill_id: skillId }),
  });
}

export async function searchCatalogTools(params?: {
  q?: string;
  server?: string;
  threadId?: string | null;
}): Promise<CatalogToolsResponse> {
  const qs = new URLSearchParams();
  if (params?.q) qs.set('q', params.q);
  if (params?.server) qs.set('server', params.server);
  if (params?.threadId) qs.set('thread_id', params.threadId);
  const suffix = qs.toString() ? `?${qs.toString()}` : '';
  return apiFetch<CatalogToolsResponse>(`/api/v1/catalog/tools${suffix}`);
}

export async function listCatalogSkills(threadId?: string | null): Promise<SkillSummary[]> {
  const qs = threadId ? `?thread_id=${encodeURIComponent(threadId)}` : '';
  const data = await apiFetch<{ skills: SkillSummary[] }>(`/api/v1/catalog/skills${qs}`);
  return data.skills;
}

export async function listCadences(): Promise<{
  cadences: CadenceRecord[];
  wheel: TimingWheelStats;
  wake_budget: WakeBudgetSnapshot;
}> {
  return apiFetch('/api/v1/proactive/cadences');
}

export async function createCadence(payload: {
  name: string;
  schedule: ScheduleExpr;
  timezone: string;
  objective_template: string;
  enabled: boolean;
}): Promise<{ cadence: CadenceRecord }> {
  return apiFetch('/api/v1/proactive/cadences', {
    method: 'POST',
    body: JSON.stringify(payload),
  });
}

export async function toggleCadence(cadenceId: string, enabled: boolean): Promise<void> {
  await apiFetch(`/api/v1/proactive/cadences/${encodeURIComponent(cadenceId)}/toggle`, {
    method: 'POST',
    body: JSON.stringify({ enabled }),
  });
}

export async function runCadence(
  cadenceId: string,
  dryRun: boolean,
): Promise<{ run: ProactiveRunRecord }> {
  return apiFetch(`/api/v1/proactive/cadences/${encodeURIComponent(cadenceId)}/run`, {
    method: 'POST',
    body: JSON.stringify({ dry_run: dryRun }),
  });
}

export async function listSentinels(): Promise<{
  sentinels: SentinelRecord[];
  wheel: TimingWheelStats;
  wake_budget: WakeBudgetSnapshot;
}> {
  return apiFetch('/api/v1/proactive/sentinels');
}

export async function toggleSentinel(sentinelId: string, enabled: boolean): Promise<void> {
  await apiFetch(`/api/v1/proactive/sentinels/${encodeURIComponent(sentinelId)}/toggle`, {
    method: 'POST',
    body: JSON.stringify({ enabled }),
  });
}

export async function runSentinel(
  sentinelId: string,
  dryRun: boolean,
): Promise<{ run: ProactiveRunRecord; decision: Record<string, unknown> }> {
  return apiFetch(`/api/v1/proactive/sentinels/${encodeURIComponent(sentinelId)}/run`, {
    method: 'POST',
    body: JSON.stringify({ dry_run: dryRun }),
  });
}

export async function snoozeSentinel(
  sentinelId: string,
  durationSecs: number,
  dedupKey?: string,
): Promise<void> {
  await apiFetch(`/api/v1/proactive/sentinels/${encodeURIComponent(sentinelId)}/snooze`, {
    method: 'POST',
    body: JSON.stringify({ duration_secs: durationSecs, dedup_key: dedupKey }),
  });
}

export async function listProactiveRuns(): Promise<{
  runs: ProactiveRunRecord[];
  wheel: TimingWheelStats;
  wake_budget: WakeBudgetSnapshot;
}> {
  return apiFetch('/api/v1/proactive/runs');
}

export async function getMcpHealth(): Promise<McpHealthResponse> {
  return apiFetch('/api/v1/mcp/health');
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

// =============================================================================
// Sprint 4: Rich Artifacts, Causal Provenance, Feedback & Weekly Reflector
// =============================================================================

export async function listArtifacts(threadId?: string | null): Promise<ArtifactRecord[]> {
  const qs = threadId ? `?thread_id=${encodeURIComponent(threadId)}` : '';
  const data = await apiFetch<{ artifacts: ArtifactRecord[] }>(`/api/v1/artifacts${qs}`);
  return data.artifacts;
}

export async function getArtifact(artifactId: string): Promise<ArtifactRecord> {
  const data = await apiFetch<{ artifact: ArtifactRecord }>(
    `/api/v1/artifacts/${encodeURIComponent(artifactId)}`,
  );
  return data.artifact;
}

export async function createArtifact(payload: {
  thread_id?: string | null;
  turn_id?: string | null;
  title: string;
  media_type?: string;
  card?: MeridianCard;
  content?: string;
  metadata?: Record<string, unknown>;
}): Promise<ArtifactRecord> {
  const data = await apiFetch<{ artifact: ArtifactRecord }>('/api/v1/artifacts', {
    method: 'POST',
    body: JSON.stringify(payload),
  });
  return data.artifact;
}

export async function getProvenance(targetId: string, maxHops = 64): Promise<ProvenanceSlice> {
  const data = await apiFetch<{ provenance: ProvenanceSlice }>(
    `/api/v1/provenance/${encodeURIComponent(targetId)}?max_hops=${maxHops}`,
  );
  return data.provenance;
}

export async function listFeedback(threadId?: string | null): Promise<FeedbackRecord[]> {
  const qs = threadId ? `?thread_id=${encodeURIComponent(threadId)}` : '';
  const data = await apiFetch<{ feedback: FeedbackRecord[] }>(`/api/v1/feedback${qs}`);
  return data.feedback;
}

export async function recordFeedback(payload: {
  target_id: string;
  target_event_id?: string | null;
  thread_id?: string | null;
  turn_id?: string | null;
  signal: FeedbackSignalKind;
  tag?: string;
  note?: string;
}): Promise<FeedbackRecord> {
  const data = await apiFetch<{ feedback: FeedbackRecord }>('/api/v1/feedback', {
    method: 'POST',
    body: JSON.stringify(payload),
  });
  return data.feedback;
}

export async function listReflectorProposals(status?: string): Promise<{
  proposals: ReflectorProposalRecord[];
  pending_count: number;
}> {
  const qs = status ? `?status=${encodeURIComponent(status)}` : '';
  return apiFetch(`/api/v1/reflector/proposals${qs}`);
}

export async function runReflector(): Promise<{
  report: ReflectorRunReport;
  staged_proposals: ReflectorProposalRecord[];
}> {
  return apiFetch('/api/v1/reflector/run', {
    method: 'POST',
    body: JSON.stringify({}),
  });
}

export async function promoteReflectorProposal(
  proposalId: string,
  note?: string,
): Promise<{ proposal: ReflectorProposalRecord; written_skill_path?: string | null }> {
  return apiFetch(`/api/v1/reflector/proposals/${encodeURIComponent(proposalId)}/promote`, {
    method: 'POST',
    body: JSON.stringify({ note }),
  });
}

export async function dismissReflectorProposal(
  proposalId: string,
  note?: string,
): Promise<{ proposal: ReflectorProposalRecord }> {
  return apiFetch(`/api/v1/reflector/proposals/${encodeURIComponent(proposalId)}/dismiss`, {
    method: 'POST',
    body: JSON.stringify({ note }),
  });
}

// =============================================================================
// Generic Watches & Notifications Endpoints
// =============================================================================

export async function listWatches(params?: {
  kind?: WatchKind | '';
  status?: WatchStatus | 'all';
}): Promise<{ watches: WatchRecord[]; active_count: number; enabled?: boolean }> {
  const qs = new URLSearchParams();
  if (params?.kind) qs.set('kind', params.kind);
  if (params?.status) qs.set('status', params.status);
  const suffix = qs.toString() ? `?${qs.toString()}` : '';
  return apiFetch(`/api/v1/watches${suffix}`);
}

export async function createWatch(payload: {
  kind: WatchKind;
  target: string;
  thread_id?: string | null;
  label?: string;
  options?: Record<string, unknown>;
  follow_up_prompt?: string;
  follow_up_on?: string[];
  follow_up_thread_id?: string | null;
  follow_up_max_runs?: number;
}): Promise<{ watch: WatchRecord; created: boolean }> {
  return apiFetch('/api/v1/watches', {
    method: 'POST',
    body: JSON.stringify(payload),
  });
}

export async function deleteWatch(
  watchId: string,
): Promise<{ canceled: boolean; watch: WatchRecord }> {
  return apiFetch(`/api/v1/watches/${encodeURIComponent(watchId)}`, {
    method: 'DELETE',
  });
}

function deriveFallbackCounts(items: NotificationRecord[]): NotificationCounts {
  const now = Date.now();
  const counts: NotificationCounts = { active: 0, snoozed: 0, resolved: 0, dismissed: 0 };
  for (const n of items) {
    const st = n.effective_triage_state ?? n.triage_state ?? 'open';
    if (st === 'resolved' || st === 'dismissed') {
      counts.resolved += 1;
      if (st === 'dismissed') counts.dismissed = (counts.dismissed ?? 0) + 1;
    } else if (st === 'snoozed') {
      const until = n.snoozed_until ? Date.parse(n.snoozed_until) : 0;
      if (!until || until <= now) {
        counts.active += 1;
      } else {
        counts.snoozed += 1;
      }
    } else {
      counts.active += 1;
    }
  }
  return counts;
}

export async function listNotifications(
  state?: NotificationFilterState,
): Promise<NotificationsListResponse> {
  const path =
    !state || state === 'active'
      ? '/api/v1/notifications'
      : `/api/v1/notifications?state=${encodeURIComponent(state)}`;
  const data = await apiFetch<{
    notifications?: NotificationRecord[];
    auto_cleared?: NotificationRecord[];
    counts?: NotificationCounts;
    state?: NotificationFilterState;
  }>(path);
  const notifications = data.notifications ?? [];
  const auto_cleared = data.auto_cleared ?? [];
  const counts = data.counts ?? deriveFallbackCounts(notifications);
  return {
    notifications,
    auto_cleared,
    counts,
    state: data.state ?? state ?? 'active',
  };
}

export async function createNotification(payload: {
  title: string;
  body: string;
  urgency?: string;
  target_kind?: string;
  target_id?: string;
  expires_at?: string;
  expires_reason?: string;
  validity_conditions?: ValidityCondition[];
}): Promise<{ ok: boolean; notification: NotificationRecord; counts?: NotificationCounts }> {
  return apiFetch('/api/v1/notifications', {
    method: 'POST',
    body: JSON.stringify(payload),
  });
}

export async function undoAutoClearedNotification(
  notificationId: string,
): Promise<UndoAutoClearResponse> {
  return apiFetch(`/api/v1/notifications/${encodeURIComponent(notificationId)}/expiry/undo`, {
    method: 'POST',
    body: JSON.stringify({}),
  });
}

export async function refreshNotificationsExpiry(
  notificationId?: string,
): Promise<Record<string, unknown>> {
  return apiFetch('/api/v1/notifications/expiry/refresh', {
    method: 'POST',
    body: JSON.stringify(notificationId ? { notification_id: notificationId } : {}),
  });
}

export async function triageNotification(
  notificationId: string,
  payload: {
    action: NotificationTriageAction;
    duration_minutes?: number;
    snooze_until?: string;
    preset?: '1h' | 'tomorrow';
  },
): Promise<NotificationTriageResponse> {
  return apiFetch(`/api/v1/notifications/${encodeURIComponent(notificationId)}/triage`, {
    method: 'POST',
    body: JSON.stringify(payload),
  });
}

export async function openNotificationInChat(
  notificationId: string,
  payload?: { prompt?: string; auto_send?: boolean },
): Promise<OpenNotificationInChatResponse> {
  return apiFetch(`/api/v1/notifications/${encodeURIComponent(notificationId)}/open-in-chat`, {
    method: 'POST',
    body: JSON.stringify(payload ?? {}),
  });
}

export async function unwatchNotification(
  notificationId: string,
): Promise<UnwatchNotificationResponse> {
  return apiFetch(`/api/v1/notifications/${encodeURIComponent(notificationId)}/unwatch`, {
    method: 'POST',
    body: JSON.stringify({}),
  });
}

export async function answerNotification(
  notificationId: string,
  payload: {
    option_id?: string;
    free_text?: string;
    expected_content_hash?: string;
    skip_dispatch?: boolean;
  },
): Promise<AnswerNotificationResponse> {
  return apiFetch(`/api/v1/notifications/${encodeURIComponent(notificationId)}/answer`, {
    method: 'POST',
    body: JSON.stringify(payload),
  });
}

export async function retryDecisionFollowup(notificationId: string): Promise<unknown> {
  return apiFetch('/api/v1/notifications/' + encodeURIComponent(notificationId) + '/followup/retry', {
    method: 'POST',
    body: JSON.stringify({}),
  });
}
