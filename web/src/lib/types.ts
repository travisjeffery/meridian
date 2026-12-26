export type HarnessKind =
  | 'agy_stream_json'
  | 'agy_acp'
  | 'pi_json'
  | 'pi_rpc'
  | 'direct_http'
  | 'mock';
export type ModelTier = 't0_fast' | 't1_balanced' | 't2_deep' | 't3_verifier';
export type AppTab = 'chat' | 'inbox' | 'work';

export type TurnState =
  | 'queued'
  | 'planning'
  | 'running'
  | 'steering'
  | 'waiting_workers'
  | 'waiting_approval'
  | 'verifying'
  | 'completed'
  | 'interrupted'
  | 'budget_exhausted'
  | 'failed';

export type ToolState =
  | 'pending_policy'
  | 'denied'
  | 'awaiting_approval'
  | 'dispatched'
  | 'streaming'
  | 'retry_wait'
  | 'ambiguous_outcome'
  | 'succeeded'
  | 'failed'
  | 'cancelled';

export type ApprovalState =
  | 'drafted'
  | 'pending_review'
  | 'edited'
  | 'approved'
  | 'rejected'
  | 'expired'
  | 'superseded';

export type OutboxState =
  | 'staged'
  | 'approved'
  | 'lease_acquired'
  | 'executing'
  | 'retry_backoff'
  | 'uncertain'
  | 'reconciling'
  | 'compensating'
  | 'confirmed'
  | 'compensated'
  | 'cancelled'
  | 'dead_lettered';

export type WorkerState =
  | 'pending'
  | 'ready'
  | 'provisioning'
  | 'running'
  | 'verifying'
  | 'succeeded'
  | 'timed_out'
  | 'cancelled'
  | 'failed'
  | 'skipped'
  | 'reaped';

export type CapabilityClass =
  | 'r0_pure'
  | 'r1_read_local'
  | 'r2_read_external'
  | 'w1_write_local'
  | 'w2_write_external'
  | 'x_forbidden';

export interface HealthResponse {
  status: string;
  version: string;
  primary_harness: HarnessKind;
  available_harnesses: HarnessKind[];
  mcp_read_only: boolean;
  mcp_server_count: number;
  pending_approvals?: number;
  webauthn_enrolled?: boolean;
  vapid_public_key?: string;
  csrf_token: string;
}

export interface ThreadSummary {
  thread_id: string;
  title: string;
  default_tier: ModelTier;
  harness_kind: HarnessKind;
  active_turn_id: string | null;
  last_stream_seq: number;
  created_at_ms: number;
  updated_at_ms: number;
  archived: boolean;
}

export interface BudgetEnvelope {
  max_input_tokens: number;
  max_output_tokens: number;
  max_cost_microdollars: number;
  max_wall_clock_ms: number;
  max_tool_calls: number;
  max_recursion_depth: number;
  max_concurrent_workers: number;
}

export interface BudgetUsage {
  input_tokens: number;
  output_tokens: number;
  cached_input_tokens: number;
  cost_microdollars: number;
  elapsed_wall_clock_ms: number;
  tool_calls: number;
  reserved_input_tokens: number;
  reserved_output_tokens: number;
  reserved_cost_microdollars: number;
  reserved_tool_calls: number;
}

export interface TurnSummary {
  turn_id: string;
  thread_id: string;
  state: TurnState;
  budget?: BudgetEnvelope;
  usage?: BudgetUsage;
  revision_count?: number;
  reason: string | null;
  started_at_ms: number;
  updated_at_ms: number;
}

export interface ChatMessage {
  message_id: string;
  thread_id: string;
  turn_id: string;
  role: 'user' | 'assistant' | 'system';
  content_text: string;
  harness_kind: HarnessKind | null;
  model: string | null;
  stream_seq: number;
  created_at_ms: number;
}

export interface ToolCallTrace {
  call_id: string;
  thread_id: string;
  turn_id: string;
  server: string;
  tool_name: string;
  capability_class: CapabilityClass;
  state: ToolState;
  args_json: string;
  output_preview: string | null;
  error_text: string | null;
  started_at_ms: number;
  updated_at_ms: number;
}

export interface ThreadDetailResponse {
  thread: ThreadSummary;
  turns: TurnSummary[];
  messages: ChatMessage[];
  tool_calls: ToolCallTrace[];
}

export interface OutboxIntentRecord {
  intent_id: string;
  idempotency_key_hex: string;
  thread_id: string | null;
  turn_id: string | null;
  call_id: string | null;
  origin_event_id: string;
  server: string;
  tool_name: string;
  revision: number;
  payload_blake3: string;
  payload_json: string;
  payload_cas_hash: string;
  preview_json: string;
  preview_card_cas_hash: string;
  high_risk: boolean;
  approval_state: ApprovalState;
  outbox_state: OutboxState;
  stepup_verified: boolean;
  lease_owner: string | null;
  lease_expires_at_ms: number | null;
  retry_after_ms: number | null;
  attempts: number;
  remote_ref: string | null;
  last_error: string | null;
  expires_at_ms: number;
  created_at_ms: number;
  updated_at_ms: number;
}

export interface CapabilityLeaseRecord {
  lease_id: string;
  server: string;
  tool_pattern: string;
  scope_json: string;
  max_uses: number;
  used_count: number;
  expires_at_ms: number;
  revoked: boolean;
  created_at_ms: number;
}

export interface ApprovalsListResponse {
  approvals: OutboxIntentRecord[];
  pending_count: number;
  leases: CapabilityLeaseRecord[];
}

export interface EdgeCondition {
  type: 'on_success' | 'on_failure' | 'on_any' | 'quorum';
  group_id?: string;
  min_succeeded?: number;
}

export interface NodeKind {
  kind: 'llm_step' | 'tool_batch' | 'subagent' | 'barrier_merge' | 'verifier' | 'approval_gate';
  harness?: HarnessKind;
  objective?: string;
  prompt?: string;
  tier?: ModelTier;
  rubric_id?: string;
  generator_family?: string;
  critic_family?: string;
  intent_id?: string;
  calls?: Array<{ server: string; tool: string }>;
}

export interface TaskNodeRecord {
  node_id: string;
  turn_id: string;
  parent_node_id: string | null;
  depth: number;
  priority: number;
  group_id: string | null;
  node_kind: NodeKind;
  state: WorkerState;
  outcome_state: WorkerState | null;
  speculative: boolean;
  promoted: boolean;
  require_verification: boolean;
  revision_count: number;
  budget_lease: BudgetEnvelope;
  budget_spent: BudgetUsage;
  worker_epoch: string | null;
  worker_pgid: number | null;
  output_cas_hash: string | null;
  output_preview: string | null;
  error_text: string | null;
  steering_directives: string[];
  updated_at_ms: number;
}

export interface TaskEdgeRecord {
  turn_id: string;
  from_node_id: string;
  to_node_id: string;
  condition: EdgeCondition;
  satisfied: boolean;
}

export interface CriticVerdictRecord {
  event_id: string;
  turn_id: string;
  node_id: string | null;
  generator_family: string;
  critic_family: string;
  revision_round: number;
  verdict: {
    verdict: 'pass' | 'revise' | 'escalate_to_user';
    confidence_bps?: number;
    notes?: string;
    reason?: string;
    risk_summary?: string;
    issues?: Array<{ severity: string; summary: string; suggestion?: string }>;
  };
  occurred_at_ms: number;
}

export interface ConcurrencyLimits {
  global_llm_slots: number;
  interactive_reserved_llm_slots: number;
  available_shared_llm: number;
  available_interactive_reserve: number;
  global_subprocess_slots: number;
  available_subprocesses: number;
  per_mcp_server_slots: number;
}

export interface WorkResponse {
  nodes: TaskNodeRecord[];
  edges: TaskEdgeRecord[];
  critic_verdicts: CriticVerdictRecord[];
  turns: TurnSummary[];
  limits: ConcurrencyLimits;
}

export interface WebAuthnCredentialRecord {
  credential_id: string;
  device_label: string;
  rp_id: string;
  sign_count: number;
  created_at_ms: number;
  last_used_at_ms: number | null;
}

export interface StepUpRequiredError {
  status: 428;
  intent_id: string;
  payload_blake3: string;
  revision: number;
  has_registered_passkeys: boolean;
  message: string;
}

export interface StepUpAssertionPayload {
  challenge_id: string;
  credential_id: string;
  client_data_json_b64: string;
  authenticator_data_b64: string;
  signature_b64: string;
}

export interface McpServerStatus {
  name: string;
  allowed: boolean;
  read_only_enforced: boolean;
}

export interface McpToolInfo {
  server: string;
  name: string;
  description: string;
  capability: CapabilityClass;
}

export interface StreamFrame {
  kind:
    | 'delta'
    | 'thinking'
    | 'turn_state'
    | 'turn_steered'
    | 'message'
    | 'tool_call'
    | 'approval_updated'
    | 'work_node_updated'
    | 'work_edge_updated'
    | 'notification'
    | 'security_violation'
    | 'thread_updated'
    | 'resync'
    | 'ping';
  global_seq?: number;
  skipped?: number;
  thread_id?: string;
  turn_id?: string;
  delta?: string;
  state?: TurnState;
  reason?: string | null;
  message?: ChatMessage;
  tool_call?: ToolCallTrace;
  approval?: Partial<OutboxIntentRecord> & { intent_id?: string };
  work_node?: Partial<TaskNodeRecord> & { node_id?: string };
  work_edge?: TaskEdgeRecord;
  notification?: {
    urgency: string;
    channel: string;
    title: string;
    body: string;
    route?: string | null;
    dedup_key: string;
    status: string;
  };
  rule?: string;
  server?: string;
  tool?: string;
}
