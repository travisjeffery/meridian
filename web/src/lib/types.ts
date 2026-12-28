export type HarnessKind =
  | 'agy_stream_json'
  | 'agy_acp'
  | 'pi_json'
  | 'pi_rpc'
  | 'direct_http'
  | 'mock';
export type ModelTier = 't0_fast' | 't1_balanced' | 't2_deep' | 't3_verifier';
export type AppTab = 'chat' | 'inbox' | 'work' | 'atlas';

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

export type HarnessExecutionMode = 'strict' | 'liberal' | 'unsandboxed';

export interface HealthResponse {
  status: string;
  version: string;
  primary_harness: HarnessKind;
  available_harnesses: HarnessKind[];
  execution_mode?: HarnessExecutionMode;
  background_execution_mode?: HarnessExecutionMode;
  role_execution_modes?: Record<string, HarnessExecutionMode>;
  turn_idle_timeout_secs?: number;
  turn_max_duration_secs?: number;
  background_promote_after_secs?: number;
  worker_idle_timeout_secs?: number;
  worker_max_duration_secs?: number;
  system_prompt_file?: string | null;
  system_prompt_loaded?: boolean;
  system_prompt_bytes?: number;
  system_prompt_estimated_tokens?: number;
  system_prompt_blake3?: string | null;
  mcp_read_only: boolean;
  mcp_server_count: number;
  pending_approvals?: number;
  webauthn_enrolled?: boolean;
  vapid_public_key?: string;
  csrf_token: string;
}

export type ThreadTitleSource = 'default' | 'fallback_snippet' | 'auto_helium' | 'user';

export interface ThreadSummary {
  thread_id: string;
  title: string;
  title_source?: ThreadTitleSource;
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
  backgrounded?: boolean;
  backgrounded_at_ms?: number | null;
  started_at_ms: number;
  updated_at_ms: number;
}

export interface QueuedMessage {
  queue_id: string;
  thread_id: string;
  text: string;
  media_ids?: string[];
  harness_override?: HarnessKind | null;
  device_id?: string;
  status: string;
  turn_id?: string | null;
  created_at_ms: number;
  updated_at_ms: number;
}

export interface SendMessageResponse {
  thread_id?: string;
  turn_id?: string;
  queued?: boolean;
  queue_id?: string;
  queue_position?: number;
  active_turn_id?: string;
}

export type MediaKind = 'image' | 'audio_in' | 'audio_out';

export interface MediaAttachment {
  media_id: string;
  thread_id?: string | null;
  message_id?: string | null;
  kind: MediaKind;
  mime_type: string;
  url: string;
  byte_size: number;
  transcript?: string | null;
  transcript_status?: 'ok' | 'unavailable' | 'failed' | 'pending' | string | null;
  transcript_error?: string | null;
  duration_ms?: number | null;
  created_at_ms?: number;
  cached?: boolean;
  error?: string | null;
  detail?: string | null;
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
  attachments?: MediaAttachment[];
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
  queued_messages?: QueuedMessage[];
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
    | 'turn_backgrounded'
    | 'turn_steered'
    | 'queue_updated'
    | 'queue_dispatched'
    | 'message'
    | 'tool_call'
    | 'approval_updated'
    | 'work_node_updated'
    | 'work_edge_updated'
    | 'notification'
    | 'notification_updated'
    | 'security_violation'
    | 'thread_updated'
    | 'kv_telemetry'
    | 'artifact_published'
    | 'reflector_proposal_updated'
    | 'resync'
    | 'ping';
  global_seq?: number;
  skipped?: number;
  thread_id?: string;
  turn_id?: string;
  queue_id?: string;
  queued_messages?: QueuedMessage[];
  backgrounded?: boolean;
  delta?: string;
  state?: TurnState;
  reason?: string | null;
  message?: ChatMessage;
  tool_call?: ToolCallTrace;
  approval?: Partial<OutboxIntentRecord> & { intent_id?: string };
  work_node?: Partial<TaskNodeRecord> & { node_id?: string };
  work_edge?: TaskEdgeRecord;
  notification?: {
    notification_id?: string | null;
    urgency?: string;
    channel?: string;
    title?: string;
    body?: string;
    route?: string | null;
    dedup_key?: string;
    status?: string;
    target_key?: string | null;
    watch_id?: string | null;
  };
  rule?: string;
  server?: string;
  tool?: string;
  telemetry?: KvCacheTelemetry;
}

// =============================================================================
// Sprint 3: Atlas (Bi-Temporal Memory, Compaction/KV-Cache, Progressive Tools,
// Proactive Cadences/Sentinels & MCP Health)
// =============================================================================

export type EntityKind =
  | 'person'
  | 'project'
  | 'service'
  | 'repository'
  | 'preference'
  | 'commitment'
  | 'system'
  | 'concept';

export type MemorySourceKind =
  | 'user_asserted'
  | 'tool_observed'
  | 'inferred'
  | 'untrusted_turn'
  | 'mcp_import';

export type MemoryProposalStatus = 'pending' | 'approved' | 'rejected';

export interface MemoryEntity {
  entity_id: string;
  kind: EntityKind;
  canonical_name: string;
  aliases: string[];
  merged_into_id: string | null;
  created_at_ms: number;
}

export interface MemoryClaim {
  claim_id: string;
  entity_id: string;
  entity_name: string;
  entity_kind: EntityKind;
  predicate: string;
  content_text: string;
  source_kind: MemorySourceKind;
  source_event_id: string;
  supersedes_claim_id: string | null;
  confidence_bps: number;
  salience: number;
  decay_lambda: number;
  pinned: boolean;
  access_count: number;
  last_accessed_ms: number;
  valid_from_ms: number;
  valid_to_ms: number | null;
  tx_from_ms: number;
  tx_to_ms: number | null;
}

export interface MemoryEdge {
  edge_id: string;
  from_entity_id: string;
  relation: string;
  to_entity_id: string;
  weight: number;
  source_event_id: string;
  valid_from_ms: number;
  valid_to_ms: number | null;
  tx_from_ms: number;
  tx_to_ms: number | null;
}

export interface MemoryEpisode {
  episode_id: string;
  thread_id: string | null;
  summary_text: string;
  cas_hash: string;
  started_at_ms: number;
  ended_at_ms: number;
}

export interface MemoryProposal {
  proposal_id: string;
  thread_id: string | null;
  turn_id: string | null;
  source_event_id: string | null;
  source_kind: MemorySourceKind;
  entity_name: string;
  entity_kind: EntityKind;
  predicate: string;
  content_text: string;
  confidence_bps: number;
  valid_from_ms: number;
  valid_to_ms: number | null;
  supersedes_claim_id: string | null;
  status: MemoryProposalStatus;
  review_note: string | null;
  approved_claim_id: string | null;
  created_at_ms: number;
  reviewed_at_ms: number | null;
}

export interface MemorySearchHit {
  claim: MemoryClaim;
  rrf_score: number;
  vec_score: number;
  bm25_score: number;
  graph_score: number;
  salience_score: number;
  final_score: number;
}

export interface MemorySearchResponse {
  hits: MemorySearchHit[];
  as_of_valid_ms: number;
  as_of_tx_ms: number;
  latency_ms: number;
  embedder_backend: string;
  indexed_vectors: number;
}

export interface MemoryGraphSnapshot {
  entities: MemoryEntity[];
  claims: MemoryClaim[];
  edges: MemoryEdge[];
  episodes: MemoryEpisode[];
  embedder_backend: string;
  indexed_vectors: number;
}

export interface ConsolidationReport {
  duplicates_reinforced: number;
  claims_superseded: number;
  conflicts_staged_for_review: number;
  claims_decayed: number;
  ran_at_ms: number;
}

export interface CasPointerStub {
  cas_hash: string;
  turn_seq: number;
  source_label: string;
  bytes: number;
  summary: string;
}

export interface CompactionNode {
  compaction_id: string;
  thread_id: string;
  parent_compaction_id: string | null;
  span_start_seq: number;
  span_end_seq: number;
  summary_cas_hash: string;
  summary_text: string;
  pointer_stubs: CasPointerStub[];
  tokens_before: number;
  tokens_after: number;
  created_at_ms: number;
}

export interface KvCacheTelemetry {
  prefix_hash_t0: string | null;
  prefix_hash_t1: string | null;
  prefix_hash_t2: string | null;
  tier0_tokens: number;
  tier1_tokens: number;
  tier2_tokens: number;
  tier3_tokens: number;
  total_input_tokens: number;
  cached_input_tokens: number;
  cache_hit_ratio_bps: number;
  t0_cache_hit: boolean;
  t1_cache_hit: boolean;
  t2_cache_hit: boolean;
}

export interface ThreadContextResponse {
  thread_id: string;
  mounted_tools: string[];
  mounted_skills: string[];
  compaction_nodes: CompactionNode[];
  telemetry: KvCacheTelemetry;
  tier0_max_tokens: number;
}

export interface ToolSummary {
  tool_id: string;
  server: string;
  name: string;
  description: string;
  capability: CapabilityClass;
  estimated_tokens: number;
  mounted: boolean;
}

export interface SkillSummary {
  skill_id: string;
  title: string;
  description: string;
  tags: string[];
  estimated_tokens: number;
  loaded: boolean;
}

export interface ServerDirectoryEntry {
  name: string;
  scope: string;
  classes: string;
}

export interface CatalogToolsResponse {
  tools: ToolSummary[];
  server_directory: ServerDirectoryEntry[];
  tier0_tokens: number;
  tier0_max_tokens: number;
  admitter_excluded: boolean;
}

export type ScheduleExpr =
  | { kind: 'cron'; expr: string }
  | { kind: 'interval_secs'; secs: number }
  | { kind: 'one_shot'; at_ms: number };

export interface CadenceSpec {
  id: string;
  name: string;
  schedule: ScheduleExpr;
  timezone: string;
  jitter_max_secs: number;
  quiet_hours_policy: 'defer' | 'run_silent' | 'bypass';
  objective_template: string;
  default_tier: ModelTier;
  urgency: string;
  enabled: boolean;
}

export interface CadenceRecord {
  spec: CadenceSpec;
  next_fire_at_ms: number | null;
  last_run_at_ms: number | null;
  last_status: string | null;
}

export interface SentinelSpec {
  id: string;
  name: string;
  poll_interval_secs: number;
  probe:
    | { kind: 'mcp_read_query'; server: string; tool: string; args_json: string }
    | { kind: 'local_metric'; metric_name: string };
  predicate: Record<string, unknown>;
  dedup_key_path: string | null;
  min_consecutive_matches: number;
  cooldown_secs: number;
  urgency: string;
  enabled: boolean;
}

export interface SentinelRecord {
  spec: SentinelSpec;
  watermark_json: string;
  consecutive_hits: number;
  cooldown_until_ms: number;
  next_poll_at_ms: number | null;
  stage1_polls: number;
  stage2_triggers: number;
  last_poll_at_ms: number | null;
  last_summary: string | null;
  snoozed_until_ms: number | null;
}

export interface TimingWheelStats {
  tick_ms: number;
  current_time_ms: number;
  active_timers: number;
  l0_count: number;
  l1_count: number;
  l2_count: number;
  l3_count: number;
  overflow_count: number;
  next_fire_at_ms: number | null;
}

export interface WakeBudgetSnapshot {
  wakes_last_hour: number;
  max_wakes_per_hour: number;
  stage2_last_hour: number;
  max_stage2_per_hour: number;
  daily_cost_microdollars: number;
  max_daily_cost_microdollars: number;
}

export interface ProactiveRunRecord {
  run_id: string;
  source_kind: string;
  source_id: string;
  source_name: string;
  dry_run: boolean;
  triggered_stage2: boolean;
  status: string;
  summary: string;
  cost_microdollars: number;
  started_at_ms: number;
  finished_at_ms: number;
}

export interface McpTokenHealth {
  token_path: string;
  file_exists: boolean;
  token_loaded: boolean;
  permissions_ok_0600: boolean;
  mode_octal: string | null;
  modified_at_ms: number | null;
  age_hours: number | null;
  expiry_status: string;
}

export interface McpServerHealthRow {
  name: string;
  allowed: boolean;
  reachable: boolean;
  available_permits: number;
  max_permits: number;
  cached_tool_count: number;
  error: string | null;
}

export interface McpHealthResponse {
  base_url: string;
  read_only_mode: boolean;
  admitter_excluded_layers: number;
  token_health: McpTokenHealth;
  servers: McpServerHealthRow[];
}

// =============================================================================
// Sprint 4: Rich Artifacts, Causal Provenance, Feedback & Weekly Reflector
// =============================================================================

export interface IncidentLogExcerpt {
  timestamp: string;
  level: string;
  source: string;
  message: string;
  cas_hash?: string | null;
}

export interface CardAction {
  id: string;
  label: string;
  kind: string;
  payload?: string | null;
}

export interface IncidentCardData {
  card_type: 'incident_card';
  severity: string;
  title: string;
  summary: string;
  affected_services: string[];
  sparkline_label?: string | null;
  sparkline_points: number[];
  log_excerpts: IncidentLogExcerpt[];
  actions?: CardAction[];
}

export interface DiffLine {
  kind: 'context' | 'add' | 'del' | string;
  old_line?: number | null;
  new_line?: number | null;
  text: string;
}

export interface DiffHunk {
  header: string;
  lines: DiffLine[];
}

export interface DiffCardData {
  card_type: 'diff_card';
  title: string;
  file_path: string;
  base_ref?: string | null;
  head_ref?: string | null;
  additions: number;
  deletions: number;
  hunks: DiffHunk[];
}

export interface TableColumn {
  key: string;
  label: string;
  numeric?: boolean;
}

export interface TableCardData {
  card_type: 'table_card';
  title: string;
  subtitle?: string | null;
  columns: TableColumn[];
  rows: string[][];
  sortable?: boolean;
  filterable?: boolean;
}

export interface DecisionOption {
  id: string;
  label: string;
  summary: string;
  pros: string[];
  cons: string[];
  recommended?: boolean;
}

export interface DecisionCardData {
  card_type: 'decision_card';
  title: string;
  prompt: string;
  status: string;
  selected_option_id?: string | null;
  options: DecisionOption[];
}

export type MeridianCard =
  | IncidentCardData
  | DiffCardData
  | TableCardData
  | DecisionCardData;

export interface ArtifactRecord {
  artifact_id: string;
  thread_id: string | null;
  turn_id: string | null;
  origin_event_id: string | null;
  title: string;
  media_type: string;
  card_kind: string | null;
  cas_hash: string;
  raw_bytes: number;
  metadata_json: string;
  created_at_ms: number;
  content?: string | null;
  card?: MeridianCard | null;
}

export interface ProvenanceEdge {
  parent_event_id: string;
  child_event_id: string;
}

export interface ProvenanceEventNode {
  event_id: string;
  global_seq: number;
  stream_seq: number | null;
  trace_id: string;
  thread_id: string | null;
  occurred_at_ms: number;
  actor_label: string;
  kind: string;
  category: string;
  summary: string;
  causal_parents: string[];
  cas_hashes: string[];
  hop_distance: number;
}

export interface ProvenanceMcpEvidence {
  event_id: string;
  call_id: string;
  server: string;
  tool: string;
  capability_class: CapabilityClass;
  output_cas_hash: string | null;
  output_preview: string | null;
  occurred_at_ms: number;
}

export interface ProvenanceMemoryClaim {
  event_id: string;
  claim_id: string;
  entity_name: string;
  predicate: string;
  content_text: string;
  source_kind: string;
  occurred_at_ms: number;
}

export interface ProvenanceCompactionRef {
  event_id: string;
  compaction_id: string;
  span_start_seq: number;
  span_end_seq: number;
  summary_cas_hash: string;
  tokens_before: number;
  tokens_after: number;
  pointer_count: number;
  occurred_at_ms: number;
}

export interface ProvenanceOutboxRecord {
  event_id: string;
  intent_id: string;
  server: string;
  tool_name: string;
  approval_state: ApprovalState;
  outbox_state: OutboxState;
  payload_blake3: string;
  revision: number;
  remote_ref: string | null;
  occurred_at_ms: number;
}

export interface ProvenanceArtifactRef {
  event_id: string;
  artifact_id: string;
  title: string;
  media_type: string;
  card_kind: string | null;
  cas_hash: string;
  occurred_at_ms: number;
}

export interface ProvenanceSlice {
  target_id: string;
  target_kind: string;
  origin_event_id: string;
  trace_id: string;
  thread_id: string | null;
  turn_id: string | null;
  root_triggers: ProvenanceEventNode[];
  timeline: ProvenanceEventNode[];
  edges: ProvenanceEdge[];
  mcp_evidence: ProvenanceMcpEvidence[];
  memory_claims: ProvenanceMemoryClaim[];
  compaction_pointers: ProvenanceCompactionRef[];
  outbox_records: ProvenanceOutboxRecord[];
  artifacts: ProvenanceArtifactRef[];
  max_hops: number;
  truncated: boolean;
}

export type FeedbackSignalKind = 'thumbs_up' | 'thumbs_down' | 'edit' | 'reject' | 'correction';

export interface FeedbackRecord {
  feedback_id: string;
  event_id: string;
  target_event_id: string | null;
  target_id: string;
  thread_id: string | null;
  turn_id: string | null;
  signal: FeedbackSignalKind;
  tag: string | null;
  note: string | null;
  created_at_ms: number;
}

export interface ReflectorProposalRecord {
  proposal_id: string;
  origin_event_id: string;
  kind: 'skill_pack_diff' | 'eval_regression_case' | 'combined';
  title: string;
  summary: string;
  target_skill_id: string | null;
  skill_diff_text: string | null;
  diff_cas_hash: string | null;
  eval_case_json: string | null;
  eval_case_cas_hash: string | null;
  source_feedback_ids: string[];
  baseline_pass_bps: number;
  candidate_pass_bps: number;
  sandbox_verified: boolean;
  status: 'pending' | 'promoted' | 'dismissed';
  review_note: string | null;
  created_at_ms: number;
  reviewed_at_ms: number | null;
}

export interface ReflectorRunReport {
  feedback_analyzed: number;
  negative_signals_clustered: number;
  baseline_eval_passed: boolean;
  baseline_pass_bps: number;
  rejected_unsafe_candidates: number;
}

export type WatchKind = 'quartermaster' | 'systemd_unit' | 'meridian_run' | 'github_pr';
export type WatchSource = 'auto_dispatch' | 'auto_run' | 'manual' | 'catchup';
export type WatchStatus = 'active' | 'completed' | 'expired' | 'canceled';

export interface WatchRecord {
  watch_id: string;
  kind: WatchKind;
  target: string;
  thread_id: string | null;
  source: WatchSource;
  label: string | null;
  title: string | null;
  created_at_ms: number;
  expires_at_ms: number;
  poll_interval_secs: number;
  last_polled_at_ms: number | null;
  last_state: string;
  last_notified_state: string | null;
  status: WatchStatus;
  options_json: string;
  last_summary: string | null;
  last_error: string | null;
  consecutive_errors: number;
  error_notified: boolean;
  updated_at_ms: number;
  follow_up_prompt: string | null;
  follow_up_on: string[];
  follow_up_thread_id: string | null;
  follow_up_max_runs: number;
  follow_up_runs_count: number;
  follow_up_last_triggered_at_ms: number | null;
  follow_up_last_run_id: string | null;
}

export type NotificationTriageState =
  | 'open'
  | 'snoozed'
  | 'acknowledged'
  | 'resolved'
  | 'dismissed';

export type NotificationFilterState =
  | 'active'
  | 'snoozed'
  | 'resolved'
  | 'dismissed'
  | 'auto_cleared'
  | 'all';

export type NotificationTriageAction = 'acknowledge' | 'dismiss' | 'reopen' | 'snooze' | 'resolve';

export interface NotificationCounts {
  active: number;
  snoozed: number;
  resolved: number;
  dismissed?: number;
  auto_cleared?: number;
}

export type DecisionDeliveryMode = 'qm_task_note' | 'qm_decision' | 'chat_fallback';
export type DecisionOptionSource = 'parsed' | 'helium_derived';
export type RecommendationSource =
  | 'source_explicit'
  | 'conservative_default'
  | 'helium_suggested';
export type DecisionDeliveryStatus = 'pending' | 'delivered' | 'failed' | 'fallback';

export interface DecisionReference {
  label: string;
  url?: string | null;
  head_sha?: string | null;
  summary?: string | null;
  live_state?: string | null;
  live_head_sha?: string | null;
  stale_reason?: string | null;
}

export interface DecisionFollowupView {
  status: 'awaiting_dispatch_approval' | 'working' | 'worker_attached' | 'answer_saved' | 'failed' | 'done' | string;
  task_id: string;
  message: string;
  answer_text?: string | null;
  intent_id?: string | null;
  payload_blake3?: string | null;
  revision?: number | null;
  error?: string | null;
  pending?: boolean;
}

export interface DecisionChoice {
  id: string;
  number: number;
  label: string;
  full_text: string;
  detail?: string | null;
  recommended: boolean;
  implies_external_write: boolean;
  disabled?: boolean;
  disabled_reason?: string | null;
}

export type InboxExpiryOutcome = 'active' | 'partially_resolved' | 'changed' | 'auto_cleared';

export interface DroppedReferenceRecord {
  condition_id: string;
  source: string;
  target: string;
  label: string;
  reason: string;
  live_state?: string | null;
  dropped_at_ms: number;
}

export interface ChangedSourceRecord {
  condition_id: string;
  source: string;
  target: string;
  label: string;
  expected_head_sha?: string | null;
  live_head_sha?: string | null;
  reason: string;
  detected_at_ms: number;
}

export interface ValidityCondition {
  id?: string;
  role?: 'item_owner' | 'reference' | null;
  origin?: 'explicit' | 'inferred';
  kind: 'source_state' | 'deadline' | 'model_check';
  source?: string;
  target?: string;
  resolved_when?: string[];
  expected_head_sha?: string | null;
  label?: string | null;
  expires_at?: string;
  reason?: string | null;
  prompt_hint?: string | null;
}

export interface InboxExpiryView {
  outcome: InboxExpiryOutcome;
  auto_cleared: boolean;
  clear_reason?: string | null;
  cleared_at?: string | null;
  cleared_at_ms?: number | null;
  undone_at?: string | null;
  conditions?: ValidityCondition[];
  conditions_source?: 'explicit' | 'inferred';
  dropped_references: DroppedReferenceRecord[];
  partial_resolution_note?: string | null;
  changed_sources: ChangedSourceRecord[];
  options_refreshed?: boolean;
  stale_on_answer_reason?: string | null;
  last_evaluated_at?: string | null;
}

export interface DecisionDeliveryRecord {
  status: DecisionDeliveryStatus;
  mode: DecisionDeliveryMode;
  target_ref?: string | null;
  selected_option_id?: string | null;
  selected_option_label?: string | null;
  answer_text?: string | null;
  error?: string | null;
  attempted_at?: string | null;
  delivered_at?: string | null;
}

export interface DecisionCardPayload {
  question: string;
  warning?: string | null;
  context_title?: string | null;
  summary?: string | null;
  references: DecisionReference[];
  options: DecisionChoice[];
  option_source?: DecisionOptionSource | null;
  recommendation_source?: RecommendationSource | null;
  recommendation_reason?: string | null;
  details?: string | null;
  delivery_mode: DecisionDeliveryMode;
  delivery_effect: string;
  delivery_target?: string | null;
  content_hash: string;
  deriving_options?: boolean;
  already_answered_note?: string | null;
  last_delivery?: DecisionDeliveryRecord | null;
  followup?: DecisionFollowupView | null;
}

export interface NotificationMetadata {
  source?: string;
  blocker?: string;
  suggested_next_action?: string;
  watch_status?: string;
  watch_state?: string;
  state_key?: string;
  target_title?: string | null;
  last_delivery?: DecisionDeliveryRecord | null;
}

export interface NotificationRecord {
  notification_id: string;
  urgency: string;
  channel: string;
  title: string;
  body: string;
  route: string | null;
  dedup_key: string;
  status: string;
  created_at_ms: number;
  triage_state?: NotificationTriageState;
  effective_triage_state?: NotificationTriageState;
  snoozed_until?: string | null;
  resolved_at?: string | null;
  target_key?: string | null;
  target_kind?: string | null;
  target_id?: string | null;
  watch_id?: string | null;
  watch_active?: boolean;
  snooze_expired?: boolean;
  thread_id?: string | null;
  occurrence_count?: number;
  last_seen_at?: string | null;
  metadata_json?: string;
  decision?: DecisionCardPayload | null;
  expiry?: InboxExpiryView | null;
}

export interface AnswerNotificationResponse {
  ok: boolean;
  delivery_status: DecisionDeliveryStatus;
  already_delivered?: boolean;
  delivery?: DecisionDeliveryRecord | null;
  notification: NotificationRecord;
  counts?: NotificationCounts;
  error?: string;
  stale?: boolean;
  stale_outcome?: string;
  stale_reason?: string;
  chat_handoff?: {
    thread_id: string;
    initial_message: string;
    reused?: boolean;
  } | null;
}

export interface NotificationsListResponse {
  notifications: NotificationRecord[];
  auto_cleared?: NotificationRecord[];
  counts: NotificationCounts;
  state?: NotificationFilterState;
}

export interface UndoAutoClearResponse {
  ok: boolean;
  notification: NotificationRecord;
  expiry?: InboxExpiryView | null;
  counts?: NotificationCounts;
}

export interface NotificationTriageResponse {
  ok: boolean;
  notification: NotificationRecord;
  counts?: NotificationCounts;
}

export interface OpenNotificationInChatResponse {
  thread_id: string;
  initial_message: string;
  notification: NotificationRecord;
  reused?: boolean;
  turn_id?: string | null;
}

export interface UnwatchNotificationResponse {
  ok: boolean;
  canceled: boolean;
  watch: WatchRecord;
  notification: NotificationRecord;
  counts?: NotificationCounts;
}
