export type HarnessKind = 'agy_stream_json' | 'agy_acp' | 'pi_json' | 'pi_rpc' | 'direct_http' | 'mock';
export type ModelTier = 't0_fast' | 't1_balanced' | 't2_deep' | 't3_verifier';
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

export interface TurnSummary {
  turn_id: string;
  thread_id: string;
  state: TurnState;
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
    | 'message'
    | 'tool_call'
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
  rule?: string;
  server?: string;
  tool?: string;
}
