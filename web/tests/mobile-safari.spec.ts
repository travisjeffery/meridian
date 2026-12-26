import { expect, test, type Page } from '@playwright/test';

const STRESS_MARKDOWN = `
# Cluster Diagnostic Summary

Long unbroken link check: https://desktop.shire-mizar.ts.net/api/v1/threads/01JH9999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999

\`\`\`rust
pub fn meridian_extremely_wide_diagnostic_line_check_that_must_scroll_inside_code_container_only(param_alpha: u64, param_beta: u64, param_gamma: u64, param_delta: u64) -> u64 { param_alpha + param_beta + param_gamma + param_delta }
\`\`\`

| Namespace | Pod | Status | Restarts | CPU | Memory | Node | Region | Version | Latency |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| prod-core | auth-proxy-7f9b8c | Running | 0 | 42m | 128Mi | ip-10-0-1-101 | us-east-1 | v2.14.0 | 4.2ms |
| prod-core | api-gateway-9c1d4a | Running | 1 | 95m | 256Mi | ip-10-0-1-102 | us-east-1 | v2.14.0 | 6.8ms |
`;

const STANDARD_HASH_V1 = 'a1b2c3d4e5f60718293a4b5c6d7e8f9011223344556677889900aabbccddeeff';
const STANDARD_HASH_V2 = 'ffeeddccbbaa0099887766554433221109f8e7d6c5b4a39281706f5e4d3c2b1a';
const HIGH_RISK_HASH = '99887766554433221100ffeeddccbbaa112233445566778899aabbccddeeff00';

interface MockState {
  approvals: Array<Record<string, unknown>>;
  nodes: Array<Record<string, unknown>>;
  lastApproveBody: Record<string, unknown> | null;
  lastSteerBody: Record<string, unknown> | null;
  lastCancelNodeId: string | null;
  memoryClaims: Array<Record<string, unknown>>;
  memoryProposals: Array<Record<string, unknown>>;
  mountedTools: string[];
  mountedSkills: string[];
  proactiveRuns: Array<Record<string, unknown>>;
}

async function installVisualViewportShim(page: Page) {
  await page.addInitScript(() => {
    const listeners = new Map<string, Set<EventListener>>();
    const state = {
      width: window.innerWidth,
      height: window.innerHeight,
      offsetTop: 0,
      offsetLeft: 0,
      pageTop: 0,
      pageLeft: 0,
      scale: 1,
    };
    const fakeVv = {
      get width() {
        return state.width;
      },
      get height() {
        return state.height;
      },
      get offsetTop() {
        return state.offsetTop;
      },
      get offsetLeft() {
        return state.offsetLeft;
      },
      get pageTop() {
        return state.pageTop;
      },
      get pageLeft() {
        return state.pageLeft;
      },
      get scale() {
        return state.scale;
      },
      addEventListener(type: string, cb: EventListener) {
        if (!listeners.has(type)) listeners.set(type, new Set());
        listeners.get(type)!.add(cb);
      },
      removeEventListener(type: string, cb: EventListener) {
        listeners.get(type)?.delete(cb);
      },
    };
    Object.defineProperty(window, 'visualViewport', {
      configurable: true,
      get: () => fakeVv,
    });
    (window as unknown as Record<string, unknown>).__simulateIosKeyboard = (kbHeight: number) => {
      state.width = window.innerWidth;
      state.height = Math.max(200, window.innerHeight - kbHeight);
      for (const cb of listeners.get('resize') ?? []) {
        cb(new Event('resize'));
      }
    };
    (window as unknown as Record<string, unknown>).__syncFakeViewport = () => {
      state.width = window.innerWidth;
      state.height = window.innerHeight;
      for (const cb of listeners.get('resize') ?? []) {
        cb(new Event('resize'));
      }
    };
  });
}

async function mockMeridianApi(page: Page): Promise<MockState> {
  const futureExpiry = Date.now() + 25 * 60_000;
  const mockState: MockState = {
    lastApproveBody: null,
    lastSteerBody: null,
    lastCancelNodeId: null,
    mountedTools: ['kubernetes.pods_list'],
    mountedSkills: [],
    memoryClaims: [
      {
        claim_id: '01JH0000000000000000000501',
        entity_id: '01JH0000000000000000000601',
        entity_name: 'prod-core',
        entity_kind: 'service',
        predicate: 'primary_region',
        content_text: 'prod-core primary region is ca-central-1 following migration',
        source_kind: 'user_asserted',
        source_event_id: '01JH0000000000000000000090',
        supersedes_claim_id: '01JH0000000000000000000500',
        confidence_bps: 9800,
        salience: 0.96,
        decay_lambda: 0.01,
        pinned: true,
        access_count: 4,
        last_accessed_ms: 1_766_700_050_000,
        valid_from_ms: 1_766_700_000_000,
        valid_to_ms: null,
        tx_from_ms: 1_766_700_000_000,
        tx_to_ms: null,
      },
      {
        claim_id: '01JH0000000000000000000502',
        entity_id: '01JH0000000000000000000602',
        entity_name: 'meridian',
        entity_kind: 'project',
        predicate: 'memory_engine',
        content_text: 'Bi-temporal SQLite + FTS5 + local vector hybrid retrieval',
        source_kind: 'tool_observed',
        source_event_id: '01JH0000000000000000000091',
        supersedes_claim_id: null,
        confidence_bps: 9400,
        salience: 0.88,
        decay_lambda: 0.02,
        pinned: false,
        access_count: 2,
        last_accessed_ms: 1_766_700_050_000,
        valid_from_ms: 1_766_700_000_000,
        valid_to_ms: null,
        tx_from_ms: 1_766_700_000_000,
        tx_to_ms: null,
      },
    ],
    memoryProposals: [
      {
        proposal_id: '01JH0000000000000000000701',
        thread_id: '01JH0000000000000000000001',
        turn_id: '01JH0000000000000000000002',
        source_event_id: null,
        source_kind: 'untrusted_turn',
        entity_name: 'api-gateway',
        entity_kind: 'service',
        predicate: 'slo_target',
        content_text: 'api-gateway p99 latency SLO is 120ms',
        confidence_bps: 7800,
        valid_from_ms: 1_766_700_010_000,
        valid_to_ms: null,
        supersedes_claim_id: null,
        status: 'pending',
        review_note: null,
        approved_claim_id: null,
        created_at_ms: 1_766_700_010_000,
        reviewed_at_ms: null,
      },
      {
        proposal_id: '01JH0000000000000000000702',
        thread_id: '01JH0000000000000000000001',
        turn_id: '01JH0000000000000000000002',
        source_event_id: null,
        source_kind: 'untrusted_turn',
        entity_name: 'unverified-host',
        entity_kind: 'concept',
        predicate: 'note',
        content_text: 'Untrusted automated inference to reject',
        confidence_bps: 6100,
        valid_from_ms: 1_766_700_020_000,
        valid_to_ms: null,
        supersedes_claim_id: null,
        status: 'pending',
        review_note: null,
        approved_claim_id: null,
        created_at_ms: 1_766_700_020_000,
        reviewed_at_ms: null,
      },
    ],
    proactiveRuns: [],
    approvals: [
      {
        intent_id: '01JH0000000000000000000101',
        idempotency_key_hex: '1234567890abcdef1234567890abcdef1234567890abcdef1234567890abcdef',
        thread_id: '01JH0000000000000000000001',
        turn_id: '01JH0000000000000000000002',
        call_id: '01JH0000000000000000000006',
        origin_event_id: '01JH0000000000000000000090',
        server: 'slack',
        tool_name: 'conversations_add_message',
        revision: 1,
        payload_blake3: STANDARD_HASH_V1,
        payload_json: JSON.stringify({
          channel: '#ops-updates',
          text: 'Cluster diagnostic check passed with zero pod restarts across prod-core-very-long-unbroken-identifier-segment-0123456789abcdef0123456789abcdef.',
        }),
        payload_cas_hash: STANDARD_HASH_V1,
        preview_json: '{}',
        preview_card_cas_hash: STANDARD_HASH_V1,
        high_risk: false,
        approval_state: 'pending_review',
        outbox_state: 'staged',
        stepup_verified: false,
        lease_owner: null,
        lease_expires_at_ms: null,
        retry_after_ms: null,
        attempts: 0,
        remote_ref: null,
        last_error: null,
        expires_at_ms: futureExpiry,
        created_at_ms: 1_700_000_000_500,
        updated_at_ms: 1_700_000_000_500,
      },
      {
        intent_id: '01JH0000000000000000000102',
        idempotency_key_hex: 'abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789',
        thread_id: '01JH0000000000000000000001',
        turn_id: '01JH0000000000000000000002',
        call_id: '01JH0000000000000000000007',
        origin_event_id: '01JH0000000000000000000091',
        server: 'deployer',
        tool_name: 'provision',
        revision: 1,
        payload_blake3: HIGH_RISK_HASH,
        payload_json: JSON.stringify({
          environment: 'staging',
          service: 'api-gateway',
          dry_run: true,
        }),
        payload_cas_hash: HIGH_RISK_HASH,
        preview_json: '{}',
        preview_card_cas_hash: HIGH_RISK_HASH,
        high_risk: true,
        approval_state: 'pending_review',
        outbox_state: 'staged',
        stepup_verified: false,
        lease_owner: null,
        lease_expires_at_ms: null,
        retry_after_ms: null,
        attempts: 0,
        remote_ref: null,
        last_error: null,
        expires_at_ms: futureExpiry,
        created_at_ms: 1_700_000_000_600,
        updated_at_ms: 1_700_000_000_600,
      },
    ],
    nodes: [
      {
        node_id: '01JH0000000000000000000201',
        turn_id: '01JH0000000000000000000002',
        parent_node_id: null,
        depth: 1,
        priority: 100,
        group_id: 'inspect',
        node_kind: {
          kind: 'subagent',
          harness: 'agy_stream_json',
          objective:
            'Inspect prod-core pod restarts and gather memory utilization metrics across regions',
        },
        state: 'running',
        outcome_state: null,
        speculative: false,
        promoted: false,
        require_verification: true,
        revision_count: 1,
        budget_lease: {
          max_input_tokens: 100000,
          max_output_tokens: 16000,
          max_cost_microdollars: 1_500_000,
          max_wall_clock_ms: 180000,
          max_tool_calls: 15,
          max_recursion_depth: 2,
          max_concurrent_workers: 2,
        },
        budget_spent: {
          input_tokens: 12000,
          output_tokens: 2400,
          cached_input_tokens: 0,
          cost_microdollars: 180_000,
          elapsed_wall_clock_ms: 4200,
          tool_calls: 3,
          reserved_input_tokens: 0,
          reserved_output_tokens: 0,
          reserved_cost_microdollars: 0,
          reserved_tool_calls: 0,
        },
        worker_epoch: '01JH0000000000000000000301',
        worker_pgid: 42105,
        output_cas_hash: null,
        output_preview: 'Checked 12 pods across us-east-1; 0 crashloops detected.',
        error_text: null,
        steering_directives: ['Prioritize auth-proxy latency'],
        updated_at_ms: 1_700_000_001_000,
      },
      {
        node_id: '01JH0000000000000000000202',
        turn_id: '01JH0000000000000000000002',
        parent_node_id: '01JH0000000000000000000201',
        depth: 2,
        priority: 80,
        group_id: 'inspect',
        node_kind: {
          kind: 'subagent',
          harness: 'pi_rpc',
          objective: 'Speculative read-only log correlation on api-gateway timeouts',
        },
        state: 'pending',
        outcome_state: null,
        speculative: true,
        promoted: false,
        require_verification: false,
        revision_count: 0,
        budget_lease: {
          max_input_tokens: 50000,
          max_output_tokens: 8000,
          max_cost_microdollars: 500_000,
          max_wall_clock_ms: 90000,
          max_tool_calls: 8,
          max_recursion_depth: 1,
          max_concurrent_workers: 1,
        },
        budget_spent: {
          input_tokens: 0,
          output_tokens: 0,
          cached_input_tokens: 0,
          cost_microdollars: 0,
          elapsed_wall_clock_ms: 0,
          tool_calls: 0,
          reserved_input_tokens: 0,
          reserved_output_tokens: 0,
          reserved_cost_microdollars: 0,
          reserved_tool_calls: 0,
        },
        worker_epoch: null,
        worker_pgid: null,
        output_cas_hash: null,
        output_preview: null,
        error_text: null,
        steering_directives: [],
        updated_at_ms: 1_700_000_001_100,
      },
    ],
  };

  await page.route('**/api/v1/health', async (route) => {
    await route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: JSON.stringify({
        status: 'ok',
        version: '0.2.0',
        primary_harness: 'agy_stream_json',
        available_harnesses: ['agy_stream_json', 'pi_json', 'pi_rpc', 'mock'],
        mcp_read_only: false,
        mcp_server_count: 14,
        pending_approvals: mockState.approvals.filter((a) => a.approval_state === 'pending_review')
          .length,
        webauthn_enrolled: false,
        vapid_public_key: 'BTestVapidPublicKeyForPlaywrightTestingOnly',
        csrf_token: 'test-csrf',
      }),
    });
  });

  await page.route('**/api/v1/threads', async (route) => {
    await route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: JSON.stringify({
        threads: [
          {
            thread_id: '01JH0000000000000000000001',
            title: 'Production Cluster Health & Extremely Long Thread Title For Truncation Test',
            default_tier: 't1_balanced',
            harness_kind: 'agy_stream_json',
            active_turn_id: null,
            last_stream_seq: 4,
            created_at_ms: 1_700_000_000_000,
            updated_at_ms: 1_700_000_001_000,
            archived: false,
          },
        ],
      }),
    });
  });

  await page.route('**/api/v1/threads/01JH0000000000000000000001', async (route) => {
    await route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: JSON.stringify({
        thread: {
          thread_id: '01JH0000000000000000000001',
          title: 'Production Cluster Health & Extremely Long Thread Title For Truncation Test',
          default_tier: 't1_balanced',
          harness_kind: 'agy_stream_json',
          active_turn_id: null,
          last_stream_seq: 4,
          created_at_ms: 1_700_000_000_000,
          updated_at_ms: 1_700_000_001_000,
          archived: false,
        },
        turns: [
          {
            turn_id: '01JH0000000000000000000002',
            thread_id: '01JH0000000000000000000001',
            state: 'waiting_workers',
            reason: null,
            started_at_ms: 1_700_000_000_100,
            updated_at_ms: 1_700_000_001_000,
          },
        ],
        messages: [
          {
            message_id: '01JH0000000000000000000003',
            thread_id: '01JH0000000000000000000001',
            turn_id: '01JH0000000000000000000002',
            role: 'user',
            content_text: 'Check pods and summarize wide diagnostics.',
            harness_kind: null,
            model: null,
            stream_seq: 1,
            created_at_ms: 1_700_000_000_100,
          },
          {
            message_id: '01JH0000000000000000000004',
            thread_id: '01JH0000000000000000000001',
            turn_id: '01JH0000000000000000000002',
            role: 'assistant',
            content_text: STRESS_MARKDOWN,
            harness_kind: 'agy_stream_json',
            model: 'agy-default',
            stream_seq: 4,
            created_at_ms: 1_700_000_001_000,
          },
        ],
        tool_calls: [
          {
            call_id: '01JH0000000000000000000005',
            thread_id: '01JH0000000000000000000001',
            turn_id: '01JH0000000000000000000002',
            server: 'kubernetes',
            tool_name: 'pods_list',
            capability_class: 'r2_read_external',
            state: 'succeeded',
            args_json: '{"namespace":"prod-core"}',
            output_preview: 'auth-proxy-7f9b8c Running',
            error_text: null,
            started_at_ms: 1_700_000_000_200,
            updated_at_ms: 1_700_000_000_400,
          },
          {
            call_id: '01JH0000000000000000000006',
            thread_id: '01JH0000000000000000000001',
            turn_id: '01JH0000000000000000000002',
            server: 'slack',
            tool_name: 'conversations_add_message',
            capability_class: 'w2_write_external',
            state: 'awaiting_approval',
            args_json: '{"channel":"#ops-updates"}',
            output_preview: null,
            error_text: null,
            started_at_ms: 1_700_000_000_500,
            updated_at_ms: 1_700_000_000_500,
          },
        ],
      }),
    });
  });

  await page.route('**/api/v1/approvals', async (route) => {
    await route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: JSON.stringify({
        approvals: mockState.approvals,
        pending_count: mockState.approvals.filter((a) => a.approval_state === 'pending_review')
          .length,
        leases: [],
      }),
    });
  });

  await page.route('**/api/v1/approvals/*/edit', async (route) => {
    const url = new URL(route.request().url());
    const id = url.pathname.split('/')[4];
    const body = (route.request().postDataJSON() ?? {}) as { args_json?: string };
    const target = mockState.approvals.find((a) => a.intent_id === id);
    if (!target) {
      await route.fulfill({ status: 404, body: '{"error":"not_found"}' });
      return;
    }
    target.revision = Number(target.revision) + 1;
    target.payload_json = body.args_json ?? target.payload_json;
    target.payload_blake3 = STANDARD_HASH_V2;
    await route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: JSON.stringify({ approval: target }),
    });
  });

  await page.route('**/api/v1/approvals/*/approve', async (route) => {
    const url = new URL(route.request().url());
    const id = url.pathname.split('/')[4];
    const body = (route.request().postDataJSON() ?? {}) as Record<string, unknown>;
    mockState.lastApproveBody = body;
    const target = mockState.approvals.find((a) => a.intent_id === id);
    if (!target) {
      await route.fulfill({ status: 404, body: '{"error":"not_found"}' });
      return;
    }
    if (target.high_risk && !body.stepup_assertion && !body.stepup_token) {
      await route.fulfill({
        status: 428,
        contentType: 'application/json',
        body: JSON.stringify({
          status: 428,
          intent_id: target.intent_id,
          payload_blake3: target.payload_blake3,
          revision: target.revision,
          has_registered_passkeys: true,
          message: 'High-risk action requires WebAuthn passkey confirmation bound to payload digest.',
        }),
      });
      return;
    }
    target.approval_state = 'approved';
    target.outbox_state = 'confirmed';
    target.remote_ref = 'slack-ts-1700000001';
    await route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: JSON.stringify({ approval: target }),
    });
  });

  await page.route('**/api/v1/approvals/*/reject', async (route) => {
    const url = new URL(route.request().url());
    const id = url.pathname.split('/')[4];
    const target = mockState.approvals.find((a) => a.intent_id === id);
    if (!target) {
      await route.fulfill({ status: 404, body: '{"error":"not_found"}' });
      return;
    }
    target.approval_state = 'rejected';
    target.outbox_state = 'cancelled';
    await route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: JSON.stringify({ approval: target }),
    });
  });

  await page.route('**/api/v1/work', async (route) => {
    await route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: JSON.stringify({
        nodes: mockState.nodes,
        edges: [
          {
            turn_id: '01JH0000000000000000000002',
            from_node_id: '01JH0000000000000000000201',
            to_node_id: '01JH0000000000000000000202',
            condition: { type: 'on_success' },
            satisfied: false,
          },
        ],
        critic_verdicts: [
          {
            event_id: '01JH0000000000000000000401',
            turn_id: '01JH0000000000000000000002',
            node_id: '01JH0000000000000000000201',
            generator_family: 'gemini',
            critic_family: 'claude',
            revision_round: 1,
            verdict: {
              verdict: 'revise',
              issues: [{ severity: 'medium', summary: 'Include p99 latency breakdown.' }],
            },
            occurred_at_ms: 1_700_000_001_200,
          },
        ],
        turns: [
          {
            turn_id: '01JH0000000000000000000002',
            thread_id: '01JH0000000000000000000001',
            state: 'waiting_workers',
            budget: {
              max_input_tokens: 400000,
              max_output_tokens: 32000,
              max_cost_microdollars: 5_000_000,
              max_wall_clock_ms: 600000,
              max_tool_calls: 50,
              max_recursion_depth: 3,
              max_concurrent_workers: 4,
            },
            usage: {
              input_tokens: 24000,
              output_tokens: 4100,
              cached_input_tokens: 0,
              cost_microdollars: 420_000,
              elapsed_wall_clock_ms: 8200,
              tool_calls: 4,
              reserved_input_tokens: 100000,
              reserved_output_tokens: 16000,
              reserved_cost_microdollars: 1_500_000,
              reserved_tool_calls: 15,
            },
            revision_count: 1,
            reason: null,
            started_at_ms: 1_700_000_000_100,
            updated_at_ms: 1_700_000_001_000,
          },
        ],
        limits: {
          global_llm_slots: 8,
          interactive_reserved_llm_slots: 2,
          available_shared_llm: 5,
          available_interactive_reserve: 2,
          global_subprocess_slots: 4,
          available_subprocesses: 3,
          per_mcp_server_slots: 4,
        },
      }),
    });
  });

  await page.route('**/api/v1/work/nodes/*/steer', async (route) => {
    const url = new URL(route.request().url());
    const nodeId = url.pathname.split('/')[5];
    const body = (route.request().postDataJSON() ?? {}) as Record<string, unknown>;
    mockState.lastSteerBody = { nodeId, ...body };
    const target = mockState.nodes.find((n) => n.node_id === nodeId);
    if (target && typeof body.directive === 'string') {
      const existing = Array.isArray(target.steering_directives) ? target.steering_directives : [];
      target.steering_directives = [...existing, body.directive];
    }
    await route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: JSON.stringify({ steered: true }),
    });
  });

  await page.route('**/api/v1/work/nodes/*/cancel', async (route) => {
    const url = new URL(route.request().url());
    const nodeId = url.pathname.split('/')[5];
    mockState.lastCancelNodeId = nodeId;
    const target = mockState.nodes.find((n) => n.node_id === nodeId);
    if (target) {
      target.state = 'cancelled';
      target.outcome_state = 'cancelled';
    }
    await route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: JSON.stringify({ cancelled: true }),
    });
  });

  await page.route('**/api/v1/threads/*/steer', async (route) => {
    mockState.lastSteerBody = (route.request().postDataJSON() ?? {}) as Record<string, unknown>;
    await route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: JSON.stringify({ ok: true }),
    });
  });

  // Sprint 3 Atlas, Memory, Compaction, Progressive Tools/Skills, Proactive & MCP Health routes
  const mockEntities = [
    {
      entity_id: '01JH0000000000000000000601',
      kind: 'service',
      canonical_name: 'prod-core',
      aliases: ['core-cluster'],
      merged_into_id: null,
      created_at_ms: 1_766_700_000_000,
    },
    {
      entity_id: '01JH0000000000000000000602',
      kind: 'project',
      canonical_name: 'meridian',
      aliases: ['meridiand'],
      merged_into_id: null,
      created_at_ms: 1_766_700_000_000,
    },
  ];
  const mockEdges = [
    {
      edge_id: '01JH0000000000000000000650',
      from_entity_id: '01JH0000000000000000000602',
      relation: 'monitors',
      to_entity_id: '01JH0000000000000000000601',
      weight: 0.9,
      source_event_id: '01JH0000000000000000000090',
      valid_from_ms: 1_766_700_000_000,
      valid_to_ms: null,
      tx_from_ms: 1_766_700_000_000,
      tx_to_ms: null,
    },
  ];
  const mockCadences: Array<Record<string, unknown>> = [
    {
      spec: {
        id: '01JH0000000000000000000801',
        name: 'Morning Briefing',
        schedule: { kind: 'cron', expr: '0 8 * * MON-FRI' },
        timezone: 'America/Toronto',
        jitter_max_secs: 60,
        quiet_hours_policy: 'defer',
        objective_template: 'Compile overnight alerts, Linear issues, and Slack mentions.',
        default_tier: 't1_balanced',
        urgency: 'p2_digest',
        enabled: true,
      },
      next_fire_at_ms: 1_766_800_000_000,
      last_run_at_ms: 1_766_700_000_000,
      last_status: 'succeeded',
    },
  ];
  const mockSentinels: Array<Record<string, unknown>> = [
    {
      spec: {
        id: '01JH0000000000000000000901',
        name: 'HTTP 5xx Spike',
        poll_interval_secs: 60,
        probe: {
          kind: 'mcp_read_query',
          server: 'victoriametrics',
          tool: 'query',
          args_json: '{"query":"sum(rate(http_5xx[5m]))"}',
        },
        predicate: { kind: 'json_path_gt', path: 'value', threshold: 0.05 },
        dedup_key_path: 'service',
        min_consecutive_matches: 2,
        cooldown_secs: 1800,
        urgency: 'p0_critical',
        enabled: true,
      },
      watermark_json: '{}',
      consecutive_hits: 0,
      cooldown_until_ms: 0,
      next_poll_at_ms: 1_766_700_060_000,
      stage1_polls: 142,
      stage2_triggers: 1,
      last_poll_at_ms: 1_766_700_000_000,
      last_summary: 'Stage-1 healthy ($0.00)',
      snoozed_until_ms: null,
    },
  ];
  const mockWheel = {
    tick_ms: 100,
    current_time_ms: 1_766_700_000_000,
    active_timers: 4,
    l0_count: 1,
    l1_count: 1,
    l2_count: 1,
    l3_count: 1,
    overflow_count: 0,
    next_fire_at_ms: 1_766_700_060_000,
  };
  const mockWakeBudget = {
    wakes_last_hour: 1,
    max_wakes_per_hour: 12,
    stage2_last_hour: 1,
    max_stage2_per_hour: 6,
    daily_cost_microdollars: 120_000,
    max_daily_cost_microdollars: 2_000_000,
  };

  await page.route('**/api/v1/threads/*/context', async (route) => {
    await route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: JSON.stringify({
        thread_id: '01JH0000000000000000000001',
        mounted_tools: mockState.mountedTools,
        mounted_skills: mockState.mountedSkills,
        compaction_nodes: [],
        telemetry: {
          prefix_hash_t0: STANDARD_HASH_V1,
          prefix_hash_t1: STANDARD_HASH_V1,
          prefix_hash_t2: STANDARD_HASH_V1,
          tier0_tokens: 412,
          tier1_tokens: 185,
          tier2_tokens: 1240,
          tier3_tokens: 148,
          total_input_tokens: 1985,
          cached_input_tokens: 1837,
          cache_hit_ratio_bps: 9254,
          t0_cache_hit: true,
          t1_cache_hit: true,
          t2_cache_hit: true,
        },
        tier0_max_tokens: 2500,
      }),
    });
  });

  await page.route('**/api/v1/threads/*/compact', async (route) => {
    await route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: JSON.stringify({ compacted: true, compaction_nodes: [] }),
    });
  });

  await page.route('**/api/v1/threads/*/mount-tools', async (route) => {
    const body = (route.request().postDataJSON() ?? {}) as { tool_ids?: string[] };
    for (const id of body.tool_ids ?? []) {
      if (!mockState.mountedTools.includes(id)) mockState.mountedTools.push(id);
    }
    await route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: JSON.stringify({ mounted_tools: mockState.mountedTools, monotonic: true }),
    });
  });

  await page.route('**/api/v1/threads/*/load-skill', async (route) => {
    const body = (route.request().postDataJSON() ?? {}) as { skill_id?: string };
    if (body.skill_id && !mockState.mountedSkills.includes(body.skill_id)) {
      mockState.mountedSkills.push(body.skill_id);
    }
    await route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: JSON.stringify({ mounted_skills: mockState.mountedSkills }),
    });
  });

  await page.route('**/api/v1/memory/graph**', async (route) => {
    await route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: JSON.stringify({
        snapshot: {
          entities: mockEntities,
          claims: mockState.memoryClaims,
          edges: mockEdges,
          episodes: [],
          embedder_backend: 'deterministic-local-768d',
          indexed_vectors: mockState.memoryClaims.length,
        },
        as_of_valid_ms: 1_766_700_050_000,
        as_of_tx_ms: 1_766_700_050_000,
      }),
    });
  });

  await page.route('**/api/v1/memory/search**', async (route) => {
    await route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: JSON.stringify({
        hits: mockState.memoryClaims.map((claim) => ({
          claim,
          rrf_score: 0.048,
          vec_score: 0.89,
          bm25_score: 4.2,
          graph_score: 0.5,
          salience_score: 0.96,
          final_score: 0.91,
        })),
        as_of_valid_ms: 1_766_700_050_000,
        as_of_tx_ms: 1_766_700_050_000,
        latency_ms: 4.12,
        embedder_backend: 'deterministic-local-768d',
        indexed_vectors: mockState.memoryClaims.length,
      }),
    });
  });

  await page.route('**/api/v1/memory/claims/*/pin', async (route) => {
    const url = new URL(route.request().url());
    const id = url.pathname.split('/')[5];
    const body = (route.request().postDataJSON() ?? {}) as { pinned?: boolean };
    const target = mockState.memoryClaims.find((c) => c.claim_id === id);
    if (target) target.pinned = Boolean(body.pinned);
    await route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: JSON.stringify({ claim: target ?? mockState.memoryClaims[0] }),
    });
  });

  await page.route('**/api/v1/memory/claims/*/correct', async (route) => {
    const url = new URL(route.request().url());
    const id = url.pathname.split('/')[5];
    const body = (route.request().postDataJSON() ?? {}) as { new_content_text?: string };
    const old = mockState.memoryClaims.find((c) => c.claim_id === id);
    if (old) {
      old.tx_to_ms = 1_766_700_090_000;
      const replacement = {
        ...old,
        claim_id: '01JH0000000000000000000599',
        content_text: body.new_content_text ?? 'Corrected claim',
        supersedes_claim_id: old.claim_id,
        tx_from_ms: 1_766_700_090_000,
        tx_to_ms: null,
      };
      mockState.memoryClaims = [replacement, ...mockState.memoryClaims];
      await route.fulfill({
        status: 200,
        contentType: 'application/json',
        body: JSON.stringify({ claim: replacement }),
      });
      return;
    }
    await route.fulfill({ status: 404, body: '{"error":"not_found"}' });
  });

  await page.route('**/api/v1/memory/consolidate', async (route) => {
    await route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: JSON.stringify({
        report: {
          duplicates_reinforced: 1,
          claims_superseded: 0,
          conflicts_staged_for_review: 0,
          claims_decayed: 2,
          ran_at_ms: 1_766_700_080_000,
        },
      }),
    });
  });

  await page.route('**/api/v1/memory/proposals', async (route) => {
    await route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: JSON.stringify({
        proposals: mockState.memoryProposals,
        pending_count: mockState.memoryProposals.filter((p) => p.status === 'pending').length,
      }),
    });
  });

  await page.route('**/api/v1/memory/proposals/*/approve', async (route) => {
    const url = new URL(route.request().url());
    const id = url.pathname.split('/')[5];
    const prop = mockState.memoryProposals.find((p) => p.proposal_id === id);
    if (prop) {
      prop.status = 'approved';
      const newClaim = {
        claim_id: '01JH0000000000000000000555',
        entity_id: '01JH0000000000000000000601',
        entity_name: prop.entity_name,
        entity_kind: prop.entity_kind,
        predicate: prop.predicate,
        content_text: prop.content_text,
        source_kind: prop.source_kind,
        source_event_id: '01JH0000000000000000000099',
        supersedes_claim_id: null,
        confidence_bps: prop.confidence_bps,
        salience: 0.9,
        decay_lambda: 0.01,
        pinned: false,
        access_count: 1,
        last_accessed_ms: 1_766_700_090_000,
        valid_from_ms: prop.valid_from_ms,
        valid_to_ms: null,
        tx_from_ms: 1_766_700_090_000,
        tx_to_ms: null,
      };
      mockState.memoryClaims = [newClaim, ...mockState.memoryClaims];
      await route.fulfill({
        status: 200,
        contentType: 'application/json',
        body: JSON.stringify({ proposal: prop, claim: newClaim }),
      });
      return;
    }
    await route.fulfill({ status: 404, body: '{"error":"not_found"}' });
  });

  await page.route('**/api/v1/memory/proposals/*/reject', async (route) => {
    const url = new URL(route.request().url());
    const id = url.pathname.split('/')[5];
    const prop = mockState.memoryProposals.find((p) => p.proposal_id === id);
    if (prop) prop.status = 'rejected';
    await route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: JSON.stringify({ proposal: prop ?? mockState.memoryProposals[0] }),
    });
  });

  await page.route('**/api/v1/catalog/tools**', async (route) => {
    await route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: JSON.stringify({
        tools: [
          {
            tool_id: 'kubernetes.pods_list',
            server: 'kubernetes',
            name: 'pods_list',
            description: 'List Kubernetes pods in a namespace',
            capability: 'r2_read_external',
            estimated_tokens: 95,
            mounted: mockState.mountedTools.includes('kubernetes.pods_list'),
          },
          {
            tool_id: 'grafana.query_prometheus',
            server: 'grafana',
            name: 'query_prometheus',
            description: 'Execute PromQL query against Grafana Prometheus datasource',
            capability: 'r2_read_external',
            estimated_tokens: 110,
            mounted: mockState.mountedTools.includes('grafana.query_prometheus'),
          },
        ],
        server_directory: [
          { name: 'kubernetes', scope: 'Cluster pods/events', classes: 'R2' },
          { name: 'grafana', scope: 'Dashboards & PromQL', classes: 'R2' },
          { name: 'slack', scope: 'Messaging (draft-first)', classes: 'R2/W2' },
        ],
        tier0_tokens: 412,
        tier0_max_tokens: 2500,
        admitter_excluded: true,
      }),
    });
  });

  await page.route('**/api/v1/catalog/skills**', async (route) => {
    await route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: JSON.stringify({
        skills: [
          {
            skill_id: 'k8s-incident-triage',
            title: 'Kubernetes Incident Triage',
            description: 'Read-only runbook for diagnosing CrashLoopBackOff and latency spikes.',
            tags: ['kubernetes', 'sre'],
            estimated_tokens: 340,
            loaded: mockState.mountedSkills.includes('k8s-incident-triage'),
          },
        ],
      }),
    });
  });

  await page.route('**/api/v1/proactive/cadences', async (route) => {
    await route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: JSON.stringify({
        cadences: mockCadences,
        wheel: mockWheel,
        wake_budget: mockWakeBudget,
      }),
    });
  });

  await page.route('**/api/v1/proactive/cadences/*/run', async (route) => {
    const body = (route.request().postDataJSON() ?? {}) as { dry_run?: boolean };
    const run = {
      run_id: `01JH000000000000000000${Date.now() % 10000}`,
      source_kind: 'cadence',
      source_id: '01JH0000000000000000000801',
      source_name: 'Morning Briefing',
      dry_run: Boolean(body.dry_run),
      triggered_stage2: !body.dry_run,
      status: 'succeeded',
      summary: body.dry_run ? 'Dry-run preview OK ($0.00)' : 'Briefing compiled cleanly',
      cost_microdollars: 0,
      started_at_ms: 1_766_700_050_000,
      finished_at_ms: 1_766_700_050_100,
    };
    mockState.proactiveRuns = [run, ...mockState.proactiveRuns];
    await route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: JSON.stringify({ run }),
    });
  });

  await page.route('**/api/v1/proactive/sentinels', async (route) => {
    await route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: JSON.stringify({
        sentinels: mockSentinels,
        wheel: mockWheel,
        wake_budget: mockWakeBudget,
      }),
    });
  });

  await page.route('**/api/v1/proactive/sentinels/*/run', async (route) => {
    const body = (route.request().postDataJSON() ?? {}) as { dry_run?: boolean };
    const run = {
      run_id: `01JH000000000000000000${(Date.now() + 7) % 10000}`,
      source_kind: 'sentinel',
      source_id: '01JH0000000000000000000901',
      source_name: 'HTTP 5xx Spike',
      dry_run: Boolean(body.dry_run),
      triggered_stage2: false,
      status: 'succeeded',
      summary: body.dry_run ? 'Stage-1 dry-run: SleepNoChange ($0)' : 'Stage-1 poll healthy ($0)',
      cost_microdollars: 0,
      started_at_ms: 1_766_700_060_000,
      finished_at_ms: 1_766_700_060_050,
    };
    mockState.proactiveRuns = [run, ...mockState.proactiveRuns];
    await route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: JSON.stringify({ run, decision: { decision: 'sleep_no_change' } }),
    });
  });

  await page.route('**/api/v1/proactive/runs', async (route) => {
    await route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: JSON.stringify({
        runs: mockState.proactiveRuns,
        wheel: mockWheel,
        wake_budget: mockWakeBudget,
      }),
    });
  });

  await page.route('**/api/v1/mcp/servers', async (route) => {
    await route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: JSON.stringify({
        servers: [
          { name: 'kubernetes', allowed: true, read_only_enforced: false },
          { name: 'grafana', allowed: true, read_only_enforced: false },
          { name: 'memory', allowed: true, read_only_enforced: false },
        ],
      }),
    });
  });

  await page.route('**/api/v1/mcp/health', async (route) => {
    await route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: JSON.stringify({
        base_url: 'http://127.0.0.1:4150',
        read_only_mode: false,
        admitter_excluded_layers: 3,
        token_health: {
          token_path: '/home/tj/.config/mcp-mux/token',
          file_exists: true,
          token_loaded: true,
          permissions_ok_0600: true,
          mode_octal: '0600',
          modified_at_ms: 1_766_650_000_000,
          age_hours: 13.8,
          expiry_status: 'healthy',
        },
        servers: [
          {
            name: 'kubernetes',
            allowed: true,
            reachable: true,
            available_permits: 4,
            max_permits: 4,
            cached_tool_count: 10,
            error: null,
          },
          {
            name: 'grafana',
            allowed: true,
            reachable: true,
            available_permits: 4,
            max_permits: 4,
            cached_tool_count: 14,
            error: null,
          },
          {
            name: 'memory',
            allowed: true,
            reachable: true,
            available_permits: 4,
            max_permits: 4,
            cached_tool_count: 8,
            error: null,
          },
        ],
      }),
    });
  });

  await page.route('**/api/v1/artifacts**', async (route) => {
    await route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: JSON.stringify({ artifacts: [] }),
    });
  });

  await page.route('**/api/v1/reflector/proposals**', async (route) => {
    await route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: JSON.stringify({ proposals: [], pending_count: 0 }),
    });
  });

  await page.route('**/api/v1/notifications/presence', async (route) => {
    await route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: JSON.stringify({ ok: true }),
    });
  });

  await page.route('**/api/v1/notifications', async (route) => {
    await route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: JSON.stringify({ notifications: [] }),
    });
  });

  await page.route('**/api/v1/watches**', async (route) => {
    await route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: JSON.stringify({ watches: [], active_count: 0, enabled: true }),
    });
  });

  await page.route('**/api/v1/stream**', async (route) => {
    await route.fulfill({
      status: 200,
      contentType: 'text/event-stream',
      body: 'data: {"kind":"ping"}\n\n',
    });
  });

  return mockState;
}

async function assertZeroHorizontalOverflow(page: Page) {
  const overflow = await page.evaluate(() => ({
    scrollWidth: document.documentElement.scrollWidth,
    innerWidth: window.innerWidth,
    bodyScrollWidth: document.body.scrollWidth,
  }));
  expect(overflow.scrollWidth).toBeLessThanOrEqual(overflow.innerWidth);
  expect(overflow.bodyScrollWidth).toBeLessThanOrEqual(overflow.innerWidth);
}

function assertRectsDoNotOverlap(
  a: { x: number; y: number; width: number; height: number },
  b: { x: number; y: number; width: number; height: number },
) {
  const separated =
    a.x + a.width <= b.x ||
    b.x + b.width <= a.x ||
    a.y + a.height <= b.y ||
    b.y + b.height <= a.y;
  expect(separated).toBe(true);
}

for (const vp of [
  { name: 'iPhone SE (375x667)', width: 375, height: 667, kbShrink: 260 },
  { name: 'iPhone 14/15 (390x844)', width: 390, height: 844, kbShrink: 310 },
]) {
  test(`mobile viewport layout, overflow, and iOS keyboard shrink across Chat, Inbox, Work & Atlas: ${vp.name}`, async ({
    page,
  }) => {
    await page.setViewportSize({ width: vp.width, height: vp.height });
    const state = await mockMeridianApi(page);
    await installVisualViewportShim(page);

    await page.goto('/');
    await expect(page.getByTestId('app-header')).toBeVisible();
    await expect(page.getByTestId('composer-input')).toBeVisible();
    await expect(page.getByTestId('bottom-tabs')).toBeVisible();
    await expect(page.getByTestId('kv-cache-pill')).toBeVisible();
    await expect(page.locator('.prose table')).toBeVisible();

    // 1. Chat: zero horizontal overflow + >=16px composer + >=44px tab touch targets + non-overlapping 4 bottom tabs
    await assertZeroHorizontalOverflow(page);
    const composerFontSize = await page
      .getByTestId('composer-input')
      .evaluate((el) => parseFloat(getComputedStyle(el).fontSize));
    expect(composerFontSize).toBeGreaterThanOrEqual(16);

    const tabBoxes = [];
    for (const id of ['tab-chat', 'tab-inbox', 'tab-work', 'tab-atlas'] as const) {
      const box = await page.getByTestId(id).boundingBox();
      expect(box).not.toBeNull();
      expect(box!.height).toBeGreaterThanOrEqual(44);
      expect(box!.width).toBeGreaterThanOrEqual(44);
      tabBoxes.push(box!);
    }
    for (let i = 0; i < tabBoxes.length - 1; i++) {
      assertRectsDoNotOverlap(tabBoxes[i], tabBoxes[i + 1]);
    }

    // 2. Chat header and composer unclipped in closed-keyboard state
    const headerRect = await page.getByTestId('app-header').boundingBox();
    const composerRect = await page.getByTestId('composer-bar').boundingBox();
    expect(headerRect).not.toBeNull();
    expect(composerRect).not.toBeNull();
    expect(headerRect!.y).toBeGreaterThanOrEqual(0);
    expect(composerRect!.y + composerRect!.height).toBeLessThanOrEqual(vp.height + 1);

    // 3. Tool-call trace accordion expands without overflow
    await page.getByTestId('tool-trace-accordion').first().locator('button').click();
    await expect(page.getByText('auth-proxy-7f9b8c Running')).toBeVisible();
    await assertZeroHorizontalOverflow(page);

    // 4. Chat keyboard-open shrink: bottom tabs MUST hide, header + composer stay unclipped
    const composer = page.getByTestId('composer-input');
    await composer.click();
    await composer.fill('Checking keyboard viewport shrink behavior');
    await page.evaluate((kb) => {
      (window as unknown as { __simulateIosKeyboard: (h: number) => void }).__simulateIosKeyboard(kb);
    }, vp.kbShrink);

    await expect(page.locator('html')).toHaveAttribute('data-kb-open', '1');
    await expect(page.getByTestId('bottom-tabs')).toBeHidden();

    const visibleHeight = vp.height - vp.kbShrink;
    const headerAfterKb = await page.getByTestId('app-header').boundingBox();
    const composerAfterKb = await page.getByTestId('composer-bar').boundingBox();
    expect(headerAfterKb).not.toBeNull();
    expect(composerAfterKb).not.toBeNull();
    expect(headerAfterKb!.y).toBeGreaterThanOrEqual(0);
    expect(headerAfterKb!.y + headerAfterKb!.height).toBeLessThanOrEqual(visibleHeight);
    expect(composerAfterKb!.y).toBeGreaterThanOrEqual(headerAfterKb!.y + headerAfterKb!.height);
    expect(composerAfterKb!.y + composerAfterKb!.height).toBeLessThanOrEqual(visibleHeight + 1);
    await assertZeroHorizontalOverflow(page);

    // Dismiss keyboard
    await page.evaluate(() => {
      (window as unknown as { __simulateIosKeyboard: (h: number) => void }).__simulateIosKeyboard(0);
    });
    await expect(page.locator('html')).toHaveAttribute('data-kb-open', '0');
    await expect(page.getByTestId('bottom-tabs')).toBeVisible();

    // 5. Switch to Inbox tab: check payload preview, BLAKE3/rev badge, Edit (16px + keyboard-open), Approve, and 428 WebAuthn modal
    await page.getByTestId('tab-inbox').click();
    await expect(page.getByTestId('inbox-view')).toBeVisible();
    await expect(page.getByTestId('approval-card')).toHaveCount(2);
    await expect(page.getByTestId('digest-revision-badge').first()).toContainText('rev 1');
    await assertZeroHorizontalOverflow(page);

    // Long tool pill (slack.conversations_add_message) must stay inside card and never overlap status badges
    const slackCard = page.getByTestId('approval-card').first();
    const toolPill = slackCard.getByTestId('approval-tool-pill');
    const statusBadge = slackCard.getByTestId('approval-status-badge');
    const outboxBadge = slackCard.getByTestId('approval-outbox-badge');
    await expect(toolPill).toContainText('slack.conversations_add_message');
    await expect(statusBadge).toContainText('pending_review');
    const cardBox = await slackCard.boundingBox();
    const toolPillBox = await toolPill.boundingBox();
    const statusBadgeBox = await statusBadge.boundingBox();
    const outboxBadgeBox = await outboxBadge.boundingBox();
    expect(cardBox).not.toBeNull();
    expect(toolPillBox).not.toBeNull();
    expect(statusBadgeBox).not.toBeNull();
    expect(outboxBadgeBox).not.toBeNull();
    expect(toolPillBox!.x).toBeGreaterThanOrEqual(cardBox!.x);
    expect(toolPillBox!.x + toolPillBox!.width).toBeLessThanOrEqual(
      cardBox!.x + cardBox!.width + 0.5,
    );
    assertRectsDoNotOverlap(toolPillBox!, statusBadgeBox!);
    assertRectsDoNotOverlap(toolPillBox!, outboxBadgeBox!);

    // Edit standard draft & verify >=16px textarea + keyboard-open hides bottom tabs + zero overflow
    await page.getByTestId('edit-draft-button').first().click();
    const editArea = page.getByTestId('approval-edit-textarea');
    await expect(editArea).toBeVisible();
    const editFontSize = await editArea.evaluate((el) => parseFloat(getComputedStyle(el).fontSize));
    expect(editFontSize).toBeGreaterThanOrEqual(16);

    await page.evaluate((kb) => {
      (window as unknown as { __simulateIosKeyboard: (h: number) => void }).__simulateIosKeyboard(kb);
    }, vp.kbShrink);
    await expect(page.locator('html')).toHaveAttribute('data-kb-open', '1');
    await expect(page.getByTestId('bottom-tabs')).toBeHidden();
    await assertZeroHorizontalOverflow(page);

    await editArea.fill(JSON.stringify({ channel: '#ops-updates', text: 'Edited draft text' }));
    await page.getByTestId('save-draft-edit-button').click();
    await expect(page.getByTestId('digest-revision-badge').first()).toContainText('rev 2');

    // Dismiss keyboard so bottom tabs reappear
    await page.evaluate(() => {
      (window as unknown as { __simulateIosKeyboard: (h: number) => void }).__simulateIosKeyboard(0);
    });
    await expect(page.getByTestId('bottom-tabs')).toBeVisible();

    // Approve edited standard draft (bound to updated rev 2 + STANDARD_HASH_V2)
    await page.getByTestId('approve-button').first().click();
    await expect(page.getByTestId('inbox-feedback')).toContainText('rev 2');
    expect(state.lastApproveBody).toMatchObject({
      expected_payload_blake3: STANDARD_HASH_V2,
      revision: 2,
    });

    // Remaining pending card is high-risk deployer.provision -> clicking Approve triggers HTTP 428 WebAuthn step-up modal
    await page.getByTestId('approve-button').first().click();
    await expect(page.getByTestId('webauthn-stepup-modal')).toBeVisible();
    await expect(page.getByTestId('webauthn-stepup-modal')).toContainText(HIGH_RISK_HASH);
    await assertZeroHorizontalOverflow(page);
    await page.getByTestId('stepup-cancel-button').click();
    await expect(page.getByTestId('webauthn-stepup-modal')).toBeHidden();

    // 6. Switch to Work tab: check DAG nodes, concurrency gauges, live steer (>=16px + keyboard-open), and subtree cancel
    await page.getByTestId('tab-work').click();
    await expect(page.getByTestId('work-view')).toBeVisible();
    await expect(page.getByTestId('concurrency-limits-bar')).toBeVisible();
    await expect(page.getByTestId('work-dag-node')).toHaveCount(2);
    await assertZeroHorizontalOverflow(page);

    // Turn-level steer input spans full inner bar width on mobile with buttons wrapped cleanly below
    const turnSteerBarBox = await page.getByTestId('work-turn-steer-bar').boundingBox();
    const turnSteerInputBox = await page.getByTestId('work-turn-steer-input').boundingBox();
    const turnSoftBtnBox = await page.getByTestId('work-turn-steer-button').boundingBox();
    const turnPreemptBtnBox = await page.getByTestId('work-turn-preempt-button').boundingBox();
    expect(turnSteerBarBox).not.toBeNull();
    expect(turnSteerInputBox).not.toBeNull();
    expect(turnSoftBtnBox).not.toBeNull();
    expect(turnPreemptBtnBox).not.toBeNull();
    expect(turnSteerInputBox!.width).toBeGreaterThanOrEqual(turnSteerBarBox!.width - 28);
    expect(turnSoftBtnBox!.y).toBeGreaterThanOrEqual(
      turnSteerInputBox!.y + turnSteerInputBox!.height,
    );
    expect(turnPreemptBtnBox!.y).toBeGreaterThanOrEqual(
      turnSteerInputBox!.y + turnSteerInputBox!.height,
    );

    const steerInput = page.getByTestId('worker-steer-input').first();
    const steerFontSize = await steerInput.evaluate((el) =>
      parseFloat(getComputedStyle(el).fontSize),
    );
    expect(steerFontSize).toBeGreaterThanOrEqual(16);

    // Keyboard open on Work tab hides bottom tabs and keeps zero overflow
    await steerInput.click();
    await steerInput.fill('Focus on p99 tail latency');
    await page.evaluate((kb) => {
      (window as unknown as { __simulateIosKeyboard: (h: number) => void }).__simulateIosKeyboard(kb);
    }, vp.kbShrink);
    await expect(page.locator('html')).toHaveAttribute('data-kb-open', '1');
    await expect(page.getByTestId('bottom-tabs')).toBeHidden();
    await assertZeroHorizontalOverflow(page);

    await page.getByTestId('worker-steer-button').first().click();
    await expect(page.getByTestId('work-feedback')).toContainText('Live steer delivered');
    expect(state.lastSteerBody).toMatchObject({ directive: 'Focus on p99 tail latency' });

    await page.getByTestId('worker-cancel-button').first().click();
    await expect(page.getByTestId('work-feedback')).toContainText('Cancelled worker subtree');
    expect(state.lastCancelNodeId).toBe('01JH0000000000000000000201');

    // Dismiss keyboard before switching to Atlas
    await page.evaluate(() => {
      (window as unknown as { __simulateIosKeyboard: (h: number) => void }).__simulateIosKeyboard(0);
    });
    await expect(page.getByTestId('bottom-tabs')).toBeVisible();

    // 7. Switch to Atlas tab: Memory search, As-Of, proposals approve/reject, correct/supersede, Proactive Dry-Run/Run Now, Tools & MCP Health
    await page.getByTestId('tab-atlas').click();
    await expect(page.getByTestId('atlas-view')).toBeVisible();
    await expect(page.getByTestId('atlas-memory-section')).toBeVisible();
    await expect(page.getByTestId('memory-entity-graph')).toBeVisible();
    await expect(page.getByTestId('memory-proposal-card')).toHaveCount(2);
    await assertZeroHorizontalOverflow(page);

    // 2-entity Atlas graph MUST separate both nodes and labels horizontally without overlap
    const graphNodes = page.getByTestId('entity-graph-node');
    const graphLabels = page.getByTestId('entity-graph-label');
    await expect(graphNodes).toHaveCount(2);
    await expect(graphLabels).toHaveCount(2);
    const nodeBox0 = await graphNodes.nth(0).boundingBox();
    const nodeBox1 = await graphNodes.nth(1).boundingBox();
    const labelBox0 = await graphLabels.nth(0).boundingBox();
    const labelBox1 = await graphLabels.nth(1).boundingBox();
    expect(nodeBox0).not.toBeNull();
    expect(nodeBox1).not.toBeNull();
    expect(labelBox0).not.toBeNull();
    expect(labelBox1).not.toBeNull();
    assertRectsDoNotOverlap(nodeBox0!, nodeBox1!);
    assertRectsDoNotOverlap(labelBox0!, labelBox1!);
    expect(Math.abs(nodeBox0!.x - nodeBox1!.x)).toBeGreaterThanOrEqual(60);

    // Memory search + As-Of inputs MUST be >=16px and keyboard-open MUST hide bottom tabs with zero overflow
    const memSearch = page.getByTestId('memory-search-input');
    const memAsOf = page.getByTestId('memory-asof-input');
    const memSearchFs = await memSearch.evaluate((el) => parseFloat(getComputedStyle(el).fontSize));
    const memAsOfFs = await memAsOf.evaluate((el) => parseFloat(getComputedStyle(el).fontSize));
    expect(memSearchFs).toBeGreaterThanOrEqual(16);
    expect(memAsOfFs).toBeGreaterThanOrEqual(16);

    await memSearch.click();
    await memSearch.fill('prod-core');
    await page.evaluate((kb) => {
      (window as unknown as { __simulateIosKeyboard: (h: number) => void }).__simulateIosKeyboard(kb);
    }, vp.kbShrink);
    await expect(page.locator('html')).toHaveAttribute('data-kb-open', '1');
    await expect(page.getByTestId('bottom-tabs')).toBeHidden();
    await assertZeroHorizontalOverflow(page);
    await page.evaluate(() => {
      (window as unknown as { __simulateIosKeyboard: (h: number) => void }).__simulateIosKeyboard(0);
    });
    await expect(page.getByTestId('bottom-tabs')).toBeVisible();

    // Approve first proposal and Reject second proposal
    await page.getByTestId('proposal-approve-btn').first().click();
    await expect(page.getByTestId('atlas-feedback')).toContainText('approved');
    await expect(page.getByTestId('memory-proposal-card')).toHaveCount(1);
    await page.getByTestId('proposal-reject-btn').first().click();
    await expect(page.getByTestId('atlas-feedback')).toContainText('rejected');
    await expect(page.getByTestId('memory-proposal-card')).toHaveCount(0);

    // Correct / Supersede claim (verify >=16px correction textarea & non-overlapping claim card badges)
    await page.getByTestId('claim-correct-btn').first().click();
    const corrInput = page.getByTestId('claim-correct-input');
    const corrFs = await corrInput.evaluate((el) => parseFloat(getComputedStyle(el).fontSize));
    expect(corrFs).toBeGreaterThanOrEqual(16);
    await corrInput.fill('prod-core primary region updated to ca-west-1');
    await page.getByTestId('claim-correct-save-btn').click();
    await expect(page.getByTestId('atlas-feedback')).toContainText('superseded');
    await assertZeroHorizontalOverflow(page);

    // Bounding-box non-overlap on Atlas sub-tabs & claim card badges on mobile
    const atlasSubBoxes = [];
    for (const id of [
      'atlas-subtab-memory',
      'atlas-subtab-proactive',
      'atlas-subtab-tools',
      'atlas-subtab-mcp',
    ] as const) {
      const b = await page.getByTestId(id).boundingBox();
      expect(b).not.toBeNull();
      expect(b!.height).toBeGreaterThanOrEqual(44);
      atlasSubBoxes.push(b!);
    }
    for (let i = 0; i < atlasSubBoxes.length; i++) {
      for (let j = i + 1; j < atlasSubBoxes.length; j++) {
        assertRectsDoNotOverlap(atlasSubBoxes[i], atlasSubBoxes[j]);
      }
    }
    const pinnedBadge = page.getByTestId('claim-pinned-badge').first();
    const supersededBadge = page.getByTestId('claim-superseded-badge').first();
    if ((await pinnedBadge.count()) > 0 && (await supersededBadge.count()) > 0) {
      const pb = await pinnedBadge.boundingBox();
      const sb = await supersededBadge.boundingBox();
      if (pb && sb) assertRectsDoNotOverlap(pb, sb);
    }

    // Proactive sub-tab: Cadences & Sentinels Dry-Run / Run Now
    await page.getByTestId('atlas-subtab-proactive').click();
    await expect(page.getByTestId('atlas-proactive-section')).toBeVisible();
    await expect(page.getByTestId('cadence-card')).toHaveCount(1);
    await expect(page.getByTestId('sentinel-card')).toHaveCount(1);
    await assertZeroHorizontalOverflow(page);
    await page.getByTestId('cadence-dry-run-btn').first().click();
    await expect(page.getByTestId('atlas-feedback')).toContainText('Dry-Run');
    await page.getByTestId('sentinel-run-now-btn').first().click();
    await expect(page.getByTestId('atlas-feedback')).toContainText('Run Now');

    // Tools & Skills sub-tab: Tier-0 budget, search >=16px, mount tool, load skill
    await page.getByTestId('atlas-subtab-tools').click();
    await expect(page.getByTestId('atlas-tools-section')).toBeVisible();
    const toolSearchFs = await page
      .getByTestId('catalog-tool-search')
      .evaluate((el) => parseFloat(getComputedStyle(el).fontSize));
    expect(toolSearchFs).toBeGreaterThanOrEqual(16);
    await page.getByTestId('catalog-mount-btn').nth(1).click();
    await expect(page.getByTestId('atlas-feedback')).toContainText('mounted');
    await page.getByTestId('catalog-load-skill-btn').first().click();
    await expect(page.getByTestId('atlas-feedback')).toContainText('Loaded skill');
    await assertZeroHorizontalOverflow(page);

    // MCP Health sub-tab: Token expiry + 0600 + 3-layer admitter exclusion
    await page.getByTestId('atlas-subtab-mcp').click();
    await expect(page.getByTestId('atlas-mcp-section')).toBeVisible();
    await expect(page.getByTestId('mcp-token-health-card')).toContainText('0600 OK');
    await expect(page.getByTestId('mcp-token-health-card')).toContainText('3-Layer Hard Exclude');
    const healthCardBox = await page.getByTestId('mcp-token-health-card').boundingBox();
    const expiryBadgeBox = await page.getByTestId('mcp-token-expiry-badge').boundingBox();
    expect(healthCardBox).not.toBeNull();
    expect(expiryBadgeBox).not.toBeNull();
    expect(expiryBadgeBox!.x + expiryBadgeBox!.width).toBeLessThanOrEqual(
      healthCardBox!.x + healthCardBox!.width + 0.5,
    );
    await assertZeroHorizontalOverflow(page);

    // Mobile MCP Mesh modal via mobile overflow menu: verify >=44x44 trigger, zero overflow, and Close button right padding
    const overflowBtn = page.getByTestId('header-overflow-btn');
    await expect(overflowBtn).toBeVisible();
    const overflowBox = await overflowBtn.boundingBox();
    expect(overflowBox).not.toBeNull();
    expect(overflowBox!.width).toBeGreaterThanOrEqual(44);
    expect(overflowBox!.height).toBeGreaterThanOrEqual(44);
    await overflowBtn.click();
    await expect(page.getByTestId('header-overflow-menu')).toBeVisible();
    await assertZeroHorizontalOverflow(page);
    await page.getByTestId('mobile-header-mcp-btn').click();
    const mcpPanel = page.getByTestId('mcp-drawer-panel');
    const mcpClose = page.getByTestId('mcp-drawer-close-btn');
    await expect(mcpPanel).toBeVisible();
    await expect(mcpClose).toBeVisible();
    const mcpPanelBox = await mcpPanel.boundingBox();
    const mcpCloseBox = await mcpClose.boundingBox();
    expect(mcpPanelBox).not.toBeNull();
    expect(mcpCloseBox).not.toBeNull();
    expect(mcpPanelBox!.x + mcpPanelBox!.width - (mcpCloseBox!.x + mcpCloseBox!.width)).toBeGreaterThanOrEqual(
      16,
    );
    await assertZeroHorizontalOverflow(page);
    await mcpClose.click();
    await expect(mcpPanel).toBeHidden();
  });
}

test('desktop viewport (1440x900) covers Chat, Inbox, Work, and Atlas tabs with persistent sidebar and zero overflow', async ({
  page,
}) => {
  await page.setViewportSize({ width: 1440, height: 900 });
  await mockMeridianApi(page);
  await page.goto('/');

  await expect(page.locator('aside[aria-label="Threads"]')).toBeVisible();
  await expect(page.getByTestId('bottom-tabs')).toBeHidden();
  await expect(page.getByTestId('app-header')).toBeVisible();
  await expect(page.getByTestId('composer-input')).toBeVisible();
  await expect(page.getByTestId('kv-cache-pill')).toBeVisible();
  await assertZeroHorizontalOverflow(page);

  // Switch to Inbox via desktop sidebar rail
  await page.getByTestId('sidebar-tab-inbox').click();
  await expect(page.getByTestId('inbox-view')).toBeVisible();
  await expect(page.getByTestId('approval-card')).toHaveCount(2);
  await expect(page.getByTestId('high-risk-badge')).toBeVisible();
  await assertZeroHorizontalOverflow(page);

  // Reject a draft on desktop
  await page.getByTestId('reject-button').first().click();
  await page.getByTestId('confirm-reject-button').click();
  await expect(page.getByTestId('inbox-feedback')).toContainText('Rejected draft');

  // Switch to Work via desktop sidebar rail
  await page.getByTestId('sidebar-tab-work').click();
  await expect(page.getByTestId('work-view')).toBeVisible();
  await expect(page.getByTestId('concurrency-limits-bar')).toContainText('8 free');
  await expect(page.getByTestId('work-dag-node')).toHaveCount(2);
  await expect(page.getByText('Cross-Family Critic Loop')).toBeVisible();
  await assertZeroHorizontalOverflow(page);

  // Switch to Atlas via desktop sidebar rail and check all 4 sub-tabs
  await page.getByTestId('sidebar-tab-atlas').click();
  await expect(page.getByTestId('atlas-view')).toBeVisible();
  await expect(page.getByTestId('atlas-memory-section')).toBeVisible();
  await expect(page.getByTestId('memory-entity-graph')).toBeVisible();
  await assertZeroHorizontalOverflow(page);

  // Verify Atlas sub-tab buttons do not overlap each other on desktop
  const subIds = [
    'atlas-subtab-memory',
    'atlas-subtab-proactive',
    'atlas-subtab-tools',
    'atlas-subtab-mcp',
  ] as const;
  const subBoxes = [];
  for (const id of subIds) {
    const b = await page.getByTestId(id).boundingBox();
    expect(b).not.toBeNull();
    subBoxes.push(b!);
  }
  for (let i = 0; i < subBoxes.length - 1; i++) {
    assertRectsDoNotOverlap(subBoxes[i], subBoxes[i + 1]);
  }

  await page.getByTestId('atlas-subtab-proactive').click();
  await expect(page.getByTestId('cadence-card')).toHaveCount(1);
  await assertZeroHorizontalOverflow(page);
  await page.getByTestId('atlas-subtab-tools').click();
  await expect(page.getByTestId('catalog-tool-card')).toHaveCount(2);
  await assertZeroHorizontalOverflow(page);
  await page.getByTestId('atlas-subtab-mcp').click();
  await expect(page.getByTestId('mcp-server-health-card')).toHaveCount(3);
  await assertZeroHorizontalOverflow(page);

  // Switch back to Chat
  await page.getByTestId('sidebar-tab-chat').click();
  await expect(page.getByTestId('composer-input')).toBeVisible();
  await assertZeroHorizontalOverflow(page);
});

test('portrait to landscape rotation across Chat, Inbox, Work, and Atlas resets baselineHeight and avoids false kb-open', async ({
  page,
}) => {
  await page.setViewportSize({ width: 390, height: 844 });
  await mockMeridianApi(page);
  await page.goto('/');

  for (const tabTestId of ['tab-chat', 'tab-inbox', 'tab-work', 'tab-atlas'] as const) {
    await page.getByTestId(tabTestId).click();
    await expect(page.locator('html')).toHaveAttribute('data-kb-open', '0');

    // Rotate portrait (390x844) -> landscape (844x390)
    await page.setViewportSize({ width: 844, height: 390 });
    await page.evaluate(() => {
      window.dispatchEvent(new Event('resize'));
    });

    const landscapeState = await page.evaluate(() => ({
      kbOpen: document.documentElement.dataset.kbOpen,
      appHeight: document.documentElement.style.getPropertyValue('--app-height'),
      kbInset: document.documentElement.style.getPropertyValue('--kb-inset'),
      scrollWidth: document.documentElement.scrollWidth,
      innerWidth: window.innerWidth,
    }));
    expect(landscapeState.kbOpen).toBe('0');
    expect(landscapeState.appHeight).toBe('390px');
    expect(landscapeState.kbInset).toBe('0px');
    expect(landscapeState.scrollWidth).toBeLessThanOrEqual(landscapeState.innerWidth);

    // Rotate back to portrait (390x844)
    await page.setViewportSize({ width: 390, height: 844 });
    await page.evaluate(() => {
      window.dispatchEvent(new Event('resize'));
    });
    await expect(page.locator('html')).toHaveAttribute('data-kb-open', '0');
    await assertZeroHorizontalOverflow(page);
  }
});

test('SSE client handles named resync event and reconnects from latest global_seq', async ({
  page,
}) => {
  await page.setViewportSize({ width: 390, height: 844 });
  await mockMeridianApi(page);

  const requestedAfterSeqs: string[] = [];
  let attempt = 0;

  await page.unroute('**/api/v1/stream**');
  await page.route('**/api/v1/stream**', async (route) => {
    const url = new URL(route.request().url());
    requestedAfterSeqs.push(url.searchParams.get('after_seq') ?? '');
    attempt += 1;

    if (attempt === 1) {
      const body = [
        'id: 5',
        `data: ${JSON.stringify({
          kind: 'message',
          global_seq: 5,
          thread_id: '01JH0000000000000000000001',
          turn_id: '01JH0000000000000000000002',
          message: {
            message_id: '01JH0000000000000000000099',
            thread_id: '01JH0000000000000000000001',
            turn_id: '01JH0000000000000000000002',
            role: 'assistant',
            content_text: 'Initial streamed event before lag.',
            harness_kind: 'mock',
            model: 'mock',
            stream_seq: 5,
            created_at_ms: 1_700_000_002_000,
          },
        })}`,
        '',
        `data: ${JSON.stringify({ kind: 'ping' })}`,
        '',
        'event: resync',
        `data: ${JSON.stringify({ kind: 'resync', reason: 'lagged', skipped: 1200 })}`,
        '',
        '',
      ].join('\n');
      await route.fulfill({
        status: 200,
        contentType: 'text/event-stream',
        body,
      });
      return;
    }

    const replayBody = [
      'id: 6',
      `data: ${JSON.stringify({
        kind: 'message',
        global_seq: 6,
        thread_id: '01JH0000000000000000000001',
        turn_id: '01JH0000000000000000000002',
        message: {
          message_id: '01JH0000000000000000000100',
          thread_id: '01JH0000000000000000000001',
          turn_id: '01JH0000000000000000000002',
          role: 'assistant',
          content_text: 'Recovered missed event after resync.',
          harness_kind: 'mock',
          model: 'mock',
          stream_seq: 6,
          created_at_ms: 1_700_000_003_000,
        },
      })}`,
      '',
      '',
    ].join('\n');
    await route.fulfill({
      status: 200,
      contentType: 'text/event-stream',
      body: replayBody,
    });
  });

  await page.goto('/');
  await expect(page.getByText('Initial streamed event before lag.')).toBeVisible();
  await expect(page.getByText('Recovered missed event after resync.')).toBeVisible();

  expect(requestedAfterSeqs[0]).toBe('0');
  expect(requestedAfterSeqs[1]).toBe('5');
});
