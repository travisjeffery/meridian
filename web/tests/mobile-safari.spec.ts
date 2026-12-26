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

  await page.route('**/api/v1/notifications/presence', async (route) => {
    await route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: JSON.stringify({ ok: true }),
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
  test(`mobile viewport layout, overflow, and iOS keyboard shrink across Chat, Inbox & Work: ${vp.name}`, async ({
    page,
  }) => {
    await page.setViewportSize({ width: vp.width, height: vp.height });
    const state = await mockMeridianApi(page);
    await installVisualViewportShim(page);

    await page.goto('/');
    await expect(page.getByTestId('app-header')).toBeVisible();
    await expect(page.getByTestId('composer-input')).toBeVisible();
    await expect(page.getByTestId('bottom-tabs')).toBeVisible();
    await expect(page.locator('.prose table')).toBeVisible();

    // 1. Chat: zero horizontal overflow + >=16px composer + >=44px tab touch targets
    await assertZeroHorizontalOverflow(page);
    const composerFontSize = await page
      .getByTestId('composer-input')
      .evaluate((el) => parseFloat(getComputedStyle(el).fontSize));
    expect(composerFontSize).toBeGreaterThanOrEqual(16);

    const inboxTabBox = await page.getByTestId('tab-inbox').boundingBox();
    expect(inboxTabBox).not.toBeNull();
    expect(inboxTabBox!.height).toBeGreaterThanOrEqual(44);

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
  });
}

test('desktop viewport (1440x900) covers Chat, Inbox, and Work tabs with persistent sidebar and zero overflow', async ({
  page,
}) => {
  await page.setViewportSize({ width: 1440, height: 900 });
  await mockMeridianApi(page);
  await page.goto('/');

  await expect(page.locator('aside[aria-label="Threads"]')).toBeVisible();
  await expect(page.getByTestId('bottom-tabs')).toBeHidden();
  await expect(page.getByTestId('app-header')).toBeVisible();
  await expect(page.getByTestId('composer-input')).toBeVisible();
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

  // Switch back to Chat
  await page.getByTestId('sidebar-tab-chat').click();
  await expect(page.getByTestId('composer-input')).toBeVisible();
  await assertZeroHorizontalOverflow(page);
});

test('portrait to landscape rotation across Chat, Inbox, and Work resets baselineHeight and avoids false kb-open', async ({
  page,
}) => {
  await page.setViewportSize({ width: 390, height: 844 });
  await mockMeridianApi(page);
  await page.goto('/');

  for (const tabTestId of ['tab-chat', 'tab-inbox', 'tab-work'] as const) {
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
