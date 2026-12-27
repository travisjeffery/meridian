import { expect, test, type Page } from '@playwright/test';

async function assertZeroHorizontalOverflow(page: Page) {
  const metrics = await page.evaluate(() => ({
    scrollWidth: document.documentElement.scrollWidth,
    clientWidth: document.documentElement.clientWidth,
  }));
  expect(metrics.scrollWidth).toBeLessThanOrEqual(metrics.clientWidth + 1);
}

interface MockNotification {
  notification_id: string;
  urgency: string;
  channel: string;
  title: string;
  body: string;
  route: string | null;
  dedup_key: string;
  status: string;
  created_at_ms: number;
  triage_state: 'open' | 'snoozed' | 'acknowledged' | 'resolved' | 'dismissed';
  effective_triage_state: 'open' | 'snoozed' | 'acknowledged' | 'resolved' | 'dismissed';
  snoozed_until: string | null;
  resolved_at: string | null;
  target_key: string | null;
  target_kind: string | null;
  target_id: string | null;
  watch_id: string | null;
  watch_active: boolean;
  snooze_expired: boolean;
  thread_id: string | null;
  occurrence_count: number;
  last_seen_at: string;
  metadata_json: string;
}

interface MockApproval {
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
  approval_state: string;
  outbox_state: string;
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

async function setupInboxTriageMocks(page: Page, opts?: { failDismissOnce?: boolean }) {
  const now = Date.now();
  let failDismissRemaining = opts?.failDismissOnce ? 1 : 0;

  const threads: Array<Record<string, unknown>> = [
    {
      thread_id: '01JH0000000000000000000001',
      title: 'General Ops',
      default_tier: 't1_balanced',
      harness_kind: 'mock',
      active_turn_id: null,
      last_stream_seq: 1,
      created_at_ms: now - 600_000,
      updated_at_ms: now - 10_000,
      archived: false,
    },
  ];
  const messagesByThread: Record<string, Array<Record<string, unknown>>> = {
    '01JH0000000000000000000001': [],
  };

  let approvals: MockApproval[] = [];
  let dispatchCalls = 0;

  const notifications: MockNotification[] = [
    {
      notification_id: '01JH000000000000000000N101',
      urgency: 'p1_action',
      channel: 'inline',
      title: 'Needs Attention: t-946b2d',
      body: 'Quartermaster task `t-946b2d` (Rotate prod token) needs your attention',
      route: '/inbox',
      dedup_key: 'watch:quartermaster:t-946b2d:needs_attention',
      status: 'delivered',
      created_at_ms: now - 300_000,
      triage_state: 'open',
      effective_triage_state: 'open',
      snoozed_until: null,
      resolved_at: null,
      target_key: 'quartermaster:t-946b2d',
      target_kind: 'quartermaster',
      target_id: 't-946b2d',
      watch_id: '01JH000000000000000000W101',
      watch_active: true,
      snooze_expired: false,
      thread_id: null,
      occurrence_count: 3,
      last_seen_at: new Date(now - 60_000).toISOString(),
      metadata_json: JSON.stringify({
        source: 'watch',
        blocker: 'Waiting on operator approval for key rotation window',
        suggested_next_action:
          'Open in Chat to inspect task notes and unblock, or stage a Dispatch approval.',
        watch_status: 'active',
        state_key: 'needs_attention',
      }),
    },
    {
      notification_id: '01JH000000000000000000N102',
      urgency: 'p1_action',
      channel: 'inline',
      title: 'Watch [CI Failed]: travisjeffery/meridian#12',
      body: 'GitHub PR `travisjeffery/meridian#12` CI failed: cargo-clippy (FAILURE)',
      route: '/inbox',
      dedup_key: 'watch:github_pr:travisjeffery/meridian#12:ci_failed',
      status: 'delivered',
      created_at_ms: now - 120_000,
      triage_state: 'open',
      effective_triage_state: 'open',
      snoozed_until: null,
      resolved_at: null,
      target_key: 'github_pr:travisjeffery/meridian#12',
      target_kind: 'github_pr',
      target_id: 'travisjeffery/meridian#12',
      watch_id: '01JH000000000000000000W102',
      watch_active: true,
      snooze_expired: false,
      thread_id: null,
      occurrence_count: 1,
      last_seen_at: new Date(now - 30_000).toISOString(),
      metadata_json: JSON.stringify({
        source: 'watch',
        blocker: 'cargo-clippy (FAILURE)',
        suggested_next_action: 'Open in Chat to inspect failing CI checks and plan a fix.',
        watch_status: 'active',
        state_key: 'ci_failed',
      }),
    },
  ];

  function computeCounts() {
    let active = 0;
    let snoozed = 0;
    let resolved = 0;
    let dismissed = 0;
    for (const n of notifications) {
      if (n.triage_state === 'open' || n.triage_state === 'acknowledged') active += 1;
      else if (n.triage_state === 'snoozed') snoozed += 1;
      else {
        resolved += 1;
        if (n.triage_state === 'dismissed') dismissed += 1;
      }
    }
    return { active, snoozed, resolved, dismissed };
  }

  await page.route('**/api/v1/health', async (route) => {
    await route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: JSON.stringify({
        status: 'ok',
        version: '0.1.0',
        primary_harness: 'mock',
        available_harnesses: ['mock'],
        mcp_read_only: false,
        mcp_server_count: 14,
        pending_approvals: approvals.filter((a) => a.approval_state === 'pending_review').length,
        webauthn_enrolled: false,
        vapid_public_key: 'test-vapid',
        csrf_token: 'csrf-inbox-triage',
      }),
    });
  });

  await page.route('**/api/v1/stream**', async (route) => {
    await route.fulfill({ status: 200, contentType: 'text/event-stream', body: ': keepalive\n\n' });
  });

  await page.route('**/api/v1/threads', async (route) => {
    await route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: JSON.stringify({ threads }),
    });
  });

  await page.route('**/api/v1/threads/*', async (route) => {
    const url = new URL(route.request().url());
    const parts = url.pathname.split('/');
    const tid = parts[parts.length - 1];
    if (url.pathname.endsWith('/context')) {
      await route.fulfill({
        status: 200,
        contentType: 'application/json',
        body: JSON.stringify({
          thread_id: parts[parts.length - 2],
          mounted_tools: [],
          mounted_skills: [],
          compaction_nodes: [],
          telemetry: {
            tier0_tokens: 800,
            tier1_tokens: 100,
            tier2_tokens: 100,
            tier3_tokens: 50,
            total_input_tokens: 1050,
            cached_input_tokens: 900,
            cache_hit_ratio_bps: 8571,
            t0_cache_hit: true,
            t1_cache_hit: true,
            t2_cache_hit: true,
          },
        }),
      });
      return;
    }
    const found = threads.find((t) => t.thread_id === tid) ?? threads[0];
    await route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: JSON.stringify({
        thread: found,
        turns: [],
        messages: messagesByThread[String(found.thread_id)] ?? [],
        tool_calls: [],
      }),
    });
  });

  await page.route('**/api/v1/approvals**', async (route) => {
    await route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: JSON.stringify({
        approvals,
        pending_count: approvals.filter((a) => a.approval_state === 'pending_review').length,
        leases: [],
      }),
    });
  });

  await page.route('**/api/v1/quartermaster/dispatch', async (route) => {
    dispatchCalls += 1;
    const body = JSON.parse(route.request().postData() ?? '{}');
    const staged: MockApproval = {
      intent_id: `01JH000000000000000000A${String(dispatchCalls).padStart(3, '0')}`,
      idempotency_key_hex: 'a'.repeat(64),
      thread_id: null,
      turn_id: null,
      call_id: null,
      origin_event_id: '01JH000000000000000000E001',
      server: 'quartermaster',
      tool_name: 'dispatch',
      revision: 1,
      payload_blake3: 'b'.repeat(64),
      payload_json: JSON.stringify({ id: body.id, argv: ['dispatch', body.id, '--json'] }),
      payload_cas_hash: 'c'.repeat(64),
      preview_json: '{}',
      preview_card_cas_hash: 'd'.repeat(64),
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
      expires_at_ms: Date.now() + 3_600_000,
      created_at_ms: Date.now(),
      updated_at_ms: Date.now(),
    };
    approvals = [staged, ...approvals];
    await route.fulfill({
      status: 202,
      contentType: 'application/json',
      body: JSON.stringify({
        ok: true,
        staged_for_approval: true,
        intent_id: staged.intent_id,
        payload_blake3: staged.payload_blake3,
        revision: 1,
        approval: staged,
        summary: `Draft staged for approval for ${body.id}`,
      }),
    });
  });

  await page.route('**/api/v1/notifications/presence', async (route) => {
    await route.fulfill({ status: 200, contentType: 'application/json', body: '{"ok":true}' });
  });

  await page.route('**/api/v1/notifications/*/triage', async (route) => {
    const url = new URL(route.request().url());
    const id = decodeURIComponent(url.pathname.split('/')[4] ?? '');
    const body = JSON.parse(route.request().postData() ?? '{}');
    const item = notifications.find((n) => n.notification_id === id);
    if (!item) {
      await route.fulfill({ status: 404, contentType: 'application/json', body: '{"error":"not found"}' });
      return;
    }
    if (body.action === 'dismiss' && failDismissRemaining > 0) {
      failDismissRemaining -= 1;
      await route.fulfill({
        status: 500,
        contentType: 'application/json',
        body: JSON.stringify({ error: 'simulated storage write error' }),
      });
      return;
    }
    if (body.action === 'snooze') {
      item.triage_state = 'snoozed';
      item.effective_triage_state = 'snoozed';
      const deltaMs =
        body.preset === 'tomorrow' ? 14 * 3_600_000 : (body.duration_minutes ?? 60) * 60_000;
      item.snoozed_until = new Date(Date.now() + deltaMs).toISOString();
      item.resolved_at = null;
    } else if (body.action === 'dismiss') {
      item.triage_state = 'dismissed';
      item.effective_triage_state = 'dismissed';
      item.snoozed_until = null;
    } else if (body.action === 'resolve') {
      item.triage_state = 'resolved';
      item.effective_triage_state = 'resolved';
      item.snoozed_until = null;
      item.resolved_at = new Date().toISOString();
    } else if (body.action === 'reopen') {
      item.triage_state = 'open';
      item.effective_triage_state = 'open';
      item.snoozed_until = null;
      item.resolved_at = null;
    }
    await route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: JSON.stringify({ ok: true, notification: item, counts: computeCounts() }),
    });
  });

  await page.route('**/api/v1/notifications/*/open-in-chat', async (route) => {
    const url = new URL(route.request().url());
    const id = decodeURIComponent(url.pathname.split('/')[4] ?? '');
    const item = notifications.find((n) => n.notification_id === id);
    if (!item) {
      await route.fulfill({ status: 404, contentType: 'application/json', body: '{"error":"not found"}' });
      return;
    }
    const tid = item.thread_id ?? '01JH000000000000000000T946';
    if (!threads.some((t) => t.thread_id === tid)) {
      threads.unshift({
        thread_id: tid,
        title: `Triage: ${item.target_id ?? item.title}`,
        default_tier: 't1_balanced',
        harness_kind: 'mock',
        active_turn_id: null,
        last_stream_seq: 2,
        created_at_ms: Date.now(),
        updated_at_ms: Date.now(),
        archived: false,
      });
      messagesByThread[tid] = [
        {
          message_id: '01JH000000000000000000M946',
          thread_id: tid,
          turn_id: '01JH000000000000000000U946',
          role: 'assistant',
          content_text: `### Alert Triage Context: ${item.title}\n\n- Target: \`${item.target_key}\`\n\nWaiting on operator approval for key rotation window`,
          harness_kind: 'mock',
          model: 'triage:quartermaster',
          stream_seq: 2,
          created_at_ms: Date.now(),
        },
      ];
    }
    item.thread_id = tid;
    await route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: JSON.stringify({
        thread_id: tid,
        initial_message: `What does ${item.target_id} need, and what should we do next?`,
        notification: item,
        reused: false,
        turn_id: null,
      }),
    });
  });

  await page.route('**/api/v1/notifications/*/unwatch', async (route) => {
    const url = new URL(route.request().url());
    const id = decodeURIComponent(url.pathname.split('/')[4] ?? '');
    const item = notifications.find((n) => n.notification_id === id);
    if (!item) {
      await route.fulfill({ status: 404, contentType: 'application/json', body: '{"error":"not found"}' });
      return;
    }
    item.watch_active = false;
    item.triage_state = 'resolved';
    item.effective_triage_state = 'resolved';
    item.resolved_at = new Date().toISOString();
    await route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: JSON.stringify({
        ok: true,
        canceled: true,
        watch: { watch_id: item.watch_id, status: 'canceled' },
        notification: item,
        counts: computeCounts(),
      }),
    });
  });

  await page.route(/\/api\/v1\/notifications(\?.*)?$/, async (route) => {
    const url = new URL(route.request().url());
    const state = url.searchParams.get('state') ?? 'active';
    const filtered = notifications.filter((n) => {
      if (state === 'all') return true;
      if (state === 'active') return n.triage_state === 'open' || n.triage_state === 'acknowledged';
      if (state === 'snoozed') return n.triage_state === 'snoozed';
      if (state === 'resolved') return n.triage_state === 'resolved' || n.triage_state === 'dismissed';
      return true;
    });
    await route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: JSON.stringify({
        notifications: filtered,
        counts: computeCounts(),
        state,
      }),
    });
  });

  await page.route('**/api/v1/work', async (route) => {
    await route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: JSON.stringify({
        nodes: [],
        edges: [],
        critic_verdicts: [],
        turns: [],
        limits: {
          global_llm_slots: 8,
          interactive_reserved_llm_slots: 2,
          available_shared_llm: 6,
          available_interactive_llm: 2,
          global_subprocess_slots: 4,
          available_subprocesses: 4,
          per_mcp_server_slots: 4,
        },
      }),
    });
  });

  await page.route('**/api/v1/memory/proposals**', async (route) => {
    await route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: '{"proposals":[],"pending_count":0}',
    });
  });

  await page.route('**/api/v1/artifacts**', async (route) => {
    await route.fulfill({ status: 200, contentType: 'application/json', body: '{"artifacts":[]}' });
  });

  await page.route('**/api/v1/reflector/proposals**', async (route) => {
    await route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: '{"proposals":[],"pending_count":0}',
    });
  });

  return {
    getDispatchCalls: () => dispatchCalls,
  };
}

test('Desktop Inbox actionable triage cards: filters, snooze, dismiss, reopen, dispatch approval, unwatch, error feedback, and open-in-chat', async ({
  page,
}) => {
  await page.setViewportSize({ width: 1440, height: 900 });
  const spy = await setupInboxTriageMocks(page, { failDismissOnce: true });
  await page.goto('/');

  // Inbox tab badge reflects the 2 active alerts
  await expect(page.getByTestId('inbox-badge-count')).toHaveText('2');
  await page.getByTestId('sidebar-tab-inbox').click();
  await expect(page.getByTestId('inbox-notifications-section')).toBeVisible();
  await expect(page.getByTestId('alert-filter-active')).toContainText('Active (2)');
  await expect(page.getByTestId('alert-filter-snoozed')).toContainText('Snoozed (0)');
  await expect(page.getByTestId('alert-filter-resolved')).toContainText('Resolved (0)');
  await expect(page.getByTestId('inbox-alert-card')).toHaveCount(2);

  // Quartermaster card shows target pill, occurrence count x3, question/blocker, and overflow actions
  const qmCard = page.getByTestId('inbox-alert-card').first();
  await expect(qmCard.getByTestId('alert-target-pill')).toContainText('qm · t-946b2d');
  await expect(qmCard.getByTestId('alert-occurrence-pill')).toHaveText('x3');
  await expect(qmCard.getByTestId('decision-question')).toContainText('key rotation window');
  await qmCard.getByTestId('alert-overflow-trigger').click();
  await expect(qmCard.getByTestId('alert-overflow-menu')).toBeVisible();
  await expect(qmCard.getByTestId('alert-dispatch')).toBeVisible();
  await expect(qmCard.getByTestId('alert-unwatch')).toBeVisible();

  // GitHub PR card does NOT show Dispatch button in its overflow menu
  const prCard = page.getByTestId('inbox-alert-card').nth(1);
  await expect(prCard.getByTestId('alert-target-pill')).toContainText('pr · travisjeffery/meridian#12');
  await prCard.getByTestId('alert-overflow-trigger').click();
  await expect(prCard.getByTestId('alert-dispatch')).toHaveCount(0);

  // Clicking Dispatch in QM overflow menu routes through /api/v1/quartermaster/dispatch and stages an approval card
  await qmCard.getByTestId('alert-overflow-trigger').click();
  await qmCard.getByTestId('alert-dispatch').click();
  expect(spy.getDispatchCalls()).toBe(1);
  await expect(page.getByTestId('approval-card')).toHaveCount(1);
  await expect(page.getByTestId('approval-tool-pill')).toContainText('quartermaster.dispatch');
  // Badge now shows 1 pending approval + 2 active alerts = 3
  await expect(page.getByTestId('inbox-badge-count')).toHaveText('3');

  // Simulated dismiss failure restores card and renders inline card error (never silent)
  await prCard.getByTestId('alert-overflow-trigger').click();
  await prCard.getByTestId('alert-dismiss').click();
  await expect(prCard.getByTestId('alert-error')).toContainText('simulated storage write error');

  // Retry Dismiss succeeds -> moves PR card to Resolved and offers Undo toast
  await prCard.getByTestId('alert-overflow-trigger').click();
  await prCard.getByTestId('alert-dismiss').click();
  await expect(page.getByTestId('inbox-undo-button')).toBeVisible();
  await expect(page.getByTestId('alert-filter-active')).toContainText('Active (1)');
  await expect(page.getByTestId('alert-filter-resolved')).toContainText('Resolved (1)');
  await expect(page.getByTestId('inbox-alert-card')).toHaveCount(1);

  // Switch to Resolved tab -> see dismissed card -> Reopen returns it to Active
  await page.getByTestId('alert-filter-resolved').click();
  await expect(page.getByTestId('inbox-alert-card')).toHaveCount(1);
  await expect(page.getByTestId('inbox-alert-card').first().getByTestId('alert-state-badge')).toContainText(
    'dismissed',
  );
  await page.getByTestId('inbox-alert-card').first().getByTestId('alert-reopen').click();
  await expect(page.getByTestId('alert-filter-active')).toContainText('Active (2)');
  await expect(page.getByTestId('alert-filter-resolved')).toContainText('Resolved (0)');

  // Back to Active -> Snooze PR card for 1h via overflow menu -> check Snoozed tab -> Unwatch it from Snoozed
  await page.getByTestId('alert-filter-active').click();
  const prCardAgain = page.getByTestId('inbox-alert-card').nth(1);
  await prCardAgain.getByTestId('alert-overflow-trigger').click();
  await prCardAgain.getByTestId('alert-snooze').click();
  await expect(prCardAgain.getByTestId('alert-snooze-options')).toBeVisible();
  await prCardAgain.getByTestId('alert-snooze-1h').click();
  await expect(page.getByTestId('alert-filter-active')).toContainText('Active (1)');
  await expect(page.getByTestId('alert-filter-snoozed')).toContainText('Snoozed (1)');

  await page.getByTestId('alert-filter-snoozed').click();
  await expect(page.getByTestId('inbox-alert-card')).toHaveCount(1);
  await page.getByTestId('inbox-alert-card').first().getByTestId('alert-unwatch').click();
  await expect(page.getByTestId('alert-filter-snoozed')).toContainText('Snoozed (0)');
  await expect(page.getByTestId('alert-filter-resolved')).toContainText('Resolved (1)');

  // Back to Active -> Open Quartermaster card in Chat via overflow menu -> navigates to Chat thread
  await page.getByTestId('alert-filter-active').click();
  const activeQm = page.getByTestId('inbox-alert-card').first();
  await activeQm.getByTestId('alert-overflow-trigger').click();
  await activeQm.getByTestId('alert-open-in-chat').click();

  await expect(page.getByTestId('header-title')).toContainText('Triage: t-946b2d');
  await expect(page.getByTestId('composer-input')).toHaveValue(
    'What does t-946b2d need, and what should we do next?',
  );
  await expect(page.getByTestId('composer-input')).toBeFocused();
  await expect(page.locator('.prose')).toContainText('Waiting on operator approval for key rotation window');
  await assertZeroHorizontalOverflow(page);
});

test('iPhone SE (375x667) actionable Inbox cards have >=44px touch targets, working actions, and zero horizontal overflow', async ({
  page,
}) => {
  await page.setViewportSize({ width: 375, height: 667 });
  await setupInboxTriageMocks(page);
  await page.goto('/');

  // Open Inbox from mobile bottom tab bar
  await page.getByTestId('tab-inbox').click();
  await expect(page.getByTestId('inbox-notifications-section')).toBeVisible();
  await expect(page.getByTestId('inbox-alert-card')).toHaveCount(2);
  await assertZeroHorizontalOverflow(page);

  // Verify every filter pill meets Apple HIG >= 44px height
  for (const tid of ['alert-filter-active', 'alert-filter-snoozed', 'alert-filter-resolved']) {
    const box = await page.getByTestId(tid).boundingBox();
    expect(box, `missing bounding box for ${tid}`).not.toBeNull();
    expect(box!.height, `${tid} height < 44px`).toBeGreaterThanOrEqual(44);
  }

  // Verify overflow trigger and every housekeeping action inside overflow meet >= 44px without overflow
  const card = page.getByTestId('inbox-alert-card').first();
  const triggerBox = await card.getByTestId('alert-overflow-trigger').boundingBox();
  expect(triggerBox, 'missing bounding box for alert-overflow-trigger').not.toBeNull();
  expect(triggerBox!.height).toBeGreaterThanOrEqual(44);
  expect(triggerBox!.x + triggerBox!.width).toBeLessThanOrEqual(375);

  await card.getByTestId('alert-overflow-trigger').click();
  await expect(card.getByTestId('alert-overflow-menu')).toBeVisible();
  for (const tid of [
    'alert-open-in-chat',
    'alert-dispatch',
    'alert-snooze',
    'alert-dismiss',
    'alert-unwatch',
  ]) {
    const box = await card.getByTestId(tid).boundingBox();
    expect(box, `missing bounding box for ${tid}`).not.toBeNull();
    expect(box!.height, `${tid} height < 44px`).toBeGreaterThanOrEqual(44);
    expect(box!.x + box!.width, `${tid} overflows 375px viewport`).toBeLessThanOrEqual(375);
  }

  // Expand Snooze quick options (1h / Tomorrow) and verify >= 44px + zero overflow
  await card.getByTestId('alert-snooze').click();
  await expect(card.getByTestId('alert-snooze-options')).toBeVisible();
  for (const tid of ['alert-snooze-1h', 'alert-snooze-tomorrow']) {
    const box = await card.getByTestId(tid).boundingBox();
    expect(box, `missing bounding box for ${tid}`).not.toBeNull();
    expect(box!.height, `${tid} height < 44px`).toBeGreaterThanOrEqual(44);
  }
  await assertZeroHorizontalOverflow(page);

  // Snooze until Tomorrow -> verify card moves to Snoozed and Reopen works at 375px
  await card.getByTestId('alert-snooze-tomorrow').click();
  await expect(page.getByTestId('alert-filter-snoozed')).toContainText('Snoozed (1)');
  await page.getByTestId('alert-filter-snoozed').click();
  await assertZeroHorizontalOverflow(page);

  const reopenBtn = page.getByTestId('inbox-alert-card').first().getByTestId('alert-reopen');
  const reopenBox = await reopenBtn.boundingBox();
  expect(reopenBox).not.toBeNull();
  expect(reopenBox!.height).toBeGreaterThanOrEqual(44);
  await reopenBtn.click();
  await expect(page.getByTestId('alert-filter-active')).toContainText('Active (2)');

  // Open in Chat from 375px iPhone SE switches straight into Chat with prefilled composer and zero overflow
  await page.getByTestId('alert-filter-active').click();
  const activeCard = page.getByTestId('inbox-alert-card').first();
  await activeCard.getByTestId('alert-overflow-trigger').click();
  await activeCard.getByTestId('alert-open-in-chat').click();
  await expect(page.getByTestId('header-title')).toContainText('Triage: t-946b2d');
  await expect(page.getByTestId('composer-input')).toHaveValue(
    'What does t-946b2d need, and what should we do next?',
  );
  await assertZeroHorizontalOverflow(page);
});
