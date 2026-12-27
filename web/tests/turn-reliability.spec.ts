import { expect, test, type Page } from '@playwright/test';

async function assertZeroHorizontalOverflow(page: Page) {
  const metrics = await page.evaluate(() => ({
    scrollWidth: document.documentElement.scrollWidth,
    clientWidth: document.documentElement.clientWidth,
  }));
  expect(metrics.scrollWidth).toBeLessThanOrEqual(metrics.clientWidth + 1);
}

for (const vp of [
  { name: 'desktop', width: 1280, height: 840 },
  { name: 'mobile', width: 390, height: 844 },
]) {
  test(`background turn banner, follow-up message queueing, queue/turn cancellation, and restart notice (${vp.name})`, async ({
    page,
  }) => {
    await page.setViewportSize({ width: vp.width, height: vp.height });

    const now = Date.now();
    const threadId = '01TR0000000000000000000001';
    const turnId = '01TR0000000000000000000002';

    let currentThread: Record<string, unknown> = {
      thread_id: threadId,
      title: 'Long Blood Package Build',
      title_source: 'user',
      default_tier: 't1_balanced',
      harness_kind: 'agy_stream_json',
      active_turn_id: turnId,
      last_stream_seq: 3,
      created_at_ms: now - 120_000,
      updated_at_ms: now - 2_000,
      archived: false,
    };

    let currentTurns: Array<Record<string, unknown>> = [
      {
        turn_id: turnId,
        thread_id: threadId,
        state: 'running',
        reason: null,
        backgrounded: true,
        backgrounded_at_ms: now - 1_000,
        started_at_ms: now - 125_000,
        updated_at_ms: now - 1_000,
      },
    ];

    let currentMessages: Array<Record<string, unknown>> = [
      {
        message_id: '01TRMSG0000000000000000001',
        thread_id: threadId,
        turn_id: turnId,
        role: 'user',
        content_text: 'Build the next 10 Blood packages',
        harness_kind: null,
        model: null,
        stream_seq: 1,
        created_at_ms: now - 125_000,
        attachments: [],
      },
      {
        message_id: '01TRMSG0000000000000000002',
        thread_id: threadId,
        turn_id: turnId,
        role: 'system',
        content_text:
          'Still working on this turn (past 120s) — moved it to the background so you can keep chatting.',
        harness_kind: null,
        model: 'system:background_promoted',
        stream_seq: 2,
        created_at_ms: now - 1_000,
        attachments: [],
      },
    ];

    let queuedMessages: Array<Record<string, unknown>> = [];
    let cancelledQueueIds: string[] = [];
    let cancelledTurnRequests: Array<{ turnId: string; reason?: string }> = [];

    await page.route('**/api/v1/health', async (route) => {
      await route.fulfill({
        status: 200,
        contentType: 'application/json',
        body: JSON.stringify({
          status: 'ok',
          version: '0.1.0',
          primary_harness: 'agy_stream_json',
          available_harnesses: ['agy_stream_json', 'pi_json', 'mock'],
          execution_mode: 'unsandboxed',
          turn_idle_timeout_secs: 300,
          turn_max_duration_secs: 1800,
          background_promote_after_secs: 120,
          worker_idle_timeout_secs: 600,
          worker_max_duration_secs: 3600,
          mcp_read_only: false,
          mcp_server_count: 14,
          pending_approvals: 0,
          webauthn_enrolled: false,
          csrf_token: 'test-csrf-token',
        }),
      });
    });

    await page.route('**/api/v1/stream*', async (route) => {
      await route.fulfill({
        status: 200,
        headers: {
          'Content-Type': 'text/event-stream',
          'Cache-Control': 'no-cache',
        },
        body: 'event: ping\ndata: {"kind":"ping"}\n\n',
      });
    });

    await page.route('**/api/v1/threads', async (route) => {
      await route.fulfill({
        status: 200,
        contentType: 'application/json',
        body: JSON.stringify({ threads: [currentThread] }),
      });
    });

    await page.route(`**/api/v1/threads/${threadId}`, async (route) => {
      await route.fulfill({
        status: 200,
        contentType: 'application/json',
        body: JSON.stringify({
          thread: currentThread,
          turns: currentTurns,
          messages: currentMessages,
          tool_calls: [],
          queued_messages: queuedMessages,
        }),
      });
    });

    await page.route(`**/api/v1/threads/${threadId}/messages`, async (route) => {
      const body = route.request().postDataJSON() as { text?: string };
      const qid = `01TRQ00000000000000000000${queuedMessages.length + 1}`;
      queuedMessages = [
        ...queuedMessages,
        {
          queue_id: qid,
          thread_id: threadId,
          text: body.text ?? '',
          status: 'queued',
          turn_id: null,
          created_at_ms: Date.now(),
          updated_at_ms: Date.now(),
        },
      ];
      await route.fulfill({
        status: 202,
        contentType: 'application/json',
        body: JSON.stringify({
          thread_id: threadId,
          queued: true,
          queue_id: qid,
          queue_position: queuedMessages.length,
          active_turn_id: turnId,
        }),
      });
    });

    await page.route(`**/api/v1/threads/${threadId}/queue/*`, async (route) => {
      const qid = route.request().url().split('/').pop() ?? '';
      cancelledQueueIds.push(qid);
      queuedMessages = queuedMessages.filter((q) => q.queue_id !== qid);
      await route.fulfill({
        status: 200,
        contentType: 'application/json',
        body: JSON.stringify({ ok: true, cancelled: true, queue_id: qid }),
      });
    });

    await page.route(`**/api/v1/threads/${threadId}/turns/${turnId}/cancel`, async (route) => {
      const body = (route.request().postDataJSON() ?? {}) as { reason?: string };
      cancelledTurnRequests.push({ turnId, reason: body.reason });
      currentThread = { ...currentThread, active_turn_id: null };
      currentTurns = currentTurns.map((t) =>
        t.turn_id === turnId ? { ...t, state: 'interrupted', reason: 'user_cancel_background' } : t,
      );
      currentMessages = [
        ...currentMessages,
        {
          message_id: '01TRMSG0000000000000000003',
          thread_id: threadId,
          turn_id: turnId,
          role: 'system',
          content_text: 'Background turn cancelled (user_cancel_background).',
          harness_kind: null,
          model: 'system:background_cancelled',
          stream_seq: 3,
          created_at_ms: Date.now(),
          attachments: [],
        },
      ];
      await route.fulfill({
        status: 200,
        contentType: 'application/json',
        body: JSON.stringify({ ok: true, thread_id: threadId, turn_id: turnId }),
      });
    });

    await page.route(`**/api/v1/threads/${threadId}/context`, async (route) => {
      await route.fulfill({
        status: 200,
        contentType: 'application/json',
        body: JSON.stringify({
          thread_id: threadId,
          mounted_tools: [],
          mounted_skills: [],
          compaction_nodes: [],
          telemetry: null,
          tier0_max_tokens: 2500,
        }),
      });
    });

    for (const ep of [
      { pat: '**/api/v1/approvals*', body: { approvals: [], pending_count: 0, leases: [] } },
      {
        pat: '**/api/v1/notifications*',
        body: {
          notifications: [],
          counts: { active: 0, snoozed: 0, resolved: 0, dismissed: 0 },
        },
      },
      {
        pat: '**/api/v1/work*',
        body: { nodes: [], edges: [], critic_verdicts: [], turns: [], limits: null },
      },
      { pat: '**/api/v1/memory/proposals*', body: { proposals: [], pending_count: 0 } },
      { pat: '**/api/v1/artifacts*', body: { artifacts: [] } },
      { pat: '**/api/v1/reflector/proposals*', body: { proposals: [] } },
    ]) {
      await page.route(ep.pat, async (route) => {
        await route.fulfill({
          status: 200,
          contentType: 'application/json',
          body: JSON.stringify(ep.body),
        });
      });
    }

    await page.goto('/');

    // 1. Background promotion system notice & visible banner appear
    const notice = page.getByTestId('system-notice-card').first();
    await expect(notice).toBeVisible();
    await expect(notice).toContainText('Running in background');
    await expect(notice).toContainText('moved it to the background');
    await expect(page.getByTestId('background-turn-banner')).toBeVisible();

    // 2. Composer stays usable (Queue / send-button visible, NOT locked to Steer-only!)
    const composer = page.getByTestId('composer-input');
    const sendBtn = page.getByTestId('send-button');
    await expect(sendBtn).toBeVisible();
    await expect(sendBtn).toHaveText('Queue');

    // Queue two follow-up messages while background turn runs
    await composer.fill('Check test coverage after the build');
    await sendBtn.click();
    await expect(page.getByTestId('queued-messages-list')).toBeVisible();
    await expect(page.getByTestId('queued-message-item')).toHaveCount(1);

    await composer.fill('Second queued follow-up to remove');
    await sendBtn.click();
    await expect(page.getByTestId('queued-message-item')).toHaveCount(2);
    await assertZeroHorizontalOverflow(page);

    // 3. Cancel the second queued message cleanly
    await page.getByTestId('queued-message-item').nth(1).getByTestId('cancel-queued-msg-btn').click();
    await expect(page.getByTestId('queued-message-item')).toHaveCount(1);
    expect(cancelledQueueIds).toHaveLength(1);

    // 4. Cancel the running background turn via banner button
    await page.getByTestId('cancel-background-turn-btn').click();
    expect(cancelledTurnRequests).toEqual([{ turnId, reason: 'user_cancel_background' }]);

    // Reload to verify daemon restart / cancellation notices render cleanly
    currentMessages = [
      ...currentMessages,
      {
        message_id: '01TRMSG0000000000000000004',
        thread_id: threadId,
        turn_id: turnId,
        role: 'system',
        content_text:
          'This turn was interrupted because meridiand restarted before it completed. You can resend or continue below.',
        harness_kind: null,
        model: 'system:daemon_restart',
        stream_seq: 4,
        created_at_ms: Date.now(),
        attachments: [],
      },
    ];
    await page.reload();
    await expect(page.getByTestId('background-turn-banner')).toHaveCount(0);
    await expect(
      page.locator('[data-testid="system-notice-card"][data-notice-model="system:daemon_restart"]'),
    ).toContainText('Interrupted by daemon restart');
    await assertZeroHorizontalOverflow(page);
  });
}
