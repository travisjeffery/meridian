import { expect, test, type Page } from '@playwright/test';

async function assertZeroHorizontalOverflow(page: Page) {
  const metrics = await page.evaluate(() => ({
    scrollWidth: document.documentElement.scrollWidth,
    clientWidth: document.documentElement.clientWidth,
  }));
  expect(metrics.scrollWidth).toBeLessThanOrEqual(metrics.clientWidth + 1);
}

test('sidebar inline thread rename PATCHes /api/v1/threads/{id} and updates header + sidebar with zero overflow', async ({
  page,
}) => {
  await page.setViewportSize({ width: 1280, height: 840 });
  const now = Date.now();
  const threadId = '01JH0000000000000000000099';
  let currentThread = {
    thread_id: threadId,
    title: 'Investigate slow SQLite WAL checkpoint contention',
    title_source: 'fallback_snippet',
    default_tier: 't1_balanced',
    harness_kind: 'mock',
    active_turn_id: null,
    last_stream_seq: 2,
    created_at_ms: now - 60_000,
    updated_at_ms: now - 10_000,
    archived: false,
  };
  let patchPayload: { title?: string } | null = null;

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
    const method = route.request().method();
    if (method === 'PATCH') {
      patchPayload = route.request().postDataJSON() as { title?: string };
      currentThread = {
        ...currentThread,
        title: (patchPayload.title ?? '').trim(),
        title_source: 'user',
        updated_at_ms: Date.now(),
      };
      await route.fulfill({
        status: 200,
        contentType: 'application/json',
        body: JSON.stringify({ thread: currentThread }),
      });
      return;
    }
    await route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: JSON.stringify({
        thread: currentThread,
        turns: [],
        messages: [],
        tool_calls: [],
      }),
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
        telemetry: {
          prefix_hash_t0: null,
          prefix_hash_t1: null,
          prefix_hash_t2: null,
          tier0_tokens: 900,
          tier1_tokens: 100,
          tier2_tokens: 50,
          tier3_tokens: 40,
          total_input_tokens: 1090,
          cached_input_tokens: 0,
          cache_hit_ratio_bps: 0,
          t0_cache_hit: false,
          t1_cache_hit: false,
          t2_cache_hit: false,
        },
        tier0_max_tokens: 2500,
      }),
    });
  });

  await page.route('**/api/v1/approvals*', async (route) => {
    await route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: JSON.stringify({ approvals: [], pending_count: 0, leases: [] }),
    });
  });
  await page.route('**/api/v1/notifications*', async (route) => {
    await route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: JSON.stringify({
        notifications: [],
        counts: { active: 0, snoozed: 0, resolved: 0, dismissed: 0 },
      }),
    });
  });
  await page.route('**/api/v1/work*', async (route) => {
    await route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: JSON.stringify({ nodes: [], edges: [], critic_verdicts: [], turns: [], limits: null }),
    });
  });
  await page.route('**/api/v1/memory/proposals*', async (route) => {
    await route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: JSON.stringify({ proposals: [], pending_count: 0 }),
    });
  });
  await page.route('**/api/v1/artifacts*', async (route) => {
    await route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: JSON.stringify({ artifacts: [] }),
    });
  });
  await page.route('**/api/v1/reflector/proposals*', async (route) => {
    await route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: JSON.stringify({ proposals: [] }),
    });
  });

  await page.goto('/');
  await expect(page.getByTestId('header-title')).toContainText(
    'Investigate slow SQLite WAL checkpoint contention',
  );

  // Open inline rename editor on the thread row
  const row = page.locator(`[data-testid="sidebar-thread-row"][data-thread-id="${threadId}"]`);
  await row.hover();
  await row.getByTestId('rename-thread-btn').click();

  const input = row.getByTestId('rename-thread-input');
  await expect(input).toBeVisible();
  await input.fill('WAL Checkpoint Investigation');
  await row.getByTestId('rename-thread-save').click();

  await expect(page.getByTestId('header-title')).toHaveText('WAL Checkpoint Investigation');
  await expect(row).toContainText('WAL Checkpoint Investigation');
  expect(patchPayload).toEqual({ title: 'WAL Checkpoint Investigation' });
  await assertZeroHorizontalOverflow(page);
});
