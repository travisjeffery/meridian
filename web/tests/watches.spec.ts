import { expect, test, type Page } from '@playwright/test';

async function assertZeroHorizontalOverflow(page: Page) {
  const metrics = await page.evaluate(() => ({
    scrollWidth: document.documentElement.scrollWidth,
    clientWidth: document.documentElement.clientWidth,
  }));
  expect(metrics.scrollWidth).toBeLessThanOrEqual(metrics.clientWidth + 1);
}

interface MockWatch {
  watch_id: string;
  kind: 'quartermaster' | 'systemd_unit' | 'meridian_run' | 'github_pr';
  target: string;
  thread_id: string | null;
  source: 'auto_dispatch' | 'auto_run' | 'manual' | 'catchup';
  label: string | null;
  title: string | null;
  created_at_ms: number;
  expires_at_ms: number;
  poll_interval_secs: number;
  last_polled_at_ms: number | null;
  last_state: string;
  last_notified_state: string | null;
  status: 'active' | 'completed' | 'expired' | 'canceled';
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

async function mockWatchesApi(page: Page) {
  const now = Date.now();
  let nextIdx = 10;
  let watches: MockWatch[] = [
    {
      watch_id: '01JH000000000000000000W001',
      kind: 'quartermaster',
      target: 't-disp42',
      thread_id: '01JH0000000000000000000001',
      source: 'auto_dispatch',
      label: 'Dispatched task t-disp42',
      title: 'Roll out metrics collector',
      created_at_ms: now - 300_000,
      expires_at_ms: now + 86_100_000,
      poll_interval_secs: 60,
      last_polled_at_ms: now - 15_000,
      last_state: 'running',
      last_notified_state: null,
      status: 'active',
      options_json: '{}',
      last_summary: 'Quartermaster task `t-disp42` is `in_progress` (running)',
      last_error: null,
      consecutive_errors: 0,
      error_notified: false,
      updated_at_ms: now - 15_000,
      follow_up_prompt: null,
      follow_up_on: [],
      follow_up_thread_id: null,
      follow_up_max_runs: 1,
      follow_up_runs_count: 0,
      follow_up_last_triggered_at_ms: null,
      follow_up_last_run_id: null,
    },
    {
      watch_id: '01JH000000000000000000W002',
      kind: 'systemd_unit',
      target: 'nightly-index.service',
      thread_id: null,
      source: 'manual',
      label: 'Nightly Indexer',
      title: 'Nightly Indexer',
      created_at_ms: now - 180_000,
      expires_at_ms: now + 86_200_000,
      poll_interval_secs: 60,
      last_polled_at_ms: now - 20_000,
      last_state: 'running',
      last_notified_state: null,
      status: 'active',
      options_json: '{"log_path":"/tmp/nightly.log"}',
      last_summary: 'systemd unit `nightly-index.service` is active (running)',
      last_error: null,
      consecutive_errors: 0,
      error_notified: false,
      updated_at_ms: now - 20_000,
      follow_up_prompt: 'Inspect the nightly indexer logs if it fails.',
      follow_up_on: ['failed'],
      follow_up_thread_id: null,
      follow_up_max_runs: 1,
      follow_up_runs_count: 0,
      follow_up_last_triggered_at_ms: null,
      follow_up_last_run_id: null,
    },
    {
      watch_id: '01JH000000000000000000W003',
      kind: 'github_pr',
      target: 'travisjeffery/meridian#7',
      thread_id: null,
      source: 'manual',
      label: 'PR #7 CI',
      title: 'Web tools and task watcher',
      created_at_ms: now - 120_000,
      expires_at_ms: now + 86_280_000,
      poll_interval_secs: 60,
      last_polled_at_ms: now - 5_000,
      last_state: 'ci_passed',
      last_notified_state: 'ci_passed',
      status: 'active',
      options_json: '{}',
      last_summary: 'GitHub PR `travisjeffery/meridian#7` CI passed (3/3 checks green)',
      last_error: null,
      consecutive_errors: 0,
      error_notified: false,
      updated_at_ms: now - 5_000,
      follow_up_prompt: 'Independently review PR #7 and summarize merge readiness.',
      follow_up_on: ['ci_passed', 'ci_failed'],
      follow_up_thread_id: '01JH0000000000000000000001',
      follow_up_max_runs: 2,
      follow_up_runs_count: 1,
      follow_up_last_triggered_at_ms: now - 4_000,
      follow_up_last_run_id: '01JH000000000000000000T901',
    },
  ];

  const notifications = [
    {
      notification_id: '01JH000000000000000000N001',
      urgency: 'p1_action',
      channel: 'inline',
      title: 'Watch [Needs Attention]: t-disp42',
      body: 'Quartermaster task `t-disp42` needs your review before rollout.',
      route: '/atlas',
      dedup_key: 'watch:quartermaster:t-disp42:needs_attention',
      status: 'delivered',
      created_at_ms: now - 10_000,
    },
  ];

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
        vapid_public_key: 'test-vapid',
        csrf_token: 'csrf-watch-test',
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
      body: JSON.stringify({
        threads: [
          {
            thread_id: '01JH0000000000000000000001',
            title: 'Watch Ops',
            default_tier: 't1_balanced',
            harness_kind: 'mock',
            active_turn_id: null,
            last_stream_seq: 1,
            created_at_ms: now - 600_000,
            updated_at_ms: now - 10_000,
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
          title: 'Watch Ops',
          default_tier: 't1_balanced',
          harness_kind: 'mock',
          active_turn_id: null,
          last_stream_seq: 1,
          created_at_ms: now - 600_000,
          updated_at_ms: now - 10_000,
          archived: false,
        },
        turns: [],
        messages: [],
        tool_calls: [],
      }),
    });
  });

  await page.route('**/api/v1/threads/*/context', async (route) => {
    await route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: JSON.stringify({
        thread_id: '01JH0000000000000000000001',
        mounted_tools: [],
        mounted_skills: [],
        compaction_nodes: [],
        telemetry: {
          tier0_tokens: 900,
          tier1_tokens: 100,
          tier2_tokens: 100,
          tier3_tokens: 50,
          total_input_tokens: 1150,
          cached_input_tokens: 1000,
          cache_hit_ratio_bps: 8695,
          t0_cache_hit: true,
          t1_cache_hit: true,
          t2_cache_hit: true,
        },
      }),
    });
  });

  await page.route('**/api/v1/approvals**', async (route) => {
    await route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: JSON.stringify({ approvals: [], pending_count: 0, leases: [] }),
    });
  });

  await page.route('**/api/v1/notifications/presence', async (route) => {
    await route.fulfill({ status: 200, contentType: 'application/json', body: '{"ok":true}' });
  });

  await page.route('**/api/v1/notifications', async (route) => {
    await route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: JSON.stringify({ notifications }),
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

  await page.route('**/api/v1/memory/graph**', async (route) => {
    await route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: JSON.stringify({
        snapshot: {
          entities: [],
          claims: [],
          edges: [],
          embedder_backend: 'local',
          indexed_vectors: 0,
        },
      }),
    });
  });

  await page.route('**/api/v1/memory/proposals**', async (route) => {
    await route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: JSON.stringify({ proposals: [], pending_count: 0 }),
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

  await page.route('**/api/v1/watches**', async (route) => {
    const req = route.request();
    const url = new URL(req.url());
    if (req.method() === 'DELETE') {
      const id = decodeURIComponent(url.pathname.split('/api/v1/watches/')[1] ?? '');
      const found = watches.find((w) => w.watch_id === id);
      if (found) {
        found.status = 'canceled';
        await route.fulfill({
          status: 200,
          contentType: 'application/json',
          body: JSON.stringify({ canceled: true, watch: found }),
        });
        return;
      }
      await route.fulfill({ status: 404, contentType: 'application/json', body: '{"error":"not found"}' });
      return;
    }
    if (req.method() === 'POST') {
      const body = JSON.parse(req.postData() ?? '{}');
      const created: MockWatch = {
        watch_id: `01JH000000000000000000W${String(nextIdx++).padStart(3, '0')}`,
        kind: body.kind,
        target: body.target,
        thread_id: body.thread_id ?? null,
        source: 'manual',
        label: body.label ?? null,
        title: null,
        created_at_ms: Date.now(),
        expires_at_ms: Date.now() + 86_400_000,
        poll_interval_secs: 60,
        last_polled_at_ms: null,
        last_state: 'unknown',
        last_notified_state: null,
        status: 'active',
        options_json: JSON.stringify(body.options ?? {}),
        last_summary: null,
        last_error: null,
        consecutive_errors: 0,
        error_notified: false,
        updated_at_ms: Date.now(),
        follow_up_prompt: body.follow_up_prompt ?? null,
        follow_up_on: body.follow_up_on ?? (body.follow_up_prompt ? ['done', 'failed', 'needs_you'] : []),
        follow_up_thread_id: body.follow_up_thread_id ?? body.thread_id ?? null,
        follow_up_max_runs: body.follow_up_max_runs ?? 1,
        follow_up_runs_count: 0,
        follow_up_last_triggered_at_ms: null,
        follow_up_last_run_id: null,
      };
      watches = [created, ...watches];
      await route.fulfill({
        status: 201,
        contentType: 'application/json',
        body: JSON.stringify({ watch: created, created: true }),
      });
      return;
    }

    const kind = url.searchParams.get('kind');
    const status = url.searchParams.get('status');
    const filtered = watches.filter((w) => {
      if (kind && w.kind !== kind) return false;
      if (status && status !== 'all' && w.status !== status) return false;
      return true;
    });
    await route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: JSON.stringify({
        watches: filtered,
        active_count: filtered.filter((w) => w.status === 'active').length,
        enabled: true,
      }),
    });
  });
}

test('Atlas Watches view lists all kinds, filters, adds, cancels watches, and Inbox surfaces watch alerts', async ({
  page,
}) => {
  await page.setViewportSize({ width: 1440, height: 900 });
  await mockWatchesApi(page);
  await page.goto('/');

  // Check Inbox shows recent watch alert notice
  await page.getByTestId('sidebar-tab-inbox').click();
  await expect(page.getByTestId('inbox-notifications-section')).toBeVisible();
  await expect(page.getByTestId('inbox-notification-card')).toContainText('Watch [Needs Attention]: t-disp42');
  await assertZeroHorizontalOverflow(page);

  // Switch to Atlas -> Watches tab
  await page.getByTestId('sidebar-tab-atlas').click();
  await expect(page.getByTestId('atlas-subtab-watches')).toBeVisible();
  await page.getByTestId('atlas-subtab-watches').click();
  await expect(page.getByTestId('atlas-watches-section')).toBeVisible();
  await expect(page.getByTestId('watch-card')).toHaveCount(3);
  await assertZeroHorizontalOverflow(page);

  // Existing watches display follow-up badges and triggered run metadata
  const cards = page.getByTestId('watch-card');
  await expect(cards.nth(1).getByTestId('watch-followup-badge')).toContainText('follow-up configured');
  await expect(cards.nth(2).getByTestId('watch-followup-badge')).toContainText('follow-up triggered (1/2)');
  await expect(cards.nth(2).getByTestId('watch-followup-last-run')).toContainText('01JH000000000000000000T901');

  // Filter by kind = github_pr
  await page.getByTestId('watch-kind-filter').selectOption('github_pr');
  await expect(page.getByTestId('watch-card')).toHaveCount(1);
  await expect(page.getByTestId('watch-card').first()).toContainText('travisjeffery/meridian#7');

  // Reset filter to all kinds
  await page.getByTestId('watch-kind-filter').selectOption('');
  await expect(page.getByTestId('watch-card')).toHaveCount(3);

  // Add a new systemd_unit watch with follow-up prompt, triggers, and max runs via the UI form
  await page.getByTestId('watch-add-toggle').click();
  await expect(page.getByTestId('watch-add-form')).toBeVisible();
  await page.getByTestId('watch-add-kind').selectOption('systemd_unit');
  await page.getByTestId('watch-add-target').fill('backup-job.service');
  await page.getByTestId('watch-add-log-path').fill('/tmp/backup.log');
  await page
    .getByTestId('watch-add-followup-prompt')
    .fill('Summarize backup result and check error log.');
  await page.getByTestId('watch-trigger-needs_you').click();
  await page.getByTestId('watch-add-followup-max-runs').selectOption('2');
  await page.getByTestId('watch-add-submit-btn').click();
  await expect(page.getByTestId('atlas-feedback')).toContainText('Registered systemd_unit watch');
  await expect(page.getByTestId('watch-card')).toHaveCount(4);
  await expect(page.getByTestId('watch-card').first().getByTestId('watch-followup-badge')).toContainText(
    'follow-up configured',
  );
  await expect(page.getByTestId('watch-card').first().getByTestId('watch-followup-details')).toContainText(
    'Summarize backup result and check error log.',
  );
  await expect(page.getByTestId('watch-card').first().getByTestId('watch-followup-details')).toContainText(
    'runs: 0/2',
  );

  // Cancel the newly added watch
  await page.getByTestId('watch-cancel-btn').first().click();
  await expect(page.getByTestId('atlas-feedback')).toContainText('Canceled watch');
  await expect(page.getByTestId('watch-card')).toHaveCount(3);
  await assertZeroHorizontalOverflow(page);
});

test('Atlas Watches view is mobile-safe (390x844) with >=44px controls and zero overflow', async ({
  page,
}) => {
  await page.setViewportSize({ width: 390, height: 844 });
  await mockWatchesApi(page);
  await page.goto('/');

  await page.getByTestId('tab-atlas').click();
  const watchesTab = page.getByTestId('atlas-subtab-watches');
  await expect(watchesTab).toBeVisible();
  const tabBox = await watchesTab.boundingBox();
  expect(tabBox).not.toBeNull();
  expect(tabBox!.height).toBeGreaterThanOrEqual(44);

  await watchesTab.click();
  await expect(page.getByTestId('atlas-watches-section')).toBeVisible();
  await expect(page.getByTestId('watch-card')).toHaveCount(3);
  await assertZeroHorizontalOverflow(page);

  await page.getByTestId('watch-add-toggle').click();
  const targetInputFs = await page
    .getByTestId('watch-add-target')
    .evaluate((el) => parseFloat(getComputedStyle(el).fontSize));
  expect(targetInputFs).toBeGreaterThanOrEqual(16);
  const followUpInputFs = await page
    .getByTestId('watch-add-followup-prompt')
    .evaluate((el) => parseFloat(getComputedStyle(el).fontSize));
  expect(followUpInputFs).toBeGreaterThanOrEqual(16);
  const maxRunsFs = await page
    .getByTestId('watch-add-followup-max-runs')
    .evaluate((el) => parseFloat(getComputedStyle(el).fontSize));
  expect(maxRunsFs).toBeGreaterThanOrEqual(16);
  const triggerBtnBox = await page.getByTestId('watch-trigger-done').boundingBox();
  expect(triggerBtnBox).not.toBeNull();
  expect(triggerBtnBox!.height).toBeGreaterThanOrEqual(44);
  await assertZeroHorizontalOverflow(page);
});
