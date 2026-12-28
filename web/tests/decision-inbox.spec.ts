import { expect, test, type Page } from '@playwright/test';

async function assertZeroHorizontalOverflow(page: Page) {
  const metrics = await page.evaluate(() => ({
    scrollWidth: document.documentElement.scrollWidth,
    clientWidth: document.documentElement.clientWidth,
  }));
  expect(metrics.scrollWidth).toBeLessThanOrEqual(metrics.clientWidth + 1);
}

interface MockDecisionNotification {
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
  decision: {
    question: string;
    warning?: string | null;
    context_title?: string | null;
    summary?: string | null;
    references: Array<{
      label: string;
      url?: string | null;
      head_sha?: string | null;
      summary?: string | null;
      live_state?: string | null;
      stale_reason?: string | null;
    }>;
    options: Array<{
      id: string;
      number: number;
      label: string;
      full_text: string;
      detail?: string | null;
      recommended: boolean;
      implies_external_write: boolean;
    }>;
    option_source?: 'parsed' | 'helium_derived' | null;
    recommendation_source?: 'source_explicit' | 'conservative_default' | 'helium_suggested' | null;
    recommendation_reason?: string | null;
    details?: string | null;
    delivery_mode: 'qm_task_note' | 'qm_decision' | 'chat_fallback';
    delivery_effect: string;
    delivery_target?: string | null;
    content_hash: string;
    deriving_options?: boolean;
    last_delivery?: {
      status: 'pending' | 'delivered' | 'failed' | 'fallback';
      mode: 'qm_task_note' | 'qm_decision' | 'chat_fallback';
      target_ref?: string | null;
      selected_option_id?: string | null;
      selected_option_label?: string | null;
      answer_text?: string | null;
      error?: string | null;
    } | null;
  };
}

async function setupDecisionInboxMocks(page: Page, opts?: { failAnswerOnce?: boolean; keepFollowup?: boolean; followupStatus?: string }) {
  const now = Date.now();
  let failAnswerRemaining = opts?.failAnswerOnce ? 1 : 0;
  const answerPayloads: Array<{ id: string; body: Record<string, unknown> }> = [];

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

  const notifications: MockDecisionNotification[] = [
    {
      notification_id: '01JH000000000000000000D001',
      urgency: 'p1_action',
      channel: 'inline',
      title: 'Needs Attention: t-946b2d',
      body: 'Quartermaster task `t-946b2d` needs your attention',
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
      watch_id: '01JH000000000000000000W001',
      watch_active: true,
      snooze_expired: false,
      thread_id: null,
      occurrence_count: 1,
      last_seen_at: new Date(now - 60_000).toISOString(),
      metadata_json: '{}',
      decision: {
        question: 'Which action should be taken for acme/backend#19546 at exact head 140a292?',
        warning: 'STOP: Approving a high-risk PR as TJ requires explicit human sign-off.',
        context_title: 'PR review escalation (#infra-reviews): backend#19546',
        references: [
          {
            label: 'acme/backend#19546',
            url: 'https://github.com/acme/backend/pull/19546',
            head_sha: '140a29220a19956503d2605ae0f54de838761fea',
            summary: 'No actionable findings (+31/-3, all 4 required checks green); failed low-risk gate on IAM path.',
          },
        ],
        options: [
          {
            id: '1',
            number: 1,
            label: 'Approve listed clean high-risk PR(s) at exact head',
            full_text: 'Approve listed clean high-risk PR(s) at exact head (acme/backend#19546 @ 140a292)',
            detail: 'acme/backend#19546 @ 140a29220a19956503d2605ae0f54de838761fea',
            recommended: false,
            implies_external_write: true,
          },
          {
            id: '2',
            number: 2,
            label: 'Post drafted findings comments',
            full_text: 'Post drafted findings comments (none drafted — clean review)',
            detail: 'none drafted — clean review, no actionable findings',
            recommended: false,
            implies_external_write: true,
          },
          {
            id: '3',
            number: 3,
            label: 'Skip and close',
            full_text: 'Skip and close',
            detail: null,
            recommended: true,
            implies_external_write: false,
          },
        ],
        option_source: 'parsed',
        recommendation_source: 'conservative_default',
        recommendation_reason:
          'Conservative default — avoids external write without explicit sign-off',
        details: 'Full note text for t-946b2d with exact head 140a29220a19956503d2605ae0f54de838761fea.',
        delivery_mode: 'qm_task_note',
        delivery_effect:
          'Records your answer on t-946b2d; does not approve or comment on GitHub. If no worker is attached, answering starts a worker for this task.',
        delivery_target: 't-946b2d',
        content_hash: 'a1b2c3d4e5f60708',
        deriving_options: false,
        last_delivery: null,
      },
    },
    {
      notification_id: '01JH000000000000000000D002',
      urgency: 'p1_action',
      channel: 'inline',
      title: 'Needs Attention: t-miwc1n',
      body: 'Quartermaster task `t-miwc1n` needs your attention',
      route: '/inbox',
      dedup_key: 'watch:quartermaster:t-miwc1n:needs_attention',
      status: 'delivered',
      created_at_ms: now - 200_000,
      triage_state: 'open',
      effective_triage_state: 'open',
      snoozed_until: null,
      resolved_at: null,
      target_key: 'quartermaster:t-miwc1n',
      target_kind: 'quartermaster',
      target_id: 't-miwc1n',
      watch_id: '01JH000000000000000000W002',
      watch_active: true,
      snooze_expired: false,
      thread_id: null,
      occurrence_count: 1,
      last_seen_at: new Date(now - 40_000).toISOString(),
      metadata_json: '{}',
      decision: {
        question: 'How should we disposition backend#19551 and backend#19529?',
        warning: 'STOP: Approving a high-risk PR as TJ',
        context_title: 'PR review escalation (#infra-reviews): backend#19551, backend#19529',
        references: [
          {
            label: 'acme/backend#19551',
            url: 'https://github.com/acme/backend/pull/19551',
            head_sha: 'fef88ba27b0cc4cb03366bb8db0546c5f631990c',
            summary: '>400 lines (503), KMS paths, confirmed P2 doc mismatch finding.',
            live_state: 'merged',
            stale_reason: 'acme/backend#19551 is already merged',
          },
          {
            label: 'acme/backend#19529',
            url: 'https://github.com/acme/backend/pull/19529',
            head_sha: '1f6aafc1302163912673a8f1385259f47136e73a',
            summary: 'High-risk IAM paths; confirm prerequisite #19528 applied before merge.',
          },
        ],
        options: [
          {
            id: '1',
            number: 1,
            label: 'Approve listed clean high-risk PR(s) at exact head',
            full_text: 'Approve listed clean high-risk PR(s) at exact head',
            detail: 'backend#19529 once prerequisite accepted; #19551 only if P2 waived',
            recommended: false,
            implies_external_write: true,
          },
          {
            id: '2',
            number: 2,
            label: 'Post drafted findings comments',
            full_text: 'Post drafted findings comments',
            detail: 'P2 EBS CSI IAM claim correction on backend#19551',
            recommended: false,
            implies_external_write: true,
          },
          {
            id: '3',
            number: 3,
            label: 'Skip and close',
            full_text: 'Skip and close',
            detail: null,
            recommended: true,
            implies_external_write: false,
          },
        ],
        option_source: 'parsed',
        recommendation_source: 'conservative_default',
        recommendation_reason:
          'Conservative default — avoids external write without explicit sign-off',
        details: 'Detailed review notes for backend#19551 and backend#19529.',
        delivery_mode: 'qm_task_note',
        delivery_effect:
          'Records your answer on t-miwc1n; does not approve or comment on GitHub. If no worker is attached, answering starts a worker for this task.',
        delivery_target: 't-miwc1n',
        content_hash: '1122334455667788',
        deriving_options: false,
        last_delivery: null,
      },
    },
    {
      notification_id: '01JH000000000000000000D003',
      urgency: 'p1_action',
      channel: 'inline',
      title: 'Watch [CI Failed]: acme/service#99',
      body: 'GitHub PR `acme/service#99` CI failed: cargo-clippy (FAILURE)',
      route: '/inbox',
      dedup_key: 'watch:github_pr:acme/service#99:ci_failed',
      status: 'delivered',
      created_at_ms: now - 100_000,
      triage_state: 'open',
      effective_triage_state: 'open',
      snoozed_until: null,
      resolved_at: null,
      target_key: 'github_pr:acme/service#99',
      target_kind: 'github_pr',
      target_id: 'acme/service#99',
      watch_id: '01JH000000000000000000W003',
      watch_active: true,
      snooze_expired: false,
      thread_id: null,
      occurrence_count: 1,
      last_seen_at: new Date(now - 10_000).toISOString(),
      metadata_json: JSON.stringify({ blocker: 'cargo-clippy (FAILURE)' }),
      decision: {
        question: 'CI failed on acme/service#99: cargo-clippy (FAILURE)',
        references: [
          {
            label: 'acme/service#99',
            url: 'https://github.com/acme/service/pull/99',
            head_sha: null,
            summary: 'cargo-clippy (FAILURE)',
          },
        ],
        options: [
          {
            id: '1',
            number: 1,
            label: 'Inspect failing clippy log and propose fix',
            full_text: 'Inspect failing clippy log and propose fix',
            recommended: true,
            implies_external_write: false,
          },
        ],
        option_source: 'helium_derived',
        recommendation_source: 'helium_suggested',
        recommendation_reason: 'Read-only diagnostic first',
        details: 'Failing checks: cargo-clippy (FAILURE)',
        delivery_mode: 'chat_fallback',
        delivery_effect: 'No direct answer channel for acme/service#99 — reply prefills in Chat.',
        delivery_target: 'acme/service#99',
        content_hash: '9988776655443322',
        deriving_options: false,
        last_delivery: null,
      },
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
        pending_approvals: 0,
        webauthn_enrolled: false,
        vapid_public_key: 'test-vapid',
        csrf_token: 'csrf-decision-inbox',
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
      body: JSON.stringify({ approvals: [], pending_count: 0, leases: [] }),
    });
  });

  await page.route('**/api/v1/notifications/presence', async (route) => {
    await route.fulfill({ status: 200, contentType: 'application/json', body: '{"ok":true}' });
  });

  await page.route('**/api/v1/notifications/*/answer', async (route) => {
    const url = new URL(route.request().url());
    const id = decodeURIComponent(url.pathname.split('/')[4] ?? '');
    const body = JSON.parse(route.request().postData() ?? '{}');
    answerPayloads.push({ id, body });

    const item = notifications.find((n) => n.notification_id === id);
    if (!item) {
      await route.fulfill({ status: 404, contentType: 'application/json', body: '{"error":"not found"}' });
      return;
    }

    if (String(item.decision.delivery_mode) !== 'chat_fallback' && failAnswerRemaining > 0) {
      failAnswerRemaining -= 1;
      item.decision.last_delivery = {
        status: 'failed',
        mode: item.decision.delivery_mode,
        target_ref: item.decision.delivery_target,
        selected_option_id: body.option_id ?? null,
        answer_text: body.free_text ?? null,
        error: 'quartermaster exited with status Some(1): store busy',
      };
      await route.fulfill({
        status: 502,
        contentType: 'application/json',
        body: JSON.stringify({
          ok: false,
          error: 'quartermaster exited with status Some(1): store busy',
          delivery_status: 'failed',
          delivery: item.decision.last_delivery,
          notification: item,
          counts: computeCounts(),
        }),
      });
      return;
    }

    const opt = body.option_id
      ? item.decision.options.find((o) => o.id === body.option_id)
      : undefined;
    const answerText = opt
      ? `${opt.number}. ${opt.label}`
      : String(body.free_text ?? '');

    if (item.decision.delivery_mode === 'chat_fallback') {
      const tid = '01JH000000000000000000T099';
      if (!threads.some((t) => t.thread_id === tid)) {
        threads.unshift({
          thread_id: tid,
          title: `Triage: ${item.target_id}`,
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
            message_id: '01JH000000000000000000M099',
            thread_id: tid,
            turn_id: '01JH000000000000000000U099',
            role: 'assistant',
            content_text: `### Alert Triage Context: ${item.title}\n\ncargo-clippy (FAILURE)`,
            harness_kind: 'mock',
            model: 'triage:github_pr',
            stream_seq: 2,
            created_at_ms: Date.now(),
          },
        ];
      }
      item.thread_id = tid;
      item.decision.last_delivery = {
        status: 'fallback',
        mode: 'chat_fallback',
        target_ref: item.target_id,
        selected_option_id: opt?.id ?? null,
        selected_option_label: opt?.label ?? null,
        answer_text: answerText,
      };
      await route.fulfill({
        status: 200,
        contentType: 'application/json',
        body: JSON.stringify({
          ok: true,
          delivery_status: 'fallback',
          already_delivered: false,
          delivery: item.decision.last_delivery,
          notification: item,
          counts: computeCounts(),
          chat_handoff: {
            thread_id: tid,
            initial_message: `For ${item.target_id}: ${answerText}`,
            reused: false,
          },
        }),
      });
      return;
    }

    item.triage_state = 'resolved';
    item.effective_triage_state = 'resolved';
    if (opts?.keepFollowup && String(item.decision.delivery_mode) !== 'chat_fallback') {
      const skip = body.skip_dispatch === true;
      const status = skip ? 'answer_saved' : (opts?.followupStatus ?? 'working');
      (item.decision as { followup?: unknown }).followup = {
        status,
        task_id: item.target_id,
        message: status === 'answer_saved'
          ? 'Answer saved on ' + item.target_id + '. No worker was started, as you chose.'
          : status === 'failed'
            ? 'Answer saved on ' + item.target_id + ', but the follow-up failed.'
            : 'Answer saved on ' + item.target_id + '. A worker is being started or is working on your answer.',
        answer_text: answerText,
        intent_id: 'intent-followup-1',
        payload_blake3: 'ab'.repeat(32),
        revision: 1,
        error: status === 'failed' ? 'dispatch was not started: stub failure' : null,
        pending: true,
      };
    }
    item.resolved_at = new Date().toISOString();
    item.decision.last_delivery = {
      status: 'delivered',
      mode: item.decision.delivery_mode,
      target_ref: item.decision.delivery_target,
      selected_option_id: opt?.id ?? null,
      selected_option_label: opt?.label ?? null,
      answer_text: answerText,
    };
    await route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: JSON.stringify({
        ok: true,
        delivery_status: 'delivered',
        already_delivered: false,
        delivery: item.decision.last_delivery,
        notification: item,
        counts: computeCounts(),
      }),
    });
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
    if (body.action === 'dismiss') {
      item.triage_state = 'dismissed';
      item.effective_triage_state = 'dismissed';
    } else if (body.action === 'reopen') {
      item.triage_state = 'open';
      item.effective_triage_state = 'open';
    } else if (body.action === 'snooze') {
      item.triage_state = 'snoozed';
      item.effective_triage_state = 'snoozed';
      item.snoozed_until = new Date(Date.now() + 3_600_000).toISOString();
    }
    await route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: JSON.stringify({ ok: true, notification: item, counts: computeCounts() }),
    });
  });

  await page.route(/\/api\/v1\/notifications(\?.*)?$/, async (route) => {
    const url = new URL(route.request().url());
    const state = url.searchParams.get('state') ?? 'active';
    const filtered = notifications.filter((n) => {
      if (state === 'all') return true;
      if (state === 'active')
        return (
          n.triage_state === 'open' ||
          n.triage_state === 'acknowledged' ||
          Boolean(opts?.keepFollowup && (n.decision as { followup?: { pending?: boolean } }).followup?.pending)
        );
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
          available_interactive_reserve: 2,
          global_subprocess_slots: 4,
          available_subprocesses: 4,
          per_mcp_server_slots: 4,
        },
      }),
    });
  });
  await page.route('**/api/v1/memory/proposals**', async (route) => {
    await route.fulfill({ status: 200, contentType: 'application/json', body: '{"proposals":[],"pending_count":0}' });
  });
  await page.route('**/api/v1/artifacts**', async (route) => {
    await route.fulfill({ status: 200, contentType: 'application/json', body: '{"artifacts":[]}' });
  });
  await page.route('**/api/v1/reflector/proposals**', async (route) => {
    await route.fulfill({ status: 200, contentType: 'application/json', body: '{"proposals":[],"pending_count":0}' });
  });

  return { answerPayloads };
}

test('Desktop Decision Inbox: question-first card, keyboard shortcuts (j/k/e/r/1-3/Enter), error recovery + Retry, Undo for dismiss only, and labeled Chat fallback', async ({
  page,
}) => {
  await page.setViewportSize({ width: 1440, height: 900 });
  const spy = await setupDecisionInboxMocks(page, { failAnswerOnce: true });
  await page.goto('/');

  await page.getByTestId('sidebar-tab-inbox').click();
  await expect(page.getByTestId('inbox-alert-card')).toHaveCount(3);
  await expect(page.getByTestId('decision-keyboard-hints')).toBeVisible();

  const firstCard = page.getByTestId('inbox-alert-card').first();
  await expect(firstCard.getByTestId('decision-question')).toContainText(
    'Which action should be taken for acme/backend#19546',
  );
  await expect(firstCard.getByTestId('decision-warning')).toContainText('STOP:');
  await expect(firstCard.getByTestId('decision-references')).toContainText('acme/backend#19546');
  await expect(firstCard.getByTestId('decision-option-3')).toHaveAttribute('data-recommended', 'true');
  await expect(firstCard.getByTestId('decision-delivery-effect')).toContainText(
    'does not approve or comment on GitHub',
  );

  // j/k keyboard navigation moves focus between cards on desktop
  await firstCard.focus();
  await expect(firstCard).toHaveAttribute('data-focused', 'true');
  await page.keyboard.press('j');
  await expect(page.getByTestId('inbox-alert-card').nth(1)).toHaveAttribute('data-focused', 'true');
  await page.keyboard.press('k');
  await expect(firstCard).toHaveAttribute('data-focused', 'true');

  // Secondary housekeeping is tucked inside overflow menu (not competing with decision buttons)
  await expect(firstCard.getByTestId('alert-overflow-menu')).toHaveCount(0);
  await page.keyboard.press('e');
  await expect(firstCard.getByTestId('alert-overflow-menu')).toBeVisible();
  for (const tid of ['alert-open-in-chat', 'alert-dispatch', 'alert-snooze', 'alert-dismiss', 'alert-unwatch']) {
    await expect(firstCard.getByTestId(tid)).toBeVisible();
  }
  await page.keyboard.press('Escape');
  await expect(firstCard.getByTestId('alert-overflow-menu')).toHaveCount(0);

  // Details toggle expands full note & exact 40-char SHA
  await firstCard.getByTestId('decision-details-toggle').click();
  await expect(firstCard.getByTestId('decision-details-panel')).toContainText(
    '140a29220a19956503d2605ae0f54de838761fea',
  );

  // Press Enter while card itself is focused -> triggers recommended option (3); first attempt fails!
  await firstCard.focus();
  await page.keyboard.press('Enter');
  // Error recovery restores card, surfaces error, and exposes Retry button
  await expect(firstCard).toBeVisible();
  await expect(firstCard.getByTestId('alert-error')).toContainText('store busy');
  await expect(firstCard.getByTestId('decision-retry-button')).toBeVisible();

  // Clicking Retry succeeds -> resolves card, advances focus to second card (t-miwc1n), NO fake Undo!
  await firstCard.getByTestId('decision-retry-button').click();
  await expect(page.getByTestId('inbox-alert-card')).toHaveCount(2);
  await expect(page.getByTestId('inbox-undo-button')).toHaveCount(0);
  const nextCard = page.getByTestId('inbox-alert-card').first();
  await expect(nextCard).toHaveAttribute('data-notification-id', '01JH000000000000000000D002');
  await expect(nextCard).toHaveAttribute('data-focused', 'true');

  // Press 'r' -> focuses inline free-text reply on t-miwc1n; pressing Enter submits free text (NOT card default!)
  await page.keyboard.press('r');
  const replyInput = nextCard.getByTestId('decision-reply-input');
  await expect(replyInput).toBeFocused();
  await replyInput.fill('Approve #19529 only; hold #19551 for doc fix');
  await page.keyboard.press('Enter');

  await expect(page.getByTestId('inbox-alert-card')).toHaveCount(1);
  expect(spy.answerPayloads[spy.answerPayloads.length - 1]).toEqual({
    id: '01JH000000000000000000D002',
    body: {
      free_text: 'Approve #19529 only; hold #19551 for doc fix',
      expected_content_hash: '1122334455667788',
      skip_dispatch: false,
    },
  });

  // Remaining card is non-writable GitHub PR with explicit "Replies in Chat" fallback labeling
  const fallbackCard = page.getByTestId('inbox-alert-card').first();
  await expect(fallbackCard).toHaveAttribute('data-delivery-mode', 'chat_fallback');
  await expect(fallbackCard.getByTestId('decision-fallback-badge')).toContainText('Replies in Chat');
  await expect(fallbackCard.getByTestId('decision-reply-submit')).toContainText('Reply in Chat');

  // Dismissing local triage card offers honest Undo -> clicking Undo restores it!
  await fallbackCard.getByTestId('alert-overflow-trigger').click();
  await fallbackCard.getByTestId('alert-dismiss').click();
  await expect(page.getByTestId('inbox-alert-card')).toHaveCount(0);
  await expect(page.getByTestId('inbox-undo-button')).toBeVisible();
  await page.getByTestId('inbox-undo-button').click();
  await expect(page.getByTestId('inbox-alert-card')).toHaveCount(1);

  // Pressing '1' on the focused fallback card opens Chat with option 1 prefilled (never fakes direct delivery)
  await page.getByTestId('inbox-alert-card').first().focus();
  await page.keyboard.press('1');
  await expect(page.getByTestId('header-title')).toContainText('Triage: acme/service#99');
  await expect(page.getByTestId('composer-input')).toHaveValue(
    'For acme/service#99: 1. Inspect failing clippy log and propose fix',
  );
  await assertZeroHorizontalOverflow(page);
});

test('Enter in the reply box submits the typed reply even when an earlier answer finishes late', async ({
  page,
}) => {
  await page.setViewportSize({ width: 1440, height: 900 });
  const spy = await setupDecisionInboxMocks(page, { failAnswerOnce: true });
  await page.goto('/');
  await page.getByTestId('sidebar-tab-inbox').click();
  await expect(page.getByTestId('inbox-alert-card')).toHaveCount(3);

  const firstCard = page.getByTestId('inbox-alert-card').first();
  await firstCard.focus();
  await page.keyboard.press('Enter');
  await expect(firstCard.getByTestId('decision-retry-button')).toBeVisible();

  // Hold the Retry response so it lands only after the user is typing a reply on the next card.
  let releaseRetry!: () => void;
  const retryGate = new Promise<void>((resolve) => {
    releaseRetry = resolve;
  });
  let retryStarted = false;
  let retryFinished = false;
  await page.route('**/api/v1/notifications/*/answer', async (route) => {
    retryStarted = true;
    await retryGate;
    await route.fallback();
    retryFinished = true;
  });

  await firstCard.getByTestId('decision-retry-button').click();
  await expect.poll(() => retryStarted).toBe(true);
  await expect(page.getByTestId('inbox-alert-card')).toHaveCount(2);
  const nextCard = page.getByTestId('inbox-alert-card').first();
  await expect(nextCard).toHaveAttribute('data-notification-id', '01JH000000000000000000D002');

  await nextCard.getByTestId('decision-reply-input').click();
  const replyInput = nextCard.getByTestId('decision-reply-input');
  await expect(replyInput).toBeFocused();
  await page.keyboard.type('Approve #19529 only; hold #19551 for doc fix 12 jer');

  // The earlier Retry now completes and refreshes the list while the reply is being typed.
  releaseRetry();
  await expect.poll(() => retryFinished).toBe(true);
  await page.waitForTimeout(300);
  await expect(replyInput).toBeFocused();
  await expect(replyInput).toHaveValue('Approve #19529 only; hold #19551 for doc fix 12 jer');
  await expect(nextCard.getByTestId('alert-overflow-menu')).toHaveCount(0);

  for (let i = 0; i < ' 12 jer'.length; i++) await page.keyboard.press('Backspace');
  await expect(replyInput).toHaveValue('Approve #19529 only; hold #19551 for doc fix');
  await page.keyboard.press('Enter');

  await expect.poll(() => spy.answerPayloads.length).toBe(3);
  expect(spy.answerPayloads[spy.answerPayloads.length - 1]).toEqual({
    id: '01JH000000000000000000D002',
    body: {
      free_text: 'Approve #19529 only; hold #19551 for doc fix',
      expected_content_hash: '1122334455667788',
      skip_dispatch: false,
    },
  });
});

test('Mobile Decision Inbox (390x844): compact cards, >=44px touch targets, one-tap submit resolves and advances, zero overflow', async ({
  page,
}) => {
  await page.setViewportSize({ width: 390, height: 844 });
  await setupDecisionInboxMocks(page);
  await page.goto('/');

  await page.getByTestId('tab-inbox').click();
  await expect(page.getByTestId('inbox-alert-card')).toHaveCount(3);
  await assertZeroHorizontalOverflow(page);

  const card = page.getByTestId('inbox-alert-card').first();
  await expect(card.getByTestId('decision-question')).toBeVisible();
  await expect(card.getByTestId('decision-option-3')).toHaveAttribute('data-recommended', 'true');

  // Verify option buttons, reply input, reply submit, and overflow trigger all meet >=44px touch targets
  for (const tid of [
    'decision-option-1',
    'decision-option-2',
    'decision-option-3',
    'decision-reply-input',
    'decision-reply-submit',
    'alert-overflow-trigger',
  ]) {
    const box = await card.getByTestId(tid).boundingBox();
    expect(box, `missing bounding box for ${tid}`).not.toBeNull();
    expect(box!.height, `${tid} height < 44px`).toBeGreaterThanOrEqual(44);
    expect(box!.x + box!.width, `${tid} overflows 390px viewport`).toBeLessThanOrEqual(390);
  }

  // One tap on the recommended option delivers, resolves, and advances to t-miwc1n
  await card.getByTestId('decision-option-3').click();
  await expect(page.getByTestId('inbox-alert-card')).toHaveCount(2);
  await expect(page.getByTestId('alert-filter-resolved')).toContainText('Resolved (1)');
  await expect(page.getByTestId('inbox-alert-card').first()).toHaveAttribute(
    'data-notification-id',
    '01JH000000000000000000D002',
  );
  await assertZeroHorizontalOverflow(page);

  // Switch to Resolved tab and confirm delivered outcome summary is visible
  await page.getByTestId('alert-filter-resolved').click();
  await expect(page.getByTestId('decision-outcome-banner')).toContainText('Skip and close');
  await assertZeroHorizontalOverflow(page);
});


test('Answer starts a worker immediately, and the working card has no RESOLVED badge', async ({
  page,
}) => {
  await page.setViewportSize({ width: 390, height: 844 });
  const spy = await setupDecisionInboxMocks(page, { keepFollowup: true });
  await page.goto('/');
  await page.getByTestId('tab-inbox').click();

  const miwc = page.locator('[data-testid="inbox-alert-card"][data-notification-id="01JH000000000000000000D002"]');
  await expect(miwc.getByTestId('decision-option-1').getByTestId('decision-option-detail')).toContainText('once');
  await expect(miwc.getByTestId('decision-option-1').getByTestId('decision-option-detail')).toContainText('only if');
  await expect(miwc.getByTestId('decision-ref-stale')).toContainText('already merged');
  await expect(miwc.getByTestId('decision-delivery-effect')).toContainText('answering starts a worker');
  await assertZeroHorizontalOverflow(page);

  await miwc.getByTestId('decision-option-1').click();
  const follow = page.getByTestId('decision-followup');
  await expect(follow).toBeVisible();
  await expect(follow).toHaveAttribute('data-followup-status', 'working');
  await expect(follow).toContainText('working on your answer');
  await expect(page.getByTestId('decision-followup-approve')).toHaveCount(0);
  await expect(miwc.getByTestId('alert-state-badge')).toHaveCount(0);
  expect(spy.answerPayloads.at(-1)?.body.skip_dispatch ?? false).toBe(false);
  await assertZeroHorizontalOverflow(page);
});

test('Overflow menu can save an answer without starting a worker', async ({ page }) => {
  await page.setViewportSize({ width: 390, height: 844 });
  const spy = await setupDecisionInboxMocks(page, { keepFollowup: true });
  await page.goto('/');
  await page.getByTestId('tab-inbox').click();
  const miwc = page.locator('[data-testid="inbox-alert-card"][data-notification-id="01JH000000000000000000D002"]');
  await miwc.getByTestId('alert-overflow-trigger').click();
  await miwc.getByTestId('alert-skip-dispatch').click();
  await expect(miwc.getByTestId('decision-delivery-effect')).toContainText('No worker will be started');
  await miwc.getByTestId('decision-option-1').click();
  const follow = page.getByTestId('decision-followup');
  await expect(follow).toHaveAttribute('data-followup-status', 'answer_saved');
  await expect(follow).toContainText('No worker was started');
  expect(spy.answerPayloads.at(-1)?.body.skip_dispatch).toBe(true);
});

test('Failed follow-up dispatch shows the failure and retries', async ({ page }) => {
  await page.setViewportSize({ width: 390, height: 844 });
  await setupDecisionInboxMocks(page, { keepFollowup: true, followupStatus: 'failed' });
  let retried = false;
  await page.route('**/api/v1/notifications/*/followup/retry', async (route) => {
    retried = true;
    await route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: JSON.stringify({ ok: true, status: 'working' }),
    });
  });
  await page.goto('/');
  await page.getByTestId('tab-inbox').click();
  const miwc = page.locator('[data-testid="inbox-alert-card"][data-notification-id="01JH000000000000000000D002"]');
  await miwc.getByTestId('decision-option-1').click();
  const follow = page.getByTestId('decision-followup');
  await expect(follow).toHaveAttribute('data-followup-status', 'failed');
  await expect(follow.getByTestId('decision-followup-error')).toContainText('stub failure');
  await expect(miwc.getByTestId('alert-state-badge')).toHaveCount(0);
  const retry = follow.getByTestId('decision-followup-retry');
  await expect(retry).toBeVisible();
  await retry.click();
  await expect.poll(() => retried).toBe(true);
});

test('Inbox auto-expiry UI: collapsed Cleared automatically section, Undo, partial resolution, changed-state disabled options, stale-on-answer explanation, compact layout', async ({
  page,
}) => {
  await page.setViewportSize({ width: 1440, height: 900 });
  const now = Date.now();
  const undoCalls: string[] = [];
  const answerCalls: Array<{ id: string; body: Record<string, unknown> }> = [];

  const activeItems: Array<Record<string, unknown>> = [
    {
      notification_id: '01JH000000000000000000E001',
      urgency: 'p1_action',
      channel: 'inline',
      title: 'Needs Attention: t-multi99',
      body: 'Review remaining PR after #51 merged',
      route: '/inbox',
      dedup_key: 'watch:quartermaster:t-multi99:needs_attention',
      status: 'delivered',
      created_at_ms: now - 600_000,
      triage_state: 'open',
      effective_triage_state: 'open',
      snoozed_until: null,
      resolved_at: null,
      target_key: 'quartermaster:t-multi99',
      target_kind: 'quartermaster',
      target_id: 't-multi99',
      watch_id: null,
      watch_active: false,
      snooze_expired: false,
      thread_id: null,
      occurrence_count: 1,
      last_seen_at: new Date(now - 60_000).toISOString(),
      metadata_json: '{}',
      decision: {
        question: 'How should we disposition acme/repo#52?',
        warning: 'STOP: Approving a high-risk PR requires sign-off.',
        references: [
          {
            label: 'acme/repo#52',
            url: 'https://github.com/acme/repo/pull/52',
            head_sha: '1111111111111111111111111111111111111111',
            live_state: 'open',
            live_head_sha: '9999999999999999999999999999999999999999',
            stale_reason: 'acme/repo#52 head changed from 1111111 to 9999999',
          },
        ],
        options: [
          {
            id: '1',
            number: 1,
            label: 'Approve acme/repo#52 at exact head',
            full_text: 'Approve acme/repo#52 at exact head 1111111',
            detail: 'acme/repo#52 @ 1111111',
            recommended: false,
            implies_external_write: true,
            disabled: true,
            disabled_reason:
              'Disabled — acme/repo#52 head changed from 1111111 to 9999999 (cannot approve stale head)',
          },
          {
            id: '2',
            number: 2,
            label: 'Skip and close',
            full_text: 'Skip and close',
            detail: null,
            recommended: true,
            implies_external_write: false,
            disabled: false,
          },
        ],
        option_source: 'parsed',
        recommendation_source: 'conservative_default',
        delivery_mode: 'qm_task_note',
        delivery_effect: 'Records your answer on t-multi99.',
        delivery_target: 't-multi99',
        content_hash: 'exp-hash-1',
        deriving_options: false,
      },
      expiry: {
        outcome: 'changed',
        auto_cleared: false,
        conditions_source: 'inferred',
        dropped_references: [
          {
            condition_id: 'inferred:github_pr:acme/repo#51',
            source: 'github_pr',
            target: 'acme/repo#51',
            label: 'acme/repo#51',
            reason: 'acme/repo#51 is already merged',
            live_state: 'merged',
            dropped_at_ms: now - 30_000,
          },
        ],
        partial_resolution_note: 'Dropped resolved: acme/repo#51 is already merged (1 remaining)',
        changed_sources: [
          {
            condition_id: 'inferred:github_pr:acme/repo#52',
            source: 'github_pr',
            target: 'acme/repo#52',
            label: 'acme/repo#52',
            expected_head_sha: '1111111111111111111111111111111111111111',
            live_head_sha: '9999999999999999999999999999999999999999',
            reason: 'acme/repo#52 head changed from 1111111 to 9999999',
            detected_at_ms: now - 20_000,
          },
        ],
        options_refreshed: false,
      },
    },
    {
      notification_id: '01JH000000000000000000E002',
      urgency: 'p1_action',
      channel: 'inline',
      title: 'Needs Attention: t-race42',
      body: 'Approve acme/repo#88',
      route: '/inbox',
      dedup_key: 'watch:quartermaster:t-race42:needs_attention',
      status: 'delivered',
      created_at_ms: now - 300_000,
      triage_state: 'open',
      effective_triage_state: 'open',
      snoozed_until: null,
      resolved_at: null,
      target_key: 'quartermaster:t-race42',
      target_kind: 'quartermaster',
      target_id: 't-race42',
      watch_id: null,
      watch_active: false,
      snooze_expired: false,
      thread_id: null,
      occurrence_count: 1,
      last_seen_at: new Date(now - 30_000).toISOString(),
      metadata_json: '{}',
      decision: {
        question: 'Approve acme/repo#88?',
        references: [
          {
            label: 'acme/repo#88',
            url: 'https://github.com/acme/repo/pull/88',
            head_sha: 'abcdef1234567',
          },
        ],
        options: [
          {
            id: '1',
            number: 1,
            label: 'Approve acme/repo#88',
            full_text: 'Approve acme/repo#88',
            recommended: false,
            implies_external_write: true,
          },
          {
            id: '2',
            number: 2,
            label: 'Skip and close',
            full_text: 'Skip and close',
            recommended: true,
            implies_external_write: false,
          },
        ],
        option_source: 'parsed',
        recommendation_source: 'conservative_default',
        delivery_mode: 'qm_task_note',
        delivery_effect: 'Records your answer on t-race42.',
        delivery_target: 't-race42',
        content_hash: 'exp-hash-2',
        deriving_options: false,
      },
      expiry: {
        outcome: 'active',
        auto_cleared: false,
        conditions_source: 'inferred',
        dropped_references: [],
        changed_sources: [],
      },
    },
  ];

  const autoClearedItems: Array<Record<string, unknown>> = [
    {
      notification_id: '01JH000000000000000000E010',
      urgency: 'p1_action',
      channel: 'inline',
      title: 'Review travisjeffery/meridian#25',
      body: 'Please review travisjeffery/meridian#25',
      route: '/inbox',
      dedup_key: 'pr:25',
      status: 'delivered',
      created_at_ms: now - 900_000,
      triage_state: 'open',
      effective_triage_state: 'open',
      snoozed_until: null,
      resolved_at: null,
      target_key: 'github_pr:travisjeffery/meridian#25',
      target_kind: 'github_pr',
      target_id: 'travisjeffery/meridian#25',
      watch_id: null,
      watch_active: false,
      snooze_expired: false,
      thread_id: null,
      occurrence_count: 1,
      last_seen_at: new Date(now - 900_000).toISOString(),
      metadata_json: '{}',
      decision: {
        question: 'Review travisjeffery/meridian#25',
        references: [],
        options: [],
        delivery_mode: 'chat_fallback',
        delivery_effect: 'No direct answer channel.',
        content_hash: 'exp-hash-10',
      },
      expiry: {
        outcome: 'auto_cleared',
        auto_cleared: true,
        clear_reason: 'travisjeffery/meridian#25 is already merged',
        cleared_at: new Date(now - 180_000).toISOString(),
        cleared_at_ms: now - 180_000,
        conditions_source: 'inferred',
        dropped_references: [],
        changed_sources: [],
      },
    },
    {
      notification_id: '01JH000000000000000000E011',
      urgency: 'p2_digest',
      channel: 'inline',
      title: 'Linear issue ENG-123',
      body: 'Check ENG-123 status',
      route: '/inbox',
      dedup_key: 'linear:ENG-123',
      status: 'delivered',
      created_at_ms: now - 1_200_000,
      triage_state: 'open',
      effective_triage_state: 'open',
      snoozed_until: null,
      resolved_at: null,
      target_key: 'linear_issue:ENG-123',
      target_kind: 'linear_issue',
      target_id: 'ENG-123',
      watch_id: null,
      watch_active: false,
      snooze_expired: false,
      thread_id: null,
      occurrence_count: 1,
      last_seen_at: new Date(now - 1_200_000).toISOString(),
      metadata_json: '{}',
      decision: {
        question: 'Check ENG-123 status',
        references: [],
        options: [],
        delivery_mode: 'chat_fallback',
        delivery_effect: 'No direct answer channel.',
        content_hash: 'exp-hash-11',
      },
      expiry: {
        outcome: 'auto_cleared',
        auto_cleared: true,
        clear_reason: 'ENG-123 is Done',
        cleared_at: new Date(now - 300_000).toISOString(),
        cleared_at_ms: now - 300_000,
        conditions_source: 'inferred',
        dropped_references: [],
        changed_sources: [],
      },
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
        csrf_token: 'csrf-expiry',
      }),
    });
  });
  await page.route('**/api/v1/stream**', async (route) => {
    await route.fulfill({ status: 200, contentType: 'text/event-stream', body: ': keepalive\n\n' });
  });
  await page.route('**/api/v1/threads**', async (route) => {
    await route.fulfill({ status: 200, contentType: 'application/json', body: '{"threads":[]}' });
  });
  await page.route('**/api/v1/approvals**', async (route) => {
    await route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: '{"approvals":[],"pending_count":0,"leases":[]}',
    });
  });
  await page.route('**/api/v1/work', async (route) => {
    await route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: '{"nodes":[],"edges":[],"critic_verdicts":[],"turns":[],"limits":{"global_llm_slots":8,"interactive_reserved_llm_slots":2,"available_shared_llm":6,"available_interactive_reserve":2,"global_subprocess_slots":4,"available_subprocesses":4,"per_mcp_server_slots":4}}',
    });
  });
  await page.route('**/api/v1/memory/proposals**', async (route) => {
    await route.fulfill({ status: 200, contentType: 'application/json', body: '{"proposals":[],"pending_count":0}' });
  });
  await page.route('**/api/v1/artifacts**', async (route) => {
    await route.fulfill({ status: 200, contentType: 'application/json', body: '{"artifacts":[]}' });
  });
  await page.route('**/api/v1/reflector/proposals**', async (route) => {
    await route.fulfill({ status: 200, contentType: 'application/json', body: '{"proposals":[],"pending_count":0}' });
  });
  await page.route('**/api/v1/notifications/presence', async (route) => {
    await route.fulfill({ status: 200, contentType: 'application/json', body: '{"ok":true}' });
  });

  await page.route('**/api/v1/notifications/*/expiry/undo', async (route) => {
    const url = new URL(route.request().url());
    const id = decodeURIComponent(url.pathname.split('/')[4] ?? '');
    undoCalls.push(id);
    const idx = autoClearedItems.findIndex((i) => i.notification_id === id);
    if (idx === -1) {
      await route.fulfill({ status: 404, contentType: 'application/json', body: '{"error":"not found"}' });
      return;
    }
    const [restored] = autoClearedItems.splice(idx, 1);
    restored.expiry = {
      outcome: 'active',
      auto_cleared: false,
      clear_reason: null,
      cleared_at: null,
      cleared_at_ms: null,
      undone_at: new Date().toISOString(),
      conditions_source: 'inferred',
      dropped_references: [],
      changed_sources: [],
    };
    activeItems.push(restored);
    await route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: JSON.stringify({
        ok: true,
        notification: restored,
        expiry: restored.expiry,
        counts: {
          active: activeItems.length,
          snoozed: 0,
          resolved: 0,
          dismissed: 0,
          auto_cleared: autoClearedItems.length,
        },
      }),
    });
  });

  await page.route('**/api/v1/notifications/*/answer', async (route) => {
    const url = new URL(route.request().url());
    const id = decodeURIComponent(url.pathname.split('/')[4] ?? '');
    const body = JSON.parse(route.request().postData() ?? '{}');
    answerCalls.push({ id, body });

    const target = activeItems.find((i) => i.notification_id === id);
    if (id === '01JH000000000000000000E002' && target) {
      const updated = structuredClone(target) as Record<string, unknown>;
      updated.expiry = {
        outcome: 'auto_cleared',
        auto_cleared: true,
        clear_reason: 'acme/repo#88 is already merged',
        stale_on_answer_reason: 'acme/repo#88 is already merged',
        conditions_source: 'inferred',
        dropped_references: [],
        changed_sources: [],
      };
      await route.fulfill({
        status: 409,
        contentType: 'application/json',
        body: JSON.stringify({
          ok: false,
          stale: true,
          stale_outcome: 'resolved',
          stale_reason: 'acme/repo#88 is already merged',
          error: 'Answer not delivered: acme/repo#88 is already merged',
          notification: updated,
          counts: {
            active: activeItems.length - 1,
            snoozed: 0,
            resolved: 0,
            dismissed: 0,
            auto_cleared: autoClearedItems.length + 1,
          },
        }),
      });
      return;
    }

    await route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: JSON.stringify({
        ok: true,
        delivery_status: 'delivered',
        notification: target,
      }),
    });
  });

  await page.route(/\/api\/v1\/notifications(\?.*)?$/, async (route) => {
    await route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: JSON.stringify({
        notifications: activeItems,
        auto_cleared: autoClearedItems,
        counts: {
          active: activeItems.length,
          snoozed: 0,
          resolved: 0,
          dismissed: 0,
          auto_cleared: autoClearedItems.length,
        },
        state: 'active',
      }),
    });
  });

  await page.goto('/');
  await page.getByTestId('sidebar-tab-inbox').click();
  await expect(page.getByTestId('inbox-alert-card')).toHaveCount(2);

  // 1. Card 1 shows compact partial-resolution notice, changed-state notice, and disabled stale approval option
  const card1 = page.locator(
    '[data-testid="inbox-alert-card"][data-notification-id="01JH000000000000000000E001"]',
  );
  await expect(card1.getByTestId('decision-partial-resolution')).toContainText(
    'acme/repo#51 is already merged',
  );
  await expect(card1.getByTestId('decision-changed-state')).toContainText(
    'head changed from 1111111 to 9999999',
  );
  const staleOpt = card1.getByTestId('decision-option-1');
  await expect(staleOpt).toBeDisabled();
  await expect(staleOpt).toHaveAttribute('data-disabled', 'true');
  await expect(staleOpt.getByTestId('decision-option-stale-badge')).toContainText('Stale');
  await expect(staleOpt.getByTestId('decision-option-disabled-reason')).toContainText(
    'cannot approve stale head',
  );

  // Keyboard '1' on focused card MUST NOT submit disabled stale option!
  await card1.focus();
  await page.keyboard.press('1');
  expect(answerCalls.length).toBe(0);

  // 2. Stale-on-answer on card 2 blocks dispatch and shows explanation directly on the card
  const card2 = page.locator(
    '[data-testid="inbox-alert-card"][data-notification-id="01JH000000000000000000E002"]',
  );
  await card2.getByTestId('decision-option-1').click();
  await expect(card2.getByTestId('decision-stale-on-answer')).toBeVisible();
  await expect(card2.getByTestId('decision-stale-on-answer')).toContainText(
    'acme/repo#88 is already merged',
  );
  // No blind Retry button for stale answers; shows Refresh instead
  await expect(card2.getByTestId('decision-retry-button')).toHaveCount(0);
  await expect(card2.getByTestId('decision-stale-refresh-button')).toBeVisible();

  // 3. "Cleared automatically" section is collapsed by default, shows count, expands to show reason, time & Undo
  const toggle = page.getByTestId('inbox-auto-cleared-toggle');
  await expect(toggle).toBeVisible();
  await expect(toggle).toHaveAttribute('aria-expanded', 'false');
  await expect(toggle).toContainText('Cleared automatically (2)');
  await expect(page.getByTestId('inbox-auto-cleared-list')).toHaveCount(0);

  await toggle.click();
  await expect(toggle).toHaveAttribute('aria-expanded', 'true');
  await expect(page.getByTestId('inbox-auto-cleared-item')).toHaveCount(2);

  const clearedPr = page.locator(
    '[data-testid="inbox-auto-cleared-item"][data-notification-id="01JH000000000000000000E010"]',
  );
  await expect(clearedPr.getByTestId('auto-cleared-reason')).toContainText(
    'travisjeffery/meridian#25 is already merged',
  );
  await expect(clearedPr.getByTestId('auto-cleared-time')).toBeVisible();

  // Clicking Undo restores PR #25 back into Active and decrements Cleared automatically count to 1
  await clearedPr.getByTestId('auto-cleared-undo').click();
  await expect.poll(() => undoCalls).toEqual(['01JH000000000000000000E010']);
  await expect(toggle).toContainText('Cleared automatically (1)');
  await expect(page.getByTestId('inbox-alert-card')).toHaveCount(3);
  await assertZeroHorizontalOverflow(page);

  // 4. Verify compact mobile layout (390x844) keeps zero horizontal overflow
  await page.setViewportSize({ width: 390, height: 844 });
  await assertZeroHorizontalOverflow(page);
});
