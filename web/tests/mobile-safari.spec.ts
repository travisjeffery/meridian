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

async function mockMeridianApi(page: Page) {
  await page.route('**/api/v1/health', async (route) => {
    await route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: JSON.stringify({
        status: 'ok',
        version: '0.1.0',
        primary_harness: 'agy_stream_json',
        available_harnesses: ['agy_stream_json', 'pi_json', 'pi_rpc', 'mock'],
        mcp_read_only: true,
        mcp_server_count: 14,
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
            state: 'completed',
            reason: 'final_answer',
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
            state: 'denied',
            args_json: '{"channel":"#team-infra"}',
            output_preview: null,
            error_text: 'sprint1_read_only_blocks_external_write_until_sprint2_outbox',
            started_at_ms: 1_700_000_000_500,
            updated_at_ms: 1_700_000_000_500,
          },
        ],
      }),
    });
  });

  await page.route('**/api/v1/stream**', async (route) => {
    await route.fulfill({
      status: 200,
      contentType: 'text/event-stream',
      body: 'data: {"kind":"ping"}\n\n',
    });
  });
}

for (const vp of [
  { name: 'iPhone SE (375x667)', width: 375, height: 667, kbShrink: 260 },
  { name: 'iPhone 14/15 (390x844)', width: 390, height: 844, kbShrink: 310 },
]) {
  test(`mobile viewport layout, overflow, and iOS keyboard shrink: ${vp.name}`, async ({ page }) => {
    await page.setViewportSize({ width: vp.width, height: vp.height });
    await mockMeridianApi(page);

    // Install controllable visualViewport shim so we can simulate iOS Safari software keyboard shrink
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
        state.height = Math.max(200, window.innerHeight - kbHeight);
        for (const cb of listeners.get('resize') ?? []) {
          cb(new Event('resize'));
        }
      };
    });

    await page.goto('/');
    await expect(page.getByTestId('app-header')).toBeVisible();
    await expect(page.getByTestId('composer-input')).toBeVisible();
    await expect(page.locator('.prose table')).toBeVisible();

    // 1. Assert zero horizontal page overflow even with 10-column table, long URL, and wide code block
    const overflowBefore = await page.evaluate(() => ({
      scrollWidth: document.documentElement.scrollWidth,
      innerWidth: window.innerWidth,
      bodyScrollWidth: document.body.scrollWidth,
    }));
    expect(overflowBefore.scrollWidth).toBeLessThanOrEqual(overflowBefore.innerWidth);
    expect(overflowBefore.bodyScrollWidth).toBeLessThanOrEqual(overflowBefore.innerWidth);

    // 2. Assert composer textarea font-size >= 16px (prevents iOS Safari auto-zoom)
    const composerFontSize = await page
      .getByTestId('composer-input')
      .evaluate((el) => parseFloat(getComputedStyle(el).fontSize));
    expect(composerFontSize).toBeGreaterThanOrEqual(16);

    // 3. Assert header and composer are unclipped in closed-keyboard state
    const headerRect = await page.getByTestId('app-header').boundingBox();
    const composerRect = await page.getByTestId('composer-bar').boundingBox();
    expect(headerRect).not.toBeNull();
    expect(composerRect).not.toBeNull();
    expect(headerRect!.y).toBeGreaterThanOrEqual(0);
    expect(headerRect!.y + headerRect!.height).toBeLessThanOrEqual(vp.height);
    expect(composerRect!.y + composerRect!.height).toBeLessThanOrEqual(vp.height + 1);

    // 4. Verify tool-call trace accordion expands and stays inside viewport width
    const firstAccordionBtn = page.getByTestId('tool-trace-accordion').first().locator('button');
    await firstAccordionBtn.click();
    await expect(page.getByText('auth-proxy-7f9b8c Running')).toBeVisible();

    // 5. Focus composer and simulate iOS software keyboard viewport shrink
    const composer = page.getByTestId('composer-input');
    await composer.click();
    await composer.fill('Checking keyboard viewport shrink behavior');
    await page.evaluate((kb) => {
      (window as unknown as { __simulateIosKeyboard: (h: number) => void }).__simulateIosKeyboard(kb);
    }, vp.kbShrink);

    // Confirm data-kb-open="1"
    await expect(page.locator('html')).toHaveAttribute('data-kb-open', '1');

    const visibleHeight = vp.height - vp.kbShrink;
    const headerAfterKb = await page.getByTestId('app-header').boundingBox();
    const composerAfterKb = await page.getByTestId('composer-bar').boundingBox();
    expect(headerAfterKb).not.toBeNull();
    expect(composerAfterKb).not.toBeNull();

    // Both header AND composer must remain fully visible inside the shrunken visual viewport!
    expect(headerAfterKb!.y).toBeGreaterThanOrEqual(0);
    expect(headerAfterKb!.y + headerAfterKb!.height).toBeLessThanOrEqual(visibleHeight);
    expect(composerAfterKb!.y).toBeGreaterThanOrEqual(headerAfterKb!.y + headerAfterKb!.height);
    expect(composerAfterKb!.y + composerAfterKb!.height).toBeLessThanOrEqual(visibleHeight + 1);

    // Zero horizontal overflow after keyboard shrink too
    const overflowAfter = await page.evaluate(() => ({
      scrollWidth: document.documentElement.scrollWidth,
      innerWidth: window.innerWidth,
    }));
    expect(overflowAfter.scrollWidth).toBeLessThanOrEqual(overflowAfter.innerWidth);
  });
}

test('desktop viewport (1440x900) shows persistent sidebar and zero overflow', async ({ page }) => {
  await page.setViewportSize({ width: 1440, height: 900 });
  await mockMeridianApi(page);
  await page.goto('/');

  await expect(page.locator('aside[aria-label="Threads"]')).toBeVisible();
  await expect(page.getByTestId('app-header')).toBeVisible();
  await expect(page.getByTestId('composer-input')).toBeVisible();

  const overflow = await page.evaluate(() => ({
    scrollWidth: document.documentElement.scrollWidth,
    innerWidth: window.innerWidth,
  }));
  expect(overflow.scrollWidth).toBeLessThanOrEqual(overflow.innerWidth);
});

test('portrait to landscape rotation resets baselineHeight and does not falsely set data-kb-open="1"', async ({
  page,
}) => {
  await page.setViewportSize({ width: 390, height: 844 });
  await mockMeridianApi(page);
  await page.goto('/');

  await expect(page.getByTestId('app-header')).toBeVisible();
  await expect(page.getByTestId('composer-input')).toBeVisible();
  await expect(page.locator('html')).toHaveAttribute('data-kb-open', '0');

  // Simulate portrait (390x844) -> landscape (844x390) rotation without orientationchange event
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
  expect(landscapeState.kbOpen).not.toBe('1');
  expect(landscapeState.kbOpen).toBe('0');
  expect(landscapeState.appHeight).toBe('390px');
  expect(landscapeState.kbInset).toBe('0px');
  expect(landscapeState.scrollWidth).toBeLessThanOrEqual(landscapeState.innerWidth);

  // Rotate back to portrait (390x844) and confirm baseline recovers cleanly
  await page.setViewportSize({ width: 390, height: 844 });
  await page.evaluate(() => {
    window.dispatchEvent(new Event('resize'));
  });
  await expect(page.locator('html')).toHaveAttribute('data-kb-open', '0');
});

test('SSE client handles named resync event and reconnects from latest global_seq', async ({
  page,
}) => {
  await page.setViewportSize({ width: 390, height: 844 });
  await mockMeridianApi(page);

  const requestedAfterSeqs: string[] = [];
  let attempt = 0;

  // Override the default stream route so we can emit a persisted event, an ephemeral delta,
  // and a named `resync` event on attempt 1, then verify attempt 2 reconnects with after_seq=5.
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
