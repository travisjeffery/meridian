import { expect, test } from '@playwright/test';
import { isQmSlashCommand, parseQmSlashCommand } from '../src/lib/qm';

test.describe('Quartermaster /qm slash commands (client parser & web composer UX)', () => {
  test('client /qm parser validates allowlisted actions and rejects unknown flags & injections', () => {
    expect(isQmSlashCommand('/qm catchup')).toBe(true);
    expect(isQmSlashCommand('/qm')).toBe(true);
    expect(isQmSlashCommand('/qmx')).toBe(false);

    expect(parseQmSlashCommand('/qm catchup')).toEqual({
      ok: true,
      command: { action: 'catchup' },
    });

    expect(
      parseQmSlashCommand('/qm tasks --status in_progress --repo meridian --limit 25'),
    ).toEqual({
      ok: true,
      command: {
        action: 'tasks',
        status: 'in_progress',
        repo: 'meridian',
        limit: 25,
      },
    });

    expect(parseQmSlashCommand('/qm task GB-31 --notes-limit 10')).toEqual({
      ok: true,
      command: {
        action: 'task',
        id: 'GB-31',
        notes_limit: 10,
      },
    });

    expect(
      parseQmSlashCommand(
        '/qm dispatch t-pkyeez --agent codex --model gemini-4-neon-xhigh --actor meridian --ttl 2h --verify --candidates 3',
      ),
    ).toEqual({
      ok: true,
      command: {
        action: 'dispatch',
        id: 't-pkyeez',
        agent: 'codex',
        model: 'gemini-4-neon-xhigh',
        actor: 'meridian',
        ttl: '2h',
        verify: true,
        candidates: 3,
      },
    });

    for (const bad of [
      '/qm',
      '/qm exec whoami',
      '/qm tasks --status bogus',
      '/qm tasks --limit 0',
      '/qm tasks --limit 501',
      '/qm task --help',
      '/qm task -x',
      '/qm task t-1;rm',
      '/qm dispatch $(id)',
      '/qm dispatch `whoami`',
      '/qm dispatch t-pkyeez --attach pane-1',
      '/qm dispatch t-pkyeez --candidates 1',
      '/qm dispatch t-pkyeez --ttl 0h',
    ]) {
      expect(parseQmSlashCommand(bad).ok, `must reject: ${bad}`).toBe(false);
    }
  });

  test('web composer intercepts /qm dispatch, stages Inbox draft, refreshes Inbox, and rejects invalid /qm syntax', async ({
    page,
  }) => {
    const threadId = '01JH0000000000000000000001';
    const intentId = '01JH0000000000000000005001';
    const blake3 = 'a'.repeat(64);
    const messages: Array<Record<string, unknown>> = [];
    const approvals: Array<Record<string, unknown>> = [];
    const dispatchPayloads: Array<Record<string, unknown>> = [];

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
          pending_approvals: approvals.length,
          webauthn_enrolled: false,
          vapid_public_key: '',
          csrf_token: 'test-csrf-token',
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

    await page.route('**/api/v1/threads', async (route) => {
      await route.fulfill({
        status: 200,
        contentType: 'application/json',
        body: JSON.stringify({
          threads: [
            {
              thread_id: threadId,
              title: 'QM Test Thread',
              default_tier: 't1_balanced',
              harness_kind: 'mock',
              active_turn_id: null,
              last_stream_seq: messages.length,
              created_at_ms: 1_766_700_000_000,
              updated_at_ms: 1_766_700_000_000,
              archived: false,
            },
          ],
        }),
      });
    });

    await page.route(`**/api/v1/threads/${threadId}`, async (route) => {
      await route.fulfill({
        status: 200,
        contentType: 'application/json',
        body: JSON.stringify({
          thread: {
            thread_id: threadId,
            title: 'QM Test Thread',
            default_tier: 't1_balanced',
            harness_kind: 'mock',
            active_turn_id: null,
            last_stream_seq: messages.length,
            created_at_ms: 1_766_700_000_000,
            updated_at_ms: 1_766_700_000_000,
            archived: false,
          },
          turns: [],
          messages,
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
            tier0_tokens: 720,
            tier1_tokens: 40,
            tier2_tokens: 0,
            tier3_tokens: 20,
            total_input_tokens: 780,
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

    await page.route('**/api/v1/approvals**', async (route) => {
      await route.fulfill({
        status: 200,
        contentType: 'application/json',
        body: JSON.stringify({
          approvals,
          pending_count: approvals.length,
          leases: [],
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

    await page.route('**/api/v1/memory/proposals', async (route) => {
      await route.fulfill({
        status: 200,
        contentType: 'application/json',
        body: JSON.stringify({ proposals: [], pending_count: 0 }),
      });
    });

    await page.route('**/api/v1/artifacts**', async (route) => {
      await route.fulfill({
        status: 200,
        contentType: 'application/json',
        body: JSON.stringify({ artifacts: [] }),
      });
    });

    await page.route('**/api/v1/reflector/proposals', async (route) => {
      await route.fulfill({
        status: 200,
        contentType: 'application/json',
        body: JSON.stringify({ proposals: [], pending_count: 0 }),
      });
    });

    await page.route('**/api/v1/notifications/presence', async (route) => {
      await route.fulfill({ status: 200, contentType: 'application/json', body: '{"ok":true}' });
    });
    await page.route('**/api/v1/notifications', async (route) => {
      await route.fulfill({ status: 200, contentType: 'application/json', body: '{"notifications":[]}' });
    });
    await page.route('**/api/v1/watches**', async (route) => {
      await route.fulfill({ status: 200, contentType: 'application/json', body: '{"watches":[],"active_count":0,"enabled":true}' });
    });

    await page.route('**/api/v1/quartermaster/dispatch', async (route) => {
      const payload = route.request().postDataJSON() as Record<string, unknown>;
      dispatchPayloads.push(payload);
      const stagedIntent = {
        intent_id: intentId,
        idempotency_key_hex: blake3,
        thread_id: threadId,
        turn_id: null,
        call_id: null,
        origin_event_id: '01JH0000000000000000009001',
        server: 'quartermaster',
        tool_name: 'dispatch',
        revision: 1,
        payload_blake3: blake3,
        payload_json: JSON.stringify({ action: 'dispatch', id: payload.id, argv: ['dispatch', '--json', payload.id] }),
        payload_cas_hash: blake3,
        preview_json: '{}',
        preview_card_cas_hash: blake3,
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
        expires_at_ms: Date.now() + 3600_000,
        created_at_ms: Date.now(),
        updated_at_ms: Date.now(),
      };
      approvals.push(stagedIntent);
      messages.push({
        message_id: '01JH0000000000000000006001',
        thread_id: threadId,
        turn_id: '01JH0000000000000000006000',
        role: 'assistant',
        content_text: `Draft staged for approval (\`quartermaster.dispatch\` for \`${String(payload.id)}\` — intent \`${intentId}\`). Review and approve in Inbox before execution.`,
        harness_kind: 'mock',
        model: 'quartermaster:dispatch',
        stream_seq: 2,
        created_at_ms: Date.now(),
      });
      await route.fulfill({
        status: 202,
        contentType: 'application/json',
        body: JSON.stringify({
          ok: true,
          staged_for_approval: true,
          intent_id: intentId,
          payload_blake3: blake3,
          revision: 1,
          approval: stagedIntent,
          summary: 'Draft staged for approval in Inbox.',
        }),
      });
    });

    await page.goto('/');
    const composer = page.getByTestId('composer-input');
    const sendBtn = page.getByTestId('send-button');
    await expect(composer).toBeVisible();

    // 1. Invalid /qm command rejected client-side before any HTTP call
    await composer.fill('/qm dispatch t-1;rm');
    await sendBtn.click();
    await expect(page.getByText(/Forbidden shell metacharacters/i)).toBeVisible();
    expect(dispatchPayloads.length).toBe(0);

    // 2. Valid /qm dispatch stages approval draft, updates thread & refreshes Inbox
    await composer.fill('/qm dispatch t-pkyeez --agent codex --ttl 2h');
    await sendBtn.click();
    await expect(page.getByText(/Draft staged in Inbox/i)).toBeVisible();
    await expect(page.getByText(/Review and approve in Inbox/i)).toBeVisible();
    expect(dispatchPayloads.length).toBe(1);
    expect(dispatchPayloads[0]).toMatchObject({
      id: 't-pkyeez',
      agent: 'codex',
      ttl: '2h',
      thread_id: threadId,
    });
  });
});
