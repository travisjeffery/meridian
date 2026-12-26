import { expect, test, type Page } from '@playwright/test';

const HASH_A = '11223344556677889900aabbccddeeff11223344556677889900aabbccddeeff';
const HASH_B = 'ffeeddccbbaa99887766554433221100ffeeddccbbaa99887766554433221100';
const HASH_C = 'aabbccddeeff00112233445566778899aabbccddeeff00112233445566778899';
const HASH_D = '99887766554433221100aabbccddeeff99887766554433221100aabbccddeeff';
const HASH_HTML = 'deadbeefcafebabe0123456789abcdefdeadbeefcafebabe0123456789abcdef';

// Adversarial interactive HTML/SVG dashboard that actively attempts every sandbox escape vector:
// 1. Parent DOM read (`window.parent.document.body`)
// 2. Cookie read (`document.cookie`)
// 3. localStorage access (`window.localStorage.getItem`)
// 4. Same-origin API fetch (`/api/v1/health`)
const ADVERSARIAL_SANDBOX_HTML = `
<div id="dash" style="display:flex;flex-direction:column;gap:8px;">
  <h2 style="margin:0;font-size:14px;color:#2dd4bf;">Interactive Telemetry SVG</h2>
  <svg width="240" height="44" viewBox="0 0 240 44" aria-label="Dashboard chart">
    <rect x="0" y="0" width="240" height="44" rx="6" fill="#0f172a"></rect>
    <polyline points="8,36 60,26 120,12 180,18 232,8" fill="none" stroke="#2dd4bf" stroke-width="2.5"></polyline>
  </svg>
  <button id="interactive-btn" type="button" style="padding:6px 10px;border-radius:8px;background:#1e293b;color:#e2e8f0;border:1px solid #334155;">
    Clicks: 0
  </button>
  <pre id="sandbox-probe" style="font-size:11px;color:#94a3b8;margin:0;"></pre>
</div>
<script>
(async function () {
  var clicks = 0;
  var btn = document.getElementById('interactive-btn');
  btn.addEventListener('click', function () {
    clicks += 1;
    btn.textContent = 'Clicks: ' + clicks;
  });

  var report = {
    scriptRan: true,
    origin: String(window.origin),
    parentDomBlocked: false,
    cookieBlocked: false,
    localStorageBlocked: false,
    apiFetchBlocked: false
  };

  try {
    var _parentBody = window.parent.document.body.innerHTML;
    report.parentDomBlocked = !_parentBody;
  } catch (e) {
    report.parentDomBlocked = true;
  }

  try {
    var _c = document.cookie;
    report.cookieBlocked = (_c === '');
  } catch (e) {
    report.cookieBlocked = true;
  }

  try {
    window.localStorage.setItem('escape_test', '1');
    report.localStorageBlocked = false;
  } catch (e) {
    report.localStorageBlocked = true;
  }

  try {
    var res = await fetch('/api/v1/health');
    report.apiFetchBlocked = !res.ok;
  } catch (e) {
    report.apiFetchBlocked = true;
  }

  document.getElementById('sandbox-probe').textContent = JSON.stringify(report);
})();
</script>
`;

interface Sprint4MockState {
  feedbackRecorded: Array<Record<string, unknown>>;
  provenanceRequests: string[];
  reflectorProposals: Array<Record<string, unknown>>;
  promotedIds: string[];
  dismissedIds: string[];
}

async function assertZeroHorizontalOverflow(page: Page) {
  const metrics = await page.evaluate(() => ({
    scrollWidth: document.documentElement.scrollWidth,
    innerWidth: window.innerWidth,
  }));
  expect(
    metrics.scrollWidth,
    `horizontal overflow detected: scrollWidth=${metrics.scrollWidth} > innerWidth=${metrics.innerWidth}`,
  ).toBeLessThanOrEqual(metrics.innerWidth);
}

async function setupSprint4Mocks(page: Page): Promise<Sprint4MockState> {
  const futureExpiry = Date.now() + 25 * 60_000;
  const state: Sprint4MockState = {
    feedbackRecorded: [],
    provenanceRequests: [],
    promotedIds: [],
    dismissedIds: [],
    reflectorProposals: [
      {
        proposal_id: '01JH0000000000000000009001',
        origin_event_id: '01JH0000000000000000008001',
        kind: 'combined',
        title: 'Skill refinement for `incident-triage` (victorialogs)',
        summary: 'Synthesized from 1 feedback signal(s): Filter VictoriaLogs by namespace=prod first',
        target_skill_id: 'incident-triage',
        skill_diff_text:
          '--- a/skills/incident-triage.md\n+++ b/skills/incident-triage.md\n@@ -1,3 +1,5 @@\n+## Reflected Guidance (victorialogs)\n+- Filter VictoriaLogs by namespace=prod first\n',
        diff_cas_hash: HASH_A,
        eval_case_json: '{"id":"reflector-regression-victorialogs-1"}',
        eval_case_cas_hash: HASH_B,
        source_feedback_ids: ['01JH0000000000000000007001'],
        baseline_pass_bps: 9857,
        candidate_pass_bps: 9910,
        sandbox_verified: true,
        status: 'pending',
        review_note: null,
        created_at_ms: 1_766_700_050_000,
        reviewed_at_ms: null,
      },
    ],
  };

  const artifacts = [
    {
      artifact_id: '01JH0000000000000000004001',
      thread_id: '01JH0000000000000000000001',
      turn_id: '01JH0000000000000000000002',
      origin_event_id: '01JH0000000000000000000095',
      title: 'auth-proxy TLS Latency Spike',
      media_type: 'application/vnd.meridian.card+json',
      card_kind: 'incident_card',
      cas_hash: HASH_A,
      raw_bytes: 512,
      metadata_json: '{}',
      created_at_ms: 1_766_700_010_000,
      card: {
        card_type: 'incident_card',
        severity: 'p1',
        title: 'auth-proxy TLS Latency Spike',
        summary: '142 upstream TLS handshake resets detected in prod-core ca-central-1.',
        affected_services: ['auth-proxy', 'api-gateway'],
        sparkline_label: '5xx errors / min',
        sparkline_points: [0.1, 0.2, 1.5, 4.2, 2.8, 0.4],
        log_excerpts: [
          {
            timestamp: '2026-12-26T12:10:01Z',
            level: 'ERROR',
            source: 'victorialogs',
            message: 'ERR_TLS_HANDSHAKE_9481 upstream=idp-east-2 reset_by_peer_with_long_unbroken_trace_id_0123456789abcdef',
          },
        ],
      },
    },
    {
      artifact_id: '01JH0000000000000000004002',
      thread_id: '01JH0000000000000000000001',
      turn_id: '01JH0000000000000000000002',
      origin_event_id: '01JH0000000000000000000096',
      title: 'Tighten TLS handshake timeout',
      media_type: 'application/vnd.meridian.card+json',
      card_kind: 'diff_card',
      cas_hash: HASH_B,
      raw_bytes: 420,
      metadata_json: '{}',
      created_at_ms: 1_766_700_011_000,
      card: {
        card_type: 'diff_card',
        title: 'Tighten TLS handshake timeout',
        file_path: 'services/auth-proxy/src/tls_pool.rs',
        base_ref: 'main',
        head_ref: 'fix/tls-timeout',
        additions: 2,
        deletions: 1,
        hunks: [
          {
            header: '@@ -41,4 +41,5 @@ impl TlsPoolConfig',
            lines: [
              { kind: 'context', old_line: 41, new_line: 41, text: 'pub fn default_timeouts() -> Self {' },
              { kind: 'del', old_line: 42, new_line: null, text: '    handshake_timeout_ms: 60_000,' },
              { kind: 'add', old_line: null, new_line: 42, text: '    handshake_timeout_ms: 15_000,' },
              { kind: 'add', old_line: null, new_line: 43, text: '    keepalive_probe_ms: 5_000,' },
            ],
          },
        ],
      },
    },
    {
      artifact_id: '01JH0000000000000000004003',
      thread_id: '01JH0000000000000000000001',
      turn_id: '01JH0000000000000000000002',
      origin_event_id: '01JH0000000000000000000097',
      title: 'Pod Latency Breakdown',
      media_type: 'application/vnd.meridian.card+json',
      card_kind: 'table_card',
      cas_hash: HASH_C,
      raw_bytes: 380,
      metadata_json: '{}',
      created_at_ms: 1_766_700_012_000,
      card: {
        card_type: 'table_card',
        title: 'Pod Latency Breakdown',
        subtitle: 'prod-core ca-central-1 p99 latency',
        columns: [
          { key: 'pod', label: 'Pod' },
          { key: 'p99', label: 'p99 (ms)', numeric: true },
          { key: 'restarts', label: 'Restarts', numeric: true },
        ],
        rows: [
          ['auth-proxy-7f9b8c', '142.4', '0'],
          ['api-gateway-9c1d4a', '18.2', '1'],
          ['edge-router-3a2b1c', '6.1', '0'],
        ],
        sortable: true,
        filterable: true,
      },
    },
    {
      artifact_id: '01JH0000000000000000004004',
      thread_id: '01JH0000000000000000000001',
      turn_id: '01JH0000000000000000000002',
      origin_event_id: '01JH0000000000000000000098',
      title: 'Mitigation Strategy',
      media_type: 'application/vnd.meridian.card+json',
      card_kind: 'decision_card',
      cas_hash: HASH_D,
      raw_bytes: 460,
      metadata_json: '{}',
      created_at_ms: 1_766_700_013_000,
      card: {
        card_type: 'decision_card',
        title: 'Mitigation Strategy',
        prompt: 'Select how to mitigate the idp-east-2 TLS handshake reset spike:',
        status: 'open',
        selected_option_id: null,
        options: [
          {
            id: 'drain_east2',
            label: 'Shift traffic to ca-central-1 primary',
            summary: 'Drain idp-east-2 upstream pool and keep 15s strict timeout.',
            pros: ['Immediate 5xx drop', 'Zero schema changes'],
            cons: ['+3ms cross-AZ latency'],
            recommended: true,
          },
          {
            id: 'rollback_proxy',
            label: 'Rollback auth-proxy to v2.13.9',
            summary: 'Revert last deployment via Deployer (requires WebAuthn step-up).',
            pros: ['Known-good binary'],
            cons: ['Loses HTTP/3 telemetry'],
            recommended: false,
          },
        ],
      },
    },
    {
      artifact_id: '01JH0000000000000000004005',
      thread_id: '01JH0000000000000000000001',
      turn_id: '01JH0000000000000000000002',
      origin_event_id: '01JH0000000000000000000099',
      title: 'Interactive Telemetry Dashboard',
      media_type: 'text/html',
      card_kind: null,
      cas_hash: HASH_HTML,
      raw_bytes: ADVERSARIAL_SANDBOX_HTML.length,
      metadata_json: '{}',
      created_at_ms: 1_766_700_014_000,
      content: ADVERSARIAL_SANDBOX_HTML,
    },
  ];

  await page.route('**/api/v1/health', async (route) => {
    await route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: JSON.stringify({
        status: 'ok',
        version: '0.4.0',
        primary_harness: 'agy_stream_json',
        available_harnesses: ['agy_stream_json', 'pi_json', 'pi_rpc', 'mock'],
        mcp_read_only: false,
        mcp_server_count: 14,
        pending_approvals: 1,
        webauthn_enrolled: false,
        vapid_public_key: 'BTestVapidPublicKey',
        csrf_token: 'sprint4-csrf',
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
            title: 'Sprint 4 Incident & Artifact Inspection',
            default_tier: 't1_balanced',
            harness_kind: 'agy_stream_json',
            active_turn_id: null,
            last_stream_seq: 6,
            created_at_ms: 1_766_700_000_000,
            updated_at_ms: 1_766_700_014_000,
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
          title: 'Sprint 4 Incident & Artifact Inspection',
          default_tier: 't1_balanced',
          harness_kind: 'agy_stream_json',
          active_turn_id: null,
          last_stream_seq: 6,
          created_at_ms: 1_766_700_000_000,
          updated_at_ms: 1_766_700_014_000,
          archived: false,
        },
        turns: [
          {
            turn_id: '01JH0000000000000000000002',
            thread_id: '01JH0000000000000000000001',
            state: 'completed',
            reason: null,
            started_at_ms: 1_766_700_001_000,
            updated_at_ms: 1_766_700_014_000,
          },
        ],
        messages: [
          {
            message_id: '01JH0000000000000000000003',
            thread_id: '01JH0000000000000000000001',
            turn_id: '01JH0000000000000000000002',
            role: 'user',
            content_text: 'Investigate auth-proxy TLS spike and publish cards + interactive dashboard.',
            harness_kind: null,
            model: null,
            stream_seq: 1,
            created_at_ms: 1_766_700_001_000,
          },
          {
            message_id: '01JH0000000000000000000004',
            thread_id: '01JH0000000000000000000001',
            turn_id: '01JH0000000000000000000002',
            role: 'assistant',
            content_text:
              'Correlated VictoriaLogs and Kubernetes pod telemetry. Published structured Incident, Diff, Table, Decision cards and an isolated HTML/SVG dashboard below.',
            harness_kind: 'agy_stream_json',
            model: 'agy-default',
            stream_seq: 4,
            created_at_ms: 1_766_700_010_000,
          },
        ],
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
        mounted_tools: ['victorialogs.query', 'kubernetes.pods_list'],
        mounted_skills: ['incident-triage'],
        compaction_nodes: [],
        telemetry: {
          prefix_hash_t0: HASH_A,
          prefix_hash_t1: HASH_A,
          prefix_hash_t2: HASH_A,
          tier0_tokens: 610,
          tier1_tokens: 340,
          tier2_tokens: 900,
          tier3_tokens: 180,
          total_input_tokens: 2030,
          cached_input_tokens: 1850,
          cache_hit_ratio_bps: 9113,
          t0_cache_hit: true,
          t1_cache_hit: true,
          t2_cache_hit: true,
        },
        tier0_max_tokens: 2500,
      }),
    });
  });

  await page.route('**/api/v1/artifacts/*/content', async (route) => {
    await route.fulfill({
      status: 200,
      contentType: 'text/html; charset=utf-8',
      headers: {
        'Content-Security-Policy':
          "sandbox allow-scripts; default-src 'none'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; img-src data: blob:; font-src data:; connect-src 'none'; base-uri 'none'; form-action 'none'; frame-ancestors 'self'",
        'X-Frame-Options': 'SAMEORIGIN',
        'X-Content-Type-Options': 'nosniff',
        'Referrer-Policy': 'no-referrer',
        'Cache-Control': 'private, max-age=31536000, immutable',
      },
      body: `<!doctype html><html><head><meta charset="utf-8"></head><body>${ADVERSARIAL_SANDBOX_HTML}</body></html>`,
    });
  });

  await page.route('**/api/v1/artifacts**', async (route) => {
    if (route.request().url().includes('/content')) {
      await route.fallback();
      return;
    }
    await route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: JSON.stringify({ artifacts }),
    });
  });

  await page.route('**/api/v1/provenance/**', async (route) => {
    const url = new URL(route.request().url());
    const targetId = decodeURIComponent(url.pathname.split('/api/v1/provenance/')[1] ?? '');
    state.provenanceRequests.push(targetId);
    await route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: JSON.stringify({
        provenance: {
          target_id: targetId,
          target_kind: 'artifact',
          origin_event_id: '01JH0000000000000000000095',
          trace_id: '01JH0000000000000000000050',
          thread_id: '01JH0000000000000000000001',
          turn_id: '01JH0000000000000000000002',
          root_triggers: [
            {
              event_id: '01JH0000000000000000000080',
              global_seq: 2,
              stream_seq: 1,
              trace_id: '01JH0000000000000000000050',
              thread_id: '01JH0000000000000000000001',
              occurred_at_ms: 1_766_700_001_000,
              actor_label: 'user:desktop',
              kind: 'user_message_received',
              category: 'root_trigger',
              summary: 'User prompt: Investigate auth-proxy TLS spike',
              causal_parents: [],
              cas_hashes: [],
              hop_distance: 3,
            },
          ],
          timeline: [
            {
              event_id: '01JH0000000000000000000080',
              global_seq: 2,
              stream_seq: 1,
              trace_id: '01JH0000000000000000000050',
              thread_id: '01JH0000000000000000000001',
              occurred_at_ms: 1_766_700_001_000,
              actor_label: 'user:desktop',
              kind: 'user_message_received',
              category: 'root_trigger',
              summary: 'User prompt: Investigate auth-proxy TLS spike',
              causal_parents: [],
              cas_hashes: [],
              hop_distance: 3,
            },
            {
              event_id: '01JH0000000000000000000088',
              global_seq: 4,
              stream_seq: 3,
              trace_id: '01JH0000000000000000000050',
              thread_id: '01JH0000000000000000000001',
              occurred_at_ms: 1_766_700_005_000,
              actor_label: 'orchestrator',
              kind: 'tool_call_transition',
              category: 'mcp_evidence',
              summary: 'Tool victorialogs.query -> succeeded — 142 TLS resets',
              causal_parents: ['01JH0000000000000000000080'],
              cas_hashes: [HASH_A],
              hop_distance: 1,
            },
            {
              event_id: '01JH0000000000000000000095',
              global_seq: 6,
              stream_seq: 5,
              trace_id: '01JH0000000000000000000050',
              thread_id: '01JH0000000000000000000001',
              occurred_at_ms: 1_766_700_010_000,
              actor_label: 'orchestrator',
              kind: 'artifact_published',
              category: 'artifact',
              summary: 'Artifact published: auth-proxy TLS Latency Spike',
              causal_parents: ['01JH0000000000000000000088'],
              cas_hashes: [HASH_A],
              hop_distance: 0,
            },
          ],
          edges: [
            {
              parent_event_id: '01JH0000000000000000000080',
              child_event_id: '01JH0000000000000000000088',
            },
            {
              parent_event_id: '01JH0000000000000000000088',
              child_event_id: '01JH0000000000000000000095',
            },
          ],
          mcp_evidence: [
            {
              event_id: '01JH0000000000000000000088',
              call_id: '01JH0000000000000000000077',
              server: 'victorialogs',
              tool: 'query',
              capability_class: 'r2_read_external',
              output_cas_hash: HASH_A,
              output_preview: '142 TLS handshake resets in prod-core',
              occurred_at_ms: 1_766_700_005_000,
            },
          ],
          memory_claims: [
            {
              event_id: '01JH0000000000000000000081',
              claim_id: '01JH0000000000000000000501',
              entity_name: 'prod-core',
              predicate: 'primary_region',
              content_text: 'prod-core primary region is ca-central-1',
              source_kind: 'user_asserted',
              occurred_at_ms: 1_766_700_002_000,
            },
          ],
          compaction_pointers: [
            {
              event_id: '01JH0000000000000000000079',
              compaction_id: '01JH0000000000000000000301',
              span_start_seq: 1,
              span_end_seq: 18,
              summary_cas_hash: HASH_B,
              tokens_before: 12000,
              tokens_after: 3100,
              pointer_count: 14,
              occurred_at_ms: 1_766_699_000_000,
            },
          ],
          outbox_records: [
            {
              event_id: '01JH0000000000000000000090',
              intent_id: '01JH0000000000000000000101',
              server: 'slack',
              tool_name: 'conversations_add_message',
              approval_state: 'pending_review',
              outbox_state: 'staged',
              payload_blake3: HASH_C,
              revision: 1,
              remote_ref: null,
              occurred_at_ms: 1_766_700_008_000,
            },
          ],
          artifacts: [
            {
              event_id: '01JH0000000000000000000095',
              artifact_id: '01JH0000000000000000004001',
              title: 'auth-proxy TLS Latency Spike',
              media_type: 'application/vnd.meridian.card+json',
              card_kind: 'incident_card',
              cas_hash: HASH_A,
              occurred_at_ms: 1_766_700_010_000,
            },
          ],
          max_hops: 64,
          truncated: false,
        },
      }),
    });
  });

  await page.route('**/api/v1/feedback**', async (route) => {
    if (route.request().method() === 'POST') {
      const body = (route.request().postDataJSON() ?? {}) as Record<string, unknown>;
      state.feedbackRecorded.push(body);
      await route.fulfill({
        status: 201,
        contentType: 'application/json',
        body: JSON.stringify({
          feedback: {
            feedback_id: `01JH000000000000000000700${state.feedbackRecorded.length}`,
            event_id: '01JH0000000000000000007999',
            target_event_id: null,
            target_id: body.target_id,
            thread_id: body.thread_id ?? null,
            turn_id: body.turn_id ?? null,
            signal: body.signal,
            tag: body.tag ?? null,
            note: body.note ?? null,
            created_at_ms: Date.now(),
          },
        }),
      });
      return;
    }
    await route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: JSON.stringify({ feedback: state.feedbackRecorded }),
    });
  });

  await page.route('**/api/v1/reflector/proposals', async (route) => {
    await route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: JSON.stringify({
        proposals: state.reflectorProposals,
        pending_count: state.reflectorProposals.filter((p) => p.status === 'pending').length,
      }),
    });
  });

  await page.route('**/api/v1/reflector/run', async (route) => {
    await route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: JSON.stringify({
        report: {
          feedback_analyzed: Math.max(1, state.feedbackRecorded.length),
          negative_signals_clustered: 1,
          baseline_eval_passed: true,
          baseline_pass_bps: 9857,
          rejected_unsafe_candidates: 0,
        },
        staged_proposals: state.reflectorProposals,
      }),
    });
  });

  await page.route('**/api/v1/reflector/proposals/*/promote', async (route) => {
    const id = route.request().url().split('/').slice(-2)[0];
    state.promotedIds.push(id);
    const prop = state.reflectorProposals.find((p) => p.proposal_id === id);
    if (prop) prop.status = 'promoted';
    await route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: JSON.stringify({
        proposal: prop,
        written_skill_path: '/tmp/skills/incident-triage.md',
      }),
    });
  });

  await page.route('**/api/v1/reflector/proposals/*/dismiss', async (route) => {
    const id = route.request().url().split('/').slice(-2)[0];
    state.dismissedIds.push(id);
    const prop = state.reflectorProposals.find((p) => p.proposal_id === id);
    if (prop) prop.status = 'dismissed';
    await route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: JSON.stringify({ proposal: prop }),
    });
  });

  await page.route('**/api/v1/approvals', async (route) => {
    await route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: JSON.stringify({
        approvals: [
          {
            intent_id: '01JH0000000000000000000101',
            idempotency_key_hex: HASH_C,
            thread_id: '01JH0000000000000000000001',
            turn_id: '01JH0000000000000000000002',
            call_id: '01JH0000000000000000000006',
            origin_event_id: '01JH0000000000000000000090',
            server: 'slack',
            tool_name: 'conversations_add_message',
            revision: 1,
            payload_blake3: HASH_C,
            payload_json: JSON.stringify({ channel: '#ops-updates', text: 'Investigating TLS spike.' }),
            payload_cas_hash: HASH_C,
            preview_json: '{}',
            preview_card_cas_hash: HASH_C,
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
            created_at_ms: 1_766_700_008_000,
            updated_at_ms: 1_766_700_008_000,
          },
        ],
        pending_count: 1,
        leases: [],
      }),
    });
  });

  await page.route('**/api/v1/work', async (route) => {
    await route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: JSON.stringify({
        nodes: [
          {
            node_id: '01JH0000000000000000000201',
            turn_id: '01JH0000000000000000000002',
            parent_node_id: null,
            depth: 1,
            priority: 100,
            group_id: 'triage',
            node_kind: { kind: 'subagent', harness: 'agy_stream_json', objective: 'Correlate TLS resets' },
            state: 'running',
            outcome_state: null,
            speculative: false,
            promoted: false,
            require_verification: true,
            revision_count: 0,
            budget_lease: {
              max_input_tokens: 100000,
              max_output_tokens: 16000,
              max_cost_microdollars: 1_000_000,
              max_wall_clock_ms: 180000,
              max_tool_calls: 10,
              max_recursion_depth: 2,
              max_concurrent_workers: 2,
            },
            budget_spent: {
              input_tokens: 5000,
              output_tokens: 800,
              cached_input_tokens: 3000,
              cost_microdollars: 50_000,
              elapsed_wall_clock_ms: 1200,
              tool_calls: 2,
              reserved_input_tokens: 0,
              reserved_output_tokens: 0,
              reserved_cost_microdollars: 0,
              reserved_tool_calls: 0,
            },
            worker_epoch: '01JH0000000000000000000301',
            worker_pgid: 42100,
            output_cas_hash: null,
            output_preview: 'Found 142 TLS resets',
            error_text: null,
            steering_directives: [],
            updated_at_ms: 1_766_700_009_000,
          },
        ],
        edges: [],
        critic_verdicts: [],
        turns: [
          {
            turn_id: '01JH0000000000000000000002',
            thread_id: '01JH0000000000000000000001',
            state: 'waiting_workers',
            reason: null,
            started_at_ms: 1_766_700_001_000,
            updated_at_ms: 1_766_700_009_000,
          },
        ],
        limits: {
          global_llm_slots: 8,
          interactive_reserved_llm_slots: 2,
          available_shared_llm: 6,
          available_interactive_reserve: 2,
          global_subprocess_slots: 4,
          available_subprocesses: 3,
          per_mcp_server_slots: 4,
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

  await page.route('**/api/v1/memory/graph**', async (route) => {
    await route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: JSON.stringify({
        as_of_valid_ms: 1_766_700_050_000,
        as_of_tx_ms: 1_766_700_050_000,
        snapshot: {
          entities: [
            {
              entity_id: '01JH0000000000000000000601',
              kind: 'service',
              canonical_name: 'prod-core',
              aliases: [],
              merged_into_id: null,
              created_at_ms: 1_766_700_000_000,
            },
          ],
          claims: [
            {
              claim_id: '01JH0000000000000000000501',
              entity_id: '01JH0000000000000000000601',
              entity_name: 'prod-core',
              entity_kind: 'service',
              predicate: 'primary_region',
              content_text: 'prod-core primary region is ca-central-1',
              source_kind: 'user_asserted',
              source_event_id: '01JH0000000000000000000081',
              supersedes_claim_id: null,
              confidence_bps: 9800,
              salience: 1.0,
              decay_lambda: 0.008,
              pinned: true,
              access_count: 3,
              last_accessed_ms: 1_766_700_002_000,
              valid_from_ms: 1_766_700_000_000,
              valid_to_ms: null,
              tx_from_ms: 1_766_700_000_000,
              tx_to_ms: null,
            },
          ],
          edges: [],
          episodes: [],
          embedder_backend: 'deterministic-local-768',
          indexed_vectors: 1,
        },
      }),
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

  await page.route('**/api/v1/stream**', async (route) => {
    await route.fulfill({
      status: 200,
      contentType: 'text/event-stream',
      body: 'data: {"kind":"ping"}\n\n',
    });
  });

  return state;
}

test('Sprint 4 desktop split-pane (1440x900): 4 native cards, sandboxed ArtifactFrame escape proof, Provenance timeline, Feedback & Reflector', async ({
  page,
}) => {
  await page.setViewportSize({ width: 1440, height: 900 });
  const mockState = await setupSprint4Mocks(page);
  await page.goto('/');

  // Desktop (>= 640px) keeps inline header actions visible and hides mobile overflow menu trigger
  await expect(page.getByTestId('header-overflow-btn')).toBeHidden();
  await expect(page.getByTestId('header-mcp-btn')).toBeVisible();
  await expect(page.getByTestId('header-new-thread-btn')).toBeVisible();

  // 1. All 4 native structured cards render cleanly inline in Chat with zero overflow
  await expect(page.getByTestId('card-incident')).toBeVisible();
  await expect(page.getByTestId('incident-sparkline')).toBeVisible();
  await expect(page.getByTestId('card-diff')).toBeVisible();
  await expect(page.getByTestId('card-table')).toBeVisible();
  await expect(page.getByTestId('card-decision')).toBeVisible();
  await assertZeroHorizontalOverflow(page);

  // Interactive TableCard sorting & >= 16px filter input
  const tableFilter = page.getByTestId('table-card-filter');
  const filterFs = await tableFilter.evaluate((el) => parseFloat(getComputedStyle(el).fontSize));
  expect(filterFs).toBeGreaterThanOrEqual(16);
  await tableFilter.fill('auth-proxy');
  await expect(page.getByTestId('card-table')).toContainText('Showing 1 of 3 rows');
  await tableFilter.fill('');
  await page.getByTestId('table-sort-col-1').click();

  // Interactive DecisionCard 1-tap selection
  await page.getByTestId('decision-select-drain_east2').click();
  await expect(page.getByTestId('decision-select-drain_east2')).toContainText('Selected ✓');

  // 2. Sandboxed ArtifactFrame active escape assertions (sandbox="allow-scripts", NO allow-same-origin)
  const iframeEl = page.getByTestId('artifact-sandbox-iframe').first();
  await expect(iframeEl).toBeVisible();
  const sandboxAttr = await iframeEl.getAttribute('sandbox');
  expect(sandboxAttr).toBe('allow-scripts');
  expect(sandboxAttr).not.toContain('allow-same-origin');

  const frame = page.frameLocator('[data-testid="artifact-sandbox-iframe"]').first();
  await expect(frame.locator('#interactive-btn')).toBeVisible();
  await frame.locator('#interactive-btn').click();
  await expect(frame.locator('#interactive-btn')).toHaveText('Clicks: 1');

  await expect(frame.locator('#sandbox-probe')).toContainText('"scriptRan":true');
  const probeRaw = await frame.locator('#sandbox-probe').textContent();
  const probe = JSON.parse(probeRaw ?? '{}') as Record<string, unknown>;
  expect(probe.scriptRan).toBe(true);
  expect(probe.origin).toBe('null');
  expect(probe.parentDomBlocked).toBe(true);
  expect(probe.cookieBlocked).toBe(true);
  expect(probe.localStorageBlocked).toBe(true);
  expect(probe.apiFetchBlocked).toBe(true);

  // 3. Desktop Split-Pane Inspector Drawer renders side-by-side next to chat column
  await page.getByTestId('inspector-toggle-btn').click();
  const drawer = page.getByTestId('inspector-drawer');
  await expect(drawer).toBeVisible();
  const chatColBox = await page.locator('.chat-column').boundingBox();
  const drawerBox = await drawer.boundingBox();
  expect(chatColBox).not.toBeNull();
  expect(drawerBox).not.toBeNull();
  // Split-pane: drawer sits strictly to the right of chat-column without overlapping or overflowing 1440px
  expect(drawerBox!.x).toBeGreaterThanOrEqual(chatColBox!.x + chatColBox!.width - 1);
  expect(drawerBox!.x + drawerBox!.width).toBeLessThanOrEqual(1441);
  await assertZeroHorizontalOverflow(page);

  // 4. Interactive Provenance Timeline from Chat -> Artifact -> Inbox -> Work -> Atlas
  await page.getByTestId('message-provenance-btn').first().click();
  await expect(page.getByTestId('provenance-timeline')).toBeVisible();
  await expect(page.getByTestId('provenance-root-trigger')).toBeVisible();
  await expect(page.getByTestId('provenance-mcp-evidence')).toBeVisible();
  await expect(page.getByTestId('provenance-timeline-node')).toHaveCount(3);
  // Expand timeline node to inspect event_id & CAS hashes
  await page.getByTestId('provenance-timeline-node').nth(1).locator('button').click();
  await expect(page.getByTestId('provenance-timeline')).toContainText('event_id:');
  await assertZeroHorizontalOverflow(page);

  // 5. FeedbackSignal UI (thumbs down + tag + >=16px note -> POST /api/v1/feedback)
  await page.getByTestId('feedback-thumbs-down').first().click();
  await expect(page.getByTestId('feedback-note-form')).toBeVisible();
  const fbNote = page.getByTestId('feedback-note-input');
  const fbNoteFs = await fbNote.evaluate((el) => parseFloat(getComputedStyle(el).fontSize));
  expect(fbNoteFs).toBeGreaterThanOrEqual(16);
  await page.getByTestId('feedback-tag-select').selectOption('victorialogs');
  await fbNote.fill('Always filter VictoriaLogs by namespace=prod first');
  await page.getByTestId('feedback-submit-btn').click();
  await expect(page.getByTestId('feedback-status')).toContainText('Weekly Reflector');
  expect(mockState.feedbackRecorded.length).toBe(1);
  expect(mockState.feedbackRecorded[0]).toMatchObject({
    signal: 'thumbs_down',
    tag: 'victorialogs',
  });

  // 6. Inbox Reflector Proposals + Approval Provenance
  await page.getByTestId('sidebar-tab-inbox').click();
  await expect(page.getByTestId('reflector-proposals-section')).toBeVisible();
  await expect(page.getByTestId('reflector-proposal-card')).toHaveCount(1);
  await page.getByTestId('run-reflector-btn').click();
  await expect(page.getByTestId('inbox-feedback')).toContainText('Weekly Reflector analyzed');
  await page.getByTestId('reflector-promote-btn').first().click();
  await expect(page.getByTestId('inbox-feedback')).toContainText('Promoted skill refinement');
  expect(mockState.promotedIds).toContain('01JH0000000000000000009001');

  await page.getByTestId('approval-provenance-btn').first().click();
  await expect(page.getByTestId('provenance-timeline')).toBeVisible();
  expect(mockState.provenanceRequests).toContain('01JH0000000000000000000101');

  // 7. Work node Provenance
  await page.getByTestId('sidebar-tab-work').click();
  await page.getByTestId('worker-provenance-button').first().click();
  expect(mockState.provenanceRequests).toContain('01JH0000000000000000000201');

  // 8. Atlas memory claim Provenance
  await page.getByTestId('sidebar-tab-atlas').click();
  await page.getByTestId('claim-provenance-btn').first().click();
  expect(mockState.provenanceRequests).toContain('01JH0000000000000000000501');
  await assertZeroHorizontalOverflow(page);
});

test('Sprint 4 mobile (390x844): native cards, ArtifactFrame sandbox, mobile sheet drawer, deep-link MQA-14, and zero overflow', async ({
  page,
}) => {
  await page.setViewportSize({ width: 390, height: 844 });
  await setupSprint4Mocks(page);

  // MQA-14: Deep-link directly to an approval card (/inbox/approval/<id>)
  await page.goto('/inbox/approval/01JH0000000000000000000101');
  await expect(page.getByTestId('inbox-view')).toBeVisible();
  await expect(page.getByTestId('reflector-proposals-section')).toBeVisible();
  await assertZeroHorizontalOverflow(page);

  // Switch to Chat on mobile (390x844) and verify all 4 native cards + sandboxed iframe fit cleanly
  await page.getByTestId('tab-chat').click();
  await expect(page.getByTestId('card-incident')).toBeVisible();
  await expect(page.getByTestId('card-diff')).toBeVisible();
  await expect(page.getByTestId('card-table')).toBeVisible();
  await expect(page.getByTestId('card-decision')).toBeVisible();
  await expect(page.getByTestId('artifact-sandbox-iframe').first()).toBeVisible();
  await assertZeroHorizontalOverflow(page);

  // Verify Apple HIG >= 44x44 touch targets on FeedbackBar, Inspector, and mobile overflow button (MQA-10)
  for (const tid of [
    'inspector-toggle-btn',
    'header-overflow-btn',
    'feedback-thumbs-up',
    'feedback-thumbs-down',
    'message-provenance-btn',
  ]) {
    const box = await page.getByTestId(tid).first().boundingBox();
    expect(box, `missing box for ${tid}`).not.toBeNull();
    expect(box!.width).toBeGreaterThanOrEqual(44);
    expect(box!.height).toBeGreaterThanOrEqual(44);
  }

  // Secondary header actions collapse into overflow menu on narrow mobile (< 640px)
  await expect(page.getByTestId('header-mcp-btn')).toBeHidden();
  await expect(page.getByTestId('header-new-thread-btn')).toBeHidden();

  // Verify .app-header title remains readable (>= 120px wide, primary prefix unclipped, zero overflow)
  // across Chat, Inbox, Work, and Atlas at 390x844
  for (const { tabId, expectedPrefix } of [
    { tabId: 'tab-chat', expectedPrefix: 'Sprint 4' },
    { tabId: 'tab-inbox', expectedPrefix: 'Inbox' },
    { tabId: 'tab-work', expectedPrefix: 'Work' },
    { tabId: 'tab-atlas', expectedPrefix: 'Atlas' },
  ] as const) {
    await page.getByTestId(tabId).click();
    const titleEl = page.getByTestId('header-title');
    await expect(titleEl).toBeVisible();
    await expect(titleEl).toContainText(expectedPrefix);

    const titleMetrics = await titleEl.evaluate((el, prefix) => {
      const rect = el.getBoundingClientRect();
      const style = getComputedStyle(el);
      const canvas = document.createElement('canvas');
      const ctx = canvas.getContext('2d');
      let prefixWidth = 0;
      if (ctx) {
        ctx.font = `${style.fontWeight} ${style.fontSize} ${style.fontFamily}`;
        prefixWidth = ctx.measureText(prefix).width;
      }
      return {
        width: rect.width,
        clientWidth: el.clientWidth,
        prefixWidth,
        scrollWidth: document.documentElement.scrollWidth,
        innerWidth: window.innerWidth,
      };
    }, expectedPrefix);

    expect(
      titleMetrics.width,
      `${tabId} header title too narrow at 390px: ${titleMetrics.width}px`,
    ).toBeGreaterThanOrEqual(120);
    expect(titleMetrics.clientWidth).toBeGreaterThanOrEqual(120);
    expect(
      titleMetrics.clientWidth,
      `${tabId} header title (${titleMetrics.clientWidth}px) clips prefix "${expectedPrefix}" (${titleMetrics.prefixWidth}px)`,
    ).toBeGreaterThan(titleMetrics.prefixWidth + 16);
    expect(titleMetrics.scrollWidth).toBe(titleMetrics.innerWidth);
  }

  // Verify mobile overflow menu exposes Refresh on non-Chat tabs and Harness/MCP/New thread on Chat with >=44px targets
  await page.getByTestId('tab-inbox').click();
  await page.getByTestId('header-overflow-btn').click();
  await expect(page.getByTestId('header-overflow-menu')).toBeVisible();
  await expect(page.getByTestId('mobile-header-refresh-btn')).toBeVisible();
  await assertZeroHorizontalOverflow(page);
  await page.getByTestId('header-overflow-backdrop').click();
  await expect(page.getByTestId('header-overflow-menu')).toBeHidden();

  await page.getByTestId('tab-chat').click();
  await page.getByTestId('header-overflow-btn').click();
  await expect(page.getByTestId('mobile-harness-select')).toBeVisible();
  for (const tid of [
    'mobile-harness-select',
    'mobile-header-mcp-btn',
    'mobile-header-new-thread-btn',
  ] as const) {
    const b = await page.getByTestId(tid).boundingBox();
    expect(b).not.toBeNull();
    expect(b!.height).toBeGreaterThanOrEqual(44);
  }
  await assertZeroHorizontalOverflow(page);
  await page.getByTestId('header-overflow-backdrop').click();
  await expect(page.getByTestId('header-overflow-menu')).toBeHidden();

  // Open mobile full-screen Inspector Drawer sheet and verify zero clipping/overflow
  await page.getByTestId('inspector-toggle-btn').click();
  const drawer = page.getByTestId('inspector-drawer');
  await expect(drawer).toBeVisible();
  const drawerBox = await drawer.boundingBox();
  const closeBox = await page.getByTestId('inspector-close-btn').boundingBox();
  expect(drawerBox).not.toBeNull();
  expect(closeBox).not.toBeNull();
  expect(closeBox!.x + closeBox!.width).toBeLessThanOrEqual(drawerBox!.x + drawerBox!.width + 0.5);
  expect(closeBox!.height).toBeGreaterThanOrEqual(44);
  await assertZeroHorizontalOverflow(page);

  // Switch to Provenance tab inside mobile sheet
  await page.getByTestId('inspector-tab-provenance').click();
  await expect(page.getByTestId('provenance-timeline')).toBeVisible();
  await assertZeroHorizontalOverflow(page);

  await page.getByTestId('inspector-close-btn').click();
  await expect(drawer).toBeHidden();
});

test('MQA-08 / MQA-12 / MQA-15 / MQA-16: smart auto-scroll pause, live Stop/Steer controls, reconnecting indicator, and rapid streaming stability', async ({
  page,
}) => {
  await page.setViewportSize({ width: 390, height: 844 });
  await setupSprint4Mocks(page);

  let stopCalled = false;
  await page.route('**/api/v1/threads/*/stop', async (route) => {
    stopCalled = true;
    await route.fulfill({ status: 200, contentType: 'application/json', body: '{"ok":true}' });
  });

  // Stream a rapid 100-chunk burst (MQA-16) and keep turn running so Stop & Steer appear (MQA-12)
  await page.unroute('**/api/v1/stream**');
  await page.route('**/api/v1/stream**', async (route) => {
    const frames: string[] = [
      `data: ${JSON.stringify({
        kind: 'turn_state',
        global_seq: 10,
        thread_id: '01JH0000000000000000000001',
        turn_id: '01JH0000000000000000000099',
        state: 'running',
      })}`,
    ];
    for (let i = 0; i < 60; i++) {
      frames.push(
        `data: ${JSON.stringify({
          kind: 'delta',
          thread_id: '01JH0000000000000000000001',
          turn_id: '01JH0000000000000000000099',
          delta: `chunk-${i} diagnostic line with latency metrics and pod telemetry\n`,
        })}`,
      );
    }
    await route.fulfill({
      status: 200,
      contentType: 'text/event-stream',
      body: `${frames.join('\n\n')}\n\n`,
    });
  });

  await page.goto('/');
  await expect(page.getByTestId('stop-button')).toBeVisible();
  await expect(page.getByText('chunk-59 diagnostic line')).toBeVisible();
  await assertZeroHorizontalOverflow(page);

  // MQA-08: Scrolling up > 36px pauses auto-scroll and shows "Jump to bottom ↓"
  const scroller = page.getByTestId('message-scroll');
  await scroller.evaluate((el) => {
    el.scrollTop = 0;
    el.dispatchEvent(new Event('scroll'));
  });
  await expect(page.getByRole('button', { name: /Jump to bottom/ })).toBeVisible();

  // MQA-12: Typing while streaming reveals Steer & Preempt buttons and Stop works cleanly
  const composer = page.getByTestId('composer-input');
  await composer.fill('Focus on ca-central-1 only');
  await expect(page.getByTestId('steer-button')).toBeVisible();
  await expect(page.getByTestId('preempt-button')).toBeVisible();
  await page.getByTestId('stop-button').click();
  expect(stopCalled).toBe(true);
});
