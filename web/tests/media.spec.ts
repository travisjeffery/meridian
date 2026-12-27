import { expect, test, type Locator, type Page } from '@playwright/test';

type PlaywrightBuffer = Exclude<
  Parameters<Locator['setInputFiles']>[0],
  string | readonly string[] | readonly unknown[]
> extends { buffer: infer B }
  ? B
  : Uint8Array;

function toPlaywrightBuffer(bytes: Uint8Array): PlaywrightBuffer {
  const ctor = (globalThis as unknown as { Buffer?: { from(b: Uint8Array): PlaywrightBuffer } })
    .Buffer;
  return ctor ? ctor.from(bytes) : (bytes as unknown as PlaywrightBuffer);
}

// Valid 1x1 transparent PNG
const TINY_PNG_BASE64 =
  'iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNkYAAAAAYAAjCB0C8AAAAASUVORK5CYII=';

function decodeBase64(b64: string): Uint8Array {
  const raw = atob(b64);
  const out = new Uint8Array(raw.length);
  for (let i = 0; i < raw.length; i++) out[i] = raw.charCodeAt(i);
  return out;
}

const TINY_PNG_U8 = decodeBase64(TINY_PNG_BASE64);
const TINY_PNG_BYTES = toPlaywrightBuffer(TINY_PNG_U8);

// Valid 44-byte PCM WAV header + 160 silent samples
function makeTinyWav(): Uint8Array {
  const dataSize = 320;
  const out = new Uint8Array(44 + dataSize);
  const view = new DataView(out.buffer);
  const writeAscii = (offset: number, s: string) => {
    for (let i = 0; i < s.length; i++) out[offset + i] = s.charCodeAt(i);
  };
  writeAscii(0, 'RIFF');
  view.setUint32(4, 36 + dataSize, true);
  writeAscii(8, 'WAVE');
  writeAscii(12, 'fmt ');
  view.setUint32(16, 16, true);
  view.setUint16(20, 1, true);
  view.setUint16(22, 1, true);
  view.setUint32(24, 16000, true);
  view.setUint32(28, 32000, true);
  view.setUint16(32, 2, true);
  view.setUint16(34, 16, true);
  writeAscii(36, 'data');
  view.setUint32(40, dataSize, true);
  return out;
}

const TINY_WAV_U8 = makeTinyWav();
const TINY_WAV_BYTES = toPlaywrightBuffer(TINY_WAV_U8);

interface MediaMockState {
  messages: Array<Record<string, unknown>>;
  lastPostMessageBody: Record<string, unknown> | null;
  uploadCount: number;
  voiceCount: number;
  ttsCount: number;
  ttsShouldFail503: boolean;
  sttUnavailable: boolean;
}

async function installFakeMediaRecorder(page: Page) {
  await page.addInitScript(() => {
    const state = { trackStoppedCount: 0, negotiatedMime: '' };
    (window as unknown as Record<string, unknown>).__voiceMockState = state;

    const fakeTrack = {
      kind: 'audio',
      stop() {
        state.trackStoppedCount += 1;
      },
    };
    const fakeStream = {
      getTracks() {
        return [fakeTrack];
      },
    };

    Object.defineProperty(navigator, 'mediaDevices', {
      configurable: true,
      value: {
        async getUserMedia() {
          return fakeStream;
        },
      },
    });

    class FakeMediaRecorder {
      mimeType: string;
      state: 'inactive' | 'recording' = 'inactive';
      ondataavailable: ((ev: { data: Blob }) => void) | null = null;
      onstop: (() => void) | null = null;
      onerror: ((ev: Event) => void) | null = null;

      static isTypeSupported(mime: string) {
        return mime === 'audio/webm;codecs=opus' || mime === 'audio/webm' || mime === 'audio/mp4';
      }

      constructor(_stream: unknown, opts?: { mimeType?: string }) {
        this.mimeType = opts?.mimeType ?? 'audio/webm;codecs=opus';
        state.negotiatedMime = this.mimeType;
      }

      start() {
        this.state = 'recording';
      }

      stop() {
        if (this.state === 'inactive') return;
        this.state = 'inactive';
        const data = new Blob([new Uint8Array([0x1a, 0x45, 0xdf, 0xa3, 0x01, 0x02, 0x03])], {
          type: this.mimeType,
        });
        if (this.ondataavailable) {
          this.ondataavailable({ data });
        }
        if (this.onstop) {
          this.onstop();
        }
      }
    }

    (window as unknown as Record<string, unknown>).MediaRecorder = FakeMediaRecorder;
  });
}

async function mockMediaApp(page: Page): Promise<MediaMockState> {
  const threadId = '01JH0000000000000000000010';
  const mockState: MediaMockState = {
    lastPostMessageBody: null,
    uploadCount: 0,
    voiceCount: 0,
    ttsCount: 0,
    ttsShouldFail503: false,
    sttUnavailable: false,
    messages: [
      {
        message_id: '01JH0000000000000000000011',
        thread_id: threadId,
        turn_id: '01JH0000000000000000000012',
        role: 'assistant',
        content_text: 'Ready to inspect photos and voice memos.',
        harness_kind: 'mock',
        model: 'meridian-mock-v1',
        stream_seq: 1,
        created_at_ms: 1_766_700_000_000,
        attachments: [],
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
        primary_harness: 'mock',
        available_harnesses: ['agy_stream_json', 'pi_json', 'mock'],
        mcp_read_only: false,
        mcp_server_count: 14,
        pending_approvals: 0,
        webauthn_enrolled: false,
        vapid_public_key: 'BTestKey',
        csrf_token: 'test-csrf-token',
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
            thread_id: threadId,
            title: 'Photos & Voice Thread',
            default_tier: 't1_balanced',
            harness_kind: 'mock',
            active_turn_id: null,
            last_stream_seq: mockState.messages.length,
            created_at_ms: 1_766_700_000_000,
            updated_at_ms: 1_766_700_000_500,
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
          title: 'Photos & Voice Thread',
          default_tier: 't1_balanced',
          harness_kind: 'mock',
          active_turn_id: null,
          last_stream_seq: mockState.messages.length,
          created_at_ms: 1_766_700_000_000,
          updated_at_ms: 1_766_700_000_500,
          archived: false,
        },
        turns: [],
        messages: mockState.messages,
        tool_calls: [],
      }),
    });
  });

  await page.route(`**/api/v1/threads/${threadId}/messages`, async (route) => {
    const body = (route.request().postDataJSON() ?? {}) as {
      text?: string;
      media_ids?: string[];
    };
    mockState.lastPostMessageBody = body as Record<string, unknown>;
    const turnId = `01JH00000000000000000090${mockState.messages.length}`;
    const attachments = (body.media_ids ?? []).map((id) =>
      id.startsWith('01VOICE')
        ? {
            media_id: id,
            kind: 'audio_in',
            mime_type: 'audio/wav',
            url: `/api/v1/media/${id}`,
            byte_size: TINY_WAV_BYTES.length,
            duration_ms: 2000,
            transcript: mockState.sttUnavailable ? null : body.text,
            transcript_status: mockState.sttUnavailable ? 'unavailable' : 'ok',
            transcript_error: mockState.sttUnavailable
              ? 'no STT engine configured; install whisper-cli or set [media.stt] endpoint'
              : null,
          }
        : {
            media_id: id,
            kind: 'image',
            mime_type: 'image/png',
            url: `/api/v1/media/${id}`,
            byte_size: TINY_PNG_BYTES.length,
          },
    );
    mockState.messages = [
      ...mockState.messages,
      {
        message_id: `01JH00000000000000000080${mockState.messages.length}`,
        thread_id: threadId,
        turn_id: turnId,
        role: 'user',
        content_text: body.text ?? '',
        harness_kind: null,
        model: null,
        stream_seq: mockState.messages.length + 1,
        created_at_ms: Date.now(),
        attachments,
      },
    ];
    await route.fulfill({
      status: 202,
      contentType: 'application/json',
      body: JSON.stringify({ thread_id: threadId, turn_id: turnId }),
    });
  });

  await page.route('**/api/v1/media/upload', async (route) => {
    mockState.uploadCount += 1;
    const mediaId = `01PHOTO000000000000000000${mockState.uploadCount}`;
    await route.fulfill({
      status: 201,
      contentType: 'application/json',
      body: JSON.stringify({
        media_id: mediaId,
        kind: 'image',
        mime_type: 'image/png',
        url: `/api/v1/media/${mediaId}`,
        byte_size: TINY_PNG_BYTES.length,
        created_at_ms: Date.now(),
      }),
    });
  });

  await page.route('**/api/v1/media/voice', async (route) => {
    mockState.voiceCount += 1;
    const mediaId = `01VOICE000000000000000000${mockState.voiceCount}`;
    if (mockState.sttUnavailable) {
      await route.fulfill({
        status: 201,
        contentType: 'application/json',
        body: JSON.stringify({
          media_id: mediaId,
          kind: 'audio_in',
          mime_type: 'audio/wav',
          url: `/api/v1/media/${mediaId}`,
          byte_size: TINY_WAV_BYTES.length,
          duration_ms: 2000,
          transcript: null,
          transcript_status: 'unavailable',
          transcript_error:
            'no STT engine configured; install whisper-cli or set [media.stt] endpoint',
          error: 'stt_unavailable',
          detail: 'no STT engine configured; install whisper-cli or set [media.stt] endpoint',
        }),
      });
      return;
    }
    await route.fulfill({
      status: 201,
      contentType: 'application/json',
      body: JSON.stringify({
        media_id: mediaId,
        kind: 'audio_in',
        mime_type: 'audio/wav',
        url: `/api/v1/media/${mediaId}`,
        byte_size: TINY_WAV_BYTES.length,
        duration_ms: 2000,
        transcript: 'Check cluster memory usage',
        transcript_status: 'ok',
      }),
    });
  });

  await page.route('**/api/v1/media/tts', async (route) => {
    mockState.ttsCount += 1;
    if (mockState.ttsShouldFail503) {
      await route.fulfill({
        status: 503,
        contentType: 'application/json',
        body: JSON.stringify({
          error: 'tts_unavailable',
          detail: 'no TTS engine configured; install piper or set [media.tts] endpoint',
        }),
      });
      return;
    }
    const mediaId = `01TTS00000000000000000000${mockState.ttsCount}`;
    await route.fulfill({
      status: 201,
      contentType: 'application/json',
      body: JSON.stringify({
        media_id: mediaId,
        kind: 'audio_out',
        mime_type: 'audio/wav',
        url: `/api/v1/media/${mediaId}`,
        byte_size: TINY_WAV_BYTES.length,
        duration_ms: 1500,
        cached: false,
      }),
    });
  });

  await page.route('**/api/v1/media/01*', async (route) => {
    const url = route.request().url();
    if (url.includes('01PHOTO')) {
      await route.fulfill({
        status: 200,
        contentType: 'image/png',
        headers: { 'Accept-Ranges': 'bytes', 'X-Content-Type-Options': 'nosniff' },
        body: TINY_PNG_BYTES,
      });
    } else {
      await route.fulfill({
        status: 200,
        contentType: 'audio/wav',
        headers: { 'Accept-Ranges': 'bytes', 'X-Content-Type-Options': 'nosniff' },
        body: TINY_WAV_BYTES,
      });
    }
  });

  // Boilerplate supporting endpoints
  await page.route('**/api/v1/threads/*/context', async (route) => {
    await route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: JSON.stringify({
        thread_id: threadId,
        mounted_tools: [],
        mounted_skills: [],
        compaction_nodes: [],
        telemetry: {
          prefix_hash_t0: 'abc',
          prefix_hash_t1: 'abc',
          prefix_hash_t2: 'abc',
          tier0_tokens: 100,
          tier1_tokens: 50,
          tier2_tokens: 50,
          tier3_tokens: 0,
          total_input_tokens: 200,
          cached_input_tokens: 150,
          cache_hit_ratio_bps: 7500,
          t0_cache_hit: true,
          t1_cache_hit: true,
          t2_cache_hit: true,
        },
        tier0_max_tokens: 2500,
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
  await page.route('**/api/v1/work**', async (route) => {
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
  await page.route('**/api/v1/reflector/proposals**', async (route) => {
    await route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: JSON.stringify({ proposals: [], pending_count: 0 }),
    });
  });
  await page.route('**/api/v1/notifications**', async (route) => {
    await route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: JSON.stringify({ notifications: [], ok: true }),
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

test('photo upload chip removal, image-only send, and lightbox open/close', async ({ page }) => {
  await page.setViewportSize({ width: 1280, height: 800 });
  const state = await mockMediaApp(page);

  await page.goto('/');
  await expect(page.getByTestId('composer-bar')).toBeVisible();

  // Verify file input accepts image/* multiple WITHOUT restrictive `capture` attribute (Safari Photo Library + Camera)
  const fileInput = page.getByTestId('photo-file-input');
  await expect(fileInput).toHaveAttribute('accept', 'image/*');
  await expect(fileInput).toHaveAttribute('multiple', '');
  const captureAttr = await fileInput.getAttribute('capture');
  expect(captureAttr).toBeNull();

  // 1. Upload a photo, verify preview chip appears, then remove it
  await fileInput.setInputFiles({
    name: 'rack.png',
    mimeType: 'image/png',
    buffer: TINY_PNG_BYTES,
  });
  await expect(page.getByTestId('attachment-chip')).toHaveCount(1);
  await expect(page.getByTestId('attachment-chip')).toContainText('rack.png');
  await page.getByTestId('attachment-chip-remove').click();
  await expect(page.getByTestId('attachment-chip')).toHaveCount(0);

  // 2. Upload another photo and send with EMPTY text
  await fileInput.setInputFiles({
    name: 'alert.png',
    mimeType: 'image/png',
    buffer: TINY_PNG_BYTES,
  });
  await expect(page.getByTestId('attachment-chip')).toHaveCount(1);
  await expect(page.getByTestId('send-button')).toBeEnabled();
  await page.getByTestId('send-button').click();

  expect(state.lastPostMessageBody).toMatchObject({
    text: '',
    media_ids: ['01PHOTO0000000000000000002'],
  });

  // 3. Inline image renders lazily in the user message bubble; click opens lightbox; Escape & Close button dismiss it
  const imgBtn = page.getByTestId('message-image-btn').first();
  await expect(imgBtn).toBeVisible();
  await expect(imgBtn.locator('img')).toHaveAttribute('loading', 'lazy');
  await imgBtn.click();
  await expect(page.getByTestId('image-lightbox')).toBeVisible();
  await page.keyboard.press('Escape');
  await expect(page.getByTestId('image-lightbox')).toBeHidden();

  await imgBtn.click();
  await expect(page.getByTestId('image-lightbox')).toBeVisible();
  await page.getByTestId('lightbox-close-btn').click();
  await expect(page.getByTestId('image-lightbox')).toBeHidden();
});

test('voice memo recording timer, cancel, transcribed send, unavailable STT fallback, and TTS speak/toggle', async ({
  page,
}) => {
  await page.setViewportSize({ width: 1280, height: 800 });
  await installFakeMediaRecorder(page);
  const state = await mockMediaApp(page);

  await page.goto('/');
  await expect(page.getByTestId('voice-record-btn')).toBeVisible();

  // 1. Start recording -> timer + cancel visible -> Cancel discards & stops tracks
  await page.getByTestId('voice-record-btn').click();
  await expect(page.getByTestId('voice-recording-bar')).toBeVisible();
  await expect(page.getByTestId('voice-record-timer')).toHaveText('0:00');
  await page.getByTestId('voice-cancel-btn').click();
  await expect(page.getByTestId('voice-recording-bar')).toBeHidden();
  expect(state.voiceCount).toBe(0);
  const stoppedAfterCancel = await page.evaluate(
    () =>
      (window as unknown as { __voiceMockState: { trackStoppedCount: number } }).__voiceMockState
        .trackStoppedCount,
  );
  expect(stoppedAfterCancel).toBeGreaterThanOrEqual(1);

  // 2. Record & Stop with STT ok -> uploads to /api/v1/media/voice and sends transcript + playable audio
  await page.getByTestId('voice-record-btn').click();
  await expect(page.getByTestId('voice-recording-bar')).toBeVisible();
  await page.getByTestId('voice-stop-btn').click();
  await expect(page.getByTestId('voice-recording-bar')).toBeHidden();
  await expect(page.getByTestId('message-audio-player').first()).toBeVisible();
  expect(state.voiceCount).toBe(1);
  expect(state.lastPostMessageBody).toMatchObject({
    text: 'Check cluster memory usage',
    media_ids: ['01VOICE0000000000000000001'],
  });

  // Reload to verify persisted voice memo renders cleanly and thread returns to idle
  await page.reload();
  await expect(page.getByTestId('message-audio-player').first()).toBeVisible();

  // 3. Record & Stop when STT is unavailable -> clip stays stored & playable in pending chip with reason
  state.sttUnavailable = true;
  await page.getByTestId('voice-record-btn').click();
  await page.getByTestId('voice-stop-btn').click();
  await expect(page.getByTestId('pending-voice-player')).toBeVisible();
  await expect(page.getByTestId('pending-transcript-unavailable')).toContainText(
    'no STT engine configured',
  );
  // User can remove or send it; send as "[voice memo]" with empty composer
  await page.getByTestId('send-button').click();
  await expect(page.getByTestId('message-audio-player')).toHaveCount(2);
  expect(state.lastPostMessageBody).toMatchObject({
    text: '[voice memo]',
    media_ids: ['01VOICE0000000000000000002'],
  });

  // 4. Voice reply toggle persists in localStorage across reload
  const toggle = page.getByTestId('voice-reply-toggle');
  await expect(toggle).toHaveAttribute('aria-pressed', 'false');
  await toggle.click();
  await expect(toggle).toHaveAttribute('aria-pressed', 'true');
  const persisted = await page.evaluate(() => window.localStorage.getItem('meridian.voiceReply'));
  expect(persisted).toBe('1');
  await page.reload();
  await expect(page.getByTestId('voice-reply-toggle')).toHaveAttribute('aria-pressed', 'true');

  // 5. Play / Speak button on assistant message generates audio clip inline
  await page.getByTestId('speak-message-btn').first().click();
  await expect(page.getByTestId('assistant-audio-player').first()).toBeVisible();
  expect(state.ttsCount).toBe(1);

  // 6. When TTS returns 503 unavailable, clear inline error renders without breaking thread
  state.ttsShouldFail503 = true;
  await page.getByTestId('speak-message-btn').first().click();
  await expect(page.getByTestId('tts-inline-error').first()).toContainText(
    'no TTS engine configured',
  );
});

test('mobile viewport (iPhone SE 375x667) media controls have zero horizontal overflow and >=44px touch targets', async ({
  page,
}) => {
  await page.setViewportSize({ width: 375, height: 667 });
  await installFakeMediaRecorder(page);
  await mockMediaApp(page);

  await page.goto('/');
  await expect(page.getByTestId('attach-photo-btn')).toBeVisible();
  await expect(page.getByTestId('voice-record-btn')).toBeVisible();
  await expect(page.getByTestId('voice-reply-toggle')).toBeVisible();
  await expect(page.getByTestId('speak-message-btn').first()).toBeVisible();

  for (const id of [
    'attach-photo-btn',
    'voice-record-btn',
    'voice-reply-toggle',
    'speak-message-btn',
  ]) {
    const box = await page.getByTestId(id).first().boundingBox();
    expect(box).not.toBeNull();
    expect(box!.height).toBeGreaterThanOrEqual(44);
    expect(box!.width).toBeGreaterThanOrEqual(44);
  }

  // Open recording bar + upload a photo chip and verify zero horizontal overflow on 375px width
  await page.getByTestId('photo-file-input').setInputFiles({
    name: 'mobile-photo.png',
    mimeType: 'image/png',
    buffer: TINY_PNG_BYTES,
  });
  await expect(page.getByTestId('attachment-chip')).toHaveCount(1);

  await page.getByTestId('voice-record-btn').click();
  await expect(page.getByTestId('voice-recording-bar')).toBeVisible();

  const overflow = await page.evaluate(() => ({
    scrollWidth: document.documentElement.scrollWidth,
    innerWidth: window.innerWidth,
    bodyScrollWidth: document.body.scrollWidth,
  }));
  expect(overflow.scrollWidth).toBeLessThanOrEqual(overflow.innerWidth);
  expect(overflow.bodyScrollWidth).toBeLessThanOrEqual(overflow.innerWidth);
});
