<script lang="ts">
  import { recordFeedback } from '../lib/api';
  import type { FeedbackSignalKind } from '../lib/types';

  interface Props {
    targetId: string;
    threadId?: string | null;
    turnId?: string | null;
    onInspectProvenance?: (targetId: string) => void;
    onRecorded?: (signal: FeedbackSignalKind) => void;
  }

  let { targetId, threadId = null, turnId = null, onInspectProvenance, onRecorded }: Props =
    $props();

  let submittedSignal = $state<FeedbackSignalKind | null>(null);
  let showNoteBox = $state(false);
  let pendingSignal = $state<FeedbackSignalKind>('thumbs_down');
  let tag = $state('general');
  let note = $state('');
  let busy = $state(false);
  let statusText = $state<string | null>(null);

  async function submitSignal(signal: FeedbackSignalKind, withNote = false) {
    if (busy) return;
    busy = true;
    statusText = null;
    try {
      await recordFeedback({
        target_id: targetId,
        thread_id: threadId,
        turn_id: turnId,
        signal,
        tag: withNote ? tag : undefined,
        note: withNote && note.trim() ? note.trim() : undefined,
      });
      submittedSignal = signal;
      showNoteBox = false;
      statusText =
        signal === 'thumbs_up'
          ? 'Feedback saved (positive)'
          : 'Feedback saved for Weekly Reflector';
      onRecorded?.(signal);
    } catch (e) {
      statusText = e instanceof Error ? e.message : 'Failed to save feedback';
    } finally {
      busy = false;
    }
  }

  function handleThumbDown() {
    pendingSignal = 'thumbs_down';
    showNoteBox = !showNoteBox;
  }
</script>

<div data-testid="feedback-bar" class="w-full max-w-full space-y-1.5 pt-1">
  <div class="flex flex-wrap items-center gap-1.5">
    <button
      type="button"
      data-testid="feedback-thumbs-up"
      disabled={busy}
      aria-label="Thumbs up feedback"
      class="touch-target rounded-xl border px-3 text-xs font-medium transition {submittedSignal ===
      'thumbs_up'
        ? 'border-teal-400/70 bg-teal-500/20 text-teal-100'
        : 'border-slate-800 bg-slate-900/60 text-slate-300 hover:border-slate-700'}"
      onclick={() => void submitSignal('thumbs_up', false)}
    >
      👍
    </button>
    <button
      type="button"
      data-testid="feedback-thumbs-down"
      disabled={busy}
      aria-label="Thumbs down feedback"
      class="touch-target rounded-xl border px-3 text-xs font-medium transition {submittedSignal ===
      'thumbs_down' || showNoteBox
        ? 'border-amber-400/70 bg-amber-500/20 text-amber-100'
        : 'border-slate-800 bg-slate-900/60 text-slate-300 hover:border-slate-700'}"
      onclick={handleThumbDown}
    >
      👎
    </button>
    {#if onInspectProvenance}
      <button
        type="button"
        data-testid="message-provenance-btn"
        class="touch-target rounded-xl border border-slate-800 bg-slate-900/60 px-3 text-xs font-medium text-teal-200 hover:border-teal-400/60"
        onclick={() => onInspectProvenance?.(targetId)}
      >
        Provenance
      </button>
    {/if}
    {#if statusText}
      <span data-testid="feedback-status" class="text-[11px] text-teal-300">
        {statusText}
      </span>
    {/if}
  </div>

  {#if showNoteBox}
    <div
      data-testid="feedback-note-form"
      class="rounded-xl border border-slate-800 bg-[#10151f] p-2.5 space-y-2"
    >
      <div class="flex flex-wrap items-center gap-2">
        <label class="text-[11px] text-slate-400" for={`fb-tag-${targetId}`}>Tag</label>
        <select
          id={`fb-tag-${targetId}`}
          data-testid="feedback-tag-select"
          bind:value={tag}
          class="mobile-safe-input touch-target rounded-xl border border-slate-700 bg-[#0a0e14] px-2.5 text-slate-100"
        >
          <option value="general">general</option>
          <option value="victorialogs">victorialogs</option>
          <option value="victoriametrics">victoriametrics</option>
          <option value="kubernetes">kubernetes</option>
          <option value="linear">linear</option>
          <option value="slack">slack</option>
          <option value="memory">memory</option>
          <option value="compaction">compaction</option>
        </select>
      </div>
      <textarea
        data-testid="feedback-note-input"
        bind:value={note}
        rows="2"
        placeholder="Optional note or correction for the Weekly Reflector..."
        class="mobile-safe-input w-full resize-none rounded-xl border border-slate-700 bg-[#0a0e14] px-3 py-2 text-slate-100 placeholder-slate-400 focus:border-teal-400/70 focus:outline-none"
      ></textarea>
      <div class="flex flex-wrap items-center gap-2">
        <button
          type="button"
          data-testid="feedback-submit-btn"
          disabled={busy}
          class="touch-target rounded-xl bg-teal-400 px-3.5 text-xs font-semibold text-slate-950 hover:bg-teal-300 disabled:opacity-40"
          onclick={() => void submitSignal(pendingSignal, true)}
        >
          Save Feedback
        </button>
        <button
          type="button"
          class="touch-target rounded-xl border border-slate-700 px-3 text-xs text-slate-300"
          onclick={() => (showNoteBox = false)}
        >
          Cancel
        </button>
      </div>
    </div>
  {/if}
</div>
