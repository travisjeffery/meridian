<script lang="ts">
  interface Props {
    src: string | null;
    alt?: string;
    onClose: () => void;
  }

  let { src, alt = 'Attachment preview', onClose }: Props = $props();

  function handleKeydown(ev: KeyboardEvent) {
    if (ev.key === 'Escape' && src) {
      ev.preventDefault();
      onClose();
    }
  }
</script>

<svelte:window onkeydown={handleKeydown} />

{#if src}
  <div
    data-testid="image-lightbox"
    role="dialog"
    aria-modal="true"
    aria-label="Image attachment preview"
    class="fixed inset-0 z-50 flex items-center justify-center bg-black/85 p-4 backdrop-blur-sm"
  >
    <button
      type="button"
      data-testid="lightbox-backdrop"
      class="absolute inset-0 h-full w-full cursor-zoom-out"
      aria-label="Close image preview"
      onclick={onClose}
    ></button>

    <div class="relative z-10 flex max-h-[90vh] max-w-[92vw] flex-col items-end gap-2">
      <button
        type="button"
        data-testid="lightbox-close-btn"
        class="touch-target rounded-xl border border-slate-600/80 bg-[#0d1118]/90 px-3 text-sm font-semibold text-slate-100 shadow-lg hover:border-teal-400/70"
        aria-label="Close image preview"
        onclick={onClose}
      >
        Close ✕
      </button>
      <img
        {src}
        {alt}
        class="max-h-[80vh] max-w-[90vw] rounded-2xl border border-slate-700/80 bg-black object-contain shadow-2xl"
      />
    </div>
  </div>
{/if}
