<script lang="ts">
  interface Props {
    artifactId?: string;
    title: string;
    mediaType: string;
    content?: string | null;
    casHash?: string;
    heightPx?: number;
  }

  let { artifactId, title, mediaType, content = null, casHash, heightPx = 320 }: Props = $props();

  const STRICT_SANDBOX_CSP =
    "default-src 'none'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; img-src data: blob:; font-src data:; connect-src 'none'; base-uri 'none'; form-action 'none';";

  const contentUrl = $derived(
    artifactId ? `/api/v1/artifacts/${encodeURIComponent(artifactId)}/content` : null,
  );

  const fallbackSrcdoc = $derived.by(() => {
    if (contentUrl || !content) return undefined;
    const metaCsp = `<meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><meta http-equiv="Content-Security-Policy" content="${STRICT_SANDBOX_CSP}">`;
    const baseStyle = `<style>html,body{margin:0;padding:12px;max-width:100%;overflow-x:hidden;background:light-dark(#f1eee2,#1e1e1c);color:light-dark(#252523,#faf6ea);color-scheme:light dark;font-family:-apple-system,BlinkMacSystemFont,Inter,system-ui,sans-serif;box-sizing:border-box;}*,*::before,*::after{box-sizing:border-box;}svg{max-width:100%;height:auto;}</style>`;
    return `<!doctype html><html><head>${metaCsp}${baseStyle}</head><body>${content}</body></html>`;
  });
</script>

<div
  data-testid="artifact-frame-container"
  class="w-full max-w-full min-w-0 rounded-2xl border border-slate-800 bg-inset p-3 space-y-2"
>
  <div class="flex flex-wrap items-center justify-between gap-2 text-[11px] text-slate-400">
    <div class="flex flex-wrap items-center gap-1.5 min-w-0">
      <span class="rounded-md border border-teal-500/40 bg-teal-500/10 px-2 py-0.5 font-mono text-[10px] font-semibold text-teal-200">
        Sandboxed Frame
      </span>
      <span class="truncate font-medium text-slate-200">{title}</span>
    </div>
    <div class="flex items-center gap-1.5 font-mono text-[10px] text-slate-500">
      <span>{mediaType}</span>
      {#if casHash}
        <span>· b3:{casHash.slice(0, 10)}</span>
      {/if}
    </div>
  </div>

  <!--
    Strictly isolated sandbox:
    - sandbox="allow-scripts" ONLY (allow-same-origin is intentionally OMITTED!)
    - Loaded from /api/v1/artifacts/:id/content which sends HTTP header:
      Content-Security-Policy: sandbox allow-scripts; default-src 'none'; script-src 'unsafe-inline';
      style-src 'unsafe-inline'; img-src data: blob:; font-src data:; connect-src 'none';
    - Parent page keeps strict script-src 'self' (never weakened with 'unsafe-inline').
    - Opaque null origin guarantees zero access to parent DOM, cookies, localStorage, or /api/v1/*.
  -->
  {#if contentUrl}
    <iframe
      data-testid="artifact-sandbox-iframe"
      {title}
      sandbox="allow-scripts"
      referrerpolicy="no-referrer"
      src={contentUrl}
      class="block w-full max-w-full rounded-xl border border-slate-800 bg-inset"
      style={`height: ${heightPx}px;`}
    ></iframe>
  {:else}
    <iframe
      data-testid="artifact-sandbox-iframe"
      {title}
      sandbox="allow-scripts"
      referrerpolicy="no-referrer"
      srcdoc={fallbackSrcdoc}
      class="block w-full max-w-full rounded-xl border border-slate-800 bg-inset"
      style={`height: ${heightPx}px;`}
    ></iframe>
  {/if}

  <div class="text-[10px] font-mono text-slate-500 break-words">
    sandbox="allow-scripts" · no allow-same-origin · connect-src 'none' · zero parent DOM/cookie/API access
  </div>
</div>
