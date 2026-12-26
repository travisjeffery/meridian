/**
 * iOS Safari visualViewport keyboard-inset engine (docs/DESIGN.md §10.3).
 *
 * Tracks `window.visualViewport` height and offsetTop so `.app-shell` shrinks cleanly
 * above the iOS on-screen keyboard, keeping both the header and the composer visible
 * with zero clipping and zero blank gap.
 */
export function mountIosViewportEngine(): () => void {
  const root = document.documentElement;
  const vv = window.visualViewport;
  let lastWidth = window.innerWidth;
  let baselineHeight = Math.max(window.innerHeight, vv ? Math.round(vv.height) : window.innerHeight);

  const sync = () => {
    const currentWidth = window.innerWidth;
    const vvHeight = vv ? Math.round(vv.height) : window.innerHeight;
    const offsetTop = vv ? Math.round(vv.offsetTop) : 0;

    // Reset baseline whenever width changes (portrait <-> landscape rotation on iOS Safari)
    if (currentWidth !== lastWidth) {
      lastWidth = currentWidth;
      baselineHeight = Math.max(window.innerHeight, vvHeight);
    } else if (vvHeight > baselineHeight) {
      // Update baseline on full expansion (e.g. Safari toolbar collapse)
      baselineHeight = vvHeight;
    }

    const insetFromWindow = Math.max(0, Math.round(window.innerHeight - vvHeight - offsetTop));
    const insetFromBaseline = Math.max(0, Math.round(baselineHeight - vvHeight));
    const kbInset = Math.max(insetFromWindow, insetFromBaseline);
    const kbOpen = kbInset > 120;

    root.style.setProperty('--app-height', `${vvHeight}px`);
    root.style.setProperty('--app-offset-top', `${offsetTop}px`);
    root.style.setProperty('--kb-inset', `${kbInset}px`);
    root.dataset.kbOpen = kbOpen ? '1' : '0';

    // Counteract iOS Safari's involuntary window scroll push when focusing bottom composer
    if (kbOpen && window.scrollY !== 0) {
      window.scrollTo(0, 0);
    }
  };

  const onOrientation = () => {
    const vvHeight = vv ? Math.round(vv.height) : window.innerHeight;
    lastWidth = window.innerWidth;
    baselineHeight = Math.max(window.innerHeight, vvHeight);
    requestAnimationFrame(sync);
  };

  const onFocusIn = () => {
    requestAnimationFrame(sync);
    setTimeout(sync, 120);
  };

  sync();
  vv?.addEventListener('resize', sync, { passive: true });
  vv?.addEventListener('scroll', sync, { passive: true });
  window.addEventListener('resize', sync, { passive: true });
  window.addEventListener('orientationchange', onOrientation, { passive: true });
  window.addEventListener('focusin', onFocusIn, { passive: true });

  return () => {
    vv?.removeEventListener('resize', sync);
    vv?.removeEventListener('scroll', sync);
    window.removeEventListener('resize', sync);
    window.removeEventListener('orientationchange', onOrientation);
    window.removeEventListener('focusin', onFocusIn);
  };
}
