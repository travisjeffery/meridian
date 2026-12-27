import { expect, test, type Page } from '@playwright/test';
// @ts-expect-error -- node types are not installed for the web project
import { readFileSync, readdirSync, statSync } from 'node:fs';
// @ts-expect-error -- node types are not installed for the web project
import { join } from 'node:path';

// Garden palette (Palette 46) regression: tokens use the palette, the old
// navy/teal scheme is gone, and the main text/background pairs meet WCAG AA.

const PALETTE = {
  charcoal: '#252523',
  peach: '#f3bba1',
  cream: '#faf6ea',
  lightGreen: '#cdec94',
  midGreen: '#85ad47',
  darkOlive: '#3d5021',
};

const OLD_COLORS = [
  '#0b0e13',
  '#121721',
  '#18202d',
  '#2dd4bf',
  '#5eead4',
  '#14b8a6',
  '#0d1118',
  '#10151f',
  '#0a0e14',
  '#080b10',
  '#eef2f7',
  '#9aa7b8',
  'rgba(45, 212, 191',
  'rgba(11, 14, 19',
];

function walk(dir: string, out: string[] = []): string[] {
  for (const name of readdirSync(dir)) {
    const p = join(dir, name);
    if (statSync(p).isDirectory()) walk(p, out);
    else out.push(p);
  }
  return out;
}

test('theme tokens use the garden palette and no old navy/teal colors remain', () => {
  const css = readFileSync('src/app.css', 'utf8').toLowerCase();
  for (const hex of Object.values(PALETTE)) {
    expect(css, 'palette color ' + hex).toContain(hex);
  }
  expect(css).toContain('light-dark(');
  expect(css).toContain('color-scheme: light dark');

  const files = [...walk('src'), ...walk('public'), 'index.html'];
  for (const file of files) {
    const text = readFileSync(file, 'utf8').toLowerCase();
    for (const old of OLD_COLORS) {
      expect(text.includes(old), file + ' still contains ' + old).toBe(false);
    }
  }
  const index = readFileSync('index.html', 'utf8').toLowerCase();
  expect(index).toContain('content="#faf6ea"');
  expect(index).toContain('content="#252523"');
});

type RGB = [number, number, number];

function parseRgb(value: string): RGB {
  const m = value.match(/rgba?\(([^)]+)\)/);
  if (!m) throw new Error('unparsed color ' + value);
  const parts = m[1].split(/[ ,/]+/).filter(Boolean).map(Number);
  return [parts[0], parts[1], parts[2]];
}

function lum([r, g, b]: RGB): number {
  const f = (c: number) => {
    const x = c / 255;
    return x <= 0.04045 ? x / 12.92 : Math.pow((x + 0.055) / 1.055, 2.4);
  };
  return 0.2126 * f(r) + 0.7152 * f(g) + 0.0722 * f(b);
}

function contrast(a: RGB, b: RGB): number {
  const [hi, lo] = [lum(a), lum(b)].sort((x, y) => y - x);
  return (hi + 0.05) / (lo + 0.05);
}

function hexRgb(hex: string): RGB {
  return [parseInt(hex.slice(1, 3), 16), parseInt(hex.slice(3, 5), 16), parseInt(hex.slice(5, 7), 16)];
}

async function themeColors(page: Page) {
  return page.evaluate(() => {
    const cs = getComputedStyle(document.documentElement);
    const probe = document.createElement('div');
    document.body.appendChild(probe);
    const resolve = (expr: string) => {
      probe.style.color = '';
      probe.style.color = expr;
      return getComputedStyle(probe).color;
    };
    const names = [
      '--bg-base',
      '--bg-surface',
      '--text-primary',
      '--text-secondary',
      '--accent',
      '--accent-fill',
      '--on-accent',
      '--attention',
      '--attention-text',
      '--on-attention',
      '--danger',
      '--danger-fill',
      '--on-danger',
      '--border-control',
    ];
    const out: Record<string, string> = {
      bodyBg: getComputedStyle(document.body).backgroundColor,
      bodyText: getComputedStyle(document.body).color,
    };
    for (const n of names) out[n] = resolve('var(' + n + ')');
    probe.remove();
    void cs;
    return out;
  });
}

for (const scheme of ['light', 'dark'] as const) {
  test('garden theme ' + scheme + ': system scheme applies and main pairs meet WCAG AA', async ({ page }) => {
    await page.emulateMedia({ colorScheme: scheme });
    await page.goto('/');
    const c = await themeColors(page);
    const rgb = (k: string) => parseRgb(c[k]);

    const bg = scheme === 'light' ? PALETTE.cream : PALETTE.charcoal;
    const fg = scheme === 'light' ? PALETTE.charcoal : PALETTE.cream;
    expect(rgb('--bg-base')).toEqual(hexRgb(bg));
    expect(rgb('--text-primary')).toEqual(hexRgb(fg));
    expect(parseRgb(c.bodyBg)).toEqual(hexRgb(bg));
    expect(parseRgb(c.bodyText)).toEqual(hexRgb(fg));

    // Body text >= 4.5:1
    expect(contrast(rgb('--text-primary'), rgb('--bg-base'))).toBeGreaterThanOrEqual(4.5);
    expect(contrast(rgb('--text-secondary'), rgb('--bg-base'))).toBeGreaterThanOrEqual(4.5);
    expect(contrast(rgb('--text-secondary'), rgb('--bg-surface'))).toBeGreaterThanOrEqual(4.5);
    expect(contrast(rgb('--accent'), rgb('--bg-base'))).toBeGreaterThanOrEqual(4.5);
    expect(contrast(rgb('--attention-text'), rgb('--bg-base'))).toBeGreaterThanOrEqual(4.5);
    expect(contrast(rgb('--danger'), rgb('--bg-base'))).toBeGreaterThanOrEqual(4.5);
    // Button labels >= 4.5:1
    expect(contrast(rgb('--on-accent'), rgb('--accent-fill'))).toBeGreaterThanOrEqual(4.5);
    expect(contrast(rgb('--on-attention'), rgb('--attention'))).toBeGreaterThanOrEqual(4.5);
    expect(contrast(rgb('--on-danger'), rgb('--danger-fill'))).toBeGreaterThanOrEqual(4.5);
    // Control boundaries >= 3:1
    expect(contrast(rgb('--border-control'), rgb('--bg-base'))).toBeGreaterThanOrEqual(3);
  });
}

test('theme toggle overrides the system scheme and persists', async ({ page }) => {
  await page.setViewportSize({ width: 1280, height: 840 });
  await page.emulateMedia({ colorScheme: 'dark' });
  await page.goto('/');
  const toggle = page.getByTestId('theme-toggle-btn');
  await expect(toggle).toBeVisible();
  // system (dark) -> light
  await toggle.click();
  await expect(page.locator('html')).toHaveAttribute('data-theme', 'light');
  let c = await themeColors(page);
  expect(parseRgb(c.bodyBg)).toEqual(hexRgb(PALETTE.cream));
  // light -> dark
  await toggle.click();
  await expect(page.locator('html')).toHaveAttribute('data-theme', 'dark');
  // dark -> system
  await toggle.click();
  await expect(page.locator('html')).not.toHaveAttribute('data-theme', /.*/);
  await toggle.click();
  await page.reload();
  await expect(page.locator('html')).toHaveAttribute('data-theme', 'light');
  c = await themeColors(page);
  expect(parseRgb(c.bodyBg)).toEqual(hexRgb(PALETTE.cream));
});
