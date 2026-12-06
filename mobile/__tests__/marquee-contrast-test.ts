import { resolveTheme, Theme } from '../src/theme';

// WCAG 2.2 contrast for every text-on-surface pair the app draws with the
// Marquee palette (docs/MARQUEE_DESIGN_CONTRACT.md §2). Every pair here is
// body or label text under 24 pt, so each must reach 4.5:1; the 3:1 large-text
// allowance is kept in `minimumFor` for a pair that is ever drawn at 24 pt+.

type Rgb = [number, number, number];

function parse(color: string): { rgb: Rgb; alpha: number } {
  const hex = /^#([0-9a-f]{2})([0-9a-f]{2})([0-9a-f]{2})$/i.exec(color);
  if (hex) return { rgb: [1, 2, 3].map((i) => Number.parseInt(hex[i], 16)) as Rgb, alpha: 1 };
  const rgba = /^rgba\((\d+),\s*(\d+),\s*(\d+),\s*([\d.]+)\)$/.exec(color);
  if (rgba) return { rgb: [1, 2, 3].map((i) => Number(rgba[i])) as Rgb, alpha: Number(rgba[4]) };
  throw new Error(`unparsed colour ${color}`);
}

/** A translucent fill composited over an opaque backdrop. */
function over(fill: string, backdrop: string): Rgb {
  const top = parse(fill);
  const bottom = parse(backdrop).rgb;
  return top.rgb.map((channel, i) => Math.round(channel * top.alpha + bottom[i] * (1 - top.alpha))) as Rgb;
}

function luminance([r, g, b]: Rgb): number {
  const linear = [r, g, b].map((value) => {
    const c = value / 255;
    return c <= 0.04045 ? c / 12.92 : ((c + 0.055) / 1.055) ** 2.4;
  });
  return 0.2126 * linear[0] + 0.7152 * linear[1] + 0.0722 * linear[2];
}

function contrast(foreground: Rgb, background: Rgb): number {
  const [hi, lo] = [luminance(foreground), luminance(background)].sort((a, b) => b - a);
  return (hi + 0.05) / (lo + 0.05);
}

function minimumFor(pointSize: number): number {
  return pointSize >= 24 ? 3 : 4.5;
}

// The queue cards tint their section colour over the background
// (queueSectionTone in DashboardScreen.tsx) in the layouts other than Marquee.
const cardTint = (theme: Theme) => (theme.dark ? 0.1 : 0.055);
function withAlpha(hex: string, alpha: number): string {
  const [r, g, b] = parse(hex).rgb;
  return `rgba(${r}, ${g}, ${b}, ${alpha})`;
}

interface Pair { name: string; fg: Rgb; bg: Rgb; size: number }

function pairs(theme: Theme): Pair[] {
  const solid = (color: string) => parse(color).rgb;
  const out: Pair[] = [];
  const surfaces: Record<string, Rgb> = {
    background: solid(theme.background),
    panel: solid(theme.panel),
    panelAlt: solid(theme.panelAlt),
  };
  const texts: Record<string, string> = {
    text: theme.text,
    textMuted: theme.textMuted,
    accent: theme.accent,
    accentText: theme.accentText ?? theme.accent,
    success: theme.success,
    warning: theme.warning,
    danger: theme.danger,
  };
  for (const [surface, bg] of Object.entries(surfaces)) {
    for (const [text, fg] of Object.entries(texts)) out.push({ name: `${text} on ${surface}`, fg: solid(fg), bg, size: 14 });
  }
  out.push({ name: 'onAccent on accent', fg: solid(theme.onAccent), bg: solid(theme.accent), size: 14 });
  for (const base of ['background', 'panel'] as const) {
    out.push({ name: `danger on dangerSoft over ${base}`, fg: solid(theme.danger), bg: over(theme.dangerSoft, theme[base]), size: 12 });
    out.push({ name: `accent on accentSoft over ${base}`, fg: solid(theme.accent), bg: over(theme.accentSoft, theme[base]), size: 12 });
    out.push({ name: `accentText on accentSoft over ${base}`, fg: solid(theme.accentText ?? theme.accent), bg: over(theme.accentSoft, theme[base]), size: 12 });
    out.push({ name: `success on accentSoft over ${base}`, fg: solid(theme.success), bg: over(theme.accentSoft, theme[base]), size: 10 });
  }
  for (const tone of ['success', 'warning', 'accent'] as const) {
    const bg = over(withAlpha(theme[tone], cardTint(theme)), theme.background);
    for (const [text, fg] of Object.entries(texts)) out.push({ name: `${text} on ${tone}-tinted card`, fg: solid(fg), bg, size: 11 });
  }
  return out;
}

describe.each([
  ['dark', resolveTheme('dark', 'dark', 'marquee')],
  ['light', resolveTheme('light', 'light', 'marquee')],
])('Marquee %s palette', (_mode, theme) => {
  test.each(pairs(theme).map((pair) => [pair.name, pair] as const))('%s meets WCAG 2.2 AA', (_name, pair) => {
    expect(contrast(pair.fg, pair.bg)).toBeGreaterThanOrEqual(minimumFor(pair.size));
  });
});

test('the contrast arithmetic matches WCAG reference values', () => {
  expect(contrast([0, 0, 0], [255, 255, 255])).toBeCloseTo(21, 5);
  expect(contrast([255, 255, 255], [255, 255, 255])).toBeCloseTo(1, 5);
  // #767676 on white is the well-known 4.54:1 threshold grey.
  expect(contrast([0x76, 0x76, 0x76], [255, 255, 255])).toBeCloseTo(4.54, 2);
});
