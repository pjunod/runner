// UI contrast harness for the Marquee palette (docs/MARQUEE_DESIGN_CONTRACT.md
// §2): parses the palette's dark and light token blocks out of the embedded
// page and fails any text-on-surface pair under WCAG 2.2's 4.5:1. The
// contract's values were chosen by eye; this is where they are measured.
//
// It also pins the opt-in itself: Marquee is registered as a layout and a
// palette in both the pre-paint bootstrap and the display code, offered in
// both pickers, and an unknown stored id still paints Classic.
//
// No npm, no browser: `node ui_contrast_harness.js path/to/index.html`.
"use strict";
const fs = require("fs");
const vm = require("vm");

const html = fs.readFileSync(process.argv[2], "utf8");
const failures = [];
let checks = 0;
const ok = (cond, msg) => { checks++; if (!cond) failures.push(msg); };

// --- tokens -----------------------------------------------------------------
function block(selector) {
  const at = html.indexOf(selector + " {");
  if (at < 0) return null;
  const body = html.slice(at + selector.length + 2, html.indexOf("}", at));
  const vars = {};
  for (const m of body.matchAll(/--([\w-]+)\s*:\s*([^;]+);/g)) {
    ok(!(m[1] in vars), `${selector} declares --${m[1]} once`);
    vars[m[1]] = m[2].trim();
  }
  return vars;
}
function luminance(hex) {
  const m = /^#([0-9a-f]{6})$/i.exec(hex);
  if (!m) throw new Error("not a #rrggbb colour: " + hex);
  const [r, g, b] = [0, 2, 4].map((i) => parseInt(m[1].slice(i, i + 2), 16) / 255)
    .map((c) => (c <= 0.04045 ? c / 12.92 : ((c + 0.055) / 1.055) ** 2.4));
  return 0.2126 * r + 0.7152 * g + 0.0722 * b;
}
function ratio(a, b) {
  const [x, y] = [luminance(a), luminance(b)].sort((p, q) => q - p);
  return (x + 0.05) / (y + 0.05);
}

const dark = block(':root[data-palette="marquee"]');
const light = block(':root[data-palette="marquee"][data-mode="light"]');
ok(dark, "the Marquee dark token block exists");
ok(light, "the Marquee light token block exists");

// Every surface text sits on, and every token used as text on them. Status
// colours count: the badge draws its label in them.
const SURFACES = ["bg", "panel", "panel2"];
const TEXT = ["ink", "ink2", "muted", "accent", "accent-text", "ok", "warn", "bad"];
const measured = [];
for (const [mode, t] of [["dark", dark], ["light", light]]) {
  if (!t) continue;
  for (const name of [...SURFACES, ...TEXT, "on-accent"])
    ok(/^#[0-9a-f]{6}$/i.test(t[name] || ""), `${mode}: --${name} is an opaque #rrggbb value`);
  const pairs = [];
  for (const fg of TEXT) for (const bg of SURFACES) pairs.push([fg, bg]);
  pairs.push(["on-accent", "accent"]);
  for (const [fg, bg] of pairs) {
    if (!t[fg] || !t[bg]) continue;
    const r = ratio(t[fg], t[bg]);
    measured.push(`${mode} --${fg} on --${bg}: ${r.toFixed(2)}`);
    ok(r >= 4.5, `${mode}: --${fg} ${t[fg]} on --${bg} ${t[bg]} is ${r.toFixed(2)}:1, under 4.5:1`);
  }
}

// --- registration -----------------------------------------------------------
const boot = (html.match(/<script data-display-bootstrap>([\s\S]*?)<\/script>/) || [])[1] || "";
ok(/nzbdLayouts = \[[^\]]*"marquee"/.test(boot), "the bootstrap knows the marquee layout");
ok(/nzbdPalettes = \[[^\]]*"marquee"/.test(boot), "the bootstrap knows the marquee palette");
ok(/const DISPLAY_LAYOUTS = \[[^\]]*"marquee"/.test(html), "the display code knows the marquee layout");
ok(/const DISPLAY_PALETTES = \[[^\]]*"marquee"/.test(html), "the display code knows the marquee palette");
const select = (id) => (html.match(new RegExp(`<select id="${id}">([\\s\\S]*?)</select>`)) || [])[1] || "";
ok(/<option value="marquee">Marquee<\/option>/.test(select("display-layout")), "the layout picker offers Marquee");
ok(/<option value="marquee">Marquee<\/option>/.test(select("display-palette")), "the palette picker offers Marquee");
for (const id of ["display-layout", "display-palette"])
  ok(select(id).indexOf('value="classic"') >= 0 && select(id).indexOf('value="classic"') < select(id).indexOf('value="marquee"'),
    `${id}: Classic is still listed before Marquee`);
for (const d of ["compact", "default", "comfortable"])
  ok(select("display-density").includes(`value="${d}"`), `the density picker offers ${d}`);

// The bootstrap paints before the page script; run it against stored values.
function paint(store) {
  const root = { dataset: {}, style: {} };
  vm.runInNewContext(boot, {
    localStorage: { getItem: (k) => (k in store ? store[k] : null) },
    window: { matchMedia: () => ({ matches: false }) },
    document: { documentElement: root },
  });
  return root;
}
let r = paint({});
ok(r.dataset.layout === "classic" && r.dataset.palette === "classic" && r.dataset.density === "default",
  "nothing stored paints Classic at default density");
r = paint({ "nzbd-layout": "marquee", "nzbd-palette": "marquee", "nzbd-theme": "light", "nzbd-density": "compact" });
ok(r.dataset.layout === "marquee" && r.dataset.palette === "marquee", "a stored Marquee choice paints before CSS");
ok(r.dataset.mode === "light", "Marquee has a light variant (it is not midnight-only)");
ok(r.dataset.density === "compact", "a stored density paints before CSS");
r = paint({ "nzbd-layout": "marquee-v2", "nzbd-palette": "neon", "nzbd-density": "huge" });
ok(r.dataset.layout === "classic" && r.dataset.palette === "classic" && r.dataset.density === "default",
  "unknown stored ids fall back to Classic and default density");

// Density is Marquee-only presentation: no rule outside the Marquee scope
// reads it, so every other layout is unchanged whatever is stored.
const style = (html.match(/<style>([\s\S]*?)<\/style>/) || [])[1] || "";
const densityRules = [...style.matchAll(/([^{}]*data-density[^{}]*)\{/g)].map((m) => m[1].trim());
ok(densityRules.length > 0 && densityRules.every((sel) => sel.includes('[data-layout="marquee"]')),
  "only Marquee rules read data-density");

if (failures.length) {
  console.error("UI CONTRAST FAILURES:");
  for (const f of failures) console.error("  - " + f);
  console.error("measured:\n  " + measured.join("\n  "));
  process.exit(1);
}
console.log(`ui contrast ok: ${checks} checks; lowest ${measured
  .map((m) => [m, parseFloat(m.split(": ")[1])]).sort((a, b) => a[1] - b[1])[0][0]}`);
