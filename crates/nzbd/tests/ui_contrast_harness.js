// UI contrast harness for the Marquee palette (docs/MARQUEE_DESIGN_CONTRACT.md
// §2): parses the palette's dark and light token blocks out of the embedded
// page and fails any text-on-surface pair under WCAG 2.2's 4.5:1. The
// contract's values were chosen by eye; this is where they are measured.
//
// It also pins the opt-in itself: Marquee is registered as a layout and a
// palette in both the pre-paint bootstrap and the display code, offered in
// both pickers, and an unknown stored id still paints Classic. And it pins
// the scoping everything else rests on: every rule between the page's
// `marquee:begin` / `marquee:end` comments is anchored on the Marquee
// layout or palette, and no CSS outside them names Marquee (see "scope").
//
// What the contrast part measures is the palette's tokens, pairwise: each
// text token on each surface token, and --on-accent on --accent. It does
// not render the page, so a colour written by script (healthColor()'s
// inline hsl) or composited over a tinted row is outside what it sees. The
// "washes and dimming" part covers the shared rules that would undo those
// ratios: a status colour on a wash of itself, and text faded by opacity.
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

// --- scope ------------------------------------------------------------------
// "Nothing changes unless Marquee is selected" rests on every Marquee rule
// being anchored on the Marquee layout or palette. Marquee's CSS lives
// between `/* marquee:begin */` and `/* marquee:end */` comments; that
// marking is how this harness knows which rules are Marquee's. Inside a
// marked region every selector of every rule (at any @media / @container
// depth) must start with one of ANCHORS; outside, no CSS may mention
// Marquee, its `--mq-` variables or the density attribute, so a Marquee
// rule cannot sit unmarked. What this cannot see: an unanchored rule added
// outside the markers is, by construction, a change to every layout and is
// reviewed as one.
const ANCHORS = [
  ':root[data-layout="marquee"]',
  ':root[data-palette="marquee"]',
  ':root:is([data-layout="marquee"],[data-palette="marquee"])',
];
// The one rule that must reach the other layouts: it hides the density
// picker Marquee added to the shared Display menu everywhere else.
const NOT_MARQUEE = ':root:not([data-layout="marquee"]) .display-menu .display-density';

// Split CSS text into rules: [{ at: ["@media …", …], selector }], skipping
// comments and strings so braces inside them do not count.
function cssRules(text) {
  const rules = [];
  const stack = [];
  let buf = "", i = 0;
  while (i < text.length) {
    const c = text[i];
    if (c === "/" && text[i + 1] === "*") { const e = text.indexOf("*/", i + 2); i = e < 0 ? text.length : e + 2; continue; }
    if (c === '"' || c === "'") {
      let j = i + 1;
      while (j < text.length && text[j] !== c) j += text[j] === "\\" ? 2 : 1;
      buf += text.slice(i, j + 1); i = j + 1; continue;
    }
    if (c === "{") {
      const head = buf.trim(); buf = "";
      if (head.startsWith("@")) stack.push({ at: head });
      else {
        rules.push({ at: stack.filter((f) => f.at).map((f) => f.at), selector: head });
        stack.push({ rule: true });
      }
      i++; continue;
    }
    if (c === "}") { stack.pop(); buf = ""; i++; continue; }
    if (c === ";" && (!stack.length || !stack[stack.length - 1].rule)) { const head = buf.trim(); buf = ""; if (head) rules.push({ at: [head], selector: null }); i++; continue; }
    buf += c; i++;
  }
  return rules;
}
// Top-level commas only (not those inside :is(...) / :not(...)).
function selectorList(sel) {
  const out = []; let depth = 0, cur = "";
  for (const c of sel) {
    if (c === "(") depth++;
    if (c === ")") depth--;
    if (c === "," && depth === 0) { out.push(cur.trim()); cur = ""; } else cur += c;
  }
  out.push(cur.trim());
  return out.map((x) => x.replace(/\s+/g, " ").replace(/\s*,\s*/g, ","));
}
function scopeProblems(cssText) {
  const problems = [];
  const marks = [...cssText.matchAll(/\/\*\s*marquee:(begin|end)\b/g)];
  const regions = [];
  for (let k = 0; k < marks.length; k++) {
    const m = marks[k];
    if (m[1] !== (k % 2 ? "end" : "begin")) { problems.push(`marquee:${m[1]} out of order at offset ${m.index}`); return problems; }
    if (m[1] === "end") regions.push([marks[k - 1].index, m.index]);
  }
  if (marks.length % 2) problems.push("a marquee:begin has no marquee:end");
  if (!regions.length) problems.push("no marked Marquee CSS region");
  let outside = "", last = 0;
  for (const [a, b] of regions) {
    outside += cssText.slice(last, a); last = b;
    for (const r of cssRules(cssText.slice(a, b))) {
      for (const at of r.at)
        if (!/^@(media|container|supports)\b/.test(at)) problems.push(`Marquee region: ${at.slice(0, 60)} is not scoped by a selector`);
      if (r.selector == null) continue;
      for (const sel of selectorList(r.selector)) {
        const anchored = ANCHORS.some((p) => sel === p || (sel.startsWith(p) && /^[\s.:\[#>+~]/.test(sel.slice(p.length))));
        if (!anchored && sel !== NOT_MARQUEE) problems.push(`Marquee region: "${sel}" is not anchored on the Marquee layout or palette`);
      }
    }
  }
  outside += cssText.slice(last);
  for (const r of cssRules(outside)) {
    const where = (r.selector || "") + " " + r.at.join(" ");
    if (/marquee|data-density/i.test(where)) problems.push(`outside the Marquee markers: "${where.trim().slice(0, 80)}" names Marquee`);
  }
  const bare = outside.replace(/\/\*[\s\S]*?\*\//g, "");
  if (/--mq-|data-density|marquee/i.test(bare)) problems.push("outside the Marquee markers, CSS uses a Marquee variable, density or the Marquee id");
  return problems;
}
// --- washes and dimming ------------------------------------------------------
// The page's shared rules draw some status text on a wash of its own colour
// and fade some rows with opacity. Both can take a passing pair under 4.5:1,
// so each such rule needs a Marquee palette rule for the same selector that
// removes it. Named exceptions carry no text to read, or are disabled
// controls, which WCAG 1.4.3 exempts.
const NO_TEXT = new Set(["#spark"]);
function over(fg, bg, a) {
  const at = (h, i) => parseInt(h.slice(i, i + 2), 16);
  return "#" + [1, 3, 5].map((i) => Math.round(at(fg, i) * a + at(bg, i) * (1 - a)).toString(16).padStart(2, "0")).join("");
}
function declarations(css) {
  const out = [];
  for (const m of css.replace(/\/\*[\s\S]*?\*\//g, "").matchAll(/([^{}]+)\{([^{}]*)\}/g))
    for (const sel of selectorList(m[1])) out.push([sel, m[2].replace(/\s+/g, " ")]);
  return out;
}
function washFails(name, share) {
  return [dark, light].some((t) => t && SURFACES.some((bg) => ratio(t[name], over(t[name], t[bg], share)) < 4.5));
}
function uncovered(css) {
  const rules = declarations(css);
  const cleared = (sel, re) => rules.some(([s, body]) => s === `:root[data-palette="marquee"] ${sel}` && re.test(body));
  const problems = [];
  let seen = 0;
  for (const [sel, body] of rules) {
    if (sel.startsWith(":root") || sel.includes(":disabled") || NO_TEXT.has(sel)) continue;
    const dim = /(?:^|[ ;])opacity: ?(0?\.\d+)/.exec(body);
    if (dim) seen++;
    if (dim && !cleared(sel, /opacity: ?1\b/)) problems.push(`"${sel}" fades its text to ${dim[1]}`);
    const wash = /background(?:-color)?: ?color-mix\(in srgb, ?(currentColor|var\(--([\w-]+)\)) ([\d.]+)%, ?transparent\)/.exec(body);
    if (!wash) continue;
    const colour = (/(?:^|[ ;])color: ?var\(--([\w-]+)\)/.exec(body) || [])[1];
    seen++;
    // currentColor and a script-set tone can be any status colour.
    const own = wash[1] === "currentColor" || wash[2] === "sync-tone" ? ["ok", "warn", "bad", "muted"] : wash[2] === colour ? [colour] : [];
    if (own.some((name) => TEXT.includes(name) && washFails(name, wash[3] / 100)) && !cleared(sel, /background: ?transparent/))
      problems.push(`"${sel}" draws ${own.join("/")} text on a ${wash[3]}% wash of itself`);
  }
  // The page has a dozen such rules; finding few means the parsing broke.
  if (seen < 10) problems.push(`only ${seen} fading or washed rules found; the scan is not reading the page`);
  return problems;
}
const allStyle = [...html.matchAll(/<style\b[^>]*>([\s\S]*?)<\/style>/g)].map((m) => m[1]).join("\n");
const scope = scopeProblems(allStyle);
ok(!scope.length, "Marquee CSS is not fully scoped:\n    " + scope.join("\n    "));
const faded = uncovered(allStyle);
ok(!faded.length, "text under 4.5:1 in Marquee:\n    " + faded.join("\n    "));

if (failures.length) {
  console.error("UI CONTRAST FAILURES:");
  for (const f of failures) console.error("  - " + f);
  console.error("measured:\n  " + measured.join("\n  "));
  process.exit(1);
}
console.log(`ui contrast ok: ${checks} checks; lowest ${measured
  .map((m) => [m, parseFloat(m.split(": ")[1])]).sort((a, b) => a[1] - b[1])[0][0]}`);
