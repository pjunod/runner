# Marquee in Runner — plan, progress and decisions

**Status:** building · **Executes:** [MARQUEE_DESIGN_CONTRACT.md](MARQUEE_DESIGN_CONTRACT.md)
· **Written:** 2026-12-06 · **Baseline:** `cc7fa93` · **Branch:**
`claude/marquee` · **Owner:** Claude (Fable 5.2 coordinating; Opus 5.5
sub-sessions building)

Companion to the [UI design reference](UI_DESIGN_REFERENCE.md) (the rules)
and the [design contract](MARQUEE_DESIGN_CONTRACT.md) (the design) — this is
*what Runner builds, who builds it, and where it stands*. Read the contract
first, then your task row, then [UI_V2_PLAN.md](UI_V2_PLAN.md) §3 for the
rendering laws the web page is tested against. Standing instruction: if a
step seems to need a change to a default, an existing layout or palette, or
any behaviour, stop and record it under Decisions instead of improvising.

## 1. Objective

Add `Marquee` as a selectable layout and palette on the web page and the
mobile remote, so the owner can try the 2026-12-06 renderings and switch
back. Nothing existing changes (contract §1 and §7).

## 2. Contract — the existing entry points

Re-verify each against the tree before editing; they were read at `cc7fa93`.

| Surface | Where the choice lives today | What Marquee adds |
|---|---|---|
| Web | `crates/nzbd-api/ui/index.html`: keys `nzbd-layout` · `nzbd-palette` · `nzbd-theme`, read before first paint near the top of the file and saved by the display settings code | `marquee` as a layout and a palette, structure and tokens scoped the way the existing ones are |
| Mobile | `mobile/src/theme.ts`: `LayoutPreference`, `PalettePreference`, `LAYOUT_OPTIONS`, `PALETTE_OPTIONS`; stored through `mobile/src/storage/themePreference` | `marquee` in both unions and option lists, with tokens and layout treatment |

Runner's accent is blue-violet (contract §2). The rendering for this
repository is `runner-queue`: status strip, dense queue table, batch bar.

## 3. Tasks and file ownership

Two tasks run in parallel. They cannot collide because no file has two
owners.

| Task | Owns | Builds |
|---|---|---|
| W — web | `crates/nzbd-api/ui/**`, `crates/nzbd/tests/ui_*`, the web parts of `docs/USAGE.md` | Layout and palette entries, the Marquee shell, the queue per `runner-queue` (status strip, table density, batch bar, status badges), History and Settings in the same language, the contrast test |
| M — mobile | `mobile/**`, `docs/MOBILE.md` | Layout and palette entries, Marquee tokens, floating tab bar, status vocabulary in the queue lanes, the contrast test |
| Coordinator | `STATUS.md`, `docs/README.md`, this file, the two shared documents, any version bump | Integration, review, gates, merge |

The web page keeps its laws: every DOM write through the `dom` adapter, keyed
rows reconciled in place, no `innerHTML`, no inline handlers, and an update
never undoes something the user just did. Marquee is CSS and skeleton
structure inside those laws, not a second renderer.

## 4. Non-goals

The contract's §7 applies in full. In this repository in particular: no
change to the job API, SSE, the NZBGet-compatible shim or any queue
semantics, and no build step for the web page.

## 5. Acceptance

Contract §8, proved here by:

```bash
node crates/nzbd/tests/ui_boot_harness.js crates/nzbd-api/ui/index.html   # page boots
node crates/nzbd/tests/ui_dom_harness.js  crates/nzbd-api/ui/index.html   # rendering laws hold
( cd mobile && npm run typecheck && npm test )                             # mobile
cargo fmt --all --check && cargo test -p nzbd --test docs_index            # docs index and format
```

## Progress

- [x] Design reference and contract committed.
- [x] Task W — web: registries, CSS-only Marquee layout and palette, density preference, contrast harness. Rendered in headless Chrome at 1440, 1024 and 390 px, dark and light, with the API stubbed.
- [x] Task M — mobile: registries, tokens, floating tab pill, status badges, full-width primary buttons. Typecheck and 329 tests pass. Not run on a device or simulator.
- [x] Integration, `STATUS.md` entry, static renderings under `docs/renderings/marquee/`.
- [x] Adversarial review (Fable 5.2, against `0e76f32`): 3 must-fix, 9 should-fix, 8 nits; all corrected on `claude/marquee-fixes` (`6927711`…`2732c6f`) and merged into `claude/marquee`.
- [ ] Final gates, merge, cleanup.

## Decisions

- 2026-12-06 — Name `Marquee`, id `marquee`, chosen by the coordinator while
  the owner was mid-conversation; no collision in any of the three
  repositories. Rename is one constant per client if he prefers another.
- 2026-12-06 — Marquee's accents differ from the brand crimson on purpose
  (contract §2). The existing `noirr` palette is untouched.
- 2026-12-06 — No batch bar. The queue has no row selection or bulk actions,
  and adding them is behaviour, which the contract's non-goals rule out.
- 2026-12-06 — Density is a fourth display preference, `nzbd-density`, read
  only by Marquee rules. It sets a minimum row height and padding; with the
  queue's existing detail lines kept, rows measure 66 · 74 · 82 px, not the
  rendering's 32 · 40 · 48.
- 2026-12-06 — Files, Probes and Logs keep their navigation positions on the
  web page, and mobile keeps Queue · History · Logs; the contract's Runner
  list omits them and forbids changing the list.
- 2026-12-06 — Mobile's soft danger and accent fills drop from 14% to 7% in
  Marquee light: danger text on the soft fill measured 4.16:1 and success
  text 4.40:1. No contract colour changed.
- 2026-12-06 — Android tablets get the centred top pill, not a navigation
  rail; a rail would fork the screen structure.
- 2026-12-06 — No version bump in this change; it ships with the next
  release.
- 2026-12-06 — After review: a WARNING history verdict gets the warning
  triangle on the web while mobile maps it to Completed; a torrent's
  SEEDING STOPPED in the Completed section shows the check; the health
  treatment applies under the Marquee layout or the Marquee palette. Worth
  the owner's look.

## What differs from the rendering

- No batch bar and no one-line rows, for the reasons above.
- No "Queue" page heading: the page has no element for it.
- Settings is not pinned to the bottom of the sidebar; the nav keeps the
  page's order.
- Built from the contract with no rendering: the icon rail, the phone bottom
  bar, History, Files, Probes, Logs and Settings on the web page; every
  mobile screen.
- Status labels keep the daemon's case (`DOWNLOADING`, `SUCCESS/ALL`): `.st`
  also carries free text, so CSS does not re-case it. An icon is shown only
  where the page names the status (queue section, History verdict, finished
  file, failure); elsewhere there is no icon.
- The status strip is sticky only on screens at least 600 px tall.
- Queue health is ink-coloured text with a dot in the health colour.

## Found on the way, not fixed here

- `healthColor()` writes an inline `hsl(… 62% 46%)`; in every light palette
  its green end is about 2.9:1 on white. Marquee works around it (ink text
  plus a dot); fixing the function for every palette is its own change.
- Settings' sticky Save bar can cover a focused field in Classic, Plex and
  Theater too. Marquee pads for it; the other layouts do not.
- In the Plex layout on phones, the bottom bar covers the sticky Save bar
  and the toasts.
- `queue-render-test` › "collapsed groups retain heading and live totals…"
  failed once in a full mobile run and passed in eight further runs; cause
  not found.

## Execution log

| Date | Task | Model · session | What happened |
|---|---|---|---|
| 2026-12-06 | Plan | Fable 5.2 · `session_01BCWLA32TDVMe4wRbGphidM` | Reference, contract and this plan written; tasks W and M dispatched |
| 2026-12-06 | W | Opus 5.5 · same session | `929c866` · `b18ff36`; both harnesses pass, contrast harness 123 checks, unchanged-page pixel comparison clean |
| 2026-12-06 | M | Opus 5.5 · same session | `1804e8f` · `293d0a3`; typecheck clean, 329 tests pass, no device run |
| 2026-12-06 | Integration | Fable 5.2 · same session | Both tasks merged into `claude/marquee`; `STATUS.md` entry |
| 2026-12-06 | Review | Fable 5.2 · same session | Adversarial review against `0e76f32`: 3 must-fix, 9 should-fix, 8 nits |
| 2026-12-06 | Fixes | Opus 5.5 · same session | Twelve commits `6927711`…`2732c6f`; merged into `claude/marquee` |
