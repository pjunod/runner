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
- [ ] Task W — web.
- [ ] Task M — mobile.
- [ ] Integration, `STATUS.md` entry, static renderings.
- [ ] Adversarial review and corrections.
- [ ] Final gates, merge, cleanup.

## Decisions

- 2026-12-06 — Name `Marquee`, id `marquee`, chosen by the coordinator while
  the owner was mid-conversation; no collision in any of the three
  repositories. Rename is one constant per client if he prefers another.
- 2026-12-06 — Marquee's accents differ from the brand crimson on purpose
  (contract §2). The existing `noirr` palette is untouched.

## Execution log

| Date | Task | Model · session | What happened |
|---|---|---|---|
| 2026-12-06 | Plan | Fable 5.2 · `session_01BCWLA32TDVMe4wRbGphidM` | Reference, contract and this plan written; tasks W and M dispatched |
