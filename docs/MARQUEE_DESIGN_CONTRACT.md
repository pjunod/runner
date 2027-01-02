# Marquee design contract — one selectable layout and palette for the suite

**Status:** ready to build · **Written:** 2026-12-06 · **Contract version:** 1
· **Applies to:** Cinema, Curator and Runner, every client

Companion to the [UI design reference](UI_DESIGN_REFERENCE.md) (the rules) —
this is *the one design built from them*: its identifiers, exact colours,
navigation and screens. The same text lives in all three repositories, apart
from the rendering paths in §6; a change to it is made in all three in the
same effort. Each repository's own
plan says which files implement it.

Marquee is a trial. The owner asked for the 2026-12-06 renderings to be built
so he can use them, compare them with what exists, and switch back. So the
first rule outranks everything else here: **Marquee is added as a choice.
No default changes, and no existing layout or palette changes.**

## 1. What ships

| | Rule |
|---|---|
| Layout | A new layout with id `marquee`, label `Marquee`, beside the existing ones |
| Palette | A new palette (Cinema calls it a theme) with id `marquee`, label `Marquee`, with dark and light modes |
| Independence | Layout and palette stay independent choices, as they are today: any layout with any palette |
| Defaults | Unchanged. A fresh install and an upgraded install open exactly as before |
| Switching back | Choosing any other layout or palette restores it completely, with no restart and no residue |
| Unknown ids | An id a client does not know (a preference written by a newer build) falls back to that client's existing default, silently |
| Where | The existing appearance pickers. No Developer switch and no feature gate: a picker entry is already the opt-in |

Storage keys and enums are the existing ones — the plan in each repository
names them. No second preference store.

## 2. Colour — exact values

Neutrals are shared by all three apps. They are tinted slightly toward blue
so surfaces do not read as dead grey.

| Role | Dark | Light | Used for |
|---|---|---|---|
| `bg` | `#0E0F13` | `#F7F8FA` | App background |
| `surface` | `#16181D` | `#FFFFFF` | Cards, tables, sidebars |
| `raised` | `#1F2128` | `#ECEEF2` | Selected rows, hovered items, tab-bar pills |
| `border` | `#2D3039` | `#DCDFE5` | Dividers and control outlines |
| `text` | `#EEEFF2` | `#1B1D23` | Primary text |
| `text-2` | `#B0B3BC` | `#555A66` | Secondary text, help lines |
| `text-3` | `#8A8E99` | `#656A79` | Section labels, placeholders |
| `video` | `#000000` | `#000000` | The video canvas and letterboxing only |

Each app has one accent. `accent` is a fill and always carries `on-accent`
text; `accent-text` is the accent used as text or an outline on a surface.

| App | Mode | `accent` | `on-accent` | `accent-text` |
|---|---|---|---|---|
| Cinema | dark | `#E8B04A` | `#16181D` | `#E8B04A` |
| Cinema | light | `#E0A12E` | `#16181D` | `#7A4F00` |
| Curator | dark | `#3FBFB0` | `#0E0F13` | `#5FD4C6` |
| Curator | light | `#0F766E` | `#FFFFFF` | `#0F766E` |
| Runner | dark | `#8B8FF5` | `#0E0F13` | `#A5A8FF` |
| Runner | light | `#4F46E5` | `#FFFFFF` | `#4338CA` |

Status colours are shared and are only ever shown with an icon and a label.

| Role | Dark | Light |
|---|---|---|
| `ok` | `#4CC38A` | `#18794E` |
| `warn` | `#F0B429` | `#8A5A00` |
| `danger` | `#F2766B` | `#C5312A` |
| `info` | `#6CA8F0` | `#1D5FBF` |

Three rules about these values:

- **They were chosen by eye and have not been measured.** Each repository
  adds a test that computes the WCAG 2.2 ratio for every text-on-surface pair
  it uses and fails under 4.5:1 (3:1 for text of 24 px and larger). If a pair
  fails, change the value, record old and new in the plan's execution log,
  and carry the change to the other two repositories.
- **Map onto the variables the client already has.** Do not introduce a
  parallel variable set; where an existing variable has no Marquee role, pick
  the nearest role above and say so in a comment.
- **The existing `noirr` brand palette is not touched.** Marquee's accents
  deliberately differ from the brand crimson; which one wins long-term is the
  owner's call after the trial.

## 3. Type, spacing and shape

| Thing | Value |
|---|---|
| Typeface | The platform's system face. Web uses the app's existing UI font stack. No font is added |
| Weights | Regular or medium for text, semibold for emphasis and headings, bold for page titles only |
| Web and desktop scale | 12 · 13 · 14 (body) · 16 · 24 · 32 px |
| Phone and tablet | Platform text styles, so Dynamic Type and font scale keep working |
| tvOS | Title 76 · section 38 · body 29 · secondary 23 pt. Nothing under 23 |
| Android TV | Same hierarchy at the platform scale; body about 28 px at 1080p |
| Spacing | 4 · 8 · 12 · 16 · 24 · 32 · 48 · 64 |
| Radii | 6 pills and small controls · 8 posters, inputs and buttons · 12 cards, thumbnails and tables · full for chips and tab-bar pills |
| Numbers | Tabular figures wherever digits change or align |

## 4. Navigation — same destinations, native containers

| App | Destinations, in order |
|---|---|
| Cinema | Home · Movies · Shows · Live TV · Search · Settings |
| Curator | Whatever the current top level is, in its current order |
| Runner | Queue · History · Settings |

Marquee changes the container, never the destination list: if an app has a
destination this table omits, it keeps it in its current position.

| Device | Container in the Marquee layout |
|---|---|
| Web ≥ 1200 px | Left sidebar, 220–240 px: wordmark with accent dot, destinations, then libraries or sections, with activity and Settings pinned at the bottom |
| Web 840–1199 px | The same sidebar collapsed to an icon rail with short labels |
| Web < 840 px | Bottom bar |
| iPhone, Android phone | Bottom tab bar as a floating pill; the selected tab uses `raised` and `accent-text` |
| iPad | Top tab pill that converts to a sidebar (`.sidebarAdaptable`) |
| Android tablet | Navigation rail; by the viewer's choice an auto-hide rail or a top bar (Settings → Appearance → Navigation) |
| Apple TV, Android TV | Top tab pill, centred, inside the safe area; Settings as a separate control at the trailing edge |

## 5. Shared components

- **Quality pills.** Outlined chips at secondary text size, one per fact:
  resolution · HDR format · audio format · channel layout. On the detail page
  they sit under the metadata line. In the player they sit beside the title
  and show and hide with the controls. They never sit on unscrimmed video.
- **Playback-method badge.** Direct Play (`ok`), Direct Stream (`info`) or
  Transcode (`info`, with the information icon), each with an icon. A
  transcode is ordinary delivery, not a fault, and names its reason. Android
  wraps the reason on narrow screens.
- **Selection line.** One control under the primary actions showing the
  current audio, subtitle and version choice; activating it opens the picker.
- **Status badge.** Icon plus label in the status colour, from the vocabulary
  in the design reference §5.
- **Job card.** Title · a `Why` line · a `Where` line · progress with time
  left · Stop, with Pause and Skip this run where the job supports them.
- **Stepper.** Done steps are an accent-outlined check, the current step an
  accent fill with a ring, later steps a neutral outline. Each has a label and
  a timestamp or state line.
- **Batch bar.** When rows are selected it replaces the page toolbar: an
  accent bar with the count and the actions.
- **TV focus.** White fill or a 4 pt white ring, scale 1.05–1.06 and a drop
  shadow. Amber is for progress, never for focus, so focus and progress are
  never confused.

## 6. Screens — what each rendering fixes

The renderings are the visual target; where a rendering and this text
disagree, this text wins and the disagreement is a bug to report.
They are standalone HTML files under [renderings/marquee/](renderings/marquee/) (this repository's page in dark and light; the full set is in Cinema under `docs/mockups/marquee/`),
named as in the table. Titles, speeds and sizes in them are invented.

| Rendering | App and client | What it must get right |
|---|---|---|
| `Main` | Cinema, TV home | Continue Watching first with the first card focused; 16:9 cards with progress; the next row partly visible; rows scroll to the screen edge while titles stay in the safe area |
| `tv-detail` | Cinema, TV item | Title, metadata, pills, actions, selection line and synopsis on the first screen; Resume is default focus; the episodes row is reachable with Down and scrolls fully into view |
| `tv-player` | Cinema, TV player | Title, pills and playback-method badge top-leading; audio, subtitle and stats controls above the scrubber; panel tabs below it; everything on a dark scrim, nothing translucent |
| `tv-live` | Cinema, TV Live TV | Mini-guide over playing video: channel banner, three channel rows, a "now" line, the current programme focused; Back closes it |
| `tv-library` | Cinema, TV library | One toolbar row (Back, title and count, search as an icon, then Sort, Show, Files and View as chips naming the current choice) that stays on screen while the posters scroll; two full rows of posters, about nine across, on the first screen; the first poster is default focus; Up reaches the toolbar |
| `tv-guide` | Cinema, TV full Live TV guide | Every programme is a tile with a visible edge, never bare text; airing tiles are filled more strongly than upcoming ones (lighter in dark, darker in light) and carry a progress line; the watched programme has an accent edge and a play glyph; the "now" line is the accent; focus follows §5 |
| `web-library` | Cinema, web library | Sidebar shell; title with count; search; Grid / Rows / List; sort and filter chips; a poster grid that fills the width |
| `web-cluster` | Cinema, web Settings → Cluster | One node table; a node expands in place to its job cards; database and background-work settings as grouped rows; a danger zone last |
| `ipad-home` | Cinema, iPad home | Top tab pill, sidebar toggle, rows with a cut-off item signalling scroll |
| `phone-detail` | Cinema, iPhone item | The TV hierarchy in one column; Resume as a full-width accent button; floating tab bar |
| `curator-item` | Curator, web item page | Header with poster, state and actions; the stepper; current-step card with reason and Runner link; match card; history table |
| `runner-queue` | Runner, web queue | Sticky status strip; dense queue table; batch bar on selection; density choice |

`tv-library` and `tv-guide` were added after the first ten. The owner approved
the guide on 2026-12-10 and the library, redrawn at the app's poster size, on
2026-12-21.

Screens with no rendering (search, every Android phone and tablet screen,
Curator and Runner mobile) are built from §2–§5 and the design reference. Say
in the plan's execution log which screens were built that way, so the owner
knows what he has not seen a picture of.

## 7. Non-goals — do not do these

1. **Do not change a default, an existing layout or an existing palette.**
   The trial is only meaningful if "switch back" returns exactly what was
   there.
2. **Do not change behaviour.** Marquee is presentation and navigation
   containers. Data, routes, API calls, playback logic and settings semantics
   stay as they are; a behaviour defect found on the way is its own fix.
3. **Do not fork a screen that only needs tokens.** Use the layout switch
   where structure differs and the palette alone where it does not, so the
   next layout does not multiply the code again.
4. **Do not add a build step, a font or a design-token pipeline.** A shared
   token source for the suite is worth doing and is a separate effort.
5. **Do not copy another product's assets.** Renderings use invented titles
   and flat colour blocks; the apps use their own artwork.

## 8. Acceptance — per client

A client is done when all of these are observable:

1. `Marquee` appears in the layout picker and the palette picker; choosing
   them applies without a restart and survives one.
2. With Marquee never chosen, every existing screen is unchanged. The
   existing appearance tests pass unmodified.
3. Choosing another layout and palette after Marquee restores them fully.
4. An unknown stored id falls back to the client's default.
5. The contrast test of §2 passes in dark and light.
6. Each screen the client implements passes the design reference §8
   checklist; TV clients include a written focus map per screen.
7. The repository's own gates for the touched surface pass.
