# UI design reference — the rules every noirr screen is held to

**Status:** live · **Written:** 2026-12-06 · **Applies to:** Cinema, Curator
and Runner, every client

Companion to the [Marquee design contract](MARQUEE_DESIGN_CONTRACT.md) (one
layout and palette built from these rules). This file is the standing
reference: read it before designing or changing any screen, and run §8
against the change before asking for review. It is condensed from the
2026-12-06 research report; the same copy lives in all three repositories.

Each rule is tagged by how much weight it carries: **[Official]** platform or
standards guidance · **[Evidence]** replicated research or long-standing
usability findings · **[House]** our convention, chosen because no platform
publishes a number.

## 1. Universal rules — what makes a screen good

1. **One dominant element and one primary action per screen** [Evidence].
   Hierarchy comes from size, weight and contrast, not colour. At most three
   type levels and two weights per view. A screen with two equal focal points
   has none.
2. **Show system status** [Evidence]. Every job, transfer, transcode or scan
   shows what it is, its state, progress and time left. Response limits:
   under 0.1 s feels instant, 1 s keeps the user's flow, 10 s is the limit of
   attention. Over 1 s show progress; over 10 s show percent done and a stop
   control.
3. **Recognition over recall** [Evidence]. Show the current choice (audio
   track, filter, sort) where the user decides, with labelled icons.
4. **Undo over confirm** [Evidence]. Reversible actions act at once and offer
   Undo. Confirm only irreversible or costly actions, naming the object.
5. **Spacing is a token** [House]. A 4-pt base: 4 · 8 · 12 · 16 · 24 · 32 ·
   48 · 64 · 96. Space between groups is larger than space within them
   (24 vs 8). No raw pixel or hex values in component code.
6. **Neutrals carry the screen** [House]. Neutrals are about 90% of any view.
   One accent per app, used for the primary action, selection and progress.
   Semantic colours are for status only. Artwork supplies the rest.
7. **Fixed aspect ratios** [House]. 2:3 posters · 16:9 thumbnails and
   backdrops · 1:1 people and music. Never mix ratios in one row.
8. **Text over artwork sits on a scrim** [Official, Android TV]. A gradient to
   the surface colour sized to the text region, holding 4.5:1 against the
   worst-case frame.
9. **Motion explains, then gets out of the way** [House]. 100–150 ms for
   feedback · 200–300 ms for transitions · 300–500 ms for large moves. With
   Reduce Motion on, slides, zooms and parallax become fades.
10. **Navigation is broad and shallow** [Evidence]. Three levels at most to
    any item. Destinations are nouns with the same names and order on every
    client. Back returns to the previous place with scroll and focus restored.
11. **Every state is designed** [House]. Empty states say why and offer the
    next action. Loading uses skeletons shaped like the content. Errors sit
    next to their cause with a retry.

## 2. Accessibility floor — not negotiable

| Rule | Value | Source |
|---|---|---|
| Body text contrast | ≥ 4.5:1 | [Official] WCAG 2.2 AA |
| Large text (≥ 24 px, or 18.66 px bold) and UI boundaries, icons, focus rings | ≥ 3:1 | [Official] WCAG 2.2 AA |
| TV body text and player overlays | aim for 7:1 | [House] |
| Pointer target, web | ≥ 24×24 px; default controls 32–40 px | [Official] SC 2.5.8 |
| Touch target | 44×44 pt Apple · 48×48 dp Android | [Official] |
| Focus | always visible, never fully hidden by sticky chrome | [Official] SC 2.4.7, 2.4.11 |
| Text scaling | Dynamic Type and font scale restructure the layout; web holds 200% zoom | [Official] |
| Status | colour plus icon plus label, readable in greyscale | [House] |

WCAG 2.2 is the only contrast standard to pass. APCA is useful for tuning
dark themes and is not part of any WCAG release, so a pair that passes APCA
and fails 4.5:1 fails.

Screen readers get a full phrase: a poster reads "Dune, 2021, 40 minutes
remaining"; quality pills read as one phrase, "4K, Dolby Vision, Dolby Atmos".
Subtitles follow the system caption style before any app styling, and no
chrome covers the caption area while subtitles are on.

## 3. Platform rules

### Web and desktop

- **Breakpoints** [Official, Material 3]: compact < 600 · medium 600–839 ·
  expanded 840–1199 · large 1200–1599 · extra-large ≥ 1600 px. Components
  adapt with container queries, not viewport queries.
- **Shell:** persistent sidebar from 1200 px, collapsed rail 840–1199, bottom
  bar below 840.
- **One scroll container per page: the page** [House]. A variable-length list
  grows to its content. It is never placed in a fixed-height box. Very long
  lists paginate or virtualise inside page scroll.
- **Hover is an enhancement.** Anything revealed on hover is also reachable
  by keyboard focus and a visible menu.
- **Keyboard:** full tab order, `/` for search, arrows or `j`/`k` in lists,
  shortcuts listed in a `?` overlay.
- **Text width:** 680–760 px for prose. Tables and grids may use full width.

### Phone

- Bottom tab bar, three to five destinations [Official]. Primary actions in
  the lower half. Sheets for secondary tasks, always dismissible.
- Gestures are shortcuts, never the only path.

### Tablet

- A tablet is not a large phone: use width for more panes, not larger cards.
- iPadOS: `TabView` with `.sidebarAdaptable`, so the top tab bar converts to
  a sidebar and collapses to a bottom bar in narrow windows [Official].
  Layouts adapt continuously because windows resize freely.
- Android: collapsed rail at medium and expanded, expanded rail at large
  [Official, Material 3 Expressive, which retired the navigation drawer].

### macOS

- Sidebar, toolbar and a full menu bar with standard shortcuts. Settings is
  the standard preferences window, not a scrolling web page.

### TV — the rules the Apple TV client broke

| | tvOS | Android TV |
|---|---|---|
| Canvas | 1920×1080 pt | 960×540 dp |
| Safe area | 60 pt top and bottom, 80 pt sides | 27 dp top and bottom, 48 dp sides |
| Body text | 29 pt, never under 23 pt | about 28 px at 1080p |
| Grid spacing | 40 pt horizontal, ≥ 100 pt vertical | rows and grids sized for D-pad |

All four rows are [Official]. SwiftUI already applies the tvOS safe area;
applying it again is a common bug. Rows may scroll to the screen edge, but
row titles and the focused item stay inside the safe area.

Focus rules, all [House] unless noted, and each one answers a defect we
shipped:

1. Every screen has a deliberate default focus: the primary action, or the
   first item of the first row.
2. Every control is reachable with Up, Down, Left and Right from the default
   focus. Write the focus map before building the screen.
3. No focus traps. Every region has an exit, and Back always leaves it.
4. Focus shows with at least two cues (scale plus lift or ring or brightness)
   and reads from 3 m.
5. Returning to a row restores its last-focused item; returning to a screen
   restores its last-focused row.
6. The focused element and its label are fully on screen after every move.
7. Down lands on the element visually below. No diagonal jumps.
8. Never swipe-only navigation [Official, Android TV]. Use the system
   keyboard and dictation for text entry.

Brightness: no full-screen white panels over video, large text over video at
85–90% white, dark scrims behind player chrome [House, after ITU-R BT.2408's
203 cd/m² graphics white]. All static chrome hides during playback so OLED
panels do not burn in.

No platform publishes control auto-hide time, focus scale, skip-intro timing
or next-episode countdown. Ours: controls hide after 5 s, never while paused
or while a picker is open · focused card scale 1.05–1.08 · skip 10 s.

## 4. Media patterns — Cinema

- **Home:** Continue Watching, then Next Up, then Recently Added per library,
  then collections. The user's library is the hero. No autoplaying carousel.
- **Library:** Grid, Rows and List share one data set and one sort. Sort and
  filters are visible chips. Large libraries get a jump bar.
- **Poster columns:** compact 2–3 · medium 4–5 · expanded 6 · large 7–8 ·
  extra-large 8–10 · tvOS 6–7 · Android TV about 9, with two full rows on the
  first screen [House]. Where a client has a Poster size setting, these are
  its Medium.
- **Item detail, top to bottom:** backdrop with scrim and title · one line of
  metadata · quality pills · Play or Resume with time left · secondary
  actions · one line showing the current audio, subtitle and version choice
  that opens a picker · two or three lines of synopsis · episodes · cast and
  related. Technical media detail lives in an Info panel, never inline. On TV
  everything down to the synopsis fits the first screen.
- **Player:** the platform player wherever one exists (AVKit on Apple, Media3
  on Android), with audio and subtitles in its transport bar. Quality pills
  and a Direct Play / Direct Stream / Transcode badge sit beside the title,
  appear and hide with the controls, and name the reason when transcoding.
  Trick-play thumbnails for anything over 15 minutes.
- **Live TV:** over playing video, Up and Down change channel, Select opens a
  mini-guide across the lower third, and Back closes the guide before it
  leaves the player. Video keeps playing behind the guide. The full guide has
  channels as rows, time across the top, a "now" line and a jump-to-now
  control.

## 5. Operator patterns — Curator, Runner, Cinema settings

One status vocabulary across the suite, each with a fixed icon, label and
colour role: Queued (neutral) · Running (accent) · Paused (neutral-strong) ·
Completed (success) · Stalled (warning) · Failed (danger, with the reason and
Retry).

- **Background work is attributable.** Every job shows what it is, why it is
  running (who or what asked), where (node and device), what it costs,
  progress with time left, and Stop. Scheduled work also offers Pause and
  Skip this run.
- **Pipelines are steppers.** Each step carries a timestamp and a reason.
  A failed step says why in plain words and offers the next action.
- **Tables:** rows 32 compact · 40 default · 48 comfortable, numbers
  right-aligned in tabular figures, one unit convention suite-wide. Selecting
  rows replaces the toolbar with a batch bar showing the count.
- **Settings:** grouped rows of label, control and at most one line of help.
  Longer explanation goes behind a disclosure. Each setting exists in exactly
  one place. Dangerous actions sit in their own group at the bottom.

## 6. Colour and themes

- Cinema defaults dark: viewing happens in dim rooms and the artwork leads
  [House]. Curator and Runner follow the system, because dark text on light
  reads measurably better at small sizes [Evidence, Piepenbrock et al.].
  Every client offers System, Light and Dark.
- Dark surfaces are near-black, not black, and get lighter as they rise.
  True black is for the video canvas and letterboxing only.
- Dark accents are lighter and less saturated than their light-theme
  counterparts. Surfaces are separated by thin low-contrast borders in dark
  and by border plus soft shadow in light.
- Light backgrounds are off-white; text is near-black, not `#000`.
- Status hues differ in lightness as well as hue, and never appear without
  an icon.
- Translucent materials belong to navigation chrome. No body text, metadata
  or quality pills on glass over moving video.

## 7. Anti-patterns — each one has shipped here

1. Content below the bottom of a TV screen that focus cannot scroll to.
2. Controls with no D-pad path, and regions focus can enter but not leave.
3. Live TV overlays that pause or hide the video, or need several Backs.
4. Rows that hide the next row, mix aspect ratios or forget focus.
5. A variable-length list in a fixed-height scroll box with empty space
   below it.
6. The same setting, node card or status summary in two places.
7. Paragraphs of prose above settings controls.
8. Status shown by colour alone; saturated accents on dark; white panels over
   HDR video.
9. Hover-only actions; swipe-only TV navigation; custom TV keyboards.
10. Spinners with no explanation; GPU or disk work with no owner, reason or
    stop control.
11. Confirm dialogs for reversible actions, and none for deleting media.
12. Hard-coded hex or pixel values in component code.

## 8. Pre-merge checklist — run it against every UI change

Structure:

- [ ] Destination names and order match the other clients.
- [ ] One primary action; on TV it is the default focus.
- [ ] Back restores the previous place, scroll and focus.
- [ ] Empty, loading, error and offline states exist.

Layout:

- [ ] One vertical scroll container. No fixed-height list boxes.
- [ ] No duplicated section or setting.
- [ ] Spacing, radii, colours and durations come from tokens.
- [ ] Holds at every breakpoint and in resizable iPad windows.
- [ ] TV: content inside the safe area, not inset twice.
- [ ] TV: the focused element and its label are fully visible, including the
      last row of a detail page.

Focus and input:

- [ ] TV: focus map reviewed; every control reachable; Back exits every
      overlay; focus memory per row and per screen.
- [ ] Keyboard: full tab order and a visible ring, never under sticky chrome.
- [ ] Hover-only actions also exist in a visible menu.
- [ ] Targets meet §2.

Colour:

- [ ] Text passes 4.5:1 in both themes, including over scrims.
- [ ] Status is icon plus label plus colour.
- [ ] No translucency behind body text.

Media:

- [ ] Detail: Play or Resume first and focused; technical detail in Info.
- [ ] Player: quality pills and the playback-method badge present, hiding
      with the controls.
- [ ] Live TV: video keeps playing; Back closes the overlay first.

Operations:

- [ ] Any job over 10 s shows what, why, where, progress and Stop.
- [ ] Destructive actions confirm by name; reversible ones offer Undo.
- [ ] Settings rows are label, control and one line of help.
