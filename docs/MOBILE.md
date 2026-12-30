# Mobile — watch and control nzbd from iPhone, iPad, and Android

Companion to [USAGE.md](USAGE.md) (the daemon and browser UI) — this is how
to run the native mobile client in [`mobile/`](../mobile/).

The app is one Expo SDK 57 / React Native codebase for iOS, iPadOS, and
Android. It talks directly to nzbd's native `/api/v1` surface; there is no
web view and no service in between your device and the daemon.

> The app can use plain HTTP because many nzbd servers live on a trusted LAN.
> Plain HTTP exposes the NZB, queue metadata, and password or token to anyone
> who can observe that network. Use HTTPS through a trusted certificate when
> the connection leaves your LAN. The app does not bypass certificate checks.

## What the app controls

| Surface | Behavior |
|---|---|
| Queue state | Reads the full status and job snapshot from the SSE stream; polls every 5 seconds when that stream is stale |
| Whole queue | **Downloads** and **Post-processing** toggles pause and resume each lane independently |
| Storage | One row per filesystem, named processing or completed, with capacity and a three-minute write/read graph and current rates (same sources as the web: device-wide, this host's NFS traffic, or Runner's own I/O on FUSE/SMB) |
| One job | Pause · resume · move top/up/down/bottom · remove from the queue |
| Add | Picks an NZB or torrent file, or accepts a magnet / HTTP torrent URL |
| Discovery | Scans the local network for nzbd's `_nzbd._tcp` DNS-SD service and fills the server address when selected |
| History | Lists completed, failed, and removed jobs with size, health, completion time, pickup state, and retained job details |
| Logs | Shows the recent system and job log, refreshes every 4 seconds, and can include per-file detail |
| Providers | Shows the live rate and blocked state of every configured news server |
| Authentication | Basic username/password or bearer token, stored in iOS Keychain or Android Keystore |
| Display | Classic/Plex/Theater/Marquee navigation, fifteen color schemes including Marquee, and independent Auto/Light/Dark appearance, stored on the device |

The installed build's version must change for a phone to take a new build,
and device builds read it from the committed native projects
(`android/app/build.gradle`, the iOS `project.pbxproj` and `Info.plist`), not
from `app.json`. A release bumps all four together; `app-version-test`
fails when they disagree.

Removing a job leaves downloaded files in place. When the daemon can park the
job in history, the success message says it can be restored there. The mobile
History tab is read-only; use the browser UI for restore, hide, record delete,
and delete-files actions. Mobile requests carry `X-Nzbd-Role: operator`, so
opening History does not claim that the app imported a job or replace its
`picked_up_by` attribution.

## Queue activity and torrent seeding

The native queue uses the same lifecycle rules as the web: Downloading,
Fetching NZB, Fetching torrent metadata, Checking torrent files,
post-processing stages, Seeding, Completed, and Waiting. For an ordinary seed
source, Completed means its verified payload is retained with seeding stopped;
it does not mean a library import or a move to History. An acquisition child
completes through publication and handoff instead of this seed-retention rule.
Checking, missing files, and failures take precedence over stale readiness.

Tap Seeding, Completed, or Waiting to collapse it. Counts and transfer totals
continue updating while cards are hidden. The device remembers these display
choices across connections and restarts; all groups initially open. A failed
preference read defaults to expanded groups, and a failed save still keeps
your choice for that session.

Expand a torrent card for its upload, ratio, peer, readiness, and seed-duration
facts. Seeding options can copy category/global defaults, stop after download,
keep seeding, or stop at the first ratio/time limit reached. Saving a policy
does not restart a stopped torrent: use Start seeding separately. A reached
policy offers Seeding options directly. If a server refuses a restart with an
ambiguous 404, the app refreshes that job before deciding whether to open
options or report that it has left the queue.

A held job's card (status **held**) shows three things: the cause and Runner's
message (`out of space: storage full`), `retries paused` when you paused it,
and `Fails as hold expired in 23h 10m unless it recovers`. Every hold is
environmental and automatic, so the one button is **Pause retries** while
Runner is retrying and **Retry** once you have paused it; there is no hold
that waits for a person. The countdown comes from the daemon's
`deadline_unix` (or, from an older daemon, `deadline_in_s`). The app has no
Files tab; parked sources are in the browser UI.

Missing files offers Re-download missing files. Failed torrents offer removal
with the existing keep/delete-files choice. Disk holds explain automatic
recovery when space is available; a resume button is not a disk-space remedy.
The new sections do not expose NZB stage timers or health for torrents, nor
queue-move and priority controls for seeds. Older daemons can omit lifecycle
fields; the app falls back to generic status. Unknown states remain visible,
and an unsupported policy endpoint reports an error without breaking the queue.

A managed torrent acquisition is labeled **Torrent acquisition** and names its
separate seed source. It uses ordinary post-processing, scoped **Keep on
failure**, pause, retry and removal controls. It has no seed options, upload or
peer counters, donor-file deletion choice, or seed-resume fallback. Removing
the child leaves the seed source and its seeding policy unchanged. A held child
keeps the same **Retry** or **Pause retries** action as any other processing job.
Before copying, it says **Waiting for seed source**; while making its private
copy it says **Copying seed files**. Network transfer and seeding belong to the
separate source, not the child copy interval.

A pending cluster source check is shown on the job card and detail panel,
including its owner, reason and next check when known. **Source needs review**
means the exact source proof changed; it does not mean recovery succeeded.
While a marker remains, one bounded observation refresh runs every five
seconds even on a healthy live stream. Generic ticks retain the last detailed
observation; a newer control or acknowledged result clears it. Late detail
responses cannot revive cleared markers. Existing pause, removal and Keep controls
remain available according to the job's current state.

When a cross-node Keep change is durably requested but an exact source owner
has not acknowledged it, the control says **Requested Keep** and **Waiting for
source owners**. Desired Keep is not confirmation that protection was applied;
this pending state survives refresh and reconnect. An already absent source
remains unavailable: requesting Keep cannot restore deleted bytes.

[The parity status page](archive/MOBILE_QUEUE_PARITY_STATUS.md) separates implementation
and test evidence from iOS/Android distribution evidence.

## Run it locally

Expo SDK 57 requires Node.js 22.13 or newer, iOS 16.4 or newer, or Android 7
or newer. Xcode is needed for an iOS build; Android Studio and an Android SDK
are needed for Android.

```bash
cd mobile                 # enter the React Native package
npm install               # install the lockfile-pinned dependencies
npm run ios               # build and run the iPhone/iPad simulator app
npm run android           # build and run an Android emulator or device
npm run ios:device        # install a self-contained build on an Apple device
```

`npm run ios:device` uses Xcode's Release configuration so the installed app
embeds its JavaScript bundle and keeps working when this Mac and Metro are
offline. Xcode and `expo run:ios` otherwise default to Debug; a Debug build is
only for active development and stops at the splash screen with “No script
URL provided” whenever Metro is not running.

The `ios/` and `android/` projects are committed so they open directly in
Xcode and Android Studio. `app.json` plus its Expo config plugins are the
authoritative configuration inputs. After changing either, run
`npx expo prebuild --clean`, review the regenerated native-project diff, and
commit it with the configuration change.

On the first screen, select a server under **Nearby nzbd** or enter an address
the device itself can reach. A bare hostname or IP address gains nzbd's
default port automatically, so `nuc3` becomes `http://nuc3:6789`. Accept the
Local Network prompt on iOS so the list can populate. Do not enter `localhost`
unless nzbd is running on the phone. Add a bearer token, or the configured
control username and password. Open servers need neither.

The daemon advertises only after it has a reachable listener. A default
loopback-only server is intentionally invisible. Enable LAN listening and
leave discovery on in `nzbd.toml`:

```toml
[api]
bind = "0.0.0.0:6789"
discovery = true
```

Discovery stays inside the local multicast domain; it does not cross a VPN,
router, or VLAN unless that network explicitly reflects mDNS. The advertised
TXT record contains the API path, TLS flag, accepted authentication modes,
and server version—not credentials or queue contents. Manual entry remains
available when multicast is blocked. Android emulators do not reliably pass
mDNS traffic, so verify discovery on a physical Android device before release.

A daemon in a bridged Docker container cannot send multicast onto the host's
physical LAN. Use the `nzbd-discovery` host-network companion in
[`examples/docker-compose/docker-compose.yml`](../examples/docker-compose/docker-compose.yml),
or run `nzbd advertise --name <host> --port 6789` directly on the host.

## Verify a change

```bash
cd mobile
npm run typecheck          # strict TypeScript contract check
npm test                   # API formatting and incremental SSE parser tests
npm run doctor             # Expo dependency and app-config compatibility
npm run export             # bundle every declared platform without a device
```

`npm run export` is the closest fast check to a native compile: Metro must
resolve every screen, native module, and asset. Run `npm run ios` and
`npm run android` before a release because a JavaScript bundle cannot prove
Xcode signing, Android SDK setup, local-network permissions, or document
provider behavior on a real device.

## Build a signed Android release

The committed development keystore signs debug builds only. Android release
artifact tasks fail closed unless all four upload-key settings are supplied;
the build never silently falls back to the public debug key.

Generate and back up a private upload key outside the repository. For example:

```bash
keytool -genkeypair -v -storetype PKCS12 \
  -keystore /private/path/nzbd-upload-key.p12 \
  -alias nzbd-upload -keyalg RSA -keysize 2048 -validity 10000
```

Put the settings in `~/.gradle/gradle.properties`, which must remain outside
version control and readable only by your account:

```properties
NZBD_ANDROID_STORE_FILE=/private/path/nzbd-upload-key.p12
NZBD_ANDROID_STORE_PASSWORD=replace-with-the-store-password
NZBD_ANDROID_KEY_ALIAS=nzbd-upload
NZBD_ANDROID_KEY_PASSWORD=replace-with-the-key-password
```

Then build the Play Store bundle:

```bash
chmod 600 ~/.gradle/gradle.properties
cd mobile/android
./gradlew bundleRelease
```

The same four names can be supplied as environment variables in a protected
build environment. Treat this key as the Google Play App Signing upload key:
keep an offline backup, restrict access, and do not commit either the key or
its passwords.

## iPad is a first-class layout

The iOS target declares tablet support and leaves full-screen mode off, so it
participates in iPad Split View and Stage Manager. At 820 points and wider,
queue rows stay in the main column while rates and providers move into a
fixed sidebar. Below that width the same information stacks for phone and
narrow split-screen windows. Rotation is not locked.

## Display choices preserve the original as Classic

Open **Display** from the dashboard header or connection screen. Layout,
color scheme, and appearance are separate choices:

- **Classic** is the native layout nzbd shipped before the selector and stays
  the default. **Plex** pins the navigation strip on wide screens and moves it
  to the bottom on phones. **Theater** turns the primary tabs into a wide top
  deck. **Marquee** is a trial of the suite's shared design (see below).
- **Color scheme** offers Classic, Terminal, noirr, Amber, Giallo, Silver,
  Void, VHS, Paper, Tide, Panoptic, Redline, Burnt Pumpkin, Copper, and
  Marquee. Classic keeps the previous native colors.
- **Appearance** defaults to Auto, follows the device, and can be held on
  Light or Dark. Void, VHS, Panoptic, Redline, Burnt Pumpkin, and Copper are
  midnight-only, so they remain dark even if Light is selected.

### Marquee

Marquee is the layout and palette from the
[Marquee design contract](MARQUEE_DESIGN_CONTRACT.md), added as a choice so it
can be tried and switched back from. Layout and palette stay independent:
Marquee navigation works with any color scheme, and the Marquee colors work
with any layout. Choosing another option restores it at once, with no restart.

| Choice | What changes |
|---|---|
| Marquee layout, phone | Queue · History · Logs sit in a floating pill at the bottom; the selected tab is on the raised surface in the accent text color. Tabs are at least 48 pt tall |
| Marquee layout, wide screen (820 pt and up) | The same pill, centred at the top |
| Marquee layout, queue | Every job card leads with a status badge — icon, label and color — from the suite vocabulary: Queued, Running, Paused, Completed, Stalled (held work, a torrent waiting for disk space), Failed. The job's own wording follows when it adds something. The badge is part of the card's one button for screen readers, not a stop of its own, and its glyph is not read. Cards sit on the surface color with the section stripe kept at the left edge |
| Marquee layout, History | The status pill becomes an icon and label in the status color: the vocabulary's word, then the daemon's verdict as written (`Completed · SUCCESS/ALL`, `Failed · FAILURE/PAR`); a deleted entry keeps only its own word |
| Marquee layout, primary actions | Add a download, Add to queue and Save policy become full-width accent buttons, 48 pt tall. Connect gets the same height and shape but keeps its half of the row it shares with Test connection. |
| Marquee layout, touch targets | Display, Done, display and priority choices, action buttons and navigation tabs reserve at least 48 × 48 pt on Apple devices and 48 × 48 dp on Android. Choices wrap, and the Add form scrolls below Close |
| Marquee palette | Blue-violet accent on blue-tinted neutrals, in light and dark, with the contract's exact values |

The Marquee palette's soft fills in light mode (the notice and error banners,
History's completed pill) are 7% tints rather than the 14% the other schemes
use, so status text on them still reaches 4.5:1. A unit test
(`mobile/__tests__/marquee-contrast-test.ts`) measures every text-on-surface
pair the app draws with the Marquee palette, in both modes, against WCAG 2.2.

All three settings are stored in iOS Keychain or Android Keystore. A stored
choice this build does not recognise, such as one written by a newer build,
is ignored and the default applies. Existing
theme choices migrate through the original `nzbd.theme.v1` key; an upgrade
therefore changes neither appearance nor navigation until you choose a new
option.

## Network and certificate behavior

`app.json` opts Android into cleartext traffic and gives iOS an
`NSBonjourServices` declaration, a local-network usage string, and an App
Transport Security exception. Those settings exist because Bonjour access
must be declared and a user-entered private IP cannot be enumerated as an ATS
exception at build time. They permit discovery and HTTP; they do not make the
connection private.

Expo SDK 57 currently targets Android API 36, where the normal `INTERNET`
permission still grants local-network access. Android 17 enforces a separate
permission for apps once they target API 37. When this project raises its
target SDK, add the `ACCESS_LOCAL_NETWORK` runtime flow or move discovery to
Android's user-mediated NSD picker at the same time; do not silently ship the
target bump with discovery broken. See Android's
[local-network permission guide](https://developer.android.com/privacy-and-security/local-network-permission).

HTTPS still uses the platform trust store. A self-generated nzbd certificate
must be trusted on the device before the app can connect, or nzbd should sit
behind a reverse proxy with a certificate the device already trusts. There
is deliberately no "ignore certificate errors" switch: that would also hide
an intercepted connection.

## Deliberate limits

- **No remote-access relay.** You provide network reachability with LAN,
  VPN, or a reverse proxy; the app never publishes nzbd to the internet.
- **No background transfer or notifications.** Queue watching is live while
  the app is active. The daemon keeps downloading when it is closed.
- **No settings or history editor.** History and logs are visible, but the
  browser UI remains the administration surface for configuration and
  destructive history actions.
- **One saved server.** Credentials and the current origin are one small
  secure-store record. A server switch replaces that record.

## Code map

| Path | Job |
|---|---|
| [`mobile/App.tsx`](../mobile/App.tsx) | Loads the saved connection and selects setup or dashboard |
| [`mobile/src/api/`](../mobile/src/api/) | Native API types, authenticated requests, status formatting, and SSE parsing |
| [`mobile/src/discovery/`](../mobile/src/discovery/) | DNS-SD lifecycle plus safe conversion of advertised hosts into connection URLs |
| [`mobile/src/hooks/useNzbd.ts`](../mobile/src/hooks/useNzbd.ts) | Owns live-stream reconnects, stale polling, and mutations |
| [`mobile/src/screens/`](../mobile/src/screens/) | Connection, phone, tablet, queue-control, and NZB-picker UI |
| [`mobile/__tests__/`](../mobile/__tests__/) | Wire-shape and chunk-boundary regression tests |

## Dependency security patches

As of 2026-11-13, the lockfile updates compatible Expo/Jest dependencies
and uses fixed minimatch 11 for `@expo/fingerprint`. The licensed local
[`deepmerge`](../mobile/vendor/deepmerge/UPSTREAM.json) fork is explicitly named `@runner/deepmerge-compat` version 1.0.0, records
its deepmerge 4.3.1 origin, and changes destination writes to own data properties,
closing GHSA-gcqx-w48m-w2h4 without inventing an upstream release. Its seven
regressions run during `npm ci`; three fail on the original upstream code.
The complete mobile unit suite verifies Jest/Expo compatibility.

```bash
cd mobile                       # Use the app's lockfile and local override.
npm ci                          # Apply patches and execute security regressions.
npm run typecheck && npm test    # Verify the application and Jest integration.
npm audit                       # Review current registry dependency advisories.
```

A zero npm audit result covers the resolved registry graph. The local patch
requires source review and the regressions above; its provenance records the
original and modified SHA-256 hashes and includes the MIT license. Remove
the override only after a compatible upstream fix passes those regressions.
