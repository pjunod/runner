//! UI contrast test for the Marquee palette: parses its dark and light
//! tokens out of the embedded page (via node + `ui_contrast_harness.js`)
//! and fails any text-on-surface pair under WCAG 2.2's 4.5:1, as the
//! Marquee design contract §2 requires. It also pins the opt-in: Marquee is
//! offered in both pickers, and an unknown stored id still paints Classic.
//! And it pins the scoping: every CSS rule between the page's
//! `marquee:begin` / `marquee:end` comments must be anchored on the Marquee
//! layout or palette, and no CSS outside them may name Marquee.
//!
//! Needs `node` (present on GitHub runners and most dev machines);
//! self-skips with a notice otherwise. `NZBD_REQUIRE_TOOLS` (set in CI)
//! turns the miss into a loud failure.

use std::path::Path;
use std::process::Command;

#[test]
fn ui_marquee_palette_meets_contrast() {
    if Command::new("node").arg("--version").output().is_err() {
        if std::env::var_os("NZBD_REQUIRE_TOOLS").is_some() {
            panic!("`node` is required because NZBD_REQUIRE_TOOLS is set — install it in this environment");
        }
        eprintln!("SKIP ui_marquee_palette_meets_contrast: `node` not found");
        return;
    }

    let manifest = Path::new(env!("CARGO_MANIFEST_DIR"));
    let harness = manifest.join("tests/ui_contrast_harness.js");
    let ui = manifest.join("../nzbd-api/ui/index.html");
    assert!(ui.exists(), "embedded UI missing at {}", ui.display());

    let out = Command::new("node")
        .arg(&harness)
        .arg(&ui)
        .output()
        .expect("run node harness");
    assert!(
        out.status.success(),
        "UI contrast/scope harness failed:\n--- stdout ---\n{}\n--- stderr ---\n{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr),
    );
}
