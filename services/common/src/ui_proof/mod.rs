//! UI proof: each acceptance criterion a person can see, shown in a real
//! browser on the pull request's head and on its base, with the frames,
//! a video and a trace kept as the evidence.
//!
//! A change to a page used to be checked by loading the page and taking a
//! picture (`crate::preview`): nothing was clicked, nothing was typed, and
//! nothing showed what the page did before the change. Here:
//!
//! - **The model writes the scenario, CoderHelm's driver runs it**
//!   ([`scenario`]). For each criterion the model writes a short scenario
//!   (3 to 12 steps) in a fixed JSON form whose locators are the page's
//!   accessibility tree only (a role and its name, a label, a text, a
//!   placeholder). The driver (`services/worker/ui_proof/driver.mjs`) runs
//!   it with CoderHelm's own pinned Playwright and Chromium inside the
//!   sandbox; the model never drives the browser and nothing it writes is
//!   run as code.
//! - **Head and base, both** ([`Side`]): the head on the pull request's
//!   preview, else the app started in the sandbox from the repository's own
//!   serve script (its port read from the server's ready line, never
//!   guessed), else the team's CI end-to-end job; the base on staging, else
//!   the base branch's own preview, else the base started in the sandbox.
//! - **Per assertion** ([`Assertion`]): a frame at 1280 and at 390 wide (cut
//!   to the element it checks, the whole viewport kept beside it), its
//!   result and error; per scenario and side a video (MP4) with a GIF of the
//!   decisive moment, a Playwright trace, the console errors and the failed
//!   requests.
//! - **Budgets** ([`BUDGET`]): at most [`MAX_SCENARIOS`] scenarios, 90
//!   seconds per scenario on each side, six minutes in all. What a budget
//!   cut is named, never dropped silently ([`State::cut`]).
//! - **Redaction before anything leaves the sandbox** ([`redact`]): password
//!   inputs, the team's hidden fields and `[data-private]` are masked in
//!   every frame and in the video; every frame is read by OCR for the
//!   secret values CoderHelm holds and for email and phone patterns, and a
//!   frame that still matches is dropped and named ([`State::dropped`]).
//! - **On the pull request** ([`present`]): a "UI proof" block rebuilt on
//!   every push (a before and after table per criterion and one inline GIF),
//!   and a "CoderHelm UI proof" check, neutral unless the repository turned
//!   on "UI proof required", always saying what wasn't verified and why.
//! - **Egress** ([`egress_hosts`]): the hosts the found preview and base
//!   live on are added to the sandbox's allowlist for this run's build only.
//!
//! Pure: no I/O. The worker's `passes::ui_proof` reads GitHub, runs the
//! sandbox and keeps the media on CoderHelm's own screenshots ref.

use serde::{Deserialize, Serialize};

pub mod driver;
pub mod present;
pub mod redact;
pub mod scenario;
pub mod screens;

#[cfg(test)]
mod tests;

/// The run attribute holding the [`State`] JSON.
pub const FIELD: &str = "ui_proof";
/// The check run's name on the pull request.
pub const CHECK_NAME: &str = "CoderHelm UI proof";
/// The heading of the block in the pull request's description.
pub const HEADING: &str = "### UI proof";

/// Scenarios run per head at most: each runs on two sides.
pub const MAX_SCENARIOS: usize = 6;
/// Steps a scenario has at least and at most.
pub const MIN_STEPS: usize = 3;
pub const MAX_STEPS: usize = 12;

/// The time budgets the driver keeps, in milliseconds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Budget {
    /// One scenario on one side.
    pub side_ms: u64,
    /// Every scenario on both sides.
    pub total_ms: u64,
    /// One action or assertion waits at most this long.
    pub step_ms: u64,
    /// The redaction's OCR over every frame, after the scenarios.
    pub ocr_ms: u64,
}

/// 90 seconds per scenario and side, six minutes in all.
pub const BUDGET: Budget = Budget {
    side_ms: 90_000,
    total_ms: 360_000,
    step_ms: 10_000,
    ocr_ms: 240_000,
};

/// The GIF of the decisive moment: at most this size, this wide.
pub const GIF_MAX_BYTES: u64 = 5 * 1024 * 1024;
pub const GIF_WIDTH: u32 = 640;
/// A trace larger than this is not kept (it is named instead).
pub const TRACE_MAX_BYTES: u64 = 25 * 1024 * 1024;

/// The packages the driver installs, pinned: CoderHelm's own, never the
/// repository's.
pub const PACKAGES: &[&str] = &[
    "tesseract.js@7.0.0",
    "@tesseract.js-data/eng@1.0.0",
    "@ffmpeg-installer/ffmpeg@1.1.0",
];

/// The reading's version: a state of an older one is made again.
pub const READER: u32 = 1;

// ── where each side runs ─────────────────────────────────────────────────

/// How one side was reached.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum How {
    /// Not reached.
    #[default]
    None,
    /// The pull request's own preview (head).
    Preview,
    /// The base branch's shared deployment.
    Staging,
    /// The base branch's own preview deployment.
    BasePreview,
    /// The app started in the sandbox from the repository's serve script.
    LocalApp,
    /// The team's CI end-to-end job: its result, no scenario run.
    Ci,
    /// A new iOS simulator on a person's Mac (`runner_api::native`).
    Simulator,
    /// A new Android emulator on a person's Mac.
    Emulator,
    /// A desktop app's own window on a person's Mac (Electron).
    DesktopApp,
    /// The repository's own screenshot test pictures, at the base and at
    /// the head: no scenario run.
    ScreenshotTests,
    /// A native app's web build, run by the web driver: the web version of
    /// the app, not the native app.
    WebBuild,
}

impl How {
    pub fn words(self) -> &'static str {
        match self {
            How::None => "not reached",
            How::Preview => "the preview",
            How::Staging => "staging",
            How::BasePreview => "the base branch's preview",
            How::LocalApp => "the app started in the sandbox",
            How::Ci => "the CI end-to-end job",
            How::Simulator => "an iOS simulator on a Mac",
            How::Emulator => "an Android emulator on a Mac",
            How::DesktopApp => "the desktop app's own window",
            How::ScreenshotTests => "the repository's screenshot tests",
            How::WebBuild => runner_api::native::WEB_NOT_NATIVE,
        }
    }

    /// A native app ran there (a simulator, an emulator, a desktop window).
    pub fn native(self) -> bool {
        matches!(self, How::Simulator | How::Emulator | How::DesktopApp)
    }

    /// A browser ran the scenarios there.
    pub fn browsed(self) -> bool {
        matches!(
            self,
            How::Preview
                | How::Staging
                | How::BasePreview
                | How::LocalApp
                | How::Simulator
                | How::Emulator
                | How::DesktopApp
                | How::WebBuild
        )
    }
}

/// One side (head or base) and how it was reached.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Side {
    pub how: How,
    /// The host it was reached on ("" for the app in the sandbox).
    pub host: String,
    /// What was tried and why it couldn't be reached, one line; for a side
    /// reached through a fallback, why the earlier ways weren't used.
    pub why: String,
    /// The serve script and the port its ready line named, for the app in
    /// the sandbox (`npm run dev`, port 5173).
    pub local: String,
    /// The CI job read instead, and its result, for [`How::Ci`].
    pub ci: String,
}

impl Side {
    /// A short phrase for the tables: "the preview", "staging".
    pub fn label(&self) -> String {
        match self.how {
            How::LocalApp if !self.local.is_empty() => {
                format!("the app started in the sandbox ({})", self.local)
            }
            How::Ci if !self.ci.is_empty() => format!("the CI end-to-end job ({})", self.ci),
            How::Simulator | How::Emulator | How::DesktopApp if !self.local.is_empty() => {
                format!("{} ({})", self.how.words(), self.local)
            }
            h => h.words().to_string(),
        }
    }
}

// ── what the driver records ──────────────────────────────────────────────

/// One assertion of a scenario on one side.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Assertion {
    /// What a person sees, as the scenario says it.
    pub says: String,
    /// `None`: not run (a budget, an earlier step that failed).
    pub passed: Option<bool>,
    /// Why it failed or wasn't run, one line.
    pub error: String,
    /// The frame at 1280 wide, cut to what the assertion is about (the
    /// element it checks, or the page's content): an address once kept, a
    /// file name before.
    pub desktop: String,
    /// The whole viewport at 1280 wide.
    pub desktop_full: String,
    /// The frame at 390 wide, cut the same way.
    pub phone: String,
    /// The whole viewport at 390 wide.
    pub phone_full: String,
    /// The same assertion on the phone-width run.
    pub phone_passed: Option<bool>,
}

/// One scenario on one side.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct Leg {
    /// The scenario ran (some of it may have been cut).
    pub ran: bool,
    /// Why it didn't run, or was cut, one line.
    pub why: String,
    pub assertions: Vec<Assertion>,
    /// The video of the run (MP4).
    pub video: String,
    /// The decisive moment as a GIF.
    pub gif: String,
    /// The Playwright trace (zip).
    pub trace: String,
    pub console_errors: Vec<String>,
    pub failed_requests: Vec<String>,
    pub secs: f32,
}

impl Leg {
    /// Every assertion ran and passed.
    pub fn passed(&self) -> bool {
        self.ran
            && !self.assertions.is_empty()
            && self.assertions.iter().all(|a| a.passed == Some(true))
    }

    /// The first assertion that ran and failed.
    pub fn failed(&self) -> Option<&Assertion> {
        self.assertions.iter().find(|a| a.passed == Some(false))
    }

    /// The first assertion that didn't run.
    pub fn not_run(&self) -> Option<&Assertion> {
        self.assertions.iter().find(|a| a.passed.is_none())
    }

    /// The decisive frame: the first failed assertion's, else the last
    /// assertion's, at `width` (`desktop` or `phone`).
    pub fn decisive(&self, width: &str) -> &str {
        let a = self.failed().or_else(|| self.assertions.last());
        match (a, width) {
            (Some(a), "phone") => &a.phone,
            (Some(a), _) => &a.desktop,
            (None, _) => "",
        }
    }
}

/// One criterion's proof.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct CriterionProof {
    pub criterion: String,
    pub page: String,
    /// The scenario's steps in words, for the run page.
    pub steps: Vec<String>,
    pub head: Leg,
    pub base: Leg,
    /// Why there is no scenario for it, one line.
    pub why: String,
}

/// What one criterion's proof came to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Verdict {
    /// Passes on the head and failed on the base: the change shows.
    Shown,
    /// Passes on the head and on the base: true before the change too.
    AlreadyTrue,
    /// Passes on the head; the base couldn't be run (why).
    HeadOnly(String),
    /// Fails on the head: the change doesn't do it yet (what failed).
    Fails(String),
    /// The head couldn't be run, or not all of it (why).
    Unverified(String),
}

impl Verdict {
    /// Counts as passing for a repository that requires the proof.
    pub fn passes(&self) -> bool {
        matches!(
            self,
            Verdict::Shown | Verdict::AlreadyTrue | Verdict::HeadOnly(_)
        )
    }
}

impl CriterionProof {
    pub fn verdict(&self) -> Verdict {
        if !self.why.is_empty() {
            return Verdict::Unverified(self.why.clone());
        }
        if !self.head.ran {
            return Verdict::Unverified(if self.head.why.is_empty() {
                "the scenario didn't run on the head".into()
            } else {
                self.head.why.clone()
            });
        }
        if let Some(a) = self.head.failed() {
            let err = crate::truncate_str(a.error.trim(), 200);
            return Verdict::Fails(if err.is_empty() {
                format!("\"{}\" failed", a.says)
            } else {
                format!("\"{}\" failed: {err}", a.says)
            });
        }
        if let Some(a) = self.head.not_run() {
            let why = if a.error.is_empty() {
                self.head.why.as_str()
            } else {
                a.error.as_str()
            };
            return Verdict::Unverified(format!("\"{}\" wasn't run: {why}", a.says));
        }
        if self.head.assertions.is_empty() {
            return Verdict::Unverified("the scenario asserts nothing".into());
        }
        if !self.base.ran {
            return Verdict::HeadOnly(if self.base.why.is_empty() {
                "the base wasn't run".into()
            } else {
                self.base.why.clone()
            });
        }
        if self.base.failed().is_some() {
            Verdict::Shown
        } else if self.base.passed() {
            Verdict::AlreadyTrue
        } else {
            Verdict::HeadOnly(
                self.base
                    .not_run()
                    .map(|a| format!("\"{}\" wasn't run on the base: {}", a.says, a.error))
                    .unwrap_or_else(|| "the base run asserted nothing".into()),
            )
        }
    }
}

/// What the run records about the UI proof of its pull request's head.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct State {
    pub head: String,
    /// The base branch.
    pub base_ref: String,
    /// When it was made (RFC 3339).
    pub at: String,
    /// The change touches a screen. False: nothing ran and [`State::why`]
    /// says why.
    pub screen: bool,
    /// One line: why no proof was run, or why it stopped as a whole.
    pub why: String,
    pub head_side: Side,
    pub base_side: Side,
    pub criteria: Vec<CriterionProof>,
    /// What a budget cut, one line each.
    pub cut: Vec<String>,
    /// Frames, videos and traces the redaction dropped, one line each
    /// naming which and why.
    pub dropped: Vec<String>,
    /// The repository requires the proof ("UI proof required").
    pub required: bool,
    pub secs: f32,
    pub reader: u32,
}

impl State {
    pub fn to_json(&self) -> String {
        serde_json::to_string(self).unwrap_or_default()
    }

    pub fn from_json(s: &str) -> Option<State> {
        serde_json::from_str(s).ok()
    }

    /// Each criterion's verdict.
    pub fn verdicts(&self) -> Vec<(&CriterionProof, Verdict)> {
        self.criteria.iter().map(|c| (c, c.verdict())).collect()
    }

    /// The criteria that fail on the head.
    pub fn failing(&self) -> Vec<&CriterionProof> {
        self.criteria
            .iter()
            .filter(|c| matches!(c.verdict(), Verdict::Fails(_)))
            .collect()
    }

    /// What wasn't verified, `(what, why)` each: criteria the head couldn't
    /// run, bases that couldn't run, budget cuts and dropped frames. Never
    /// empty while something wasn't.
    pub fn unverified(&self) -> Vec<(String, String)> {
        let mut out: Vec<(String, String)> = Vec::new();
        if !self.screen && !self.why.is_empty() {
            return out;
        }
        if self.criteria.is_empty() && !self.why.is_empty() {
            out.push(("every criterion".into(), self.why.clone()));
        }
        for c in &self.criteria {
            match c.verdict() {
                Verdict::Unverified(w) => out.push((format!("\"{}\"", c.criterion), w)),
                Verdict::HeadOnly(w) => out.push((format!("\"{}\" on the base", c.criterion), w)),
                _ => {}
            }
        }
        for c in &self.cut {
            out.push(("budget".into(), c.clone()));
        }
        for d in &self.dropped {
            out.push(("redaction".into(), d.clone()));
        }
        out
    }

    /// The proof is settled for `head`: a reading of this version made it.
    pub fn settled(&self, head: &str) -> bool {
        self.head == head && self.reader >= READER
    }
}

/// Whether the UI proof of `head` is still to be made: the head's preview
/// reading is settled (`preview_settled`), the change has a visible surface
/// (`visible`, the preview's stage isn't "not needed"), and the proof kept
/// (`stored`) is of another head or an older reading.
pub fn due(stored: &str, head: &str, preview_settled: bool, visible: bool) -> bool {
    if head.is_empty() || !preview_settled || !visible {
        return false;
    }
    State::from_json(stored).is_none_or(|s| !s.settled(head))
}

// ── egress ───────────────────────────────────────────────────────────────

/// The host of an `https://` or `http://` address.
pub fn host_of(url: &str) -> Option<String> {
    let rest = url
        .strip_prefix("https://")
        .or_else(|| url.strip_prefix("http://"))?;
    let host = rest.split(['/', '?', '#']).next()?;
    let host = host.rsplit('@').next()?.split(':').next()?;
    (!host.is_empty()).then(|| host.to_ascii_lowercase())
}

/// The registries a repository's own install reaches when its app is
/// started in the sandbox.
pub const INSTALL_HOSTS: &[&str] = &["registry.npmjs.org", "registry.yarnpkg.com"];

/// The hosts one proof's build may reach beyond the team's allowlist: the
/// package registry and browser download the driver needs, the found
/// preview's and base's hosts, and the registries when an app is started
/// in the sandbox. Added to this build only (`EGRESS_ALLOW` is per build),
/// never to the team's list and never to another run's build.
pub fn egress_hosts(head_url: &str, base_url: &str, local: bool) -> Vec<String> {
    let mut out: Vec<String> = crate::preview::CAPTURE_HOSTS
        .iter()
        .map(|h| h.to_string())
        .collect();
    if local {
        out.extend(INSTALL_HOSTS.iter().map(|h| h.to_string()));
    }
    for u in [head_url, base_url] {
        if let Some(h) = host_of(u) {
            if h != "localhost" && h != "127.0.0.1" {
                out.push(h);
            }
        }
    }
    let mut seen = std::collections::HashSet::new();
    out.retain(|h| seen.insert(h.clone()));
    out
}

/// The command that runs the driver (saved as `driver.mjs`, its config as
/// `config.json`): CoderHelm's pinned Playwright and browser, the OCR and
/// the video encoder, all from the package registry.
pub fn command() -> String {
    format!(
        "npm init -y >/dev/null 2>&1; npm i --no-save --no-audit --no-fund playwright@{} {} >/dev/null 2>&1 && {} && node driver.mjs",
        crate::preview::PLAYWRIGHT,
        PACKAGES.join(" "),
        crate::e2e::test_package::BROWSER_INSTALL
    )
}
