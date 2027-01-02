//! UI proof: each acceptance criterion a person can see, shown in a real
//! browser on the pull request's head and on its base, with the frames,
//! a short video of the one or two flows that prove the change, and a trace
//! kept as the evidence. A choice per repository: off (the
//! default, nothing is spent), screenshots, or screenshots and video.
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
//!   result and error: passed, failed, or couldn't check, which is never
//!   counted as either. Per scenario and side a Playwright trace, the
//!   console errors and the failed requests.
//! - **The film** ([`MAX_FILMS`]): the scenarios that prove the change are
//!   filmed on both sides, every click visible, still time cut, a chapter
//!   per check. A saved sign-in runs before it, never on it.
//! - **Budgets** ([`BUDGET`]): at most [`MAX_SCENARIOS`] scenarios, 90
//!   seconds per scenario on each side, six minutes in all. What a budget
//!   cut is named, never dropped silently ([`State::cut`]).
//! - **Redaction before anything leaves the sandbox** ([`redact`]): password
//!   inputs, the team's hidden fields and `[data-private]` are masked in
//!   every frame and in the video; every frame is read by OCR for the
//!   secret values CoderHelm holds and for email and phone patterns, and a
//!   frame that still matches is dropped and named ([`State::dropped`]).
//! - **An Expo app** ([`expo`]) is proved on a hosted simulator instead,
//!   with a setting, a label and minutes of its own. Its frames are kept on
//!   the repository and shown on the pull request ([`State::on_simulator`]).
//! - **Private** ([`media`]): a browser's frames, videos and traces are kept in the
//!   install's own bucket for [`KEEP_DAYS`] days and opened only through the
//!   run page. GitHub gets words and a link: it can't promise that a picture
//!   put in a repository stays with the people who may see the run.
//! - **On the pull request** ([`present`]): a "UI proof" block rebuilt on
//!   every push (what was checked, and the link to the video), and a "CoderHelm UI proof" check, neutral unless the repository turned
//!   on "UI proof required", always saying what wasn't verified and why.
//! - **Egress** ([`egress_hosts`]): the hosts the found preview and base
//!   live on are added to the sandbox's allowlist for this run's build only.
//!
//! Pure: no I/O. The worker's `passes::ui_proof` reads GitHub, runs the
//! sandbox and keeps the media.

use serde::{Deserialize, Serialize};

pub mod code;
pub mod decision;
pub mod driver;
pub mod expo;
pub mod media;
pub mod present;
pub mod redact;
pub mod scenario;
pub mod screens;
pub mod verdict;

pub use decision::Decision;
pub use verdict::{Broke, Failure, Held, Other, Verdict};

#[cfg(test)]
mod browser;
#[cfg(test)]
mod tests;

/// The run attribute holding the [`State`] JSON.
pub const FIELD: &str = "ui_proof";
/// The run attribute holding what the head's proof waits for ([`Wait`]).
pub const WAIT_FIELD: &str = "ui_proof_wait";
/// The run attributes that claim a proof before anything is spent on it:
/// which one was started ([`claim_key`]), when (epoch seconds), and how many
/// the pull request has had.
pub const CLAIM_FIELD: &str = "ui_proof_claim";
pub const CLAIM_AT_FIELD: &str = "ui_proof_claim_at";
pub const MADE_FIELD: &str = "ui_proof_made";
/// How many times the claimed proof was started.
pub const CLAIM_TRIES_FIELD: &str = "ui_proof_claim_tries";
/// The newest head anything was written down for. A proof of an older one
/// that finishes later changes nothing on the run.
pub const HEAD_FIELD: &str = "ui_proof_head";
/// The run attribute set with a [`State`] or a [`Wait`] the head's check has
/// to say ([`unsaid_mark`]), and gone once the check says it. While it is
/// there, each look of the watch writes the check again from what the run
/// keeps.
pub const UNSAID_FIELD: &str = "ui_proof_unsaid";
/// A look leaves a mark younger than this to the one that set it, seconds.
pub const SAYING_SECS: i64 = 120;
/// The check run's name on the pull request.
pub const CHECK_NAME: &str = "CoderHelm UI proof";
/// The heading of the block in the pull request's description.
pub const HEADING: &str = "### UI proof";

/// Scenarios run per head at most: each runs on two sides.
pub const MAX_SCENARIOS: usize = 3;
/// Scenarios filmed per head at most: the one that proves the change.
pub const MAX_FILMS: usize = 1;
/// Proofs made for one pull request at most, and in one day for a team, on
/// top of the team's own token limits. Past either, nothing runs and it is
/// said. A pull request that can't merge without its proof gets more.
pub const MAX_PER_PR: u32 = 3;
pub const MAX_PER_PR_REQUIRED: u32 = 10;
pub const MAX_PER_DAY: u32 = 10;
/// How long a proof waits for the head's other checks. Past it a required
/// one is made without them.
pub const WAIT_SECS: i64 = 60 * 60;
/// How often a required proof held by the team's token limit looks whether
/// the limit was raised.
pub const LIMIT_LOOK_SECS: i64 = 60 * 60;
/// Days the watch follows a finished run's pull request after its last
/// change: an ask for a video past them would never be answered.
pub const FOLLOW_DAYS: i64 = 14;
/// Steps a scenario has at least and at most.
pub const MIN_STEPS: usize = 3;
pub const MAX_STEPS: usize = 12;

/// A criterion without the list mark and the checkbox it was written with.
pub fn plain(text: &str) -> &str {
    let mut t = text.trim();
    loop {
        let next = ["- ", "* ", "[ ]", "[]", "[x]", "[X]"]
            .iter()
            .find_map(|m| t.strip_prefix(m));
        match next {
            Some(rest) => t = rest.trim_start(),
            None => return t,
        }
    }
}

/// [`plain`] on the way in: a proof kept from before reads clean too.
fn read_plain<'de, D: serde::Deserializer<'de>>(d: D) -> Result<String, D::Error> {
    Ok(plain(&String::deserialize(d)?).to_string())
}

/// Proofs one pull request may have.
pub fn max_per_pr(required: bool) -> u32 {
    if required {
        MAX_PER_PR_REQUIRED
    } else {
        MAX_PER_PR
    }
}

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
    /// Everything the driver does, inside the sandbox build's own time.
    pub wall_ms: u64,
}

/// 90 seconds per scenario and side, six minutes in all.
pub const BUDGET: Budget = Budget {
    side_ms: 90_000,
    total_ms: 360_000,
    step_ms: 10_000,
    ocr_ms: 240_000,
    wall_ms: 540_000,
};

/// Days the frames, videos and traces are kept, then deleted: the bucket's
/// lifecycle rule on [`media::ROOT`] (`infra/lib/storage-stack.ts`).
pub const KEEP_DAYS: i64 = 30;
/// Times one head's proof is started before it is given up: a step cut off
/// by its time limit left nothing, and asked the model again on every look.
pub const MAX_TRIES: u8 = 2;
/// How long a proof being recorded is left alone before it counts as cut
/// off.
pub const RECORDING_SECS: i64 = 20 * 60;
/// How wide the GIF of a simulator's deciding moment is shown.
pub const GIF_WIDTH: u32 = 640;
/// A trace larger than this is not kept (it is named instead).
pub const TRACE_MAX_BYTES: u64 = 25 * 1024 * 1024;

/// The packages the driver installs, pinned: CoderHelm's own, never the
/// repository's.
pub const PACKAGES: &[&str] = &["tesseract.js@7.0.0", "@tesseract.js-data/eng@1.0.0"];
/// Installed too when a scenario is filmed.
pub const ENCODER: &str = "@ffmpeg-installer/ffmpeg@1.1.0";

/// The reading's version. A result of an older one stands, read by the rules
/// of this one; only a failure is made again ([`State::doubted`]).
pub const READER: u32 = 3;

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
    /// An Expo app's update on a hosted simulator ([`expo`]).
    Simulator,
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
            How::Simulator => "an iOS simulator",
        }
    }

    /// A browser, or a simulator, ran the scenarios there.
    pub fn browsed(self) -> bool {
        matches!(
            self,
            How::Preview | How::Staging | How::BasePreview | How::LocalApp | How::Simulator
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
            h => h.words().to_string(),
        }
    }
}

// ── what the driver records ──────────────────────────────────────────────

/// One assertion of a scenario on one side.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct Assertion {
    /// What a person sees, as the scenario says it: written before anything
    /// ran.
    pub says: String,
    /// What is done right before it, in words.
    pub does: Vec<String>,
    /// `None`: not run (a budget, an earlier step that failed, a page
    /// that asked to sign in): couldn't check.
    pub passed: Option<bool>,
    /// Why it failed or wasn't run, one line.
    pub error: String,
    /// The frame at 1280 wide, cut to what the assertion is about (the
    /// element it checks, or the page's content): its name in [`media`].
    pub desktop: String,
    /// The whole viewport at 1280 wide.
    pub desktop_full: String,
    /// The frame at 390 wide, cut the same way.
    pub phone: String,
    /// The whole viewport at 390 wide.
    pub phone_full: String,
    /// The same assertion on the phone-width run.
    pub phone_passed: Option<bool>,
    /// Where what it looks for was found: without it, a check that didn't
    /// pass says nothing ([`Failure`]).
    pub held: Held,
    /// Why a frame of it was dropped by the redaction ("an email address
    /// still showed after masking"), "" when none was.
    pub dropped: String,
    /// Where its chapter starts in the video, in seconds.
    pub film_from: f32,
    /// Where its result shows in the video, in seconds; 0 when not filmed.
    pub film_at: f32,
}

/// One scenario on one side.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct Leg {
    /// The scenario ran (some of it may have been cut).
    pub ran: bool,
    /// Left out on purpose: the team proves only the pull request.
    pub skipped: bool,
    /// The page it opened last did open.
    pub opened: bool,
    /// The hosts the page asks that the sandbox couldn't reach.
    pub unreached: Vec<String>,
    /// What the app's own server had not answered when a check missed.
    pub waiting: Vec<String>,
    /// What it answered with an error of its own.
    pub broke: Vec<Broke>,
    /// Why it didn't run, or was cut, one line.
    pub why: String,
    pub assertions: Vec<Assertion>,
    /// The video of the run (MP4); "" when it wasn't filmed.
    pub video: String,
    /// The video's length in seconds.
    pub film_secs: f32,
    /// Why there is no video of a run that was to be filmed, one line.
    pub no_video: String,
    /// The GIF of a simulator's deciding moment; "" when there is none.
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
    #[serde(deserialize_with = "read_plain")]
    pub criterion: String,
    pub page: String,
    /// The scenario's steps in words, for the run page.
    pub steps: Vec<String>,
    pub head: Leg,
    pub base: Leg,
    /// Why there is no scenario for it, one line.
    pub why: String,
}

impl CriterionProof {
    /// A video of it was kept, of either side.
    pub fn filmed(&self) -> bool {
        !self.head.video.is_empty() || !self.base.video.is_empty()
    }
}

/// Every criterion's proof. What is in it is read in this module alone: what
/// follows from it is [`Decision`]'s to say, what the run page shows is
/// [`State::rows_to_show`].
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Proofs(pub(in crate::ui_proof) Vec<CriterionProof>);

impl From<Vec<CriterionProof>> for Proofs {
    fn from(v: Vec<CriterionProof>) -> Self {
        Proofs(v)
    }
}

impl Proofs {
    pub fn len(&self) -> usize {
        self.0.len()
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Adds scenarios that weren't run, and why.
    pub fn not_run<'a>(
        mut self,
        scenarios: impl IntoIterator<Item = &'a scenario::Scenario>,
        why: &str,
    ) -> Self {
        self.0.extend(scenarios.into_iter().map(|s| CriterionProof {
            criterion: s.criterion.clone(),
            page: s.page.clone(),
            steps: s.words(),
            why: why.to_string(),
            ..Default::default()
        }));
        self
    }

    /// No browser reached the head: only the team's CI end-to-end `job` did.
    pub fn checked_by_ci(&mut self, job: &str) {
        for c in self
            .0
            .iter_mut()
            .filter(|c| !c.head.ran && c.why.is_empty())
        {
            c.head.why = format!(
                "{}; only the CI end-to-end job ({job}) checked the head",
                c.head.why.trim_end_matches('.')
            );
        }
    }

    /// The names of every medium of them and of the `look`.
    pub fn media(&self, look: Option<&CriterionProof>) -> Vec<String> {
        driver::media_paths(self.0.iter().chain(look))
    }

    /// Leaves only the media that were `kept`, in the `look` too.
    pub fn only_kept(&mut self, look: Option<&mut CriterionProof>, kept: &dyn Fn(&str) -> bool) {
        driver::only_kept(self.0.iter_mut().chain(look), kept);
    }

    /// A simulator's media at their addresses ([`driver::link`]).
    pub fn link(&mut self, url_of: &dyn Fn(&str) -> Option<String>) {
        driver::link(&mut self.0, url_of);
    }
}

/// One criterion as the run page shows it.
#[derive(Debug, Clone, PartialEq)]
pub struct Row<'a> {
    pub criterion: &'a str,
    pub page: &'a str,
    pub steps: &'a [String],
    /// `shown`, `already_true`, `head_only`, `fails` or `unverified`.
    pub verdict: &'static str,
    /// The same in words.
    pub words: String,
    pub head: &'a Leg,
    pub base: &'a Leg,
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
    /// The repository hasn't turned UI proof on: nothing ran, nothing is
    /// shown.
    pub off: bool,
    /// A video was wanted, and who asked for it on this pull request alone
    /// ("" when the repository's setting did).
    pub video: bool,
    pub asked_by: String,
    /// Made only because a person asked, in a repository that has UI proof
    /// off: it shows what it found and does nothing else. No coding round
    /// starts from it, and the pull request is neither held nor changed
    /// beyond its own block and check ([`Decision`]).
    pub alone: bool,
    /// A look at the changed page, filmed on both sides because a person
    /// asked for a video and no criterion could be checked. It says nothing
    /// on whether the change works.
    pub look: Option<CriterionProof>,
    /// Proofs made for this pull request so far, this one included.
    pub made: u32,
    /// Why nothing was made yet: a limit was reached. "" otherwise.
    pub limit: String,
    /// When a required proof a limit stopped is tried again, epoch seconds;
    /// 0: not by itself.
    pub again_at: i64,
    /// Why the last ask for another proof of this head made nothing, one
    /// line; the proof here stands. "" otherwise.
    pub not_made: String,
    /// An app's proof ([`expo`]), made on a simulator, whatever came of it.
    pub app: bool,
    /// The changed screens' fingerprint ([`fingerprint`]) and the commit the
    /// proof was made on: a push that leaves the screens alone keeps it.
    pub screens: String,
    pub made_on: String,
    /// The plan is written and the browser is running.
    pub recording: bool,
    /// Times this head's proof was started.
    pub tries: u8,
    /// The scenarios, as written before anything ran.
    pub scenarios: Vec<scenario::Scenario>,
    /// The change touches a screen. False: nothing ran and [`State::why`]
    /// says why.
    pub screen: bool,
    /// One line: why no proof was run, or why it stopped as a whole.
    pub why: String,
    pub head_side: Side,
    pub base_side: Side,
    pub criteria: Proofs,
    /// What a budget cut, one line each.
    pub cut: Vec<String>,
    /// Frames, videos and traces the redaction dropped, one line each
    /// naming which and why.
    pub dropped: Vec<String>,
    /// The page of the hosted simulator's session, with its video ("" when
    /// there is none).
    pub session: String,
    /// The repository requires the proof ("UI proof required").
    pub required: bool,
    pub secs: f32,
    /// What it cost: the sandbox's minutes, the model's tokens (counted on
    /// the run and the team like every call), and what is stored.
    pub build_secs: u64,
    pub tokens: u64,
    pub bytes: u64,
    /// The day the media are deleted (`2027-01-21`); "" when none was kept.
    pub kept_until: String,
    pub reader: u32,
    /// An older reading said it failed and didn't keep what shows it was the
    /// change's doing ([`Failure`]), or could run nothing: it is made
    /// again, once, where the repository's setting makes proofs
    /// ([`settle`]).
    pub doubted: bool,
}

impl State {
    pub fn to_json(&self) -> String {
        serde_json::to_string(self).unwrap_or_default()
    }

    pub fn from_json(s: &str) -> Option<State> {
        let mut st: State = serde_json::from_str(s).ok()?;
        // One that could run nothing at all is no result to keep either.
        let nothing_ran =
            st.screen && st.criteria.is_empty() && !st.why.is_empty() && !st.on_simulator();
        st.doubted |= st.reader < READER
            && (nothing_ran || st.criteria.0.iter().any(|c| c.head.failed().is_some()));
        for c in &mut st.criteria.0 {
            verdict::only_proven(&mut c.head);
            verdict::only_proven(&mut c.base);
        }
        Some(st)
    }

    /// The criteria for the run page to show. Nothing is decided from these:
    /// what follows from a proof is [`Decision::of`]'s to say.
    pub fn rows_to_show(&self) -> Vec<Row<'_>> {
        self.verdicts()
            .into_iter()
            .map(|(c, v)| Row {
                criterion: &c.criterion,
                page: &c.page,
                steps: &c.steps,
                verdict: v.name(),
                words: present::verdict_words(&v, self),
                head: &c.head,
                base: &c.base,
            })
            .collect()
    }

    /// Each criterion's verdict.
    pub(in crate::ui_proof) fn verdicts(&self) -> Vec<(&CriterionProof, Verdict)> {
        self.criteria.0.iter().map(|c| (c, c.verdict())).collect()
    }

    /// Only the pull request was proved, on purpose.
    pub fn after_only(&self) -> bool {
        self.criteria.0.iter().any(|c| c.base.skipped)
    }

    /// A hosted simulator ran it ([`expo`]), not a browser: its frames are
    /// addresses on GitHub, shown on the pull request. A browser's are names
    /// in [`media`], shown only on the run page.
    pub fn on_simulator(&self) -> bool {
        [&self.head_side, &self.base_side]
            .iter()
            .any(|s| s.how == How::Simulator)
    }

    /// It waits for its label to be added to the pull request
    /// ([`expo::ExpoProof::wants`]): nothing ran.
    pub fn label_missing(&self) -> bool {
        self.criteria.is_empty() && self.why.starts_with(expo::LABEL_MISSING)
    }

    /// The change was read and touches no screen.
    pub fn no_screen(&self) -> bool {
        !self.screen && !self.off && self.limit.is_empty() && !self.label_missing()
    }

    /// A finished proof of `head`: something ran on it, or there was no
    /// screen to run anything on. What merely waits, was stopped by a limit
    /// or couldn't be run isn't one, and never takes one's place
    /// ([`settle`]).
    pub fn finished(&self, head: &str) -> bool {
        !head.is_empty()
            && self.head == head
            && !self.recording
            && !self.off
            && self.limit.is_empty()
            && (self.no_screen() || self.criteria.0.iter().any(|c| c.head.ran))
    }

    /// A limit stopped the required proof, and it is to be tried again at a
    /// time still to come.
    pub fn held(&self, now: i64) -> bool {
        self.required && !self.limit.is_empty() && self.again_at > now
    }

    /// The same once the repository's setting is `required`, `None` when
    /// nothing changes. Turned off, whatever holds the head lets go. Turned
    /// on, a head that has no proof because none was needed holds until it
    /// has one, which is due at once. One said to touch no screen while
    /// nothing waited for it counts as not read: that may be the preview's
    /// word alone, or a reading without the app map.
    pub fn resettled(&self, required: bool, now: i64) -> Option<State> {
        let same = self.required == required && !(required && self.off);
        if same || (self.recording && required) {
            return None;
        }
        let label = self.label_missing();
        // One a person asked for alone counts only when it passed: nothing
        // was started from what it found.
        let short = self.alone && !self.passes();
        let none = self.off || label || !self.limit.is_empty() || self.no_screen() || short;
        if required && none {
            return Some(State {
                required,
                off: false,
                screen: true,
                alone: false,
                why: String::new(),
                limit: "none was needed until now; CoderHelm makes it next".into(),
                again_at: now,
                ..self.clone()
            });
        }
        Some(State {
            required,
            screen: self.screen && !label,
            alone: self.alone && !required,
            ..self.clone()
        })
    }

    /// The simulator's proof is settled for `head`. Not by a web reading
    /// that made nothing (off, a limit) or never finished: those say nothing
    /// on the app.
    pub fn settled_on_simulator(&self, head: &str) -> bool {
        self.head == head && !self.doubted && !self.off && !self.recording && self.limit.is_empty()
    }

    /// Every criterion passes on the head.
    pub(in crate::ui_proof) fn passes(&self) -> bool {
        !self.criteria.is_empty() && self.criteria.0.iter().all(|c| c.verdict().passes())
    }

    /// The look at the page, when there is something of it to see and no
    /// criterion was checked.
    pub fn looked(&self) -> Option<&CriterionProof> {
        let open = |v: Verdict| matches!(v, Verdict::Unverified(_));
        self.look
            .as_ref()
            .filter(|l| l.filmed() && self.criteria.0.iter().all(|c| open(c.verdict())))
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
            out.push(("Every criterion".into(), self.why.clone()));
        }
        let base = if self.base_ref.is_empty() {
            "the base branch".to_string()
        } else {
            self.base_ref.clone()
        };
        for c in &self.criteria.0 {
            match c.verdict() {
                Verdict::Unverified(w) => out.push((format!("\"{}\"", c.criterion), w)),
                Verdict::HeadOnly(w) => out.push((format!("\"{}\" on {base}", c.criterion), w)),
                _ => {}
            }
        }
        if let Some(l) = self.look.as_ref().filter(|l| !l.filmed()) {
            let (head, base) = (&l.head, &l.base);
            let first = |of: [&String; 2]| of.into_iter().find(|w| !w.is_empty()).cloned();
            let why = first([&head.why, &base.why])
                .or_else(|| {
                    first([&head.no_video, &base.no_video])
                        .map(|w| format!("there is no video of it: {w}"))
                })
                .unwrap_or_else(|| "no video of it was kept".into());
            out.push((format!("A look at `{}`", l.page), why));
        }
        for c in &self.cut {
            out.push(("Cut short".into(), c.clone()));
        }
        for d in &self.dropped {
            out.push(("Hidden for privacy".into(), d.clone()));
        }
        out
    }

    /// The commit the media were made on.
    pub fn media_head(&self) -> &str {
        if self.made_on.is_empty() {
            &self.head
        } else {
            &self.made_on
        }
    }

    /// The proof is settled for `head`: it was made, whatever reading made it
    /// unless that one's failure is in doubt, or is being made now (started
    /// less than [`RECORDING_SECS`] ago).
    pub fn settled(&self, head: &str, now: chrono::DateTime<chrono::Utc>) -> bool {
        self.head == head
            && !self.doubted
            && !(self.recording && self.cut_off(now))
            && !(self.required
                && !self.limit.is_empty()
                && self.again_at > 0
                && !self.held(now.timestamp()))
    }

    /// A proof that was being recorded and never finished.
    pub fn cut_off(&self, now: chrono::DateTime<chrono::Utc>) -> bool {
        self.recording
            && chrono::DateTime::parse_from_rfc3339(&self.at)
                .map_or(true, |t| (now - t.to_utc()).num_seconds() > RECORDING_SECS)
    }

    /// The filmed scenarios' videos, `(head, base)` lengths in seconds, for
    /// those with a video on the head or the base.
    pub fn films(&self) -> Vec<(&CriterionProof, f32, f32)> {
        self.criteria
            .0
            .iter()
            .filter(|c| c.filmed())
            .map(|c| (c, c.head.film_secs, c.base.film_secs))
            .collect()
    }
}

/// Whether the UI proof of `head` is still to be made: the head's preview
/// reading is settled (`preview_settled`), and the proof kept (`stored`) is
/// of another head, or an older reading's failure. A change that touches no page is
/// settled too: a repository that requires the proof is told so on its
/// check. A simulator's proof stands whatever this reading's version is: a
/// browser makes none in its place. `asked`: a person asked for a video of
/// this pull request, which is made once whatever the setting and the last
/// proof are. `simulator`: the repository's proofs run on one
/// ([`expo`]), so none is due here, whatever is kept; only an ask is, to be
/// answered.
pub fn due(stored: &str, head: &str, preview_settled: bool, asked: bool, simulator: bool) -> bool {
    if head.is_empty() || !preview_settled {
        return false;
    }
    if simulator {
        return asked;
    }
    let now = chrono::Utc::now();
    let Some(s) = State::from_json(stored).filter(|s| s.head == head) else {
        return true;
    };
    if asked {
        return !(s.recording && !s.cut_off(now)) && !s.held(now.timestamp());
    }
    !(s.settled(head, now) || (s.on_simulator() && s.settled_on_simulator(head)))
}

/// What the run keeps once `new` is made, and whether `new` took the place
/// of what was `kept`. A finished proof of the same head gives way only to
/// another finished one; else it stays, with why nothing new was made.
pub fn settle(kept: Option<&State>, new: State) -> (State, bool) {
    match kept {
        Some(k) if k.finished(&new.head) && !new.finished(&new.head) => {
            let why = [&new.limit, &new.why, &new.head_side.why]
                .into_iter()
                .find(|w| !w.is_empty())
                .cloned()
                .or_else(|| {
                    new.criteria.0.iter().find_map(|c| match c.verdict() {
                        Verdict::Unverified(w) => Some(w),
                        _ => None,
                    })
                })
                .unwrap_or_else(|| "nothing could be checked".into());
            // A look made for the ask is shown beside it: both are kept
            // under the same commit.
            let look = (k.media_head() == new.media_head())
                .then(|| new.look.clone())
                .flatten();
            (
                State {
                    not_made: why.trim_end_matches('.').to_string(),
                    made: new.made.max(k.made),
                    look: look.or_else(|| k.look.clone()),
                    // What may follow is the setting's to say now, not as it
                    // was when the kept one was made.
                    alone: new.alone,
                    // One whose failure was in doubt was tried again, and
                    // that is once: it rests until a new push. A limit that
                    // still holds a merge up was no try.
                    doubted: k.doubted && new.required && !new.limit.is_empty(),
                    reader: READER,
                    ..k.clone()
                },
                false,
            )
        }
        _ => (new, true),
    }
}

// ── waiting for the other checks ─────────────────────────────────────────

/// What the head's other checks still lack before its proof is made.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Waits {
    /// Finished and not green.
    pub red: Vec<String>,
    /// Queued, running, or waiting for a person.
    pub unfinished: Vec<String>,
}

impl Waits {
    pub fn is_empty(&self) -> bool {
        self.red.is_empty() && self.unfinished.is_empty()
    }

    /// "test to pass and deploy to finish", plain text.
    pub fn words(&self) -> String {
        [(&self.red, "pass"), (&self.unfinished, "finish")]
            .iter()
            .filter(|(names, _)| !names.is_empty())
            .map(|(names, verb)| format!("{} to {verb}", listed(names)))
            .collect::<Vec<_>>()
            .join(" and ")
    }
}

/// The [`UNSAID_FIELD`] of `head`, set at `at` (epoch milliseconds).
pub fn unsaid_mark(head: &str, at: i64) -> String {
    format!("{head} {at}")
}

/// When `mark` was set (epoch milliseconds), if it is `head`'s: that head's
/// check doesn't say yet what the run keeps.
pub fn unsaid_since(mark: &str, head: &str) -> Option<i64> {
    let (of, at) = mark.split_once(' ')?;
    (!head.is_empty() && of == head).then(|| at.parse().unwrap_or(0))
}

/// Names in a row: "test", "test and lint", "test, lint and 3 more".
pub fn listed(names: &[String]) -> String {
    let plain: Vec<String> = names
        .iter()
        .map(|n| crate::truncate_str(crate::pr_body::one_line(n).trim(), 60).replace('`', ""))
        .collect();
    match plain.as_slice() {
        [] => String::new(),
        [one] => one.clone(),
        [a, b] => format!("{a} and {b}"),
        [a, b, rest @ ..] => format!("{a}, {b} and {} more", rest.len()),
    }
}

/// A head whose proof waits for the head's other checks.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Wait {
    pub head: String,
    /// Since when, epoch seconds.
    pub since: i64,
    pub waits: Waits,
    /// It waited [`WAIT_SECS`]. A proof still missing then is made as soon
    /// as the checks are done.
    pub over: bool,
    /// The head's check says it: the proof is required, and the head has no
    /// finished one.
    pub said: bool,
}

impl Wait {
    pub fn from_json(s: &str) -> Option<Wait> {
        serde_json::from_str(s).ok()
    }

    pub fn to_json(&self) -> String {
        serde_json::to_string(self).unwrap_or_default()
    }

    /// Its hour is up.
    pub fn past(&self, now: i64) -> bool {
        now - self.since >= WAIT_SECS
    }

    /// Nothing is to be done about it on a look that read nothing new: the
    /// checks are as they were, its hour isn't up, and whether the head's
    /// check is to say it (`says`) hasn't changed.
    pub fn rests(&self, head: &str, fresh: bool, now: i64, says: bool) -> bool {
        self.head == head && !fresh && self.said == says && (self.over || !self.past(now))
    }
}

/// The wait after a look that found `waits` missing on `head`, `None` when
/// it is as it was kept and there is nothing new to say. `says`: the head's
/// check is to say it.
pub fn wait_step(
    kept: Option<&Wait>,
    head: &str,
    waits: &Waits,
    now: i64,
    says: bool,
) -> Option<Wait> {
    let before = kept.filter(|w| w.head == head);
    let next = Wait {
        head: head.to_string(),
        since: before.map_or(now, |w| w.since),
        waits: waits.clone(),
        over: false,
        said: says,
    };
    let next = Wait {
        over: before.is_some_and(|w| w.over) || next.past(now),
        ..next
    };
    (before != Some(&next)).then_some(next)
}

/// A listing of check runs without CoderHelm's own UI proof while it is
/// still waiting: it waits for the others, so none of what it waits for may
/// wait for it, and it is no check to fix. The merge gate reads them all.
pub fn without_waiting(mut listing: serde_json::Value) -> serde_json::Value {
    if let Some(runs) = listing["check_runs"].as_array_mut() {
        runs.retain(|c| {
            c["name"].as_str() != Some(CHECK_NAME) || c["status"].as_str() == Some("completed")
        });
    }
    listing
}

/// Why no proof will be made for a run's pull request any more, `None` while
/// the watch follows it: it ended (`outcome`, the run's `pr_outcome`), its
/// run ended without one to follow, or nothing changed on the run for
/// [`FOLLOW_DAYS`] (`updated_at`).
pub fn not_followed(
    status: &str,
    outcome: &str,
    updated_at: &str,
    now: chrono::DateTime<chrono::Utc>,
) -> Option<&'static str> {
    use crate::run_status as st;
    if matches!(outcome, "merged" | "closed") || [st::MERGED, st::CLOSED].contains(&status) {
        return Some("This pull request is closed.");
    }
    if [st::FAILED, st::CANCELLED].contains(&status) {
        return Some(
            "This run has ended, so CoderHelm no longer follows its pull request. Retry the run, then ask again.",
        );
    }
    chrono::DateTime::parse_from_rfc3339(updated_at)
        .is_ok_and(|t| (now - t.to_utc()).num_days() >= FOLLOW_DAYS)
        .then_some(
            "Nothing changed here for 14 days, so CoderHelm no longer follows this pull request.",
        )
}

/// What names one proof: the head and the ask it answers. Two looks at once
/// name the same one, so only the first makes it, and it is counted once
/// however many times it has to be started.
pub fn claim_key(head: &str, ask: Option<&Ask>) -> String {
    format!(
        "{head}@{READER}@{}",
        ask.map(|a| a.at.as_str()).unwrap_or("")
    )
}

/// When a proof is claimed and counted: fewer than the most were made for
/// the pull request, and this one wasn't started.
pub const CLAIM_RULE: &str =
    "attribute_exists(run_id) AND (attribute_not_exists(#m) OR #m < :max) \
     AND (attribute_not_exists(#c) OR #c <> :c)";

/// The claim a run keeps.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Claimed {
    pub key: String,
    pub at: i64,
    pub tries: u8,
    pub made: u32,
}

/// What is left to a look [`CLAIM_RULE`] turned away.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Turned {
    /// The pull request has had all of its proofs.
    Used,
    /// Another look is making one.
    Busy,
    /// It was cut off and left nothing: it is started again, not counted
    /// again.
    Again,
    /// It was cut off every time it was started.
    GaveUp,
}

impl Claimed {
    pub fn turned(&self, key: &str, max: u32, now: i64) -> Turned {
        if self.key != key {
            return if self.made >= max {
                Turned::Used
            } else {
                Turned::Busy
            };
        }
        if now - self.at < RECORDING_SECS {
            Turned::Busy
        } else if self.tries >= MAX_TRIES {
            Turned::GaveUp
        } else {
            Turned::Again
        }
    }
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

/// The run's field that holds a person's ask for a video on its pull
/// request alone ([`Ask`]).
pub const ASK_FIELD: &str = "ui_proof_ask";

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Ask {
    pub by: String,
    pub at: String,
}

/// Leave to make a proof of a head. Only a switch that says yes gives one:
/// the repository's UI proof setting ([`allowed`]), or an Expo app's own
/// ([`expo::ExpoProof::wants`]). What spends anything (the model, the
/// sandbox, the storage) asks for it, so no kind of proof can start for a
/// repository that has it off.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Allowed {
    video: bool,
}

impl Allowed {
    /// A video is wanted beside the pictures.
    pub fn video(&self) -> bool {
        self.video
    }
}

/// Whether a proof made for `ask` is the asker's alone ([`State::alone`]):
/// the repository's own setting would have made none.
pub fn alone(setting: Option<&crate::preview_access::PreviewAccess>, ask: Option<&Ask>) -> bool {
    ask.is_some() && allowed(setting, None).is_none()
}

/// Whether a proof may be made: the repository's setting, or a video for
/// this pull request alone when a person asked for one. `None`: off.
pub fn allowed(
    setting: Option<&crate::preview_access::PreviewAccess>,
    ask: Option<&Ask>,
) -> Option<Allowed> {
    use crate::preview_access::Proof;
    let level = match ask {
        Some(_) => Proof::Video,
        None => setting.map_or(Proof::Off, |a| a.proof),
    };
    (level != Proof::Off).then_some(Allowed {
        video: level == Proof::Video,
    })
}

/// The changed screens as one short text: the changes made to each, without
/// where in the file they are, so moving the base alone changes nothing.
/// `None` when a change can't be read (too large for GitHub to show): the
/// screens then count as changed.
pub fn fingerprint(changes: &[(&str, &str)]) -> Option<String> {
    use sha2::{Digest, Sha256};
    let mut h = Sha256::new();
    for (path, patch) in changes {
        if patch.is_empty() {
            return None;
        }
        h.update(path.as_bytes());
        h.update([0u8]);
        for l in patch
            .lines()
            .filter(|l| l.starts_with('+') || l.starts_with('-'))
        {
            h.update(l.as_bytes());
            h.update(b"\n");
        }
    }
    Some(format!("{:x}", h.finalize()))
}

/// The proof an earlier head already has, for a new head whose screens are
/// the same: nothing is run again. Not one that failed or couldn't run (the
/// push may be its fix), nor one without the video that is now wanted. A
/// person who `asked` for a proof of the `head` it is kept for gets a new
/// one.
pub fn still_good(before: &State, head: &str, asked: bool, screens: &str, video: bool) -> bool {
    !(asked && before.head == head)
        && !screens.is_empty()
        && before.screens == screens
        && !before.doubted
        && !before.recording
        && (before.video || !video)
        && before.criteria.0.iter().any(|c| c.head.ran)
        && !before
            .criteria
            .0
            .iter()
            .any(|c| matches!(c.verdict(), Verdict::Fails(_)))
        && crate::ui_proof::media::kept(&before.kept_until)
}

/// What a proof's packages say when they can't be installed: the line its
/// reason is read from ([`setup_stopped`]).
const SETUP_FAILED: [&str; 2] = [
    "the browser's packages couldn't be installed",
    "the browser couldn't be downloaded",
];

/// Installs CoderHelm's pinned Playwright and browser, the OCR and, for a
/// video, the encoder, all from the package registry. Run on its own before
/// the driver, and no package's own script runs, then or later.
pub fn setup_command(go: &Allowed) -> String {
    let mut packages = PACKAGES.to_vec();
    // With no package script run, the encoder's own isn't there to do this.
    let mut ready = "";
    if go.video() {
        packages.push(ENCODER);
        ready = " chmod +x node_modules/@ffmpeg-installer/*/ffmpeg 2>/dev/null;";
    }
    format!(
        "npm init -y >/dev/null 2>&1; npm i --no-save --no-audit --no-fund --ignore-scripts playwright@{} {} >/tmp/ch-npm.log 2>&1 || {{ echo \"{}: $(grep -m1 -i error /tmp/ch-npm.log)\"; exit 1; }};{ready} {} || {{ echo \"{}\"; exit 1; }}",
        crate::preview::PLAYWRIGHT,
        packages.join(" "),
        SETUP_FAILED[0],
        crate::e2e::test_package::BROWSER_INSTALL,
        SETUP_FAILED[1],
    )
}

/// The command that runs the driver (saved as `driver.mjs`, its config as
/// `config.json`).
pub const COMMAND: &str = "node driver.mjs";

/// Why the driver never started, from what the sandbox printed.
pub fn setup_stopped(output: &str) -> Option<String> {
    output
        .lines()
        .rev()
        .map(str::trim)
        .find(|l| SETUP_FAILED.iter().any(|f| l.starts_with(f)))
        .map(|l| crate::truncate_str(l, 200).to_string())
}
