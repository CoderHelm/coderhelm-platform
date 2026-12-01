//! A failing or flaky test is fixed from evidence, in this order, or not
//! changed at all.
//!
//! 1. **Reproduced first** ([`reproduction`]). A code change needs the
//!    failure seen with its artifacts: CoderHelm's own repeat run failing on
//!    the same target, or a kept report of a failing run with the exact error
//!    and a trace, screenshot or page snapshot. A run that never reached the
//!    page (the sandbox's network refused the site, no browser, no address)
//!    is not a failure of the test and is never counted as one
//!    ([`not_reached`]). With no reproduction there is no code change: the
//!    run gathers more evidence, or the test is quarantined with a reason
//!    ([`next_step`]).
//! 2. **Classified from the evidence** ([`FailureClass`], a closed set):
//!    app bug, test bug, test data or environment, timing or race, CI
//!    infrastructure, third party. The class decides where the fix may go
//!    ([`FailureClass::locations`]): an app bug in the app, never by asking
//!    less of the test; a test bug in the test with its root cause; CI
//!    infrastructure and a third party to quarantine with a ticket, never a
//!    code change. A class is accepted only when the evidence fits it
//!    ([`class_problems`]): a race passes some runs, an app bug fails on the
//!    base branch and names the app code, a third party names a host that
//!    isn't the team's. Pass rates on the base and the head, and the last
//!    commit the test passed on ([`first_bad`]), go with it.
//! 3. **Banned fixes, read from the diff** ([`judge_diff`]): a fixed sleep,
//!    a raised timeout, added retries, a poll, a removed or loosened
//!    assertion, a skip, a selector that matches more than before, test-only
//!    changes for an app bug, and any change for a cause outside the code.
//!    Each is refused unless the diagnosis justifies it with a line from the
//!    failing run's trace that a reviewer can find there (a fixed sleep and
//!    added retries never are).
//! 4. **The cause is named** ([`Diagnosis::from_notes`], [`cause_section`],
//!    [`body_problems`]): root cause, class, the trace lines that show it,
//!    why the change addresses it, and the pass rate before and after.
//! 5. **Proven with enough runs** ([`repeats_for`], [`proof`]): the number
//!    of clean repeat runs a fix needs follows the measured failure rate
//!    (n = ln(1 - confidence) / ln(1 - rate)), on the pull request's head,
//!    against the target that failed. The runs themselves go through the
//!    repeat-proof routes (preview, staging, the app started in the
//!    sandbox, CI); this module only says how many and judges the result.
//! 6. **One run per failure** ([`attach`]): a new occurrence of a test with
//!    an open run, or of a sibling test in the same spec with the same
//!    failure signature, joins that run as evidence.
//! 7. **Watched after merge** ([`Watch`]): the next CI runs of the test on
//!    the default branch are read; a failure reopens the same run with the
//!    new evidence instead of starting a fresh attempt.
//! 8. **Quarantine has terms** ([`QuarantineTerms`]): an owner, a reason, a
//!    ticket and an expiry, shown on the Tests page.
//!
//! Everything here is pure, so the worker, the gateway and the tests agree.

use chrono::{DateTime, Duration, Utc};
use serde::{Deserialize, Serialize};

use super::failure::FailureExtract;
use super::fix_guard::{self, code_of, is_test_code, Kind};
use super::integrity::{self, Loosening};
use super::signature;

// ── the class ─────────────────────────────────────────────────────────────

/// Why a test failed: a closed set, chosen from the evidence.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FailureClass {
    /// The app does the wrong thing; the test is right.
    AppBug,
    /// The test's own code is wrong (a stale expectation, a wrong locator,
    /// a helper that reads the page wrongly).
    TestBug,
    /// The data or environment the test depends on changed or is shared.
    TestDataEnv,
    /// A race between the test and the page, or inside the app.
    TimingRace,
    /// The CI machine, the runner, the network or a deploy in progress.
    CiInfra,
    /// A service another company runs.
    ThirdParty,
}

/// Where a fix for a class may go.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FixLocation {
    /// Application code.
    App,
    /// Test code, test data and fixtures.
    Test,
    /// No code change: quarantine with a ticket.
    Quarantine,
}

impl FailureClass {
    pub const ALL: [FailureClass; 6] = [
        FailureClass::AppBug,
        FailureClass::TestBug,
        FailureClass::TestDataEnv,
        FailureClass::TimingRace,
        FailureClass::CiInfra,
        FailureClass::ThirdParty,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            FailureClass::AppBug => "app_bug",
            FailureClass::TestBug => "test_bug",
            FailureClass::TestDataEnv => "test_data_env",
            FailureClass::TimingRace => "timing_race",
            FailureClass::CiInfra => "ci_infra",
            FailureClass::ThirdParty => "third_party",
        }
    }

    pub fn words(self) -> &'static str {
        match self {
            FailureClass::AppBug => "a bug in the app",
            FailureClass::TestBug => "a bug in the test",
            FailureClass::TestDataEnv => "test data or environment",
            FailureClass::TimingRace => "a timing race",
            FailureClass::CiInfra => "CI infrastructure",
            FailureClass::ThirdParty => "a third-party service",
        }
    }

    /// The class named in a note (`app bug`, `app_bug`, `App bug`).
    pub fn parse(s: &str) -> Option<FailureClass> {
        let k: String = s
            .trim()
            .trim_matches(|c: char| c == '`' || c == '.' || c == '*')
            .to_lowercase()
            .replace(['-', ' ', '/'], "_");
        let k = k.replace("__", "_");
        Some(match k.as_str() {
            "app_bug" | "app" | "product_bug" => FailureClass::AppBug,
            "test_bug" | "test" => FailureClass::TestBug,
            "test_data_env"
            | "test_data_or_env"
            | "test_data_environment"
            | "test_data"
            | "data_env"
            | "environment" => FailureClass::TestDataEnv,
            "timing_race" | "timing" | "race" => FailureClass::TimingRace,
            "ci_infra" | "ci_infrastructure" | "infra" => FailureClass::CiInfra,
            "third_party" | "thirdparty" | "vendor" => FailureClass::ThirdParty,
            _ => return None,
        })
    }

    /// Where a fix for this class may go.
    pub fn locations(self) -> &'static [FixLocation] {
        match self {
            FailureClass::AppBug => &[FixLocation::App],
            FailureClass::TestBug => &[FixLocation::Test],
            FailureClass::TestDataEnv => &[FixLocation::Test, FixLocation::Quarantine],
            FailureClass::TimingRace => &[FixLocation::Test, FixLocation::App],
            FailureClass::CiInfra | FailureClass::ThirdParty => &[FixLocation::Quarantine],
        }
    }

    /// A cause outside the code: never fixed with a code change.
    pub fn outside_code(self) -> bool {
        self.locations() == [FixLocation::Quarantine]
    }
}

// ── runs and their results ────────────────────────────────────────────────

/// Why a run never reached the test's page, read from its output: the
/// sandbox or CI refused the site, the browser was missing, the address
/// didn't resolve. `None` when the run reached the test.
pub fn not_reached(output: &str) -> Option<&'static str> {
    let l = output.to_lowercase();
    const SIGNS: [(&str, &str); 10] = [
        (
            "coderhelm_egress_blocked",
            "the sandbox's network refused the site",
        ),
        (
            "err_tunnel_connection_failed",
            "the sandbox's network refused the site",
        ),
        ("err_name_not_resolved", "the site's address didn't resolve"),
        ("getaddrinfo enotfound", "the site's address didn't resolve"),
        ("executable doesn't exist", "the browser isn't installed"),
        ("browsertype.launch", "the browser couldn't start"),
        (
            "failed to download chromium",
            "the browser couldn't be downloaded",
        ),
        (
            "err_connection_refused",
            "nothing listens at the test's address",
        ),
        ("econnrefused", "nothing listens at the test's address"),
        ("no tests found", "the runner found no test to run"),
    ];
    SIGNS
        .iter()
        .find(|(sign, _)| l.contains(sign))
        .map(|(_, why)| *why)
}

/// One repeat or CI run of a test.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum RunResult {
    Passed,
    Failed {
        error: String,
    },
    /// The run never reached the test: not a failure of the test.
    NotReached {
        why: String,
    },
}

impl RunResult {
    /// A failed run, or one that never reached the page when its error
    /// says so.
    pub fn failed(error: &str) -> RunResult {
        match not_reached(error) {
            Some(why) => RunResult::NotReached { why: why.into() },
            None => RunResult::Failed {
                error: error.to_string(),
            },
        }
    }
}

/// One CI run of a test as a watch reads it, the way [`history_measure`]
/// counts the history: a run that failed as a whole (`bad_run`: runner or
/// network trouble) or in which the test never ran (no attempt, or every
/// attempt skipped or interrupted) never reached the page, so it neither
/// reopens a fix nor counts towards holding it.
pub fn watch_result(attempts: &[super::model::Attempt], bad_run: bool) -> RunResult {
    use super::model::AttemptStatus;
    if bad_run {
        return RunResult::NotReached {
            why: "the run failed as a whole (runner or network trouble)".into(),
        };
    }
    let ran: Vec<_> = attempts
        .iter()
        .filter(|a| {
            !matches!(
                a.status,
                AttemptStatus::Skipped | AttemptStatus::Interrupted
            )
        })
        .collect();
    if ran.is_empty() {
        return RunResult::NotReached {
            why: "the test didn't run (skipped, interrupted or absent)".into(),
        };
    }
    if !ran.iter().any(|a| a.status.is_failure()) {
        return RunResult::Passed;
    }
    match ran
        .iter()
        .filter(|a| a.status.is_failure())
        .find_map(|a| a.error.as_ref().map(|e| e.message.as_str()))
    {
        Some(e) => RunResult::failed(e),
        None => RunResult::Failed {
            error: "failed with no error text in the report".into(),
        },
    }
}

/// Counted runs. Runs that never reached the page are kept apart.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Measure {
    pub passed: u32,
    pub failed: u32,
    #[serde(default)]
    pub not_reached: u32,
}

impl Measure {
    pub fn of(results: &[RunResult]) -> Measure {
        let mut m = Measure::default();
        for r in results {
            match r {
                RunResult::Passed => m.passed += 1,
                RunResult::Failed { .. } => m.failed += 1,
                RunResult::NotReached { .. } => m.not_reached += 1,
            }
        }
        m
    }

    /// Runs that reached the test.
    pub fn counted(&self) -> u32 {
        self.passed + self.failed
    }

    /// The failure rate over counted runs; `None` with none.
    pub fn rate(&self) -> Option<f64> {
        (self.counted() > 0).then(|| f64::from(self.failed) / f64::from(self.counted()))
    }

    /// Passes some runs and fails others.
    pub fn flaky(&self) -> bool {
        self.passed > 0 && self.failed > 0
    }

    /// Fails every counted run (at least `MIN_EVERY` of them).
    pub fn every_run_failed(&self) -> bool {
        self.counted() >= MIN_EVERY && self.passed == 0
    }

    pub fn line(&self) -> String {
        let mut s = format!("{}/{} passed", self.passed, self.counted());
        if self.not_reached > 0 {
            s.push_str(&format!(
                " ({} more never reached the page and aren't counted)",
                self.not_reached
            ));
        }
        s
    }
}

impl From<super::proof_routes::Tally> for Measure {
    /// A repeat proof's routes as counts: routes that never reached the
    /// page are kept apart, never failures.
    fn from(t: super::proof_routes::Tally) -> Measure {
        Measure {
            passed: t.passed,
            failed: t.failed,
            not_reached: t.not_reached,
        }
    }
}

/// The repeat count a proof's routes run (`proof_routes::repeat_count`):
/// the one measured from the failure rate before the fix, when there is one.
pub fn measured_repeats(rate: Option<f64>) -> Option<u32> {
    rate.map(|r| repeats_for(r, CONFIDENCE).runs)
}

/// Fewest counted runs a "fails every time" verdict needs.
pub const MIN_EVERY: u32 = 5;

// ── reproduction ──────────────────────────────────────────────────────────

/// What a failing run left to look at.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Artifacts {
    /// The exact error.
    pub error: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trace: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub screenshot: Option<String>,
    /// The page as Playwright's snapshot saw it.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub page_state: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub console: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub network: Vec<String>,
    /// Where they were read.
    #[serde(default)]
    pub source: String,
}

impl Artifacts {
    /// The artifacts of a failing run's report.
    pub fn from_failure(f: &FailureExtract) -> Artifacts {
        let find = |exts: &[&str]| {
            f.attachments
                .iter()
                .find(|a| {
                    let l = a.to_lowercase();
                    exts.iter().any(|e| l.ends_with(e))
                })
                .cloned()
        };
        Artifacts {
            error: f.error.clone(),
            trace: find(&[".zip", "trace"]),
            screenshot: find(&[".png", ".jpg", ".jpeg", ".webp"]),
            page_state: f.page_state.clone(),
            source: f.source.clone(),
            ..Default::default()
        }
    }

    /// The exact error and something that shows the page at the failure.
    pub fn shows_failure(&self) -> bool {
        !self.error.trim().is_empty()
            && (self.trace.is_some()
                || self.screenshot.is_some()
                || !self.page_state.trim().is_empty())
    }
}

/// How the failure was seen.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Repro {
    /// CoderHelm's own repeat run failed on the target that failed in CI.
    Repeat {
        measure: Measure,
        target: String,
        artifacts: Artifacts,
    },
    /// A kept report of a failing run shows the exact error and the page.
    Report { artifacts: Artifacts },
    /// Runs reached the test and none failed.
    NotReproduced { measure: Measure },
    /// Nothing could run the test, and no report shows the failure.
    Unrunnable { why: String },
    /// Nothing was tried.
    None,
}

impl Repro {
    pub fn reproduced(&self) -> bool {
        matches!(self, Repro::Repeat { .. } | Repro::Report { .. })
    }

    pub fn artifacts(&self) -> Option<&Artifacts> {
        match self {
            Repro::Repeat { artifacts, .. } | Repro::Report { artifacts } => Some(artifacts),
            _ => None,
        }
    }

    pub fn line(&self) -> String {
        match self {
            Repro::Repeat {
                measure, target, ..
            } => format!(
                "Reproduced by CoderHelm's repeat run against {}: {}.",
                if target.is_empty() {
                    "the test's target"
                } else {
                    target
                },
                measure.line()
            ),
            Repro::Report { artifacts } => format!(
                "Reproduced from a kept report of a failing run{}: the exact error and {}.",
                if artifacts.source.is_empty() {
                    String::new()
                } else {
                    format!(" ({})", artifacts.source)
                },
                if artifacts.trace.is_some() {
                    "its trace"
                } else if artifacts.screenshot.is_some() {
                    "its screenshot"
                } else {
                    "the page snapshot"
                }
            ),
            Repro::NotReproduced { measure } => {
                format!("Not reproduced: {}.", measure.line())
            }
            Repro::Unrunnable { why } => format!("Not reproduced: the test couldn't run ({why})."),
            Repro::None => "Not reproduced: nothing ran the test.".into(),
        }
    }
}

/// How the failure was seen, from CoderHelm's repeat run on the failing
/// target (`repeat`, with the error of a failing run) and the reports of
/// failing CI runs (`failures`).
pub fn reproduction(
    repeat: Option<(&Measure, &str, Option<&str>)>,
    failures: &[FailureExtract],
    unrunnable: Option<&str>,
) -> Repro {
    if let Some((m, target, error)) = repeat {
        if m.failed > 0 {
            let artifacts = failures
                .first()
                .map(Artifacts::from_failure)
                .unwrap_or_else(|| Artifacts {
                    error: error.unwrap_or_default().to_string(),
                    ..Default::default()
                });
            return Repro::Repeat {
                measure: *m,
                target: target.to_string(),
                artifacts,
            };
        }
    }
    if let Some(a) = failures
        .iter()
        .map(Artifacts::from_failure)
        .find(Artifacts::shows_failure)
    {
        return Repro::Report { artifacts: a };
    }
    match repeat {
        Some((m, _, _)) if m.counted() > 0 => Repro::NotReproduced { measure: *m },
        Some((m, _, _)) if m.not_reached > 0 => Repro::Unrunnable {
            why: unrunnable
                .unwrap_or("every run stopped before the page loaded")
                .to_string(),
        },
        _ => match unrunnable {
            Some(why) => Repro::Unrunnable { why: why.into() },
            None => Repro::None,
        },
    }
}

/// What a run does next.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Next {
    /// Reproduced and classified: the fix goes where the class says.
    Fix,
    /// No code change yet: get this first.
    GatherEvidence { what: String },
    /// No code change: quarantine the test with this reason and a ticket.
    Quarantine { reason: String },
}

impl Next {
    pub fn sentence(&self) -> String {
        match self {
            Next::Fix => "The failure is reproduced and classified; the fix may be written.".into(),
            Next::GatherEvidence { what } => format!("No code change yet: {what}"),
            Next::Quarantine { reason } => {
                format!(
                    "No code change: the test is quarantined while this is worked on ({reason})."
                )
            }
        }
    }
}

/// What the run does next, from how the failure was seen, its class and
/// the test's failure rate in CI (`ci_rate`).
pub fn next_step(repro: &Repro, class: Option<FailureClass>, ci_rate: Option<f64>) -> Next {
    match repro {
        Repro::Repeat { .. } | Repro::Report { .. } => match class {
            Some(c) if c.outside_code() => Next::Quarantine {
                reason: format!("the cause is {}, outside the code", c.words()),
            },
            Some(_) => Next::Fix,
            None => Next::GatherEvidence {
                what: format!(
                    "the failure is reproduced but not classified; name one class ({}) with the trace line that shows it",
                    FailureClass::ALL.map(|c| c.as_str()).join(", ")
                ),
            },
        },
        Repro::NotReproduced { measure } => {
            let need = ci_rate.map(|r| repeats_for(r, CONFIDENCE).runs);
            match need {
                Some(n) if measure.counted() < n => Next::GatherEvidence {
                    what: format!(
                        "{} passed, but a test failing {:.0}% of CI runs needs {n} runs to show itself; run {} more with traces kept",
                        measure.line(),
                        ci_rate.unwrap_or(0.0) * 100.0,
                        n - measure.counted()
                    ),
                },
                Some(_) => Next::Quarantine {
                    reason: format!(
                        "it fails in CI but passed {} here; the difference is in CI's environment",
                        measure.line()
                    ),
                },
                None => Next::GatherEvidence {
                    what: format!(
                        "{}; keep the trace of the next failing CI run",
                        measure.line()
                    ),
                },
            }
        }
        Repro::Unrunnable { why } => Next::Quarantine {
            reason: format!("the failure couldn't be reproduced: {why}"),
        },
        Repro::None => Next::GatherEvidence {
            what: "run the failing test with retries off and traces kept, or read a failing run's report".into(),
        },
    }
}

// ── pass rates and the last good commit ──────────────────────────────────

/// Pass rates that place the failure in time.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PassRates {
    /// On the base branch's head.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base: Option<Measure>,
    /// On the pull request's head.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub head: Option<Measure>,
    /// The last commit every counted run passed on, and the first one
    /// after it that failed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bisect: Option<Bisect>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Bisect {
    pub last_good: String,
    pub first_bad: String,
}

/// From commits oldest first, each with its runs (`None` when it wasn't
/// run): the last commit that passed every counted run and the first
/// later one with a failure. Commits not run are skipped, so the result
/// is a range when they lie between.
pub fn first_bad(commits: &[(String, Option<Measure>)]) -> Option<Bisect> {
    let mut good: Option<&str> = None;
    for (sha, m) in commits {
        let Some(m) = m.filter(|m| m.counted() > 0) else {
            continue;
        };
        if m.failed == 0 {
            good = Some(sha);
        } else if let Some(g) = good {
            return Some(Bisect {
                last_good: g.to_string(),
                first_bad: sha.clone(),
            });
        }
    }
    None
}

/// The next commit to run between the last good and the first bad one
/// (both included in `commits`, oldest first): the middle one not yet run.
pub fn bisect_next(commits: &[(String, Option<Measure>)]) -> Option<String> {
    let b = first_bad(commits)?;
    let lo = commits.iter().position(|(s, _)| *s == b.last_good)?;
    let hi = commits.iter().position(|(s, _)| *s == b.first_bad)?;
    let between: Vec<&(String, Option<Measure>)> = commits[lo + 1..hi].iter().collect();
    between
        .get(between.len() / 2)
        .filter(|(_, m)| m.is_none())
        .map(|(s, _)| s.clone())
}

// ── the diagnosis ─────────────────────────────────────────────────────────

/// A banned kind of change and the trace line that justifies it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Justification {
    pub kind: Banned,
    pub trace_line: String,
}

/// What the fixing agent concluded, read from its notes.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Diagnosis {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub class: Option<FailureClass>,
    #[serde(default)]
    pub cause: String,
    /// Lines quoted from the failing run's trace, report or log.
    #[serde(default)]
    pub trace_lines: Vec<String>,
    /// `file:line` of the code the cause is in.
    #[serde(default)]
    pub cited: Vec<String>,
    #[serde(default)]
    pub why_fix: String,
    #[serde(default)]
    pub justified: Vec<Justification>,
}

/// Note prefixes the fixing agent writes, one per line.
pub const NOTE_CLASS: &str = "Class:";
pub const NOTE_CAUSE: &str = "Root cause:";
pub const NOTE_TRACE: &str = "Trace:";
pub const NOTE_CITED: &str = "Cause in:";
pub const NOTE_WHY: &str = "Why this fixes it:";
pub const NOTE_JUSTIFY: &str = "Justify ";

/// The rules the fixing agent is given.
pub const RULES: &str = "## How this test is fixed (checked on the diff)\n\
- Reproduce first: no code change until the failure is seen (a repeat run failing, or a failing run's report with its trace or screenshot). Without one, say what evidence is missing and change nothing.\n\
- Write these lines in your notes:\n\
  `Class: <app_bug | test_bug | test_data_env | timing_race | ci_infra | third_party>`\n\
  `Root cause: <one sentence>`\n\
  `Trace: <a line copied from the failing run's trace, report or log>` (one or more)\n\
  `Cause in: <file:line>`\n\
  `Why this fixes it: <one sentence>`\n\
- The class decides where the fix goes: an app bug in the app (the test keeps every assertion); a test bug in the test; ci_infra and third_party change no code (the test is quarantined with a ticket).\n\
- Refused unless justified with `Justify <kind>: <trace line>` that is one of your Trace lines: a raised timeout or a poll (timing_race only). Never accepted: a fixed sleep, added retries, a skip, a removed or loosened assertion, a selector that matches more than before.\n";

impl Diagnosis {
    /// The diagnosis in the fixing agent's notes.
    pub fn from_notes(notes: &str) -> Diagnosis {
        let mut d = Diagnosis::default();
        for raw in notes.lines() {
            let l = raw.trim().trim_start_matches(['-', '*', ' ']).trim();
            let after = |p: &str| {
                l.strip_prefix(p)
                    .map(|r| r.trim().trim_matches('`').trim().to_string())
            };
            if let Some(v) = after(NOTE_CLASS) {
                d.class = d.class.or_else(|| FailureClass::parse(&v));
            } else if let Some(v) = after(NOTE_CAUSE) {
                if d.cause.is_empty() {
                    d.cause = v;
                }
            } else if let Some(v) = after(NOTE_TRACE) {
                if !v.is_empty() {
                    d.trace_lines.push(v);
                }
            } else if let Some(v) = after(NOTE_CITED) {
                d.cited.extend(
                    v.split([',', ';'])
                        .map(|s| s.trim().trim_matches('`').to_string())
                        .filter(|s| !s.is_empty()),
                );
            } else if let Some(v) = after(NOTE_WHY) {
                if d.why_fix.is_empty() {
                    d.why_fix = v;
                }
            } else if let Some(rest) = l.strip_prefix(NOTE_JUSTIFY) {
                if let Some((kind, line)) = rest.split_once(':') {
                    if let Some(kind) = Banned::parse(kind) {
                        d.justified.push(Justification {
                            kind,
                            trace_line: line.trim().trim_matches('`').to_string(),
                        });
                    }
                }
            }
        }
        d
    }

    /// A justification for `kind` that quotes one of the diagnosis's own
    /// trace lines, which are themselves held to the evidence
    /// ([`trace_problems`]).
    fn justifies(&self, kind: Banned) -> bool {
        self.justified.iter().any(|j| {
            j.kind == kind
                && !j.trace_line.trim().is_empty()
                && self
                    .trace_lines
                    .iter()
                    .any(|t| norm(t).contains(&norm(&j.trace_line)))
        })
    }
}

fn norm(s: &str) -> String {
    s.split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .to_lowercase()
}

/// The diagnosis's trace lines found in the evidence texts (the errors,
/// page states and code frames read from the failing runs): at least one
/// must be there word for word, so a reviewer can find the cause's line.
pub fn trace_problems(d: &Diagnosis, evidence: &[&str]) -> Vec<String> {
    if d.trace_lines.is_empty() || evidence.iter().all(|e| e.trim().is_empty()) {
        return Vec::new();
    }
    let hay: Vec<String> = evidence.iter().map(|e| norm(e)).collect();
    let found = d.trace_lines.iter().any(|t| {
        let n = norm(t);
        n.len() >= 8 && hay.iter().any(|h| h.contains(&n))
    });
    if found {
        Vec::new()
    } else {
        vec![format!(
            "none of the quoted trace lines is in the failing run's report (`{}`); quote at least one as it appears there",
            crate::truncate_str(&d.trace_lines[0], 120)
        )]
    }
}

/// A path that is application code: not test code and not docs.
pub fn is_app_code(path: &str) -> bool {
    let l = path.to_lowercase();
    let docs = l.ends_with(".md") || l.ends_with(".txt") || l.starts_with("docs/");
    !docs && !is_test_code(path) && !super::bug_rules::is_e2e_code(path)
}

/// Why the evidence doesn't fit the class claimed. `own_hosts` are the
/// team's own sites (the test target, preview and staging hosts).
pub fn class_problems(
    d: &Diagnosis,
    repro: &Repro,
    rates: &PassRates,
    own_hosts: &[String],
) -> Vec<String> {
    let mut out = Vec::new();
    let Some(class) = d.class else {
        out.push(format!(
            "no class is named; write `{NOTE_CLASS} <one of {}>`",
            FailureClass::ALL.map(|c| c.as_str()).join(", ")
        ));
        return out;
    };
    if d.cause.trim().is_empty() {
        out.push(format!("no root cause is named; write `{NOTE_CAUSE} …`"));
    }
    if d.trace_lines.is_empty() {
        out.push(format!(
            "the cause cites no line from the failing run; write `{NOTE_TRACE} …` with a line copied from its trace, report or log"
        ));
    }
    let measures: Vec<Measure> = [rates.base, rates.head]
        .into_iter()
        .flatten()
        .chain(match repro {
            Repro::Repeat { measure, .. } | Repro::NotReproduced { measure } => Some(*measure),
            _ => None,
        })
        .collect();
    let every = measures.iter().any(Measure::every_run_failed);
    let not_reached = measures.iter().any(|m| m.not_reached > 0)
        || matches!(repro, Repro::Unrunnable { .. })
        || repro
            .artifacts()
            .is_some_and(|a| not_reached(&a.error).is_some());
    match class {
        FailureClass::TimingRace if every => out.push(
            "a timing race passes some runs, but this test failed every counted run: look for a bug in the app, the test or its data".into(),
        ),
        FailureClass::AppBug => {
            if !d.cited.iter().any(|c| is_app_code(c.split(':').next().unwrap_or(c))) {
                out.push(format!(
                    "an app bug names the app code it is in; write `{NOTE_CITED} <app file:line>`"
                ));
            }
            if rates.base.is_some_and(|m| m.counted() > 0 && m.failed == 0)
                && !matches!(repro, Repro::Report { .. })
            {
                out.push(
                    "an app bug fails on the base branch, but every counted run there passed".into(),
                );
            }
        }
        FailureClass::TestBug => {
            if !d.cited.iter().any(|c| is_test_code(c.split(':').next().unwrap_or(c))) {
                out.push(format!(
                    "a test bug names the test code it is in; write `{NOTE_CITED} <test file:line>`"
                ));
            }
        }
        FailureClass::CiInfra if !not_reached && !d.trace_lines.iter().any(|t| infra_line(t)) => {
            out.push(
                "CI infrastructure is shown by a run that never reached the page or a runner, network or deploy error in the trace; none is quoted".into(),
            );
        }
        FailureClass::ThirdParty => {
            let foreign = d
                .trace_lines
                .iter()
                .flat_map(|t| hosts_in(t))
                .any(|h| !own_hosts.iter().any(|o| h == *o || h.ends_with(&format!(".{o}"))));
            if !foreign {
                out.push(
                    "a third party is shown by a trace line naming its host, one that isn't the team's own site".into(),
                );
            }
        }
        _ => {}
    }
    out
}

fn infra_line(t: &str) -> bool {
    let l = t.to_lowercase();
    not_reached(t).is_some()
        || [
            "err_connection_closed",
            "err_connection_reset",
            "econnreset",
            "socket hang up",
            "502 bad gateway",
            "503 service unavailable",
            "504 gateway",
            "out of memory",
            "no space left on device",
            "runner",
            "deploy",
        ]
        .iter()
        .any(|s| l.contains(s))
}

/// Host names in a line of text.
pub fn hosts_in(text: &str) -> Vec<String> {
    let mut out = Vec::new();
    for part in text.split(|c: char| c.is_whitespace() || "\"'(),<>`".contains(c)) {
        let rest = part
            .strip_prefix("https://")
            .or_else(|| part.strip_prefix("http://"));
        if let Some(r) = rest {
            let host = r.split(['/', ':', '?', '#']).next().unwrap_or("");
            if host.contains('.') {
                out.push(host.to_lowercase());
            }
        }
    }
    out
}

// ── banned fixes ──────────────────────────────────────────────────────────

/// A change a test fix may not make without a diagnosis that justifies it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Banned {
    FixedSleep,
    RaisedTimeout,
    AddedRetries,
    Poll,
    WeakenedAssertion,
    Skip,
    BroadenedSelector,
    /// An app bug "fixed" by changing only the test.
    AppBugInTest,
    /// A code change for a cause outside the code.
    CodeForOutsideCause,
}

impl Banned {
    pub fn as_str(self) -> &'static str {
        match self {
            Banned::FixedSleep => "fixed_sleep",
            Banned::RaisedTimeout => "raised_timeout",
            Banned::AddedRetries => "added_retries",
            Banned::Poll => "poll",
            Banned::WeakenedAssertion => "weakened_assertion",
            Banned::Skip => "skip",
            Banned::BroadenedSelector => "broadened_selector",
            Banned::AppBugInTest => "app_bug_in_test",
            Banned::CodeForOutsideCause => "code_for_outside_cause",
        }
    }

    pub fn parse(s: &str) -> Option<Banned> {
        let k = s.trim().to_lowercase().replace([' ', '-'], "_");
        [
            Banned::FixedSleep,
            Banned::RaisedTimeout,
            Banned::AddedRetries,
            Banned::Poll,
            Banned::WeakenedAssertion,
            Banned::Skip,
            Banned::BroadenedSelector,
            Banned::AppBugInTest,
            Banned::CodeForOutsideCause,
        ]
        .into_iter()
        .find(|b| b.as_str() == k)
    }

    pub fn words(self) -> &'static str {
        match self {
            Banned::FixedSleep => "adds a fixed sleep",
            Banned::RaisedTimeout => "raises a timeout",
            Banned::AddedRetries => "adds retries",
            Banned::Poll => "adds a poll",
            Banned::WeakenedAssertion => "removes or loosens an assertion",
            Banned::Skip => "skips the test",
            Banned::BroadenedSelector => "broadens a selector so it matches more than before",
            Banned::AppBugInTest => "changes only the test for a bug in the app",
            Banned::CodeForOutsideCause => "changes code for a cause outside the code",
        }
    }

    /// Whether a diagnosis may justify it at all, and for which class.
    fn may_be_justified(self, class: Option<FailureClass>) -> bool {
        match self {
            Banned::RaisedTimeout | Banned::Poll => class == Some(FailureClass::TimingRace),
            Banned::BroadenedSelector => class == Some(FailureClass::TestBug),
            _ => false,
        }
    }
}

/// One refused change.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Rejection {
    pub path: String,
    pub kind: Banned,
    pub line: String,
}

impl Rejection {
    pub fn sentence(&self) -> String {
        if self.line.is_empty() {
            format!("`{}` {}", self.path, self.kind.words())
        } else {
            format!(
                "`{}` {} (`{}`)",
                self.path,
                self.kind.words(),
                crate::truncate_str(&self.line, 160)
            )
        }
    }
}

fn locator_call(code: &str) -> bool {
    [
        "getbyrole(",
        "getbytext(",
        "getbylabel(",
        "getbytestid(",
        "getbyplaceholder(",
        "getbytitle(",
        "locator(",
        "cy.get(",
        "cy.contains(",
        "$(",
        "find(",
        "queryselector",
    ]
    .iter()
    .any(|c| code.to_lowercase().contains(c))
}

/// Marks that make a locator match more: picking one of many, a partial
/// attribute match, dropping exactness, a case-free pattern.
fn breadth(line: &str) -> u32 {
    let l = line.to_lowercase();
    let mut n = 0;
    for m in [
        ".first()",
        ".last()",
        ".nth(",
        "*=",
        "^=",
        "$=",
        ":has-text(",
        "/i)",
        "/i,",
        "/i }",
    ] {
        n += l.matches(m).count() as u32;
    }
    if l.contains("exact: false") || l.contains("exact:false") {
        n += 1;
    }
    n
}

fn exact(line: &str) -> u32 {
    let l = line.to_lowercase();
    (l.matches("exact: true").count() + l.matches("exact:true").count()) as u32
}

/// Locators in test code that match more after the change: each hunk that
/// replaces a locator line with one carrying more breadth marks, or drops
/// `exact: true`.
pub fn broadened_selectors(files: &[(String, String, String)]) -> Vec<Rejection> {
    let mut out = Vec::new();
    for (path, _, patch) in files {
        if !is_test_code(path) {
            continue;
        }
        let mut removed: Vec<String> = Vec::new();
        let mut added: Vec<(String, String)> = Vec::new();
        let mut flush = |removed: &mut Vec<String>, added: &mut Vec<(String, String)>| {
            let r: Vec<&String> = removed.iter().filter(|c| locator_call(c)).collect();
            let a: Vec<&(String, String)> = added.iter().filter(|(c, _)| locator_call(c)).collect();
            if !r.is_empty() && !a.is_empty() {
                let before: u32 = r.iter().map(|c| breadth(c)).sum();
                let after: u32 = a.iter().map(|(c, _)| breadth(c)).sum();
                let ex_before: u32 = r.iter().map(|c| exact(c)).sum();
                let ex_after: u32 = a.iter().map(|(c, _)| exact(c)).sum();
                if after > before || ex_after < ex_before {
                    let line = a
                        .iter()
                        .find(|(c, _)| breadth(c) > 0 || exact(c) < ex_before)
                        .or(a.first())
                        .map(|(_, raw)| raw.trim().to_string())
                        .unwrap_or_default();
                    out.push(Rejection {
                        path: path.clone(),
                        kind: Banned::BroadenedSelector,
                        line,
                    });
                }
            }
            removed.clear();
            added.clear();
        };
        for l in patch.lines() {
            if l.starts_with("@@") {
                flush(&mut removed, &mut added);
                continue;
            }
            if l.starts_with("+++") || l.starts_with("---") {
                continue;
            }
            if let Some(b) = l.strip_prefix('+') {
                added.push((code_with_strings(path, b), b.to_string()));
            } else if let Some(b) = l.strip_prefix('-') {
                removed.push(code_with_strings(path, b));
            } else {
                flush(&mut removed, &mut added);
            }
        }
        flush(&mut removed, &mut added);
    }
    out
}

/// The line with comments taken out but strings kept: a locator's breadth
/// is in its strings and patterns.
fn code_with_strings(path: &str, line: &str) -> String {
    if code_of(path, line).is_empty() {
        return String::new();
    }
    match line.find("//") {
        Some(i) if !line[..i].contains("http") && !line[..i].ends_with(':') => {
            line[..i].trim().to_string()
        }
        _ => line.trim().to_string(),
    }
}

/// Every banned change in the diff (`files`: path, status, patch), given
/// the diagnosis. A raised timeout or a poll stands only for a timing race
/// whose diagnosis justifies it with one of its trace lines; a broadened
/// selector only for a test bug justified the same way; the rest never.
pub fn judge_diff(files: &[(String, String, String)], d: &Diagnosis) -> Vec<Rejection> {
    let mut found: Vec<Rejection> = Vec::new();
    for f in fix_guard::added_waits(files) {
        let kind = match f.kind {
            Kind::FixedWait => Banned::FixedSleep,
            Kind::Timeout => Banned::RaisedTimeout,
            Kind::Retries => Banned::AddedRetries,
            Kind::Poll => Banned::Poll,
            Kind::RowWalk => continue,
        };
        found.push(Rejection {
            path: f.path,
            kind,
            line: f.line,
        });
    }
    for w in integrity::weakenings(files) {
        found.push(Rejection {
            path: w.path,
            kind: if w.kind == Loosening::Skipped {
                Banned::Skip
            } else {
                Banned::WeakenedAssertion
            },
            line: w.line,
        });
    }
    found.extend(broadened_selectors(files));
    let changed: Vec<&String> = files.iter().map(|(p, _, _)| p).collect();
    match d.class {
        Some(FailureClass::AppBug) if !changed.iter().any(|p| is_app_code(p)) => {
            found.push(Rejection {
                path: changed.first().map(|p| p.to_string()).unwrap_or_default(),
                kind: Banned::AppBugInTest,
                line: String::new(),
            });
        }
        Some(c) if c.outside_code() && !changed.is_empty() => {
            for p in changed {
                found.push(Rejection {
                    path: p.clone(),
                    kind: Banned::CodeForOutsideCause,
                    line: String::new(),
                });
            }
        }
        _ => {}
    }
    found
        .into_iter()
        .filter(|r| !(r.kind.may_be_justified(d.class) && d.justifies(r.kind)))
        .collect()
}

// ── how many runs prove a fix ─────────────────────────────────────────────

/// The confidence a proof is held to.
pub const CONFIDENCE: f64 = 0.95;
/// Fewest repeat runs any proof uses.
pub const MIN_REPEATS: u32 = 10;
/// Most repeat runs one proof asks for; past this the proof is partial and
/// the watch after merge carries the rest.
pub const MAX_REPEATS: u32 = 300;
/// The rate assumed when none was measured: a test failing one run in ten.
pub const UNMEASURED_RATE: f64 = 0.10;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct RepeatNeed {
    pub runs: u32,
    /// The rate needed more than [`MAX_REPEATS`]: `runs` is the cap.
    pub capped: bool,
}

/// Clean runs needed so that a test still failing at `rate` would have
/// failed at least once with probability `confidence`:
/// n = ln(1 - confidence) / ln(1 - rate).
pub fn repeats_for(rate: f64, confidence: f64) -> RepeatNeed {
    let rate = if rate.is_finite() && rate > 0.0 {
        rate.min(1.0)
    } else {
        UNMEASURED_RATE
    };
    if rate >= 1.0 {
        return RepeatNeed {
            runs: MIN_REPEATS,
            capped: false,
        };
    }
    let n = ((1.0 - confidence).ln() / (1.0 - rate).ln()).ceil();
    if n > f64::from(MAX_REPEATS) {
        RepeatNeed {
            runs: MAX_REPEATS,
            capped: true,
        }
    } else {
        RepeatNeed {
            runs: (n as u32).max(MIN_REPEATS),
            capped: false,
        }
    }
}

/// The rate a proof is sized from: the highest measured before the fix
/// (CI history, the base branch, the reproduction).
pub fn rate_before(measures: &[Measure]) -> Option<f64> {
    measures
        .iter()
        .filter_map(Measure::rate)
        .filter(|r| *r > 0.0)
        .fold(None, |acc: Option<f64>, r| {
            Some(acc.map_or(r, |a| a.max(r)))
        })
}

/// A test's recorded CI runs as counts: a run that failed or passed only on
/// a retry counts as a failure; skipped runs and runs that broke as a whole
/// don't count. Only runs before `before` (an RFC 3339 time) when given.
pub fn history_measure(history: &[super::model::HistoryEntry], before: Option<&str>) -> Measure {
    use super::model::Outcome;
    let mut m = Measure::default();
    for e in history {
        if before.is_some_and(|b| e.at.as_str() >= b) {
            continue;
        }
        if e.bad_run {
            m.not_reached += 1;
            continue;
        }
        match e.outcome {
            Outcome::Passed => m.passed += 1,
            Outcome::Failed | Outcome::Flaky => m.failed += 1,
            Outcome::Skipped => {}
        }
    }
    m
}

/// A report tally as counts, the same way.
pub fn tally_measure(t: &super::flake::Tally) -> Measure {
    let failed = t.failed_runs + t.flaky_runs;
    Measure {
        passed: t.runs.saturating_sub(failed),
        failed,
        not_reached: 0,
    }
}

/// Repeat runs a fix to a test with this history needs, from the runs
/// before its fix started.
pub fn repeats_for_history(history: &[super::model::HistoryEntry], before: Option<&str>) -> u32 {
    let rate = rate_before(&[history_measure(history, before)]);
    repeats_for(rate.unwrap_or(UNMEASURED_RATE), CONFIDENCE).runs
}

/// What the repeat proof on the head showed.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ProofVerdict {
    Holds {
        runs: u32,
    },
    Fails {
        passed: u32,
        failed: u32,
    },
    TooFew {
        have: u32,
        need: u32,
    },
    /// Ran somewhere other than where the test failed.
    WrongTarget {
        ran: String,
        failed: String,
    },
    /// Ran on another commit than the pull request's head.
    WrongHead {
        ran: String,
        head: String,
    },
}

impl ProofVerdict {
    pub fn holds(&self) -> bool {
        matches!(self, ProofVerdict::Holds { .. })
    }

    pub fn sentence(&self) -> String {
        match self {
            ProofVerdict::Holds { runs } => {
                format!("The fix held: {runs}/{runs} passed, retries off.")
            }
            ProofVerdict::Fails { passed, failed } => format!(
                "The fix didn't hold: {failed} of {} runs failed.",
                passed + failed
            ),
            ProofVerdict::TooFew { have, need } => format!(
                "Not proven yet: {have} clean runs, and the measured failure rate needs {need}."
            ),
            ProofVerdict::WrongTarget { ran, failed } => {
                format!("Not proven: the runs went to {ran}, but the test failed on {failed}.")
            }
            ProofVerdict::WrongHead { ran, head } => {
                format!("Not proven: the runs were on {ran}, not the pull request's head {head}.")
            }
        }
    }
}

/// Judges the repeat proof `after`, run on `ran_head` against `ran_target`,
/// for a fix to a test failing at `rate` before, whose failures were on
/// `failed_target`, on the pull request's `head`.
pub fn proof(
    rate: Option<f64>,
    after: &Measure,
    (ran_head, head): (&str, &str),
    (ran_target, failed_target): (&str, &str),
) -> ProofVerdict {
    if !ran_head.is_empty()
        && !head.is_empty()
        && !ran_head.starts_with(head)
        && !head.starts_with(ran_head)
    {
        return ProofVerdict::WrongHead {
            ran: ran_head.into(),
            head: head.into(),
        };
    }
    if !failed_target.is_empty() && !same_target(ran_target, failed_target) {
        return ProofVerdict::WrongTarget {
            ran: ran_target.into(),
            failed: failed_target.into(),
        };
    }
    if after.failed > 0 {
        return ProofVerdict::Fails {
            passed: after.passed,
            failed: after.failed,
        };
    }
    let need = repeats_for(rate.unwrap_or(UNMEASURED_RATE), CONFIDENCE).runs;
    if after.passed < need {
        ProofVerdict::TooFew {
            have: after.passed,
            need,
        }
    } else {
        ProofVerdict::Holds { runs: after.passed }
    }
}

/// Two targets are the same environment: the same host, or a pull
/// request's preview against a failure on another preview of the same app
/// (`pr-12.preview.example.com` and `pr-40.preview.example.com`).
pub fn same_target(a: &str, b: &str) -> bool {
    let host = |s: &str| {
        let s = s.trim();
        let s = s
            .strip_prefix("https://")
            .or_else(|| s.strip_prefix("http://"))
            .unwrap_or(s);
        s.split(['/', '?', '#']).next().unwrap_or("").to_lowercase()
    };
    let (ha, hb) = (host(a), host(b));
    if ha == hb {
        return true;
    }
    let preview_base = |h: &str| {
        let (first, rest) = h.split_once('.')?;
        let n = first.strip_prefix("pr-")?;
        n.chars()
            .all(|c| c.is_ascii_digit())
            .then(|| rest.to_string())
    };
    matches!((preview_base(&ha), preview_base(&hb)), (Some(x), Some(y)) if x == y)
}

// ── one run per failure ───────────────────────────────────────────────────

/// One failing occurrence of a test.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Occurrence {
    pub test_id: String,
    pub file: String,
    pub error: String,
    #[serde(default)]
    pub stack: String,
    #[serde(default)]
    pub ci_run: u64,
    #[serde(default)]
    pub at: String,
    /// The signature the report reading already worked out, when known.
    #[serde(default)]
    pub signature: String,
}

impl Occurrence {
    /// The failure's signature (`common::e2e::signature`).
    pub fn sig(&self) -> String {
        if self.signature.is_empty() {
            signature::signature(&self.error, &self.stack)
        } else {
            self.signature.clone()
        }
    }
}

/// A fix run that is still open, or merged and watched.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct OpenFix {
    pub run_id: String,
    pub test_ids: Vec<String>,
    pub file: String,
    pub signatures: Vec<String>,
}

/// Where a new occurrence goes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Attach {
    /// Into this run as evidence; `sibling` when it is another test of the
    /// same spec failing the same way.
    Join {
        run_id: String,
        sibling: bool,
    },
    New,
}

/// One run per failure: the same test joins its open run whatever the
/// signature; another test of the same spec with the same signature joins
/// as a sibling.
pub fn attach(open: &[OpenFix], o: &Occurrence) -> Attach {
    if let Some(f) = open.iter().find(|f| f.test_ids.contains(&o.test_id)) {
        return Attach::Join {
            run_id: f.run_id.clone(),
            sibling: false,
        };
    }
    let sig = o.sig();
    if let Some(f) = open
        .iter()
        .find(|f| f.file == o.file && !sig.is_empty() && f.signatures.contains(&sig))
    {
        return Attach::Join {
            run_id: f.run_id.clone(),
            sibling: true,
        };
    }
    Attach::New
}

// ── after the merge ───────────────────────────────────────────────────────

/// CI runs of the test on the default branch read after a fix merged, at
/// most.
pub const MAX_WATCH: u32 = 50;

/// The first line of a reopened fix's ticket: the run gathers its evidence
/// again instead of reusing what it read before the merge.
pub const REOPEN_MARK: &str = "Reopened: the merged fix failed again.\n";

/// The watch on a merged fix.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Watch {
    pub run_id: String,
    pub test_id: String,
    pub merged_sha: String,
    pub merged_at: String,
    /// Clean default-branch runs needed to call it held.
    pub need: u32,
    pub passes: u32,
    /// CI runs already read, so one is never counted twice.
    #[serde(default)]
    pub seen: Vec<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub held_at: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WatchStep {
    Watching {
        left: u32,
    },
    Held,
    /// The test failed again: reopen `run_id` with this evidence.
    Reopen {
        run_id: String,
        evidence: String,
    },
    /// A run already read, or one that says nothing.
    Ignored,
}

impl Watch {
    /// Watches a fix to a test that failed at `rate` before it merged.
    pub fn new(run_id: &str, test_id: &str, sha: &str, at: &str, rate: Option<f64>) -> Watch {
        let need = repeats_for(rate.unwrap_or(UNMEASURED_RATE), CONFIDENCE)
            .runs
            .min(MAX_WATCH);
        Watch {
            run_id: run_id.into(),
            test_id: test_id.into(),
            merged_sha: sha.into(),
            merged_at: at.into(),
            need,
            ..Default::default()
        }
    }

    /// One default-branch CI run of the test, after the merge.
    pub fn observe(&mut self, ci_run: u64, sha: &str, result: &RunResult) -> WatchStep {
        if self.held_at.is_some() || self.seen.contains(&ci_run) {
            return WatchStep::Ignored;
        }
        self.seen.push(ci_run);
        match result {
            RunResult::NotReached { .. } => WatchStep::Ignored,
            RunResult::Passed => {
                self.passes += 1;
                if self.passes >= self.need {
                    self.held_at = Some(chrono::Utc::now().to_rfc3339());
                    WatchStep::Held
                } else {
                    WatchStep::Watching {
                        left: self.need - self.passes,
                    }
                }
            }
            RunResult::Failed { error } => WatchStep::Reopen {
                run_id: self.run_id.clone(),
                evidence: format!(
                    "The test failed again after the fix merged ({}): CI run {ci_run} on {} failed after {} clean run(s):\n```\n{}\n```",
                    short(&self.merged_sha),
                    short(sha),
                    self.passes,
                    crate::truncate_str(error, 1_500)
                ),
            },
        }
    }
}

fn short(sha: &str) -> &str {
    &sha[..sha.len().min(7)]
}

// ── quarantine with terms ─────────────────────────────────────────────────

/// Days a quarantine lasts unless set otherwise.
pub const QUARANTINE_DAYS: i64 = 14;
/// Longest a quarantine may be set for.
pub const MAX_QUARANTINE_DAYS: i64 = 30;

/// Why a test is quarantined, who owns getting it out, the ticket, and
/// when it expires.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct QuarantineTerms {
    pub owner: String,
    pub reason: String,
    #[serde(default)]
    pub ticket: String,
    pub since: String,
    pub expires_at: String,
}

impl QuarantineTerms {
    /// Terms for a quarantine starting `now`, for `days` (default
    /// [`QUARANTINE_DAYS`], at most [`MAX_QUARANTINE_DAYS`]). An owner and
    /// a reason are required.
    pub fn new(
        owner: &str,
        reason: &str,
        ticket: &str,
        now: DateTime<Utc>,
        days: Option<i64>,
    ) -> Result<QuarantineTerms, String> {
        let (owner, reason) = (owner.trim(), reason.trim());
        if owner.is_empty() {
            return Err("a quarantine needs an owner".into());
        }
        if reason.is_empty() {
            return Err("a quarantine needs a reason".into());
        }
        let days = days.unwrap_or(QUARANTINE_DAYS);
        if !(1..=MAX_QUARANTINE_DAYS).contains(&days) {
            return Err(format!(
                "a quarantine lasts 1 to {MAX_QUARANTINE_DAYS} days"
            ));
        }
        Ok(QuarantineTerms {
            owner: owner.into(),
            reason: crate::truncate_str(reason, 300).to_string(),
            ticket: ticket.trim().into(),
            since: now.to_rfc3339(),
            expires_at: (now + Duration::days(days)).to_rfc3339(),
        })
    }

    pub fn expired(&self, now: DateTime<Utc>) -> bool {
        DateTime::parse_from_rfc3339(&self.expires_at)
            .map(|t| t.with_timezone(&Utc) <= now)
            .unwrap_or(false)
    }

    /// What the Tests page shows.
    pub fn summary(&self, now: DateTime<Utc>) -> serde_json::Value {
        serde_json::json!({
            "owner": self.owner,
            "reason": self.reason,
            "ticket": self.ticket,
            "since": self.since,
            "expires_at": self.expires_at,
            "expired": self.expired(now),
        })
    }
}

/// Keeps a test's quarantine terms in step with its state: a quarantined
/// test with none gets them (its owner, else CoderHelm; its recorded cause
/// as the reason; its ticket; the default expiry from when it entered), and
/// a test out of quarantine keeps none.
pub fn keep_terms(r: &mut super::model::TestRecord, now: DateTime<Utc>) {
    if !r.quarantined {
        r.care.quarantine_terms = None;
        return;
    }
    if r.care.quarantine_terms.is_some() {
        return;
    }
    let since = r
        .quarantined_since
        .as_deref()
        .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
        .map(|t| t.with_timezone(&Utc))
        .unwrap_or(now);
    let owner = r
        .owner
        .clone()
        .filter(|o| !o.trim().is_empty())
        .unwrap_or_else(|| "CoderHelm".into());
    let reason = match &r.cause {
        Some(c) if !c.evidence.trim().is_empty() => format!("{}: {}", c.label, c.evidence),
        Some(c) => c.label.clone(),
        None => format!(
            "{} on the default branch; cause not worked out yet",
            r.health.as_str()
        ),
    };
    let ticket = r.ticket_url.clone().unwrap_or_default();
    r.care.quarantine_terms = QuarantineTerms::new(&owner, &reason, &ticket, since, None).ok();
}

// ── the pull request ──────────────────────────────────────────────────────

/// Headings every test-fix description carries.
pub const BODY_HEADINGS: [&str; 5] = [
    "Root cause",
    "Class",
    "Evidence",
    "Why this fixes it",
    "Pass rate before and after",
];

/// The section that names the cause, for the pull request's description.
pub fn cause_section(
    d: &Diagnosis,
    repro: &Repro,
    rates: &PassRates,
    proof_verdict: Option<&ProofVerdict>,
) -> String {
    let mut s = String::new();
    s.push_str(&format!(
        "### Root cause\n{}\n\n",
        if d.cause.is_empty() {
            "Not named."
        } else {
            &d.cause
        }
    ));
    s.push_str(&format!(
        "### Class\n{}\n\n",
        d.class
            .map(|c| format!("`{}`: {}", c.as_str(), c.words()))
            .unwrap_or_else(|| "Not classified.".into())
    ));
    s.push_str("### Evidence\n");
    s.push_str(&format!("{}\n", repro.line()));
    for t in &d.trace_lines {
        s.push_str(&format!("```\n{t}\n```\n"));
    }
    if !d.cited.is_empty() {
        s.push_str(&format!("Cause in: {}\n", d.cited.join(", ")));
    }
    if let Some(b) = &rates.bisect {
        s.push_str(&format!(
            "Last commit it passed on: {}; first that failed: {}\n",
            short(&b.last_good),
            short(&b.first_bad)
        ));
    }
    s.push_str(&format!(
        "\n### Why this fixes it\n{}\n\n",
        if d.why_fix.is_empty() {
            "Not stated."
        } else {
            &d.why_fix
        }
    ));
    s.push_str("### Pass rate before and after\n");
    let m = |m: Option<Measure>| m.map(|m| m.line()).unwrap_or_else(|| "not measured".into());
    s.push_str(&format!("- Base branch: {}\n", m(rates.base)));
    s.push_str(&format!("- This head: {}\n", m(rates.head)));
    if let Some(p) = proof_verdict {
        s.push_str(&format!("- {}\n", p.sentence()));
    }
    s
}

/// What a test-fix description is missing.
pub fn body_problems(body: &str) -> Vec<String> {
    let l = body.to_lowercase();
    BODY_HEADINGS
        .iter()
        .filter(|h| !l.contains(&h.to_lowercase()))
        .map(|h| format!("the description has no `{h}` section"))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    #[test]
    fn a_proofs_routes_feed_the_evidence_and_its_count() {
        use crate::e2e::proof_routes::{repeat_count, Tally};
        let m = Measure::from(Tally {
            passed: 20,
            failed: 0,
            not_reached: 2,
        });
        assert_eq!((m.counted(), m.not_reached), (20, 2));
        // A test failing one run in five needs more than the review's count.
        let measured = measured_repeats(Some(0.2));
        assert_eq!(
            repeat_count(10, measured),
            repeats_for(0.2, CONFIDENCE).runs
        );
        assert_eq!(repeat_count(10, measured_repeats(None)), 10);
        // Routes that never reached the page never make a proof fail.
        assert!(!matches!(
            proof(Some(0.2), &m, ("abc", "abc"), ("", "")),
            ProofVerdict::Fails { .. }
        ));
    }

    fn file(path: &str, patch: &str) -> (String, String, String) {
        (path.into(), "modified".into(), patch.into())
    }

    fn report_failure() -> FailureExtract {
        FailureExtract {
            test: "cart › a paperback goes in the basket".into(),
            file: "e2e/cart.spec.ts".into(),
            status: "failed".into(),
            error: "expect(locator).toHaveText(expected) failed\nExpected: \"1 item\"\nReceived: \"0 items\"".into(),
            attachments: vec!["data/a1b2.zip".into(), "data/a1b2.png".into()],
            source: "s3://acme-bookstore-reports/run-7/index.html".into(),
            ..Default::default()
        }
    }

    #[test]
    fn classes_parse_and_place_the_fix() {
        assert_eq!(FailureClass::parse("App bug"), Some(FailureClass::AppBug));
        assert_eq!(
            FailureClass::parse("`ci_infra`"),
            Some(FailureClass::CiInfra)
        );
        assert_eq!(
            FailureClass::parse("timing/race"),
            Some(FailureClass::TimingRace)
        );
        assert_eq!(FailureClass::parse("cosmic rays"), None);
        assert_eq!(FailureClass::AppBug.locations(), &[FixLocation::App]);
        assert!(FailureClass::ThirdParty.outside_code());
        assert!(!FailureClass::TestDataEnv.outside_code());
        for c in FailureClass::ALL {
            assert_eq!(FailureClass::parse(c.as_str()), Some(c));
        }
    }

    #[test]
    fn runs_that_never_reached_the_page_are_not_failures() {
        let runs = vec![
            RunResult::failed(
                "net::ERR_TUNNEL_CONNECTION_FAILED at https://staging.acme-books.test/cart",
            ),
            RunResult::failed("CODERHELM_EGRESS_BLOCKED staging.acme-books.test"),
            RunResult::Passed,
            RunResult::failed("Expected: \"1 item\" Received: \"0 items\""),
        ];
        let m = Measure::of(&runs);
        assert_eq!((m.passed, m.failed, m.not_reached), (1, 1, 2));
        assert_eq!(m.rate(), Some(0.5));
        assert!(m.line().contains("2 more never reached"));
        let blocked = Measure {
            not_reached: 20,
            ..Default::default()
        };
        assert!(!blocked.every_run_failed());
        assert!(matches!(
            reproduction(
                Some((&blocked, "https://staging.acme-books.test", None)),
                &[],
                None
            ),
            Repro::Unrunnable { .. }
        ));
    }

    #[test]
    fn a_report_with_its_trace_is_a_reproduction_and_bare_words_are_not() {
        let r = reproduction(None, &[report_failure()], None);
        assert!(r.reproduced());
        assert!(r.line().contains("its trace"));
        let mut bare = report_failure();
        bare.attachments.clear();
        assert!(!reproduction(None, &[bare], None).reproduced());
    }

    #[test]
    fn no_reproduction_means_no_code_change() {
        assert!(matches!(
            next_step(&Repro::None, Some(FailureClass::TestBug), None),
            Next::GatherEvidence { .. }
        ));
        let few = Repro::NotReproduced {
            measure: Measure {
                passed: 10,
                ..Default::default()
            },
        };
        match next_step(&few, Some(FailureClass::TimingRace), Some(0.05)) {
            Next::GatherEvidence { what } => assert!(what.contains("needs 59 runs"), "{what}"),
            other => panic!("{other:?}"),
        }
        let many = Repro::NotReproduced {
            measure: Measure {
                passed: 80,
                ..Default::default()
            },
        };
        assert!(matches!(
            next_step(&many, None, Some(0.05)),
            Next::Quarantine { .. }
        ));
        let r = reproduction(None, &[report_failure()], None);
        assert_eq!(next_step(&r, Some(FailureClass::AppBug), None), Next::Fix);
        assert!(matches!(
            next_step(&r, Some(FailureClass::ThirdParty), None),
            Next::Quarantine { .. }
        ));
        assert!(matches!(
            next_step(&r, None, None),
            Next::GatherEvidence { .. }
        ));
    }

    #[test]
    fn the_first_bad_commit_is_found_and_the_middle_is_run_next() {
        let m = |p, f| {
            Some(Measure {
                passed: p,
                failed: f,
                not_reached: 0,
            })
        };
        let commits = vec![
            ("a1".to_string(), m(10, 0)),
            ("b2".to_string(), m(10, 0)),
            ("c3".to_string(), None),
            ("d4".to_string(), None),
            ("e5".to_string(), None),
            ("f6".to_string(), m(7, 3)),
        ];
        let b = first_bad(&commits).unwrap();
        assert_eq!((b.last_good.as_str(), b.first_bad.as_str()), ("b2", "f6"));
        assert_eq!(bisect_next(&commits).as_deref(), Some("d4"));
    }

    #[test]
    fn the_diagnosis_is_read_from_the_notes() {
        let notes = "Some thinking.\n- Class: app bug\n- Root cause: the basket count reads the cache before the add resolves\n- Trace: Received: \"0 items\"\n- Cause in: apps/shop/src/basket/count.ts:41\n- Why this fixes it: the count waits for the add's response\n- Justify raised_timeout: Received: \"0 items\"\n";
        let d = Diagnosis::from_notes(notes);
        assert_eq!(d.class, Some(FailureClass::AppBug));
        assert_eq!(d.cited, vec!["apps/shop/src/basket/count.ts:41"]);
        assert_eq!(d.justified.len(), 1);
        assert!(trace_problems(&d, &[&report_failure().error]).is_empty());
        let mut made_up = d.clone();
        made_up.trace_lines = vec!["TypeError: basket is undefined".into()];
        assert_eq!(
            trace_problems(&made_up, &[&report_failure().error]).len(),
            1
        );
        made_up.trace_lines.push("Received: \"0 items\"".into());
        assert!(trace_problems(&made_up, &[&report_failure().error]).is_empty());
    }

    #[test]
    fn the_class_must_fit_the_evidence() {
        let race = Diagnosis {
            class: Some(FailureClass::TimingRace),
            cause: "the click lands before hydration".into(),
            trace_lines: vec!["Received: \"0 items\"".into()],
            ..Default::default()
        };
        let every = PassRates {
            base: Some(Measure {
                failed: 10,
                ..Default::default()
            }),
            ..Default::default()
        };
        let p = class_problems(&race, &Repro::None, &every, &[]);
        assert!(
            p.iter().any(|x| x.contains("failed every counted run")),
            "{p:?}"
        );
        let third = Diagnosis {
            class: Some(FailureClass::ThirdParty),
            cause: "the payment sandbox refused the card".into(),
            trace_lines: vec!["POST https://pay.example-gateway.test/v1/charge 503".into()],
            ..Default::default()
        };
        assert!(class_problems(
            &third,
            &Repro::None,
            &PassRates::default(),
            &["acme-books.test".into()]
        )
        .is_empty());
        let own = Diagnosis {
            trace_lines: vec!["GET https://staging.acme-books.test/cart 503".into()],
            ..third
        };
        assert!(!class_problems(
            &own,
            &Repro::None,
            &PassRates::default(),
            &["acme-books.test".into()]
        )
        .is_empty());
    }

    #[test]
    fn broadened_selectors_are_caught() {
        let patch = "@@ -1,2 +1,2 @@\n-  await page.getByRole('button', { name: 'Add to basket', exact: true }).click();\n+  await page.getByRole('button', { name: /add/i }).first().click();\n";
        let r = broadened_selectors(&[file("e2e/pages/cart.ts", patch)]);
        assert_eq!(r.len(), 1);
        assert_eq!(r[0].kind, Banned::BroadenedSelector);
        let narrower = "@@ -1,2 +1,2 @@\n-  await page.locator('button').first().click();\n+  await page.getByRole('button', { name: 'Add to basket', exact: true }).click();\n";
        assert!(broadened_selectors(&[file("e2e/pages/cart.ts", narrower)]).is_empty());
        let app = "@@ -1 +1 @@\n-  el.querySelector('#a')\n+  el.querySelector('[id^=a]')\n";
        assert!(broadened_selectors(&[file("apps/shop/src/a.ts", app)]).is_empty());
    }

    #[test]
    fn a_sleep_is_never_justified_and_a_timeout_only_for_a_shown_race() {
        let sleep = "@@ -1,2 +1,3 @@\n   await page.goto('/cart');\n+  await page.waitForTimeout(2000);\n   await expect(count).toHaveText('1 item');\n";
        let race = Diagnosis {
            class: Some(FailureClass::TimingRace),
            trace_lines: vec!["waiting for getByText('1 item')".into()],
            justified: vec![Justification {
                kind: Banned::FixedSleep,
                trace_line: "waiting for getByText('1 item')".into(),
            }],
            ..Default::default()
        };
        let r = judge_diff(&[file("e2e/cart.spec.ts", sleep)], &race);
        assert!(r.iter().any(|x| x.kind == Banned::FixedSleep), "{r:?}");
    }

    #[test]
    fn an_app_bug_fixed_only_in_the_test_is_refused() {
        let d = Diagnosis {
            class: Some(FailureClass::AppBug),
            ..Default::default()
        };
        let test_only = "@@ -1 +1 @@\n-  await expect(count).toHaveText('1 item');\n+  await expect(count).toContainText('item');\n";
        let r = judge_diff(&[file("e2e/cart.spec.ts", test_only)], &d);
        assert!(r.iter().any(|x| x.kind == Banned::AppBugInTest), "{r:?}");
        assert!(
            r.iter().any(|x| x.kind == Banned::WeakenedAssertion),
            "{r:?}"
        );
        let app = "@@ -1 +1 @@\n-  return cache.count;\n+  return (await pending).count;\n";
        assert!(judge_diff(&[file("apps/shop/src/basket/count.ts", app)], &d).is_empty());
    }

    #[test]
    fn outside_causes_change_no_code() {
        let d = Diagnosis {
            class: Some(FailureClass::CiInfra),
            ..Default::default()
        };
        let any = "@@ -1 +1 @@\n-  a();\n+  b();\n";
        let r = judge_diff(&[file("e2e/cart.spec.ts", any)], &d);
        assert_eq!(r[0].kind, Banned::CodeForOutsideCause);
    }

    #[test]
    fn the_repeat_count_scales_with_the_flake_rate() {
        assert_eq!(repeats_for(0.5, 0.95).runs, MIN_REPEATS);
        assert_eq!(repeats_for(0.10, 0.95).runs, 29);
        assert_eq!(repeats_for(0.05, 0.95).runs, 59);
        assert_eq!(repeats_for(0.02, 0.95).runs, 149);
        let rare = repeats_for(0.001, 0.95);
        assert!(rare.capped && rare.runs == MAX_REPEATS);
        assert_eq!(
            repeats_for(0.0, 0.95).runs,
            29,
            "unmeasured is taken as one in ten"
        );
        assert!(repeats_for(0.02, 0.95).runs > repeats_for(0.2, 0.95).runs);
    }

    #[test]
    fn a_proof_needs_enough_runs_on_the_head_and_the_failing_target() {
        let twenty = Measure {
            passed: 20,
            ..Default::default()
        };
        let failed_on = "https://staging.acme-books.test";
        assert_eq!(
            proof(
                Some(0.05),
                &twenty,
                ("abc123", "abc123"),
                (failed_on, failed_on)
            ),
            ProofVerdict::TooFew { have: 20, need: 59 }
        );
        assert!(proof(
            Some(0.3),
            &twenty,
            ("abc123", "abc123"),
            (failed_on, failed_on)
        )
        .holds());
        assert!(matches!(
            proof(
                Some(0.3),
                &twenty,
                ("abc123", "abc123"),
                ("http://localhost:3000", failed_on)
            ),
            ProofVerdict::WrongTarget { .. }
        ));
        assert!(matches!(
            proof(
                Some(0.3),
                &twenty,
                ("def456", "abc123"),
                (failed_on, failed_on)
            ),
            ProofVerdict::WrongHead { .. }
        ));
        assert!(same_target(
            "https://pr-12.preview.acme-books.test/cart",
            "https://pr-40.preview.acme-books.test"
        ));
    }

    #[test]
    fn duplicates_join_one_run() {
        let open = vec![OpenFix {
            run_id: "run-1".into(),
            test_ids: vec!["t-basket".into()],
            file: "e2e/cart.spec.ts".into(),
            signatures: vec![signature::signature(
                "Expected: \"1 item\" Received: \"0 items\"",
                "",
            )],
        }];
        let again = Occurrence {
            test_id: "t-basket".into(),
            file: "e2e/cart.spec.ts".into(),
            error: "a different error".into(),
            ..Default::default()
        };
        assert_eq!(
            attach(&open, &again),
            Attach::Join {
                run_id: "run-1".into(),
                sibling: false
            }
        );
        let sibling = Occurrence {
            test_id: "t-basket-mobile".into(),
            file: "e2e/cart.spec.ts".into(),
            error: "Expected: \"1 item\" Received: \"0 items\"".into(),
            ..Default::default()
        };
        assert_eq!(
            attach(&open, &sibling),
            Attach::Join {
                run_id: "run-1".into(),
                sibling: true
            }
        );
        let other = Occurrence {
            test_id: "t-search".into(),
            file: "e2e/search.spec.ts".into(),
            error: "Expected: \"1 item\" Received: \"0 items\"".into(),
            ..Default::default()
        };
        assert_eq!(attach(&open, &other), Attach::New);
    }

    #[test]
    fn a_failure_after_merge_reopens_the_same_run() {
        let mut w = Watch::new(
            "run-1",
            "t-basket",
            "abc1234def",
            "2030-03-01T00:00:00Z",
            Some(0.3),
        );
        assert_eq!(w.need, MIN_REPEATS);
        assert_eq!(
            w.observe(1, "abc1234", &RunResult::Passed),
            WatchStep::Watching { left: 9 }
        );
        assert_eq!(
            w.observe(1, "abc1234", &RunResult::Passed),
            WatchStep::Ignored
        );
        assert_eq!(
            w.observe(
                2,
                "abc1234",
                &RunResult::failed("ERR_TUNNEL_CONNECTION_FAILED")
            ),
            WatchStep::Ignored
        );
        match w.observe(3, "fff9999", &RunResult::failed("Received: \"0 items\"")) {
            WatchStep::Reopen { run_id, evidence } => {
                assert_eq!(run_id, "run-1");
                assert!(evidence.contains("0 items") && evidence.contains("1 clean run"));
            }
            other => panic!("{other:?}"),
        }
        let mut held = Watch::new("run-2", "t", "s", "", Some(0.9));
        for i in 0..MIN_REPEATS {
            let step = held.observe(u64::from(i), "s", &RunResult::Passed);
            if i + 1 == MIN_REPEATS {
                assert_eq!(step, WatchStep::Held);
            }
        }
        assert_eq!(Watch::new("r", "t", "s", "", Some(0.001)).need, MAX_WATCH);
    }

    #[test]
    fn a_watch_never_counts_a_bad_run_or_a_test_that_did_not_run() {
        use crate::e2e::model::{Attempt, AttemptError, AttemptStatus};
        let at = |status: AttemptStatus, error: Option<&str>| Attempt {
            retry: 0,
            status,
            duration_ms: 10,
            error: error.map(|m| AttemptError {
                message: m.into(),
                signature: String::new(),
                selector: None,
            }),
            trace_url: None,
            video_url: None,
            screenshot_url: None,
        };
        let failed = [at(AttemptStatus::Failed, Some("Received: \"0 items\""))];
        let passed = [at(AttemptStatus::Passed, None)];
        let skipped = [at(AttemptStatus::Skipped, None)];
        // A run that failed as a whole: never a failure of the test.
        assert!(matches!(
            watch_result(&failed, true),
            RunResult::NotReached { .. }
        ));
        assert!(matches!(
            watch_result(&passed, true),
            RunResult::NotReached { .. }
        ));
        // A test that didn't run: never a pass towards holding the fix.
        for none in [
            &skipped[..],
            &[],
            &[at(AttemptStatus::Interrupted, None)][..],
        ] {
            assert!(matches!(
                watch_result(none, false),
                RunResult::NotReached { .. }
            ));
        }
        assert_eq!(watch_result(&passed, false), RunResult::Passed);
        assert!(matches!(
            watch_result(&failed, false),
            RunResult::Failed { .. }
        ));
        assert!(matches!(
            watch_result(&[at(AttemptStatus::TimedOut, None)], false),
            RunResult::Failed { .. }
        ));
        // Fed to the watch: neither reopens nor counts.
        let mut w = Watch::new("run-1", "t", "abc1234", "", Some(0.3));
        assert_eq!(
            w.observe(1, "abc1234", &watch_result(&failed, true)),
            WatchStep::Ignored
        );
        assert_eq!(
            w.observe(2, "abc1234", &watch_result(&skipped, false)),
            WatchStep::Ignored
        );
        assert_eq!(w.passes, 0);
    }

    #[test]
    fn quarantine_has_an_owner_a_reason_and_an_expiry() {
        let now = Utc.with_ymd_and_hms(2030, 3, 1, 9, 0, 0).unwrap();
        assert!(QuarantineTerms::new("", "x", "", now, None).is_err());
        assert!(QuarantineTerms::new("dev@acme-books.test", " ", "", now, None).is_err());
        assert!(QuarantineTerms::new("dev@acme-books.test", "x", "", now, Some(90)).is_err());
        let t = QuarantineTerms::new(
            "dev@acme-books.test",
            "payment sandbox down",
            "BOOK-12",
            now,
            None,
        )
        .unwrap();
        assert!(!t.expired(now));
        assert!(t.expired(now + Duration::days(QUARANTINE_DAYS)));
        assert_eq!(t.summary(now)["ticket"], "BOOK-12");
    }

    #[test]
    fn the_description_names_the_cause() {
        let d = Diagnosis::from_notes("Class: test_bug\nRoot cause: the helper waits for a row when the empty shelf is valid\nTrace: waiting for locator('.row')\nCause in: e2e/pages/shelf.ts:12\nWhy this fixes it: it waits for a row or the empty message");
        let rates = PassRates {
            base: Some(Measure {
                passed: 6,
                failed: 4,
                not_reached: 0,
            }),
            head: Some(Measure {
                passed: 29,
                failed: 0,
                not_reached: 0,
            }),
            bisect: None,
        };
        let s = cause_section(
            &d,
            &reproduction(None, &[report_failure()], None),
            &rates,
            Some(&ProofVerdict::Holds { runs: 29 }),
        );
        assert!(body_problems(&s).is_empty(), "{:?}", body_problems(&s));
        assert!(s.contains("6/10 passed") && s.contains("29/29"));
        assert_eq!(
            body_problems("## Summary\nfixed it").len(),
            BODY_HEADINGS.len()
        );
    }
}
