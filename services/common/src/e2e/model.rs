//! The shapes E2E results are kept in. Field names match the dashboard's
//! contract, so these serialize straight into API responses.

use serde::{Deserialize, Serialize};

/// Which report a result came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Framework {
    Playwright,
    Junit,
    Cucumber,
}

impl Framework {
    pub fn as_str(self) -> &'static str {
        match self {
            Framework::Playwright => "playwright",
            Framework::Junit => "junit",
            Framework::Cucumber => "cucumber",
        }
    }
}

/// How one attempt of a test ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum AttemptStatus {
    #[serde(rename = "passed")]
    Passed,
    #[serde(rename = "failed")]
    Failed,
    #[serde(rename = "timedOut")]
    TimedOut,
    #[serde(rename = "skipped")]
    Skipped,
    #[serde(rename = "interrupted")]
    Interrupted,
}

impl AttemptStatus {
    pub fn is_failure(self) -> bool {
        matches!(self, AttemptStatus::Failed | AttemptStatus::TimedOut)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AttemptError {
    pub message: String,
    pub signature: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub selector: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Attempt {
    pub retry: u32,
    pub status: AttemptStatus,
    pub duration_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<AttemptError>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trace_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub video_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub screenshot_url: Option<String>,
}

/// What a test did in one run, across its attempts.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Outcome {
    Passed,
    Failed,
    /// Failed, then passed on a retry of the same commit.
    Flaky,
    Skipped,
}

impl Outcome {
    pub fn of(attempts: &[Attempt]) -> Outcome {
        let ran: Vec<&Attempt> = attempts
            .iter()
            .filter(|a| !matches!(a.status, AttemptStatus::Skipped))
            .collect();
        if ran.is_empty() {
            return Outcome::Skipped;
        }
        let any_fail = ran.iter().any(|a| a.status.is_failure());
        let any_pass = ran.iter().any(|a| a.status == AttemptStatus::Passed);
        match (any_fail, any_pass) {
            (true, true) => Outcome::Flaky,
            (true, false) => Outcome::Failed,
            (false, true) => Outcome::Passed,
            // Only interrupted attempts: the run died, not the test.
            (false, false) => Outcome::Skipped,
        }
    }
}

/// One test as read from a report, before anything is stored.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedTest {
    pub framework: Framework,
    pub file: String,
    pub suite: Vec<String>,
    pub title: String,
    pub project: Option<String>,
    pub tags: Vec<String>,
    pub attempts: Vec<Attempt>,
}

impl ParsedTest {
    /// Stable id across runs: framework, file, suite path, title, project.
    pub fn id(&self) -> String {
        test_id(
            self.framework,
            &self.file,
            &self.suite,
            &self.title,
            self.project.as_deref(),
        )
    }

    pub fn full_title(&self) -> String {
        let mut parts = self.suite.clone();
        parts.push(self.title.clone());
        parts.join(" › ")
    }
}

pub fn test_id(
    framework: Framework,
    file: &str,
    suite: &[String],
    title: &str,
    project: Option<&str>,
) -> String {
    let key = format!(
        "{}|{}|{}|{}|{}",
        framework.as_str(),
        file,
        suite.join(" › "),
        title,
        project.unwrap_or("")
    );
    crate::content_hash(&key)[..20].to_string()
}

/// A workflow run as the dashboard lists it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Run {
    pub run_key: String,
    pub repo: String,
    pub workflow: String,
    pub run_id: u64,
    pub run_attempt: u32,
    pub branch: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pr: Option<u64>,
    pub sha: String,
    pub event: String,
    pub framework: String,
    pub started_at: String,
    pub duration_ms: u64,
    pub passed: u32,
    pub failed: u32,
    pub flaky: u32,
    pub skipped: u32,
    pub bad_run: bool,
    pub url: String,
    pub status: String,
    /// Failures of tests that were quarantined at the time.
    #[serde(default)]
    pub quarantined_failures: u32,
    /// Every failure in the run was quarantined, so it no longer blocks.
    #[serde(default)]
    pub rescued: bool,
    /// Titles of the quarantined tests that failed in this run.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub quarantined_tests: Vec<String>,
}

impl Run {
    pub fn key(run_id: u64, run_attempt: u32) -> String {
        format!("{run_id}-{run_attempt}")
    }
}

/// What reading one workflow run found. Kept with the run's claim, so a CI
/// decision can tell a run that failed only on quarantined tests from a real
/// failure, or from one still being read.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum IngestOutcome {
    /// Claimed and still being read.
    Reading,
    /// The run uploaded no test report CoderHelm can read.
    NoTests,
    /// The run's tests were read.
    Read {
        failed: u32,
        /// Every failure was a quarantined test.
        rescued: bool,
        /// Titles of the quarantined tests that failed.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        quarantined: Vec<String>,
    },
}

/// A test's line in a stored run.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Execution {
    pub test_id: String,
    pub title: String,
    pub file: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project: Option<String>,
    pub attempts: Vec<Attempt>,
    pub outcome: Outcome,
}

/// One run in a test's history.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HistoryEntry {
    pub run_key: String,
    pub sha: String,
    pub branch: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pr: Option<u64>,
    pub at: String,
    pub outcome: Outcome,
    /// Failures in a run that broke as a whole are not the test's fault.
    #[serde(default)]
    pub bad_run: bool,
    /// Kept for the most recent runs only; older entries keep the outcome.
    #[serde(default)]
    pub attempts: Vec<Attempt>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum State {
    Healthy,
    Flaky,
    Broken,
    Quarantined,
    Fixed,
}

impl State {
    pub fn as_str(self) -> &'static str {
        match self {
            State::Healthy => "healthy",
            State::Flaky => "flaky",
            State::Broken => "broken",
            State::Quarantined => "quarantined",
            State::Fixed => "fixed",
        }
    }
}

pub const CAUSES: &[&str] = &[
    "selector_changed",
    "missing_wait",
    "test_data_clash",
    "environment",
    "network",
    "timing",
    "order_dependence",
    "animation_loader",
    "unknown",
];

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Cause {
    pub label: String,
    pub evidence: String,
    /// What outside the test it depends on (a service, shared data, the
    /// preview it runs against), when the cause is outside the test.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub depends_on: Option<String>,
    /// How the test can be made independent of that, or why it can't.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub independent: Option<String>,
    /// When it was worked out.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub at: Option<String>,
    /// Set once later runs contradict it: what the history shows now.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub out_of_date: Option<String>,
}

/// A pull request as CoderHelm last read it from GitHub.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PrSeen {
    pub url: String,
    /// `open` | `draft` | `merged` | `closed`
    pub state: String,
    /// `passing` | `failing` | `running`, while it is open.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub checks: Option<String>,
    #[serde(default)]
    pub seen_at: String,
    /// Who merged or closed it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub by: Option<String>,
}

/// A pull request that deletes a quarantined test.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Removal {
    /// `running` | `opened` | `merged` | `declined` | `failed`
    pub status: String,
    /// Who asked: a person's email, or `coderhelm` when its rule was met.
    pub by: String,
    pub at: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pr: Option<PrSeen>,
    /// Why removal is reasonable, one fact per line.
    #[serde(default)]
    pub evidence: Vec<String>,
    /// Why it ended without a pull request, or who declined it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    /// Who approved the pull request that merged.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub approved_by: Vec<String>,
}

/// Why a test left quarantine by itself.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Release {
    pub at: String,
    pub reason: String,
    pub passes: u32,
    pub sources: u32,
    pub hours: u32,
}

/// What CoderHelm is doing about a quarantined test, beyond its health.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Care {
    /// The run writing the current fix.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fix_run_id: Option<String>,
    /// Who asked for the current fix: a person's email, or `auto`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fix_by: Option<String>,
    /// When a person asked for it (the worker starts it moments later).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fix_requested_at: Option<String>,
    /// "Run on": where the person who asked for the next fix or removal
    /// chose to run it (the run message's `route_override`); taken when
    /// its run starts.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_where: Option<String>,
    /// The fix pull request as last read.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fix_pr: Option<PrSeen>,
    /// Why the last fix attempt ended without a fix, and when.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fix_failure: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fix_failed_at: Option<String>,
    /// Fix attempts that ended without a fix since it was quarantined.
    #[serde(default)]
    pub fix_failures: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub removal: Option<Removal>,
    /// The last time it left quarantine by itself, and why.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub release: Option<Release>,
    /// Each time it was quarantined again within the window after leaving
    /// by itself.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub bounces: Vec<String>,
    /// While quarantined: its owner, reason, ticket and expiry
    /// (`fix_evidence::QuarantineTerms`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quarantine_terms: Option<super::fix_evidence::QuarantineTerms>,
    /// The watch on a merged fix: the test's next default-branch runs
    /// (`fix_evidence::Watch`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub watch: Option<super::fix_evidence::Watch>,
}

/// A change of state, with why. Kept as the test's audit log.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StateEvent {
    pub at: String,
    pub from: String,
    pub to: String,
    pub reason: String,
    pub actor: String,
}

/// Everything known about one test. Stored as one item; the dashboard's
/// `Test` shape is derived from it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TestRecord {
    pub id: String,
    pub repo: String,
    pub framework: Framework,
    pub file: String,
    pub title: String,
    #[serde(default)]
    pub project: Option<String>,
    #[serde(default)]
    pub tags: Vec<String>,
    /// Whether the test is flaky or broken, before any quarantine.
    pub health: State,
    #[serde(default)]
    pub quarantined: bool,
    #[serde(default)]
    pub quarantined_since: Option<String>,
    /// Who quarantined it: `auto` or a person's email.
    #[serde(default)]
    pub quarantined_by: Option<String>,
    #[serde(default)]
    pub never_quarantine: bool,
    #[serde(default)]
    pub owner: Option<String>,
    #[serde(default)]
    pub cause: Option<Cause>,
    #[serde(default)]
    pub last_flip_at: Option<String>,
    #[serde(default)]
    pub runs_since_flip: u32,
    #[serde(default)]
    pub fix_merged_at: Option<String>,
    #[serde(default)]
    pub ticket_url: Option<String>,
    #[serde(default)]
    pub fix_pr_url: Option<String>,
    #[serde(default)]
    pub fix_status: Option<String>,
    /// The branch the current fix (or its reproduction) runs on.
    #[serde(default)]
    pub fix_branch: Option<String>,
    /// When the current fix phase started; runs before it are ignored.
    #[serde(default)]
    pub fix_phase_at: Option<String>,
    /// The workflow file the test last ran in, for dispatching repeat runs.
    #[serde(default)]
    pub workflow_path: Option<String>,
    /// Fix and removal work, and how it last left quarantine.
    #[serde(default)]
    pub care: Care,
    pub last_seen: String,
    #[serde(default)]
    pub history: Vec<HistoryEntry>,
    #[serde(default)]
    pub events: Vec<StateEvent>,
}

impl TestRecord {
    /// The state shown first: quarantined wins over flaky; broken is never
    /// quarantined.
    pub fn state(&self) -> State {
        match self.health {
            State::Broken => State::Broken,
            _ if self.quarantined => State::Quarantined,
            other => other,
        }
    }

    pub fn flags(&self) -> Vec<String> {
        let mut flags = Vec::new();
        if self.quarantined && !matches!(self.health, State::Broken | State::Healthy) {
            flags.push(self.health.as_str().to_string());
        }
        if self.never_quarantine {
            flags.push("never_quarantine".to_string());
        }
        flags
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Evidence {
    pub kind: String,
    pub text: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Recommendation {
    pub id: String,
    pub repo: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub area: Option<String>,
    pub title: String,
    pub why: String,
    pub evidence: Vec<Evidence>,
    pub status: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pr_url: Option<String>,
    #[serde(default)]
    pub created_at: String,
    /// Where a generated test stands: `burn_in` | `base_check` while it proves
    /// itself.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub phase: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub phase_at: Option<String>,
    /// Titles of the tests the generated PR added.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub new_tests: Vec<String>,
    /// The rules that built it ([`super::suggest::RULES`]); 0 on one built
    /// before suggestions were about pages and journeys.
    #[serde(default)]
    pub rules: u32,
    /// `page` or `journey`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    /// The page's route, for a page.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub route: Option<String>,
    /// The strongest reason it is worth a test: `errors`, `risky`, `busy`,
    /// `changes` or `bug_fix`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    /// Every reason it has, strongest first.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub reasons: Vec<String>,
    /// Higher is riskier; the list is ordered by it.
    #[serde(default)]
    pub score: u32,
    /// The pull requests that changed it, newest first.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub prs: Vec<PrRef>,
    /// What it rests on (`pr:12`, `err:...`): a dismissed suggestion comes
    /// back only when something new joins these.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub fingerprints: Vec<String>,
    /// The fingerprints it had when it was dismissed.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub seen: Vec<String>,
    /// Dismissed before, and back because new evidence arrived.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub reopened: bool,
}

/// A pull request a suggestion rests on.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PrRef {
    pub number: u64,
    pub title: String,
    pub url: String,
    #[serde(default)]
    pub at: String,
    /// A bug fix that added no test.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub fix: bool,
}

/// A team's E2E settings.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Settings {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default)]
    pub auto_quarantine: bool,
    #[serde(default)]
    pub fix_prs: bool,
    /// `github` | `jira` | `off`
    #[serde(default = "default_tickets")]
    pub tickets: String,
    #[serde(default)]
    pub burn_in: bool,
    /// `owner/name` repos it applies to. Empty means all.
    #[serde(default)]
    pub repos: Vec<String>,
    /// Days a test stays quarantined before its owner gets a ticket.
    #[serde(default = "default_ticket_after_days")]
    pub ticket_after_days: u32,
    /// Where each repository's test reports are kept, and the address its
    /// tests run against (see [`super::report_source`]).
    #[serde(default)]
    pub report_sources: Vec<super::report_source::ReportSource>,
    /// Fix and removal runs CoderHelm starts by itself, per repository per
    /// week. Each is a full coding run, so this bounds what they cost;
    /// a person's request is never counted.
    #[serde(default = "default_auto_fixes_per_week")]
    pub auto_fixes_per_week: u32,
}

fn default_tickets() -> String {
    "off".to_string()
}

/// Days in quarantine before a ticket, unless the team picks another number.
pub const DEFAULT_TICKET_AFTER_DAYS: u32 = 2;
/// The range a team can pick for `ticket_after_days`.
pub const TICKET_AFTER_DAYS_RANGE: std::ops::RangeInclusive<u32> = 1..=30;

fn default_ticket_after_days() -> u32 {
    DEFAULT_TICKET_AFTER_DAYS
}

/// Automatic fix runs per repository per week, unless the team picks
/// another number.
pub const DEFAULT_AUTO_FIXES_PER_WEEK: u32 = 2;
/// The range a team can pick for `auto_fixes_per_week`.
pub const AUTO_FIXES_PER_WEEK_RANGE: std::ops::RangeInclusive<u32> = 1..=10;

fn default_auto_fixes_per_week() -> u32 {
    DEFAULT_AUTO_FIXES_PER_WEEK
}

impl Default for Settings {
    fn default() -> Self {
        Settings {
            enabled: false,
            auto_quarantine: false,
            fix_prs: false,
            tickets: default_tickets(),
            burn_in: false,
            repos: Vec::new(),
            ticket_after_days: DEFAULT_TICKET_AFTER_DAYS,
            report_sources: Vec::new(),
            auto_fixes_per_week: DEFAULT_AUTO_FIXES_PER_WEEK,
        }
    }
}

impl Settings {
    pub fn covers(&self, repo: &str) -> bool {
        self.enabled
            && (self.repos.is_empty() || self.repos.iter().any(|r| r.eq_ignore_ascii_case(repo)))
    }

    /// Where `repo`'s test reports are kept, when the team said.
    pub fn report_source(&self, repo: &str) -> Option<&super::report_source::ReportSource> {
        self.report_sources
            .iter()
            .find(|s| s.repo.eq_ignore_ascii_case(repo) && !s.location.trim().is_empty())
    }

    /// Why a requested change can't be saved, if it can't.
    pub fn validate(&self) -> Result<(), String> {
        for s in self
            .report_sources
            .iter()
            .filter(|s| !s.location.trim().is_empty())
        {
            s.validate()?;
        }
        if !TICKET_AFTER_DAYS_RANGE.contains(&self.ticket_after_days) {
            return Err(format!(
                "Pick between {} and {} days before a ticket is filed.",
                TICKET_AFTER_DAYS_RANGE.start(),
                TICKET_AFTER_DAYS_RANGE.end()
            ));
        }
        if !AUTO_FIXES_PER_WEEK_RANGE.contains(&self.auto_fixes_per_week) {
            return Err(format!(
                "Pick between {} and {} automatic fixes per repository per week. To stop them, turn fix pull requests off.",
                AUTO_FIXES_PER_WEEK_RANGE.start(),
                AUTO_FIXES_PER_WEEK_RANGE.end()
            ));
        }
        Ok(())
    }

    /// Keeps only known values, so a bad request can't store junk.
    pub fn sanitized(mut self) -> Settings {
        if !matches!(self.tickets.as_str(), "github" | "jira" | "off") {
            self.tickets = "off".to_string();
        }
        self.ticket_after_days = self.ticket_after_days.clamp(
            *TICKET_AFTER_DAYS_RANGE.start(),
            *TICKET_AFTER_DAYS_RANGE.end(),
        );
        self.auto_fixes_per_week = self.auto_fixes_per_week.clamp(
            *AUTO_FIXES_PER_WEEK_RANGE.start(),
            *AUTO_FIXES_PER_WEEK_RANGE.end(),
        );
        self.repos.retain(|r| {
            let r = r.trim();
            r.split('/').count() == 2 && !r.starts_with('/') && !r.ends_with('/') && r.len() <= 200
        });
        self.repos.truncate(200);
        self.report_sources = super::report_source::sanitize(self.report_sources);
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn att(retry: u32, status: AttemptStatus) -> Attempt {
        Attempt {
            retry,
            status,
            duration_ms: 10,
            error: None,
            trace_url: None,
            video_url: None,
            screenshot_url: None,
        }
    }

    #[test]
    fn outcomes_follow_attempts() {
        use AttemptStatus::*;
        assert_eq!(Outcome::of(&[att(0, Passed)]), Outcome::Passed);
        assert_eq!(
            Outcome::of(&[att(0, Failed), att(1, Passed)]),
            Outcome::Flaky
        );
        assert_eq!(
            Outcome::of(&[att(0, TimedOut), att(1, Failed)]),
            Outcome::Failed
        );
        assert_eq!(Outcome::of(&[att(0, Skipped)]), Outcome::Skipped);
        assert_eq!(Outcome::of(&[att(0, Interrupted)]), Outcome::Skipped);
        assert_eq!(Outcome::of(&[]), Outcome::Skipped);
    }

    #[test]
    fn ids_are_stable_and_distinct() {
        let a = test_id(
            Framework::Playwright,
            "a.spec.ts",
            &["S".into()],
            "t",
            Some("chromium"),
        );
        assert_eq!(
            a,
            test_id(
                Framework::Playwright,
                "a.spec.ts",
                &["S".into()],
                "t",
                Some("chromium")
            )
        );
        assert_ne!(
            a,
            test_id(
                Framework::Playwright,
                "a.spec.ts",
                &["S".into()],
                "t",
                Some("webkit")
            )
        );
        assert_ne!(
            a,
            test_id(
                Framework::Junit,
                "a.spec.ts",
                &["S".into()],
                "t",
                Some("chromium")
            )
        );
        assert_eq!(a.len(), 20);
    }

    #[test]
    fn broken_is_never_shown_as_quarantined() {
        let mut r = TestRecord {
            id: "x".into(),
            repo: "acme/web".into(),
            framework: Framework::Playwright,
            file: "a".into(),
            title: "t".into(),
            project: None,
            tags: vec![],
            health: State::Flaky,
            quarantined: true,
            quarantined_since: None,
            quarantined_by: None,
            never_quarantine: false,
            owner: None,
            cause: None,
            last_flip_at: None,
            runs_since_flip: 0,
            fix_merged_at: None,
            ticket_url: None,
            fix_pr_url: None,
            fix_status: None,
            fix_branch: None,
            fix_phase_at: None,
            workflow_path: None,
            care: Default::default(),
            last_seen: String::new(),
            history: vec![],
            events: vec![],
        };
        assert_eq!(r.state(), State::Quarantined);
        assert_eq!(r.flags(), vec!["flaky"]);
        r.health = State::Broken;
        assert_eq!(r.state(), State::Broken);
    }

    #[test]
    fn settings_drop_junk() {
        let s = Settings {
            tickets: "email".into(),
            repos: vec!["acme/web".into(), "nope".into(), "/x/".into()],
            ..Default::default()
        }
        .sanitized();
        assert_eq!(s.tickets, "off");
        assert_eq!(s.repos, vec!["acme/web"]);
        let on = Settings {
            enabled: true,
            ..Default::default()
        };
        assert!(on.covers("acme/web"));
        let scoped = Settings {
            enabled: true,
            repos: vec!["acme/web".into()],
            ..Default::default()
        };
        assert!(scoped.covers("Acme/Web"));
        assert!(!scoped.covers("acme/api"));
        assert!(!Settings::default().covers("acme/web"));
    }

    #[test]
    fn ticket_days_default_to_two_and_stay_in_range() {
        let old: Settings = serde_json::from_str(r#"{"enabled":true,"tickets":"off"}"#).unwrap();
        assert_eq!(old.ticket_after_days, 2);
        assert!(old.validate().is_ok());
        for bad in [0, 31] {
            let s = Settings {
                ticket_after_days: bad,
                ..Default::default()
            };
            assert!(s.validate().is_err(), "{bad}");
        }
        let s = Settings {
            ticket_after_days: 99,
            ..Default::default()
        }
        .sanitized();
        assert_eq!(s.ticket_after_days, 30);
        let s = Settings {
            ticket_after_days: 7,
            ..Default::default()
        };
        assert!(s.validate().is_ok());
        assert_eq!(s.sanitized().ticket_after_days, 7);
    }

    #[test]
    fn the_weekly_cap_defaults_to_two_and_stays_in_range() {
        let old: Settings = serde_json::from_str(r#"{"enabled":true,"fix_prs":true}"#).unwrap();
        assert_eq!(old.auto_fixes_per_week, 2);
        assert!(old.validate().is_ok());
        for bad in [0, 11] {
            let s = Settings {
                auto_fixes_per_week: bad,
                ..Default::default()
            };
            assert!(s.validate().unwrap_err().contains("per week"), "{bad}");
        }
        let s = Settings {
            auto_fixes_per_week: 40,
            ..Default::default()
        }
        .sanitized();
        assert_eq!(s.auto_fixes_per_week, 10);
    }

    #[test]
    fn records_saved_before_care_existed_still_read() {
        let old = r#"{"id":"x","repo":"acme/web","framework":"playwright","file":"a","title":"t",
            "health":"flaky","quarantined":true,"last_seen":"",
            "cause":{"label":"environment","evidence":"e"}}"#;
        let r: TestRecord = serde_json::from_str(old).unwrap();
        assert_eq!(r.care, Care::default());
        let c = r.cause.unwrap();
        assert!(c.out_of_date.is_none() && c.depends_on.is_none() && c.at.is_none());
    }

    #[test]
    fn report_sources_are_validated_kept_and_found_per_repo() {
        use super::super::report_source::ReportSource;
        let old: Settings = serde_json::from_str(r#"{"enabled":true}"#).unwrap();
        assert!(old.report_sources.is_empty());
        let s = Settings {
            report_sources: vec![ReportSource {
                repo: "acme/web".into(),
                location: "s3://reports/{run_id}/{attempt}/".into(),
                target_url: "https://staging.example.com".into(),
            }],
            ..Default::default()
        };
        assert!(s.validate().is_ok());
        assert!(s.report_source("Acme/Web").is_some());
        assert!(s.report_source("acme/api").is_none());
        let bad = Settings {
            report_sources: vec![ReportSource {
                repo: "acme/web".into(),
                location: "s3://reports/latest/".into(),
                target_url: String::new(),
            }],
            ..Default::default()
        };
        assert!(bad.validate().unwrap_err().contains("{run_id}"));
        assert!(bad.sanitized().report_sources.is_empty());
    }
}
