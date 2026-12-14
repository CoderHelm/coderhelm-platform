//! Security fixes: advisories that touch a team's dependencies, triaged by
//! whether the code reaches the vulnerable part, fixed with one pull request
//! per fix, and posted to the alerts channel when urgent. Shared by the
//! gateway (the API, webhooks) and the worker (inventory, sources, triage,
//! fix runs, cards: `worker::passes::security_fixes`).
//!
//! The rules:
//!
//! - Off until a team turns it on, and then a dry run (a preview, nothing
//!   opened or posted) until someone turns the dry run off.
//! - One finding per (alias cluster, repository, manifest, package): the
//!   same flaw under its CVE, GHSA and ecosystem ids counts once. Clusters
//!   are the union of OSV `aliases` ([`clusters`]); a new id that joins an
//!   existing finding's ids is merged into it ([`merge_target`]).
//! - A verdict never closes an alert. It sets the tier ([`tier_of`]) and is
//!   shown with its evidence; only a person dismisses.
//! - One pull request per fix: every finding a bump clears goes in it. P2
//!   and P3 are grouped per repository and ecosystem, daily and weekly.
//! - One card per thing: each card is claimed once (`ALERT_POSTED#SEC#...`),
//!   and a dismissed, fixed or withdrawn finding never posts.
//!
//! Records live in the settings table under the team (`pk` = team id):
//! [`CONFIG_SK`] the settings, [`finding_sk`] each finding, [`event_sk`] its
//! timeline (kept [`EVENT_TTL_DAYS`]), [`deps_sk`] each repository's
//! dependency list, [`STATE_SK`] the team's source status, [`ticket_sk`] a
//! fix run's plan. Global data (the CISA list) lives under [`GLOBAL_PK`].

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use chrono::{DateTime, Datelike, Duration, NaiveDate, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::notify::{Block, Button, Message, Size, Spacing, Text, Tone};

// ── Keys ────────────────────────────────────────────────────────────────

/// The team's settings.
pub const CONFIG_SK: &str = "SECURITY_CONFIG#TEAM";
/// The index of teams with settings (`INDEX#SECURITY_CONFIG`).
pub const INDEX_NAME: &str = "SECURITY_CONFIG";
pub const FINDING_PREFIX: &str = "SECFINDING#";
pub const EVENT_PREFIX: &str = "SECEVENT#";
pub const DEPS_PREFIX: &str = "DEPS#";
/// The team's source status: Dependabot access, when each source last synced.
pub const STATE_SK: &str = "SECURITY_STATE";
/// A fix run's plan, by ticket.
pub const TICKET_SK_PREFIX: &str = "SEC_TICKET#";
/// Global records (the CISA list).
pub const GLOBAL_PK: &str = "SECURITY#GLOBAL";
pub const KEV_SK: &str = "KEV";
/// Ticket ids of security fix runs.
pub const TICKET_PREFIX: &str = "SEC-";
/// Timeline entries are kept this long.
pub const EVENT_TTL_DAYS: i64 = 180;
/// Card claims: one card per stage, ever.
pub const CARD_CLAIM_SECS: u64 = 400 * 86_400;
/// Written into every comment CoderHelm posts for this.
pub const MARKER: &str = "<!-- coderhelm:security -->";
/// Credit for the advisory data (CC-BY).
pub const ATTRIBUTION: &str = "Advisory data: GitHub, OSV (CC-BY)";

/// The outbound hosts the feature calls (self-host docs list them).
pub const OSV_API: &str = "https://api.osv.dev";
pub const KEV_URL: &str =
    "https://www.cisa.gov/sites/default/files/feeds/known_exploited_vulnerabilities.json";
pub const EPSS_API: &str = "https://api.first.org/data/v1/epss";

pub fn finding_sk(id: &str) -> String {
    format!("{FINDING_PREFIX}{id}")
}

pub fn event_prefix(id: &str) -> String {
    format!("{EVENT_PREFIX}{id}#")
}

pub fn event_sk(id: &str, at: &DateTime<Utc>, n: u32) -> String {
    format!(
        "{EVENT_PREFIX}{id}#{}#{n:03}",
        at.format("%Y-%m-%dT%H:%M:%S%.3fZ")
    )
}

pub fn deps_sk(repo: &str) -> String {
    format!("{DEPS_PREFIX}{}", repo.to_ascii_lowercase())
}

pub fn ticket_sk(ticket: &str) -> String {
    format!("{TICKET_SK_PREFIX}{ticket}")
}

/// The claim that one card is posted for one finding (or pull request) and
/// stage: `ALERT_POSTED#SEC#<thing>#<stage>`.
pub fn card_claim_sk(thing: &str, stage: &str) -> String {
    format!("ALERT_POSTED#SEC#{thing}#{stage}")
}

pub fn is_ticket(ticket_id: &str) -> bool {
    ticket_id.starts_with(TICKET_PREFIX)
}

// ── Enums ───────────────────────────────────────────────────────────────

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum Tier {
    P0,
    P1,
    P2,
    P3,
}

impl Tier {
    pub const ALL: [Tier; 4] = [Tier::P0, Tier::P1, Tier::P2, Tier::P3];
    pub fn as_str(self) -> &'static str {
        match self {
            Tier::P0 => "P0",
            Tier::P1 => "P1",
            Tier::P2 => "P2",
            Tier::P3 => "P3",
        }
    }
    pub fn parse(s: &str) -> Option<Tier> {
        Tier::ALL
            .into_iter()
            .find(|t| t.as_str().eq_ignore_ascii_case(s.trim()))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum Verdict {
    Reachable,
    NotReachable,
    NotLoaded,
    Unknown,
    #[default]
    Pending,
}

impl Verdict {
    /// Whether reachability is settled: reachable, not reachable or not
    /// loaded. Unknown and pending are not.
    pub fn settled(self) -> bool {
        matches!(
            self,
            Verdict::Reachable | Verdict::NotReachable | Verdict::NotLoaded
        )
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum Status {
    #[default]
    Open,
    Fixing,
    PrOpen,
    Fixed,
    Dismissed,
    Withdrawn,
    NoFix,
}

impl Status {
    pub fn as_str(self) -> &'static str {
        match self {
            Status::Open => "open",
            Status::Fixing => "fixing",
            Status::PrOpen => "pr_open",
            Status::Fixed => "fixed",
            Status::Dismissed => "dismissed",
            Status::Withdrawn => "withdrawn",
            Status::NoFix => "no_fix",
        }
    }
    /// Still needs something: counted as open.
    pub fn is_open(self) -> bool {
        matches!(
            self,
            Status::Open | Status::Fixing | Status::PrOpen | Status::NoFix
        )
    }
    /// Handled: never posts again.
    pub fn is_handled(self) -> bool {
        matches!(self, Status::Fixed | Status::Dismissed | Status::Withdrawn)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum Scope {
    Runtime,
    Dev,
    #[default]
    Unknown,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum Relation {
    Direct,
    Transitive,
    #[default]
    Unknown,
}

/// When a tier's pull requests open.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Cadence {
    Now,
    Hour,
    Daily,
    Weekly,
    Off,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum MajorBumps {
    #[default]
    FixInPr,
    IssueOnly,
}

/// How many pull requests the fixes make.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum Bundle {
    /// One pull request per package (P0 and P1), with P2 and P3 grouped
    /// per repository and ecosystem on their cadence.
    PerPackage,
    /// One pull request per repository with every due fix in it; the most
    /// urgent member sets when it starts (a P0 at once, otherwise daily).
    #[default]
    PerRepo,
    /// The same, one per repository and ecosystem.
    PerRepoEcosystem,
}

impl Bundle {
    /// A policy saved before the choice existed keeps one PR per package.
    fn saved_before() -> Bundle {
        Bundle::PerPackage
    }
}

// ── The finding (the API's shape) ───────────────────────────────────────

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
#[serde(default)]
pub struct Advisory {
    pub ids: Vec<String>,
    pub primary: String,
    pub title: String,
    pub summary: String,
    pub cvss: Option<f64>,
    pub cvss_vector: Option<String>,
    pub epss: Option<f64>,
    pub epss_percentile: Option<f64>,
    pub kev: bool,
    pub kev_due: Option<String>,
    pub malware: bool,
    pub cwe: Vec<String>,
    pub published_at: Option<String>,
    pub urls: Vec<String>,
    /// `dependabot`, `osv` or `github_advisory`.
    pub source: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(default)]
pub struct EvidenceLine {
    pub file: String,
    pub line: u64,
    pub text: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(default)]
pub struct Evidence {
    pub summary: String,
    pub lines: Vec<EvidenceLine>,
    /// What was checked, in plain words.
    pub checked: String,
    /// `high`, `medium` or `low`.
    pub confidence: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(default)]
pub struct PrRef {
    pub number: u64,
    pub url: String,
    /// `pending`, `passing`, `failing`, or none yet.
    pub ci: Option<String>,
    /// `open`, `merged` or `closed`.
    pub state: String,
    pub adopted: bool,
    /// Closed without merging: when (`security_release::settle_pr`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub closed_at: Option<String>,
    /// ...and who closed it: a GitHub login, or the name of the person who
    /// closed its run in CoderHelm. None when GitHub does not say.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub closed_by: Option<String>,
    /// A person closed it (false: CoderHelm did, for a reason of its own).
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub closed_by_person: bool,
    /// The approving reviews from people that the base branch's rules
    /// require, read once while it is open ([`approval_ask`]). `None`: not
    /// read yet. When it is above 0 and no person had approved, the pull
    /// request and the finding were told so.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub person_approvals: Option<u32>,
}

/// Marks CoderHelm's one comment on a security fix pull request saying what
/// the repository's rules need from a person.
pub const APPROVAL_ASK_MARKER: &str = "<!-- coderhelm:security-needs-approval -->";

/// What a security fix pull request needs from a person before it can merge,
/// said once on the pull request and once on each of its findings.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ApprovalAsk {
    pub approvals: u32,
    /// The finding's event: "Needs 1 approval from a person (repo rule) on
    /// #12.", the run page's own words for the same wait.
    pub line: String,
    /// The pull request comment, with [`APPROVAL_ASK_MARKER`].
    pub comment: String,
}

/// Whether the branch rules of an open fix pull request are still to be
/// read. A pull request CoderHelm adopted is someone else's: its author's
/// rules are theirs to read.
pub fn approval_unread(pr: &PrRef) -> bool {
    pr.state == "open" && !pr.adopted && pr.person_approvals.is_none()
}

/// The ask for a fix pull request whose base branch's rules require
/// `required` approving reviews (`merge_standing::approvals_required`).
/// CoderHelm opened the pull request and pushed its commits, so its own
/// review never counts toward them: the rules wait on a person. `None` when
/// the rules require no approval, or a person already approved the head.
pub fn approval_ask(
    number: u64,
    base: &str,
    required: u32,
    person_approved: bool,
) -> Option<ApprovalAsk> {
    if required == 0 || person_approved {
        return None;
    }
    let words = crate::merge_standing::approvals_words(required);
    let reviews = if required == 1 {
        "1 approving review".to_string()
    } else {
        format!("{required} approving reviews")
    };
    Some(ApprovalAsk {
        approvals: required,
        line: format!("Needs {words} from a person (repo rule) on #{number}."),
        comment: format!(
            "{APPROVAL_ASK_MARKER}\nNeeds {words} from a person (repo rule). The branch rules on \
             `{base}` require {reviews} before this merges, and CoderHelm opened this pull \
             request, so its own review can't count."
        ),
    })
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(default)]
pub struct AlertRef {
    pub number: u64,
    pub url: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(default)]
pub struct Dismissed {
    pub by: String,
    pub reason: String,
    pub until: Option<String>,
    pub at: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
#[serde(default)]
pub struct Finding {
    pub id: String,
    pub repo: String,
    pub manifest: String,
    pub ecosystem: String,
    pub package: String,
    pub version: String,
    pub fixed_version: Option<String>,
    /// A runtime declared as a line or a floating tag whose newest published
    /// build is past the advisory's last affected build: the build the next
    /// build or redeploy takes (`17.0.21.1`). Its fix needs no change to the
    /// code ("Fixed on next build"); `fixed_version`, when set, is an
    /// optional pin to that build, opened only when a person asks.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_build: Option<String>,
    pub advisory: Advisory,
    pub scope: Scope,
    pub relation: Relation,
    pub path: Vec<String>,
    pub verdict: Verdict,
    pub evidence: Option<Evidence>,
    pub tier: Option<Tier>,
    /// The verdict isn't settled (unknown, or still being checked), so the
    /// tier and the due date leave reachability out and may change once it
    /// settles.
    pub tier_provisional: bool,
    /// Why its fix hasn't started though it is due (a daily limit), in
    /// plain words; None when nothing holds it.
    pub waiting: Option<String>,
    pub due_at: String,
    pub status: Status,
    pub pr: Option<PrRef>,
    pub dependabot_alert: Option<AlertRef>,
    pub dismissed: Option<Dismissed>,
    pub first_seen_at: String,
    pub updated_at: String,
    /// A private report against the repository's own code (a repository
    /// advisory still in triage or draft): never posted to a channel, and
    /// never fixed in a public pull request or issue.
    pub private_report: bool,
    /// The package whose published tarball ships this copy inside it (npm
    /// `inBundle`): no override or range in the repository reaches it, so
    /// its fix waits on a release of that package ([`bundled_wait`]).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bundled_in: Option<String>,
}

/// What CoderHelm keeps about a finding beyond what the API shows.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
#[serde(default)]
pub struct FindingState {
    /// GHSA's severity word, used when there is no CVSS score.
    pub severity: Option<String>,
    /// Vulnerable ranges for this package, as the sources wrote them.
    pub ranges: Vec<String>,
    /// Fixed versions the sources name.
    pub fixed: Vec<String>,
    /// Vulnerable functions the sources name.
    pub symbols: Vec<String>,
    /// Advisory ids that were withdrawn.
    pub withdrawn: Vec<String>,
    /// The fix run working on it.
    pub ticket: Option<String>,
    /// When that run was started for it: a run of the ticket that began
    /// after this is the one it waits on (`security_release::settle_run`).
    pub claimed_at: Option<String>,
    /// What the last triage read (so it isn't read twice).
    pub triaged: Option<String>,
    /// When the last triage ran: verdicts are read again weekly (the code
    /// changes; an unchanged read reuses the verdict at no cost).
    pub triaged_at: Option<String>,
    /// The tier its first card posted at: a later rise to P0 posts again.
    pub carded_tier: Option<Tier>,
    /// Its pull request closed unmerged, or its fix run ended without one:
    /// automatic fixes don't start again until then. A person asking for a
    /// fix never waits on it.
    pub hold_until: Option<String>,
    pub merged_at: Option<String>,
    /// Stages whose card posted (`new`, `half`, `deadline`, ...).
    pub cards: Vec<String>,
    /// When its fix pull request opened (or was adopted).
    pub pr_opened_at: Option<String>,
    /// A person asked for its fix pull request (their email): it starts on
    /// the next tick with room under the day's limits, dry run or not.
    pub requested_by: Option<String>,
    /// How the person asked it to be combined (while it waits).
    pub requested_as: Combine,
    /// Its fix is in a bundle pull request (one per repository, or per
    /// repository and ecosystem): new fixes for the repository join it.
    pub bundled: bool,
    /// Taken out of a bundle because its major version bump failed the
    /// bundle's CI: it gets a pull request of its own.
    pub split: bool,
    /// A fix run left it out: its bump broke the repository's checks and
    /// could not be fixed in the run. Bundles leave it out while it holds
    /// (see `dep_fix::RunDeferral`).
    pub deferred: Option<crate::dep_fix::RunDeferral>,
}

// ── Settings ────────────────────────────────────────────────────────────

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TierMap<T> {
    #[serde(rename = "P0")]
    pub p0: T,
    #[serde(rename = "P1")]
    pub p1: T,
    #[serde(rename = "P2")]
    pub p2: T,
    #[serde(rename = "P3")]
    pub p3: T,
}

impl<T: Copy> TierMap<T> {
    pub fn get(&self, t: Tier) -> T {
        match t {
            Tier::P0 => self.p0,
            Tier::P1 => self.p1,
            Tier::P2 => self.p2,
            Tier::P3 => self.p3,
        }
    }
}

/// Which repositories: every enabled one, or a list.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum Repos {
    #[default]
    All,
    List(Vec<String>),
}

impl Serialize for Repos {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        match self {
            Repos::All => s.serialize_str("all"),
            Repos::List(l) => l.serialize(s),
        }
    }
}

impl<'de> Deserialize<'de> for Repos {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        match Value::deserialize(d)? {
            Value::String(s) if s == "all" => Ok(Repos::All),
            Value::Array(a) => Ok(Repos::List(
                a.into_iter()
                    .filter_map(|v| v.as_str().map(|s| s.trim().to_string()))
                    .filter(|s| !s.is_empty())
                    .collect(),
            )),
            _ => Err(serde::de::Error::custom(
                "repos is \"all\" or a list of owner/name",
            )),
        }
    }
}

impl Repos {
    pub fn includes(&self, repo: &str) -> bool {
        match self {
            Repos::All => true,
            Repos::List(l) => l.iter().any(|r| r.eq_ignore_ascii_case(repo)),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(default)]
pub struct Ignore {
    pub advisory: String,
    pub repo: Option<String>,
    pub reason: String,
    pub until: String,
    pub by: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct SecurityConfig {
    pub enabled: bool,
    pub dry_run: bool,
    pub open_prs: TierMap<Cadence>,
    pub post_alerts: TierMap<bool>,
    pub escalate_half: bool,
    pub due_days: TierMap<u32>,
    pub use_kev_due: bool,
    pub labels: Vec<String>,
    pub severity_labels: bool,
    pub reachability_labels: bool,
    pub ecosystem_labels: bool,
    pub major_bumps: MajorBumps,
    /// How fixes become pull requests. New teams get one per repository;
    /// a policy saved before this choice keeps one per package.
    #[serde(default = "Bundle::saved_before")]
    pub bundle: Bundle,
    pub adopt_bot_prs: bool,
    pub repos: Repos,
    pub ignore: Vec<Ignore>,
    /// Model tokens reachability checks may spend per day (the agent reads
    /// how the code uses a vulnerable package). Past it, the rest wait for
    /// the next day's check.
    pub triage_tokens_per_day: u64,
    /// Fix runs (coding runs that open a pull request) started per day, at
    /// most; the rest wait, the most urgent first. Adopting a bot's pull
    /// request or opening an issue doesn't count.
    pub max_fix_runs_per_day: u32,
    /// Model tokens fix runs may spend per day; past it, no new run starts.
    pub max_fix_tokens_per_day: u64,
    /// Cards posted per day, at most; past it, one digest card says how
    /// many more are waiting.
    pub max_cards_per_day: u32,
    /// The model budget of one dependency fix run, in cents (the coder's
    /// call-site changes; mechanical bumps use no model). Past it the run
    /// ships what is green and defers the rest, resumable.
    #[serde(default = "default_fix_run_budget")]
    pub fix_run_budget_cents: u32,
}

fn default_fix_run_budget() -> u32 {
    crate::dep_fix::DEFAULT_RUN_BUDGET_CENTS
}

/// The most a team may set a dependency fix run's budget to, in cents.
pub const MAX_FIX_RUN_BUDGET_CENTS: u32 = 5_000;

pub const MAX_FIX_RUNS_PER_DAY: u32 = 3;
pub const MAX_FIX_RUNS_LIMIT: u32 = 20;
pub const MAX_FIX_TOKENS_PER_DAY: u64 = 2_000_000;
pub const MAX_FIX_TOKENS_LIMIT: u64 = 50_000_000;
pub const MAX_CARDS_PER_DAY: u32 = 10;
pub const MAX_CARDS_LIMIT: u32 = 100;

/// The default daily limit for reachability checks.
pub const TRIAGE_TOKENS_PER_DAY: u64 = 400_000;
/// The most a team may set it to.
pub const MAX_TRIAGE_TOKENS_PER_DAY: u64 = 5_000_000;

impl Default for SecurityConfig {
    fn default() -> Self {
        // Off until a team turns it on. Turned on, it opens fix pull
        // requests and posts cards per the policy (the recommended choice);
        // a team that wants to look first picks "Preview first".
        SecurityConfig {
            enabled: false,
            dry_run: false,
            open_prs: TierMap {
                p0: Cadence::Now,
                p1: Cadence::Hour,
                p2: Cadence::Daily,
                p3: Cadence::Weekly,
            },
            post_alerts: TierMap {
                p0: true,
                p1: true,
                p2: false,
                p3: false,
            },
            escalate_half: true,
            due_days: TierMap {
                p0: 3,
                p1: 7,
                p2: 30,
                p3: 90,
            },
            use_kev_due: true,
            labels: vec!["security".into(), "dependencies".into()],
            severity_labels: true,
            reachability_labels: true,
            ecosystem_labels: true,
            major_bumps: MajorBumps::FixInPr,
            bundle: Bundle::PerRepo,
            adopt_bot_prs: true,
            repos: Repos::All,
            ignore: vec![],
            triage_tokens_per_day: TRIAGE_TOKENS_PER_DAY,
            max_fix_runs_per_day: MAX_FIX_RUNS_PER_DAY,
            max_fix_tokens_per_day: MAX_FIX_TOKENS_PER_DAY,
            max_cards_per_day: MAX_CARDS_PER_DAY,
            fix_run_budget_cents: crate::dep_fix::DEFAULT_RUN_BUDGET_CENTS,
        }
    }
}

pub const MAX_LABELS: usize = 20;
pub const MAX_LABEL_CHARS: usize = 50;
const MAX_IGNORES: usize = 200;

impl SecurityConfig {
    /// The checks a saved config must pass: due days 1..365, at most 20
    /// labels of 1..50 characters, repositories as owner/name, each ignore
    /// with an advisory, a reason and an end date.
    pub fn validate(&self) -> Result<(), String> {
        for t in Tier::ALL {
            let d = self.due_days.get(t);
            if !(1..=365).contains(&d) {
                return Err(format!("due_days.{} must be 1 to 365", t.as_str()));
            }
        }
        if self.labels.len() > MAX_LABELS {
            return Err(format!("at most {MAX_LABELS} labels"));
        }
        for l in &self.labels {
            let n = l.trim().chars().count();
            if n == 0 || n > MAX_LABEL_CHARS || l.contains(',') || l.chars().any(char::is_control) {
                return Err(format!(
                    "each label is 1 to {MAX_LABEL_CHARS} characters, without commas"
                ));
            }
        }
        if let Repos::List(l) = &self.repos {
            if l.len() > 500 || l.iter().any(|r| !valid_repo(r)) {
                return Err("repos is \"all\" or a list of owner/name".into());
            }
        }
        if self.triage_tokens_per_day > MAX_TRIAGE_TOKENS_PER_DAY {
            return Err(format!(
                "triage_tokens_per_day is 0 to {MAX_TRIAGE_TOKENS_PER_DAY}"
            ));
        }
        if self.max_fix_runs_per_day > MAX_FIX_RUNS_LIMIT {
            return Err(format!("max_fix_runs_per_day is 0 to {MAX_FIX_RUNS_LIMIT}"));
        }
        if self.max_fix_tokens_per_day > MAX_FIX_TOKENS_LIMIT {
            return Err(format!(
                "max_fix_tokens_per_day is 0 to {MAX_FIX_TOKENS_LIMIT}"
            ));
        }
        if self.max_cards_per_day > MAX_CARDS_LIMIT {
            return Err(format!("max_cards_per_day is 0 to {MAX_CARDS_LIMIT}"));
        }
        if self.fix_run_budget_cents > MAX_FIX_RUN_BUDGET_CENTS {
            return Err(format!(
                "fix_run_budget_cents is 0 to {MAX_FIX_RUN_BUDGET_CENTS}"
            ));
        }
        if self.ignore.len() > MAX_IGNORES {
            return Err(format!("at most {MAX_IGNORES} ignores"));
        }
        for i in &self.ignore {
            if i.advisory.trim().is_empty() || i.reason.trim().is_empty() {
                return Err("each ignore needs an advisory and a reason".into());
            }
            if NaiveDate::parse_from_str(i.until.get(..10).unwrap_or(""), "%Y-%m-%d").is_err() {
                return Err("each ignore needs an end date (YYYY-MM-DD)".into());
            }
            if let Some(r) = &i.repo {
                if !valid_repo(r) {
                    return Err("an ignore's repo is owner/name".into());
                }
            }
        }
        Ok(())
    }

    /// Labels trimmed and without duplicates (after [`Self::validate`]).
    pub fn cleaned(mut self) -> Self {
        let mut out: Vec<String> = vec![];
        for l in &self.labels {
            let l = l.trim().to_string();
            if !out.iter().any(|o| o.eq_ignore_ascii_case(&l)) {
                out.push(l);
            }
        }
        self.labels = out;
        for i in &mut self.ignore {
            i.advisory = i.advisory.trim().to_string();
            i.reason = crate::truncate_str(i.reason.trim(), 500).to_string();
        }
        self
    }

    pub fn from_json(s: &str) -> Option<Self> {
        serde_json::from_str(s).ok()
    }

    /// Fix runs and cards happen: on, and not a dry run.
    pub fn acts(&self) -> bool {
        self.enabled && !self.dry_run
    }

    /// The ignore that covers this finding now, if any.
    pub fn ignored(&self, f: &Finding, now: DateTime<Utc>) -> Option<&Ignore> {
        let today = now.date_naive();
        self.ignore.iter().find(|i| {
            let live = NaiveDate::parse_from_str(i.until.get(..10).unwrap_or(""), "%Y-%m-%d")
                .is_ok_and(|d| d >= today);
            let repo = i
                .repo
                .as_deref()
                .is_none_or(|r| r.eq_ignore_ascii_case(&f.repo));
            live && repo
                && f.advisory
                    .ids
                    .iter()
                    .any(|id| id.eq_ignore_ascii_case(i.advisory.trim()))
        })
    }
}

pub fn valid_repo(r: &str) -> bool {
    let Some((o, n)) = r.split_once('/') else {
        return false;
    };
    let ok = |s: &str| {
        !s.is_empty()
            && s.len() <= 100
            && s != "."
            && s != ".."
            && s.chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
    };
    ok(o) && ok(n)
}

// ── Versions ────────────────────────────────────────────────────────────

#[derive(Debug, Clone, PartialEq, Eq)]
enum Tok {
    Num(u64),
    Str(String),
}

fn version_tokens(v: &str) -> Vec<Tok> {
    let v = v.trim();
    let v = v.strip_prefix(['v', 'V']).unwrap_or(v);
    let v = v.split('+').next().unwrap_or("");
    let mut out = vec![];
    let mut cur = String::new();
    let mut num: Option<bool> = None;
    let flush = |cur: &mut String, num: Option<bool>, out: &mut Vec<Tok>| {
        if cur.is_empty() {
            return;
        }
        if num == Some(true) {
            out.push(Tok::Num(cur.parse().unwrap_or(u64::MAX)));
        } else {
            out.push(Tok::Str(cur.to_ascii_lowercase()));
        }
        cur.clear();
    };
    for c in v.chars() {
        if c.is_ascii_digit() {
            if num == Some(false) {
                flush(&mut cur, num, &mut out);
            }
            num = Some(true);
            cur.push(c);
        } else if c.is_ascii_alphabetic() {
            if num == Some(true) {
                flush(&mut cur, num, &mut out);
            }
            num = Some(false);
            cur.push(c);
        } else {
            flush(&mut cur, num, &mut out);
            num = None;
        }
    }
    flush(&mut cur, num, &mut out);
    out
}

/// A word that marks a version as before its release (`1.0.0-rc1 < 1.0.0`).
fn pre_release(s: &str) -> bool {
    matches!(
        s,
        "a" | "alpha"
            | "b"
            | "beta"
            | "c"
            | "rc"
            | "cr"
            | "pre"
            | "preview"
            | "dev"
            | "snapshot"
            | "m"
            | "milestone"
            | "ea"
    )
}

/// Compares two versions of any common scheme (SemVer, PyPI, Maven-like):
/// numbers numerically, a pre-release word below the release it precedes.
pub fn compare_versions(a: &str, b: &str) -> std::cmp::Ordering {
    use std::cmp::Ordering::*;
    let (x, y) = (version_tokens(a), version_tokens(b));
    let n = x.len().max(y.len());
    for i in 0..n {
        match (x.get(i), y.get(i)) {
            (Some(Tok::Num(p)), Some(Tok::Num(q))) if p != q => return p.cmp(q),
            (Some(Tok::Str(p)), Some(Tok::Str(q))) if p != q => {
                let rank = |s: &str| match s {
                    "dev" | "snapshot" => 0,
                    "a" | "alpha" | "ea" => 1,
                    "b" | "beta" => 2,
                    "m" | "milestone" => 3,
                    "c" | "rc" | "cr" | "pre" | "preview" => 4,
                    _ => 5,
                };
                return rank(p).cmp(&rank(q)).then_with(|| p.cmp(q));
            }
            (Some(Tok::Num(_)), Some(Tok::Str(_))) => return Greater,
            (Some(Tok::Str(_)), Some(Tok::Num(_))) => return Less,
            (Some(Tok::Num(p)), None) => {
                return if *p == 0 && x[i..].iter().all(|t| *t == Tok::Num(0)) {
                    Equal
                } else {
                    Greater
                }
            }
            (None, Some(Tok::Num(q))) => {
                return if *q == 0 && y[i..].iter().all(|t| *t == Tok::Num(0)) {
                    Equal
                } else {
                    Less
                }
            }
            (Some(Tok::Str(s)), None) => return if pre_release(s) { Less } else { Greater },
            (None, Some(Tok::Str(s))) => return if pre_release(s) { Greater } else { Less },
            _ => {}
        }
    }
    Equal
}

/// Whether `version` falls in a GitHub advisory range: comma-separated
/// constraints (`>= 1.0.0, < 1.2.3`, `= 2.0`, `<= 0.9`). An empty or
/// unreadable range matches nothing.
pub fn in_range(version: &str, range: &str) -> bool {
    use std::cmp::Ordering::*;
    let mut any = false;
    for part in range.split(',') {
        let p = part.trim();
        if p.is_empty() {
            continue;
        }
        let (op, v) = ["<=", ">=", "==", "!=", "<", ">", "="]
            .iter()
            .find_map(|op| p.strip_prefix(op).map(|v| (*op, v.trim())))
            .unwrap_or(("=", p));
        if v.is_empty() {
            return false;
        }
        let c = compare_versions(version, v);
        let ok = match op {
            "<" => c == Less,
            "<=" => c != Greater,
            ">" => c == Greater,
            ">=" => c != Less,
            "!=" => c != Equal,
            _ => c == Equal,
        };
        if !ok {
            return false;
        }
        any = true;
    }
    any
}

/// The major version (the first number, or the second for 0.x, which
/// SemVer treats as breaking).
fn major_of(v: &str) -> (u64, u64) {
    let nums: Vec<u64> = version_tokens(v)
        .into_iter()
        .filter_map(|t| match t {
            Tok::Num(n) => Some(n),
            Tok::Str(_) => None,
        })
        .collect();
    match nums.as_slice() {
        [0, m, ..] => (0, *m),
        [a, ..] => (*a, 0),
        [] => (0, 0),
    }
}

/// The version line a version belongs to (`4` for 4.5.3, `0.12` for
/// 0.12.1): the copies of a package on different lines are different
/// locations, each fixed on its own line. Empty for an empty version.
pub fn version_line(v: &str) -> String {
    if v.trim().is_empty() {
        return String::new();
    }
    match major_of(v) {
        (0, m) => format!("0.{m}"),
        (a, _) => a.to_string(),
    }
}

/// Two versions on the same line, or one of them unknown.
pub fn same_line(a: &str, b: &str) -> bool {
    a.trim().is_empty() || b.trim().is_empty() || version_line(a) == version_line(b)
}

/// Moving from `a` to `b` crosses a major version.
pub fn is_major_bump(a: &str, b: &str) -> bool {
    !a.is_empty() && !b.is_empty() && major_of(a) != major_of(b)
}

/// The version to move to: the lowest fixed version above the current one
/// for each advisory, and the highest of those, so one bump clears them all.
pub fn pick_fixed(current: &str, fixed_per_advisory: &[Vec<String>]) -> Option<String> {
    let mut best: Option<String> = None;
    for fixed in fixed_per_advisory {
        let lowest = fixed
            .iter()
            .filter(|f| compare_versions(f, current) == std::cmp::Ordering::Greater)
            .min_by(|a, b| compare_versions(a, b))?;
        if best
            .as_deref()
            .is_none_or(|b| compare_versions(lowest, b) == std::cmp::Ordering::Greater)
        {
            best = Some(lowest.clone());
        }
    }
    best
}

// ── Alias clusters ──────────────────────────────────────────────────────

fn norm_id(id: &str) -> String {
    id.trim().to_ascii_uppercase()
}

/// Groups advisory ids that are aliases of each other (union-find over
/// each record's id and aliases; aliases are symmetric and transitive).
/// Each cluster is sorted; clusters come out sorted by their first id.
pub fn clusters(records: &[Vec<String>]) -> Vec<Vec<String>> {
    let mut idx: HashMap<String, usize> = HashMap::new();
    let mut parent: Vec<usize> = vec![];
    let mut names: Vec<String> = vec![];
    fn root(p: &mut [usize], mut i: usize) -> usize {
        while p[i] != i {
            p[i] = p[p[i]];
            i = p[i];
        }
        i
    }
    for rec in records {
        let mut first: Option<usize> = None;
        for id in rec.iter().map(|s| norm_id(s)).filter(|s| !s.is_empty()) {
            let i = *idx.entry(id.clone()).or_insert_with(|| {
                parent.push(parent.len());
                names.push(id.clone());
                parent.len() - 1
            });
            match first {
                None => first = Some(i),
                Some(f) => {
                    let (a, b) = (root(&mut parent, f), root(&mut parent, i));
                    if a != b {
                        parent[b] = a;
                    }
                }
            }
        }
    }
    let mut groups: BTreeMap<usize, BTreeSet<String>> = BTreeMap::new();
    for (i, name) in names.iter().enumerate() {
        let r = root(&mut parent, i);
        groups.entry(r).or_default().insert(name.clone());
    }
    let mut out: Vec<Vec<String>> = groups
        .into_values()
        .map(|s| s.into_iter().collect())
        .collect();
    out.sort();
    out
}

/// The id a cluster is shown and keyed by: its CVE, else its GHSA, else its
/// first id.
pub fn primary_id(ids: &[String]) -> String {
    let ids: Vec<String> = ids.iter().map(|s| norm_id(s)).collect();
    let pick = |p: &str| ids.iter().filter(|i| i.starts_with(p)).min().cloned();
    pick("CVE-")
        .or_else(|| pick("GHSA-"))
        .or_else(|| ids.iter().min().cloned())
        .unwrap_or_default()
}

/// Shown ids keep GitHub's lowercase GHSA body (`GHSA-x4q2-...`).
fn display_id(id: &str) -> String {
    let u = norm_id(id);
    match u.strip_prefix("GHSA-") {
        Some(rest) => format!("GHSA-{}", rest.to_ascii_lowercase()),
        None => u,
    }
}

/// A finding's stable id: from its cluster, repository, manifest and package.
pub fn finding_id(cluster_ids: &[String], repo: &str, manifest: &str, package: &str) -> String {
    let key = primary_id(cluster_ids);
    crate::sha256_hex(&[
        &key,
        &repo.to_ascii_lowercase(),
        manifest,
        &package.to_ascii_lowercase(),
    ])[..24]
        .to_string()
}

/// The id of a finding first seen from now on: [`finding_id`] with the
/// version line, so two lines of one package in one manifest (5.2.5 at the
/// top, 4.5.3 under another package) are two findings. Findings made before
/// keep their id (lookups go by [`merges_into_at`], never by id).
pub fn finding_id_at(
    cluster_ids: &[String],
    repo: &str,
    manifest: &str,
    package: &str,
    version: &str,
) -> String {
    let line = version_line(version);
    if line.is_empty() {
        return finding_id(cluster_ids, repo, manifest, package);
    }
    crate::sha256_hex(&[
        &primary_id(cluster_ids),
        &repo.to_ascii_lowercase(),
        manifest,
        &package.to_ascii_lowercase(),
        &line,
    ])[..24]
        .to_string()
}

/// A manifest of "sbom" (the dependency graph, which doesn't say which
/// lockfile) matches any manifest of the same repository.
fn same_manifest(a: &str, b: &str) -> bool {
    a == b || a == SBOM_MANIFEST || b == SBOM_MANIFEST
}

/// The existing finding a new observation belongs to: same repository,
/// package and manifest, and an advisory id in common.
pub fn merge_target<'a>(
    existing: &'a [Finding],
    ids: &[String],
    repo: &str,
    manifest: &str,
    package: &str,
) -> Option<&'a Finding> {
    existing
        .iter()
        .find(|f| merges_into(f, ids, repo, manifest, package))
}

/// Whether an observation of `ids` for this repository, manifest and
/// package belongs to finding `f` (see [`merge_target`]).
pub fn merges_into(f: &Finding, ids: &[String], repo: &str, manifest: &str, package: &str) -> bool {
    f.repo.eq_ignore_ascii_case(repo)
        && f.package.eq_ignore_ascii_case(package)
        && same_manifest(&f.manifest, manifest)
        && f.advisory
            .ids
            .iter()
            .any(|i| ids.iter().any(|o| o.trim().eq_ignore_ascii_case(i.trim())))
}

/// [`merges_into`] for one installed `version`: a copy on another version
/// line is its own finding (base images, whose tags aren't version lines,
/// merge as before).
pub fn merges_into_at(
    f: &Finding,
    ids: &[String],
    repo: &str,
    manifest: &str,
    package: &str,
    version: &str,
) -> bool {
    merges_into(f, ids, repo, manifest, package)
        && (f.ecosystem == "docker" || same_line(&f.version, version))
}

// ── What a source saw ──────────────────────────────────────────────────

/// One advisory as a source describes it, for one package.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct AdvisoryRecord {
    /// Its id and every alias.
    pub ids: Vec<String>,
    pub title: String,
    pub summary: String,
    pub cvss: Option<f64>,
    pub cvss_vector: Option<String>,
    /// GHSA's word: critical, high, moderate/medium, low.
    pub severity: Option<String>,
    pub epss: Option<f64>,
    pub epss_percentile: Option<f64>,
    pub malware: bool,
    pub cwe: Vec<String>,
    pub published_at: Option<String>,
    pub urls: Vec<String>,
    pub source: String,
    pub withdrawn: bool,
    /// Vulnerable ranges for the package (GHSA form).
    pub ranges: Vec<String>,
    pub fixed: Vec<String>,
    pub symbols: Vec<String>,
}

/// One package in one repository, matched to one advisory.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Observation {
    pub repo: String,
    pub manifest: String,
    pub ecosystem: String,
    pub package: String,
    pub version: String,
    pub advisory: AdvisoryRecord,
    pub scope: Scope,
    pub relation: Relation,
    pub path: Vec<String>,
    pub alert: Option<AlertRef>,
    /// The Dependabot alert's own state (`open`, `fixed`, `dismissed`, ...).
    pub alert_state: Option<String>,
    pub alert_dismissed: Option<Dismissed>,
    /// A repository advisory not yet published (see `Finding::private_report`).
    pub private_report: bool,
    /// A runtime line's next build takes the fix (see `Finding::next_build`).
    pub next_build: Option<String>,
    /// The package that ships this copy inside its own tarball (see
    /// `Finding::bundled_in`).
    pub bundled_in: Option<String>,
}

/// Applies an observation: a new finding, or the existing one updated with
/// the union of what the sources say. Status moves only for what the source
/// itself decided (a fixed or dismissed Dependabot alert).
pub fn apply(
    existing: Option<(Finding, FindingState)>,
    o: &Observation,
    now: DateTime<Utc>,
) -> (Finding, FindingState, bool) {
    let now_s = now.to_rfc3339();
    let created = existing.is_none();
    let (mut f, mut st) = existing.unwrap_or_else(|| {
        let ids = &o.advisory.ids;
        (
            Finding {
                id: finding_id_at(ids, &o.repo, &o.manifest, &o.package, &o.version),
                repo: o.repo.clone(),
                manifest: o.manifest.clone(),
                ecosystem: o.ecosystem.clone(),
                package: o.package.clone(),
                version: o.version.clone(),
                first_seen_at: now_s.clone(),
                ..Default::default()
            },
            FindingState::default(),
        )
    });
    // A real manifest replaces the dependency graph's placeholder.
    if f.manifest == SBOM_MANIFEST && o.manifest != SBOM_MANIFEST {
        f.manifest = o.manifest.clone();
    }
    if !o.version.is_empty() {
        f.version = o.version.clone();
    }
    if f.ecosystem.is_empty() {
        f.ecosystem = o.ecosystem.clone();
    }
    let a = &o.advisory;
    let mut ids: BTreeSet<String> = f.advisory.ids.iter().map(|s| display_id(s)).collect();
    ids.extend(a.ids.iter().map(|s| display_id(s)));
    f.advisory.ids = ids.into_iter().collect();
    f.advisory.primary = display_id(&primary_id(&f.advisory.ids));
    // Reviewed GitHub data first for the words; the higher score wins.
    let prefer = f.advisory.title.is_empty() || a.source != "osv";
    if prefer && !a.title.is_empty() {
        f.advisory.title = crate::truncate_str(&a.title, 300).to_string();
    }
    if prefer && !a.summary.is_empty() {
        f.advisory.summary = crate::truncate_str(&a.summary, 2000).to_string();
    }
    if f.advisory.source.is_empty() || (a.source == "dependabot") {
        f.advisory.source = a.source.clone();
    }
    if let Some(c) = a.cvss {
        if f.advisory.cvss.is_none_or(|old| c > old) {
            f.advisory.cvss = Some(c);
            f.advisory.cvss_vector = a.cvss_vector.clone().or(f.advisory.cvss_vector.take());
        }
    } else if f.advisory.cvss_vector.is_none() {
        // OSV gives the vector without a score: keep it.
        f.advisory.cvss_vector = a.cvss_vector.clone();
    }
    // A raised severity (an advisory update) wins, as the higher score does.
    if let Some(new) = &a.severity {
        if st
            .severity
            .as_deref()
            .is_none_or(|old| severity_rank(new) > severity_rank(old))
        {
            st.severity = Some(new.clone());
        }
    }
    if a.epss.is_some() {
        f.advisory.epss = a.epss;
        f.advisory.epss_percentile = a.epss_percentile;
    }
    f.advisory.malware |= a.malware;
    union(&mut f.advisory.cwe, &a.cwe);
    union(&mut f.advisory.urls, &a.urls);
    f.advisory.urls.truncate(20);
    if f.advisory.published_at.is_none() {
        f.advisory.published_at = a.published_at.clone();
    }
    union(&mut st.ranges, &a.ranges);
    union(&mut st.fixed, &a.fixed);
    union(&mut st.symbols, &a.symbols);
    st.symbols.truncate(30);
    if a.withdrawn {
        union(
            &mut st.withdrawn,
            &a.ids.iter().map(|s| display_id(s)).collect::<Vec<_>>(),
        );
    }
    if o.scope != Scope::Unknown {
        f.scope = o.scope;
    }
    if o.relation != Relation::Unknown {
        f.relation = o.relation;
    }
    if !o.path.is_empty() {
        f.path = o.path.clone();
        // Read with the path: a parent that stops bundling it frees it.
        f.bundled_in = o.bundled_in.clone();
    }
    if o.alert.is_some() {
        f.dependabot_alert = o.alert.clone();
    }
    if a.source == REPOSITORY_ADVISORY {
        f.private_report = o.private_report;
    }
    f.fixed_version = pick_fixed(&f.version, &[st.fixed.clone()]).or(f.fixed_version.take());
    // A runtime line stands where its newest build does on every read: the
    // pin (if any) is the newest fixed build, never an older one kept.
    if o.ecosystem == crate::runtime_vuln::ECOSYSTEM {
        f.next_build = o.next_build.clone();
        if f.next_build.is_some() {
            f.fixed_version = a.fixed.first().cloned();
        }
    }
    match o.alert_state.as_deref() {
        Some("fixed") if f.status != Status::Dismissed => f.status = Status::Fixed,
        Some("dismissed" | "auto_dismissed") if !f.status.is_handled() => {
            f.status = Status::Dismissed;
            f.dismissed = o.alert_dismissed.clone().or(Some(Dismissed {
                by: "GitHub".into(),
                reason: "Dismissed on GitHub".into(),
                until: None,
                at: now_s.clone(),
            }));
        }
        Some("open" | "reintroduced" | "auto_reopened" | "reopened")
            if matches!(f.status, Status::Fixed | Status::Dismissed) =>
        {
            f.status = Status::Open;
            f.dismissed = None;
        }
        _ => {}
    }
    // Every id withdrawn: the finding is withdrawn.
    if !f.advisory.ids.is_empty()
        && f.advisory
            .ids
            .iter()
            .all(|i| st.withdrawn.iter().any(|w| w.eq_ignore_ascii_case(i)))
        && !matches!(f.status, Status::Fixed)
    {
        f.status = Status::Withdrawn;
    }
    f.updated_at = now_s;
    (f, st, created)
}

fn union(into: &mut Vec<String>, more: &[String]) {
    for m in more {
        let m = m.trim();
        if !m.is_empty() && !into.iter().any(|x| x.eq_ignore_ascii_case(m)) {
            into.push(m.to_string());
        }
    }
}

// ── Policy ──────────────────────────────────────────────────────────────

/// GHSA's severity words, lowest first.
fn severity_rank(word: &str) -> u8 {
    match word.to_ascii_lowercase().as_str() {
        "critical" => 4,
        "high" => 3,
        "moderate" | "medium" => 2,
        "low" => 1,
        _ => 0,
    }
}

/// The CVSS score a finding is judged by: its own, else its severity word.
pub fn score(f: &Finding, st: &FindingState) -> f64 {
    if let Some(c) = f.advisory.cvss {
        return c;
    }
    match st
        .severity
        .as_deref()
        .map(str::to_ascii_lowercase)
        .as_deref()
    {
        Some("critical") => 9.0,
        Some("high") => 7.0,
        Some("moderate" | "medium") => 5.0,
        Some("low") => 2.0,
        _ => 0.0,
    }
}

/// `critical`, `high`, `medium` or `low`.
pub fn severity_word(score: f64) -> &'static str {
    if score >= 9.0 {
        "critical"
    } else if score >= 7.0 {
        "high"
    } else if score >= 4.0 {
        "medium"
    } else {
        "low"
    }
}

/// The tier, from the verdict, scope, score, the exploited list and EPSS.
/// P0 needs evidence: malware; on CISA's exploited list and loaded at
/// runtime (reachable, or a runtime dependency not yet settled); or CVSS 9+
/// and reachable.
///
/// A verdict not settled ("unknown", or "pending" while it is checked) is
/// not tiered as if reachable: the score alone puts it one tier below the
/// reachable tier (CVSS 7+ is P2, under that P3), and only evidence that
/// doesn't depend on reachability raises it: on the exploited list (P1, or
/// P0 for a runtime dependency) or EPSS 0.1+ (P1). Its tier, and the due
/// date that follows from it, is provisional ([`Finding::tier_provisional`])
/// until the verdict settles.
pub fn tier_of(f: &Finding, st: &FindingState) -> Tier {
    let a = &f.advisory;
    if a.malware {
        return Tier::P0;
    }
    if f.verdict == Verdict::NotLoaded || f.scope == Scope::Dev {
        return Tier::P3;
    }
    let s = score(f, st);
    let runtime = f.scope == Scope::Runtime;
    // Fixed on next build: a rebuild or redeploy takes the fix without a
    // change to the code, so nothing is overdue on the code's side; only
    // the exploited list keeps it above the lowest tier.
    if f.next_build.is_some() {
        return if a.kev && runtime { Tier::P2 } else { Tier::P3 };
    }
    let likely = a.epss.is_some_and(|e| e >= 0.1);
    match f.verdict {
        Verdict::Reachable => {
            if a.kev || s >= 9.0 {
                Tier::P0
            } else if s >= 7.0 || likely {
                Tier::P1
            } else if s >= 4.0 {
                Tier::P2
            } else {
                Tier::P3
            }
        }
        Verdict::NotReachable => {
            if a.kev || likely || s >= 9.0 {
                Tier::P2
            } else {
                Tier::P3
            }
        }
        // Unknown or still being checked: no evidence of reachability
        // either way, so only what doesn't depend on it ranks it high.
        _ => {
            if a.kev && runtime {
                Tier::P0
            } else if a.kev || likely {
                Tier::P1
            } else if s >= 7.0 {
                Tier::P2
            } else {
                Tier::P3
            }
        }
    }
}

/// When a finding is due: its first sighting plus the tier's days, or the
/// exploited list's date when that is sooner (and the team uses it).
pub fn due_at(f: &Finding, tier: Tier, cfg: &SecurityConfig) -> DateTime<Utc> {
    let seen = parse_time(&f.first_seen_at).unwrap_or_else(Utc::now);
    let mut due = seen + Duration::days(cfg.due_days.get(tier) as i64);
    if cfg.use_kev_due {
        if let Some(kev) = f
            .advisory
            .kev_due
            .as_deref()
            .and_then(|d| NaiveDate::parse_from_str(d.get(..10)?, "%Y-%m-%d").ok())
            .and_then(|d| d.and_hms_opt(23, 59, 59))
        {
            let kev = kev.and_utc();
            if kev < due {
                due = kev;
            }
        }
    }
    due
}

/// Applies the policy to a finding: its tier and due date. Returns whether
/// the tier rose.
pub fn retier(f: &mut Finding, st: &FindingState, cfg: &SecurityConfig) -> bool {
    let t = tier_of(f, st);
    f.tier_provisional = !f.verdict.settled();
    let rose = f.tier.is_some_and(|old| t < old);
    f.tier = Some(t);
    f.due_at = due_at(f, t, cfg).to_rfc3339();
    rose
}

pub fn parse_time(s: &str) -> Option<DateTime<Utc>> {
    DateTime::parse_from_rfc3339(s)
        .ok()
        .map(|t| t.with_timezone(&Utc))
}

// ── Cards ───────────────────────────────────────────────────────────────

/// What a card says.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Stage {
    New,
    PrOpen,
    CiPassing,
    Merged,
    Half,
    Deadline,
    Withdrawn,
    /// Its tier rose to P0 after its first card posted at a lower one.
    RaisedP0,
}

impl Stage {
    pub fn key(self) -> &'static str {
        match self {
            Stage::New => "new",
            Stage::PrOpen => "pr_open",
            Stage::CiPassing => "ci_passing",
            Stage::Merged => "merged",
            Stage::Half => "half",
            Stage::Deadline => "deadline",
            Stage::Withdrawn => "withdrawn",
            Stage::RaisedP0 => "p0",
        }
    }
}

/// Pure: what a card is, for where it may go. A critical (P0) finding's
/// new card, its rise to P0 and its deadlines are alerts: something is wrong
/// now. Every other card (a lower tier, a pull request opened, CI passing,
/// merged, withdrawn) is an update, and never reaches an alert channel that
/// takes alerts only.
pub fn card_kind(f: &Finding, stage: Stage) -> crate::notify::route::Kind {
    use crate::notify::route::Kind;
    let urgent = matches!(
        stage,
        Stage::New | Stage::RaisedP0 | Stage::Half | Stage::Deadline
    );
    if urgent && f.tier == Some(Tier::P0) {
        Kind::Alert
    } else {
        Kind::Update
    }
}

/// Whether a finding's tier posts cards at all.
pub fn posts(f: &Finding, cfg: &SecurityConfig) -> bool {
    !f.private_report && f.tier.is_some_and(|t| cfg.post_alerts.get(t))
}

/// The escalation a finding is due now, if any: its tier rose to P0 after
/// its first card posted lower, at the deadline, or at half of it (when the
/// team asked for that). Only for an open finding whose new card posted,
/// and never one already posted.
pub fn escalation(
    f: &Finding,
    st: &FindingState,
    cfg: &SecurityConfig,
    now: DateTime<Utc>,
) -> Option<Stage> {
    if !f.status.is_open() || !posts(f, cfg) || !st.cards.iter().any(|c| c == "new") {
        return None;
    }
    if f.tier == Some(Tier::P0)
        && st.carded_tier.is_some_and(|t| t != Tier::P0)
        && !st.cards.iter().any(|c| c == "p0")
    {
        return Some(Stage::RaisedP0);
    }
    let (seen, due) = (parse_time(&f.first_seen_at)?, parse_time(&f.due_at)?);
    if now >= due && !st.cards.iter().any(|c| c == "deadline") {
        return Some(Stage::Deadline);
    }
    let half = seen + (due - seen) / 2;
    if cfg.escalate_half && now >= half && now < due && !st.cards.iter().any(|c| c == "half") {
        return Some(Stage::Half);
    }
    None
}

fn hours_left(due: &str, now: DateTime<Utc>) -> String {
    match parse_time(due) {
        Some(d) if d > now => {
            let h = (d - now).num_hours();
            if h >= 48 {
                format!("in {} days", h / 24)
            } else {
                format!("in {h} h")
            }
        }
        Some(_) => "overdue".to_string(),
        None => "unknown".to_string(),
    }
}

/// The card for one finding at one stage.
pub fn card(f: &Finding, stage: Stage, finding_url: &str, now: DateTime<Utc>) -> Message {
    let tier = f.tier.map(Tier::as_str).unwrap_or("P3");
    let repo_name = f.repo.split('/').nth(1).unwrap_or(&f.repo);
    let id = &f.advisory.primary;
    let (tone, head) = match stage {
        Stage::New => (
            Tone::Attention,
            format!("🔴 {tier} security · {repo_name} is affected by {id}"),
        ),
        Stage::PrOpen => (
            Tone::Accent,
            format!("🛠️ {tier} security · fix opened for {id}"),
        ),
        Stage::CiPassing => (
            Tone::Accent,
            format!("🛠️ {tier} security · fix for {id} passes CI"),
        ),
        Stage::Merged => (
            Tone::Good,
            format!("✅ {tier} security · fix for {id} merged"),
        ),
        Stage::Half => (
            Tone::Warning,
            format!("🟠 {tier} security · half the deadline gone for {id}"),
        ),
        Stage::Deadline => (
            Tone::Attention,
            format!("🔴 {tier} security · {id} is past its deadline"),
        ),
        Stage::Withdrawn => (Tone::Good, format!("✅ {id} was withdrawn")),
        Stage::RaisedP0 => (
            Tone::Attention,
            format!("🔴 P0 security · {repo_name} {id} is now P0"),
        ),
    };
    let mut line = if f.advisory.title.is_empty() {
        format!("{} in {}.", id, f.package)
    } else {
        format!(
            "{} in {}.",
            f.advisory.title.trim_end_matches('.'),
            f.package
        )
    };
    match f.verdict {
        Verdict::Reachable => line.push_str(&format!(" {repo_name} calls the vulnerable code.")),
        Verdict::Unknown | Verdict::Pending => line.push_str(" Reachability not settled yet."),
        Verdict::NotReachable => line.push_str(" Present, but nothing calls the vulnerable code."),
        Verdict::NotLoaded => line.push_str(" Not loaded at runtime."),
    }
    if f.advisory.kev {
        line.push_str(" It is on CISA's list of exploited vulnerabilities.");
    }
    let fix = match (&f.pr, f.status) {
        (Some(p), _) if p.state == "merged" => format!("PR #{} merged", p.number),
        (Some(p), _) => {
            let ci = match p.ci.as_deref() {
                Some("passing") => ", CI passing",
                Some("failing") => ", CI failing (CoderHelm is fixing it)",
                _ => "",
            };
            format!("PR #{}{ci}", p.number)
        }
        (None, _) if f.next_build.is_some() => format!(
            "Fixed on next build: a rebuild and redeploy takes {}",
            f.next_build.as_deref().unwrap_or_default()
        ),
        (None, _) if f.bundled_in.is_some() => bundled_wait(f).unwrap_or_default(),
        (None, Status::NoFix) => "No fixed version yet".to_string(),
        (None, Status::Fixing) => "A fix is being prepared".to_string(),
        _ => "Not opened yet".to_string(),
    };
    let pkg = match &f.fixed_version {
        Some(to) => format!("{} {} to {to}", f.package, f.version),
        None => format!("{} {}", f.package, f.version),
    };
    let due = match parse_time(&f.due_at) {
        Some(d) => format!(
            "{} ({})",
            d.format("%b %-d, %H:%M UTC"),
            hours_left(&f.due_at, now)
        ),
        None => "unknown".to_string(),
    };
    let mut buttons = vec![];
    if let Some(p) = &f.pr {
        if p.url.starts_with("https://") {
            buttons.push(Button::new("Open the PR", &p.url));
        }
    }
    buttons.push(Button::new("See why", finding_url));
    Message {
        summary: head.clone(),
        blocks: vec![
            Block::Banner {
                text: head,
                tone,
                size: Size::Medium,
            },
            Block::Text(Text::new(line).spacing(Spacing::Small)),
            Block::Facts {
                facts: vec![
                    ("Repository".into(), f.repo.clone()),
                    ("Fix".into(), fix),
                    ("Due".into(), due),
                    ("Package".into(), pkg),
                ],
                spacing: Spacing::Small,
            },
        ],
        buttons,
        full_width: true,
    }
}

/// The one card that stands for the cards past the day's limit.
pub fn digest_card(waiting: &[&Finding], security_url: &str, limit: u32) -> Message {
    let mut tiers: BTreeMap<Tier, usize> = BTreeMap::new();
    for f in waiting {
        *tiers.entry(f.tier.unwrap_or(Tier::P3)).or_default() += 1;
    }
    let by = tiers
        .iter()
        .map(|(t, n)| format!("{n} {}", t.as_str()))
        .collect::<Vec<_>>()
        .join(", ");
    let head = format!(
        "🟠 Security · {} more finding{} today",
        waiting.len(),
        if waiting.len() == 1 { "" } else { "s" }
    );
    let mut lines: Vec<String> = waiting
        .iter()
        .take(5)
        .map(|f| {
            format!(
                "{} {} {} in {} ({})",
                f.tier.map(Tier::as_str).unwrap_or("P3"),
                f.package,
                f.version,
                f.repo.split('/').nth(1).unwrap_or(&f.repo),
                f.advisory.primary
            )
        })
        .collect();
    if waiting.len() > 5 {
        lines.push(format!("and {} more", waiting.len() - 5));
    }
    Message {
        summary: head.clone(),
        blocks: vec![
            Block::Banner {
                text: head,
                tone: Tone::Warning,
                size: Size::Medium,
            },
            Block::Text(
                Text::new(format!(
                    "Today's {limit} cards are posted, so these are in one card: {by}.\n{}",
                    lines.join("\n")
                ))
                .spacing(Spacing::Small),
            ),
        ],
        buttons: vec![Button::new("See them all", security_url)],
        full_width: true,
    }
}

/// The note a finding carries while a daily fix limit holds it.
pub fn waiting_runs(limit: u32) -> String {
    format!(
        "Waiting: today's {limit} fix run{} {} used. Next starts tomorrow.",
        if limit == 1 { "" } else { "s" },
        if limit == 1 { "is" } else { "are" }
    )
}

pub fn waiting_tokens(limit: u64) -> String {
    format!(
        "Waiting: today's fix runs used their {} tokens. Next starts tomorrow.",
        fmt_tokens(limit)
    )
}

pub const WAITING_REPO: &str =
    "Waiting: a fix run for this repo is in progress. Next starts when it ends.";
pub const WAITING_TRIAGE: &str =
    "Waiting for tomorrow's check: today's reachability limit is used.";

/// `400k`, `2M`.
pub fn fmt_tokens(n: u64) -> String {
    if n >= 1_000_000 && n.is_multiple_of(1_000_000) {
        format!("{}M", n / 1_000_000)
    } else if n >= 1_000_000 {
        format!("{:.1}M", n as f64 / 1_000_000.0)
    } else if n >= 1000 {
        format!("{}k", n / 1000)
    } else {
        n.to_string()
    }
}

/// Fix units in the order they start: tier, then due date. P0 always first.
pub fn order_units(units: &mut [FixUnit], findings: &[(Finding, FindingState)]) {
    let key = |u: &FixUnit| {
        let members: Vec<&Finding> = u
            .finding_ids
            .iter()
            .filter_map(|id| findings.iter().find(|(f, _)| &f.id == id).map(|(f, _)| f))
            .collect();
        let tier = members
            .iter()
            .filter_map(|f| f.tier)
            .min()
            .unwrap_or(Tier::P3);
        let due = members
            .iter()
            .filter_map(|f| parse_time(&f.due_at))
            .min()
            .unwrap_or_else(|| Utc::now() + Duration::days(3650));
        (tier, due)
    };
    units.sort_by_cached_key(|u| key(u));
}

// ── Daily limits ────────────────────────────────────────────────────────

/// How a due fix unit is handled: a full coding run, or work that costs no
/// run (adopting a bot's pull request, opening an issue).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RunKind {
    Run,
    Adopt,
    IssueOnly,
}

impl RunKind {
    /// Only a coding run counts against the day's limits.
    pub fn counts(self) -> bool {
        self == RunKind::Run
    }
}

/// Whether a run may start now, or why it waits.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Admit {
    Start,
    Wait(String),
}

/// The day's counters, shared by every tick: taking a run slot is atomic
/// (DynamoDB's conditional ADD on `SECRUNS#<yyyymmdd>`), so ticks running
/// at once never start more than the limit.
pub trait DailySlots {
    /// Takes one of today's `limit` run slots; false when none is left.
    fn take_run(&self, day: &str, limit: u32) -> impl std::future::Future<Output = bool> + Send;
    /// Gives a slot back (the run could not be queued).
    fn give_back(&self, day: &str) -> impl std::future::Future<Output = ()> + Send;
    /// Tokens fix runs spent today.
    fn fix_tokens(&self, day: &str) -> impl std::future::Future<Output = u64> + Send;
    /// Takes a slot past the limit: an admin raised today's limit for one
    /// request (the caller records it in the audit log).
    fn take_run_over_limit(&self, day: &str) -> impl std::future::Future<Output = bool> + Send;
}

/// The day key of the limits (UTC).
pub fn limit_day(now: DateTime<Utc>) -> String {
    now.format("%Y%m%d").to_string()
}

/// Decides one coding run against the day's limits: one run in progress per
/// repository, the token limit, then a run slot.
pub async fn admit_run<S: DailySlots>(
    slots: &S,
    cfg: &SecurityConfig,
    day: &str,
    repo_busy: bool,
) -> Admit {
    if repo_busy {
        return Admit::Wait(WAITING_REPO.into());
    }
    if cfg.max_fix_runs_per_day == 0 {
        return Admit::Wait("Waiting: fix runs are set to 0 a day in the policy.".into());
    }
    if slots.fix_tokens(day).await >= cfg.max_fix_tokens_per_day {
        return Admit::Wait(waiting_tokens(cfg.max_fix_tokens_per_day));
    }
    if !slots.take_run(day, cfg.max_fix_runs_per_day).await {
        return Admit::Wait(waiting_runs(cfg.max_fix_runs_per_day));
    }
    Admit::Start
}

/// In-memory [`DailySlots`] with the same conditional semantics, for tests
/// and previews.
#[derive(Default)]
pub struct MemorySlots {
    pub runs: std::sync::Mutex<HashMap<String, u32>>,
    pub tokens: std::sync::Mutex<HashMap<String, u64>>,
}

impl DailySlots for MemorySlots {
    async fn take_run(&self, day: &str, limit: u32) -> bool {
        // Yield first, so tasks running at once interleave here.
        tokio::task::yield_now().await;
        let mut g = self.runs.lock().unwrap();
        let n = g.entry(day.to_string()).or_insert(0);
        if *n < limit {
            *n += 1;
            true
        } else {
            false
        }
    }
    async fn give_back(&self, day: &str) {
        let mut g = self.runs.lock().unwrap();
        if let Some(n) = g.get_mut(day) {
            *n = n.saturating_sub(1);
        }
    }
    async fn fix_tokens(&self, day: &str) -> u64 {
        *self.tokens.lock().unwrap().get(day).unwrap_or(&0)
    }
    async fn take_run_over_limit(&self, day: &str) -> bool {
        *self
            .runs
            .lock()
            .unwrap()
            .entry(day.to_string())
            .or_insert(0) += 1;
        true
    }
}

/// Which findings' cards post today and which go into the digest, given
/// how many posted already: the most urgent first.
pub fn card_budget(
    due: Vec<&Finding>,
    posted_today: u32,
    limit: u32,
) -> (Vec<&Finding>, Vec<&Finding>) {
    let mut due = due;
    due.sort_by(|a, b| {
        (a.tier.unwrap_or(Tier::P3), &a.due_at).cmp(&(b.tier.unwrap_or(Tier::P3), &b.due_at))
    });
    let room = limit.saturating_sub(posted_today) as usize;
    let rest = due.split_off(room.min(due.len()));
    (due, rest)
}

/// [`DailySlots`] on DynamoDB: `SECRUNS#<yyyymmdd>` in the settings table
/// (a conditional ADD, so ticks and requests at once never pass the limit)
/// and the analytics day item for the tokens fix runs spent.
pub struct DynamoSlots<'a> {
    pub dynamo: &'a aws_sdk_dynamodb::Client,
    pub settings_table: &'a str,
    pub analytics_table: &'a str,
    pub team_id: &'a str,
}

fn n_attr(n: i64) -> aws_sdk_dynamodb::types::AttributeValue {
    aws_sdk_dynamodb::types::AttributeValue::N(n.to_string())
}

fn s_attr(s: &str) -> aws_sdk_dynamodb::types::AttributeValue {
    aws_sdk_dynamodb::types::AttributeValue::S(s.to_string())
}

impl DynamoSlots<'_> {
    async fn take_over(&self, day: &str) -> bool {
        self.dynamo
            .update_item()
            .table_name(self.settings_table)
            .key("pk", s_attr(self.team_id))
            .key("sk", s_attr(&format!("SECRUNS#{day}")))
            .update_expression("SET #ttl = if_not_exists(#ttl, :ttl) ADD runs :one, raised :one")
            .expression_attribute_names("#ttl", "ttl")
            .expression_attribute_values(":one", n_attr(1))
            .expression_attribute_values(":ttl", n_attr(Utc::now().timestamp() + 400 * 86_400))
            .send()
            .await
            .is_ok()
    }
}

impl DailySlots for DynamoSlots<'_> {
    async fn take_run(&self, day: &str, limit: u32) -> bool {
        // Fails closed: a failed write is no slot.
        self.dynamo
            .update_item()
            .table_name(self.settings_table)
            .key("pk", s_attr(self.team_id))
            .key("sk", s_attr(&format!("SECRUNS#{day}")))
            .update_expression("SET #ttl = if_not_exists(#ttl, :ttl) ADD runs :one")
            .condition_expression("attribute_not_exists(runs) OR runs < :cap")
            .expression_attribute_names("#ttl", "ttl")
            .expression_attribute_values(":one", n_attr(1))
            .expression_attribute_values(":cap", n_attr(limit as i64))
            .expression_attribute_values(":ttl", n_attr(Utc::now().timestamp() + 400 * 86_400))
            .send()
            .await
            .is_ok()
    }
    async fn give_back(&self, day: &str) {
        let _ = self
            .dynamo
            .update_item()
            .table_name(self.settings_table)
            .key("pk", s_attr(self.team_id))
            .key("sk", s_attr(&format!("SECRUNS#{day}")))
            .update_expression("ADD runs :minus")
            .condition_expression("runs > :zero")
            .expression_attribute_values(":minus", n_attr(-1))
            .expression_attribute_values(":zero", n_attr(0))
            .send()
            .await;
    }
    async fn fix_tokens(&self, day: &str) -> u64 {
        if day.len() != 8 {
            return u64::MAX;
        }
        let date = format!("{}-{}-{}", &day[..4], &day[4..6], &day[6..8]);
        match self
            .dynamo
            .get_item()
            .table_name(self.analytics_table)
            .key("team_id", s_attr(self.team_id))
            .key("period", s_attr(&format!("DAY#{date}")))
            .send()
            .await
        {
            Ok(o) => crate::usage::feature_totals(o.item())
                .into_iter()
                .find(|(f, _)| f == crate::usage::feature::SECURITY_FIX)
                .map(|(_, u)| u.total())
                .unwrap_or(0),
            // Can't be read: count it as used up.
            Err(_) => u64::MAX,
        }
    }
    async fn take_run_over_limit(&self, day: &str) -> bool {
        self.take_over(day).await
    }
}

/// What a person's request for fix pull requests did: the units that start
/// now and those that wait for a daily limit, with the reason.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Requested {
    pub unit: String,
    pub ticket: String,
    pub repo: String,
    pub package: String,
    pub finding_ids: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

/// Decides which units of a person's request start now: the most urgent
/// first, within the day's run and token limits and one run per repository
/// at a time, unless an admin raised today's limit for this request (then
/// only the repository rule holds). Dry run never holds them: the person asked.
pub async fn admit_request<S: DailySlots>(
    slots: &S,
    cfg: &SecurityConfig,
    day: &str,
    units: &mut [FixUnit],
    findings: &[(Finding, FindingState)],
    raise: bool,
) -> (Vec<Requested>, Vec<Requested>) {
    order_units(units, findings);
    let mut busy: HashSet<String> = findings
        .iter()
        .filter(|(f, _)| f.status == Status::Fixing)
        .map(|(f, _)| f.repo.to_ascii_lowercase())
        .collect();
    let (mut started, mut queued) = (vec![], vec![]);
    for u in units.iter() {
        let r = |reason: Option<String>| Requested {
            unit: u.key.clone(),
            ticket: u.ticket.clone(),
            repo: u.repo.clone(),
            package: unit_packages(u),
            finding_ids: u.finding_ids.clone(),
            reason,
        };
        let repo_busy = busy.contains(&u.repo.to_ascii_lowercase());
        let admit = if raise && !repo_busy {
            if slots.take_run_over_limit(day).await {
                Admit::Start
            } else {
                Admit::Wait(
                    "Waiting: the day's counter couldn't be written; it starts on the next check."
                        .into(),
                )
            }
        } else {
            admit_run(slots, cfg, day, repo_busy).await
        };
        match admit {
            Admit::Start => {
                busy.insert(u.repo.to_ascii_lowercase());
                started.push(r(None));
            }
            Admit::Wait(why) => queued.push(r(Some(why))),
        }
    }
    (started, queued)
}

// ── Fix PRs a person asks for ───────────────────────────────────────────

/// Why a finding a person picked can't get a fix pull request now; with the
/// open pull request's link when that is why.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Skipped {
    pub finding_id: String,
    pub reason: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pr_url: Option<String>,
}

/// How a person's picked findings become pull requests.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum Combine {
    /// As the team's policy says (`bundle`).
    #[default]
    Policy,
    /// One pull request per repository for everything picked, whatever the
    /// policy says (a pull request lives in one repository).
    OnePr,
    /// One pull request per package, whatever the policy says.
    PerPackage,
}

/// The fix units for the findings a person picked. Per package: one pull
/// request per repository, package and version (every advisory it has,
/// bumped to the version that clears them all), never one per advisory.
/// Bundled (the policy's `per_repo` or `per_repo_ecosystem`, or
/// [`Combine::OnePr`]): one per repository (and ecosystem). Dry run doesn't
/// matter here: the person asked. Each finding that can't be fixed is
/// skipped with the reason.
pub fn manual_units(
    findings: &[(Finding, FindingState)],
    ids: &[String],
    cfg: &SecurityConfig,
    now: DateTime<Utc>,
) -> (Vec<FixUnit>, Vec<Skipped>) {
    manual_units_as(findings, ids, cfg, now, Combine::Policy)
}

/// [`manual_units`] with the person's choice of how to combine them.
pub fn manual_units_as(
    findings: &[(Finding, FindingState)],
    ids: &[String],
    cfg: &SecurityConfig,
    now: DateTime<Utc>,
    combine: Combine,
) -> (Vec<FixUnit>, Vec<Skipped>) {
    let mut skipped = vec![];
    let mut picked: Vec<&(Finding, FindingState)> = vec![];
    let mut seen = HashSet::new();
    for id in ids {
        if !seen.insert(id.clone()) {
            continue;
        }
        let Some(pair) = findings.iter().find(|(f, _)| &f.id == id) else {
            skipped.push(Skipped {
                finding_id: id.clone(),
                reason: "not found".into(),
                pr_url: None,
            });
            continue;
        };
        let f = &pair.0;
        let reason = match (f.status, &f.pr) {
            (_, Some(p)) if p.state == "open" => Some("already has an open PR"),
            (Status::Dismissed | Status::Withdrawn, _) => Some("dismissed"),
            (Status::Fixed, _) => Some("already fixed"),
            (Status::Fixing, _) => Some("a fix run is already working on it"),
            _ if f.fixed_version.is_none() && f.next_build.is_some() => {
                Some("fixed on next build: rebuild and redeploy (this file can't pin a build)")
            }
            _ if f.fixed_version.is_none() => Some("no fixed version"),
            _ if f.bundled_in.is_some() => Some(
                "it ships inside its parent package's tarball: no override reaches it, the fix waits on the parent's release",
            ),
            _ if f.private_report || f.ecosystem == OWN_CODE => {
                Some("a private report is never fixed in a public PR")
            }
            _ => None,
        };
        match reason {
            Some(r) => skipped.push(Skipped {
                finding_id: id.clone(),
                reason: r.into(),
                pr_url: f
                    .pr
                    .as_ref()
                    .filter(|p| p.state == "open")
                    .map(|p| p.url.clone()),
            }),
            None => picked.push(pair),
        }
    }
    let mode = match combine {
        Combine::Policy => cfg.bundle,
        Combine::OnePr => Bundle::PerRepo,
        Combine::PerPackage => Bundle::PerPackage,
    };
    if mode == Bundle::PerPackage {
        return (package_units(&picked, cfg, now), skipped);
    }
    // A person who asked for one PR gets every bump in it; otherwise what
    // the policy keeps apart (split-out majors, issue-only majors) stays apart.
    let (alone, together): (Vec<_>, Vec<_>) = picked
        .into_iter()
        .partition(|(f, st)| combine != Combine::OnePr && stands_alone(f, st, cfg));
    let mut units = package_units(&alone, cfg, now);
    let together: Vec<&Finding> = together.iter().map(|(f, _)| f).collect();
    units.extend(bundle_units(&together, findings, cfg, mode, true, now));
    (units, skipped)
}

/// One unit per (repository, package, version): every advisory it has,
/// bumped to the version that clears them all.
fn package_units(
    picked: &[&(Finding, FindingState)],
    cfg: &SecurityConfig,
    now: DateTime<Utc>,
) -> Vec<FixUnit> {
    let mut by: BTreeMap<String, Vec<&(Finding, FindingState)>> = BTreeMap::new();
    for p in picked {
        by.entry(group_key(&p.0)).or_default().push(p);
    }
    by.into_values()
        .map(|members| {
            let first = &members[0].0;
            let to = members
                .iter()
                .filter_map(|(f, _)| f.fixed_version.clone())
                .max_by(|a, b| compare_versions(a, b))
                .unwrap_or_default();
            let tier = members.iter().filter_map(|(f, _)| f.tier).min();
            let mut u = FixUnit {
                repo: first.repo.clone(),
                ecosystem: first.ecosystem.clone(),
                grouped: false,
                key: format!("{}@{}", first.package.to_ascii_lowercase(), to),
                tier,
                finding_ids: members.iter().map(|(f, _)| f.id.clone()).collect(),
                bumps: vec![Bump {
                    package: first.package.clone(),
                    from: first.version.clone(),
                    to: to.clone(),
                    major: is_major_bump(&first.version, &to),
                    manifest: first.manifest.clone(),
                }],
                ..Default::default()
            };
            let mut primaries: Vec<String> = members
                .iter()
                .map(|(f, _)| f.advisory.primary.clone())
                .collect();
            primaries.sort();
            primaries.dedup();
            let pairs: Vec<(&Finding, &FindingState)> =
                members.iter().map(|(f, s)| (f, s)).collect();
            u.ticket = ticket_id(&u.repo, &u.key);
            u.branch = branch(&u, None, now);
            u.title = pr_title("fix(deps)", &u, &primaries);
            u.labels = labels(cfg, &pairs, u.bumps[0].major);
            u
        })
        .collect()
}

/// The findings a person asked a fix for that still wait (queued past a
/// daily limit): their units, the most urgent first, combined as asked.
pub fn requested_units(
    findings: &[(Finding, FindingState)],
    cfg: &SecurityConfig,
    now: DateTime<Utc>,
) -> Vec<FixUnit> {
    let mut units = vec![];
    for combine in [Combine::Policy, Combine::OnePr, Combine::PerPackage] {
        let ids: Vec<String> = findings
            .iter()
            .filter(|(f, st)| {
                st.requested_by.is_some()
                    && st.requested_as == combine
                    && f.status == Status::Open
                    // A pull request that closed unmerged is history, not a
                    // claim: the person asked for a new one.
                    && f.pr.as_ref().is_none_or(|p| p.state != "open")
            })
            .map(|(f, _)| f.id.clone())
            .collect();
        if !ids.is_empty() {
            units.extend(manual_units_as(findings, &ids, cfg, now, combine).0);
        }
    }
    order_units(&mut units, findings);
    units
}

// ── Fix units: what one pull request fixes ──────────────────────────────

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(default)]
pub struct Bump {
    pub package: String,
    pub from: String,
    pub to: String,
    pub major: bool,
    pub manifest: String,
}

/// One pull request's worth of fixes.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct FixUnit {
    pub repo: String,
    pub ecosystem: String,
    /// Grouped (daily or weekly batch) or one fix.
    pub grouped: bool,
    /// What keys it: `pkg@to`, or `eco:daily:2026-11-10`.
    pub key: String,
    pub tier: Option<Tier>,
    pub finding_ids: Vec<String>,
    pub bumps: Vec<Bump>,
    pub ticket: String,
    pub branch: String,
    pub title: String,
    pub labels: Vec<String>,
    /// One pull request for a repository's fixes (or a repository's and
    /// ecosystem's): new fixes join it while it is open.
    pub bundle: bool,
    /// A bundle's cadence, from its most urgent member: `now` or `daily`.
    pub cadence: Option<Cadence>,
}

/// The batch period a cadence opens in: the day, or the ISO week.
pub fn period(cadence: Cadence, now: DateTime<Utc>) -> String {
    match cadence {
        Cadence::Weekly => {
            let w = now.iso_week();
            format!("{}-w{:02}", w.year(), w.week())
        }
        _ => now.format("%Y-%m-%d").to_string(),
    }
}

fn slug_part(s: &str) -> String {
    let mut out = String::new();
    for c in s.trim_start_matches('@').chars() {
        if c.is_ascii_alphanumeric() || c == '.' {
            out.push(c.to_ascii_lowercase());
        } else if !out.ends_with('-') {
            out.push('-');
        }
    }
    out.trim_matches(['-', '.']).to_string()
}

pub fn ticket_id(repo: &str, key: &str) -> String {
    format!(
        "{TICKET_PREFIX}{}",
        crate::sha256_hex(&[&repo.to_ascii_lowercase(), key])[..12].to_ascii_uppercase()
    )
}

/// `coderhelm/security-<pkg>-<version>`, or `coderhelm/security-<eco>-<period>`
/// for a grouped one.
pub fn branch(unit: &FixUnit, cadence: Option<Cadence>, now: DateTime<Utc>) -> String {
    let name = if unit.bundle {
        // `coderhelm/security-updates-<day>-<ticket>`, with the ecosystem
        // for a bundle per ecosystem; the ticket keeps two bundles of one
        // day apart.
        let eco = if unit.ecosystem.is_empty() || !unit.key.starts_with("bundle:eco:") {
            String::new()
        } else {
            format!("{}-", slug_part(&unit.ecosystem))
        };
        format!(
            "coderhelm/security-{eco}updates-{}-{}",
            now.format("%Y-%m-%d"),
            unit.ticket
                .trim_start_matches(TICKET_PREFIX)
                .get(..6)
                .unwrap_or("")
                .to_ascii_lowercase()
        )
    } else if unit.grouped {
        let c = match cadence {
            Some(Cadence::Weekly) => "weekly",
            _ => "daily",
        };
        format!(
            "coderhelm/security-{}-{c}-{}",
            slug_part(&unit.ecosystem),
            period(cadence.unwrap_or(Cadence::Daily), now)
        )
    } else {
        let b = unit.bumps.first().cloned().unwrap_or_default();
        format!(
            "coderhelm/security-{}-{}",
            slug_part(&b.package),
            slug_part(&b.to)
        )
    };
    crate::git_conventions::branch(&name, &crate::git_conventions::Tokens::default(), "")
}

/// `fix(deps): bump <pkg> <a> to <b> [SECURITY] (<primary id>)`, or for a
/// group `fix(deps): bump <n> <ecosystem> dependencies [SECURITY] (<ids>)`.
pub fn pr_title(prefix: &str, unit: &FixUnit, primaries: &[String]) -> String {
    let ids = match primaries {
        [] => String::new(),
        [one] => format!(" ({one})"),
        [one, rest @ ..] => format!(" ({one}, +{} more)", rest.len()),
    };
    let prefix = if prefix.trim().is_empty() {
        "fix(deps)"
    } else {
        prefix.trim().trim_end_matches(':')
    };
    let body = match unit.bumps.as_slice() {
        [b] if !unit.grouped => format!("bump {} {} to {}", b.package, b.from, b.to),
        bumps => format!("bump {} {} dependencies", bumps.len(), unit.ecosystem),
    };
    let title = format!("{prefix}: {body} [SECURITY]{ids}");
    if title.chars().count() > 120 {
        let head: String = title.chars().take(117).collect();
        format!("{}...", head.trim_end())
    } else {
        title
    }
}

/// The label Dependabot gives an ecosystem, so existing filters keep working.
pub fn ecosystem_label(ecosystem: &str) -> Option<&'static str> {
    Some(match ecosystem.to_ascii_lowercase().as_str() {
        "npm" | "yarn" | "pnpm" => "javascript",
        "pip" | "pypi" | "poetry" | "uv" => "python",
        "go" | "golang" | "gomod" => "go",
        "maven" | "gradle" => "java",
        "rubygems" | "gem" | "bundler" => "ruby",
        "cargo" | "crates.io" | "rust" => "rust",
        "docker" => "docker",
        "runtime" => "runtime",
        "actions" | "github actions" | "github" => "github_actions",
        "nuget" => ".NET",
        "composer" | "packagist" => "php",
        "hex" | "mix" => "elixir",
        "pub" => "dart",
        "swift" | "swifturl" => "swift",
        _ => return None,
    })
}

/// A pull request's labels: the team's, then severity, reachability,
/// `exploited`, `breaking` and the ecosystem, as the settings say.
pub fn labels(
    cfg: &SecurityConfig,
    findings: &[(&Finding, &FindingState)],
    major: bool,
) -> Vec<String> {
    let mut out: Vec<String> = cfg.labels.clone();
    let mut push = |l: &str| {
        if !out.iter().any(|o| o.eq_ignore_ascii_case(l)) {
            out.push(l.to_string());
        }
    };
    if cfg.severity_labels {
        let top = findings
            .iter()
            .map(|(f, s)| score(f, s))
            .fold(0.0, f64::max);
        push(&format!("severity:{}", severity_word(top)));
    }
    if cfg.reachability_labels {
        push(reachability_label(worst_verdict(
            findings.iter().map(|(f, _)| f.verdict),
        )));
    }
    if findings.iter().any(|(f, _)| f.advisory.kev) {
        push("exploited");
    }
    if major {
        push("breaking");
    }
    if cfg.ecosystem_labels {
        // Every ecosystem a bundle bumps, in the order they come.
        for e in findings
            .iter()
            .filter_map(|(f, _)| ecosystem_label(&f.ecosystem))
        {
            push(e);
        }
    }
    out
}

/// The labels a pull request's reachability can carry; a PR has one of them.
pub const REACHABILITY_LABELS: [&str; 3] = ["reachable", "not-reachable", "reachability:unknown"];

/// The worst of some verdicts (reachable, then pending, unknown, not
/// reachable, not loaded): what a package bump, a bundle and its label show,
/// so the label always agrees with the rows the review lists. None: unknown.
pub fn worst_verdict(verdicts: impl IntoIterator<Item = Verdict>) -> Verdict {
    verdicts
        .into_iter()
        .min_by_key(|v| verdict_rank(*v))
        .unwrap_or(Verdict::Unknown)
}

/// The reachability label for a verdict: reachable, not reachable (not
/// loaded counts), or unknown while it is not read (pending) or unclear.
pub fn reachability_label(v: Verdict) -> &'static str {
    match v {
        Verdict::Reachable => "reachable",
        Verdict::NotReachable | Verdict::NotLoaded => "not-reachable",
        Verdict::Unknown | Verdict::Pending => "reachability:unknown",
    }
}

/// The reachability labels an open pull request carries that its labels no
/// longer name: GitHub only adds labels, so an earlier verdict's label is
/// taken off when the PR is labelled again.
pub fn stale_reachability_labels(labels: &[String]) -> Vec<&'static str> {
    if !labels.iter().any(|l| {
        REACHABILITY_LABELS
            .iter()
            .any(|r| l.eq_ignore_ascii_case(r))
    }) {
        return Vec::new();
    }
    REACHABILITY_LABELS
        .into_iter()
        .filter(|r| !labels.iter().any(|l| l.eq_ignore_ascii_case(r)))
        .collect()
}

/// Whether a finding may get a pull request now: open, not held, not
/// ignored, with a version to move to, its triage done, and its tier's
/// cadence not off.
pub fn fixable(f: &Finding, st: &FindingState, cfg: &SecurityConfig, now: DateTime<Utc>) -> bool {
    let held = st
        .hold_until
        .as_deref()
        .and_then(parse_time)
        .is_some_and(|t| t > now);
    f.status == Status::Open
        && !f.private_report
        && f.ecosystem != OWN_CODE
        && !held
        && f.verdict != Verdict::Pending
        && !f.version.is_empty()
        && f.fixed_version.is_some()
        // A line a rebuild fixes: its pin is optional, opened when asked.
        && f.next_build.is_none()
        // A copy its parent bundles: a pull request could not change it.
        && f.bundled_in.is_none()
        && cfg.repos.includes(&f.repo)
        && cfg.ignored(f, now).is_none()
        && f.tier.is_some_and(|t| cfg.open_prs.get(t) != Cadence::Off)
}

/// Why a finding whose copy ships inside its parent's tarball gets no pull
/// request, in plain words: npm installs a bundled dependency from the
/// parent's own tarball, so an `overrides` entry, a resolution or a range
/// in the repository never reaches it, and a pull request that adds one
/// leaves the advisory open. The fix is a release of the parent that
/// bundles the fixed version. None for any other finding.
pub fn bundled_wait(f: &Finding) -> Option<String> {
    let parent = f.bundled_in.as_deref()?;
    let to = f
        .fixed_version
        .as_deref()
        .map(|v| format!(" {v} or later"))
        .unwrap_or_else(|| " a fixed version".to_string());
    Some(format!(
        "Waits on {parent}: it ships {} {} inside its own package, where no override reaches it. The fix is a {parent} release that bundles{to}.",
        f.package, f.version
    ))
}

/// The fix units the findings make. Per package (`bundle: per_package`): P0
/// and P1 one per (repository, package, target version); P2 and P3 grouped
/// per repository and ecosystem. Bundled: one per repository (or repository
/// and ecosystem) with every fixable finding in it, opening at once when a
/// member's tier opens at once (a P0) and once a day otherwise; findings
/// the policy keeps apart (a major bump split out after it failed the
/// bundle's CI, or a major bump the policy only opens issues for) get their
/// own. Every finding a unit clears is in it.
pub fn plan_units(
    findings: &[(Finding, FindingState)],
    cfg: &SecurityConfig,
    now: DateTime<Utc>,
) -> Vec<FixUnit> {
    let eligible: Vec<&(Finding, FindingState)> = findings
        .iter()
        .filter(|(f, st)| fixable(f, st, cfg, now))
        // A major the rules defer (not reachable, not urgent) or a bump a run
        // found breaking stays open and out of every pull request; a person
        // asking for it takes it anyway (`requested_units`).
        .filter(|(f, st)| deferred(f, st, cfg).is_none())
        .collect();
    if cfg.bundle == Bundle::PerPackage {
        let only: Vec<&Finding> = eligible.iter().map(|(f, _)| f).collect();
        return per_package_units(&only, findings, cfg, now, false);
    }
    let (alone, together): (Vec<_>, Vec<_>) = eligible
        .into_iter()
        .partition(|(f, st)| stands_alone(f, st, cfg));
    let alone: Vec<&Finding> = alone.iter().map(|(f, _)| f).collect();
    let together: Vec<&Finding> = together.iter().map(|(f, _)| f).collect();
    let mut units = per_package_units(&alone, findings, cfg, now, true);
    units.extend(bundle_units(
        &together, findings, cfg, cfg.bundle, false, now,
    ));
    units
}

/// Why a fixable finding waits outside every pull request (the rules of
/// `dep_fix`): its fix is a major upgrade it doesn't need yet, or a run
/// found its bump breaking. None when it goes in.
pub fn deferred(f: &Finding, st: &FindingState, cfg: &SecurityConfig) -> Option<String> {
    if st.requested_by.is_some() {
        return None;
    }
    crate::dep_fix::defer_reason(f, st, cfg)
}

/// The fixable findings the rules hold back, with why: what the dashboard
/// shows as each one's wait.
pub fn deferred_waits(
    findings: &[(Finding, FindingState)],
    cfg: &SecurityConfig,
    now: DateTime<Utc>,
) -> Vec<(String, String)> {
    findings
        .iter()
        .filter(|(f, st)| fixable(f, st, cfg, now))
        .filter_map(|(f, st)| deferred(f, st, cfg).map(|r| (f.id.clone(), r)))
        .collect()
}

/// A finding a bundle leaves to a pull request (or issue) of its own: its
/// fix crosses a major version, its major bump was split out after it
/// failed the bundle's CI, or the policy opens only an issue for a major
/// bump.
///
/// A bundle once carried 64 bumps, four of them across a major version:
/// the one risky bump held every safe one. A fix that leaves its version
/// line now gets its own pull request from the start (one per package),
/// verified and proven on its own, and the bundle is the bumps that stay on
/// their lines.
pub fn stands_alone(f: &Finding, st: &FindingState, cfg: &SecurityConfig) -> bool {
    st.split
        || crate::dep_fix::crosses_major(f, st, cfg)
        || (cfg.major_bumps == MajorBumps::IssueOnly
            && f.fixed_version
                .as_deref()
                .is_some_and(|to| is_major_bump(&f.version, to)))
}

fn per_package_units(
    eligible: &[&Finding],
    findings: &[(Finding, FindingState)],
    cfg: &SecurityConfig,
    now: DateTime<Utc>,
    all_single: bool,
) -> Vec<FixUnit> {
    let mut units: BTreeMap<(String, String), FixUnit> = BTreeMap::new();
    let single = |f: &Finding| {
        all_single
            || !matches!(
                cfg.open_prs.get(f.tier.unwrap_or(Tier::P3)),
                Cadence::Daily | Cadence::Weekly
            )
    };
    // Urgent ones first: a package with a fix of its own takes the
    // package's lower-tier findings too, so nothing bumps it twice.
    let mut ordered: Vec<&Finding> = eligible.iter().copied().filter(|f| single(f)).collect();
    ordered.extend(eligible.iter().copied().filter(|f| !single(f)));
    for f in ordered {
        let tier = f.tier.unwrap_or(Tier::P3);
        let cadence = cfg.open_prs.get(tier);
        let repo = f.repo.to_ascii_lowercase();
        let own = format!("pkg:{}", f.package.to_ascii_lowercase());
        let grouped = !single(f) && !units.contains_key(&(repo.clone(), own.clone()));
        let key = if grouped {
            format!(
                "{}:{}:{}",
                f.ecosystem.to_ascii_lowercase(),
                if cadence == Cadence::Weekly {
                    "weekly"
                } else {
                    "daily"
                },
                period(cadence, now)
            )
        } else {
            own
        };
        let u = units.entry((repo, key.clone())).or_insert_with(|| FixUnit {
            repo: f.repo.clone(),
            ecosystem: f.ecosystem.clone(),
            grouped,
            key: key.clone(),
            ..Default::default()
        });
        u.tier = Some(u.tier.map_or(tier, |t| t.min(tier)));
        u.finding_ids.push(f.id.clone());
        add_bump(&mut u.bumps, f);
    }
    let by_id = by_id(findings);
    units
        .into_values()
        .map(|mut u| {
            let members = members_of(&u, &by_id);
            let primaries = primaries(&members);
            let major = u.bumps.iter().any(|b| b.major);
            if !u.grouped {
                if let Some(b) = u.bumps.first() {
                    u.key = format!("{}@{}", b.package.to_ascii_lowercase(), b.to);
                }
            }
            let cadence = u.tier.map(|t| cfg.open_prs.get(t));
            u.ticket = ticket_id(&u.repo, &u.key);
            u.branch = branch(&u, cadence, now);
            u.title = pr_title("fix(deps)", &u, &primaries);
            u.labels = labels(cfg, &members, major);
            u
        })
        .collect()
}

/// Whether a finding is one a bump fixes: the bump's package, on the
/// bump's version line.
pub fn in_bump(b: &Bump, f: &Finding) -> bool {
    b.package.eq_ignore_ascii_case(&f.package)
        && same_line(&b.from, &f.version)
        // A runtime's value is written once per file (`.java-version`, a CI
        // step): each file is its own change.
        && (f.ecosystem != crate::runtime_vuln::ECOSYSTEM || b.manifest == f.manifest)
}

/// Adds a finding's bump to a unit's: one per package and version line, to
/// the highest version any of the line's advisories needs.
///
/// One bump per package (whatever the line) once took the highest target
/// of all of a package's copies: a copy on the 7 line with a patched 7.x
/// release was listed as "7.x to 8.y, a major version" because another copy
/// sat on the 8 line, and the run forced the 7 line onto 8 through an
/// override. Each line is its own bump, to its own line's fix.
fn add_bump(bumps: &mut Vec<Bump>, f: &Finding) {
    let to = f.fixed_version.clone().unwrap_or_default();
    match bumps.iter_mut().find(|b| in_bump(b, f)) {
        Some(b) => {
            if compare_versions(&f.version, &b.from) == std::cmp::Ordering::Less {
                b.from = f.version.clone();
            }
            if compare_versions(&to, &b.to) == std::cmp::Ordering::Greater {
                b.to = to.clone();
            }
            b.major = is_major_bump(&b.from, &b.to);
        }
        None => bumps.push(Bump {
            package: f.package.clone(),
            from: f.version.clone(),
            to: to.clone(),
            major: is_major_bump(&f.version, &to),
            manifest: f.manifest.clone(),
        }),
    }
}

fn by_id(findings: &[(Finding, FindingState)]) -> HashMap<&str, (&Finding, &FindingState)> {
    findings
        .iter()
        .map(|(f, s)| (f.id.as_str(), (f, s)))
        .collect()
}

fn members_of<'a>(
    u: &FixUnit,
    by_id: &HashMap<&str, (&'a Finding, &'a FindingState)>,
) -> Vec<(&'a Finding, &'a FindingState)> {
    u.finding_ids
        .iter()
        .filter_map(|id| by_id.get(id.as_str()).copied())
        .collect()
}

fn primaries(members: &[(&Finding, &FindingState)]) -> Vec<String> {
    let mut p: Vec<String> = members
        .iter()
        .map(|(f, _)| f.advisory.primary.clone())
        .collect();
    p.sort();
    p.dedup();
    p
}

/// The bundles the findings make: one per repository (per repository and
/// ecosystem for `per_repo_ecosystem`). A member whose tier opens at once
/// starts it now; otherwise it opens daily. `asked`: a person picked them,
/// so it starts now and its key comes from what was picked.
fn bundle_units(
    members: &[&Finding],
    findings: &[(Finding, FindingState)],
    cfg: &SecurityConfig,
    mode: Bundle,
    asked: bool,
    now: DateTime<Utc>,
) -> Vec<FixUnit> {
    let mut by: BTreeMap<(String, String), Vec<&Finding>> = BTreeMap::new();
    for f in members {
        let eco = if mode == Bundle::PerRepoEcosystem {
            f.ecosystem.to_ascii_lowercase()
        } else {
            String::new()
        };
        by.entry((f.repo.to_ascii_lowercase(), eco))
            .or_default()
            .push(f);
    }
    let by_id = by_id(findings);
    by.into_iter()
        .map(|((_, eco), fs)| {
            let urgent = asked
                || fs
                    .iter()
                    .any(|f| cfg.open_prs.get(f.tier.unwrap_or(Tier::P3)) == Cadence::Now);
            let scope = if eco.is_empty() {
                "bundle:".to_string()
            } else {
                format!("bundle:eco:{eco}:")
            };
            let key = if asked {
                let mut ids: Vec<&str> = fs.iter().map(|f| f.id.as_str()).collect();
                ids.sort();
                format!("{scope}ask:{}", &crate::sha256_hex(&ids)[..12])
            } else if urgent {
                format!("{scope}now:{}", now.format("%Y-%m-%d-%H"))
            } else {
                format!("{scope}daily:{}", now.format("%Y-%m-%d"))
            };
            let mut ecos: Vec<String> = fs.iter().map(|f| f.ecosystem.clone()).collect();
            ecos.sort();
            ecos.dedup();
            let mut u = FixUnit {
                repo: fs[0].repo.clone(),
                ecosystem: if ecos.len() == 1 {
                    ecos[0].clone()
                } else {
                    String::new()
                },
                // A daily bundle opens once a day (the caller claims the day).
                grouped: !urgent,
                key,
                tier: fs.iter().filter_map(|f| f.tier).min(),
                finding_ids: fs.iter().map(|f| f.id.clone()).collect(),
                bundle: true,
                cadence: Some(if urgent { Cadence::Now } else { Cadence::Daily }),
                ..Default::default()
            };
            for f in &fs {
                add_bump(&mut u.bumps, f);
            }
            u.bumps.sort_by_key(|b| b.package.to_ascii_lowercase());
            u.ticket = ticket_id(&u.repo, &u.key);
            u.branch = branch(&u, u.cadence, now);
            let members = members_of(&u, &by_id);
            finish_bundle(&mut u, &members, cfg);
            u
        })
        .collect()
}

/// A bundle's title and labels, from its members.
fn finish_bundle(u: &mut FixUnit, members: &[(&Finding, &FindingState)], cfg: &SecurityConfig) {
    u.title = bundle_title(u, primaries(members).len());
    u.labels = labels(cfg, members, u.bumps.iter().any(|b| b.major));
}

/// `fix(deps): security updates for <repo> (14 packages, 31 advisories)`;
/// a bundle per ecosystem names it: `fix(deps): npm security updates for ...`.
pub fn bundle_title(u: &FixUnit, advisories: usize) -> String {
    let name = u.repo.rsplit('/').next().unwrap_or(&u.repo);
    let eco = if u.key.starts_with("bundle:eco:") && !u.ecosystem.is_empty() {
        format!("{} ", u.ecosystem)
    } else {
        String::new()
    };
    let n = u.bumps.len();
    format!(
        "fix(deps): {eco}security updates for {name} ({n} package{}, {advisories} advisor{})",
        if n == 1 { "" } else { "s" },
        if advisories == 1 { "y" } else { "ies" }
    )
}

/// "tar" for one package, "14 packages" for a bundle.
pub fn unit_packages(u: &FixUnit) -> String {
    match u.bumps.as_slice() {
        [b] => b.package.clone(),
        bumps => format!("{} packages", bumps.len()),
    }
}

/// The open bundle pull request a unit's fixes join instead of opening
/// another: the repository's (and, per ecosystem, the ecosystem's) open
/// CoderHelm security pull request, with the ticket it was opened on.
/// `any`: a person asked for one PR, so any open CoderHelm security pull
/// request of the repository takes it, bundle or not.
pub fn open_bundle_pr(
    findings: &[(Finding, FindingState)],
    unit: &FixUnit,
    any: bool,
) -> Option<(PrRef, String)> {
    if !unit.bundle {
        return None;
    }
    let per_eco = unit.key.starts_with("bundle:eco:");
    let fits = |f: &Finding, st: &FindingState| {
        f.repo.eq_ignore_ascii_case(&unit.repo)
            && f.status == Status::PrOpen
            && st.ticket.is_some()
            && f.pr
                .as_ref()
                .is_some_and(|p| p.state == "open" && !p.adopted)
            && (!per_eco || f.ecosystem.eq_ignore_ascii_case(&unit.ecosystem))
    };
    findings
        .iter()
        .filter(|(f, st)| fits(f, st))
        .find(|(_, st)| st.bundled)
        .or_else(|| {
            any.then(|| findings.iter().find(|(f, st)| fits(f, st)))
                .flatten()
        })
        .map(|(f, st)| {
            (
                f.pr.clone().unwrap_or_default(),
                st.ticket.clone().unwrap_or_default(),
            )
        })
}

/// The open bundle with a unit's fixes added: its ticket, branch and key
/// stay; findings and bumps join (each package to the highest version
/// needed); the title and labels count them all.
pub fn join_unit(
    open: &FixUnit,
    add: &FixUnit,
    findings: &[(Finding, FindingState)],
    cfg: &SecurityConfig,
) -> FixUnit {
    let mut u = open.clone();
    let by_id = by_id(findings);
    for id in &add.finding_ids {
        if !u.finding_ids.contains(id) {
            u.finding_ids.push(id.clone());
        }
        if let Some((f, _)) = by_id.get(id.as_str()) {
            add_bump(&mut u.bumps, f);
        }
    }
    u.bumps.sort_by_key(|b| b.package.to_ascii_lowercase());
    u.tier = match (u.tier, add.tier) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (a, b) => a.or(b),
    };
    u.bundle = true;
    let members = members_of(&u, &by_id);
    finish_bundle(&mut u, &members, cfg);
    u
}

/// The members of an open bundle whose package's bump is a major version:
/// they leave it when its CI can't be made to pass. Empty when every
/// member would leave (the pull request is then only the major bumps, and
/// stays as it is for a person).
pub fn split_out(unit: &FixUnit, findings: &[(Finding, FindingState)]) -> Vec<String> {
    let majors: Vec<&Bump> = unit.bumps.iter().filter(|b| b.major).collect();
    let out: Vec<String> = findings
        .iter()
        .filter(|(f, _)| unit.finding_ids.contains(&f.id))
        .filter(|(f, _)| majors.iter().any(|b| in_bump(b, f)))
        .map(|(f, _)| f.id.clone())
        .collect();
    let stays = unit.finding_ids.iter().any(|id| !out.contains(id));
    if stays {
        out
    } else {
        vec![]
    }
}

/// The bundle without the split-out findings and their bumps.
pub fn without(
    unit: &FixUnit,
    gone: &[String],
    findings: &[(Finding, FindingState)],
    cfg: &SecurityConfig,
) -> FixUnit {
    let mut u = unit.clone();
    u.finding_ids.retain(|id| !gone.contains(id));
    let by_id = by_id(findings);
    let members = members_of(&u, &by_id);
    u.bumps
        .retain(|b| members.iter().any(|(f, _)| in_bump(b, f)));
    u.tier = members.iter().filter_map(|(f, _)| f.tier).min();
    finish_bundle(&mut u, &members, cfg);
    u
}

/// What a follow-up run on the open bundle is asked to add.
pub fn join_note(add: &FixUnit, members: &[&Finding], cfg: &SecurityConfig) -> String {
    join_note_with(add, members, cfg, &[])
}

/// [`join_note`] with the added bumps' upgrade notes.
pub fn join_note_with(
    add: &FixUnit,
    members: &[&Finding],
    cfg: &SecurityConfig,
    notes: &[crate::upgrade_notes::PackageNotes],
) -> String {
    let mut s = String::from(
        "Add these security fixes to this pull request, on its branch. Keep every bump already in it.\n\n",
    );
    let plan = ticket_body_with(add, members, cfg, notes);
    // The plan without its marker lines: they belong to the first ticket.
    s.push_str(
        plan.split("\n\n")
            .skip(1)
            .collect::<Vec<_>>()
            .join("\n\n")
            .trim(),
    );
    s.push('\n');
    s
}

/// What a follow-up run is asked when major bumps leave a bundle.
pub fn split_note(bumps: &[&Bump]) -> String {
    let mut s = String::from(
        "CI could not be made to pass with these major version bumps. Revert them on this branch (the manifest and lockfile changes, and any code changed only for them) and keep every other bump. They move to pull requests of their own.\n\n",
    );
    for b in bumps {
        s.push_str(&format!("- `{}` {} to {}\n", b.package, b.from, b.to));
    }
    s
}

/// A rough guess of a unit's model tokens, for the confirmation: a run,
/// a little more per package, more for each major version.
pub fn estimate_tokens(u: &FixUnit) -> u64 {
    let majors = u.bumps.iter().filter(|b| b.major).count() as u64;
    let n = u.bumps.len().max(1) as u64;
    120_000 + 20_000 * (n - 1) + 60_000 * majors
}

/// Whether a unit opens on this tick: now and hourly at once, daily and
/// weekly once per period (the caller claims the period).
pub fn unit_due(unit: &FixUnit, cfg: &SecurityConfig) -> bool {
    if let Some(c) = unit.cadence {
        return c != Cadence::Off;
    }
    unit.tier
        .map(|t| cfg.open_prs.get(t))
        .is_some_and(|c| c != Cadence::Off)
}

/// The plan a fix run follows, given to the agent as the ticket's body. The
/// marker line carries the branch.
pub fn ticket_body(unit: &FixUnit, members: &[&Finding], cfg: &SecurityConfig) -> String {
    ticket_body_with(unit, members, cfg, &[])
}

/// [`ticket_body`] with the upgrade notes the worker read before the run
/// (`upgrade_notes`): the breaking changes, where the code uses them, and
/// the lockfile's own command.
pub fn ticket_body_with(
    unit: &FixUnit,
    members: &[&Finding],
    cfg: &SecurityConfig,
    notes: &[crate::upgrade_notes::PackageNotes],
) -> String {
    if unit.ecosystem == crate::base_images::ECOSYSTEM {
        return crate::base_images::ticket_body(unit, members);
    }
    if unit.ecosystem == crate::runtime_vuln::ECOSYSTEM {
        return crate::runtime_vuln::findings::ticket_body(unit, members);
    }
    let mut s = String::new();
    s.push_str(&format!(
        "{MARKER}\n<!-- coderhelm:security-branch {} -->\n\n",
        unit.branch
    ));
    s.push_str(
        "Fix these security advisories in the dependencies. Change only what the fix needs.\n\n",
    );
    if unit.bundle && unit.bumps.len() > 1 {
        s.push_str("Every bump below goes in this one pull request.\n\n");
    }
    s.push_str("## Bumps\n");
    s.push_str("One line per package and version line. A package installed on two version lines is fixed on each line with that line's own patched release.\n");
    for b in &unit.bumps {
        let line = version_line(&b.from);
        let how = if b.major {
            let advisory = members
                .iter()
                .find(|f| in_bump(b, f) && f.fixed_version.as_deref() == Some(b.to.as_str()))
                .or_else(|| members.iter().find(|f| in_bump(b, f)))
                .map(|f| f.advisory.primary.as_str())
                .filter(|a| !a.is_empty())
                .unwrap_or("its advisory");
            format!(
                " — a major version, because {advisory} lists no patched release on the {line} line: fix the breaking changes in this same change"
            )
        } else {
            format!(
                " — stays on the {line} line: never move it to another major version, in a range or in an override"
            )
        };
        s.push_str(&format!(
            "- `{}` {} to {} ({}){how}\n",
            b.package,
            b.from,
            b.to,
            if b.manifest.is_empty() {
                "manifest unknown"
            } else {
                &b.manifest
            },
        ));
    }
    s.push_str(&crate::upgrade_notes::ticket_section(notes));
    let major_in_pr = cfg.major_bumps == MajorBumps::FixInPr && unit.bumps.iter().any(|b| b.major);
    s.push_str("\n## How\n");
    s.push_str("1. Change the manifest only. A direct dependency: raise its version range to the fixed version. A transitive one: add the ecosystem's override (npm `overrides`, pnpm `pnpm.overrides`, Yarn `resolutions`, Poetry or uv constraints, Maven `dependencyManagement`, Gradle `constraints`) with a comment saying it can be removed once the parent ships the fixed version.\n");
    s.push_str("   Use exactly the version each line under Bumps names. Where the manager scopes an override to a version line (`pkg@7`), scope it, and point it inside that same major: an override for the 7 line never points at 8 unless its line under Bumps says a major version is needed.\n");
    s.push_str("2. Never write or edit a lockfile yourself. CoderHelm runs the repository's own package manager in its sandbox right after your change (the command is named under Upgrade notes) and commits the lockfile it writes; a lockfile you edited is replaced by that output.\n");
    s.push_str("3. Read the upgrade notes above. For every breaking change they name, find each use in this repository with search_code (the listed places are where a search found them before the run, not necessarily all of them) and update every call site in this same change. Keep the behaviour the same.\n");
    if major_in_pr {
        s.push_str("   A major version is needed: follow its upgrade guide, change every call site of the APIs it changed, and fix the code it breaks so the build, type check and tests pass.\n");
    }
    s.push_str("4. Before you finish, call run_checks (build, type check, tests). Fix what the upgrade breaks. When a fix doesn't take, change the approach: read the full error, the package's upgrade guide and changelog, and the failing call site, then fix again and run the checks again. If a check still fails after that, never say it passes: write which check fails and why under `### Not fixed` in your description; the pull request then stays a draft.\n");
    s.push_str("   Never edit documentation (README, CHANGELOG, docs) for these bumps unless this ticket asks for it: the pull request's description says what changed.\n");
    s.push_str("5. In your description, for each package write `### <package> <from> to <to>` with the breaking changes you found and how each was handled (file and line), the files you changed for it, and what you checked for behaviour at runtime, configuration and environment.\n");
    s.push_str("\n## Advisories\n");
    for f in members {
        s.push_str(&format!(
            "- {} ({}) in `{}` {}: {}\n",
            f.advisory.primary,
            f.advisory.ids.join(", "),
            f.package,
            f.version,
            crate::truncate_str(&f.advisory.title, 200)
        ));
        if let Some(e) = &f.evidence {
            for l in e.lines.iter().take(5) {
                s.push_str(&format!(
                    "  - `{}:{}` {}\n",
                    l.file,
                    l.line,
                    crate::truncate_str(&l.text, 160)
                ));
            }
        }
    }
    s
}

/// The branch a security ticket's body names.
pub fn branch_in_body(ticket_id: &str, body: &str) -> Option<String> {
    if !is_ticket(ticket_id) {
        return None;
    }
    let rest = body.split("<!-- coderhelm:security-branch ").nth(1)?;
    let b = rest.split(" -->").next()?.trim();
    (b.starts_with("coderhelm/security-") && crate::git_conventions::is_valid_branch(b))
        .then(|| b.to_string())
}

fn fmt_num(n: f64) -> String {
    let s = format!("{n:.2}");
    s.trim_end_matches('0').trim_end_matches('.').to_string()
}

/// The pull request's description: Summary, Advisory, Affected,
/// Reachability, Change (the run's own description), Proof, Closes, and the
/// data's credit. Public advisory facts only: how exposed the team's own
/// production is stays in the dashboard and the card.
/// A bundle's table: every package bump with its advisories, reachability
/// and due date.
pub fn bump_table(unit: &FixUnit, members: &[(&Finding, &FindingState)]) -> String {
    bump_table_at(unit, members, None)
}

/// [`bump_table`] with each Version cell as the head resolves it, when the
/// head was read ([`crate::dep_head`]).
pub fn bump_table_at(
    unit: &FixUnit,
    members: &[(&Finding, &FindingState)],
    head: Option<&crate::dep_head::HeadFacts>,
) -> String {
    let cell = |s: &str| s.replace('|', "\\|").replace('\n', " ");
    let mut s = String::from(
        "| Package | Version | Advisories | Reachability | Due |\n| --- | --- | --- | --- | --- |\n",
    );
    for (i, b) in unit.bumps.iter().enumerate() {
        let mine: Vec<&Finding> = members
            .iter()
            .map(|(f, _)| *f)
            .filter(|f| in_bump(b, f))
            .collect();
        let mut ids: Vec<&str> = mine.iter().map(|f| f.advisory.primary.as_str()).collect();
        ids.sort();
        ids.dedup();
        let verdict = mine
            .iter()
            .map(|f| f.verdict)
            .min_by_key(|v| verdict_rank(*v))
            .map(|v| match v {
                Verdict::Reachable => "Reachable",
                Verdict::NotReachable => "Present, not reachable",
                Verdict::NotLoaded => "Not loaded at runtime",
                Verdict::Unknown | Verdict::Pending => "Unknown",
            })
            .unwrap_or("Unknown");
        let due = mine
            .iter()
            .filter_map(|f| parse_time(&f.due_at))
            .min()
            .map(|d| d.format("%b %-d").to_string())
            .unwrap_or_default();
        let tier = mine.iter().filter_map(|f| f.tier).min();
        s.push_str(&format!(
            "| `{}` | {} | {} | {} | {}{} |\n",
            cell(&b.package),
            cell(&version_cell(b, i, head)),
            cell(&ids.join(", ")),
            verdict,
            tier.map(|t| format!("{} ", t.as_str())).unwrap_or_default(),
            due
        ));
    }
    s.push('\n');
    s
}

pub fn pr_body(unit: &FixUnit, members: &[(&Finding, &FindingState)], change: &str) -> String {
    pr_body_with(
        unit,
        members,
        change,
        &crate::upgrade_notes::WhatToCheck::default(),
    )
}

/// [`pr_body`] with its "What to check" section written from the upgrade
/// notes, the files the pull request touches and its CI
/// ([`crate::upgrade_notes::what_to_check`]); the Proof says where CI
/// stands, never a pass it didn't have.
pub fn pr_body_with(
    unit: &FixUnit,
    members: &[(&Finding, &FindingState)],
    change: &str,
    check: &crate::upgrade_notes::WhatToCheck,
) -> String {
    pr_body_linked(unit, members, change, check, &BodyLinks::default())
}

/// Where a security pull request's description points for what it leaves
/// out.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct BodyLinks {
    /// The dashboard's finding page without its id
    /// (`https://app.example.com/security/detail?id=`): each finding's
    /// advisory, affected path, reachability and evidence, in full.
    pub finding: String,
    /// Every package's notes and every advisory in one document, when the
    /// run kept one (`openspec/specs/<ticket>/security-detail.md` on the
    /// pull request's branch).
    pub detail: String,
}

/// A bundle of more than this many packages gets the short description:
/// the packages to look at first in full, the rest summed up by tier.
pub const SHORT_BODY_FROM: usize = 10;

/// True when a unit's description is the short one.
pub fn uses_short_body(unit: &FixUnit, members: &[(&Finding, &FindingState)]) -> bool {
    unit.bumps.len() > SHORT_BODY_FROM || members.len() > 4 * SHORT_BODY_FROM
}

/// The relative path, on the pull request's branch, of a ticket's full
/// detail document.
pub fn detail_path(ticket: &str) -> String {
    format!(
        "openspec/specs/{}/security-detail.md",
        ticket.to_lowercase()
    )
}

/// [`pr_body_with`], pointing at `links` for what it leaves out. A bundle
/// over [`SHORT_BODY_FROM`] packages gets the short description; whatever
/// it is, it fits GitHub's limit for a description.
pub fn pr_body_linked(
    unit: &FixUnit,
    members: &[(&Finding, &FindingState)],
    change: &str,
    check: &crate::upgrade_notes::WhatToCheck,
    links: &BodyLinks,
) -> String {
    body_linked(unit, members, change, check, links, None)
}

/// [`pr_body_linked`] for a pull request that exists or is about to: its
/// table and its first sentences say what the lockfile on the head
/// resolves (`head`, from [`crate::dep_head::resolve`]), never what the run
/// planned. A line that could not be read is shown as a plan and said to be
/// one.
pub fn pr_body_at_head(
    unit: &FixUnit,
    members: &[(&Finding, &FindingState)],
    change: &str,
    check: &crate::upgrade_notes::WhatToCheck,
    links: &BodyLinks,
    head: &crate::dep_head::HeadFacts,
) -> String {
    body_linked(unit, members, change, check, links, Some(head))
}

/// The table's Version cell of bump `i`: what the head resolves when it was
/// read, the plan's versions otherwise.
fn version_cell(b: &Bump, i: usize, head: Option<&crate::dep_head::HeadFacts>) -> String {
    match head {
        Some(h) => h.version_cell(i),
        None => format!(
            "{} to {}{}",
            b.from,
            b.to,
            if b.major { " (major)" } else { "" }
        ),
    }
}

fn body_linked(
    unit: &FixUnit,
    members: &[(&Finding, &FindingState)],
    change: &str,
    check: &crate::upgrade_notes::WhatToCheck,
    links: &BodyLinks,
    head: Option<&crate::dep_head::HeadFacts>,
) -> String {
    // Which body is chosen by the plan's size, so it never flips between
    // two heads; everything shown comes from the head when it was read.
    let short = uses_short_body(unit, members);
    let plan = unit;
    // The upgrade evidence is of one commit: it is shown against the head
    // this body is written for, and the run's own words may call the
    // contract or the behaviour unchanged only when a probe recorded on
    // that head shows it.
    let head_sha = head.map(|h| h.sha.clone()).unwrap_or_default();
    let shown = check
        .upgrade_facts
        .as_ref()
        .is_some_and(|f| f.of_head(&head_sha) && f.unchanged_shown());
    let guarded = crate::upgrade_quality::behaviour::guard(change, shown);
    let change = guarded.as_str();
    let with_head = crate::upgrade_notes::WhatToCheck {
        head_sha,
        ..check.clone()
    };
    let check = &with_head;
    let at_head = head.map(|h| h.unit_at_head(unit));
    let unit = at_head.as_ref().unwrap_or(unit);
    let headline = head.map(|h| h.headline(plan, members));
    let body = if short {
        short_body(
            unit,
            members,
            change,
            check,
            links,
            head,
            headline.as_deref(),
        )
    } else {
        full_body(unit, members, change, check, head, headline.as_deref())
    };
    let more = if !links.detail.is_empty() {
        links.detail.as_str()
    } else {
        ""
    };
    crate::pr_body_fit::fit_with_link(&body, more)
}

/// Every package's notes and every advisory, as one document: what a short
/// description leaves out. Kept on the pull request's branch.
pub fn detail_doc(
    unit: &FixUnit,
    members: &[(&Finding, &FindingState)],
    change: &str,
    check: &crate::upgrade_notes::WhatToCheck,
) -> String {
    let full = full_body(unit, members, change, check, None, None);
    // The description's marker stays in the description only.
    let full = full.replace(MARKER, "");
    format!(
        "# Security updates: full detail\n\nThe pull request for branch `{}` lists the packages \
         to look at first; this file lists every package and advisory. Written by CoderHelm when \
         the pull request opened; the pull request's own description has its CI state.\n\n{}\n",
        unit.branch,
        full.trim()
    )
}

/// Each package's tier: its findings' most urgent.
fn package_tiers(unit: &FixUnit, members: &[(&Finding, &FindingState)]) -> Vec<Option<Tier>> {
    unit.bumps
        .iter()
        .map(|b| {
            members
                .iter()
                .filter(|(f, _)| in_bump(b, f))
                .filter_map(|(f, _)| f.tier)
                .min()
        })
        .collect()
}

/// The bumps in the order a person should look at them: P0 and P1 first,
/// then majors that need a look (breaking changes, call sites, notes not
/// read), then majors, then the rest by tier; the package name breaks ties.
pub fn bumps_by_priority(
    unit: &FixUnit,
    members: &[(&Finding, &FindingState)],
    check: &crate::upgrade_notes::WhatToCheck,
) -> Vec<usize> {
    let tiers = package_tiers(unit, members);
    let mut order: Vec<usize> = (0..unit.bumps.len()).collect();
    order.sort_by_key(|&i| {
        let b = &unit.bumps[i];
        let urgent = matches!(tiers[i], Some(Tier::P0 | Tier::P1));
        let eyes = crate::upgrade_notes::needs_eyes(b, check);
        let sites =
            crate::upgrade_notes::notes_for_bump(check, b).map_or(0, |n| n.call_sites.len());
        (
            !urgent,
            !eyes,
            !b.major,
            tiers[i].unwrap_or(Tier::P3),
            std::cmp::Reverse(sites),
            b.package.to_ascii_lowercase(),
        )
    });
    order
}

/// True when a bump belongs in the short description in full.
fn shown_in_full(b: &Bump, tier: Option<Tier>, check: &crate::upgrade_notes::WhatToCheck) -> bool {
    matches!(tier, Some(Tier::P0 | Tier::P1)) || crate::upgrade_notes::needs_eyes(b, check)
}

/// At most this many packages in full in a short description.
const SHORT_SHOWN: usize = 10;
/// Each list under a package in a short description, at most.
const SHORT_CAP: usize = 5;

fn package_cell(b: &Bump, members: &[(&Finding, &FindingState)], links: &BodyLinks) -> String {
    let id = members
        .iter()
        .find(|(f, _)| in_bump(b, f))
        .map(|(f, _)| f.id.as_str())
        .unwrap_or("");
    let name = format!("`{}`", b.package.replace('|', "\\|"));
    if links.finding.is_empty() || id.is_empty() {
        name
    } else {
        format!("[{name}]({}{id})", links.finding)
    }
}

/// The short description: the bump table (every package, most urgent
/// first, each linked to its finding page), the advisories and evidence
/// that matter most, "What to check" for the packages to look at first,
/// the rest by tier with counts, Proof and Closes as usual.
#[allow(clippy::too_many_arguments)]
fn short_body(
    unit: &FixUnit,
    members: &[(&Finding, &FindingState)],
    change: &str,
    check: &crate::upgrade_notes::WhatToCheck,
    links: &BodyLinks,
    head: Option<&crate::dep_head::HeadFacts>,
    headline: Option<&str>,
) -> String {
    let mut s = String::new();
    let tiers = package_tiers(unit, members);
    let order = bumps_by_priority(unit, members, check);
    let top = members
        .iter()
        .filter_map(|(f, _)| f.tier)
        .min()
        .unwrap_or(Tier::P3);
    let due = members
        .iter()
        .filter_map(|(f, _)| parse_time(&f.due_at))
        .min()
        .map(|d| format!(", due {}", d.format("%b %-d")))
        .unwrap_or_default();
    let advisories = primaries(members).len();
    let majors = unit.bumps.iter().filter(|b| b.major).count();
    let where_all = if !links.detail.is_empty() {
        format!(
            "Every package and advisory, in full: [security-detail.md]({}).",
            links.detail
        )
    } else if !links.finding.is_empty() {
        "Each package links to its finding page in CoderHelm: its advisories, reachability and \
         evidence in full."
            .to_string()
    } else {
        String::new()
    };
    match headline {
        Some(h) => s.push_str(&format!(
            "## Summary\n\n{h} {}{due}.\n\n{where_all}\n\n",
            top.as_str()
        )),
        None => s.push_str(&format!(
            "## Summary\n\nFixes {advisories} advisor{} in {} packages ({majors} major version{}). \
             {}{due}.\n\n{where_all}\n\n",
            if advisories == 1 { "y" } else { "ies" },
            unit.bumps.len(),
            if majors == 1 { "" } else { "s" },
            top.as_str(),
        )),
    }
    // The table: every bump, most urgent first, ids capped per row.
    let cell = |s: &str| s.replace('|', "\\|").replace('\n', " ");
    s.push_str("| Package | Version | Advisories | Reachability | Due |\n| --- | --- | --- | --- | --- |\n");
    for &i in &order {
        let b = &unit.bumps[i];
        let mine: Vec<&Finding> = members
            .iter()
            .map(|(f, _)| *f)
            .filter(|f| in_bump(b, f))
            .collect();
        let mut ids: Vec<&str> = mine.iter().map(|f| f.advisory.primary.as_str()).collect();
        ids.sort();
        ids.dedup();
        let shown_ids = if ids.len() > 3 {
            format!("{} and {} more", ids[..3].join(", "), ids.len() - 3)
        } else {
            ids.join(", ")
        };
        let verdict = mine
            .iter()
            .map(|f| f.verdict)
            .min_by_key(|v| verdict_rank(*v))
            .map(verdict_words)
            .unwrap_or("Unknown");
        let due = mine
            .iter()
            .filter_map(|f| parse_time(&f.due_at))
            .min()
            .map(|d| d.format("%b %-d").to_string())
            .unwrap_or_default();
        s.push_str(&format!(
            "| {} | {} | {} | {} | {}{} |\n",
            package_cell(b, members, links),
            cell(&version_cell(b, i, head)),
            cell(&shown_ids),
            verdict,
            tiers[i]
                .map(|t| format!("{} ", t.as_str()))
                .unwrap_or_default(),
            due
        ));
    }
    s.push('\n');

    // The advisories that matter most: P0 and P1, exploited, malware.
    let mut ranked: Vec<&(&Finding, &FindingState)> = members.iter().collect();
    ranked.sort_by_key(|(f, _)| {
        (
            !(f.advisory.kev || f.advisory.malware),
            f.tier.unwrap_or(Tier::P3),
            verdict_rank(f.verdict),
            f.advisory.primary.clone(),
        )
    });
    s.push_str("## Advisory\n\n");
    let urgent: Vec<&&(&Finding, &FindingState)> = ranked
        .iter()
        .filter(|(f, _)| {
            matches!(f.tier, Some(Tier::P0 | Tier::P1)) || f.advisory.kev || f.advisory.malware
        })
        .take(20)
        .collect();
    for (f, st) in urgent.iter().map(|p| (p.0, p.1)) {
        s.push_str(&format!("- {}\n", advisory_facts(f, st)));
        if let Some(u) = f.advisory.urls.first() {
            s.push_str(&format!("  - {u}\n"));
        }
    }
    let left = members.len() - urgent.len();
    if left > 0 {
        let mut by_tier: Vec<String> = vec![];
        for t in Tier::ALL {
            let n = ranked.iter().filter(|(f, _)| f.tier == Some(t)).count()
                - urgent.iter().filter(|(f, _)| f.tier == Some(t)).count();
            if n > 0 {
                by_tier.push(format!("{n} {}", t.as_str()));
            }
        }
        s.push_str(&format!(
            "- {}{left} more ({}): their ids are in the table above{}.\n",
            if urgent.is_empty() { "" } else { "and " },
            if by_tier.is_empty() {
                "tier not set".to_string()
            } else {
                by_tier.join(", ")
            },
            if links.finding.is_empty() {
                ""
            } else {
                ", each package linked to its finding page"
            }
        ));
    }

    // Reachability: what is reachable, with its evidence, then the counts.
    s.push_str("\n## Reachability\n\n");
    let reachable: Vec<&(&Finding, &FindingState)> = ranked
        .iter()
        .copied()
        .filter(|(f, _)| f.verdict == Verdict::Reachable)
        .collect();
    for (f, _) in reachable.iter().take(10) {
        let summary = f
            .evidence
            .as_ref()
            .map(|e| e.summary.trim().to_string())
            .unwrap_or_default();
        s.push_str(&format!(
            "- {} in `{}`: **Reachable**. {}\n",
            f.advisory.primary,
            f.package,
            crate::truncate_str(&summary, 400)
        ));
        if let Some(e) = &f.evidence {
            for l in e.lines.iter().take(2) {
                s.push_str(&format!(
                    "  - `{}:{}` {}\n",
                    l.file,
                    l.line,
                    crate::truncate_str(l.text.trim(), 160)
                ));
            }
        }
    }
    if reachable.len() > 10 {
        s.push_str(&format!("- and {} more reachable\n", reachable.len() - 10));
    }
    let count = |v: &[Verdict]| {
        members
            .iter()
            .filter(|(f, _)| v.contains(&f.verdict))
            .count()
    };
    let others = [
        (count(&[Verdict::NotReachable]), "present, not reachable"),
        (count(&[Verdict::NotLoaded]), "not loaded at runtime"),
        (count(&[Verdict::Unknown, Verdict::Pending]), "unknown"),
    ];
    let said: Vec<String> = others
        .iter()
        .filter(|(n, _)| *n > 0)
        .map(|(n, w)| format!("{n} {w}"))
        .collect();
    if !said.is_empty() {
        s.push_str(&format!(
            "- {}: {}.\n",
            if reachable.is_empty() {
                "All advisories"
            } else {
                "The others"
            },
            said.join(", ")
        ));
    }

    s.push_str("\n## Change\n\nThe bumps are in the table above.\n");
    let change = change.trim();
    if !change.is_empty() {
        s.push('\n');
        s.push_str(crate::truncate_str(change, 6_000));
        if change.len() > 6_000 {
            s.push_str("\n\n(The run's account is longer; shortened here.)");
        }
        s.push('\n');
    }
    s.push('\n');

    // What to check: the packages to look at first, then the rest by tier.
    let first: Vec<usize> = order
        .iter()
        .copied()
        .filter(|&i| shown_in_full(&unit.bumps[i], tiers[i], check))
        .collect();
    let shown: Vec<&Bump> = first
        .iter()
        .take(SHORT_SHOWN)
        .map(|&i| &unit.bumps[i])
        .collect();
    let intro =
        format!(
        "The packages to look at first: P0 and P1 fixes, and major versions whose release notes \
         list breaking changes, whose changed APIs this code uses, or whose notes weren't found. \
         {} of {} {} below{}{}",
        shown.len(),
        unit.bumps.len(),
        if shown.len() == 1 { "is" } else { "are" },
        if first.len() > shown.len() {
            format!(" ({} more need a look, listed after them)", first.len() - shown.len())
        } else {
            String::new()
        },
        if where_all.is_empty() {
            ".".to_string()
        } else {
            format!(". {where_all}")
        }
    );
    let mut rest = String::new();
    let later: Vec<usize> = order
        .iter()
        .copied()
        .filter(|i| !shown.iter().any(|b| std::ptr::eq(*b, &unit.bumps[*i])))
        .collect();
    if !later.is_empty() {
        rest.push_str(&format!(
            "<details><summary>The other {} packages, by tier</summary>\n\n",
            later.len()
        ));
        let mut groups: Vec<(String, Vec<usize>)> = vec![];
        let needs: Vec<usize> = later
            .iter()
            .copied()
            .filter(|i| first.contains(i))
            .collect();
        if !needs.is_empty() {
            groups.push(("Also need a look".into(), needs.clone()));
        }
        for t in Tier::ALL {
            let g: Vec<usize> = later
                .iter()
                .copied()
                .filter(|i| !needs.contains(i) && tiers[*i] == Some(t))
                .collect();
            if !g.is_empty() {
                groups.push((t.as_str().to_string(), g));
            }
        }
        let unset: Vec<usize> = later
            .iter()
            .copied()
            .filter(|i| !needs.contains(i) && tiers[*i].is_none())
            .collect();
        if !unset.is_empty() {
            groups.push(("Tier not set".into(), unset));
        }
        for (name, g) in groups {
            let majors = g.iter().filter(|&&i| unit.bumps[i].major).count();
            let names: Vec<String> = g
                .iter()
                .take(25)
                .map(|&i| {
                    let b = &unit.bumps[i];
                    format!("`{}` {}", b.package, version_cell(b, i, head))
                })
                .collect();
            rest.push_str(&format!(
                "- **{name}**: {} package{}{}: {}{}\n",
                g.len(),
                if g.len() == 1 { "" } else { "s" },
                if majors > 0 {
                    format!(", {majors} major")
                } else {
                    String::new()
                },
                names.join(", "),
                if g.len() > 25 {
                    format!(", and {} more", g.len() - 25)
                } else {
                    String::new()
                }
            ));
        }
        rest.push_str("\n</details>\n");
    }
    s.push_str(&crate::upgrade_notes::what_to_check_short(
        &shown, check, SHORT_CAP, &intro, &rest,
    ));
    s.push_str(&proof_and_closes(members, check, 25));
    s
}

fn verdict_words(v: Verdict) -> &'static str {
    match v {
        Verdict::Reachable => "Reachable",
        Verdict::NotReachable => "Present, not reachable",
        Verdict::NotLoaded => "Not loaded at runtime",
        Verdict::Unknown => "Not settled (reachability unknown)",
        Verdict::Pending => "Not settled (being checked)",
    }
}

/// One advisory's facts on one line: its ids, score, exploited, malware,
/// weaknesses and when it was published.
fn advisory_facts(f: &Finding, st: &FindingState) -> String {
    let a = &f.advisory;
    let mut facts = vec![a.ids.join(", ")];
    let sc = score(f, st);
    match a.cvss {
        Some(c) => facts.push(format!("CVSS {}", fmt_num(c))),
        None if sc > 0.0 => facts.push(format!("severity {}", severity_word(sc))),
        None => {}
    }
    if let Some(e) = a.epss {
        facts.push(format!("EPSS {}", fmt_num(e)));
    }
    if a.kev {
        facts.push(match &a.kev_due {
            Some(d) => format!(
                "on CISA's exploited list (due {})",
                d.get(..10).unwrap_or(d)
            ),
            None => "on CISA's exploited list".to_string(),
        });
    }
    if a.malware {
        facts.push("malicious package".into());
    }
    if !a.cwe.is_empty() {
        facts.push(a.cwe.join(", "));
    }
    if let Some(p) = &a.published_at {
        facts.push(format!("published {}", p.get(..10).unwrap_or(p)));
    }
    facts.join(" · ")
}

/// Proof (where CI stands, never a pass it didn't have), Closes (at most
/// `cap` alerts listed), the data's credit and the description's marker.
fn proof_and_closes(
    members: &[(&Finding, &FindingState)],
    check: &crate::upgrade_notes::WhatToCheck,
    cap: usize,
) -> String {
    let mut s = String::new();
    let ci = match check.ci.state.as_str() {
        "passing" => "CI passes on this pull request.".to_string(),
        "failing" => format!(
            "CI fails on this pull request ({}), so it stays a draft until that is fixed.",
            if check.ci.failing.is_empty() {
                "see its checks".to_string()
            } else {
                check
                    .ci
                    .failing
                    .iter()
                    .map(|c| format!("`{c}`"))
                    .collect::<Vec<_>>()
                    .join(", ")
            }
        ),
        _ => "CI runs on this pull request; it stays a draft until CI passes.".to_string(),
    };
    s.push_str(&format!("\n## Proof\n\n{ci} After it merges, the dependency list is read again and the advisory clears from Security.\n"));
    s.push_str("\n## Closes\n\n");
    let alerts: Vec<&AlertRef> = members
        .iter()
        .filter_map(|(f, _)| f.dependabot_alert.as_ref())
        .collect();
    for a in alerts.iter().take(cap) {
        s.push_str(&format!("- Dependabot alert [#{}]({})\n", a.number, a.url));
    }
    if alerts.len() > cap {
        s.push_str(&format!(
            "- and {} more Dependabot alerts\n",
            alerts.len() - cap
        ));
    }
    if alerts.is_empty() {
        s.push_str("- No Dependabot alert is open for these.\n");
    }
    s.push_str(&format!("\n{ATTRIBUTION}\n\n{MARKER}\n"));
    s
}

/// The description in full: every advisory, every affected path, every
/// piece of evidence and every package's notes.
fn full_body(
    unit: &FixUnit,
    members: &[(&Finding, &FindingState)],
    change: &str,
    check: &crate::upgrade_notes::WhatToCheck,
    head: Option<&crate::dep_head::HeadFacts>,
    headline: Option<&str>,
) -> String {
    let mut s = String::new();
    let top = members
        .iter()
        .filter_map(|(f, _)| f.tier)
        .min()
        .unwrap_or(Tier::P3);
    let due = members
        .iter()
        .filter_map(|(f, _)| parse_time(&f.due_at))
        .min()
        .map(|d| d.format("%b %-d").to_string());
    let what: Vec<String> = members
        .iter()
        .map(|(f, _)| {
            if f.advisory.title.is_empty() {
                format!("{} in {}", f.advisory.primary, f.package)
            } else {
                format!(
                    "{} in {}",
                    f.advisory.title.trim_end_matches('.'),
                    f.package
                )
            }
        })
        .collect();
    let when = format!(
        "{}{}",
        top.as_str(),
        due.map(|d| format!(", due {d}")).unwrap_or_default()
    );
    if unit.bundle {
        let advisories = primaries(members).len();
        match headline {
            Some(h) => s.push_str(&format!("## Summary\n\n{h} {when}.\n\n")),
            None => s.push_str(&format!(
                "## Summary\n\nFixes {advisories} advisor{} in {} package{}. {when}.\n\n",
                if advisories == 1 { "y" } else { "ies" },
                unit.bumps.len(),
                if unit.bumps.len() == 1 { "" } else { "s" },
            )),
        }
        s.push_str(&bump_table_at(unit, members, head));
    } else {
        match headline {
            // One fix: what it is for, then what the head resolves.
            Some(h) => s.push_str(&format!(
                "## Summary\n\nFor {}. {h} {when}.\n\n",
                what.join("; ")
            )),
            None => s.push_str(&format!(
                "## Summary\n\nFixes {}. {when}.\n\n",
                what.join("; ")
            )),
        }
        if let Some(h) = head {
            for (i, b) in unit.bumps.iter().enumerate() {
                s.push_str(&format!("- `{}` {}\n", b.package, h.version_cell(i)));
            }
            s.push('\n');
        }
    }
    s.push_str("## Advisory\n\n");
    for (f, st) in members {
        let a = &f.advisory;
        let mut facts = vec![a.ids.join(", ")];
        let sc = score(f, st);
        match a.cvss {
            Some(c) => facts.push(format!("CVSS {}", fmt_num(c))),
            None if sc > 0.0 => facts.push(format!("severity {}", severity_word(sc))),
            None => {}
        }
        if let Some(e) = a.epss {
            facts.push(format!("EPSS {}", fmt_num(e)));
        }
        if a.kev {
            facts.push(match &a.kev_due {
                Some(d) => format!(
                    "on CISA's exploited list (due {})",
                    d.get(..10).unwrap_or(d)
                ),
                None => "on CISA's exploited list".to_string(),
            });
        }
        if a.malware {
            facts.push("malicious package".into());
        }
        if !a.cwe.is_empty() {
            facts.push(a.cwe.join(", "));
        }
        if let Some(p) = &a.published_at {
            facts.push(format!("published {}", p.get(..10).unwrap_or(p)));
        }
        s.push_str(&format!("- {}\n", facts.join(" · ")));
        for u in a.urls.iter().take(3) {
            s.push_str(&format!("  - {u}\n"));
        }
    }
    s.push_str("\n## Affected\n\n");
    for (f, _) in members {
        let path = if f.path.is_empty() {
            f.package.clone()
        } else {
            f.path.join(" > ")
        };
        let scope = match f.scope {
            Scope::Runtime => "runtime",
            Scope::Dev => "development only",
            Scope::Unknown => "scope unknown",
        };
        let rel = match f.relation {
            Relation::Direct => "direct",
            Relation::Transitive => "transitive",
            Relation::Unknown => "relation unknown",
        };
        s.push_str(&format!(
            "- `{path}` {} in `{}`, {scope}, {rel}\n",
            f.version, f.manifest
        ));
    }
    s.push_str("\n## Reachability\n\n");
    for (f, _) in members {
        let v = match f.verdict {
            Verdict::Reachable => "Reachable",
            Verdict::NotReachable => "Present, not reachable",
            Verdict::NotLoaded => "Not loaded at runtime",
            Verdict::Unknown | Verdict::Pending => "Unknown",
        };
        match &f.evidence {
            Some(e) => {
                s.push_str(&format!(
                    "- {}: **{v}**. {}\n",
                    f.advisory.primary,
                    e.summary.trim()
                ));
                for l in e.lines.iter().take(8) {
                    s.push_str(&format!(
                        "  - `{}:{}` {}\n",
                        l.file,
                        l.line,
                        crate::truncate_str(l.text.trim(), 160)
                    ));
                }
                if !e.checked.is_empty() {
                    s.push_str(&format!(
                        "  - Checked: {} Confidence {}.\n",
                        e.checked.trim(),
                        e.confidence
                    ));
                }
            }
            None => s.push_str(&format!("- {}: **{v}**.\n", f.advisory.primary)),
        }
    }
    s.push_str("\n## Change\n\n");
    for b in &unit.bumps {
        s.push_str(&format!(
            "- `{}` {} to {}{}\n",
            b.package,
            b.from,
            b.to,
            if b.major { " (major version)" } else { "" }
        ));
    }
    let change = change.trim();
    if !change.is_empty() {
        s.push('\n');
        s.push_str(change);
        s.push('\n');
    }
    s.push('\n');
    s.push_str(&crate::upgrade_notes::what_to_check(&unit.bumps, check));
    let ci = match check.ci.state.as_str() {
        "passing" => "CI passes on this pull request.".to_string(),
        "failing" => format!(
            "CI fails on this pull request ({}), so it stays a draft until that is fixed.",
            if check.ci.failing.is_empty() {
                "see its checks".to_string()
            } else {
                check
                    .ci
                    .failing
                    .iter()
                    .map(|c| format!("`{c}`"))
                    .collect::<Vec<_>>()
                    .join(", ")
            }
        ),
        _ => "CI runs on this pull request; it stays a draft until CI passes.".to_string(),
    };
    s.push_str(&format!("\n## Proof\n\n{ci} After it merges, the dependency list is read again and the advisory clears from Security.\n"));
    s.push_str("\n## Closes\n\n");
    let mut closes = 0;
    for (f, _) in members {
        if let Some(a) = &f.dependabot_alert {
            s.push_str(&format!("- Dependabot alert [#{}]({})\n", a.number, a.url));
            closes += 1;
        }
    }
    if closes == 0 {
        s.push_str("- No Dependabot alert is open for these.\n");
    }
    s.push_str(&format!("\n{ATTRIBUTION}\n\n{MARKER}\n"));
    s
}

// ── Inventory ───────────────────────────────────────────────────────────

/// The manifest of a dependency read from the dependency graph's SBOM,
/// which doesn't say which lockfile it came from.
pub const SBOM_MANIFEST: &str = "sbom";

/// One dependency of a repository.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(default)]
pub struct Dep {
    /// OSV's ecosystem name (`npm`, `PyPI`, `Go`, `crates.io`, ...), or
    /// `docker` for a base image.
    pub ecosystem: String,
    pub name: String,
    pub version: String,
    pub manifest: String,
    pub scope: Scope,
    /// How the manifest pulls it in, from the direct dependency to this
    /// package (`["@aws-sdk/client-s3", "@aws-sdk/core", "fast-xml-parser"]`);
    /// one entry for a direct dependency, empty when not known.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub path: Vec<String>,
    /// The package that ships this copy inside its tarball (see
    /// [`LockCopy::bundled_in`]).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bundled_in: Option<String>,
}

/// OSV's ecosystem for a package URL type.
pub fn osv_ecosystem(purl_type: &str) -> Option<&'static str> {
    Some(match purl_type.to_ascii_lowercase().as_str() {
        "npm" => "npm",
        "pypi" => "PyPI",
        "golang" => "Go",
        "cargo" => "crates.io",
        "maven" => "Maven",
        "nuget" => "NuGet",
        "gem" => "RubyGems",
        "composer" => "Packagist",
        "hex" => "Hex",
        "pub" => "Pub",
        "githubactions" => "GitHub Actions",
        "swift" => "SwiftURL",
        _ => return None,
    })
}

/// GitHub's ecosystem names (Dependabot, advisories) as OSV's.
pub fn osv_ecosystem_of_github(e: &str) -> &str {
    match e.to_ascii_lowercase().as_str() {
        "npm" => "npm",
        "pip" | "pypi" => "PyPI",
        "go" => "Go",
        "rust" | "cargo" => "crates.io",
        "maven" => "Maven",
        "nuget" => "NuGet",
        "rubygems" => "RubyGems",
        "composer" => "Packagist",
        "erlang" | "hex" => "Hex",
        "pub" => "Pub",
        "actions" => "GitHub Actions",
        "swift" => "SwiftURL",
        _ => e,
    }
}

/// Package names compare as the ecosystem does (PyPI ignores case, `_` and `.`).
pub fn same_package(ecosystem: &str, a: &str, b: &str) -> bool {
    if ecosystem.eq_ignore_ascii_case("pypi") {
        let n = |s: &str| s.to_ascii_lowercase().replace(['_', '.'], "-");
        n(a) == n(b)
    } else {
        a.eq_ignore_ascii_case(b)
    }
}

/// Reads a package URL: (type, name, version). Maven names are
/// `group:artifact`, npm scopes keep their `@`.
pub fn parse_purl(purl: &str) -> Option<(String, String, String)> {
    let rest = purl.strip_prefix("pkg:")?;
    let rest = rest.split(['?', '#']).next()?;
    let (ty, rest) = rest.split_once('/')?;
    let (path, version) = match rest.rsplit_once('@') {
        Some((p, v)) if !p.is_empty() => (p, v),
        _ => (rest, ""),
    };
    let path = urlencoding::decode(path).ok()?.to_string();
    let version = urlencoding::decode(version).ok()?.to_string();
    let name = if ty.eq_ignore_ascii_case("maven") {
        path.replacen('/', ":", 1)
    } else {
        path
    };
    Some((ty.to_ascii_lowercase(), name, version))
}

/// Dependencies from GitHub's dependency graph SBOM (SPDX JSON, the
/// response of `GET /repos/{o}/{r}/dependency-graph/sbom`). The repository's
/// own package and anything without a version are left out.
pub fn deps_from_sbom(sbom: &Value) -> Vec<Dep> {
    inventory_from_sbom(sbom).0
}

/// Whether a version is one exact release (not a range, a branch or a
/// partial like `3`): OSV matches only those. npm needs all three parts.
pub fn exact_version(ecosystem: &str, v: &str) -> bool {
    if v.is_empty() || v.contains(['<', '>', '^', '~', '*', ' ', '|', '=']) {
        return false;
    }
    let v = v.strip_prefix('v').unwrap_or(v);
    if ecosystem == "npm" {
        let core = v.split(['-', '+']).next().unwrap_or("");
        let parts: Vec<&str> = core.split('.').collect();
        return parts.len() == 3
            && parts
                .iter()
                .all(|p| !p.is_empty() && p.chars().all(|c| c.is_ascii_digit()));
    }
    v.chars().next().is_some_and(|c| c.is_ascii_digit())
}

/// [`deps_from_sbom`], and how many packages were left out for having no
/// exact version (a range or a partial one, which OSV can't match).
pub fn inventory_from_sbom(sbom: &Value) -> (Vec<Dep>, usize) {
    let doc = if sbom["sbom"].is_object() {
        &sbom["sbom"]
    } else {
        sbom
    };
    let packages = doc["packages"].as_array();
    // The repository itself: what the document describes.
    let described: Vec<&str> = doc["documentDescribes"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .collect();
    let mut out: Vec<Dep> = vec![];
    let mut skipped = 0;
    for p in packages.into_iter().flatten() {
        if p["SPDXID"]
            .as_str()
            .is_some_and(|id| described.contains(&id))
        {
            continue;
        }
        let purl = p["externalRefs"]
            .as_array()
            .into_iter()
            .flatten()
            .find(|r| r["referenceType"].as_str() == Some("purl"))
            .and_then(|r| r["referenceLocator"].as_str());
        let Some((ty, name, version)) = purl.and_then(parse_purl) else {
            continue;
        };
        // `pkg:github/...` is the repository's own package, not an Action.
        if ty == "github" {
            continue;
        }
        let Some(eco) = osv_ecosystem(&ty) else {
            continue;
        };
        let version = if version.is_empty() {
            p["versionInfo"].as_str().unwrap_or("").to_string()
        } else {
            version
        };
        if !exact_version(eco, &version) {
            skipped += 1;
            continue;
        }
        let d = Dep {
            ecosystem: eco.to_string(),
            name,
            version,
            manifest: SBOM_MANIFEST.to_string(),
            scope: Scope::Unknown,
            path: vec![],
            bundled_in: None,
        };
        if !out.contains(&d) {
            out.push(d);
        }
    }
    (out, skipped)
}

/// The base images of a Dockerfile: each `FROM` that isn't `scratch` or an
/// earlier stage, as (image, tag or digest).
pub fn dockerfile_images(text: &str) -> Vec<(String, String)> {
    let mut stages: Vec<String> = vec![];
    let mut out = vec![];
    for line in text.lines() {
        let l = line.trim();
        let Some(rest) = l
            .strip_prefix("FROM ")
            .or_else(|| l.strip_prefix("from "))
            .or_else(|| l.strip_prefix("From "))
        else {
            continue;
        };
        let words: Vec<&str> = rest
            .split_whitespace()
            .filter(|w| !w.starts_with("--"))
            .collect();
        let Some(image) = words.first() else { continue };
        if let Some(pos) = words.iter().position(|w| w.eq_ignore_ascii_case("as")) {
            if let Some(name) = words.get(pos + 1) {
                stages.push(name.to_ascii_lowercase());
            }
        }
        let image = *image;
        if image.eq_ignore_ascii_case("scratch")
            || stages[..stages.len().saturating_sub(1)]
                .iter()
                .any(|s| s.eq_ignore_ascii_case(image))
            || image.contains('$')
        {
            continue;
        }
        let (name, tag) = if let Some((n, d)) = image.split_once('@') {
            (n.to_string(), d.to_string())
        } else {
            match image.rsplit_once(':') {
                Some((n, t)) if !t.contains('/') => (n.to_string(), t.to_string()),
                _ => (image.to_string(), "latest".to_string()),
            }
        };
        out.push((name, tag));
    }
    out
}

/// Whether a path is a Dockerfile.
pub fn is_dockerfile(path: &str) -> bool {
    let name = path.rsplit('/').next().unwrap_or(path).to_ascii_lowercase();
    name == "dockerfile" || name.starts_with("dockerfile.") || name.ends_with(".dockerfile")
}

/// Files whose change means the dependency list changed.
pub fn is_dependency_file(path: &str) -> bool {
    let name = path.rsplit('/').next().unwrap_or(path).to_ascii_lowercase();
    is_dockerfile(path)
        || matches!(
            name.as_str(),
            "package.json"
                | "package-lock.json"
                | "npm-shrinkwrap.json"
                | "pnpm-lock.yaml"
                | "yarn.lock"
                | "requirements.txt"
                | "poetry.lock"
                | "pyproject.toml"
                | "uv.lock"
                | "pipfile.lock"
                | "go.mod"
                | "go.sum"
                | "cargo.toml"
                | "cargo.lock"
                | "gemfile.lock"
                | "composer.lock"
                | "pom.xml"
                | "build.gradle"
                | "build.gradle.kts"
                | "gradle.lockfile"
                | "packages.lock.json"
                | "mix.lock"
                | "pubspec.lock"
        )
}

/// Scopes a lockfile records: npm's `package-lock.json` (v2 and v3 mark
/// `dev` and `devOptional`), as package name to scope.
pub fn npm_lock_scopes(lock: &Value) -> HashMap<String, Scope> {
    let mut out = HashMap::new();
    for (path, p) in lock["packages"].as_object().into_iter().flatten() {
        let Some(name) = path
            .rsplit("node_modules/")
            .next()
            .filter(|n| !n.is_empty())
        else {
            continue;
        };
        if path.is_empty() {
            continue;
        }
        let dev = p["dev"].as_bool() == Some(true) || p["devOptional"].as_bool() == Some(true);
        let scope = if dev { Scope::Dev } else { Scope::Runtime };
        // One runtime copy makes the package runtime.
        out.entry(name.to_string())
            .and_modify(|s| {
                if scope == Scope::Runtime {
                    *s = Scope::Runtime
                }
            })
            .or_insert(scope);
    }
    out
}

/// One installed copy of a package in a lockfile.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LockCopy {
    pub name: String,
    pub version: String,
    pub scope: Scope,
    /// From the direct dependency to this package (see [`Dep::path`]).
    pub path: Vec<String>,
    /// The package whose tarball ships this copy (npm marks it
    /// `inBundle`); None for a copy npm installs on its own.
    pub bundled_in: Option<String>,
}

/// The package name at an npm lockfile location
/// (`node_modules/a/node_modules/@s/b` is `@s/b`).
fn npm_location_name(loc: &str) -> Option<&str> {
    loc.rsplit_once("node_modules/")
        .map(|(_, n)| n)
        .filter(|n| !n.is_empty())
}

/// Where `name`, required from `from`, resolves in an npm lockfile: the
/// nearest `node_modules/<name>` up the tree, as Node looks it up.
pub(crate) fn npm_resolve<'a>(
    packages: &'a serde_json::Map<String, Value>,
    from: &str,
    name: &str,
) -> Option<&'a str> {
    let mut base = from.to_string();
    loop {
        let candidate = if base.is_empty() {
            format!("node_modules/{name}")
        } else {
            format!("{base}/node_modules/{name}")
        };
        if let Some((k, _)) = packages.get_key_value(&candidate) {
            return Some(k.as_str());
        }
        if base.is_empty() {
            return None;
        }
        // Up one package: drop the last `node_modules/<pkg>`.
        base = match base.rfind("/node_modules/") {
            Some(i) => base[..i].to_string(),
            None if base.starts_with("node_modules/") => String::new(),
            // A workspace folder: its parent is the root.
            None => String::new(),
        };
    }
}

/// The package that ships a lockfile location inside its own tarball:
/// the nearest package above it, when npm marks the copy `inBundle`.
fn npm_bundled_in(loc: &str, p: &Value) -> Option<String> {
    if p["inBundle"].as_bool() != Some(true) {
        return None;
    }
    let parent = &loc[..loc.rfind("/node_modules/")?];
    npm_location_name(parent).map(str::to_string)
}

/// Every installed copy in npm's `package-lock.json` (v2 and v3
/// `packages`), with its version, scope and the shortest path from a
/// direct dependency of the root (or of a workspace) to it.
pub fn npm_lock_copies(lock: &Value) -> Vec<LockCopy> {
    let Some(packages) = lock["packages"].as_object() else {
        return vec![];
    };
    // Breadth first from the root and the workspaces: the first path to a
    // location is a shortest one.
    let mut path_of: HashMap<&str, Vec<String>> = HashMap::new();
    let mut queue: std::collections::VecDeque<&str> = std::collections::VecDeque::new();
    for (loc, _) in packages.iter() {
        if npm_location_name(loc).is_none() {
            path_of.insert(loc.as_str(), vec![]);
            queue.push_back(loc.as_str());
        }
    }
    while let Some(loc) = queue.pop_front() {
        let here = path_of.get(loc).cloned().unwrap_or_default();
        let p = &packages[loc];
        for field in [
            "dependencies",
            "optionalDependencies",
            "peerDependencies",
            "devDependencies",
        ] {
            // A package's own devDependencies aren't installed; the root's are.
            if field == "devDependencies" && npm_location_name(loc).is_some() {
                continue;
            }
            for (dep, _) in p[field].as_object().into_iter().flatten() {
                let Some(target) = npm_resolve(packages, loc, dep) else {
                    continue;
                };
                if path_of.contains_key(target) {
                    continue;
                }
                let mut next = here.clone();
                next.push(dep.clone());
                path_of.insert(target, next);
                queue.push_back(target);
            }
        }
    }
    let mut out = vec![];
    for (loc, p) in packages.iter() {
        let Some(name) = npm_location_name(loc) else {
            continue;
        };
        // A linked workspace package is the repo's own code.
        if p["link"].as_bool() == Some(true) {
            continue;
        }
        let Some(version) = p["version"].as_str().filter(|v| !v.is_empty()) else {
            continue;
        };
        let dev = p["dev"].as_bool() == Some(true) || p["devOptional"].as_bool() == Some(true);
        let path = path_of.get(loc.as_str()).cloned().unwrap_or_else(|| {
            // Not reached from the root: what its location says.
            loc.split("node_modules/")
                .map(|s| s.trim_end_matches('/'))
                .filter(|s| !s.is_empty())
                .map(String::from)
                .collect()
        });
        out.push(LockCopy {
            name: name.to_string(),
            version: version.to_string(),
            scope: if dev { Scope::Dev } else { Scope::Runtime },
            path,
            bundled_in: npm_bundled_in(loc, p),
        });
    }
    out
}

/// Gives each npm dependency the lockfile that installs that exact version,
/// its scope there and how it is pulled in. A version installed by several
/// lockfiles becomes one dependency per lockfile (each is its own fix).
/// Returns how many dependencies it placed.
pub fn place_npm_copies(deps: &mut Vec<Dep>, manifest: &str, copies: &[LockCopy]) -> usize {
    let mut placed = 0;
    let mut extra: Vec<Dep> = vec![];
    for d in deps.iter_mut().filter(|d| d.ecosystem == "npm") {
        // Shortest path among this lockfile's copies of this version; a
        // runtime copy makes it runtime.
        let mut mine: Vec<&LockCopy> = copies
            .iter()
            .filter(|c| c.name == d.name && c.version == d.version)
            .collect();
        if mine.is_empty() {
            continue;
        }
        mine.sort_by_key(|c| c.path.len());
        let scope = if mine.iter().any(|c| c.scope == Scope::Runtime) {
            Scope::Runtime
        } else {
            Scope::Dev
        };
        let path = mine[0].path.clone();
        // Bundled only when every copy is: one npm installs itself takes an
        // override.
        let bundled_in = if mine.iter().all(|c| c.bundled_in.is_some()) {
            mine[0].bundled_in.clone()
        } else {
            None
        };
        if d.manifest == SBOM_MANIFEST || d.manifest == manifest {
            d.manifest = manifest.to_string();
            d.scope = scope;
            d.path = path;
            d.bundled_in = bundled_in;
        } else {
            extra.push(Dep {
                manifest: manifest.to_string(),
                scope,
                path,
                bundled_in,
                ..d.clone()
            });
        }
        placed += 1;
    }
    for e in extra {
        if !deps.contains(&e) {
            deps.push(e);
        }
    }
    placed
}

/// The package that brings a transitive dependency in: the direct
/// dependency at the head of its path. None for a direct one.
pub fn direct_parent(path: &[String]) -> Option<&str> {
    (path.len() > 1).then(|| path[0].as_str())
}

/// Scopes from `poetry.lock` (`category = "dev"` on older lockfiles).
pub fn poetry_lock_scopes(text: &str) -> HashMap<String, Scope> {
    let mut out = HashMap::new();
    let mut name: Option<String> = None;
    for line in text.lines() {
        let l = line.trim();
        if l == "[[package]]" {
            name = None;
        } else if let Some(v) = l.strip_prefix("name = ") {
            name = Some(v.trim_matches('"').to_ascii_lowercase());
        } else if let Some(v) = l.strip_prefix("category = ") {
            if let Some(n) = &name {
                let s = if v.trim_matches('"') == "dev" {
                    Scope::Dev
                } else {
                    Scope::Runtime
                };
                out.insert(n.clone(), s);
            }
        }
    }
    out
}

// ── Source parsers ──────────────────────────────────────────────────────

fn strings(v: &Value) -> Vec<String> {
    v.as_array()
        .into_iter()
        .flatten()
        .filter_map(|s| s.as_str().map(String::from))
        .collect()
}

fn cvss_of(adv: &Value) -> (Option<f64>, Option<String>) {
    let sev = &adv["cvss_severities"];
    for k in ["cvss_v4", "cvss_v3"] {
        if let Some(s) = sev[k]["score"].as_f64().filter(|s| *s > 0.0) {
            return (Some(s), sev[k]["vector_string"].as_str().map(String::from));
        }
    }
    match adv["cvss"]["score"].as_f64().filter(|s| *s > 0.0) {
        Some(s) => (
            Some(s),
            adv["cvss"]["vector_string"].as_str().map(String::from),
        ),
        None => (None, None),
    }
}

/// A GitHub advisory (the Dependabot alert's `security_advisory`, the
/// global advisories API, or the `security_advisory` webhook) as a record,
/// for one package.
pub fn advisory_from_github(adv: &Value, package: Option<&str>, source: &str) -> AdvisoryRecord {
    let mut ids: Vec<String> = vec![];
    for k in ["ghsa_id", "cve_id"] {
        if let Some(s) = adv[k].as_str().filter(|s| !s.is_empty()) {
            ids.push(s.to_string());
        }
    }
    for i in adv["identifiers"].as_array().into_iter().flatten() {
        if let Some(v) = i["value"].as_str() {
            ids.push(v.to_string());
        }
    }
    let (cvss, vector) = cvss_of(adv);
    let mut ranges = vec![];
    let mut fixed = vec![];
    let mut symbols = vec![];
    for v in adv["vulnerabilities"].as_array().into_iter().flatten() {
        let name = v["package"]["name"].as_str().unwrap_or("");
        if package.is_some_and(|p| !p.eq_ignore_ascii_case(name)) {
            continue;
        }
        if let Some(r) = v["vulnerable_version_range"].as_str() {
            ranges.push(r.to_string());
        }
        let fp = &v["first_patched_version"];
        if let Some(f) = fp.as_str().or_else(|| fp["identifier"].as_str()) {
            fixed.push(f.to_string());
        }
        symbols.extend(strings(&v["vulnerable_functions"]));
    }
    let cwe = adv["cwes"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|c| c["cwe_id"].as_str().map(String::from))
        .collect();
    let mut urls: Vec<String> = vec![];
    if let Some(u) = adv["html_url"].as_str() {
        urls.push(u.to_string());
    }
    for r in adv["references"].as_array().into_iter().flatten() {
        if let Some(u) = r.as_str().or_else(|| r["url"].as_str()) {
            urls.push(u.to_string());
        }
    }
    urls.truncate(10);
    AdvisoryRecord {
        ids,
        title: adv["summary"].as_str().unwrap_or("").to_string(),
        summary: crate::truncate_str(adv["description"].as_str().unwrap_or(""), 2000).to_string(),
        cvss,
        cvss_vector: vector,
        severity: adv["severity"].as_str().map(String::from),
        epss: adv["epss"]["percentage"]
            .as_f64()
            .or_else(|| adv["epss"][0]["percentage"].as_f64()),
        epss_percentile: adv["epss"]["percentile"]
            .as_f64()
            .or_else(|| adv["epss"][0]["percentile"].as_f64()),
        malware: adv["type"].as_str() == Some("malware")
            || adv["classification"]
                .as_str()
                .is_some_and(|c| c.eq_ignore_ascii_case("malware")),
        cwe,
        published_at: adv["published_at"].as_str().map(String::from),
        urls,
        source: source.to_string(),
        withdrawn: adv["withdrawn_at"].as_str().is_some_and(|s| !s.is_empty()),
        ranges,
        fixed,
        symbols,
    }
}

/// A Dependabot alert (webhook `alert` or the alerts API) as an observation.
/// `Advisory::source` of a repository's own security advisory.
pub const REPOSITORY_ADVISORY: &str = "repository_advisory";
/// The ecosystem of a finding in the repository's own code (no dependency
/// list names it, so the inventory never calls it fixed).
pub const OWN_CODE: &str = "repository";
/// The manifest of a finding in the repository's own code.
pub const OWN_CODE_MANIFEST: &str = "(this repository's code)";

/// How the repositories' own advisories were last read (the team state's
/// `repository_advisories`), for the Security page: `ok`, `no_permission`,
/// `error` or `unread`, and when CoderHelm can't read them, a sentence saying
/// so and how to add the permission.
pub fn repo_advisories_source(state: &str) -> Value {
    let state = match state {
        "ok" | "no_permission" | "error" => state,
        _ => "unread",
    };
    json!({
        "state": state,
        "note": (state == "no_permission").then(|| crate::github_grants::limit_note(
            "repository_advisories",
            "Your repositories' own advisories and private vulnerability reports aren't read",
        )),
    })
}

/// The repository's own advisories (`GET /repos/{o}/{r}/security-advisories`,
/// the `repository_advisories` permission).
pub fn repo_advisories_path(repo: &str) -> String {
    format!("/repos/{repo}/security-advisories?per_page=100&sort=updated")
}

/// A repository's own security advisory as an observation: a flaw in its
/// own code, not a dependency. One still in `triage` (a private
/// vulnerability report) or `draft` is a private report; `closed` or
/// withdrawn is withdrawn. Its vulnerable functions are what triage looks
/// for in the code.
pub fn observation_from_repo_advisory(repo: &str, adv: &Value) -> Option<Observation> {
    let state = adv["state"].as_str().unwrap_or("");
    let mut a = advisory_from_github(adv, None, REPOSITORY_ADVISORY);
    if a.ids.is_empty() {
        return None;
    }
    a.withdrawn |= state == "closed" || adv["withdrawn_at"].is_string();
    if a.severity.is_none() {
        a.severity = adv["severity"].as_str().map(String::from);
    }
    let name = repo.rsplit('/').next().unwrap_or(repo);
    let private = matches!(state, "triage" | "draft");
    Some(Observation {
        repo: repo.to_string(),
        manifest: OWN_CODE_MANIFEST.to_string(),
        ecosystem: OWN_CODE.to_string(),
        package: name.to_string(),
        version: String::new(),
        advisory: a,
        private_report: private,
        ..Default::default()
    })
}

pub fn observation_from_alert(repo: &str, alert: &Value) -> Option<Observation> {
    let dep = &alert["dependency"];
    let pkg = dep["package"]["name"]
        .as_str()
        .or_else(|| alert["security_vulnerability"]["package"]["name"].as_str())?;
    let eco = dep["package"]["ecosystem"]
        .as_str()
        .or_else(|| alert["security_vulnerability"]["package"]["ecosystem"].as_str())
        .unwrap_or("");
    let mut adv = advisory_from_github(&alert["security_advisory"], Some(pkg), "dependabot");
    let vuln = &alert["security_vulnerability"];
    if let Some(r) = vuln["vulnerable_version_range"].as_str() {
        if !adv.ranges.iter().any(|x| x == r) {
            adv.ranges.push(r.to_string());
        }
    }
    if let Some(f) = vuln["first_patched_version"]["identifier"].as_str() {
        if !adv.fixed.iter().any(|x| x == f) {
            adv.fixed.push(f.to_string());
        }
    }
    if adv.severity.is_none() {
        adv.severity = vuln["severity"].as_str().map(String::from);
    }
    let scope = match dep["scope"].as_str() {
        Some("runtime") => Scope::Runtime,
        Some("development") => Scope::Dev,
        _ => Scope::Unknown,
    };
    let relation = match dep["relationship"].as_str() {
        Some("direct") => Relation::Direct,
        Some("transitive") => Relation::Transitive,
        _ => Relation::Unknown,
    };
    let state = alert["state"].as_str().map(String::from);
    let dismissed = (state.as_deref() == Some("dismissed")).then(|| Dismissed {
        by: alert["dismissed_by"]["login"]
            .as_str()
            .unwrap_or("GitHub")
            .to_string(),
        reason: format!(
            "{}{}",
            alert["dismissed_reason"]
                .as_str()
                .unwrap_or("dismissed on GitHub"),
            alert["dismissed_comment"]
                .as_str()
                .filter(|c| !c.is_empty())
                .map(|c| format!(": {c}"))
                .unwrap_or_default()
        ),
        until: None,
        at: alert["dismissed_at"].as_str().unwrap_or("").to_string(),
    });
    Some(Observation {
        repo: repo.to_string(),
        manifest: dep["manifest_path"]
            .as_str()
            .unwrap_or(SBOM_MANIFEST)
            .to_string(),
        ecosystem: osv_ecosystem_of_github(eco).to_string(),
        package: pkg.to_string(),
        // The alert doesn't carry the installed version; the inventory does.
        version: String::new(),
        advisory: adv,
        scope,
        relation,
        path: vec![],
        alert: alert["number"].as_u64().map(|n| AlertRef {
            number: n,
            url: alert["html_url"].as_str().unwrap_or("").to_string(),
        }),
        alert_state: state,
        alert_dismissed: dismissed,
        private_report: false,
        next_build: None,
        bundled_in: None,
    })
}

/// Whether an OSV `affected` entry's ranges or versions cover `version`.
pub fn osv_affects(affected: &Value, version: &str) -> bool {
    use std::cmp::Ordering::*;
    if strings(&affected["versions"]).iter().any(|v| v == version) {
        return true;
    }
    for r in affected["ranges"].as_array().into_iter().flatten() {
        let ty = r["type"].as_str().unwrap_or("");
        if ty != "SEMVER" && ty != "ECOSYSTEM" {
            continue;
        }
        let mut events: Vec<(String, String)> = r["events"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|e| {
                let (k, v) = e.as_object()?.iter().next()?;
                Some((k.clone(), v.as_str()?.to_string()))
            })
            .collect();
        events.sort_by(|a, b| {
            if a.1 == "0" {
                return Less;
            }
            if b.1 == "0" {
                return Greater;
            }
            compare_versions(&a.1, &b.1)
        });
        let mut inside = false;
        for (kind, v) in &events {
            let c = if v == "0" {
                Greater
            } else {
                compare_versions(version, v)
            };
            match kind.as_str() {
                "introduced" if c != Less => inside = true,
                "fixed" if c != Less => inside = false,
                "last_affected" if c == Greater => inside = false,
                _ => {}
            }
        }
        if inside {
            return true;
        }
    }
    false
}

/// An OSV record as an advisory record for one package (ecosystem and
/// name), when the record names it. Chainguard and Wolfi records are left
/// out (their license isn't for commercial use).
pub fn advisory_from_osv(v: &Value, ecosystem: &str, package: &str) -> Option<AdvisoryRecord> {
    let id = v["id"].as_str()?;
    if id.starts_with("CGA-") || id.to_ascii_lowercase().contains("wolfi") {
        return None;
    }
    let mut ranges_fixed = vec![];
    let mut symbols = vec![];
    let mut any = false;
    for a in v["affected"].as_array().into_iter().flatten() {
        let e = a["package"]["ecosystem"].as_str().unwrap_or("");
        let n = a["package"]["name"].as_str().unwrap_or("");
        let e_base = e.split(':').next().unwrap_or(e);
        if !e_base.eq_ignore_ascii_case(ecosystem) || !same_package(ecosystem, n, package) {
            continue;
        }
        any = true;
        for r in a["ranges"].as_array().into_iter().flatten() {
            // A `GIT` range's events are commit hashes, never a release: a
            // hash read as a version made a bump's target unreadable, and
            // hid the release that patches the installed version line.
            let ty = r["type"].as_str().unwrap_or("");
            if ty != "SEMVER" && ty != "ECOSYSTEM" {
                continue;
            }
            for ev in r["events"].as_array().into_iter().flatten() {
                if let Some(f) = ev["fixed"].as_str() {
                    ranges_fixed.push(f.to_string());
                }
            }
        }
        for imp in a["ecosystem_specific"]["imports"]
            .as_array()
            .into_iter()
            .flatten()
        {
            symbols.extend(strings(&imp["symbols"]));
        }
        symbols.extend(strings(&a["ecosystem_specific"]["affects"]["functions"]));
        symbols.extend(strings(&a["database_specific"]["vulnerable_functions"]));
    }
    if !any {
        return None;
    }
    let mut ids = vec![id.to_string()];
    ids.extend(strings(&v["aliases"]));
    let mut cvss_vector = None;
    for s in v["severity"].as_array().into_iter().flatten() {
        if s["type"].as_str().is_some_and(|t| t.starts_with("CVSS")) {
            cvss_vector = s["score"].as_str().map(String::from);
        }
    }
    let severity = v["database_specific"]["severity"]
        .as_str()
        .map(String::from);
    let cwe = strings(&v["database_specific"]["cwe_ids"]);
    let urls = v["references"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|r| r["url"].as_str().map(String::from))
        .take(10)
        .collect();
    Some(AdvisoryRecord {
        ids,
        title: v["summary"].as_str().unwrap_or("").to_string(),
        summary: crate::truncate_str(v["details"].as_str().unwrap_or(""), 2000).to_string(),
        cvss: None,
        cvss_vector,
        severity,
        malware: id.starts_with("MAL-"),
        cwe,
        published_at: v["published"].as_str().map(String::from),
        urls,
        source: "osv".into(),
        withdrawn: v["withdrawn"].as_str().is_some_and(|s| !s.is_empty()),
        fixed: ranges_fixed,
        symbols,
        ..Default::default()
    })
}

/// The CISA list as CVE id to due date (`YYYY-MM-DD`).
pub fn kev_map(feed: &Value) -> BTreeMap<String, String> {
    feed["vulnerabilities"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|v| {
            Some((
                v["cveID"].as_str()?.to_ascii_uppercase(),
                v["dueDate"].as_str().unwrap_or("").to_string(),
            ))
        })
        .collect()
}

/// FIRST's EPSS answer as CVE id to (score, percentile).
pub fn epss_map(resp: &Value) -> HashMap<String, (f64, f64)> {
    let num = |v: &Value| {
        v.as_f64()
            .or_else(|| v.as_str().and_then(|s| s.parse().ok()))
    };
    resp["data"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|d| {
            Some((
                d["cve"].as_str()?.to_ascii_uppercase(),
                (num(&d["epss"])?, num(&d["percentile"]).unwrap_or(0.0)),
            ))
        })
        .collect()
}

/// EPSS query strings of at most 2,000 characters of CVE ids each.
pub fn epss_batches(cves: &[String]) -> Vec<String> {
    let mut out: Vec<String> = vec![];
    let mut cur = String::new();
    for c in cves {
        if !cur.is_empty() && cur.len() + c.len() + 1 > 1900 {
            out.push(std::mem::take(&mut cur));
        }
        if !cur.is_empty() {
            cur.push(',');
        }
        cur.push_str(c);
    }
    if !cur.is_empty() {
        out.push(cur);
    }
    out
}

/// Applies the CISA list to a finding; whether it changed.
pub fn apply_kev(f: &mut Finding, kev: &BTreeMap<String, String>) -> bool {
    let hit = f
        .advisory
        .ids
        .iter()
        .find_map(|i| kev.get(&i.to_ascii_uppercase()));
    let (now_kev, due) = match hit {
        Some(d) => (true, (!d.is_empty()).then(|| d.clone())),
        None => (false, None),
    };
    let changed = now_kev != f.advisory.kev || due != f.advisory.kev_due;
    f.advisory.kev = now_kev;
    f.advisory.kev_due = due;
    changed
}

/// Matches a GitHub advisory against a repository's dependencies.
pub fn match_github_advisory(repo: &str, adv: &Value, deps: &[Dep]) -> Vec<Observation> {
    let mut out = vec![];
    for v in adv["vulnerabilities"].as_array().into_iter().flatten() {
        let eco = osv_ecosystem_of_github(v["package"]["ecosystem"].as_str().unwrap_or(""));
        let name = v["package"]["name"].as_str().unwrap_or("");
        let range = v["vulnerable_version_range"].as_str().unwrap_or("");
        for d in deps {
            if !d.ecosystem.eq_ignore_ascii_case(eco) || !same_package(eco, &d.name, name) {
                continue;
            }
            if !in_range(&d.version, range) {
                continue;
            }
            out.push(Observation {
                repo: repo.to_string(),
                manifest: d.manifest.clone(),
                ecosystem: d.ecosystem.clone(),
                package: d.name.clone(),
                version: d.version.clone(),
                advisory: advisory_from_github(adv, Some(name), "github_advisory"),
                scope: d.scope,
                ..Default::default()
            });
        }
    }
    out
}

/// The OSV `querybatch` body for a repository's dependencies.
pub fn osv_queries(deps: &[Dep]) -> Vec<Value> {
    deps.iter()
        .filter(|d| d.ecosystem != "docker" && d.ecosystem != crate::runtime_vuln::ECOSYSTEM)
        .map(|d| json!({"package": {"name": d.name, "ecosystem": d.ecosystem}, "version": d.version}))
        .collect()
}

/// Whether the repository's dependency list shows the finding fixed: the
/// package is gone, or every copy of it is at or past the fixed version.
pub fn fixed_by_inventory(f: &Finding, deps: &[Dep]) -> bool {
    // Only a list that has the ecosystem at all can say a package is gone
    // (a repository whose dependency graph is off lists only base images).
    if f.ecosystem.is_empty()
        || !deps
            .iter()
            .any(|d| d.ecosystem.eq_ignore_ascii_case(&f.ecosystem))
    {
        return false;
    }
    // This finding's version line only: a copy on another line is its own
    // finding. Its own manifest's copies when it has any; else every copy
    // on the line (a finding named for the wrong lockfile before locations
    // were read per version is never closed while its copy is still there).
    let on_line: Vec<&Dep> = deps
        .iter()
        .filter(|d| {
            d.ecosystem.eq_ignore_ascii_case(&f.ecosystem)
                && same_package(&f.ecosystem, &d.name, &f.package)
                && same_line(&d.version, &f.version)
        })
        .collect();
    let own: Vec<&Dep> = on_line
        .iter()
        .copied()
        .filter(|d| same_manifest(&d.manifest, &f.manifest))
        .collect();
    let copies = if own.is_empty() { on_line } else { own };
    match (&f.fixed_version, copies.is_empty()) {
        (_, true) => true,
        (Some(to), false) => copies
            .iter()
            .all(|d| compare_versions(&d.version, to) != std::cmp::Ordering::Less),
        (None, false) => false,
    }
}

/// The installed version of a package, from the dependency list (the
/// manifest's copy when there is one).
pub fn installed_version(
    deps: &[Dep],
    ecosystem: &str,
    package: &str,
    manifest: &str,
) -> Option<String> {
    let copies: Vec<&Dep> = deps
        .iter()
        .filter(|d| {
            d.ecosystem.eq_ignore_ascii_case(ecosystem) && same_package(ecosystem, &d.name, package)
        })
        .collect();
    copies
        .iter()
        .find(|d| d.manifest == manifest)
        .or_else(|| {
            copies
                .iter()
                .min_by(|a, b| compare_versions(&a.version, &b.version))
        })
        .map(|d| d.version.clone())
}

/// The index of teams with settings: a member is the settings record's own
/// partition key.
pub fn index_spec() -> crate::settings_index::Spec<'static> {
    fn member_of(item: &crate::settings_index::Item) -> Option<String> {
        let sk = item.get("sk")?.as_s().ok()?;
        if sk != CONFIG_SK {
            return None;
        }
        let pk = item.get("pk")?.as_s().ok()?;
        (!pk.is_empty() && !pk.starts_with("INDEX#")).then(|| pk.clone())
    }
    crate::settings_index::Spec {
        name: INDEX_NAME,
        filter: "sk = :sk",
        values: vec![(
            ":sk",
            aws_sdk_dynamodb::types::AttributeValue::S(CONFIG_SK.to_string()),
        )],
        member_of,
    }
}

// ── Groups: one fix, one row ───────────────────────────────────────────

/// The findings one package bump fixes: a repository's package at one
/// version, with every advisory it clears.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Group {
    pub key: String,
    pub repo: String,
    pub ecosystem: String,
    pub package: String,
    pub version: String,
    /// The version that clears every advisory in the group (the highest any
    /// of them needs), when each has one.
    pub fixed_version: Option<String>,
    /// How many advisories have no fix yet: no fixed version, and no next
    /// build that takes one.
    pub no_fix: usize,
    /// Every open advisory is fixed on the next build: the newest build a
    /// rebuild or redeploy takes (`fixed_version` is then an optional pin).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_build: Option<String>,
    /// The worst member's tier and the soonest due date.
    pub tier: Option<Tier>,
    pub tier_provisional: bool,
    pub due_at: String,
    /// The group's state: the most active member's.
    pub status: Status,
    pub verdict: Verdict,
    pub scope: Scope,
    pub kev: bool,
    pub malware: bool,
    pub epss: Option<f64>,
    pub manifests: Vec<String>,
    /// The open pull request a member is in; otherwise the last one (merged,
    /// or closed unmerged with who closed it and when).
    pub pr: Option<PrRef>,
    /// The fix run working on a member (`fixing`) or behind its open pull
    /// request, so the dashboard can link to it.
    pub ticket: Option<String>,
    pub finding_ids: Vec<String>,
    pub advisories: Vec<GroupAdvisory>,
}

/// One advisory in a group, for the expanded row.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct GroupAdvisory {
    pub finding_id: String,
    pub primary: String,
    pub ids: Vec<String>,
    pub title: String,
    pub tier: Option<Tier>,
    pub fixed_version: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_build: Option<String>,
    pub status: Status,
}

/// The key of a finding's group: repository, ecosystem, package, version.
pub fn group_key(f: &Finding) -> String {
    format!(
        "{}|{}|{}|{}",
        f.repo.to_ascii_lowercase(),
        f.ecosystem.to_ascii_lowercase(),
        if f.ecosystem.eq_ignore_ascii_case("pypi") {
            f.package.to_ascii_lowercase().replace(['_', '.'], "-")
        } else {
            f.package.to_ascii_lowercase()
        },
        f.version
    )
}

fn status_rank(s: Status) -> u8 {
    match s {
        Status::PrOpen => 0,
        Status::Fixing => 1,
        Status::Open => 2,
        Status::NoFix => 3,
        Status::Fixed => 4,
        Status::Dismissed => 5,
        Status::Withdrawn => 6,
    }
}

fn verdict_rank(v: Verdict) -> u8 {
    match v {
        Verdict::Reachable => 0,
        Verdict::Pending => 1,
        Verdict::Unknown => 2,
        Verdict::NotReachable => 3,
        Verdict::NotLoaded => 4,
    }
}

/// The findings as groups, the worst first (tier, then due date, then
/// package). Open members decide an open group's tier and due date.
pub fn groups(findings: &[(Finding, FindingState)]) -> Vec<Group> {
    let mut by: BTreeMap<String, Vec<&Finding>> = BTreeMap::new();
    let mut tickets: BTreeMap<String, String> = BTreeMap::new();
    for (f, st) in findings {
        let key = group_key(f);
        if let (Status::Fixing | Status::PrOpen, Some(t)) = (f.status, &st.ticket) {
            tickets.entry(key.clone()).or_insert_with(|| t.clone());
        }
        by.entry(key).or_default().push(f);
    }
    let mut out: Vec<Group> = by
        .into_iter()
        .map(|(key, members)| {
            let ticket = tickets.get(&key).cloned();
            let status = members
                .iter()
                .map(|f| f.status)
                .min_by_key(|s| status_rank(*s))
                .unwrap_or(Status::Open);
            let live: Vec<&&Finding> = members
                .iter()
                .filter(|f| f.status.is_open() == status.is_open())
                .collect();
            let tier = live.iter().filter_map(|f| f.tier).min();
            let due_at = live
                .iter()
                .filter_map(|f| parse_time(&f.due_at).map(|d| (d, f.due_at.clone())))
                .min_by_key(|(d, _)| *d)
                .map(|(_, s)| s)
                .unwrap_or_default();
            let fixes: Vec<Option<&String>> =
                live.iter().map(|f| f.fixed_version.as_ref()).collect();
            let no_fix = live
                .iter()
                .filter(|f| f.fixed_version.is_none() && f.next_build.is_none())
                .count();
            let next_build = if !live.is_empty() && live.iter().all(|f| f.next_build.is_some()) {
                live.iter()
                    .filter_map(|f| f.next_build.as_ref())
                    .max_by(|a, b| crate::runtime_vuln::java_cmp(a, b))
                    .cloned()
            } else {
                None
            };
            let fixed_version = fixes
                .iter()
                .flatten()
                .max_by(|a, b| compare_versions(a, b))
                .map(|s| (*s).clone());
            let first = members[0];
            let mut manifests: Vec<String> = members.iter().map(|f| f.manifest.clone()).collect();
            manifests.sort();
            manifests.dedup();
            let mut advisories: Vec<GroupAdvisory> = members
                .iter()
                .map(|f| GroupAdvisory {
                    finding_id: f.id.clone(),
                    primary: f.advisory.primary.clone(),
                    ids: f.advisory.ids.clone(),
                    title: f.advisory.title.clone(),
                    tier: f.tier,
                    fixed_version: f.fixed_version.clone(),
                    next_build: f.next_build.clone(),
                    status: f.status,
                })
                .collect();
            advisories.sort_by(|a, b| (a.tier, &a.primary).cmp(&(b.tier, &b.primary)));
            Group {
                key,
                repo: first.repo.clone(),
                ecosystem: first.ecosystem.clone(),
                package: first.package.clone(),
                version: first.version.clone(),
                fixed_version,
                no_fix,
                next_build,
                tier,
                tier_provisional: live
                    .iter()
                    .filter(|f| f.tier == tier)
                    .all(|f| f.tier_provisional),
                due_at,
                status,
                verdict: live
                    .iter()
                    .map(|f| f.verdict)
                    .min_by_key(|v| verdict_rank(*v))
                    .unwrap_or(Verdict::Pending),
                scope: first.scope,
                kev: live.iter().any(|f| f.advisory.kev),
                malware: live.iter().any(|f| f.advisory.malware),
                epss: live
                    .iter()
                    .filter_map(|f| f.advisory.epss)
                    .max_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal)),
                manifests,
                pr: members
                    .iter()
                    .filter_map(|f| f.pr.as_ref())
                    .find(|p| p.state == "open")
                    .or_else(|| members.iter().find_map(|f| f.pr.as_ref()))
                    .cloned(),
                ticket,
                finding_ids: members.iter().map(|f| f.id.clone()).collect(),
                advisories,
            }
        })
        .collect();
    out.sort_by(|a, b| {
        (a.tier.unwrap_or(Tier::P3), &a.due_at, &a.package).cmp(&(
            b.tier.unwrap_or(Tier::P3),
            &b.due_at,
            &b.package,
        ))
    });
    out
}

// ── Inventory status ────────────────────────────────────────────────────

/// What reading a repository's dependency list said, in plain words.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(default)]
pub struct InventoryStatus {
    /// `ok`, `graph_off`, `error`.
    pub state: String,
    pub reason: String,
}

/// A failed dependency-graph SBOM read, as a state and a reason with the fix.
pub fn sbom_failure(code: u16, body: &Value) -> InventoryStatus {
    let msg = body["message"].as_str().unwrap_or("").to_string();
    let lower = msg.to_ascii_lowercase();
    if code == 404 || lower.contains("not enabled") || lower.contains("disabled") {
        return InventoryStatus {
            state: "graph_off".into(),
            reason: "GitHub's dependency graph is off for this repo; turn it on in the repo's Settings, Code security.".into(),
        };
    }
    if code == 403 {
        return InventoryStatus {
            state: "error".into(),
            reason: format!("GitHub refused the dependency list (403{}); the app needs Contents: read on this repo.", if msg.is_empty() { String::new() } else { format!(": {msg}") }),
        };
    }
    InventoryStatus {
        state: "error".into(),
        reason: format!(
            "GitHub couldn't build the dependency list ({code}{}); it is tried again on the next check.",
            if msg.is_empty() { String::new() } else { format!(": {msg}") }
        ),
    }
}

/// Packages per ecosystem in a dependency list.
pub fn ecosystems(deps: &[Dep]) -> BTreeMap<String, usize> {
    let mut out = BTreeMap::new();
    for d in deps {
        *out.entry(d.ecosystem.clone()).or_insert(0) += 1;
    }
    out
}

// ── Dependabot access ───────────────────────────────────────────────────

/// What reading a repository's Dependabot alerts said: `on`, `off` (turned
/// off for the repo), `not_accepted` (the app asks for it, the installation
/// hasn't accepted it yet), `no_permission` (the app doesn't have it), or
/// `error`; with a reason and its fix in plain words.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(default)]
pub struct DependabotAccess {
    pub state: String,
    pub reason: String,
}

/// Classifies an answer of `GET /repos/{o}/{r}/dependabot/alerts`.
/// `token_has`: whether the token carries Dependabot alerts (None: unknown).
/// `installation_lacks`: the installation is known not to have granted it.
pub fn dependabot_access(
    code: u16,
    body: &Value,
    token_has: Option<bool>,
    installation_lacks: bool,
) -> DependabotAccess {
    let msg = body["message"].as_str().unwrap_or("").to_ascii_lowercase();
    let a = |state: &str, reason: &str| DependabotAccess {
        state: state.into(),
        reason: reason.into(),
    };
    match code {
        200..=299 => a("on", ""),
        403 | 404 if msg.contains("disabled") || msg.contains("not enabled") => a(
            "off",
            "Dependabot alerts are turned off for this repo; turn them on in the repo's Settings, Code security.",
        ),
        403 | 404 if installation_lacks || token_has == Some(false) => a(
            "not_accepted",
            "The GitHub App asks for Dependabot alerts: read, but the organization hasn't accepted it yet; an owner accepts it in the organization's Settings, GitHub Apps, then Review request.",
        ),
        403 if msg.contains("not accessible by integration") => a(
            "no_permission",
            "The GitHub App doesn't have Dependabot alerts: read; add it on the app's Permissions and events page, then accept it on the installation.",
        ),
        403 => a(
            "no_permission",
            "GitHub refused Dependabot's alerts for this repo; the app needs Dependabot alerts: read.",
        ),
        404 => a(
            "off",
            "GitHub didn't find Dependabot alerts for this repo; turn on the dependency graph and Dependabot alerts in the repo's Settings, Code security.",
        ),
        _ => {
            let said = body["message"].as_str().unwrap_or("").trim();
            let said = if said.is_empty() {
                String::new()
            } else {
                format!(": {said}")
            };
            let reason = if code >= 500 {
                format!("GitHub returned a server error ({code}{said}) for Dependabot's alerts; it is tried again on the next check.")
            } else {
                format!("GitHub turned down the request for Dependabot's alerts ({code}{said}); it is tried again on the next check.")
            };
            DependabotAccess {
                state: "error".into(),
                reason,
            }
        }
    }
}

/// Why a request for Dependabot's alerts got no answer from GitHub at all.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DependabotUnreached {
    /// The installation token couldn't be had (CoderHelm's hosted token
    /// service, or GitHub's token endpoint), with what it said.
    Token(String),
    /// GitHub didn't answer in time.
    TimedOut,
    /// No connection to GitHub could be made.
    Connect(String),
    /// Anything else on the way, with what it was.
    Other(String),
}

/// The state for a read of Dependabot's alerts that got no HTTP answer,
/// naming the cause.
pub fn dependabot_unreached(why: &DependabotUnreached) -> DependabotAccess {
    let reason = match why {
        DependabotUnreached::Token(e) => format!(
            "The token service refused a GitHub token for Dependabot's alerts: {e}; it is tried again on the next check."
        ),
        DependabotUnreached::TimedOut => {
            "GitHub timed out on Dependabot's alerts; it is tried again on the next check.".into()
        }
        DependabotUnreached::Connect(e) => format!(
            "CoderHelm couldn't connect to GitHub for Dependabot's alerts: {e}; it is tried again on the next check."
        ),
        DependabotUnreached::Other(e) => format!(
            "Reading Dependabot's alerts failed before GitHub answered: {e}; it is tried again on the next check."
        ),
    };
    DependabotAccess {
        state: "error".into(),
        reason,
    }
}

/// `GET /repos/{repo}/dependabot/alerts` for open alerts, 100 a page. This
/// endpoint pages by cursor only: GitHub answers 400 to a `page` parameter.
/// `after` is the cursor of the page before ([`dependabot_next_cursor`]).
pub fn dependabot_alerts_path(repo: &str, after: Option<&str>) -> String {
    let mut p = format!("/repos/{repo}/dependabot/alerts?state=open&per_page=100");
    if let Some(c) = after.filter(|c| !c.is_empty()) {
        p.push_str("&after=");
        p.push_str(&urlencoding::encode(c));
    }
    p
}

/// `GET /advisories` (GitHub's global advisory database, no repository
/// permission needed) for advisories updated since `since`, 100 a page,
/// cursor-paged like Dependabot's ([`dependabot_next_cursor`]).
pub fn advisories_poll_path(since: &str, after: Option<&str>) -> String {
    let mut p = format!(
        "/advisories?updated={}&per_page=100&sort=updated&direction=asc",
        urlencoding::encode(&format!(">={since}"))
    );
    if let Some(c) = after.filter(|c| !c.is_empty()) {
        p.push_str("&after=");
        p.push_str(&urlencoding::encode(c));
    }
    p
}

/// How far back the first advisory poll reads.
pub const ADVISORY_POLL_FIRST_HOURS: i64 = 24;
/// Each poll re-reads this much before the last one, so an advisory
/// updated while a poll ran isn't missed.
pub const ADVISORY_POLL_OVERLAP_MINS: i64 = 10;

/// Where an advisory poll starts: a little before the last poll, or a day
/// back on the first; never more than a week back.
pub fn advisory_poll_since(last: Option<&str>, now: chrono::DateTime<Utc>) -> String {
    let floor = now - chrono::Duration::days(7);
    let start = last
        .and_then(|t| chrono::DateTime::parse_from_rfc3339(t).ok())
        .map(|t| t.with_timezone(&Utc) - chrono::Duration::minutes(ADVISORY_POLL_OVERLAP_MINS))
        .unwrap_or_else(|| now - chrono::Duration::hours(ADVISORY_POLL_FIRST_HOURS))
        .max(floor);
    start.format("%Y-%m-%dT%H:%M:%SZ").to_string()
}

/// Pages one advisory poll reads when the last poll reached the end.
pub const ADVISORY_POLL_PAGES: usize = 10;
/// Pages one advisory poll reads while it is behind (a checkpoint is kept,
/// or no poll has reached the end yet): GitHub updates more than 1,000
/// advisories on a busy day.
pub const ADVISORY_POLL_PAGES_BEHIND: usize = 30;

/// Where an advisory poll starts, from what the team's row keeps.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct AdvisoryPollStart {
    /// The `updated>=` time.
    pub since: String,
    /// GitHub's cursor for that same time, kept only when a block of
    /// advisories with one `updated_at` ran past the end of a run.
    pub after: Option<String>,
    /// The poll hasn't reached the end since its checkpoint (or ever).
    pub behind: bool,
}

fn rfc3339_utc(t: &str) -> Option<chrono::DateTime<Utc>> {
    chrono::DateTime::parse_from_rfc3339(t)
        .ok()
        .map(|t| t.with_timezone(&Utc))
}

fn poll_time(t: chrono::DateTime<Utc>) -> String {
    t.format("%Y-%m-%dT%H:%M:%SZ").to_string()
}

/// Where the next advisory poll starts: at its checkpoint (`from`, the
/// `updated_at` of the last advisory a run read, and `after` when that
/// time's block went on past the run) when one is kept, else a little before
/// the last poll that reached the end ([`advisory_poll_since`]). Never more
/// than a week back; a checkpoint older than that drops its cursor.
pub fn advisory_poll_start(
    polled_at: Option<&str>,
    from: Option<&str>,
    after: Option<&str>,
    now: chrono::DateTime<Utc>,
) -> AdvisoryPollStart {
    let floor = now - chrono::Duration::days(7);
    if let Some(t) = from.and_then(rfc3339_utc) {
        let (since, after) = if t < floor {
            (floor, None)
        } else {
            (t, after.filter(|c| !c.is_empty()).map(String::from))
        };
        return AdvisoryPollStart {
            since: poll_time(since),
            after,
            behind: true,
        };
    }
    AdvisoryPollStart {
        since: advisory_poll_since(polled_at, now),
        after: None,
        behind: polled_at.and_then(rfc3339_utc).is_none(),
    }
}

/// The checkpoint after a page read with `updated>=since` that has a next
/// page (`next`, its cursor): the latest `updated_at` on the page, so the
/// next run reads again from there (`>=` and idempotent upserts make the
/// overlap safe). When the whole page carries `since` itself, starting
/// from that time again would read the same page forever, so the cursor
/// is kept with it.
pub fn advisory_poll_checkpoint(
    since: &str,
    page: &[Value],
    next: &str,
) -> (String, Option<String>) {
    let start = rfc3339_utc(since);
    let latest = page
        .iter()
        .filter_map(|a| a["updated_at"].as_str().and_then(rfc3339_utc))
        .max();
    match (start, latest) {
        (Some(s), Some(l)) if l > s => (poll_time(l), None),
        _ => (since.to_string(), Some(next.to_string())),
    }
}

/// The `after` cursor of the next page, from a response's `Link` header
/// (`<...&after=X>; rel="next"`). None on the last page.
pub fn dependabot_next_cursor(link: Option<&str>) -> Option<String> {
    link?.split(',').find_map(|part| {
        let (url, rels) = part.split_once(';')?;
        if !rels.split(';').any(|r| r.trim() == "rel=\"next\"") {
            return None;
        }
        let url = url.trim().trim_start_matches('<').trim_end_matches('>');
        let query = url.split_once('?')?.1;
        query.split('&').find_map(|kv| {
            let (k, v) = kv.split_once('=')?;
            (k == "after")
                .then(|| urlencoding::decode(v).ok().map(|s| s.into_owned()))
                .flatten()
                .filter(|s| !s.is_empty())
        })
    })
}

/// The team's Dependabot state from each repository's: the one that needs a
/// person's action first.
pub fn team_dependabot<'a>(
    per_repo: impl IntoIterator<Item = &'a DependabotAccess>,
) -> Option<DependabotAccess> {
    let rank = |s: &str| match s {
        "not_accepted" => 0,
        "no_permission" => 1,
        "error" => 2,
        "off" => 3,
        _ => 4,
    };
    per_repo.into_iter().min_by_key(|a| rank(&a.state)).cloned()
}

// ── Triage without the model ────────────────────────────────────────────

/// A verdict that needs no model call: dev-only, withdrawn, or no code line
/// names the package or the advisory's functions (the model would only be
/// reading nothing). None: ask the model.
pub fn settle_without_model(
    f: &Finding,
    st: &FindingState,
    hits: usize,
    files: usize,
    searched: &[String],
) -> Option<(Verdict, Evidence)> {
    let checked = format!(
        "Searched the code for {}.",
        searched
            .iter()
            .map(|t| format!("`{t}`"))
            .collect::<Vec<_>>()
            .join(", ")
    );
    if f.scope == Scope::Dev {
        return Some((
            Verdict::NotLoaded,
            Evidence {
                summary: "A development dependency only (the lockfile or Dependabot says so), so it isn't loaded at runtime.".into(),
                lines: vec![],
                checked: "The dependency's scope.".into(),
                confidence: "high".into(),
            },
        ));
    }
    if f.status == Status::Withdrawn {
        return Some((
            Verdict::Unknown,
            Evidence {
                summary: "The advisory was withdrawn, so it isn't checked.".into(),
                lines: vec![],
                checked: "The advisory's status.".into(),
                confidence: "high".into(),
            },
        ));
    }
    if hits == 0 {
        let why = if let Some(parent) = direct_parent(&f.path) {
            format!(
                "{} comes in through {} ({}), and no file in the repo's code names {} or {}. Check whether the code loads {} some other way (a dynamic import, a bundled layer) and whether it passes untrusted input to the part of {} that uses {}.",
                f.package,
                parent,
                f.path.join(" > "),
                f.package,
                parent,
                parent,
                parent,
                f.package,
            )
        } else if st.symbols.is_empty() {
            format!(
                "No file in the repo's code names {}, so it comes in through another package, and the advisory names no functions to look for.",
                f.package
            )
        } else {
            format!(
                "No file in the repo's code names {} or the functions the advisory names, so it comes in through another package; whether that package calls the vulnerable code isn't known.",
                f.package
            )
        };
        return Some((
            Verdict::Unknown,
            Evidence {
                summary: why,
                lines: vec![],
                checked,
                confidence: "low".into(),
            },
        ));
    }
    let _ = files;
    None
}

/// The reason an "unknown" verdict from the model carries, from what the
/// search found.
pub fn unknown_reason(package: &str, files: usize, symbols: &[String]) -> String {
    let where_ = match files {
        0 => format!("{package} isn't named in the repo's code"),
        1 => format!("{package} is imported in 1 file"),
        n => format!("{package} is imported in {n} files"),
    };
    if symbols.is_empty() {
        format!("{where_}, but the advisory names no functions to look for.")
    } else {
        format!(
            "{where_}, but no line shows whether {} is called with untrusted input.",
            symbols
                .iter()
                .take(3)
                .cloned()
                .collect::<Vec<_>>()
                .join(", ")
        )
    }
}

/// The triage key of a group: what the verdict depends on (the advisories,
/// the version, the scope and the code lines that name the package). The
/// same key again reuses the verdict without a model call.
pub fn group_triage_key(members: &[&Finding], hits: &[EvidenceLine]) -> String {
    let mut ids: Vec<String> = members
        .iter()
        .flat_map(|f| f.advisory.ids.iter().cloned())
        .collect();
    ids.sort();
    ids.dedup();
    let lines: Vec<String> = hits
        .iter()
        .map(|h| format!("{}:{}", h.file, h.text))
        .collect();
    crate::content_hash(&format!(
        "{}|{}|{:?}|{}",
        ids.join(","),
        members.first().map(|f| f.version.as_str()).unwrap_or(""),
        members.first().map(|f| f.scope).unwrap_or_default(),
        lines.join("\n")
    ))
}

// ── Insights ────────────────────────────────────────────────────────────

/// Analytics' security section: findings opened and fixed per day, fix pull
/// requests opened and merged per day, the median hours to fix per tier,
/// and the model tokens spent per day (`spend`: day `YYYY-MM-DD` to tokens).
pub fn insights(
    findings: &[(Finding, FindingState)],
    spend: &BTreeMap<String, u64>,
    now: DateTime<Utc>,
    days: i64,
) -> Value {
    let start = (now - Duration::days(days - 1)).date_naive();
    let day_of = |s: &str| parse_time(s).map(|t| t.date_naive());
    let mut series: BTreeMap<NaiveDate, [u64; 5]> = BTreeMap::new();
    let mut d = start;
    while d <= now.date_naive() {
        series.insert(d, [0; 5]);
        d += Duration::days(1);
    }
    let mut bump = |day: Option<NaiveDate>, i: usize, n: u64| {
        if let Some(e) = day.and_then(|d| series.get_mut(&d)) {
            e[i] += n;
        }
    };
    let mut prs_seen: HashSet<(String, u64)> = HashSet::new();
    let mut hours: BTreeMap<Tier, Vec<f64>> = BTreeMap::new();
    for (f, st) in findings {
        bump(day_of(&f.first_seen_at), 0, 1);
        if f.status == Status::Fixed {
            let at = st.merged_at.clone().unwrap_or_else(|| f.updated_at.clone());
            bump(day_of(&at), 1, 1);
            if let (Some(t), Some(m), Some(s)) =
                (f.tier, parse_time(&at), parse_time(&f.first_seen_at))
            {
                if m >= s && day_of(&at).is_some_and(|d| d >= start) {
                    hours
                        .entry(t)
                        .or_default()
                        .push((m - s).num_minutes() as f64 / 60.0);
                }
            }
        }
        if let Some(pr) = &f.pr {
            if prs_seen.insert((f.repo.to_ascii_lowercase(), pr.number)) {
                if let Some(o) = st.pr_opened_at.as_deref() {
                    bump(day_of(o), 2, 1);
                }
                if pr.state == "merged" {
                    if let Some(m) = st.merged_at.as_deref() {
                        bump(day_of(m), 3, 1);
                    }
                }
            }
        }
    }
    for (day, tokens) in spend {
        if let Ok(d) = NaiveDate::parse_from_str(day, "%Y-%m-%d") {
            bump(Some(d), 4, *tokens);
        }
    }
    let median = |v: &mut Vec<f64>| -> Value {
        v.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
        match v.len() {
            0 => Value::Null,
            n if n % 2 == 1 => json!((v[n / 2] * 10.0).round() / 10.0),
            n => json!(((v[n / 2 - 1] + v[n / 2]) / 2.0 * 10.0).round() / 10.0),
        }
    };
    let mut by_tier = serde_json::Map::new();
    for t in Tier::ALL {
        let mut v = hours.remove(&t).unwrap_or_default();
        by_tier.insert(
            t.as_str().into(),
            json!({ "fixed": v.len(), "median_hours": median(&mut v) }),
        );
    }
    let month = now.format("%Y-%m").to_string();
    let rows: Vec<Value> = series
        .iter()
        .map(|(d, v)| json!({
            "date": d.format("%Y-%m-%d").to_string(),
            "opened": v[0], "fixed": v[1], "prs_opened": v[2], "prs_merged": v[3], "tokens": v[4],
        }))
        .collect();
    let sum = |i: usize| series.values().map(|v| v[i]).sum::<u64>();
    json!({
        "days": rows,
        "totals": {
            "opened": sum(0), "fixed": sum(1), "prs_opened": sum(2), "prs_merged": sum(3), "tokens": sum(4),
            "tokens_month": spend.iter().filter(|(d, _)| d.starts_with(&month)).map(|(_, t)| *t).sum::<u64>(),
        },
        "median_hours_to_fix": Value::Object(by_tier),
    })
}

// ── Triage ──────────────────────────────────────────────────────────────

/// The agent's instructions for a reachability verdict.
pub const TRIAGE_SYSTEM: &str = "You decide whether a repository is affected by a published vulnerability in one of its dependencies. \
You get the advisory, the package, what a check of every source file found, and the repository's lines that import and use the package (or the package that brings it in): file, line, text. \
Answer with one JSON object and nothing else: {\"verdict\": \"reachable\" | \"not_reachable\" | \"unknown\", \"summary\": \"two sentences at most\", \"lines\": [{\"file\": \"...\", \"line\": 1}], \"confidence\": \"high\" | \"medium\" | \"low\"}. \
reachable: the repository's own code calls the vulnerable function or turns on the vulnerable feature, and the lines show it. \
not_reachable: the package is used, but the lines show the code uses only other parts of it: when the advisory names no function, judge from the vulnerable feature its summary describes (an option, a parser, a protocol, a kind of input) against what the lines call; input that comes only from trusted services (the cloud provider's own API responses, the repository's own files) doesn't reach it. \
unknown: the evidence is missing or the use is dynamic. Never guess reachable or not_reachable without lines that show it. \
Only cite lines from the search results given.";

/// The question for one finding, bounded to `max_chars`.
pub fn triage_prompt(
    f: &Finding,
    st: &FindingState,
    hits: &[EvidenceLine],
    max_chars: usize,
) -> String {
    let mut s = format!(
        "Advisory: {} ({})\nTitle: {}\nSummary: {}\nPackage: {} {} ({}, {}, {})\nFixed in: {}\nVulnerable functions named by the advisory: {}\n\nCode search results:\n",
        f.advisory.primary,
        f.advisory.ids.join(", "),
        f.advisory.title,
        crate::truncate_str(&f.advisory.summary, 1500),
        f.package,
        f.version,
        f.ecosystem,
        match f.relation { Relation::Direct => "direct", Relation::Transitive => "transitive", Relation::Unknown => "relation unknown" },
        match f.scope { Scope::Runtime => "runtime", Scope::Dev => "dev", Scope::Unknown => "scope unknown" },
        f.fixed_version.as_deref().unwrap_or("none yet"),
        if st.symbols.is_empty() { "none".to_string() } else { st.symbols.join(", ") },
    );
    if let Some(parent) = direct_parent(&f.path) {
        s.insert_str(
            s.find("\n\nCode search results:").unwrap_or(s.len()),
            &format!(
                "\nDependency path: {} (in {}). The repository's code never imports {} itself; it comes in through {}. The search includes {}: judge whether the code's calls to it reach the vulnerable feature of {} (for example, whether it parses untrusted input that way).",
                f.path.join(" > "),
                f.manifest,
                f.package,
                parent,
                parent,
                f.package,
            ),
        );
    }
    if hits.is_empty() {
        s.push_str("(no matches in the repository's code)\n");
    }
    for h in hits {
        let line = format!(
            "{}:{}: {}\n",
            h.file,
            h.line,
            crate::truncate_str(h.text.trim(), 200)
        );
        if s.len() + line.len() > max_chars {
            break;
        }
        s.push_str(&line);
    }
    s
}

/// Reads the agent's verdict. Lines it cites that aren't among the search
/// results are dropped; a reachable or not-reachable verdict with nothing to
/// show for it becomes unknown.
pub fn parse_triage(answer: &str, hits: &[EvidenceLine]) -> (Verdict, Evidence) {
    let json_text = answer
        .find('{')
        .and_then(|a| answer.rfind('}').map(|b| &answer[a..=b]))
        .unwrap_or("");
    let v: Value = serde_json::from_str(json_text).unwrap_or(Value::Null);
    let mut verdict = match v["verdict"].as_str() {
        Some("reachable") => Verdict::Reachable,
        Some("not_reachable") => Verdict::NotReachable,
        _ => Verdict::Unknown,
    };
    let lines: Vec<EvidenceLine> = v["lines"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|l| {
            let file = l["file"].as_str()?;
            let line = l["line"].as_u64()?;
            hits.iter()
                .find(|h| h.file == file && h.line == line)
                .cloned()
        })
        .take(10)
        .collect();
    if verdict == Verdict::Reachable && lines.is_empty() {
        verdict = Verdict::Unknown;
    }
    let confidence = match v["confidence"].as_str() {
        Some(c @ ("high" | "medium" | "low")) if verdict != Verdict::Unknown => c.to_string(),
        _ => "low".to_string(),
    };
    let summary = v["summary"]
        .as_str()
        .map(|s| crate::truncate_str(s.trim(), 600).to_string())
        .unwrap_or_else(|| "The agent gave no verdict.".to_string());
    (
        verdict,
        Evidence {
            summary,
            lines: if lines.is_empty() {
                hits.iter().take(5).cloned().collect()
            } else {
                lines
            },
            checked: String::new(),
            confidence,
        },
    )
}

/// The search terms for a finding: the package as code imports it, then up
/// to three named functions (their last part: `Parser.onHeadersComplete`
/// is searched as `onHeadersComplete`).
pub fn search_terms(f: &Finding, st: &FindingState) -> Vec<String> {
    let pkg = match f.ecosystem.as_str() {
        "Maven" => f
            .package
            .rsplit(':')
            .next()
            .unwrap_or(&f.package)
            .to_string(),
        "Go" => f.package.clone(),
        _ => f.package.clone(),
    };
    let mut out = vec![pkg];
    // A transitive dependency is never imported by name: search for the
    // direct dependency that brings it in, and how the code calls it.
    if let Some(parent) = direct_parent(&f.path) {
        if !out.iter().any(|t| t == parent) {
            out.push(parent.to_string());
        }
    }
    for sym in &st.symbols {
        let last = sym
            .rsplit(['.', ':', ')'])
            .find(|p| !p.trim().is_empty())
            .unwrap_or(sym)
            .trim_matches(|c: char| !c.is_ascii_alphanumeric() && c != '_')
            .to_string();
        if last.len() >= 3 && !out.contains(&last) {
            out.push(last);
        }
        if out.len() >= 5 {
            break;
        }
    }
    out
}

// ── The overview ────────────────────────────────────────────────────────

/// The overview's numbers, from every finding.
pub fn overview_counts(findings: &[(Finding, FindingState)], now: DateTime<Utc>) -> Value {
    let open: Vec<&Finding> = findings
        .iter()
        .map(|(f, _)| f)
        .filter(|f| f.status.is_open())
        .collect();
    let tier = |t: Tier| open.iter().filter(|f| f.tier == Some(t)).count();
    let week = now + Duration::days(7);
    let month_ago = now - Duration::days(30);
    let due_7d = open
        .iter()
        .filter(|f| parse_time(&f.due_at).is_some_and(|d| d <= week))
        .count();
    let fixed_recent: Vec<&(Finding, FindingState)> = findings
        .iter()
        .filter(|(f, _)| {
            f.status == Status::Fixed && parse_time(&f.updated_at).is_some_and(|t| t >= month_ago)
        })
        .collect();
    let mut hours: Vec<f64> = fixed_recent
        .iter()
        .filter_map(|(f, st)| {
            let m = parse_time(st.merged_at.as_deref()?)?;
            let s = parse_time(&f.first_seen_at)?;
            Some((m - s).num_minutes() as f64 / 60.0)
        })
        .collect();
    hours.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    let median = match hours.len() {
        0 => Value::Null,
        n if n % 2 == 1 => json!((hours[n / 2] * 10.0).round() / 10.0),
        n => json!(((hours[n / 2 - 1] + hours[n / 2]) / 2.0 * 10.0).round() / 10.0),
    };
    let next_due = open
        .iter()
        .filter_map(|f| parse_time(&f.due_at))
        .min()
        .map(|d| d.to_rfc3339());
    let noise = findings
        .iter()
        .filter(|(f, _)| matches!(f.verdict, Verdict::NotReachable | Verdict::NotLoaded))
        .count();
    let open_groups: Vec<Group> = groups(findings)
        .into_iter()
        .filter(|g| g.status.is_open())
        .collect();
    let gtier = |t: Tier| open_groups.iter().filter(|g| g.tier == Some(t)).count();
    let settled = open.iter().filter(|f| f.verdict.settled()).count();
    let not_settled = open
        .iter()
        .filter(|f| f.verdict == Verdict::Unknown)
        .count();
    json!({
        "groups": {
            "open": open_groups.len(),
            "p0": gtier(Tier::P0),
            "p1": gtier(Tier::P1),
            "p2": gtier(Tier::P2),
            "p3": gtier(Tier::P3),
            "due_7d": open_groups
                .iter()
                .filter(|g| parse_time(&g.due_at).is_some_and(|d| d <= week))
                .count(),
        },
        "verdicts": {
            "settled": settled,
            "not_settled": not_settled,
            "checking": open.len() - settled - not_settled,
        },
        "counts": {
            "open": open.len(),
            "p0": tier(Tier::P0),
            "p1": tier(Tier::P1),
            "p2": tier(Tier::P2),
            "p3": tier(Tier::P3),
            "due_7d": due_7d,
            "fixed_30d": fixed_recent.len(),
            "dismissed": findings.iter().filter(|(f, _)| f.status == Status::Dismissed).count(),
            "noise_removed": noise,
        },
        "median_hours_to_merge_30d": median,
        "next_due_at": next_due,
    })
}

/// What a dry run would do now: the pull requests it would open and the
/// cards it would post.
pub fn preview(
    findings: &[(Finding, FindingState)],
    cfg: &SecurityConfig,
    now: DateTime<Utc>,
) -> Value {
    let units = plan_units(findings, cfg, now);
    let would_open: Vec<Value> = units
        .iter()
        .flat_map(|u| {
            u.finding_ids.iter().map(move |id| {
                json!({"finding_id": id, "repo": u.repo, "title": u.title, "tier": u.tier.map(Tier::as_str), "branch": u.branch, "labels": u.labels})
            })
        })
        .collect();
    let would_post: Vec<Value> = findings
        .iter()
        .filter(|(f, st)| {
            f.status.is_open()
                && posts(f, cfg)
                && cfg.repos.includes(&f.repo)
                && cfg.ignored(f, now).is_none()
                && !st.cards.iter().any(|c| c == "new")
        })
        .map(|(f, _)| {
            json!({"finding_id": f.id, "repo": f.repo, "title": format!("{} security · {} is affected by {}", f.tier.map(Tier::as_str).unwrap_or(""), f.repo, f.advisory.primary), "tier": f.tier.map(Tier::as_str)})
        })
        .collect();
    let prs: Vec<Value> = units
        .iter()
        .map(|u| unit_plan(u, findings, false))
        .collect();
    let pr_count = prs.iter().filter(|p| p["joins"].is_null()).count();
    json!({ "would_open": would_open, "would_post": would_post, "prs": prs, "pr_count": pr_count })
}

/// One unit as the dashboard shows it before anything starts: its title,
/// branch and labels, each package bump with its advisories and
/// reachability, the open pull request it joins, and a token guess.
/// `any`: a person asked for one PR (see [`open_bundle_pr`]).
pub fn unit_plan(u: &FixUnit, findings: &[(Finding, FindingState)], any: bool) -> Value {
    let by_id = by_id(findings);
    let members = members_of(u, &by_id);
    let bumps: Vec<Value> = u
        .bumps
        .iter()
        .map(|b| {
            let mine: Vec<&Finding> = members
                .iter()
                .map(|(f, _)| *f)
                .filter(|f| in_bump(b, f))
                .collect();
            let verdict = worst_verdict(mine.iter().map(|f| f.verdict));
            // One advisory reported for several manifests is one advisory.
            let mut advisories: Vec<String> = Vec::new();
            for f in &mine {
                if !advisories
                    .iter()
                    .any(|a| a.eq_ignore_ascii_case(&f.advisory.primary))
                {
                    advisories.push(f.advisory.primary.clone());
                }
            }
            json!({
                "package": b.package, "from": b.from, "to": b.to, "major": b.major,
                "manifest": b.manifest, "verdict": verdict,
                "tier": mine.iter().filter_map(|f| f.tier).min().map(Tier::as_str),
                "finding_ids": mine.iter().map(|f| f.id.clone()).collect::<Vec<_>>(),
                "advisories": advisories,
            })
        })
        .collect();
    let joins =
        open_bundle_pr(findings, u, any).map(|(p, _)| json!({"number": p.number, "url": p.url}));
    json!({
        "unit": u.key, "ticket": u.ticket, "repo": u.repo, "title": u.title,
        "branch": u.branch, "labels": u.labels, "tier": u.tier.map(Tier::as_str),
        "bundle": u.bundle, "finding_ids": u.finding_ids,
        "advisories": primaries(&members).len(),
        // The bundle's worst verdict: the one its reachability label names.
        "verdict": worst_verdict(members.iter().map(|(f, _)| f.verdict)),
        "majors": u.bumps.iter().filter(|b| b.major).count(),
        "bumps": bumps,
        "joins": joins,
        "estimated_tokens": estimate_tokens(u),
        // The first bump, for older dashboards.
        "package": unit_packages(u),
        "from": u.bumps.first().map(|b| b.from.clone()).unwrap_or_default(),
        "to": u.bumps.first().map(|b| b.to.clone()).unwrap_or_default(),
    })
}

/// The withdrawn ids' findings: what to do with each. A pull request that
/// existed only for withdrawn findings is closed; a merged one is left.
pub fn prs_to_close_on_withdraw(findings: &[(Finding, FindingState)]) -> Vec<(String, u64)> {
    let mut by_pr: BTreeMap<(String, u64), Vec<&Finding>> = BTreeMap::new();
    for (f, _) in findings {
        if let Some(p) = &f.pr {
            if p.state == "open" && !p.adopted {
                by_pr
                    .entry((f.repo.to_ascii_lowercase(), p.number))
                    .or_default()
                    .push(f);
            }
        }
    }
    by_pr
        .into_iter()
        .filter(|(_, fs)| fs.iter().all(|f| f.status == Status::Withdrawn))
        .map(|(k, _)| k)
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_rule_requiring_approval_is_said_with_the_exact_count() {
        let ask = approval_ask(12, "main", 1, false).unwrap();
        assert_eq!(ask.approvals, 1);
        assert_eq!(
            ask.line,
            "Needs 1 approval from a person (repo rule) on #12."
        );
        assert!(ask.comment.starts_with(APPROVAL_ASK_MARKER));
        assert!(ask
            .comment
            .contains("Needs 1 approval from a person (repo rule)."));
        assert!(ask
            .comment
            .contains("`main` require 1 approving review before"));
        let two = approval_ask(12, "release", 2, false).unwrap();
        assert_eq!(
            two.line,
            "Needs 2 approvals from a person (repo rule) on #12."
        );
        assert!(two.comment.contains("require 2 approving reviews"));
        // No rule, or a person already approved: nothing to ask.
        assert_eq!(approval_ask(12, "main", 0, false), None);
        assert_eq!(approval_ask(12, "main", 1, true), None);
    }

    #[test]
    fn the_rules_are_read_once_per_open_pull_request_coderhelm_opened() {
        let mut pr = PrRef {
            number: 12,
            state: "open".into(),
            ..Default::default()
        };
        assert!(approval_unread(&pr));
        pr.person_approvals = Some(0);
        assert!(!approval_unread(&pr), "read with no rule: never again");
        pr.person_approvals = Some(1);
        assert!(!approval_unread(&pr), "said once: never again");
        let adopted = PrRef {
            state: "open".into(),
            adopted: true,
            ..Default::default()
        };
        assert!(!approval_unread(&adopted));
        let merged = PrRef {
            state: "merged".into(),
            ..Default::default()
        };
        assert!(!approval_unread(&merged));
        // A record saved before the field reads as not read yet.
        let old: PrRef =
            serde_json::from_str(r#"{"number":12,"url":"u","state":"open","adopted":false}"#)
                .unwrap();
        assert!(approval_unread(&old));
        assert!(!serde_json::to_string(&old)
            .unwrap()
            .contains("person_approvals"));
    }

    #[test]
    fn a_private_report_is_a_finding_that_never_goes_public() {
        let adv = serde_json::json!({
            "ghsa_id": "GHSA-aaaa-bbbb-cccc", "cve_id": null, "state": "triage",
            "summary": "Path traversal in the upload handler", "severity": "high",
            "vulnerabilities": [{"package": {"ecosystem": "npm", "name": "web"},
                                 "vulnerable_version_range": "< 2.0.0",
                                 "patched_versions": null,
                                 "vulnerable_functions": ["saveUpload"]}],
            "html_url": "https://github.com/acme/web/security/advisories/GHSA-aaaa-bbbb-cccc"
        });
        let o = observation_from_repo_advisory("acme/web", &adv).unwrap();
        assert!(o.private_report);
        assert_eq!(o.ecosystem, OWN_CODE);
        assert_eq!(o.manifest, OWN_CODE_MANIFEST);
        assert_eq!(o.advisory.symbols, ["saveUpload"]);
        let (mut f, st, created) = apply(None, &o, Utc::now());
        assert!(created && f.private_report);
        f.tier = Some(Tier::P0);
        f.verdict = Verdict::Reachable;
        let cfg = SecurityConfig::default();
        assert!(
            !posts(&f, &cfg),
            "a private report is never posted to a channel"
        );
        f.version = "1.0.0".into();
        f.fixed_version = Some("2.0.0".into());
        assert!(
            !fixable(&f, &st, &cfg, Utc::now()),
            "never fixed in a public pull request"
        );
        // Inventory never calls own code fixed.
        assert!(!fixed_by_inventory(&f, &[]));
    }

    #[test]
    fn the_page_says_when_own_advisories_cant_be_read() {
        let v = repo_advisories_source("no_permission");
        assert_eq!(v["state"], "no_permission");
        assert!(v["note"]
            .as_str()
            .unwrap()
            .contains("add Repository security advisories: read"));
        assert!(repo_advisories_source("ok")["note"].is_null());
        assert_eq!(repo_advisories_source("")["state"], "unread");
    }

    #[test]
    fn a_published_or_closed_advisory_is_not_private() {
        let published = serde_json::json!({"ghsa_id": "GHSA-1111-2222-3333", "state": "published"});
        assert!(
            !observation_from_repo_advisory("acme/web", &published)
                .unwrap()
                .private_report
        );
        let closed = serde_json::json!({"ghsa_id": "GHSA-1111-2222-3333", "state": "closed"});
        let o = observation_from_repo_advisory("acme/web", &closed).unwrap();
        assert!(o.advisory.withdrawn);
        assert!(
            observation_from_repo_advisory("acme/web", &serde_json::json!({"state": "draft"}))
                .is_none()
        );
        // Publishing a report makes the finding public.
        let draft = serde_json::json!({"ghsa_id": "GHSA-1111-2222-3333", "state": "draft"});
        let (f, st, _) = apply(
            None,
            &observation_from_repo_advisory("acme/web", &draft).unwrap(),
            Utc::now(),
        );
        assert!(f.private_report);
        let (f, _, _) = apply(
            Some((f, st)),
            &observation_from_repo_advisory("acme/web", &published).unwrap(),
            Utc::now(),
        );
        assert!(!f.private_report);
    }

    fn t(s: &str) -> DateTime<Utc> {
        parse_time(s).unwrap()
    }

    fn finding(id: &str) -> Finding {
        Finding {
            id: id.into(),
            repo: "acme/web".into(),
            manifest: "pnpm-lock.yaml".into(),
            ecosystem: "npm".into(),
            package: "undici".into(),
            version: "6.19.2".into(),
            fixed_version: Some("6.21.1".into()),
            advisory: Advisory {
                ids: vec!["CVE-2026-31337".into(), "GHSA-q9fx-2w5c-8m4r".into()],
                primary: "CVE-2026-31337".into(),
                title: "Request smuggling in HTTP parser".into(),
                cvss: Some(9.1),
                ..Default::default()
            },
            scope: Scope::Runtime,
            verdict: Verdict::Reachable,
            first_seen_at: "2026-11-10T10:00:00Z".into(),
            ..Default::default()
        }
    }

    #[test]
    fn aliases_union_into_one_cluster_transitively() {
        let c = clusters(&[
            vec!["GHSA-aaaa-bbbb-cccc".into(), "CVE-2026-1".into()],
            vec!["GO-2026-0001".into(), "cve-2026-1".into()],
            vec!["PYSEC-2026-9".into()],
            vec!["RUSTSEC-2026-0002".into(), "GO-2026-0001".into()],
        ]);
        assert_eq!(c.len(), 2);
        let big = c.iter().find(|g| g.len() == 4).unwrap();
        assert!(big.contains(&"CVE-2026-1".to_string()));
        assert!(big.contains(&"RUSTSEC-2026-0002".to_string()));
        assert_eq!(primary_id(big), "CVE-2026-1");
        assert_eq!(primary_id(&["GHSA-zz".into(), "GO-1".into()]), "GHSA-ZZ");
    }

    #[test]
    fn the_same_flaw_from_two_sources_is_one_finding() {
        let now = t("2026-11-10T10:00:00Z");
        let dependabot = Observation {
            repo: "acme/web".into(),
            manifest: "pnpm-lock.yaml".into(),
            ecosystem: "npm".into(),
            package: "undici".into(),
            advisory: AdvisoryRecord {
                ids: vec!["GHSA-q9fx-2w5c-8m4r".into(), "CVE-2026-31337".into()],
                source: "dependabot".into(),
                fixed: vec!["6.21.1".into()],
                ..Default::default()
            },
            ..Default::default()
        };
        let (f, st, created) = apply(None, &dependabot, now);
        assert!(created);
        // OSV names it by another alias, through the dependency graph.
        let osv_ids = vec!["GHSA-Q9FX-2W5C-8M4R".to_string(), "PYSEC-X".to_string()];
        let existing = vec![f.clone()];
        let target =
            merge_target(&existing, &osv_ids, "acme/web", SBOM_MANIFEST, "undici").unwrap();
        assert_eq!(target.id, f.id);
        let osv = Observation {
            manifest: SBOM_MANIFEST.into(),
            version: "6.19.2".into(),
            advisory: AdvisoryRecord {
                ids: osv_ids,
                source: "osv".into(),
                ..Default::default()
            },
            ..dependabot.clone()
        };
        let (f2, _, created) = apply(Some((f.clone(), st)), &osv, now);
        assert!(!created);
        assert_eq!(f2.id, f.id);
        assert_eq!(f2.manifest, "pnpm-lock.yaml");
        assert_eq!(f2.advisory.primary, "CVE-2026-31337");
        assert_eq!(f2.advisory.ids.len(), 3);
        assert_eq!(f2.fixed_version.as_deref(), Some("6.21.1"));
        // Another package, or no id in common: a different finding.
        assert!(merge_target(
            &existing,
            &["CVE-2026-9".into()],
            "acme/web",
            "pnpm-lock.yaml",
            "undici"
        )
        .is_none());
        assert!(merge_target(
            &existing,
            &["CVE-2026-31337".into()],
            "acme/web",
            "pnpm-lock.yaml",
            "tar"
        )
        .is_none());
        // The id is stable whatever order the aliases come in.
        assert_eq!(
            finding_id(&["GHSA-1".into(), "CVE-1".into()], "Acme/Web", "a", "X"),
            finding_id(&["cve-1".into()], "acme/web", "a", "x")
        );
    }

    #[test]
    fn versions_compare_across_schemes() {
        use std::cmp::Ordering::*;
        assert_eq!(compare_versions("6.19.2", "6.21.1"), Less);
        assert_eq!(compare_versions("v1.10.0", "1.9.9"), Greater);
        assert_eq!(compare_versions("1.0.0-rc.1", "1.0.0"), Less);
        assert_eq!(compare_versions("1.0", "1.0.0"), Equal);
        assert_eq!(compare_versions("2.0.0b1", "2.0.0"), Less);
        assert_eq!(compare_versions("1.0.0.post1", "1.0.0"), Greater);
        assert!(in_range("6.19.2", ">= 6.0.0, < 6.21.1"));
        assert!(!in_range("6.21.1", ">= 6.0.0, < 6.21.1"));
        assert!(in_range("1.2", "= 1.2"));
        assert!(!in_range("1.2", ""));
        assert_eq!(
            pick_fixed(
                "1.0.0",
                &[vec!["1.0.5".into(), "2.0.1".into()], vec!["1.1.0".into()]]
            )
            .as_deref(),
            Some("1.1.0")
        );
        assert_eq!(pick_fixed("3.0.0", &[vec!["1.0.5".into()]]), None);
        assert!(is_major_bump("6.19.2", "7.0.0"));
        assert!(!is_major_bump("6.19.2", "6.21.1"));
        assert!(is_major_bump("0.3.1", "0.4.0"));
    }

    #[test]
    fn osv_ranges_and_records_are_read() {
        let v = json!({
            "id": "GHSA-q9fx-2w5c-8m4r", "aliases": ["CVE-2026-31337"], "summary": "Smuggling",
            "affected": [{"package": {"ecosystem": "npm", "name": "undici"},
                "ranges": [{"type": "SEMVER", "events": [{"introduced": "0"}, {"fixed": "6.21.1"}]}],
                "database_specific": {"vulnerable_functions": ["Parser.onHeadersComplete"]}}],
            "database_specific": {"severity": "CRITICAL", "cwe_ids": ["CWE-444"]}
        });
        let a = &v["affected"][0];
        assert!(osv_affects(a, "6.19.2"));
        assert!(!osv_affects(a, "6.21.1"));
        let r = advisory_from_osv(&v, "npm", "undici").unwrap();
        assert_eq!(r.fixed, vec!["6.21.1"]);
        assert_eq!(r.symbols, vec!["Parser.onHeadersComplete"]);
        assert_eq!(r.cwe, vec!["CWE-444"]);
        assert!(advisory_from_osv(&v, "npm", "tar").is_none());
        let last = json!({"ranges": [{"type": "ECOSYSTEM", "events": [{"introduced": "1.0"}, {"last_affected": "1.4"}]}]});
        assert!(osv_affects(&last, "1.4"));
        assert!(!osv_affects(&last, "1.5"));
        assert!(!osv_affects(&last, "0.9"));
        let cg = json!({"id": "CGA-xxxx", "affected": [{"package": {"ecosystem": "npm", "name": "undici"}}]});
        assert!(advisory_from_osv(&cg, "npm", "undici").is_none());
    }

    #[test]
    fn tiers_follow_the_policy() {
        let st = FindingState::default();
        let mut f = finding("a");
        f.verdict = Verdict::Reachable;
        f.advisory.cvss = Some(9.8);
        assert_eq!(tier_of(&f, &st), Tier::P0, "CVSS 9+ and reachable");
        f.advisory.cvss = Some(7.5);
        assert_eq!(tier_of(&f, &st), Tier::P1, "CVSS 7+ and reachable");
        f.verdict = Verdict::NotReachable;
        assert_eq!(tier_of(&f, &st), Tier::P3, "high, not reachable");
        f.advisory.epss = Some(0.23);
        assert_eq!(
            tier_of(&f, &st),
            Tier::P2,
            "likely exploited, not reachable"
        );
        f.advisory.epss = None;
        f.verdict = Verdict::Reachable;
        f.advisory.kev = true;
        assert_eq!(tier_of(&f, &st), Tier::P0, "exploited and loaded");
        f.scope = Scope::Dev;
        assert_eq!(tier_of(&f, &st), Tier::P3, "dev only: lowest, no agent");
        f.advisory.malware = true;
        assert_eq!(tier_of(&f, &st), Tier::P0, "malware anywhere");
        let mut g = finding("b");
        g.verdict = Verdict::Reachable;
        g.advisory.cvss = Some(5.0);
        assert_eq!(tier_of(&g, &st), Tier::P2, "reachable medium");
        g.verdict = Verdict::NotReachable;
        assert_eq!(tier_of(&g, &st), Tier::P3, "medium, not reachable");
        // A severity word stands in for a missing score.
        g.advisory.cvss = None;
        let high = FindingState {
            severity: Some("high".into()),
            ..Default::default()
        };
        g.verdict = Verdict::Reachable;
        assert_eq!(tier_of(&g, &high), Tier::P1);
    }

    /// An unknown or still-checking verdict is no evidence: a critical score
    /// alone never makes it P0, and a missing score is never treated as high.
    #[test]
    fn an_unknown_verdict_is_never_p0_on_its_score_alone() {
        let st = FindingState::default();
        let crit = FindingState {
            severity: Some("critical".into()),
            ..Default::default()
        };
        for v in [Verdict::Unknown, Verdict::Pending] {
            let mut f = finding("u");
            f.verdict = v;
            f.advisory.cvss = Some(9.8);
            f.advisory.epss = Some(0.01);
            f.scope = Scope::Unknown;
            assert_eq!(tier_of(&f, &st), Tier::P2, "{v:?}: critical, scope unknown");
            f.scope = Scope::Runtime;
            assert_eq!(
                tier_of(&f, &st),
                Tier::P2,
                "{v:?}: critical, runtime: not tiered as if reachable"
            );
            f.advisory.epss = Some(0.2);
            assert_eq!(tier_of(&f, &st), Tier::P1, "{v:?}: likely exploited");
            f.advisory.epss = Some(0.01);
            f.advisory.cvss = Some(5.0);
            assert_eq!(tier_of(&f, &st), Tier::P3, "{v:?}: medium, runtime");
            f.advisory.cvss = None;
            assert_eq!(
                tier_of(&f, &crit),
                Tier::P2,
                "{v:?}: critical word, runtime"
            );
            assert_eq!(
                tier_of(&f, &st),
                Tier::P3,
                "{v:?}: no score is not a high score"
            );
            f.advisory.kev = true;
            assert_eq!(
                tier_of(&f, &st),
                Tier::P0,
                "{v:?}: exploited and a runtime dependency"
            );
            f.scope = Scope::Unknown;
            assert_eq!(
                tier_of(&f, &st),
                Tier::P1,
                "{v:?}: exploited, scope unknown"
            );
        }
        let mut f = finding("p");
        f.verdict = Verdict::Pending;
        f.advisory.cvss = Some(9.8);
        retier(&mut f, &st, &SecurityConfig::default());
        assert!(
            f.tier_provisional,
            "a pending verdict's tier is provisional"
        );
        f.verdict = Verdict::Unknown;
        retier(&mut f, &st, &SecurityConfig::default());
        assert!(
            f.tier_provisional,
            "an unknown verdict isn't settled: its tier is provisional"
        );
        f.verdict = Verdict::Reachable;
        retier(&mut f, &st, &SecurityConfig::default());
        assert!(!f.tier_provisional);
        assert_eq!(f.tier, Some(Tier::P0));
    }

    #[test]
    fn due_dates_use_the_tier_and_the_exploited_list() {
        let cfg = SecurityConfig::default();
        let mut f = finding("a");
        assert_eq!(due_at(&f, Tier::P0, &cfg), t("2026-11-13T10:00:00Z"));
        assert_eq!(due_at(&f, Tier::P2, &cfg), t("2026-12-10T10:00:00Z"));
        f.advisory.kev_due = Some("2026-11-11".into());
        assert_eq!(due_at(&f, Tier::P0, &cfg), t("2026-11-11T23:59:59Z"));
        let later = SecurityConfig {
            use_kev_due: false,
            ..Default::default()
        };
        assert_eq!(due_at(&f, Tier::P0, &later), t("2026-11-13T10:00:00Z"));
    }

    #[test]
    fn the_label_set() {
        let cfg = SecurityConfig::default();
        let mut f = finding("a");
        f.advisory.kev = true;
        let st = FindingState::default();
        assert_eq!(
            labels(&cfg, &[(&f, &st)], true),
            vec![
                "security",
                "dependencies",
                "severity:critical",
                "reachable",
                "exploited",
                "breaking",
                "javascript"
            ]
        );
        f.advisory.kev = false;
        f.verdict = Verdict::NotLoaded;
        f.advisory.cvss = Some(5.0);
        assert_eq!(
            labels(&cfg, &[(&f, &st)], false),
            vec![
                "security",
                "dependencies",
                "severity:medium",
                "not-reachable",
                "javascript"
            ]
        );
        f.verdict = Verdict::Unknown;
        let off = SecurityConfig {
            severity_labels: false,
            ecosystem_labels: false,
            labels: vec!["sec".into()],
            ..Default::default()
        };
        assert_eq!(
            labels(&off, &[(&f, &st)], false),
            vec!["sec", "reachability:unknown"]
        );
        let none = SecurityConfig {
            reachability_labels: false,
            ..off
        };
        assert_eq!(labels(&none, &[(&f, &st)], false), vec!["sec"]);
    }

    #[test]
    fn the_title_and_branch_format() {
        let unit = FixUnit {
            repo: "acme/web".into(),
            ecosystem: "npm".into(),
            bumps: vec![Bump {
                package: "undici".into(),
                from: "6.19.2".into(),
                to: "6.21.1".into(),
                ..Default::default()
            }],
            ..Default::default()
        };
        assert_eq!(
            pr_title("fix(deps)", &unit, &["CVE-2026-31337".into()]),
            "fix(deps): bump undici 6.19.2 to 6.21.1 [SECURITY] (CVE-2026-31337)"
        );
        let now = t("2026-11-10T10:00:00Z");
        assert_eq!(
            branch(&unit, Some(Cadence::Now), now),
            "coderhelm/security-undici-6.21.1"
        );
        let scoped = FixUnit {
            bumps: vec![Bump {
                package: "@types/node".into(),
                from: "1".into(),
                to: "2.0.1".into(),
                ..Default::default()
            }],
            ..unit.clone()
        };
        assert_eq!(
            branch(&scoped, None, now),
            "coderhelm/security-types-node-2.0.1"
        );
        let group = FixUnit {
            grouped: true,
            bumps: vec![Bump::default(), Bump::default(), Bump::default()],
            ..unit.clone()
        };
        assert_eq!(
            pr_title("", &group, &["CVE-1".into(), "CVE-2".into()]),
            "fix(deps): bump 3 npm dependencies [SECURITY] (CVE-1, +1 more)"
        );
        assert_eq!(
            branch(&group, Some(Cadence::Weekly), now),
            "coderhelm/security-npm-weekly-2026-w46"
        );
        let body = ticket_body(
            &FixUnit {
                branch: "coderhelm/security-undici-6.21.1".into(),
                ..unit
            },
            &[],
            &SecurityConfig::default(),
        );
        assert_eq!(
            branch_in_body("SEC-ABC", &body).as_deref(),
            Some("coderhelm/security-undici-6.21.1")
        );
        assert_eq!(branch_in_body("ALERT-1", &body), None);
        assert!(!body.contains('→') && !body.to_lowercase().contains("phase"));
    }

    #[test]
    fn the_pr_body_has_its_sections_and_credit() {
        let mut f = finding("a");
        f.dependabot_alert = Some(AlertRef {
            number: 88,
            url: "https://github.com/acme/web/security/dependabot/88".into(),
        });
        f.tier = Some(Tier::P0);
        f.due_at = "2026-11-12T18:00:00Z".into();
        f.evidence = Some(Evidence {
            summary: "Called on every proxied request.".into(),
            lines: vec![EvidenceLine {
                file: "src/proxy.ts".into(),
                line: 44,
                text: "fetch(upstream)".into(),
            }],
            checked: "3 symbols, 2 call sites.".into(),
            confidence: "high".into(),
        });
        let st = FindingState::default();
        let unit = FixUnit {
            bumps: vec![Bump {
                package: "undici".into(),
                from: "6.19.2".into(),
                to: "6.21.1".into(),
                ..Default::default()
            }],
            ..Default::default()
        };
        let body = pr_body(&unit, &[(&f, &st)], "Overrides undici in package.json.");
        for h in [
            "## Summary",
            "## Advisory",
            "## Affected",
            "## Reachability",
            "## Change",
            "## Proof",
            "## Closes",
        ] {
            assert!(body.contains(h), "{h}");
        }
        assert!(body.contains(ATTRIBUTION));
        assert!(body.contains("`src/proxy.ts:44`"));
        assert!(body.contains("Dependabot alert [#88]"));
        assert!(body.contains("P0, due Nov 12"));
        assert!(!body.contains('→') && !body.to_lowercase().contains("phase"));
    }

    /// A major bump with a breaking API change: the ticket hands the coder
    /// the changelog's breaking change, the call site to update, the
    /// lockfile's own command and the checks to run; the pull request's
    /// "What to check" says, per package, what changed and that CI fails.
    #[test]
    fn a_major_bump_carries_its_breaking_changes_to_the_coder_and_the_reviewer() {
        use crate::upgrade_notes::{self as un, CallSite, CiState, PackageNotes, WhatToCheck};
        let changelog = "# Changelog\n\n## 3.0.0\n### Breaking Changes\n- `parse()` is removed: use `parseAsync()`.\n- The `strict` option now defaults to true.\n\n## 2.5.0\n- Added things\n";
        let mut n = PackageNotes {
            package: "parser".into(),
            ecosystem: "npm".into(),
            from: "2.4.1".into(),
            to: "3.0.0".into(),
            major: true,
            manifest: "package.json".into(),
            lockfile: "pnpm-lock.yaml".into(),
            lock_command: "pnpm install --lockfile-only --ignore-scripts".into(),
            ..Default::default()
        };
        un::fill(
            &mut n,
            "`CHANGELOG.md` of acme/parser",
            "",
            &un::changelog_between(changelog, "2.4.1", "3.0.0"),
        );
        n.call_sites = vec![CallSite {
            api: "parse".into(),
            file: "src/load.ts".into(),
            line: 12,
            text: "const doc = parse(text);".into(),
        }];
        let unit = FixUnit {
            repo: "acme/web".into(),
            ecosystem: "npm".into(),
            bundle: true,
            branch: "coderhelm/security-acme-web".into(),
            bumps: vec![
                Bump {
                    package: "parser".into(),
                    from: "2.4.1".into(),
                    to: "3.0.0".into(),
                    major: true,
                    manifest: "package.json".into(),
                },
                Bump {
                    package: "undici".into(),
                    from: "6.19.2".into(),
                    to: "6.21.1".into(),
                    major: false,
                    manifest: "package.json".into(),
                },
            ],
            ..Default::default()
        };
        let cfg = SecurityConfig::default();
        assert_eq!(cfg.major_bumps, MajorBumps::FixInPr);
        let body = ticket_body_with(&unit, &[], &cfg, &[n.clone()]);
        for want in [
            "## Upgrade notes",
            "### `parser` 2.4.1 to 3.0.0 (major version)",
            "`parse()` is removed: use `parseAsync()`",
            "`src/load.ts:12` uses `parse`",
            "`pnpm-lock.yaml` is written by `pnpm install --lockfile-only",
            "Never write or edit a lockfile yourself",
            "update every call site in this same change",
            "change every call site of the APIs it changed",
            "call run_checks (build, type check, tests)",
            "`### Not fixed`",
        ] {
            assert!(body.contains(want), "missing {want:?} in:\n{body}");
        }
        assert!(!body.contains("lockfile-only update within the allowed range"));
        assert!(!body.contains('→') && !body.to_lowercase().contains("phase"));

        let f1 = Finding {
            package: "parser".into(),
            version: "2.4.1".into(),
            ..finding("a")
        };
        let f2 = Finding {
            package: "undici".into(),
            version: "6.19.2".into(),
            ..finding("b")
        };
        let st = FindingState::default();
        let check = WhatToCheck {
            notes: vec![n],
            files: vec![
                "package.json".into(),
                "pnpm-lock.yaml".into(),
                "src/load.ts".into(),
            ],
            ci: CiState {
                state: "failing".into(),
                failing: vec!["test".into()],
                checks: vec!["build".into(), "test".into()],
            },
            ..Default::default()
        };
        let pr = pr_body_with(
            &unit,
            &[(&f1, &st), (&f2, &st)],
            "Moved to parseAsync.",
            &check,
        );
        for want in [
            "## What to check",
            "### `parser` 2.4.1 to 3.0.0 (major version)",
            "### `undici` 6.19.2 to 6.21.1",
            "Breaking changes found: 2",
            "`src/load.ts:12` (`parse`): changed in this pull request",
            "Look at (runtime or configuration): The `strict` option now defaults to true.",
            "**Files touched** (3)",
            "CI fails on this pull request: `test`",
            "## Proof\n\nCI fails on this pull request (`test`), so it stays a draft",
        ] {
            assert!(pr.contains(want), "missing {want:?} in:\n{pr}");
        }
        assert!(!pr.contains("CI passes"));
        let order = [
            "## Summary",
            "## Change",
            "## What to check",
            "## Proof",
            "## Closes",
        ];
        let at: Vec<usize> = order.iter().map(|h| pr.find(h).unwrap()).collect();
        assert!(at.windows(2).all(|w| w[0] < w[1]), "{at:?}");
    }

    #[test]
    fn units_group_by_tier_cadence_and_skip_what_cannot_open() {
        let cfg = SecurityConfig {
            enabled: true,
            dry_run: false,
            bundle: Bundle::PerPackage,
            ..Default::default()
        };
        let now = t("2026-11-10T10:00:00Z");
        let st = FindingState::default();
        let mut a = finding("a");
        a.tier = Some(Tier::P0);
        let mut b = finding("b");
        b.tier = Some(Tier::P0);
        b.advisory.ids = vec!["CVE-2026-2".into()];
        b.advisory.primary = "CVE-2026-2".into();
        b.fixed_version = Some("6.22.0".into());
        let mut c = finding("c");
        c.tier = Some(Tier::P2);
        c.package = "tar".into();
        let mut d = finding("d");
        d.tier = Some(Tier::P2);
        d.package = "ws".into();
        let mut pending = finding("e");
        pending.verdict = Verdict::Pending;
        pending.tier = Some(Tier::P0);
        let mut nofix = finding("f");
        nofix.fixed_version = None;
        nofix.tier = Some(Tier::P0);
        let mut dismissed = finding("g");
        dismissed.status = Status::Dismissed;
        dismissed.tier = Some(Tier::P0);
        let all: Vec<(Finding, FindingState)> = [a, b, c, d, pending, nofix, dismissed]
            .into_iter()
            .map(|f| (f, st.clone()))
            .collect();
        let units = plan_units(&all, &cfg, now);
        assert_eq!(units.len(), 2);
        let one = units.iter().find(|u| !u.grouped).unwrap();
        // Two advisories on undici: one PR, to the version that clears both.
        assert_eq!(one.finding_ids, vec!["a", "b"]);
        assert_eq!(one.bumps.len(), 1);
        assert_eq!(one.bumps[0].to, "6.22.0");
        assert_eq!(one.key, "undici@6.22.0");
        let group = units.iter().find(|u| u.grouped).unwrap();
        assert_eq!(group.finding_ids, vec!["c", "d"]);
        assert_eq!(group.bumps.len(), 2);
        assert!(group.ticket.starts_with("SEC-"));
        // An ignore keeps it out.
        let ignoring = SecurityConfig {
            ignore: vec![Ignore {
                advisory: "cve-2026-31337".into(),
                repo: None,
                reason: "build only".into(),
                until: "2026-12-31".into(),
                by: "a@b".into(),
            }],
            ..cfg.clone()
        };
        let units = plan_units(&all, &ignoring, now);
        assert!(units
            .iter()
            .all(|u| !u.finding_ids.contains(&"a".to_string())));
        // A tier turned off opens nothing.
        let off = SecurityConfig {
            open_prs: TierMap {
                p0: Cadence::Off,
                p1: Cadence::Off,
                p2: Cadence::Off,
                p3: Cadence::Off,
            },
            ..cfg
        };
        assert!(plan_units(&all, &off, now).is_empty());
    }

    #[test]
    fn a_dry_run_previews_and_opens_nothing() {
        let cfg = SecurityConfig {
            enabled: true,
            dry_run: true,
            bundle: Bundle::PerPackage,
            ..Default::default()
        };
        assert!(!cfg.acts(), "preview first opens and posts nothing");
        assert!(!SecurityConfig::default().acts(), "off until turned on");
        let mut f = finding("a");
        f.tier = Some(Tier::P0);
        let p = preview(
            &[(f, FindingState::default())],
            &cfg,
            t("2026-11-10T10:00:00Z"),
        );
        assert_eq!(p["would_open"].as_array().unwrap().len(), 1);
        assert_eq!(
            p["would_open"][0]["title"],
            "fix(deps): bump undici 6.19.2 to 6.21.1 [SECURITY] (CVE-2026-31337)"
        );
        assert_eq!(p["would_post"].as_array().unwrap().len(), 1);
    }

    #[test]
    fn never_a_second_card() {
        let cfg = SecurityConfig::default();
        let mut f = finding("a");
        f.tier = Some(Tier::P0);
        f.due_at = "2026-11-13T10:00:00Z".into();
        let mut st = FindingState::default();
        // No escalation before the first card.
        assert_eq!(escalation(&f, &st, &cfg, t("2026-11-12T00:00:00Z")), None);
        st.cards.push("new".into());
        assert_eq!(escalation(&f, &st, &cfg, t("2026-11-11T09:00:00Z")), None);
        assert_eq!(
            escalation(&f, &st, &cfg, t("2026-11-11T22:00:00Z")),
            Some(Stage::Half)
        );
        st.cards.push("half".into());
        assert_eq!(escalation(&f, &st, &cfg, t("2026-11-12T00:00:00Z")), None);
        assert_eq!(
            escalation(&f, &st, &cfg, t("2026-11-13T10:00:00Z")),
            Some(Stage::Deadline)
        );
        st.cards.push("deadline".into());
        assert_eq!(escalation(&f, &st, &cfg, t("2026-11-20T00:00:00Z")), None);
        // A handled finding never posts, whatever is left.
        let fresh = FindingState {
            cards: vec!["new".into()],
            ..Default::default()
        };
        for s in [Status::Dismissed, Status::Fixed, Status::Withdrawn] {
            f.status = s;
            assert_eq!(
                escalation(&f, &fresh, &cfg, t("2026-11-20T00:00:00Z")),
                None
            );
            let p = preview(
                &[(f.clone(), FindingState::default())],
                &cfg,
                t("2026-11-10T10:00:00Z"),
            );
            assert!(p["would_post"].as_array().unwrap().is_empty());
        }
        // A tier that doesn't post has no card to escalate.
        f.status = Status::Open;
        f.tier = Some(Tier::P2);
        assert_eq!(
            escalation(&f, &fresh, &cfg, t("2026-12-20T00:00:00Z")),
            None
        );
        assert_eq!(card_claim_sk("abc", "new"), "ALERT_POSTED#SEC#abc#new");
    }

    #[test]
    fn a_withdrawn_advisory_closes_only_its_own_open_prs() {
        let now = t("2026-11-10T10:00:00Z");
        let mut f = finding("a");
        f.status = Status::PrOpen;
        f.pr = Some(PrRef {
            number: 7,
            state: "open".into(),
            ..Default::default()
        });
        let st = FindingState::default();
        let w = Observation {
            repo: f.repo.clone(),
            manifest: f.manifest.clone(),
            package: f.package.clone(),
            advisory: AdvisoryRecord {
                ids: f.advisory.ids.clone(),
                withdrawn: true,
                ..Default::default()
            },
            ..Default::default()
        };
        let (f, st, _) = apply(Some((f, st)), &w, now);
        assert_eq!(f.status, Status::Withdrawn);
        assert_eq!(
            prs_to_close_on_withdraw(&[(f.clone(), st.clone())]),
            vec![("acme/web".to_string(), 7)]
        );
        // The same PR also fixes a live advisory: kept.
        let mut live = finding("b");
        live.status = Status::PrOpen;
        live.pr = f.pr.clone();
        assert!(prs_to_close_on_withdraw(&[
            (f.clone(), st.clone()),
            (live, FindingState::default())
        ])
        .is_empty());
        // Merged is left alone.
        let mut merged = f.clone();
        merged.pr = Some(PrRef {
            number: 7,
            state: "merged".into(),
            ..Default::default()
        });
        assert!(prs_to_close_on_withdraw(&[(merged, st)]).is_empty());
        // Only one of two ids withdrawn: still open.
        let mut g = finding("c");
        g.status = Status::Open;
        let half = Observation {
            advisory: AdvisoryRecord {
                ids: vec!["CVE-2026-31337".into()],
                withdrawn: true,
                ..Default::default()
            },
            ..w
        };
        let (g, _, _) = apply(Some((g, FindingState::default())), &half, now);
        assert_eq!(g.status, Status::Open);
    }

    #[test]
    fn settings_defaults_and_validation() {
        let c = SecurityConfig::default();
        assert!(!c.enabled && !c.dry_run);
        let v = serde_json::to_value(&c).unwrap();
        assert_eq!(v["open_prs"]["P1"], "hour");
        assert_eq!(v["repos"], "all");
        assert_eq!(v["major_bumps"], "fix_in_pr");
        let back: SecurityConfig =
            serde_json::from_value(json!({"enabled": true, "repos": ["acme/web"]})).unwrap();
        // Turned on without naming a choice: open PRs (the recommended
        // one), within the day's run, token and card limits.
        assert!(back.enabled && !back.dry_run);
        assert_eq!(back.max_fix_runs_per_day, MAX_FIX_RUNS_PER_DAY);
        assert_eq!(back.repos, Repos::List(vec!["acme/web".into()]));
        assert!(back.repos.includes("ACME/web") && !back.repos.includes("acme/api"));
        assert!(c.validate().is_ok());
        let bad = SecurityConfig {
            due_days: TierMap {
                p0: 0,
                ..c.due_days.clone()
            },
            ..c.clone()
        };
        assert!(bad.validate().is_err());
        let bad = SecurityConfig {
            due_days: TierMap {
                p3: 366,
                ..c.due_days.clone()
            },
            ..c.clone()
        };
        assert!(bad.validate().is_err());
        let bad = SecurityConfig {
            labels: (0..21).map(|i| format!("l{i}")).collect(),
            ..c.clone()
        };
        assert!(bad.validate().is_err());
        let bad = SecurityConfig {
            labels: vec!["x".repeat(51)],
            ..c.clone()
        };
        assert!(bad.validate().is_err());
        let bad = SecurityConfig {
            labels: vec![" ".into()],
            ..c.clone()
        };
        assert!(bad.validate().is_err());
        let bad = SecurityConfig {
            ignore: vec![Ignore {
                advisory: "CVE-1".into(),
                reason: "".into(),
                until: "2027-01-01".into(),
                ..Default::default()
            }],
            ..c.clone()
        };
        assert!(bad.validate().is_err());
        assert!(serde_json::from_value::<SecurityConfig>(json!({"repos": "some"})).is_err());
    }

    #[test]
    fn inventory_parsers() {
        let sbom = json!({"sbom": {"packages": [
            {"name": "npm:undici", "versionInfo": "6.19.2", "externalRefs": [{"referenceType": "purl", "referenceLocator": "pkg:npm/undici@6.19.2"}]},
            {"name": "npm:@types/node", "versionInfo": "20.1.0", "externalRefs": [{"referenceType": "purl", "referenceLocator": "pkg:npm/%40types/node@20.1.0"}]},
            {"name": "maven", "externalRefs": [{"referenceType": "purl", "referenceLocator": "pkg:maven/org.apache.logging.log4j/log4j-core@2.14.1"}]},
            {"name": "range", "versionInfo": "^1.0", "externalRefs": [{"referenceType": "purl", "referenceLocator": "pkg:npm/left-pad"}]},
            {"name": "com.github.acme/web", "externalRefs": []}
        ]}});
        let deps = deps_from_sbom(&sbom);
        assert_eq!(deps.len(), 3);
        assert_eq!(deps[1].name, "@types/node");
        assert_eq!(deps[2].ecosystem, "Maven");
        assert_eq!(deps[2].name, "org.apache.logging.log4j:log4j-core");
        let df = "FROM --platform=$BUILDPLATFORM node:20.18.1-bookworm-slim AS build\nRUN x\nFROM build AS test\nFROM gcr.io/distroless/nodejs20@sha256:abc\nFROM scratch\nFROM ubuntu";
        assert_eq!(
            dockerfile_images(df),
            vec![
                ("node".to_string(), "20.18.1-bookworm-slim".to_string()),
                (
                    "gcr.io/distroless/nodejs20".to_string(),
                    "sha256:abc".to_string()
                ),
                ("ubuntu".to_string(), "latest".to_string()),
            ]
        );
        let lock = json!({"packages": {"": {}, "node_modules/undici": {"version": "6.19.2"}, "node_modules/jest": {"dev": true}, "node_modules/a/node_modules/jest": {}}});
        let s = npm_lock_scopes(&lock);
        assert_eq!(s["undici"], Scope::Runtime);
        assert_eq!(s["jest"], Scope::Runtime);
        let lock = json!({"packages": {"node_modules/vitest": {"devOptional": true}}});
        assert_eq!(npm_lock_scopes(&lock)["vitest"], Scope::Dev);
        let poetry = "[[package]]\nname = \"pytest\"\ncategory = \"dev\"\n\n[[package]]\nname = \"Django\"\ncategory = \"main\"\n";
        let p = poetry_lock_scopes(poetry);
        assert_eq!(p["pytest"], Scope::Dev);
        assert_eq!(p["django"], Scope::Runtime);
        assert!(
            is_dependency_file("web/pnpm-lock.yaml")
                && is_dependency_file("deploy/Dockerfile.prod")
        );
        assert!(!is_dependency_file("src/main.rs"));
    }

    #[test]
    fn dependabot_alerts_and_github_advisories_are_read() {
        let alert = json!({
            "number": 88, "state": "open", "html_url": "https://github.com/acme/web/security/dependabot/88",
            "dependency": {"package": {"ecosystem": "npm", "name": "undici"}, "manifest_path": "pnpm-lock.yaml", "scope": "runtime", "relationship": "transitive"},
            "security_advisory": {"ghsa_id": "GHSA-q9fx-2w5c-8m4r", "cve_id": "CVE-2026-31337", "summary": "Smuggling", "severity": "critical",
                "identifiers": [{"type": "GHSA", "value": "GHSA-q9fx-2w5c-8m4r"}, {"type": "CVE", "value": "CVE-2026-31337"}],
                "cvss_severities": {"cvss_v3": {"score": 9.1, "vector_string": "CVSS:3.1/AV:N"}, "cvss_v4": {"score": 0.0}},
                "epss": [{"percentage": 0.71, "percentile": 0.99}], "cwes": [{"cwe_id": "CWE-444"}]},
            "security_vulnerability": {"package": {"name": "undici"}, "vulnerable_version_range": "< 6.21.1", "first_patched_version": {"identifier": "6.21.1"}}
        });
        let o = observation_from_alert("acme/web", &alert).unwrap();
        assert_eq!(o.scope, Scope::Runtime);
        assert_eq!(o.relation, Relation::Transitive);
        assert_eq!(o.advisory.cvss, Some(9.1));
        assert_eq!(o.advisory.epss, Some(0.71));
        assert_eq!(o.advisory.fixed, vec!["6.21.1"]);
        assert_eq!(o.alert.as_ref().unwrap().number, 88);
        let deps = vec![
            Dep {
                ecosystem: "npm".into(),
                name: "undici".into(),
                version: "6.19.2".into(),
                manifest: "sbom".into(),
                scope: Scope::Unknown,
                path: vec![],
                bundled_in: None,
            },
            Dep {
                ecosystem: "npm".into(),
                name: "undici".into(),
                version: "6.21.1".into(),
                manifest: "web/package-lock.json".into(),
                scope: Scope::Runtime,
                path: vec![],
                bundled_in: None,
            },
        ];
        let adv = json!({"ghsa_id": "GHSA-q9fx-2w5c-8m4r", "vulnerabilities": [{"package": {"ecosystem": "npm", "name": "undici"}, "vulnerable_version_range": "< 6.21.1", "first_patched_version": "6.21.1"}]});
        let m = match_github_advisory("acme/web", &adv, &deps);
        assert_eq!(m.len(), 1);
        assert_eq!(m[0].version, "6.19.2");
        assert_eq!(m[0].advisory.fixed, vec!["6.21.1"]);
        let kev = kev_map(
            &json!({"vulnerabilities": [{"cveID": "CVE-2026-31337", "dueDate": "2026-11-24"}]}),
        );
        let mut f = finding("a");
        assert!(apply_kev(&mut f, &kev));
        assert!(f.advisory.kev && f.advisory.kev_due.as_deref() == Some("2026-11-24"));
        assert!(!apply_kev(&mut f, &kev));
        let e = epss_map(
            &json!({"data": [{"cve": "CVE-2026-31337", "epss": "0.71", "percentile": "0.99"}]}),
        );
        assert_eq!(e["CVE-2026-31337"], (0.71, 0.99));
        let many: Vec<String> = (0..400).map(|i| format!("CVE-2026-{i:05}")).collect();
        assert!(epss_batches(&many).iter().all(|b| b.len() <= 1900));
    }

    #[test]
    fn triage_answers_are_held_to_the_evidence() {
        let hits = vec![EvidenceLine {
            file: "src/proxy.ts".into(),
            line: 44,
            text: "fetch(upstream)".into(),
        }];
        let (v, e) = parse_triage(
            r#"Sure. {"verdict":"reachable","summary":"Called per request.","lines":[{"file":"src/proxy.ts","line":44},{"file":"made/up.ts","line":1}],"confidence":"high"}"#,
            &hits,
        );
        assert_eq!(v, Verdict::Reachable);
        assert_eq!(e.lines.len(), 1);
        assert_eq!(e.confidence, "high");
        // Reachable with nothing real to show: unknown.
        let (v, e) = parse_triage(
            r#"{"verdict":"reachable","lines":[{"file":"x","line":2}],"confidence":"high"}"#,
            &hits,
        );
        assert_eq!(v, Verdict::Unknown);
        assert_eq!(e.confidence, "low");
        let (v, _) = parse_triage("no json", &[]);
        assert_eq!(v, Verdict::Unknown);
        let mut f = finding("a");
        let st = FindingState {
            symbols: vec![
                "Parser.onHeadersComplete".into(),
                "(*Decoder).Decode".into(),
            ],
            ..Default::default()
        };
        assert_eq!(
            search_terms(&f, &st),
            vec!["undici", "onHeadersComplete", "Decode"]
        );
        let p = triage_prompt(&f, &st, &hits, 4000);
        assert!(p.contains("src/proxy.ts:44") && p.len() <= 4000);
        // The dependency list shows it fixed, or still vulnerable.
        let dep = |v: &str| Dep {
            ecosystem: "npm".into(),
            name: "undici".into(),
            version: v.into(),
            manifest: "sbom".into(),
            scope: Scope::Unknown,
            path: vec![],
            bundled_in: None,
        };
        assert!(fixed_by_inventory(&f, &[dep("6.21.1")]));
        assert!(!fixed_by_inventory(&f, &[dep("6.21.1"), dep("6.19.2")]));
        assert!(fixed_by_inventory(
            &f,
            &[Dep {
                name: "tar".into(),
                ..dep("1.0.0")
            }]
        ));
        assert!(!fixed_by_inventory(&f, &[]));
        let image = Dep {
            ecosystem: "docker".into(),
            name: "node".into(),
            ..dep("20")
        };
        assert!(
            !fixed_by_inventory(&f, &[image]),
            "no npm list says nothing"
        );
        assert_eq!(
            installed_version(&[dep("6.19.2"), dep("5.0.0")], "npm", "undici", "x").as_deref(),
            Some("5.0.0")
        );
        f.version.clear();
        assert!(!fixable(
            &f,
            &FindingState::default(),
            &SecurityConfig::default(),
            t("2026-11-10T10:00:00Z")
        ));
    }

    #[test]
    fn overview_counts_and_cards() {
        let now = t("2026-11-10T12:00:00Z");
        let mut a = finding("a");
        a.tier = Some(Tier::P0);
        a.due_at = "2026-11-12T10:00:00Z".into();
        let mut b = finding("b");
        b.status = Status::Fixed;
        b.updated_at = "2026-11-09T00:00:00Z".into();
        b.first_seen_at = "2026-11-09T10:00:00Z".into();
        b.verdict = Verdict::NotReachable;
        let st_b = FindingState {
            merged_at: Some("2026-11-10T05:00:00Z".into()),
            ..Default::default()
        };
        let v = overview_counts(&[(a.clone(), FindingState::default()), (b, st_b)], now);
        assert_eq!(v["counts"]["open"], 1);
        assert_eq!(v["counts"]["p0"], 1);
        assert_eq!(v["counts"]["due_7d"], 1);
        assert_eq!(v["counts"]["fixed_30d"], 1);
        assert_eq!(v["counts"]["noise_removed"], 1);
        assert_eq!(v["median_hours_to_merge_30d"], 19.0);
        let m = card(&a, Stage::New, "https://app/security/detail/?id=a", now);
        assert!(m
            .summary
            .contains("P0 security · web is affected by CVE-2026-31337"));
        assert!(!m.summary.contains('→'));
    }

    // ── Inventory to OSV, on GitHub's real shapes ──────────────────────

    const SBOM: &str = include_str!("security_testdata/github_sbom.json");
    const OSV_BATCH: &str = include_str!("security_testdata/osv_querybatch.json");
    const OSV_LODASH: &str = include_str!("security_testdata/osv_GHSA-35jh-r3h4-6jhm.json");
    const OSV_AXIOS: &str = include_str!("security_testdata/osv_GHSA-cph5-m8f7-6c5x.json");

    /// GitHub's SBOM (SPDX JSON with purl external refs): the repository's
    /// own package (`pkg:github/...`) is not a dependency, and versions that
    /// are ranges or partial (`3`, `^1.2.0`, `4.*.*`) are counted, not queried.
    #[test]
    fn github_sbom_lists_the_packages_and_leaves_out_the_repo_itself() {
        let sbom: Value = serde_json::from_str(SBOM).unwrap();
        let (deps, unpinned) = inventory_from_sbom(&sbom);
        let names: Vec<(&str, &str, &str)> = deps
            .iter()
            .map(|d| (d.ecosystem.as_str(), d.name.as_str(), d.version.as_str()))
            .collect();
        assert_eq!(
            names,
            vec![
                ("npm", "lodash", "4.17.20"),
                ("npm", "axios", "0.21.0"),
                ("npm", "left-pad", "1.3.0"),
                ("GitHub Actions", "example/deploy-action", "2.6.2"),
            ]
        );
        assert_eq!(
            unpinned, 3,
            "@scope/partial 3, ranged ^1.2.0, checkout 4.*.*"
        );
        assert!(!deps.iter().any(|d| d.name.contains("example-org/web")));
        let q = osv_queries(&deps);
        assert_eq!(
            q[0],
            json!({"package": {"name": "lodash", "ecosystem": "npm"}, "version": "4.17.20"})
        );
        assert!(
            exact_version("npm", "1.6.2-lts.1")
                && !exact_version("npm", "3")
                && !exact_version("npm", "main")
        );
    }

    /// The recorded answers of OSV's API (`querybatch`, then each record)
    /// for lodash 4.17.20 and axios 0.21.0 make findings: known vulnerable
    /// versions are matched, and an unaffected package gets nothing.
    #[test]
    fn known_vulnerable_versions_match_osvs_recorded_answers() {
        let sbom: Value = serde_json::from_str(SBOM).unwrap();
        let deps = deps_from_sbom(&sbom);
        let npm: Vec<Dep> = deps
            .iter()
            .filter(|d| d.ecosystem == "npm")
            .cloned()
            .collect();
        // The recorded batch was asked for lodash, axios, left-pad in order.
        let batch: Value = serde_json::from_str(OSV_BATCH).unwrap();
        let ids = |i: usize| -> Vec<String> {
            batch["results"][i]["vulns"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|v| v["id"].as_str().map(String::from))
                .collect()
        };
        assert!(
            ids(0).contains(&"GHSA-35jh-r3h4-6jhm".to_string()),
            "lodash command injection"
        );
        assert!(
            ids(1).contains(&"GHSA-cph5-m8f7-6c5x".to_string()),
            "axios ReDoS"
        );
        assert!(ids(1).len() >= 20, "axios 0.21.0 has many advisories");
        assert!(ids(2).is_empty(), "left-pad 1.3.0 has none");
        let lodash: Value = serde_json::from_str(OSV_LODASH).unwrap();
        let axios: Value = serde_json::from_str(OSV_AXIOS).unwrap();
        let mut findings: Vec<(Finding, FindingState)> = vec![];
        for (dep, rec) in [(&npm[0], &lodash), (&npm[1], &axios)] {
            let adv = advisory_from_osv(rec, &dep.ecosystem, &dep.name)
                .expect("the record names the package");
            let affected = rec["affected"]
                .as_array()
                .unwrap()
                .iter()
                .find(|a| a["package"]["name"] == dep.name.as_str())
                .unwrap();
            assert!(
                osv_affects(affected, &dep.version),
                "{} {}",
                dep.name,
                dep.version
            );
            let o = Observation {
                repo: "example-org/web".into(),
                manifest: dep.manifest.clone(),
                ecosystem: dep.ecosystem.clone(),
                package: dep.name.clone(),
                version: dep.version.clone(),
                advisory: adv,
                scope: dep.scope,
                ..Default::default()
            };
            let (f, st, created) = apply(None, &o, Utc::now());
            assert!(created);
            findings.push((f, st));
        }
        let (l, _) = &findings[0];
        assert!(l.advisory.ids.contains(&"CVE-2021-23337".to_string()));
        assert_eq!(l.fixed_version.as_deref(), Some("4.17.21"));
        assert!(
            l.advisory
                .cvss_vector
                .as_deref()
                .is_some_and(|v| v.starts_with("CVSS:3.1/")),
            "OSV's vector is kept without a score"
        );
        let (a, _) = &findings[1];
        assert_eq!(a.fixed_version.as_deref(), Some("0.21.2"));
        assert_eq!(a.advisory.source, "osv");
        // Not yet read for reachability: high, but never P0 on its own.
        let cfg = SecurityConfig::default();
        for (f, st) in findings.iter_mut() {
            retier(f, st, &cfg);
            assert_ne!(f.tier, Some(Tier::P0));
            assert!(f.tier_provisional);
        }
    }

    /// The live call, for a person to run: `cargo test -p common -- --ignored osv_live`.
    #[tokio::test]
    #[ignore]
    async fn osv_live_matches_lodash_and_axios() {
        let r: Value = reqwest::Client::new()
            .post(format!("{OSV_API}/v1/querybatch"))
            .json(&json!({"queries": [
                {"package": {"name": "lodash", "ecosystem": "npm"}, "version": "4.17.20"},
                {"package": {"name": "axios", "ecosystem": "npm"}, "version": "0.21.0"}]}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let has = |i: usize, id: &str| {
            r["results"][i]["vulns"]
                .as_array()
                .unwrap()
                .iter()
                .any(|v| v["id"] == id)
        };
        assert!(has(0, "GHSA-35jh-r3h4-6jhm") && has(1, "GHSA-cph5-m8f7-6c5x"));
    }

    #[test]
    fn a_failed_sbom_read_says_why_in_plain_words() {
        let off = sbom_failure(404, &json!({"message": "Not Found"}));
        assert_eq!(off.state, "graph_off");
        assert!(off.reason.contains("Settings, Code security"));
        let slow = sbom_failure(500, &json!({"message": "Request timed out"}));
        assert_eq!(slow.state, "error");
        assert!(slow.reason.contains("500") && slow.reason.contains("timed out"));
    }

    // ── Groups ─────────────────────────────────────────────────────────

    fn adv_finding(
        id: &str,
        pkg: &str,
        ver: &str,
        fixed: Option<&str>,
        tier: Tier,
        due: &str,
    ) -> (Finding, FindingState) {
        let mut f = finding(id);
        f.package = pkg.into();
        f.version = ver.into();
        f.fixed_version = fixed.map(String::from);
        f.advisory.primary = format!("GHSA-{id}");
        f.advisory.ids = vec![format!("GHSA-{id}")];
        f.tier = Some(tier);
        f.due_at = due.into();
        (f, FindingState::default())
    }

    /// One fix is one row: a package at one version with every advisory the
    /// bump clears; the worst advisory sets the tier and the due date, and
    /// the fix is the highest version any advisory needs.
    #[test]
    fn findings_group_by_package_version_with_the_worst_tier() {
        let fs = vec![
            adv_finding(
                "a",
                "tar",
                "6.2.1",
                Some("6.2.2"),
                Tier::P2,
                "2026-12-10T00:00:00Z",
            ),
            adv_finding(
                "b",
                "tar",
                "6.2.1",
                Some("7.5.21"),
                Tier::P1,
                "2026-11-17T00:00:00Z",
            ),
            adv_finding("c", "tar", "6.2.1", None, Tier::P3, "2027-02-08T00:00:00Z"),
            adv_finding(
                "d",
                "qs",
                "6.14.0",
                Some("6.14.2"),
                Tier::P3,
                "2027-02-08T00:00:00Z",
            ),
        ];
        let g = groups(&fs);
        assert_eq!(g.len(), 2);
        assert_eq!(g[0].package, "tar");
        assert_eq!(g[0].tier, Some(Tier::P1));
        assert_eq!(g[0].due_at, "2026-11-17T00:00:00Z");
        assert_eq!(g[0].fixed_version.as_deref(), Some("7.5.21"));
        assert_eq!(g[0].no_fix, 1);
        assert_eq!(g[0].advisories.len(), 3);
        assert_eq!(
            g[0].advisories[0].tier,
            Some(Tier::P1),
            "worst advisory first"
        );
        let o = overview_counts(&fs, Utc::now());
        assert_eq!(o["groups"]["open"], 2);
        assert_eq!(o["groups"]["p1"], 1);
        assert_eq!(o["counts"]["open"], 4, "advisories still counted second");
    }

    // ── Dependabot access ──────────────────────────────────────────────

    #[test]
    fn dependabot_access_tells_the_three_causes_apart() {
        let not_accessible = json!({"message": "Resource not accessible by integration"});
        let lacks = dependabot_access(403, &not_accessible, Some(false), true);
        assert_eq!(lacks.state, "not_accepted");
        assert!(lacks.reason.contains("hasn't accepted"));
        let app = dependabot_access(403, &not_accessible, None, false);
        assert_eq!(app.state, "no_permission");
        assert!(app.reason.contains("Permissions and events"));
        let off = dependabot_access(
            403,
            &json!({"message": "Dependabot alerts are disabled for this repository."}),
            Some(true),
            false,
        );
        assert_eq!(off.state, "off");
        assert!(off.reason.contains("turned off for this repo"));
        assert_eq!(
            dependabot_access(200, &Value::Null, Some(true), false).state,
            "on"
        );
        // The team shows the one that needs a person first.
        let t = team_dependabot([&off, &lacks]).unwrap();
        assert_eq!(t.state, "not_accepted");
    }

    const VAGUE: &str = "didn't answer";

    #[test]
    fn dependabot_errors_name_what_github_said() {
        // What GitHub answers to a `page` parameter on this endpoint.
        let bad = dependabot_access(
            400,
            &json!({"message": "Pagination using the `page` parameter is not supported."}),
            Some(true),
            false,
        );
        assert_eq!(bad.state, "error");
        assert!(bad.reason.contains("400"), "{}", bad.reason);
        assert!(bad.reason.contains("`page` parameter"), "{}", bad.reason);
        assert!(!bad.reason.contains(VAGUE));
        let down = dependabot_access(502, &Value::Null, None, false);
        assert!(
            down.reason.contains("server error (502)"),
            "{}",
            down.reason
        );
        assert!(!down.reason.contains(VAGUE));
    }

    #[test]
    fn dependabot_unreached_names_the_cause() {
        let token = dependabot_unreached(&DependabotUnreached::Token(
            "the link doesn't cover this installation (broker_refused)".into(),
        ));
        assert_eq!(token.state, "error");
        assert!(token.reason.starts_with("The token service refused"));
        assert!(token.reason.contains("broker_refused"));
        let slow = dependabot_unreached(&DependabotUnreached::TimedOut);
        assert!(slow.reason.contains("timed out"));
        let conn = dependabot_unreached(&DependabotUnreached::Connect("dns error".into()));
        assert!(conn.reason.contains("couldn't connect") && conn.reason.contains("dns error"));
        let other = dependabot_unreached(&DependabotUnreached::Other("bad header".into()));
        assert!(other.reason.contains("bad header"));
        for a in [token, slow, conn, other] {
            assert!(!a.reason.contains(VAGUE), "{}", a.reason);
        }
    }

    #[test]
    fn the_advisory_poll_reads_from_the_last_poll_with_an_overlap() {
        let now = DateTime::parse_from_rfc3339("2026-11-11T06:00:00Z")
            .unwrap()
            .with_timezone(&Utc);
        assert_eq!(advisory_poll_since(None, now), "2026-11-10T06:00:00Z");
        assert_eq!(
            advisory_poll_since(Some("2026-11-11T05:00:00+00:00"), now),
            "2026-11-11T04:50:00Z"
        );
        // A long-stopped install reads a week at most.
        assert_eq!(
            advisory_poll_since(Some("2026-10-01T00:00:00Z"), now),
            "2026-11-04T06:00:00Z"
        );
        assert_eq!(
            advisory_poll_since(Some("garbage"), now),
            "2026-11-10T06:00:00Z"
        );
        let p = advisories_poll_path("2026-11-11T04:50:00Z", None);
        assert_eq!(
            p,
            "/advisories?updated=%3E%3D2026-11-11T04%3A50%3A00Z&per_page=100&sort=updated&direction=asc"
        );
        assert!(advisories_poll_path("x", Some("abc")).ends_with("&after=abc"));
    }

    #[test]
    fn the_advisory_poll_resumes_at_its_checkpoint() {
        let now = DateTime::parse_from_rfc3339("2026-11-11T06:00:00Z")
            .unwrap()
            .with_timezone(&Utc);
        // Never reached the end: a day back, behind.
        let first = advisory_poll_start(None, None, None, now);
        assert_eq!(first.since, "2026-11-10T06:00:00Z");
        assert!(first.behind && first.after.is_none());
        // Reached the end last hour: caught up, with the overlap.
        let caught = advisory_poll_start(Some("2026-11-11T05:00:00Z"), None, Some(""), now);
        assert_eq!(caught.since, "2026-11-11T04:50:00Z");
        assert!(!caught.behind);
        // A checkpoint wins over the last full poll, and keeps its cursor.
        let resumed = advisory_poll_start(
            Some("2026-11-09T00:00:00Z"),
            Some("2026-11-10T14:03:07Z"),
            Some("Y3Vy"),
            now,
        );
        assert_eq!(resumed.since, "2026-11-10T14:03:07Z");
        assert_eq!(resumed.after.as_deref(), Some("Y3Vy"));
        assert!(resumed.behind);
        // Older than a week: from the floor, the cursor (for another time) dropped.
        let old = advisory_poll_start(None, Some("2026-10-01T00:00:00Z"), Some("Y3Vy"), now);
        assert_eq!(old.since, "2026-11-04T06:00:00Z");
        assert_eq!(old.after, None);
    }

    #[test]
    fn the_advisory_checkpoint_moves_forward_or_keeps_the_cursor() {
        let page = |times: &[&str]| -> Vec<Value> {
            times.iter().map(|t| json!({ "updated_at": t })).collect()
        };
        // Moved past `since`: the last time read, no cursor needed.
        assert_eq!(
            advisory_poll_checkpoint(
                "2026-11-10T06:00:00Z",
                &page(&["2026-11-10T06:00:00Z", "2026-11-10T07:30:00Z"]),
                "c2"
            ),
            ("2026-11-10T07:30:00Z".to_string(), None)
        );
        // A whole page at `since`: the same time with the cursor, or it loops.
        assert_eq!(
            advisory_poll_checkpoint(
                "2026-11-10T06:00:00Z",
                &page(&["2026-11-10T06:00:00Z", "2026-11-10T06:00:00Z"]),
                "c2"
            ),
            ("2026-11-10T06:00:00Z".to_string(), Some("c2".to_string()))
        );
        assert_eq!(
            advisory_poll_checkpoint("2026-11-10T06:00:00Z", &[], "c2"),
            ("2026-11-10T06:00:00Z".to_string(), Some("c2".to_string()))
        );
    }

    #[test]
    fn dependabot_pages_by_cursor_never_by_page_number() {
        let first = dependabot_alerts_path("o/r", None);
        assert_eq!(
            first,
            "/repos/o/r/dependabot/alerts?state=open&per_page=100"
        );
        assert!(!first.contains("&page="));
        let next = dependabot_alerts_path("o/r", Some("Y3Vyc29y+/=="));
        assert!(!next.contains("&page="));
        assert!(next.ends_with("&after=Y3Vyc29y%2B%2F%3D%3D"), "{next}");
        // The cursor round-trips through GitHub's Link header.
        let link = "<https://api.github.com/repositories/1/dependabot/alerts?state=open&per_page=100&after=Y3Vyc29y%2B%2F%3D%3D>; rel=\"next\", <https://api.github.com/repositories/1/dependabot/alerts?per_page=100&before=Zm9v>; rel=\"prev\"";
        assert_eq!(
            dependabot_next_cursor(Some(link)).as_deref(),
            Some("Y3Vyc29y+/==")
        );
        // The last page: only prev, or no header.
        let last =
            "<https://api.github.com/repositories/1/dependabot/alerts?before=Zm9v>; rel=\"prev\"";
        assert_eq!(dependabot_next_cursor(Some(last)), None);
        assert_eq!(dependabot_next_cursor(None), None);
    }

    // ── Triage without the model ───────────────────────────────────────

    #[test]
    fn triage_settles_without_the_model_where_it_can() {
        let st = FindingState::default();
        let mut f = finding("t");
        f.scope = Scope::Dev;
        assert_eq!(
            settle_without_model(&f, &st, 5, 2, &[]).unwrap().0,
            Verdict::NotLoaded
        );
        f.scope = Scope::Unknown;
        let (v, e) = settle_without_model(&f, &st, 0, 0, &["undici".into()]).unwrap();
        assert_eq!(v, Verdict::Unknown);
        assert!(e.summary.contains("names no functions"), "{}", e.summary);
        assert!(
            settle_without_model(&f, &st, 3, 2, &["undici".into()]).is_none(),
            "code names it: the model reads it"
        );
        assert_eq!(
            unknown_reason("tar", 3, &[]),
            "tar is imported in 3 files, but the advisory names no functions to look for."
        );
        // The same advisories and code lines give the same key; new code doesn't.
        let a = finding("k");
        let line = |t: &str| EvidenceLine {
            file: "src/a.ts".into(),
            line: 1,
            text: t.into(),
        };
        assert_eq!(
            group_triage_key(&[&a], &[line("import x")]),
            group_triage_key(&[&a], &[line("import x")])
        );
        assert_ne!(
            group_triage_key(&[&a], &[line("import x")]),
            group_triage_key(&[&a], &[line("import y")])
        );
    }

    // ── Daily limits ───────────────────────────────────────────────────

    /// Two sweeps at once never start more runs than the day's limit: the
    /// slot is taken atomically (a conditional ADD in DynamoDB).
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn sweeps_at_once_never_start_more_than_the_limit() {
        let slots = std::sync::Arc::new(MemorySlots::default());
        let cfg = std::sync::Arc::new(SecurityConfig::default());
        let mut tasks = vec![];
        for _ in 0..2 {
            let (slots, cfg) = (slots.clone(), cfg.clone());
            tasks.push(tokio::spawn(async move {
                let mut started = 0;
                for _ in 0..20 {
                    if admit_run(slots.as_ref(), &cfg, "20261111", false).await == Admit::Start {
                        started += 1;
                    }
                }
                started
            }));
        }
        let mut total = 0;
        for t in tasks {
            total += t.await.unwrap();
        }
        assert_eq!(total, MAX_FIX_RUNS_PER_DAY as usize);
        // A new day starts again.
        assert_eq!(
            admit_run(slots.as_ref(), &cfg, "20261112", false).await,
            Admit::Start
        );
        assert_eq!(
            admit_run(slots.as_ref(), &cfg, "20261111", false).await,
            Admit::Wait("Waiting: today's 3 fix runs are used. Next starts tomorrow.".into())
        );
    }

    #[tokio::test]
    async fn the_token_limit_and_a_busy_repo_stop_new_runs() {
        let slots = MemorySlots::default();
        let cfg = SecurityConfig::default();
        slots
            .tokens
            .lock()
            .unwrap()
            .insert("20261111".into(), MAX_FIX_TOKENS_PER_DAY);
        let w = admit_run(&slots, &cfg, "20261111", false).await;
        assert_eq!(w, Admit::Wait(waiting_tokens(MAX_FIX_TOKENS_PER_DAY)));
        assert_eq!(
            *slots.runs.lock().unwrap().get("20261111").unwrap_or(&0),
            0,
            "no slot taken"
        );
        assert_eq!(
            admit_run(&slots, &cfg, "20261112", true).await,
            Admit::Wait(WAITING_REPO.into())
        );
        let none = SecurityConfig {
            max_fix_runs_per_day: 0,
            ..Default::default()
        };
        assert!(matches!(
            admit_run(&slots, &none, "20261113", false).await,
            Admit::Wait(_)
        ));
        assert!(
            !RunKind::Adopt.counts() && !RunKind::IssueOnly.counts() && RunKind::Run.counts(),
            "adopting or an issue costs no run"
        );
    }

    #[test]
    fn p0_runs_first_then_the_soonest_due() {
        let fs = vec![
            adv_finding(
                "p2",
                "qs",
                "6.14.0",
                Some("6.14.2"),
                Tier::P2,
                "2026-11-12T00:00:00Z",
            ),
            adv_finding(
                "p0",
                "tar",
                "6.2.1",
                Some("7.5.21"),
                Tier::P0,
                "2026-11-14T00:00:00Z",
            ),
            adv_finding(
                "p1",
                "undici",
                "6.19.2",
                Some("6.21.1"),
                Tier::P1,
                "2026-11-13T00:00:00Z",
            ),
        ];
        let mut units: Vec<FixUnit> = fs
            .iter()
            .map(|(f, _)| FixUnit {
                finding_ids: vec![f.id.clone()],
                key: f.id.clone(),
                ..Default::default()
            })
            .collect();
        order_units(&mut units, &fs);
        let order: Vec<&str> = units.iter().map(|u| u.key.as_str()).collect();
        assert_eq!(order, vec!["p0", "p1", "p2"]);
    }

    #[test]
    fn cards_past_the_days_limit_go_into_one_digest() {
        let fs: Vec<(Finding, FindingState)> = (0..14)
            .map(|i| {
                adv_finding(
                    &format!("c{i}"),
                    "pkg",
                    &format!("1.0.{i}"),
                    None,
                    if i < 2 { Tier::P0 } else { Tier::P1 },
                    "2026-11-17T00:00:00Z",
                )
            })
            .collect();
        let refs: Vec<&Finding> = fs.iter().rev().map(|(f, _)| f).collect();
        let (now, later) = card_budget(refs, 0, MAX_CARDS_PER_DAY);
        assert_eq!(now.len(), 10);
        assert_eq!(later.len(), 4);
        assert!(
            now.iter().take(2).all(|f| f.tier == Some(Tier::P0)),
            "P0 cards first"
        );
        let (now2, later2) =
            card_budget(fs.iter().map(|(f, _)| f).collect(), 10, MAX_CARDS_PER_DAY);
        assert!(now2.is_empty() && later2.len() == 14);
        let d = digest_card(&later, "https://app.example.com/security", 10);
        assert!(d.summary.contains("4 more findings"));
    }

    #[test]
    fn the_policy_bounds_the_limits_and_defaults_to_opening_prs() {
        let d = SecurityConfig::default();
        assert!(!d.enabled, "off until a team turns it on");
        assert!(!d.dry_run, "turned on, it opens fix PRs (recommended)");
        assert_eq!(
            (
                d.max_fix_runs_per_day,
                d.max_fix_tokens_per_day,
                d.triage_tokens_per_day,
                d.max_cards_per_day
            ),
            (3, 2_000_000, 400_000, 10)
        );
        assert!(SecurityConfig {
            max_fix_runs_per_day: 21,
            ..Default::default()
        }
        .validate()
        .is_err());
        assert!(SecurityConfig {
            max_fix_runs_per_day: 20,
            ..Default::default()
        }
        .validate()
        .is_ok());
        assert!(SecurityConfig {
            triage_tokens_per_day: MAX_TRIAGE_TOKENS_PER_DAY + 1,
            ..Default::default()
        }
        .validate()
        .is_err());
        // A config saved before the limits existed reads with the defaults.
        let old = SecurityConfig::from_json(r#"{"enabled": true, "dry_run": false}"#).unwrap();
        assert_eq!(old.max_fix_runs_per_day, 3);
    }

    #[test]
    fn insights_count_opened_fixed_prs_and_spend_per_day() {
        let now = DateTime::parse_from_rfc3339("2026-11-20T12:00:00Z")
            .unwrap()
            .with_timezone(&Utc);
        let mut a = adv_finding(
            "i1",
            "tar",
            "6.2.1",
            Some("7.5.21"),
            Tier::P1,
            "2026-11-17T00:00:00Z",
        );
        a.0.first_seen_at = "2026-11-10T10:00:00Z".into();
        a.0.status = Status::Fixed;
        a.0.pr = Some(PrRef {
            number: 7,
            url: String::new(),
            ci: None,
            state: "merged".into(),
            adopted: false,
            ..Default::default()
        });
        a.1.pr_opened_at = Some("2026-11-10T12:00:00Z".into());
        a.1.merged_at = Some("2026-11-11T10:00:00Z".into());
        let mut b = adv_finding("i2", "qs", "6.14.0", None, Tier::P3, "2027-02-08T00:00:00Z");
        b.0.first_seen_at = "2026-11-10T11:00:00Z".into();
        let spend = BTreeMap::from([("2026-11-10".to_string(), 13_516u64)]);
        let v = insights(&[a, b], &spend, now, 30);
        let day = |d: &str| {
            v["days"]
                .as_array()
                .unwrap()
                .iter()
                .find(|x| x["date"] == d)
                .unwrap()
                .clone()
        };
        assert_eq!(day("2026-11-10")["opened"], 2);
        assert_eq!(day("2026-11-10")["prs_opened"], 1);
        assert_eq!(day("2026-11-10")["tokens"], 13_516);
        assert_eq!(day("2026-11-11")["fixed"], 1);
        assert_eq!(day("2026-11-11")["prs_merged"], 1);
        assert_eq!(v["median_hours_to_fix"]["P1"]["median_hours"], 24.0);
        assert_eq!(v["totals"]["tokens_month"], 13_516);
    }

    /// A replay of stored findings (a DynamoDB query's JSON, with `finding`
    /// and `state` strings) through today's tiering:
    /// `SECFIX_REPLAY=findings.json cargo test -p common -- --ignored replay --nocapture`.
    #[test]
    #[ignore]
    fn replay_stored_findings_through_the_tiers() {
        let Ok(path) = std::env::var("SECFIX_REPLAY") else {
            return;
        };
        let v: Value = serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
        let mut fs: Vec<(Finding, FindingState)> = vec![];
        for i in v["Items"].as_array().unwrap() {
            let f: Finding = serde_json::from_str(i["finding"]["S"].as_str().unwrap()).unwrap();
            let st: FindingState =
                serde_json::from_str(i["state"]["S"].as_str().unwrap_or("{}")).unwrap_or_default();
            fs.push((f, st));
        }
        let cfg = SecurityConfig::default();
        let mut repos: Vec<String> = fs.iter().map(|(f, _)| f.repo.clone()).collect();
        repos.sort();
        repos.dedup();
        for repo in repos {
            let mut before: BTreeMap<String, usize> = BTreeMap::new();
            let mut after: BTreeMap<String, usize> = BTreeMap::new();
            let mut mine: Vec<(Finding, FindingState)> = vec![];
            for (f, st) in fs.iter().filter(|(f, _)| f.repo == repo) {
                *before
                    .entry(f.tier.map(|t| t.as_str()).unwrap_or("-").to_string())
                    .or_default() += 1;
                let mut f2 = f.clone();
                retier(&mut f2, st, &cfg);
                *after
                    .entry(f2.tier.map(|t| t.as_str()).unwrap_or("-").to_string())
                    .or_default() += 1;
                mine.push((f2, st.clone()));
            }
            let g = groups(&mine);
            let mut gt: BTreeMap<String, usize> = BTreeMap::new();
            for x in &g {
                *gt.entry(x.tier.map(|t| t.as_str()).unwrap_or("-").to_string())
                    .or_default() += 1;
            }
            println!(
                "{repo}: advisories before {before:?} after {after:?}; groups {} {gt:?}",
                g.len()
            );
        }
    }

    // ── Fix PRs a person asks for ──────────────────────────────────────

    fn asked() -> Vec<(Finding, FindingState)> {
        let mut v = vec![
            adv_finding(
                "t1",
                "tar",
                "6.2.1",
                Some("6.2.2"),
                Tier::P2,
                "2026-12-10T00:00:00Z",
            ),
            adv_finding(
                "t2",
                "tar",
                "6.2.1",
                Some("7.5.21"),
                Tier::P1,
                "2026-11-17T00:00:00Z",
            ),
            adv_finding(
                "t3",
                "tar",
                "6.2.1",
                Some("6.2.2"),
                Tier::P3,
                "2027-02-08T00:00:00Z",
            ),
            adv_finding(
                "p1",
                "protobufjs",
                "7.4.0",
                Some("7.5.4"),
                Tier::P2,
                "2026-12-10T00:00:00Z",
            ),
            adv_finding("nf", "qs", "6.14.0", None, Tier::P3, "2027-02-08T00:00:00Z"),
            adv_finding(
                "pr",
                "undici",
                "6.19.2",
                Some("6.21.1"),
                Tier::P1,
                "2026-11-17T00:00:00Z",
            ),
            adv_finding(
                "dm",
                "minimist",
                "1.2.5",
                Some("1.2.6"),
                Tier::P3,
                "2027-02-08T00:00:00Z",
            ),
        ];
        v[5].0.pr = Some(PrRef {
            number: 123,
            url: "https://github.com/acme/web/pull/123".into(),
            ci: Some("passing".into()),
            state: "open".into(),
            adopted: false,
            ..Default::default()
        });
        v[5].0.status = Status::PrOpen;
        v[6].0.status = Status::Dismissed;
        v
    }

    fn ids(v: &[&str]) -> Vec<String> {
        v.iter().map(|s| s.to_string()).collect()
    }

    /// Five advisories picked become two PRs: one per repository, package
    /// and version, bumped to the version that clears them all.
    #[test]
    fn picked_findings_become_one_pr_per_package_version() {
        let fs = asked();
        let per_package = SecurityConfig {
            bundle: Bundle::PerPackage,
            ..Default::default()
        };
        let (units, skipped) = manual_units(
            &fs,
            &ids(&["t1", "t2", "t3", "p1"]),
            &per_package,
            Utc::now(),
        );
        assert_eq!(units.len(), 2);
        let tar = units.iter().find(|u| u.bumps[0].package == "tar").unwrap();
        assert_eq!(tar.finding_ids, ids(&["t1", "t2", "t3"]));
        assert_eq!(
            tar.bumps[0].to, "7.5.21",
            "the version that clears every advisory"
        );
        assert_eq!(tar.key, "tar@7.5.21");
        assert!(tar.ticket.starts_with(TICKET_PREFIX));
        assert!(skipped.is_empty());
    }

    /// An open PR is linked instead of a new one; no fix, dismissed and fixed
    /// are skipped with the reason.
    #[test]
    fn picked_findings_that_cant_get_a_pr_are_skipped_with_why() {
        let fs = asked();
        let (units, skipped) = manual_units(
            &fs,
            &ids(&["pr", "nf", "dm", "gone"]),
            &SecurityConfig::default(),
            Utc::now(),
        );
        assert!(units.is_empty());
        assert_eq!(
            skipped,
            vec![
                Skipped {
                    finding_id: "pr".into(),
                    reason: "already has an open PR".into(),
                    pr_url: Some("https://github.com/acme/web/pull/123".into())
                },
                Skipped {
                    finding_id: "nf".into(),
                    reason: "no fixed version".into(),
                    pr_url: None
                },
                Skipped {
                    finding_id: "dm".into(),
                    reason: "dismissed".into(),
                    pr_url: None
                },
                Skipped {
                    finding_id: "gone".into(),
                    reason: "not found".into(),
                    pr_url: None
                },
            ]
        );
    }

    /// A person's request starts even in a dry run, within the day's limit:
    /// past it the units are queued with the reason, unless an admin raised
    /// today's limit for the request.
    #[tokio::test]
    async fn a_request_bypasses_dry_run_but_not_the_limit() {
        let fs: Vec<(Finding, FindingState)> = ["a", "b", "c", "d"]
            .iter()
            .enumerate()
            .map(|(i, p)| {
                let mut f = adv_finding(
                    p,
                    p,
                    "1.0.0",
                    Some("1.0.1"),
                    Tier::P2,
                    "2026-12-10T00:00:00Z",
                );
                f.0.repo = format!("acme/r{i}");
                f
            })
            .collect();
        let cfg = SecurityConfig {
            enabled: true,
            dry_run: true,
            ..Default::default()
        };
        let all = ids(&["a", "b", "c", "d"]);
        let slots = MemorySlots::default();
        let (mut units, _) = manual_units(&fs, &all, &cfg, Utc::now());
        let (started, queued) =
            admit_request(&slots, &cfg, "20261111", &mut units, &fs, false).await;
        assert_eq!(started.len(), 3, "dry run doesn't hold an explicit request");
        assert_eq!(queued.len(), 1);
        assert_eq!(
            queued[0].reason.as_deref(),
            Some("Waiting: today's 3 fix runs are used. Next starts tomorrow.")
        );
        // Raised for this request: it starts, past the limit.
        let (mut again, _) = manual_units(&fs, &ids(&["d"]), &cfg, Utc::now());
        let (started, queued) =
            admit_request(&slots, &cfg, "20261111", &mut again, &fs, true).await;
        assert_eq!((started.len(), queued.len()), (1, 0));
        assert_eq!(*slots.runs.lock().unwrap().get("20261111").unwrap(), 4);
        // The automatic path still respects dry run.
        assert!(!cfg.acts());
    }

    /// One run per repository at a time, even for a request.
    #[tokio::test]
    async fn a_request_waits_for_a_repo_with_a_run_in_progress() {
        let mut fs = asked();
        fs[3].0.status = Status::Fixing;
        fs[3].0.package = "other".into();
        let (mut units, _) =
            manual_units(&fs, &ids(&["t2"]), &SecurityConfig::default(), Utc::now());
        let (started, queued) = admit_request(
            &MemorySlots::default(),
            &SecurityConfig::default(),
            "20261111",
            &mut units,
            &fs,
            true,
        )
        .await;
        assert!(started.is_empty());
        assert_eq!(queued[0].reason.as_deref(), Some(WAITING_REPO));
    }

    // ── Locations: one finding per lockfile and version line ───────────

    /// A lockfile like the one that showed both bugs: fast-xml-parser 5.2.5
    /// hoisted for one direct dependency, 4.5.3 nested under the AWS SDK.
    fn two_copies_lock() -> Value {
        json!({
            "lockfileVersion": 3,
            "packages": {
                "": {"name": "video-uploader", "dependencies": {"@aws-sdk/client-s3": "^3.0.0", "xml-tools": "^1.0.0"}},
                "node_modules/@aws-sdk/client-s3": {"version": "3.700.0", "dependencies": {"@aws-sdk/core": "3.700.0"}},
                "node_modules/@aws-sdk/core": {"version": "3.700.0", "dependencies": {"fast-xml-parser": "4.5.3"}},
                "node_modules/@aws-sdk/core/node_modules/fast-xml-parser": {"version": "4.5.3"},
                "node_modules/xml-tools": {"version": "1.2.0", "dependencies": {"fast-xml-parser": "^5.2.0"}},
                "node_modules/fast-xml-parser": {"version": "5.2.5"},
                "node_modules/jest": {"version": "29.0.0", "dev": true}
            }
        })
    }

    #[test]
    fn the_lockfile_names_each_copy_and_the_package_that_brings_it_in() {
        let copies = npm_lock_copies(&two_copies_lock());
        let get = |v: &str| {
            copies
                .iter()
                .find(|c| c.name == "fast-xml-parser" && c.version == v)
                .unwrap()
        };
        assert_eq!(
            get("4.5.3").path,
            vec!["@aws-sdk/client-s3", "@aws-sdk/core", "fast-xml-parser"]
        );
        assert_eq!(get("5.2.5").path, vec!["xml-tools", "fast-xml-parser"]);
        assert_eq!(get("4.5.3").scope, Scope::Runtime);
        let jest = copies.iter().find(|c| c.name == "jest").unwrap();
        assert_eq!(jest.scope, Scope::Dev);
        assert_eq!(
            direct_parent(&get("4.5.3").path),
            Some("@aws-sdk/client-s3")
        );
        assert_eq!(direct_parent(&["xml-tools".to_string()]), None);
    }

    #[test]
    fn each_version_goes_to_the_lockfile_that_installs_it() {
        let sbom = |v: &str| Dep {
            ecosystem: "npm".into(),
            name: "fast-xml-parser".into(),
            version: v.into(),
            manifest: SBOM_MANIFEST.into(),
            ..Default::default()
        };
        let mut deps = vec![sbom("5.2.5"), sbom("4.5.3")];
        // The root lockfile installs only 5.2.5; the lambda's both.
        let root = json!({"packages": {"": {"dependencies": {"fast-xml-parser": "^5"}}, "node_modules/fast-xml-parser": {"version": "5.2.5"}}});
        place_npm_copies(&mut deps, "package-lock.json", &npm_lock_copies(&root));
        place_npm_copies(
            &mut deps,
            "lambdas/video-uploader/package-lock.json",
            &npm_lock_copies(&two_copies_lock()),
        );
        let at = |m: &str, v: &str| {
            deps.iter()
                .find(|d| d.manifest == m && d.version == v)
                .cloned()
        };
        assert_eq!(
            at("package-lock.json", "5.2.5").unwrap().path,
            vec!["fast-xml-parser"]
        );
        assert!(
            at("package-lock.json", "4.5.3").is_none(),
            "never named for a lockfile without it"
        );
        let lambda = "lambdas/video-uploader/package-lock.json";
        assert_eq!(
            at(lambda, "4.5.3").unwrap().path,
            vec!["@aws-sdk/client-s3", "@aws-sdk/core", "fast-xml-parser"]
        );
        assert_eq!(
            at(lambda, "5.2.5").unwrap().path,
            vec!["xml-tools", "fast-xml-parser"]
        );
        assert_eq!(deps.len(), 3, "5.2.5 is in two lockfiles: two locations");
    }

    fn fxp_obs(manifest: &str, version: &str) -> Observation {
        Observation {
            repo: "acme/web".into(),
            manifest: manifest.into(),
            ecosystem: "npm".into(),
            package: "fast-xml-parser".into(),
            version: version.into(),
            advisory: AdvisoryRecord {
                ids: vec!["CVE-2026-25896".into(), "GHSA-m7jm-9gc2-mpf2".into()],
                fixed: vec!["5.3.5".into(), "4.5.4".into()],
                source: "osv".into(),
                ..Default::default()
            },
            ..Default::default()
        }
    }

    /// What the worker's upsert does: the finding an observation merges
    /// into, else a new one.
    fn upsert_all(obs: &[Observation]) -> Vec<(Finding, FindingState)> {
        let mut out: Vec<(Finding, FindingState)> = vec![];
        for o in obs {
            let i = out.iter().position(|(f, _)| {
                merges_into_at(
                    f,
                    &o.advisory.ids,
                    &o.repo,
                    &o.manifest,
                    &o.package,
                    &o.version,
                )
            });
            let (f, st, _) = apply(i.map(|i| out[i].clone()), o, t("2026-11-11T02:27:15Z"));
            match i {
                Some(i) => out[i] = (f, st),
                None => out.push((f, st)),
            }
        }
        out
    }

    #[test]
    fn two_version_lines_in_one_lockfile_are_two_findings_each_with_its_own_fix() {
        let m = "lambdas/video-uploader/package-lock.json";
        // Before: one finding for both copies; its version is whichever
        // came last, and the fix was computed for that one.
        let o5 = fxp_obs(m, "5.2.5");
        let o4 = fxp_obs(m, "4.5.3");
        let (f, st, _) = apply(None, &o5, t("2026-11-11T02:27:15Z"));
        assert!(merges_into(
            &f,
            &o4.advisory.ids,
            &o4.repo,
            &o4.manifest,
            &o4.package
        ));
        let (old, _, _) = apply(Some((f, st)), &o4, t("2026-11-11T02:30:00Z"));
        assert_eq!(
            (old.version.as_str(), old.fixed_version.as_deref()),
            ("4.5.3", Some("4.5.4")),
            "the bug: seen as 5.2.5, fixed as 4.5.3"
        );
        // Now: one per line, each fixed on its own line.
        let fs = upsert_all(&[o5, o4]);
        assert_eq!(fs.len(), 2);
        let by = |v: &str| fs.iter().find(|(f, _)| f.version == v).unwrap().0.clone();
        assert_eq!(by("5.2.5").fixed_version.as_deref(), Some("5.3.5"));
        assert_eq!(by("4.5.3").fixed_version.as_deref(), Some("4.5.4"));
        assert_ne!(by("5.2.5").id, by("4.5.3").id);
        // A later version on the same line updates its finding.
        let fs = upsert_all(&[fxp_obs(m, "4.5.1"), fxp_obs(m, "4.5.3")]);
        assert_eq!(fs.len(), 1);
        assert_eq!(fs[0].0.version, "4.5.3");
    }

    #[test]
    fn a_finding_made_before_keeps_its_id_and_takes_its_own_line() {
        let m = "lambdas/video-uploader/package-lock.json";
        let ids = vec![
            "CVE-2026-25896".to_string(),
            "GHSA-m7jm-9gc2-mpf2".to_string(),
        ];
        let legacy = finding_id(&ids, "acme/web", m, "fast-xml-parser");
        let (mut f, st, _) = apply(None, &fxp_obs(m, "4.5.3"), t("2026-11-11T02:27:15Z"));
        f.id = legacy.clone();
        let mut fs = vec![(f, st)];
        for o in [fxp_obs(m, "4.5.3"), fxp_obs(m, "5.2.5")] {
            let i = fs.iter().position(|(f, _)| {
                merges_into_at(
                    f,
                    &o.advisory.ids,
                    &o.repo,
                    &o.manifest,
                    &o.package,
                    &o.version,
                )
            });
            let (f, st, _) = apply(i.map(|i| fs[i].clone()), &o, t("2026-11-11T06:00:00Z"));
            match i {
                Some(i) => fs[i] = (f, st),
                None => fs.push((f, st)),
            }
        }
        assert_eq!(fs.len(), 2);
        assert_eq!(fs[0].0.id, legacy);
        assert_eq!(fs[0].0.version, "4.5.3");
        assert_ne!(
            fs[1].0.id, legacy,
            "the new line never overwrites the old record"
        );
        assert_eq!(
            fs[1].0.id,
            finding_id_at(&ids, "acme/web", m, "fast-xml-parser", "5.2.5")
        );
    }

    #[test]
    fn a_bump_on_one_line_fixes_that_line_only() {
        let m = "lambdas/video-uploader/package-lock.json";
        let fs = upsert_all(&[fxp_obs(m, "5.2.5"), fxp_obs(m, "4.5.3")]);
        let by = |v: &str| fs.iter().find(|(f, _)| f.version == v).unwrap().0.clone();
        let dep = |v: &str| Dep {
            ecosystem: "npm".into(),
            name: "fast-xml-parser".into(),
            version: v.into(),
            manifest: m.into(),
            ..Default::default()
        };
        // 4.5.3 bumped to 4.5.4; 5.2.5 still there.
        let after = vec![dep("4.5.4"), dep("5.2.5")];
        assert!(fixed_by_inventory(&by("4.5.3"), &after));
        assert!(
            !fixed_by_inventory(&by("5.2.5"), &after),
            "the 5.x copy is still vulnerable"
        );
        // A copy only in another lockfile still keeps a finding open when
        // its own lockfile was named wrongly before.
        let elsewhere = vec![Dep {
            manifest: "package-lock.json".into(),
            ..dep("4.5.3")
        }];
        assert!(!fixed_by_inventory(&by("4.5.3"), &elsewhere));
    }

    #[test]
    fn a_transitive_dependency_is_triaged_through_its_parent() {
        let mut f = finding("fxp");
        f.package = "fast-xml-parser".into();
        f.version = "4.5.3".into();
        f.manifest = "lambdas/video-uploader/package-lock.json".into();
        f.relation = Relation::Transitive;
        f.path = vec![
            "@aws-sdk/client-s3".into(),
            "@aws-sdk/core".into(),
            "fast-xml-parser".into(),
        ];
        let st = FindingState::default();
        let terms = search_terms(&f, &st);
        assert_eq!(
            terms[..2],
            [
                "fast-xml-parser".to_string(),
                "@aws-sdk/client-s3".to_string()
            ]
        );
        let p = triage_prompt(&f, &st, &[], 10_000);
        assert!(p.contains("Dependency path: @aws-sdk/client-s3 > @aws-sdk/core > fast-xml-parser (in lambdas/video-uploader/package-lock.json)"), "{p}");
        assert!(p.find("Dependency path").unwrap() < p.find("Code search results").unwrap());
        // Nothing names either: the reason says which parent and what to check.
        let (v, e) = settle_without_model(&f, &st, 0, 0, &terms).unwrap();
        assert_eq!(v, Verdict::Unknown);
        assert!(
            e.summary.contains("comes in through @aws-sdk/client-s3"),
            "{}",
            e.summary
        );
        assert!(e.summary.contains("untrusted input"), "{}", e.summary);
        assert!(e.checked.contains("`@aws-sdk/client-s3`"));
    }

    // ── Bundles: the fewest pull requests ──────────────────────────────

    fn eco_finding(
        id: &str,
        repo: &str,
        eco: &str,
        pkg: &str,
        tier: Tier,
    ) -> (Finding, FindingState) {
        let mut f = adv_finding(
            id,
            pkg,
            "1.0.0",
            Some("1.0.1"),
            tier,
            "2026-12-10T00:00:00Z",
        );
        f.0.repo = repo.into();
        f.0.ecosystem = eco.into();
        f
    }

    /// 57 package fixes in one repository: one PR per package before, one
    /// bundle now, across every tier and ecosystem.
    #[test]
    fn a_repo_with_57_fixes_opens_one_pr() {
        let tiers = [Tier::P1, Tier::P2, Tier::P3];
        let ecos = ["npm", "pip", "cargo"];
        let fs: Vec<(Finding, FindingState)> = (0..57)
            .map(|i| {
                eco_finding(
                    &format!("f{i}"),
                    "acme/web",
                    ecos[i % 3],
                    &format!("pkg{i}"),
                    tiers[i % 3],
                )
            })
            .collect();
        let now = t("2026-11-11T10:00:00Z");
        let per_package = SecurityConfig {
            bundle: Bundle::PerPackage,
            ..Default::default()
        };
        // Per package: a PR for each of the 19 P1 packages (npm), one daily
        // group for the P2s (pip) and one weekly group for the P3s (cargo).
        assert_eq!(plan_units(&fs, &per_package, now).len(), 19 + 1 + 1);
        let cfg = SecurityConfig::default();
        assert_eq!(cfg.bundle, Bundle::PerRepo, "the default for a new team");
        let units = plan_units(&fs, &cfg, now);
        assert_eq!(units.len(), 1);
        let u = &units[0];
        assert!(u.bundle && u.grouped, "no P0: it opens once a day");
        assert_eq!(u.cadence, Some(Cadence::Daily));
        assert_eq!(u.bumps.len(), 57);
        assert_eq!(u.finding_ids.len(), 57);
        assert_eq!(u.tier, Some(Tier::P1), "the most urgent member");
        assert_eq!(
            u.title,
            "fix(deps): security updates for web (57 packages, 57 advisories)"
        );
        assert!(
            u.branch
                .starts_with("coderhelm/security-updates-2026-11-11-"),
            "{}",
            u.branch
        );
        for l in ["javascript", "python", "rust"] {
            assert!(
                u.labels.contains(&l.to_string()),
                "every ecosystem: {:?}",
                u.labels
            );
        }
        // Per ecosystem: three.
        let eco = SecurityConfig {
            bundle: Bundle::PerRepoEcosystem,
            ..Default::default()
        };
        let units = plan_units(&fs, &eco, now);
        assert_eq!(units.len(), 3);
        assert!(units.iter().all(|u| u.bumps.len() == 19));
        assert!(units.iter().any(|u| u
            .title
            .starts_with("fix(deps): npm security updates for web (19 packages")));
        // Two repositories: two.
        let mut two = fs.clone();
        two[0].0.repo = "acme/api".into();
        assert_eq!(plan_units(&two, &cfg, now).len(), 2);
        // A saved policy without the choice keeps one PR per package.
        let old: SecurityConfig = serde_json::from_str(r#"{"enabled":true}"#).unwrap();
        assert_eq!(old.bundle, Bundle::PerPackage);
    }

    /// A P0 starts its bundle at once, with everything else due in the repo.
    #[test]
    fn a_p0_starts_the_bundle_now() {
        let mut fs = vec![
            eco_finding("a", "acme/web", "npm", "tar", Tier::P3),
            eco_finding("b", "acme/web", "pip", "django", Tier::P2),
        ];
        let now = t("2026-11-11T10:00:00Z");
        let cfg = SecurityConfig::default();
        let daily = plan_units(&fs, &cfg, now);
        assert_eq!(daily[0].cadence, Some(Cadence::Daily));
        assert!(daily[0].key.starts_with("bundle:daily:2026-11-11"));
        fs.push(eco_finding("c", "acme/web", "npm", "undici", Tier::P0));
        let units = plan_units(&fs, &cfg, now);
        assert_eq!(units.len(), 1);
        let u = &units[0];
        assert_eq!(u.cadence, Some(Cadence::Now));
        assert!(!u.grouped, "no daily claim holds it");
        assert_eq!(u.finding_ids.len(), 3);
        assert_eq!(u.tier, Some(Tier::P0));
        assert!(unit_due(u, &cfg));
        assert!(
            u.labels.contains(&"severity:critical".to_string()),
            "{:?}",
            u.labels
        );
    }

    fn open_bundle(fs: &mut [(Finding, FindingState)], ids_in: &[&str], number: u64) {
        for (f, st) in fs
            .iter_mut()
            .filter(|(f, _)| ids_in.contains(&f.id.as_str()))
        {
            f.status = Status::PrOpen;
            f.pr = Some(PrRef {
                number,
                url: format!("https://github.com/acme/web/pull/{number}"),
                ci: Some("pending".into()),
                state: "open".into(),
                adopted: false,
                ..Default::default()
            });
            st.bundled = true;
            st.ticket = Some("SEC-OPEN".into());
        }
    }

    /// One open security PR per repository: new fixes join it.
    #[test]
    fn new_fixes_join_the_open_bundle() {
        let mut fs = vec![
            eco_finding("a", "acme/web", "npm", "tar", Tier::P2),
            eco_finding("b", "acme/web", "npm", "ws", Tier::P2),
            eco_finding("c", "acme/web", "pip", "django", Tier::P1),
            eco_finding("d", "acme/api", "npm", "qs", Tier::P2),
        ];
        let cfg = SecurityConfig::default();
        let now = t("2026-11-11T10:00:00Z");
        let first = plan_units(&fs, &cfg, now)
            .into_iter()
            .find(|u| u.repo == "acme/web")
            .unwrap();
        open_bundle(&mut fs, &["a", "b"], 812);
        let units = plan_units(&fs, &cfg, now);
        let web = units.iter().find(|u| u.repo == "acme/web").unwrap();
        assert_eq!(
            web.finding_ids,
            vec!["c"],
            "what is in the PR isn't planned again"
        );
        let (pr, ticket) = open_bundle_pr(&fs, web, false).expect("joins the open PR");
        assert_eq!((pr.number, ticket.as_str()), (812, "SEC-OPEN"));
        let api = units.iter().find(|u| u.repo == "acme/api").unwrap();
        assert!(
            open_bundle_pr(&fs, api, false).is_none(),
            "another repo opens its own"
        );
        let opened = without(&first, &ids(&["c"]), &fs, &cfg);
        let joined = join_unit(&opened, web, &fs, &cfg);
        assert_eq!(
            joined.ticket, first.ticket,
            "the open PR's ticket and branch stay"
        );
        assert_eq!(joined.branch, first.branch);
        assert_eq!(joined.finding_ids, ids(&["a", "b", "c"]));
        assert_eq!(joined.bumps.len(), 3);
        assert_eq!(joined.tier, Some(Tier::P1));
        assert_eq!(
            joined.title,
            "fix(deps): security updates for web (3 packages, 3 advisories)"
        );
        assert!(join_note(web, &[&fs[2].0], &cfg).contains("`django` 1.0.0 to 1.0.1"));
        // Per ecosystem: only the same ecosystem's open PR takes it.
        let eco = SecurityConfig {
            bundle: Bundle::PerRepoEcosystem,
            ..Default::default()
        };
        let pip = plan_units(&fs, &eco, now)
            .into_iter()
            .find(|u| u.repo == "acme/web")
            .unwrap();
        assert!(open_bundle_pr(&fs, &pip, false).is_none());
        // An adopted bot PR or a per-package PR isn't a bundle to join...
        let mut per_pkg = fs.clone();
        for (_, st) in per_pkg.iter_mut() {
            st.bundled = false;
        }
        assert!(open_bundle_pr(&per_pkg, web, false).is_none());
        // ...unless a person asked for one PR.
        assert_eq!(open_bundle_pr(&per_pkg, web, true).unwrap().0.number, 812);
    }

    /// A major bump gets its own PR from the start: the bundle is the bumps
    /// that stay on their version lines. A person who asks for one PR gets
    /// the major in it, and it leaves only when that PR's CI can't be made
    /// to pass.
    #[test]
    fn a_failing_major_bump_is_split_out() {
        let mut fs = vec![
            eco_finding("a", "acme/web", "npm", "tar", Tier::P2),
            eco_finding("b", "acme/web", "npm", "ws", Tier::P2),
        ];
        fs[1].0.fixed_version = Some("2.0.0".into());
        fs[1].1.fixed = vec!["2.0.0".into()];
        let cfg = SecurityConfig::default();
        let now = t("2026-11-11T10:00:00Z");
        let units = plan_units(&fs, &cfg, now);
        assert_eq!(units.len(), 2, "the major bump holds the safe one");
        let bundle = units.iter().find(|u| u.bundle).unwrap();
        assert_eq!(bundle.finding_ids, ids(&["a"]));
        assert!(!bundle.bumps.iter().any(|b| b.major));
        let major = units.iter().find(|u| !u.bundle).unwrap();
        assert_eq!(major.finding_ids, ids(&["b"]));
        assert_eq!(major.key, "ws@2.0.0");
        // Asked for as one PR: every bump is in it.
        let (units, _) = manual_units_as(&fs, &ids(&["a", "b"]), &cfg, now, Combine::OnePr);
        assert_eq!(units.len(), 1, "a person asked for one PR");
        let u = &units[0];
        assert!(u.bumps.iter().any(|b| b.major));
        assert!(u.labels.contains(&"breaking".to_string()));
        assert_eq!(split_out(u, &fs), ids(&["b"]));
        let left = without(u, &ids(&["b"]), &fs, &cfg);
        assert_eq!(left.bumps.len(), 1);
        assert!(!left.labels.contains(&"breaking".to_string()));
        assert!(split_note(&[&u.bumps[1]]).contains("`ws` 1.0.0 to 2.0.0"));
        // Split: it plans alone next time, one PR of its own.
        fs[1].1.split = true;
        let units = plan_units(&fs, &cfg, now);
        assert_eq!(units.len(), 2);
        let alone = units.iter().find(|u| !u.bundle).unwrap();
        assert_eq!(alone.finding_ids, ids(&["b"]));
        assert_eq!(alone.key, "ws@2.0.0");
        // A bundle of only major bumps stays as it is.
        let only = FixUnit {
            finding_ids: ids(&["b"]),
            bumps: vec![u.bumps[1].clone()],
            ..u.clone()
        };
        assert!(split_out(&only, &fs).is_empty());
        // Issue-only majors never enter a bundle.
        fs[1].1.split = false;
        let issues = SecurityConfig {
            major_bumps: MajorBumps::IssueOnly,
            ..Default::default()
        };
        assert_eq!(plan_units(&fs, &issues, now).len(), 2);
    }

    /// A package installed on two version lines is one bump per line, each
    /// to its own line's patched release. One bump per package once took
    /// the highest target of both, so the 7 line was sent to 8.
    #[test]
    fn a_package_on_two_version_lines_gets_one_bump_per_line() {
        let due = "2026-12-10T00:00:00Z";
        let mut fs = vec![
            adv_finding("a", "glob-walk", "7.2.0", Some("7.5.4"), Tier::P2, due),
            adv_finding("b", "glob-walk", "8.0.3", Some("8.1.1"), Tier::P2, due),
            adv_finding("c", "glob-walk", "7.1.0", Some("7.5.4"), Tier::P2, due),
        ];
        for (f, st) in fs.iter_mut() {
            f.manifest = "pnpm-lock.yaml".into();
            st.fixed = vec!["7.5.4".into(), "8.1.1".into()];
        }
        let cfg = SecurityConfig::default();
        let units = plan_units(&fs, &cfg, t("2026-11-11T10:00:00Z"));
        assert_eq!(units.len(), 1);
        let u = &units[0];
        let bump = |package: &str, from: &str, to: &str| Bump {
            package: package.into(),
            from: from.into(),
            to: to.into(),
            major: false,
            manifest: "pnpm-lock.yaml".into(),
        };
        assert_eq!(
            u.bumps,
            vec![
                bump("glob-walk", "7.1.0", "7.5.4"),
                bump("glob-walk", "8.0.3", "8.1.1")
            ]
        );
        let members: Vec<&Finding> = fs.iter().map(|(f, _)| f).collect();
        let body = ticket_body(u, &members, &cfg);
        assert!(body.contains("- `glob-walk` 7.1.0 to 7.5.4 (pnpm-lock.yaml) — stays on the 7 line: never move it to another major version, in a range or in an override"), "{body}");
        assert!(
            body.contains("- `glob-walk` 8.0.3 to 8.1.1 (pnpm-lock.yaml) — stays on the 8 line"),
            "{body}"
        );
        assert!(
            !body.contains("to 8.1.1 (pnpm-lock.yaml) — a major version"),
            "{body}"
        );
        assert!(body.contains("an override for the 7 line never points at 8 unless its line under Bumps says a major version is needed"), "{body}");
        // The table counts each line's own advisories.
        let pairs: Vec<(&Finding, &FindingState)> = fs.iter().map(|(f, s)| (f, s)).collect();
        let table = bump_table(u, &pairs);
        assert!(
            table.contains("| `glob-walk` | 7.1.0 to 7.5.4 | GHSA-a, GHSA-c |"),
            "{table}"
        );
        assert!(
            table.contains("| `glob-walk` | 8.0.3 to 8.1.1 | GHSA-b |"),
            "{table}"
        );
        // A line that leaves the unit takes only its own bump with it.
        let left = without(u, &ids(&["b"]), &fs, &cfg);
        assert_eq!(left.bumps, vec![bump("glob-walk", "7.1.0", "7.5.4")]);
    }

    /// A major bump's ticket line names the advisory that has no patched
    /// release on the installed line.
    #[test]
    fn a_major_bumps_ticket_line_says_which_advisory_forces_it() {
        let mut fs = vec![adv_finding(
            "m",
            "tmpl-engine",
            "2.3.0",
            Some("4.0.1"),
            Tier::P2,
            "2026-12-10T00:00:00Z",
        )];
        fs[0].1.fixed = vec!["4.0.1".into()];
        let cfg = SecurityConfig::default();
        let units = plan_units(&fs, &cfg, t("2026-11-11T10:00:00Z"));
        assert_eq!(units.len(), 1);
        assert!(
            !units[0].bundle,
            "a major bump is a pull request of its own"
        );
        let body = ticket_body(&units[0], &[&fs[0].0], &cfg);
        assert!(body.contains("- `tmpl-engine` 2.3.0 to 4.0.1 (manifest unknown) — a major version, because GHSA-m lists no patched release on the 2 line: fix the breaking changes in this same change") || body.contains("— a major version, because GHSA-m lists no patched release on the 2 line"), "{body}");
    }

    /// A commit hash in an OSV `GIT` range is not a release: only version
    /// ranges name the patched releases.
    #[test]
    fn osv_git_ranges_never_name_a_patched_release() {
        let v = json!({
            "id": "GHSA-g1t0-0000-0001",
            "affected": [{"package": {"ecosystem": "npm", "name": "glob-walk"},
                "ranges": [
                    {"type": "GIT", "repo": "https://example.invalid/glob-walk",
                     "events": [{"introduced": "0"}, {"fixed": "8f3a9c1d2e4b5a6978c0d1e2f3a4b5c6d7e8f901"}]},
                    {"type": "SEMVER", "events": [{"introduced": "7.0.0"}, {"fixed": "7.5.4"}]},
                    {"type": "SEMVER", "events": [{"introduced": "8.0.0"}, {"fixed": "8.1.1"}]}
                ]}]
        });
        let r = advisory_from_osv(&v, "npm", "glob-walk").unwrap();
        assert_eq!(r.fixed, vec!["7.5.4", "8.1.1"]);
        assert_eq!(
            pick_fixed("7.2.0", std::slice::from_ref(&r.fixed)).as_deref(),
            Some("7.5.4")
        );
    }

    /// A bundle is one fix run against the day's limit, whatever its size.
    #[tokio::test]
    async fn a_bundle_counts_as_one_run() {
        let fs: Vec<(Finding, FindingState)> = (0..14)
            .map(|i| {
                eco_finding(
                    &format!("f{i}"),
                    "acme/web",
                    "npm",
                    &format!("p{i}"),
                    Tier::P1,
                )
            })
            .chain((0..4).map(|i| {
                eco_finding(
                    &format!("g{i}"),
                    &format!("acme/r{i}"),
                    "npm",
                    "x",
                    Tier::P2,
                )
            }))
            .collect();
        let cfg = SecurityConfig::default();
        let all: Vec<String> = fs.iter().map(|(f, _)| f.id.clone()).collect();
        let slots = MemorySlots::default();
        let (mut units, skipped) = manual_units(&fs, &all, &cfg, Utc::now());
        assert!(skipped.is_empty());
        assert_eq!(units.len(), 5, "one per repository");
        let (started, queued) =
            admit_request(&slots, &cfg, "20261111", &mut units, &fs, false).await;
        assert_eq!((started.len(), queued.len()), (3, 2));
        assert_eq!(*slots.runs.lock().unwrap().get("20261111").unwrap(), 3);
        let web = started.iter().find(|r| r.repo == "acme/web").unwrap();
        assert_eq!(
            (web.finding_ids.len(), web.package.as_str()),
            (14, "14 packages")
        );
        // The token limit stops a bundle like any run.
        slots
            .tokens
            .lock()
            .unwrap()
            .insert("20261112".into(), cfg.max_fix_tokens_per_day);
        assert!(matches!(
            admit_run(&slots, &cfg, "20261112", false).await,
            Admit::Wait(_)
        ));
        assert!(estimate_tokens(&units[0]) > estimate_tokens(&FixUnit::default()));
    }

    /// Picked rows: one PR per repository when the policy bundles or the
    /// person asks for one PR; per package when they ask for that.
    #[test]
    fn picked_findings_follow_the_choice() {
        let fs = vec![
            eco_finding("a", "acme/web", "npm", "tar", Tier::P2),
            eco_finding("b", "acme/web", "pip", "django", Tier::P1),
            eco_finding("c", "acme/api", "npm", "qs", Tier::P3),
        ];
        let picked = ids(&["a", "b", "c"]);
        let per_package = SecurityConfig {
            bundle: Bundle::PerPackage,
            ..Default::default()
        };
        let now = Utc::now();
        assert_eq!(manual_units(&fs, &picked, &per_package, now).0.len(), 3);
        // One PR beats the policy: one per repository (a PR lives in one).
        let (one, _) = manual_units_as(&fs, &picked, &per_package, now, Combine::OnePr);
        assert_eq!(one.len(), 2);
        assert!(one
            .iter()
            .all(|u| u.bundle && u.cadence == Some(Cadence::Now)));
        let web = one.iter().find(|u| u.repo == "acme/web").unwrap();
        assert_eq!(web.bumps.len(), 2);
        // The key comes from what was picked: the gateway and the worker agree.
        let (again, _) = manual_units_as(&fs, &picked, &per_package, now, Combine::OnePr);
        assert_eq!(
            one.iter().map(|u| &u.ticket).collect::<Vec<_>>(),
            again.iter().map(|u| &u.ticket).collect::<Vec<_>>()
        );
        // Removing a row changes the request.
        let (fewer, _) = manual_units_as(&fs, &ids(&["a", "c"]), &per_package, now, Combine::OnePr);
        let web2 = fewer.iter().find(|u| u.repo == "acme/web").unwrap();
        assert_eq!(web2.bumps.len(), 1);
        assert_ne!(web2.ticket, web.ticket);
        // The policy bundles; one per package beats it.
        let cfg = SecurityConfig::default();
        assert_eq!(manual_units(&fs, &picked, &cfg, now).0.len(), 2);
        assert_eq!(
            manual_units_as(&fs, &picked, &cfg, now, Combine::PerPackage)
                .0
                .len(),
            3
        );
        // A one-PR request that waited keeps its choice.
        let mut waiting = fs.clone();
        for (_, st) in waiting.iter_mut() {
            st.requested_by = Some("a@b".into());
            st.requested_as = Combine::OnePr;
        }
        assert_eq!(requested_units(&waiting, &per_package, now).len(), 2);
        // The plan the confirmation shows.
        let plan = unit_plan(web, &fs, true);
        assert_eq!(plan["bumps"].as_array().unwrap().len(), 2);
        assert_eq!(plan["advisories"], 2);
        assert!(plan["joins"].is_null());
    }

    /// One advisory found in two manifests is listed once on its bump, and
    /// the bundle's verdict is the worst of its rows, as its label says.
    #[test]
    fn the_plan_lists_each_advisory_once_and_labels_the_worst_verdict() {
        let mut fs = vec![
            eco_finding("a", "acme/web", "npm", "tar", Tier::P1),
            eco_finding("b", "acme/web", "npm", "tar", Tier::P1),
            eco_finding("c", "acme/web", "npm", "ws", Tier::P2),
        ];
        fs[1].0.manifest = "packages/api/package-lock.json".into();
        fs[1].0.advisory.primary = fs[0].0.advisory.primary.clone();
        fs[2].0.advisory.primary = "GHSA-aaaa-bbbb-cccc".into();
        fs[0].0.verdict = Verdict::NotReachable;
        fs[1].0.verdict = Verdict::NotReachable;
        fs[2].0.verdict = Verdict::NotLoaded;
        let picked = ids(&["a", "b", "c"]);
        let now = Utc::now();
        let cfg = SecurityConfig::default();
        let (units, _) = manual_units_as(&fs, &picked, &cfg, now, Combine::OnePr);
        let u = &units[0];
        let plan = unit_plan(u, &fs, true);
        let tar = plan["bumps"]
            .as_array()
            .unwrap()
            .iter()
            .find(|b| b["package"] == "tar")
            .unwrap();
        assert_eq!(tar["advisories"].as_array().unwrap().len(), 1);
        assert_eq!(tar["finding_ids"].as_array().unwrap().len(), 2);
        assert_eq!(plan["verdict"], "not_reachable");
        assert!(u.labels.iter().any(|l| l == "not-reachable"));
        assert!(!u.labels.iter().any(|l| l == "reachability:unknown"));
        // One package still unread: the bundle and its label say unknown.
        fs[2].0.verdict = Verdict::Unknown;
        let (units, _) = manual_units_as(&fs, &picked, &cfg, now, Combine::OnePr);
        let plan = unit_plan(&units[0], &fs, true);
        assert_eq!(plan["verdict"], "unknown");
        assert!(units[0].labels.iter().any(|l| l == "reachability:unknown"));
        assert_eq!(
            reachability_label(worst_verdict([Verdict::NotLoaded, Verdict::Reachable])),
            "reachable"
        );
    }

    /// Labelling an open PR again takes off the earlier reachability label.
    #[test]
    fn a_relabelled_pr_drops_the_old_reachability_label() {
        let now: Vec<String> = vec!["security".into(), "not-reachable".into()];
        assert_eq!(
            stale_reachability_labels(&now),
            vec!["reachable", "reachability:unknown"]
        );
        let off: Vec<String> = vec!["security".into()];
        assert!(stale_reachability_labels(&off).is_empty());
    }

    /// The bundle's description: a table of every bump.
    #[test]
    fn a_bundle_body_has_the_bump_table() {
        let mut fs = vec![
            eco_finding("a", "acme/web", "npm", "tar", Tier::P2),
            eco_finding("b", "acme/web", "npm", "ws", Tier::P1),
        ];
        fs[1].0.fixed_version = Some("2.0.0".into());
        fs[1].1.fixed = vec!["2.0.0".into()];
        // One pull request asked for: the major is in the bundle's table.
        let (units, _) = manual_units_as(
            &fs,
            &ids(&["a", "b"]),
            &SecurityConfig::default(),
            t("2026-11-11T10:00:00Z"),
            Combine::OnePr,
        );
        let u = &units[0];
        let pairs: Vec<(&Finding, &FindingState)> = fs.iter().map(|(f, s)| (f, s)).collect();
        let body = pr_body(u, &pairs, "");
        assert!(
            body.contains("Fixes 2 advisories in 2 packages. P1, due Dec 10."),
            "{body}"
        );
        assert!(body.contains("| Package | Version | Advisories | Reachability | Due |"));
        assert!(
            body.contains("| `ws` | 1.0.0 to 2.0.0 (major) | GHSA-b | Reachable | P1 Dec 10 |"),
            "{body}"
        );
        let p = preview(
            &fs,
            &SecurityConfig {
                enabled: true,
                dry_run: true,
                ..Default::default()
            },
            t("2026-11-11T10:00:00Z"),
        );
        // By the policy the major gets its own pull request.
        assert_eq!(p["pr_count"], 2);
        assert_eq!(p["would_open"].as_array().unwrap().len(), 2);
    }

    /// The bundle that failed at its very end: 55 packages, 37 of them
    /// majors, 229 advisories, every package's notes read. The full
    /// description was several times GitHub's limit; the short one fits,
    /// lists the P0 and P1 packages and the majors that need a look first,
    /// sums up the rest by tier and links the full list.
    fn big_bundle() -> (
        FixUnit,
        Vec<(Finding, FindingState)>,
        crate::upgrade_notes::WhatToCheck,
    ) {
        use crate::upgrade_notes::{CallSite, PackageNotes, WhatToCheck};
        let mut unit = FixUnit {
            repo: "acme/api".into(),
            ecosystem: "npm".into(),
            bundle: true,
            ticket: "SEC-ABC123".into(),
            branch: "coderhelm/security-updates-2026-11-12-abc123".into(),
            ..Default::default()
        };
        let mut fs: Vec<(Finding, FindingState)> = vec![];
        let mut notes: Vec<PackageNotes> = vec![];
        let mut n = 0;
        for p in 0..55 {
            let pkg = format!("@scope/package-number-{p:02}");
            let major = p < 37;
            unit.bumps.push(Bump {
                package: pkg.clone(),
                from: "1.4.2".into(),
                to: if major {
                    "2.0.1".into()
                } else {
                    "1.4.9".into()
                },
                major,
                manifest: "package.json".into(),
            });
            let tier = match p {
                0..=1 => Tier::P0,
                2..=5 => Tier::P1,
                _ if p % 2 == 0 => Tier::P2,
                _ => Tier::P3,
            };
            let count = if p < 9 { 5 } else { 4 };
            for _ in 0..count {
                if n == 229 {
                    break;
                }
                let id = format!("{n:04}-wxyz-abcd");
                let (mut f, st) = adv_finding(
                    &id,
                    &pkg,
                    "1.4.2",
                    Some("2.0.1"),
                    tier,
                    "2026-12-10T00:00:00Z",
                );
                f.repo = unit.repo.clone();
                f.advisory.title = "Prototype pollution in the request parser allows a crafted body to change defaults".into();
                f.advisory.ids.push(format!("CVE-2026-{n:05}"));
                f.advisory.cvss = Some(8.1);
                f.advisory.cwe = vec!["CWE-1321".into()];
                f.advisory.urls = (0..3)
                    .map(|k| format!("https://github.com/advisories/GHSA-{id}-{k}"))
                    .collect();
                f.path = vec![
                    "@nestjs/core".into(),
                    "@nestjs/platform-express".into(),
                    pkg.clone(),
                ];
                f.verdict = if n % 3 == 0 {
                    Verdict::Reachable
                } else {
                    Verdict::Unknown
                };
                f.evidence = Some(Evidence {
                    summary: "The server loads the package at start and passes request bodies to its parser on every call.".into(),
                    lines: (0..8).map(|l| EvidenceLine { file: format!("src/modules/area-{p}/handler-{l}.ts"), line: 10 + l, text: "const parsed = parser.parse(request.body, { strict: false })".into() }).collect(),
                    checked: "Followed the import from main.ts through the module graph.".into(),
                    confidence: "medium".into(),
                });
                f.dependabot_alert = Some(AlertRef {
                    number: 100 + n as u64,
                    url: format!(
                        "https://github.com/acme/api/security/dependabot/{}",
                        100 + n
                    ),
                });
                fs.push((f, st));
                n += 1;
            }
            notes.push(PackageNotes {
                package: pkg.clone(),
                source: "the GitHub releases of acme/package".into(),
                versions: vec!["2.0.0".into(), "2.0.1".into()],
                breaking: if major { (0..9).map(|k| format!("Breaking change {k}: the option `legacyMode` is removed and the default timeout changes from 30s to 5s.")).collect() } else { vec![] },
                apis: vec!["parse".into()],
                call_sites: if major { (0..14).map(|k| CallSite { api: "parse".into(), file: format!("src/modules/area-{p}/use-{k}.ts"), line: 40 + k, text: String::new() }).collect() } else { vec![] },
                lockfile: "pnpm-lock.yaml".into(),
                lock_command: "pnpm install --lockfile-only".into(),
                ..Default::default()
            });
        }
        assert_eq!(n, 229);
        let check = WhatToCheck {
            notes,
            files: (0..60)
                .map(|i| format!("src/modules/area-{i}/module.ts"))
                .collect(),
            ..Default::default()
        };
        (unit, fs, check)
    }

    /// The plan called 37 of the bundle's 55 packages major versions. A
    /// review round kept each on its line; the description says what the
    /// head's lockfile resolves, and where the head can't be read it says
    /// so and marks the plan as a plan.
    #[test]
    fn a_bundles_table_and_headline_come_from_the_head_never_the_plan() {
        use crate::dep_head::{resolve, unknown, LockAt};
        let (unit, fs, check) = big_bundle();
        let pairs: Vec<(&Finding, &FindingState)> = fs.iter().map(|(f, s)| (f, s)).collect();
        let links = BodyLinks::default();
        let planned = pr_body_linked(&unit, &pairs, "Bumped.", &check, &links);
        assert!(planned.contains("(37 major versions)"), "the plan's count");
        let copies = |v: &str| -> Option<Vec<(String, String)>> {
            Some(
                unit.bumps
                    .iter()
                    .map(|b| (b.package.clone(), v.to_string()))
                    .collect(),
            )
        };
        let lock = LockAt {
            path: "pnpm-lock.yaml".into(),
            base: copies("1.4.2"),
            head: copies("1.4.9"),
            why: String::new(),
        };
        let head = resolve(&unit, "0123abc4567", &[lock]);
        let body = pr_body_at_head(&unit, &pairs, "Bumped.", &check, &links, &head);
        let summary = &body[..body.find("## Advisory").unwrap()];
        assert!(
            summary.contains("in 55 package version lines (0 cross a major version), read from the lockfile on the head `0123abc`"),
            "{summary}"
        );
        assert!(
            !body.contains("(major)"),
            "no line crosses a major on the head"
        );
        assert!(
            !summary.contains("2.0.1"),
            "the plan's target is not what the head installs"
        );
        assert!(summary.contains("| 1.4.2 to 1.4.9 |"), "{summary}");
        // Advisories are counted against their patched versions.
        let fixed = fs
            .iter()
            .filter(|(f, _)| head.fixed(&unit, f) == crate::dep_head::Fixed::Yes)
            .count();
        assert!(
            fixed < fs.len(),
            "a finding patched only in 2.0.1 is not fixed at 1.4.9"
        );
        assert!(summary.contains("Not fixed on the head:"), "{summary}");
        // Same head, same text.
        assert_eq!(
            body,
            pr_body_at_head(&unit, &pairs, "Bumped.", &check, &links, &head)
        );
        // The head could not be read: nothing is counted, the plan is
        // shown as a plan.
        let blind = unknown(&unit, "`pnpm-lock.yaml` could not be read on the head");
        let body = pr_body_at_head(&unit, &pairs, "Bumped.", &check, &links, &blind);
        let summary = &body[..body.find("## Advisory").unwrap()];
        assert!(
            summary.contains("What the head installs is not known"),
            "{summary}"
        );
        assert!(!summary.contains("Fixes "), "{summary}");
        assert!(
            summary.contains("1.4.2 to 2.0.1 planned; not read from the head"),
            "{summary}"
        );
        assert!(body.chars().count() <= crate::pr_body_fit::GITHUB_BODY_MAX);
    }

    #[test]
    fn a_55_package_bundle_fits_and_lists_what_to_look_at_first() {
        let (unit, fs, check) = big_bundle();
        let pairs: Vec<(&Finding, &FindingState)> = fs.iter().map(|(f, s)| (f, s)).collect();
        let change =
            "Raised the direct ranges and added overrides for transitive copies. ".repeat(40);
        // The description before: every advisory, path, piece of evidence
        // and package note, over GitHub's limit.
        let before = full_body(&unit, &pairs, &change, &check, None, None);
        assert!(
            before.chars().count() > crate::pr_body_fit::GITHUB_BODY_MAX,
            "{}",
            before.len()
        );
        let links = BodyLinks {
            finding: "https://app.example.com/security/detail?id=".into(),
            detail: "https://github.com/acme/api/blob/coderhelm/security-updates-2026-11-12-abc123/openspec/specs/sec-abc123/security-detail.md".into(),
        };
        let body = pr_body_linked(&unit, &pairs, &change, &check, &links);
        assert!(
            crate::pr_body_fit::fits(&body),
            "{} chars",
            body.chars().count()
        );
        assert!(
            body.len() <= crate::pr_body_fit::BODY_TARGET,
            "{}",
            body.len()
        );
        // No shortening pass was needed: the short description fits as written.
        assert!(!body.contains(crate::pr_body_fit::SHORTENED), "{body}");
        for h in [
            "## Summary",
            "## Advisory",
            "## Reachability",
            "## Change",
            "## What to check",
            "## Proof",
            "## Closes",
        ] {
            assert!(
                body.contains(&format!("\n{h}")) || body.starts_with(h),
                "{h}"
            );
        }
        assert!(body.contains(MARKER));
        assert!(
            body.contains("Fixes 229 advisories in 55 packages (37 major versions)."),
            "{body}"
        );
        // Every package is in the table, each linked to its finding page.
        for b in &unit.bumps {
            assert!(
                body.contains(&format!(
                    "[`{}`](https://app.example.com/security/detail?id=",
                    b.package
                )),
                "{}",
                b.package
            );
        }
        assert!(body.contains(&links.detail));
        // What to check: the P0 and P1 packages first, then majors.
        let wtc = &body[body.find("## What to check").unwrap()..body.find("## Proof").unwrap()];
        let order: Vec<usize> = wtc
            .lines()
            .filter_map(|l| l.strip_prefix("### `@scope/package-number-"))
            .map(|l| l[..2].parse().unwrap())
            .collect();
        assert_eq!(&order[..6], &[0, 1, 2, 3, 4, 5], "{order:?}");
        assert!(
            order.iter().all(|p| *p < 37),
            "only P0, P1 and majors in full: {order:?}"
        );
        assert!(
            wtc.contains("<details><summary>The other 45 packages, by tier</summary>"),
            "{wtc}"
        );
        assert!(
            wtc.contains("- **Also need a look**: 27 packages, 27 major"),
            "{wtc}"
        );
        assert!(wtc.contains("- **P2**: 9 packages"), "{wtc}");
        assert!(wtc.contains("- **P3**: 9 packages"), "{wtc}");
        assert!(
            wtc.contains("  - and 4 more\n"),
            "lists capped under each package"
        );
        // Advisories: the P0 and P1 ones, then the rest counted.
        assert!(
            body.contains(
                "- and 209 more (10 P1, 102 P2, 97 P3): their ids are in the table above"
            ),
            "{body}"
        );
        assert!(body.contains("- and 204 more Dependabot alerts"));
        // The full detail document keeps every package and advisory.
        let doc = detail_doc(&unit, &pairs, &change, &check);
        for b in &unit.bumps {
            assert!(doc.contains(&format!("### `{}`", b.package)));
        }
        assert!(!doc.contains(MARKER));
    }

    /// A dependency fix run's account (#634: the bumps applied, the ones
    /// deferred with why, the sandbox's checks, the cost) is in the short
    /// description's "What to check" whole, and in the full detail.
    #[test]
    fn the_short_bundle_body_keeps_the_dependency_fix_runs_account() {
        let (unit, fs, mut check) = big_bundle();
        let pairs: Vec<(&Finding, &FindingState)> = fs.iter().map(|(f, s)| (f, s)).collect();
        let mut report = String::from("### Dependency fix run\n\n**Applied (40):**\n");
        for i in 0..40 {
            report.push_str(&format!(
                "- `@scope/package-number-{i:02}` 1.0.0 to 1.0.1 (package.json; same version line)\n"
            ));
        }
        report.push_str("\n**Deferred (15), the findings stay open:**\n");
        for i in 40..55 {
            report.push_str(&format!(
                "- `@scope/package-number-{i:02}` 1.0.0 to 2.0.0: a major version for a finding that is not reachable\n"
            ));
        }
        report.push_str("\n**Checks run in the sandbox:**\n- test: passes with these bumps\n\n**Used:** 3 sandbox probe(s); model 310K tokens\n");
        check.dep_report = report.clone();
        let links = BodyLinks {
            finding: "https://app.example.com/security/detail?id=".into(),
            detail: String::new(),
        };
        let change =
            "Raised the direct ranges and added overrides for transitive copies. ".repeat(40);
        assert!(uses_short_body(&unit, &pairs));
        let body = pr_body_linked(&unit, &pairs, &change, &check, &links);
        assert!(crate::pr_body_fit::fits(&body));
        assert!(body.contains(MARKER));
        let wtc = &body[body.find("## What to check").unwrap()..body.find("## Proof").unwrap()];
        assert!(
            wtc.starts_with(&format!("## What to check\n\n{}", report.trim())),
            "{wtc}"
        );
        // Over the limit anyway, the account is what stays.
        let fitted = crate::pr_body_fit::fit_to(&body, 20_000, None);
        assert!(fitted.contains(report.trim()), "{fitted}");
        assert!(fitted.contains(MARKER));
        let doc = detail_doc(&unit, &pairs, &change, &check);
        assert!(doc.contains(report.trim()));
    }

    /// CI ending rewrites "What to check" and Proof in place on the short
    /// description, which then still fits.
    #[test]
    fn the_short_bundle_body_takes_the_ci_rewrite_in_place() {
        let (unit, fs, mut check) = big_bundle();
        let pairs: Vec<(&Finding, &FindingState)> = fs.iter().map(|(f, s)| (f, s)).collect();
        let links = BodyLinks::default();
        let body = format!(
            "<!-- coderhelm:draft-status -->\n> Draft until CI passes.\n\n{}",
            pr_body_linked(&unit, &pairs, "Bumped.", &check, &links)
        );
        check.ci = crate::upgrade_notes::CiState {
            state: "failing".into(),
            failing: vec!["test".into()],
            checks: vec!["build".into(), "test".into()],
        };
        let fresh = pr_body_linked(&unit, &pairs, "Bumped.", &check, &links);
        let next = crate::upgrade_notes::replace_sections(
            &body,
            &fresh,
            &["## What to check", "## Proof"],
        );
        assert!(
            next.contains("CI fails on this pull request: `test`"),
            "{next}"
        );
        assert!(next.contains("## Proof\n\nCI fails on this pull request (`test`)"));
        assert!(next.starts_with("<!-- coderhelm:draft-status -->"));
        assert!(crate::pr_body_fit::fits(&next));
        assert_eq!(next.matches("## What to check").count(), 1);
    }

    /// A copy npm installs from inside its parent's tarball (`inBundle`):
    /// the lockfile says which package ships it, and a dependency keeps
    /// that only when every copy of its version is bundled.
    #[test]
    fn a_bundled_copy_names_the_package_that_ships_it() {
        let lock = json!({
            "lockfileVersion": 3,
            "packages": {
                "": {"dependencies": {"cloud-kit": "^2.278.0"}},
                "node_modules/cloud-kit": {"version": "2.278.0", "bundleDependencies": ["glob-match"], "dependencies": {"glob-match": "^11.0.9"}},
                "node_modules/cloud-kit/node_modules/glob-match": {"version": "11.0.9", "inBundle": true},
                "node_modules/glob": {"version": "11.0.0", "dependencies": {"glob-match": "^10.0.0"}},
                "node_modules/glob-match": {"version": "10.0.1"}
            }
        });
        let copies = npm_lock_copies(&lock);
        let of = |v: &str| {
            copies
                .iter()
                .find(|c| c.name == "glob-match" && c.version == v)
                .unwrap()
        };
        assert_eq!(of("11.0.9").bundled_in.as_deref(), Some("cloud-kit"));
        assert_eq!(of("10.0.1").bundled_in, None);
        let mut deps = vec![
            Dep {
                ecosystem: "npm".into(),
                name: "glob-match".into(),
                version: "11.0.9".into(),
                manifest: SBOM_MANIFEST.into(),
                ..Default::default()
            },
            Dep {
                ecosystem: "npm".into(),
                name: "glob-match".into(),
                version: "10.0.1".into(),
                manifest: SBOM_MANIFEST.into(),
                ..Default::default()
            },
        ];
        place_npm_copies(&mut deps, "infra/package-lock.json", &copies);
        assert_eq!(deps[0].bundled_in.as_deref(), Some("cloud-kit"));
        assert_eq!(deps[0].path, vec!["cloud-kit", "glob-match"]);
        assert_eq!(deps[1].bundled_in, None);
    }

    /// The advisory path never opens a pull request it knows can't work: a
    /// bundled copy gets no unit, a person's request for it is skipped with
    /// why, and the finding says what its fix waits on.
    #[test]
    fn a_bundled_finding_waits_on_its_parent_instead_of_a_pull_request() {
        let now = Utc::now();
        let cfg = SecurityConfig {
            bundle: Bundle::PerPackage,
            ..Default::default()
        };
        let (mut bundled, st) = adv_finding(
            "mm",
            "glob-match",
            "11.0.9",
            Some("11.0.10"),
            Tier::P1,
            "2026-12-10T00:00:00Z",
        );
        bundled.manifest = "infra/package-lock.json".into();
        let o = Observation {
            repo: bundled.repo.clone(),
            manifest: bundled.manifest.clone(),
            ecosystem: "npm".into(),
            package: "glob-match".into(),
            version: "11.0.9".into(),
            path: vec!["cloud-kit".into(), "glob-match".into()],
            bundled_in: Some("cloud-kit".into()),
            ..Default::default()
        };
        let (bundled, st, _) = apply(Some((bundled, st)), &o, now);
        assert_eq!(bundled.bundled_in.as_deref(), Some("cloud-kit"));
        let (free, free_st) = adv_finding(
            "ok",
            "tar",
            "6.2.1",
            Some("6.2.2"),
            Tier::P1,
            "2026-12-10T00:00:00Z",
        );
        assert!(!fixable(&bundled, &st, &cfg, now));
        assert!(fixable(&free, &free_st, &cfg, now));
        let all = vec![(bundled.clone(), st.clone()), (free, free_st)];
        let units = plan_units(&all, &cfg, now);
        assert!(
            units
                .iter()
                .all(|u| !u.finding_ids.contains(&"mm".to_string())),
            "{units:?}"
        );
        assert!(units
            .iter()
            .any(|u| u.finding_ids.contains(&"ok".to_string())));
        let (asked_units, skipped) = manual_units(&all, &ids(&["mm"]), &cfg, now);
        assert!(asked_units.is_empty());
        assert!(
            skipped[0].reason.contains("no override reaches it"),
            "{skipped:?}"
        );
        assert_eq!(
            bundled_wait(&bundled).unwrap(),
            "Waits on cloud-kit: it ships glob-match 11.0.9 inside its own package, where no override reaches it. The fix is a cloud-kit release that bundles 11.0.10 or later."
        );
        // Once the parent stops bundling it, the next read frees it.
        let o2 = Observation {
            bundled_in: None,
            ..o
        };
        let (freed, freed_st, _) = apply(Some((bundled, st)), &o2, now);
        assert!(fixable(&freed, &freed_st, &cfg, now));
    }
}
