//! Typed evidence: what a machine sends back about a round besides its
//! commits (`POST /api/runner/runs/{run_id}/evidence`).
//!
//! Evidence is a note for people, never a pass. Only CI on the pull
//! request and CoderHelm's own checks move a check or allow a merge. An
//! item is typed, so an injected agent can't plant free text ("all tests
//! pass") or smuggle data out in it: each field is checked here, on both
//! sides, and the server scans every text field again.
//!
//! - **Bound to the round**: the post names `round`, `epoch`, `base_sha`
//!   and `diff_hash`, which must be the lease's, the round's brief's and
//!   the round's last `diff` summary's, exactly as an upload is bound
//!   (`crate::upload`). An old epoch gets `epoch_moved`.
//! - **Sizes** ([`MAX_ITEMS`], [`TAIL_LINES`], [`TAIL_BYTES`],
//!   [`ROUND_BYTES`], [`UPLOADS_PER_MINUTE`]).
//! - **Redacted on the machine** ([`redact`]: the secret scan's `scrub` and
//!   the team's hidden field names), and **refused on the server** when a
//!   text field still holds something that looks like a secret: the item
//!   is refused and the field named, never the value ([`check_item`]).
//! - **Trust tags** ([`Trust`]): `recorded_by_runner` when the runner ran
//!   it, `reported_by_claude` when Claude says so. `server_verified` is set
//!   by the server only; an item that claims it is refused.
//! - **Content hashes**: a tail carries its sha256, checked on arrival, and
//!   the server records each item's hash so it can't be swapped later.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

/// Items a round may hold, across its posts.
pub const MAX_ITEMS: usize = 40;
/// Lines a log tail keeps, after redaction.
pub const TAIL_LINES: usize = 40;
/// Bytes a log tail keeps, after redaction.
pub const TAIL_BYTES: usize = 8 * 1024;
/// Everything a round's evidence may weigh, by default (the team may set
/// less, down to 0).
pub const ROUND_BYTES: u64 = 20 * 1024 * 1024;
/// Posts a run may make in a minute.
pub const UPLOADS_PER_MINUTE: usize = 10;
/// File parts a post may carry (none are taken yet; see [`FILES_NOT_TAKEN`]).
pub const FILE_PARTS: usize = 4;
/// The longest short text field (a check, a step, a reason).
pub const FIELD_MAX: usize = 300;
/// The longest command.
pub const COMMAND_MAX: usize = 1000;
/// The most extra runs an item records (the flaky check runs twice more).
pub const RUNS_MAX: usize = 5;
/// The most skipped steps and version notes an item lists.
pub const LIST_MAX: usize = 20;

/// Why a file part is refused: screenshots and traces need their own
/// private store, which local runs don't have yet.
pub const FILES_NOT_TAKEN: &str =
    "Screenshots and traces aren't taken from machines yet; send the items without files.";

/// What an item is.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum Kind {
    /// A test command and its result.
    TestRun,
    /// A failing CI check, run on the machine before and after the fix.
    CiRepro,
    Services,
    Screenshot,
    E2eTrace,
    QuerySummary,
    Perf,
    LocalReview,
    SetupUsed,
}

impl Kind {
    pub fn as_str(self) -> &'static str {
        match self {
            Kind::TestRun => "test_run",
            Kind::CiRepro => "ci_repro",
            Kind::Services => "services",
            Kind::Screenshot => "screenshot",
            Kind::E2eTrace => "e2e_trace",
            Kind::QuerySummary => "query_summary",
            Kind::Perf => "perf",
            Kind::LocalReview => "local_review",
            Kind::SetupUsed => "setup_used",
        }
    }

    /// Kinds the server takes today. The others come with the build steps
    /// that produce them (services, screenshots, the local review).
    pub fn taken(self) -> bool {
        matches!(
            self,
            Kind::TestRun
                | Kind::CiRepro
                | Kind::Services
                | Kind::QuerySummary
                | Kind::LocalReview
                | Kind::SetupUsed
        )
    }
}

/// Who made the item.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum ProducedBy {
    /// The runner ran the command and captured what happened.
    Runner,
    /// Claude says so (from its own `Bash` output). Lower trust.
    Claude,
}

/// How far an item can be trusted, shown wherever it is used.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum Trust {
    RecordedByRunner,
    ReportedByClaude,
    /// CoderHelm's own CI or sandbox saw the same thing. Set by the server
    /// only.
    ServerVerified,
}

impl Trust {
    /// The tag a machine's item gets from who made it.
    pub fn of(by: ProducedBy) -> Trust {
        match by {
            ProducedBy::Runner => Trust::RecordedByRunner,
            ProducedBy::Claude => Trust::ReportedByClaude,
        }
    }
}

/// One run of a command.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct RunResult {
    pub exit: i32,
    #[serde(default)]
    pub passed: u32,
    #[serde(default)]
    pub failed: u32,
    #[serde(default)]
    pub skipped: u32,
    #[serde(default)]
    pub ms: u64,
    /// The last lines of the output, redacted ([`tail_of`]).
    #[serde(default)]
    pub tail: String,
    /// sha256 of `tail`, hex.
    #[serde(default)]
    pub tail_sha256: String,
}

impl RunResult {
    pub fn passed_run(&self) -> bool {
        self.exit == 0 && self.failed == 0
    }
}

/// A service a run used.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct ServiceRef {
    pub name: String,
    pub image: String,
}

/// Where a command ran: versions, the system, the time zone and locale.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct Env {
    /// `macos-15`, `ubuntu-24.04`.
    #[serde(default)]
    pub os: String,
    /// `arm64`, `x64`.
    #[serde(default)]
    pub arch: String,
    #[serde(default)]
    pub tz: String,
    #[serde(default)]
    pub locale: String,
    /// Tool to version (`node` to `22.11.0`).
    #[serde(default)]
    pub tools: BTreeMap<String, String>,
    #[serde(default)]
    pub services: Vec<ServiceRef>,
}

/// Why a step of the job wasn't run on the machine.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum SkipWhy {
    /// It reads `secrets.*`.
    NeedsSecret,
    /// It signs in to a cloud with GitHub's OIDC token.
    NeedsOidc,
    /// It uses `github.token` or `GITHUB_TOKEN`.
    NeedsGithubToken,
    /// It needs the job's services (Postgres, Redis), which local runs
    /// don't start yet.
    NeedsServices,
    /// It reads another step's outputs.
    StepOutput,
    /// The pull request changed the workflow and nobody with write access
    /// approved it.
    ChangedWorkflow,
    /// A `uses:` action: the runner runs no actions.
    UsesAction,
    /// A shell the runner doesn't run (`pwsh`, `python`).
    Shell,
    /// The job runs on another system (Windows, macOS on Linux).
    OtherOs,
    /// It reads a value only GitHub knows (`github.event`, `vars`,
    /// `inputs`, `needs`).
    GithubValue,
}

impl SkipWhy {
    /// A few plain words.
    pub fn words(self) -> &'static str {
        match self {
            SkipWhy::NeedsSecret => "needs the team's secrets",
            SkipWhy::NeedsOidc => "needs GitHub's sign-in to a cloud account",
            SkipWhy::NeedsGithubToken => "needs GitHub's token",
            SkipWhy::NeedsServices => "needs services this machine doesn't start",
            SkipWhy::StepOutput => "reads another step's outputs",
            SkipWhy::ChangedWorkflow => {
                "comes from a workflow this pull request changed, not yet approved by someone with write access"
            }
            SkipWhy::UsesAction => "is an action, which the runner doesn't run",
            SkipWhy::Shell => "uses a shell the runner doesn't run",
            SkipWhy::OtherOs => "runs on another system",
            SkipWhy::GithubValue => "reads a value only GitHub knows",
        }
    }
}

/// A step not run, and why.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct Skip {
    pub step: String,
    pub why: SkipWhy,
    /// The names it needs (`VERCEL_TOKEN`), never values.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub names: Vec<String>,
}

/// What a CI reproduction came to. The words are fixed and few
/// ([`Verdict::words`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum Verdict {
    ReproducedThenPassed,
    ReproducedStillFailing,
    DidntReproduce,
    CouldntRun,
}

impl Verdict {
    /// The fixed words; `reason` only for [`Verdict::CouldntRun`].
    pub fn words(self, reason: &str) -> String {
        match self {
            Verdict::ReproducedThenPassed => "Reproduced locally, then passed locally".into(),
            Verdict::ReproducedStillFailing => "Reproduced locally, still failing".into(),
            Verdict::DidntReproduce => "Didn't reproduce locally".into(),
            Verdict::CouldntRun => format!("Couldn't run here: {}", reason.trim()),
        }
    }

    /// The local result says the change works (only ever a note: CI
    /// decides).
    pub fn passed_locally(self) -> bool {
        self == Verdict::ReproducedThenPassed
    }
}

/// A version the repository or the job asks for that differs from the
/// machine's.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct VersionNote {
    pub tool: String,
    /// What this machine has (empty: not found).
    #[serde(default)]
    pub have: String,
    /// What the job or the repository uses.
    pub wanted: String,
    /// Where `wanted` comes from (`.nvmrc`, `the job`).
    #[serde(default)]
    pub from: String,
}

impl VersionNote {
    /// "you have 20.18.0, the job uses 22.11.0 (from .nvmrc)".
    pub fn line(&self) -> String {
        let have = if self.have.is_empty() {
            format!("{} isn't on this machine", self.tool)
        } else {
            format!("you have {} {}", self.tool, self.have)
        };
        let from = if self.from.is_empty() {
            String::new()
        } else {
            format!(" (from {})", self.from)
        };
        format!("{have}, the job uses {}{from}", self.wanted)
    }
}

/// One item.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct Item {
    pub kind: Kind,
    /// Chosen by the machine, unique in the round (`ev_` and letters,
    /// digits, `_` or `-`).
    pub id: String,
    pub produced_by: ProducedBy,
    /// The machine may say `recorded_by_runner` or `reported_by_claude`,
    /// matching `produced_by`; `server_verified` is refused.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trust: Option<Trust>,
    /// The CI check (`test (node 22)`), for `ci_repro`.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub check: String,
    /// The job's step.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub step: String,
    /// The command as the runner ran it.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub command: String,
    /// `test_run`: the run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result: Option<RunResult>,
    /// `ci_repro`: before the fix.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub before: Option<RunResult>,
    /// `ci_repro`: after the fix.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub after: Option<RunResult>,
    /// More runs of the same command (the flaky check before a fix).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub runs: Vec<RunResult>,
    /// The job's full step after the fix, when it was run too.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub full_step: Option<RunResult>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub env: Option<Env>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub skipped: Vec<Skip>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub versions: Vec<VersionNote>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verdict: Option<Verdict>,
    /// Why it couldn't run, for [`Verdict::CouldntRun`].
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub reason: String,
    /// The change `after` ran on (the round's `diff` hash); an item whose
    /// hash isn't the final upload's is "for an earlier version".
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub diff_hash: String,
    /// `services`: what the round's local services came to (recorded by the
    /// runner only).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub services: Option<crate::services::ServicesUsed>,
    /// The name of the post's file part this item describes (refused for
    /// now: [`FILES_NOT_TAKEN`]).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub file: String,
    /// `query_summary`: the shape of one query on the person's own dev
    /// database (`crate::data::QuerySummary`), never a row.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub query: Option<crate::data::QuerySummary>,
    /// `local_review`: the local self-review before upload (advisory).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub local_review: Option<crate::review::LocalReview>,
    /// `setup_used`: what of the person's own setup the round used.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub setup_used: Option<crate::setup::SetupUsed>,
}

/// `POST /api/runner/runs/{run_id}/evidence`: the JSON part (`meta`) of a
/// multipart post; file parts follow it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct EvidencePost {
    pub round: u32,
    pub epoch: u64,
    /// The round's `base_sha`.
    pub base_sha: String,
    /// The round's last posted `diff` hash; empty before any change.
    #[serde(default)]
    pub diff_hash: String,
    pub items: Vec<Item>,
}

/// An item the server refused, and the field that made it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct Refusal {
    #[serde(default)]
    pub id: String,
    /// `secret`, `trust_forged`, `producer`, `too_large`, `too_many`,
    /// `hash_mismatch`, `bad_field`, `kind_not_taken`, `files_not_taken`,
    /// `duplicate`.
    pub code: String,
    /// The field (`before.tail`, `trust`), never its value.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub field: String,
    pub message: String,
}

/// The answer to [`EvidencePost`].
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct EvidenceAnswer {
    /// Ids kept.
    pub accepted: Vec<String>,
    #[serde(default)]
    pub refused: Vec<Refusal>,
}

/// An item as the server keeps it: the trust tag it set, when it came,
/// and the hash of what came.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct StoredItem {
    pub item: Item,
    pub trust: Trust,
    pub received_at: String,
    pub content_sha256: String,
    /// The item's `diff_hash` isn't the round's final upload's: it is for
    /// an earlier version of the change.
    #[serde(default)]
    pub earlier_version: bool,
}

/// A round's evidence, for the run page.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct EvidenceRound {
    pub round: u32,
    /// The commit the round's work was pushed as, short, when it was.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub commit: String,
    pub items: Vec<StoredItem>,
}

/// "Passed on the machine, failed in CI": the two environments side by
/// side and the likeliest difference.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct Differs {
    pub round: u32,
    pub check: String,
    /// The test that passed here and fails in CI, when one is named.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub test: String,
    pub local: Env,
    pub ci: Env,
    /// Passes out of runs on the machine (after the fix).
    pub local_passed: u32,
    pub local_runs: u32,
    /// What CI saw: failed out of runs.
    pub ci_failed: u32,
    pub ci_runs: u32,
    /// One plain sentence: "the time zone: the test builds a date at
    /// midnight".
    pub likeliest: String,
    /// The row the likeliest difference is (`tz`, `os`, a tool name).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub likeliest_row: String,
}

fn refusal(id: &str, code: &str, field: &str, message: String) -> Refusal {
    Refusal {
        id: id.to_string(),
        code: code.into(),
        field: field.into(),
        message,
    }
}

/// sha256 hex of a text.
pub fn sha256_hex(text: &str) -> String {
    hex::encode(Sha256::digest(text.as_bytes()))
}

/// A log tail as it may leave the machine: secrets scrubbed, the team's
/// hidden fields hidden, then the last [`TAIL_LINES`] lines within
/// [`TAIL_BYTES`]. Answers the tail and its sha256.
pub fn tail_of(output: &str, hidden: &[String]) -> (String, String) {
    let clean = hide_fields(&crate::scan::scrub(output), hidden);
    let lines: Vec<&str> = clean.lines().collect();
    let from = lines.len().saturating_sub(TAIL_LINES);
    let mut tail = lines[from..].join("\n");
    if tail.len() > TAIL_BYTES {
        let mut cut = tail.len() - TAIL_BYTES;
        while !tail.is_char_boundary(cut) {
            cut += 1;
        }
        tail = tail[cut..].to_string();
    }
    let sha = sha256_hex(&tail);
    (tail, sha)
}

/// `text` with the value after each hidden field name (`email: x`,
/// `"ssn": "x"`, `password=x`) replaced by `[hidden]`.
pub fn hide_fields(text: &str, hidden: &[String]) -> String {
    let mut out = text.to_string();
    for name in hidden {
        let name = name.trim();
        if name.is_empty()
            || name.len() > 64
            || !name
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
        {
            continue;
        }
        let Ok(re) = regex::Regex::new(&format!(
            r#"(?i)(["']?\b{}\b["']?\s*[:=]\s*)("[^"]*"|'[^']*'|[^\s,;}}]+)"#,
            regex::escape(name)
        )) else {
            continue;
        };
        out = re.replace_all(&out, "${1}[hidden]").into_owned();
    }
    out
}

impl Item {
    /// Every text field, by its name, for the scans.
    pub fn text_fields(&self) -> Vec<(String, &str)> {
        let mut out: Vec<(String, &str)> = vec![
            ("id".into(), self.id.as_str()),
            ("check".into(), self.check.as_str()),
            ("step".into(), self.step.as_str()),
            ("command".into(), self.command.as_str()),
            ("reason".into(), self.reason.as_str()),
            ("file".into(), self.file.as_str()),
        ];
        for (name, r) in [
            ("result", &self.result),
            ("before", &self.before),
            ("after", &self.after),
            ("full_step", &self.full_step),
        ] {
            if let Some(r) = r {
                out.push((format!("{name}.tail"), r.tail.as_str()));
            }
        }
        for (i, r) in self.runs.iter().enumerate() {
            out.push((format!("runs[{i}].tail"), r.tail.as_str()));
        }
        if let Some(e) = &self.env {
            out.push(("env.os".into(), e.os.as_str()));
            out.push(("env.arch".into(), e.arch.as_str()));
            out.push(("env.tz".into(), e.tz.as_str()));
            out.push(("env.locale".into(), e.locale.as_str()));
            for (k, v) in &e.tools {
                out.push((format!("env.tools.{}", crate::scan::scrub(k)), v.as_str()));
            }
            for (i, s) in e.services.iter().enumerate() {
                out.push((format!("env.services[{i}].name"), s.name.as_str()));
                out.push((format!("env.services[{i}].image"), s.image.as_str()));
            }
        }
        for (i, s) in self.skipped.iter().enumerate() {
            out.push((format!("skipped[{i}].step"), s.step.as_str()));
            for n in &s.names {
                out.push((format!("skipped[{i}].names"), n.as_str()));
            }
        }
        for (i, v) in self.versions.iter().enumerate() {
            out.push((format!("versions[{i}].tool"), v.tool.as_str()));
            out.push((format!("versions[{i}].have"), v.have.as_str()));
            out.push((format!("versions[{i}].wanted"), v.wanted.as_str()));
            out.push((format!("versions[{i}].from"), v.from.as_str()));
        }
        if let Some(q) = &self.query {
            out.push(("query.source".into(), q.source.as_str()));
            out.push(("query.shape".into(), q.shape.as_str()));
            out.push(("query.engine".into(), q.engine.as_str()));
            for (i, c) in q.columns.iter().enumerate() {
                out.push((format!("query.columns[{i}].name"), c.name.as_str()));
                out.push((format!("query.columns[{i}].type"), c.ty.as_str()));
            }
        }
        out
    }

    /// Every run result in the item.
    pub fn results(&self) -> Vec<(&'static str, &RunResult)> {
        let mut out = Vec::new();
        if let Some(r) = &self.result {
            out.push(("result", r));
        }
        if let Some(r) = &self.before {
            out.push(("before", r));
        }
        if let Some(r) = &self.after {
            out.push(("after", r));
        }
        if let Some(r) = &self.full_step {
            out.push(("full_step", r));
        }
        for r in &self.runs {
            out.push(("runs", r));
        }
        out
    }

    /// The size the item weighs in a round, in bytes.
    pub fn weight(&self) -> u64 {
        serde_json::to_vec(self)
            .map(|v| v.len() as u64)
            .unwrap_or(0)
    }

    /// sha256 of the item as stored, so it can't be swapped later.
    pub fn content_hash(&self) -> String {
        hex::encode(Sha256::digest(
            serde_json::to_vec(self).unwrap_or_default().as_slice(),
        ))
    }
}

/// Redacts an item on the machine before it is sent: every text field is
/// scrubbed of secrets, tails also lose the team's hidden fields and are
/// cut to size, and their hashes are set.
pub fn redact(item: &mut Item, hidden: &[String]) {
    let short = |s: &mut String, max: usize| {
        let cut: String = crate::scan::scrub(s).chars().take(max).collect();
        *s = cut;
    };
    short(&mut item.check, FIELD_MAX);
    short(&mut item.step, FIELD_MAX);
    short(&mut item.command, COMMAND_MAX);
    short(&mut item.reason, FIELD_MAX);
    let tail = |r: &mut RunResult| {
        let (t, sha) = tail_of(&r.tail, hidden);
        r.tail = t;
        r.tail_sha256 = sha;
    };
    for r in [
        &mut item.result,
        &mut item.before,
        &mut item.after,
        &mut item.full_step,
    ]
    .into_iter()
    .flatten()
    {
        tail(r);
    }
    item.runs.truncate(RUNS_MAX);
    for r in &mut item.runs {
        tail(r);
    }
    if let Some(e) = &mut item.env {
        short(&mut e.os, FIELD_MAX);
        short(&mut e.arch, FIELD_MAX);
        short(&mut e.tz, FIELD_MAX);
        short(&mut e.locale, FIELD_MAX);
        for v in e.tools.values_mut() {
            short(v, FIELD_MAX);
        }
    }
    item.skipped.truncate(LIST_MAX);
    item.versions.truncate(LIST_MAX);
    item.trust = Some(Trust::of(item.produced_by));
}

fn good_id(id: &str) -> bool {
    (1..=64).contains(&id.len())
        && id
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
}

/// Checks one item, on both sides. The server runs it after its own
/// secret scan of every text field; a refusal names the field, never its
/// value.
pub fn check_item(it: &Item) -> Result<(), Refusal> {
    let id = if good_id(&it.id) { it.id.as_str() } else { "" };
    if id.is_empty() {
        return Err(refusal(
            "",
            "bad_field",
            "id",
            "An item's id is 1 to 64 letters, digits, `_` or `-`.".into(),
        ));
    }
    if !it.kind.taken() {
        return Err(refusal(
            id,
            "kind_not_taken",
            "kind",
            format!(
                "`{}` items aren't taken from machines yet.",
                it.kind.as_str()
            ),
        ));
    }
    if !it.file.is_empty() {
        return Err(refusal(
            id,
            "files_not_taken",
            "file",
            FILES_NOT_TAKEN.into(),
        ));
    }
    match it.trust {
        Some(Trust::ServerVerified) => {
            return Err(refusal(
                id,
                "trust_forged",
                "trust",
                "Only CoderHelm marks an item verified; a machine can't.".into(),
            ))
        }
        Some(t) if t != Trust::of(it.produced_by) => {
            return Err(refusal(
                id,
                "trust_forged",
                "trust",
                "The trust tag doesn't match who made the item.".into(),
            ))
        }
        _ => {}
    }
    if it.kind == Kind::Services {
        if it.produced_by != ProducedBy::Runner {
            return Err(refusal(
                id,
                "producer",
                "produced_by",
                "Local services are recorded by the runner only.".into(),
            ));
        }
        match &it.services {
            None => {
                return Err(refusal(
                    id,
                    "bad_field",
                    "services",
                    "A services item says what the services were.".into(),
                ))
            }
            Some(u) => {
                if let Some(why) = u.invalid() {
                    return Err(refusal(id, "bad_field", "services", why.into()));
                }
            }
        }
    }
    if matches!(it.kind, Kind::LocalReview | Kind::SetupUsed) {
        if it.produced_by != ProducedBy::Runner {
            return Err(refusal(
                id,
                "producer",
                "produced_by",
                "The local review and the setup used are recorded by the runner only.".into(),
            ));
        }
        let body = match it.kind {
            Kind::LocalReview => it.local_review.as_ref().map(crate::review::check),
            _ => it.setup_used.as_ref().map(crate::setup::check),
        };
        match body {
            None => {
                return Err(refusal(
                    id,
                    "bad_field",
                    it.kind.as_str(),
                    format!("A `{}` item carries its body.", it.kind.as_str()),
                ))
            }
            Some(Err((field, why))) => {
                let code = if why.contains("secret") {
                    "secret"
                } else {
                    "bad_field"
                };
                return Err(refusal(id, code, field, why));
            }
            Some(Ok(())) => {}
        }
    }
    if it.kind == Kind::CiRepro && it.produced_by != ProducedBy::Runner {
        return Err(refusal(
            id,
            "producer",
            "produced_by",
            "A CI reproduction is recorded by the runner only.".into(),
        ));
    }
    let too_long = [
        ("check", &it.check, FIELD_MAX),
        ("step", &it.step, FIELD_MAX),
        ("reason", &it.reason, FIELD_MAX),
        ("command", &it.command, COMMAND_MAX),
    ]
    .into_iter()
    .find(|(_, v, max)| v.chars().count() > *max);
    if let Some((field, _, max)) = too_long {
        return Err(refusal(
            id,
            "too_large",
            field,
            format!("`{field}` is longer than {max} characters."),
        ));
    }
    if it.runs.len() > RUNS_MAX || it.skipped.len() > LIST_MAX || it.versions.len() > LIST_MAX {
        return Err(refusal(
            id,
            "too_large",
            "runs",
            "Too many runs, skipped steps or version notes in one item.".into(),
        ));
    }
    if !it.diff_hash.is_empty() && !crate::upload::looks_like_hash(&it.diff_hash) {
        return Err(refusal(
            id,
            "bad_field",
            "diff_hash",
            "`diff_hash` is 64 lowercase hex characters.".into(),
        ));
    }
    for (field, r) in it.results() {
        if r.tail.lines().count() > TAIL_LINES || r.tail.len() > TAIL_BYTES {
            return Err(refusal(
                id,
                "too_large",
                &format!("{field}.tail"),
                format!("A log tail is at most {TAIL_LINES} lines and 8 KB."),
            ));
        }
        if r.tail_sha256 != sha256_hex(&r.tail) {
            return Err(refusal(
                id,
                "hash_mismatch",
                &format!("{field}.tail_sha256"),
                "The tail's hash doesn't match the tail.".into(),
            ));
        }
    }
    for (field, text) in it.text_fields() {
        if text.chars().count() > TAIL_BYTES {
            return Err(refusal(
                id,
                "too_large",
                &field,
                format!("`{field}` is too long."),
            ));
        }
        // An id is random by design: only a provider token or a key counts
        // there (`scan::id_hit`). Every other field gets the strict scan.
        let hit = if field == "id" {
            crate::scan::id_hit(text)
        } else {
            crate::scan::text_hit(text)
        };
        if let Some(kind) = hit {
            return Err(refusal(
                id,
                "secret",
                &field,
                format!("`{field}` holds what looks like {kind}; the item wasn't taken."),
            ));
        }
    }
    match it.kind {
        Kind::CiRepro => {
            let Some(v) = it.verdict else {
                return Err(refusal(
                    id,
                    "bad_field",
                    "verdict",
                    "A CI reproduction names its verdict.".into(),
                ));
            };
            if v == Verdict::CouldntRun {
                if it.reason.trim().is_empty() {
                    return Err(refusal(
                        id,
                        "bad_field",
                        "reason",
                        "\"Couldn't run here\" says why.".into(),
                    ));
                }
            } else if it.before.is_none() || it.command.trim().is_empty() {
                return Err(refusal(
                    id,
                    "bad_field",
                    "before",
                    "A CI reproduction that ran has its command and its first run.".into(),
                ));
            }
            if v == Verdict::ReproducedThenPassed
                && !it.after.as_ref().is_some_and(RunResult::passed_run)
            {
                return Err(refusal(
                    id,
                    "bad_field",
                    "after",
                    "\"Then passed\" needs a passing run after the fix.".into(),
                ));
            }
        }
        Kind::QuerySummary => {
            // The shape of a query on the person's own dev database, as
            // the runner recorded it: no tails, no runs, nowhere for a row
            // to sit.
            let Some(q) = &it.query else {
                return Err(refusal(
                    id,
                    "bad_field",
                    "query",
                    "A query summary has its query's shape.".into(),
                ));
            };
            if it.produced_by != ProducedBy::Runner || q.source != "mine" {
                return Err(refusal(
                    id,
                    "producer",
                    "produced_by",
                    "A query summary from a machine is recorded by the runner, for its own dev database.".into(),
                ));
            }
            if it.result.is_some()
                || it.before.is_some()
                || it.after.is_some()
                || it.full_step.is_some()
                || !it.runs.is_empty()
                || !it.command.is_empty()
            {
                return Err(refusal(
                    id,
                    "bad_field",
                    "query",
                    "A query summary carries the query's shape only.".into(),
                ));
            }
            if q.shape.len() > crate::data::SHAPE_MAX
                || q.columns.len() > crate::data::SUMMARY_COLUMNS_MAX
                || q.columns
                    .iter()
                    .any(|c| c.name.len() > 128 || c.ty.len() > 64)
            {
                return Err(refusal(
                    id,
                    "too_large",
                    "query",
                    "A query summary's shape or columns are too long.".into(),
                ));
            }
        }
        Kind::TestRun if it.result.is_none() || it.command.trim().is_empty() => {
            return Err(refusal(
                id,
                "bad_field",
                "result",
                "A test run has its command and its result.".into(),
            ));
        }
        _ => {}
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    pub(crate) fn run(exit: i32, passed: u32, failed: u32, tail: &str) -> RunResult {
        RunResult {
            exit,
            passed,
            failed,
            skipped: 0,
            ms: 6200,
            tail: tail.into(),
            tail_sha256: sha256_hex(tail),
        }
    }

    /// Random ids as the server and runner make them (`ev_` and a uuid's 32
    /// hex digits), from a fixed seed so the test is the same every run.
    fn random_ids(n: usize) -> Vec<String> {
        let mut x: u64 = 0x9e37_79b9_7f4a_7c15;
        (0..n)
            .map(|_| {
                let mut hex = String::new();
                for _ in 0..2 {
                    x ^= x << 13;
                    x ^= x >> 7;
                    x ^= x << 17;
                    hex.push_str(&format!("{x:016x}"));
                }
                format!("ev_{hex}")
            })
            .collect()
    }

    #[test]
    fn a_random_evidence_id_is_never_refused_as_a_secret() {
        let ids = random_ids(20_000);
        // The strict text scan does flag some of them: the bug this guards.
        assert!(
            ids.iter().any(|id| crate::scan::text_hit(id).is_some()),
            "the sample no longer shows the case this test covers"
        );
        for id in &ids {
            let mut it = repro();
            it.id = id.clone();
            assert_eq!(check_item(&it).map_err(|r| r.field), Ok(()), "{id}");
        }
    }

    #[test]
    fn an_id_carrying_a_provider_token_is_still_refused() {
        let mut it = repro();
        it.id = format!("ghp_{}", "aB3dE5fG7hJ9kL1mN3pQ5rS7tU9vW1xY3zA5");
        let r = check_item(&it).unwrap_err();
        assert_eq!((r.code.as_str(), r.field.as_str()), ("secret", "id"));
        // Other fields keep the strict scan.
        let mut it = repro();
        let ids = random_ids(400);
        let strict = ids
            .iter()
            .find(|id| crate::scan::text_hit(id).is_some())
            .unwrap();
        it.command = format!("pnpm test --token {strict}");
        assert_eq!(check_item(&it).unwrap_err().field, "command");
    }

    pub(crate) fn repro() -> Item {
        Item {
            kind: Kind::CiRepro,
            id: "ev_01".into(),
            produced_by: ProducedBy::Runner,
            trust: None,
            check: "test (node 22)".into(),
            step: "Run unit tests".into(),
            command: "pnpm vitest run web/src/cart/SaveForLater.test.tsx".into(),
            result: None,
            before: Some(run(1, 23, 1, "Tests  1 failed | 23 passed (24)")),
            after: Some(run(0, 24, 0, "Tests  24 passed (24)")),
            runs: vec![],
            full_step: None,
            env: Some(Env {
                os: "macos-15".into(),
                arch: "arm64".into(),
                tz: "America/New_York".into(),
                locale: "en_US.UTF-8".into(),
                tools: [("node".to_string(), "22.11.0".to_string())].into(),
                services: vec![],
            }),
            skipped: vec![Skip {
                step: "Deploy preview".into(),
                why: SkipWhy::NeedsSecret,
                names: vec!["VERCEL_TOKEN".into()],
            }],
            versions: vec![],
            verdict: Some(Verdict::ReproducedThenPassed),
            reason: String::new(),
            diff_hash: String::new(),
            services: None,
            file: String::new(),
            query: None,
            local_review: None,
            setup_used: None,
        }
    }

    #[test]
    fn a_good_reproduction_passes() {
        let mut it = repro();
        redact(&mut it, &[]);
        assert_eq!(it.trust, Some(Trust::RecordedByRunner));
        assert_eq!(check_item(&it), Ok(()));
        // On the wire as the schema says.
        let v = serde_json::to_value(&it).unwrap();
        assert_eq!(v["kind"], "ci_repro");
        assert_eq!(v["verdict"], "reproduced_then_passed");
        assert_eq!(v["skipped"][0]["why"], "needs_secret");
    }

    #[test]
    fn a_forged_trust_tag_is_refused() {
        let mut it = repro();
        it.trust = Some(Trust::ServerVerified);
        let r = check_item(&it).unwrap_err();
        assert_eq!(
            (r.code.as_str(), r.field.as_str()),
            ("trust_forged", "trust")
        );
        // Claude's own item can't call itself the runner's.
        let mut it = repro();
        it.kind = Kind::TestRun;
        it.result = it.before.clone();
        it.produced_by = ProducedBy::Claude;
        it.trust = Some(Trust::RecordedByRunner);
        assert_eq!(check_item(&it).unwrap_err().code, "trust_forged");
        // A CI reproduction is the runner's only.
        let mut it = repro();
        it.produced_by = ProducedBy::Claude;
        assert_eq!(check_item(&it).unwrap_err().code, "producer");
    }

    #[test]
    fn a_secret_refuses_the_item_and_names_the_field_never_the_value() {
        let mut it = repro();
        let key = "ghp_aB3dE5fG7hJ9kL1mN3pQ5rS7tU9vW1xY3zA5";
        it.after = Some(run(0, 24, 0, &format!("token {key}")));
        let r = check_item(&it).unwrap_err();
        assert_eq!(r.code, "secret");
        assert_eq!(r.field, "after.tail");
        assert!(!r.message.contains("ghp_"));
        assert!(!serde_json::to_string(&r).unwrap().contains(key));
        // The machine's redaction removes it before it is sent.
        redact(&mut it, &[]);
        assert!(!it.after.as_ref().unwrap().tail.contains("ghp_"));
        assert_eq!(check_item(&it), Ok(()));
        // In the command too.
        let mut it = repro();
        it.command = "API_TOKEN=q8Xr2LmZ7vNw4KpT9sYb3HcJ pnpm test".into();
        assert_eq!(check_item(&it).unwrap_err().field, "command");
    }

    #[test]
    fn tails_are_capped_and_hashed() {
        let long: String = (0..200).map(|i| format!("line {i}\n")).collect();
        let (t, sha) = tail_of(&long, &[]);
        assert_eq!(t.lines().count(), TAIL_LINES);
        assert!(t.ends_with("line 199"));
        assert_eq!(sha, sha256_hex(&t));
        let wide = "x".repeat(20_000);
        let (t, _) = tail_of(&wide, &[]);
        assert!(t.len() <= TAIL_BYTES);
        // Too long, or a hash that doesn't match, is refused.
        let mut it = repro();
        it.before = Some(run(1, 0, 1, &long));
        assert_eq!(check_item(&it).unwrap_err().code, "too_large");
        let mut it = repro();
        if let Some(b) = &mut it.before {
            b.tail_sha256 = sha256_hex("something else");
        }
        let r = check_item(&it).unwrap_err();
        assert_eq!(
            (r.code.as_str(), r.field.as_str()),
            ("hash_mismatch", "before.tail_sha256")
        );
    }

    #[test]
    fn hidden_fields_are_hidden_in_tails() {
        let out = "expected {\"email\": \"dana@example.com\", id: 4}\nssn=123-45-6789 ok";
        let h = hide_fields(out, &["email".into(), "ssn".into()]);
        assert!(!h.contains("dana@example.com"));
        assert!(!h.contains("123-45-6789"));
        assert!(h.contains("id: 4"));
    }

    #[test]
    fn a_query_summary_carries_a_shape_and_never_rows() {
        let q = crate::data::QuerySummary {
            source: "mine".into(),
            shape: "SELECT user_id FROM saved_carts WHERE token = ?".into(),
            rows: 3,
            columns: vec![crate::data::Column {
                name: "user_id".into(),
                ty: "int8".into(),
            }],
            ms: 12,
            engine: "postgres".into(),
        };
        let mut it = repro();
        it.kind = Kind::QuerySummary;
        it.verdict = None;
        it.before = None;
        it.after = None;
        it.command = String::new();
        it.check = String::new();
        it.step = String::new();
        it.env = None;
        it.skipped = Vec::new();
        it.query = Some(q.clone());
        assert_eq!(check_item(&it), Ok(()));
        // A log tail would be a place for rows: refused.
        let mut t = it.clone();
        t.result = Some(run(0, 0, 0, "7 | dana@acme.test"));
        assert_eq!(check_item(&t).unwrap_err().field, "query");
        // Claude can't report one, and team sources are the server's.
        let mut c = it.clone();
        c.produced_by = ProducedBy::Claude;
        c.trust = None;
        assert_eq!(check_item(&c).unwrap_err().code, "producer");
        let mut team = it.clone();
        team.query = Some(crate::data::QuerySummary {
            source: "team:src_orders".into(),
            ..q.clone()
        });
        assert_eq!(check_item(&team).unwrap_err().code, "producer");
        // A secret in the shape is refused like any text field.
        let mut sec = it.clone();
        sec.query = Some(crate::data::QuerySummary {
            shape: "SELECT 1 -- ghp_aB3dE5fG7hJ9kL1mN3pQ5rS7tU9vW1xY3zA5".into(),
            ..q
        });
        assert_eq!(check_item(&sec).unwrap_err().code, "secret");
        let mut none = it;
        none.query = None;
        assert_eq!(check_item(&none).unwrap_err().field, "query");
    }

    #[test]
    fn the_shape_is_checked() {
        let mut it = repro();
        it.verdict = None;
        assert_eq!(check_item(&it).unwrap_err().field, "verdict");
        let mut it = repro();
        it.after = Some(run(1, 23, 1, "still"));
        assert_eq!(check_item(&it).unwrap_err().field, "after");
        let mut it = repro();
        it.verdict = Some(Verdict::CouldntRun);
        assert_eq!(check_item(&it).unwrap_err().field, "reason");
        it.reason = "needs secrets.VERCEL_TOKEN".into();
        assert_eq!(check_item(&it), Ok(()));
        let mut it = repro();
        it.kind = Kind::Screenshot;
        assert_eq!(check_item(&it).unwrap_err().code, "kind_not_taken");
        let mut it = repro();
        it.file = "shot.png".into();
        assert_eq!(check_item(&it).unwrap_err().code, "files_not_taken");
        let mut it = repro();
        it.id = "../x".into();
        assert_eq!(check_item(&it).unwrap_err().field, "id");
        // Unknown fields are refused by the schema itself.
        let mut v = serde_json::to_value(repro()).unwrap();
        v["passed_on_ci"] = serde_json::json!(true);
        assert!(serde_json::from_value::<Item>(v).is_err());
    }

    #[test]
    fn the_verdict_words_are_fixed() {
        assert_eq!(
            Verdict::ReproducedThenPassed.words(""),
            "Reproduced locally, then passed locally"
        );
        assert_eq!(
            Verdict::CouldntRun.words("needs secrets.VERCEL_TOKEN"),
            "Couldn't run here: needs secrets.VERCEL_TOKEN"
        );
        assert!(!Verdict::DidntReproduce.passed_locally());
        let n = VersionNote {
            tool: "node".into(),
            have: "20.18.0".into(),
            wanted: "22.11.0".into(),
            from: ".nvmrc".into(),
        };
        assert_eq!(
            n.line(),
            "you have node 20.18.0, the job uses 22.11.0 (from .nvmrc)"
        );
    }
}
