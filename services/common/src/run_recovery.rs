//! What a run does with an error from one of its passes, decided in one
//! place, before anything is marked failed.
//!
//! Every error a pass returns is read here and put in one of four kinds:
//!
//! - [`Kind::Transient`]: the network, a 5xx, a rate limit or throttling, a
//!   timeout. The run tries again after a backoff.
//! - [`Kind::Repairable`]: a state CoderHelm can put right itself (a branch
//!   or ref that isn't there, a base that moved or was deleted, a branch
//!   that conflicts with its base, a pull request of its own that was
//!   closed, a missing label, an expired token). The run repairs it, then
//!   goes on with the same pass from its checkpoint.
//! - [`Kind::NeedsPerson`]: something only a person has (the human-only
//!   list in [`crate::handback`]). Only this kind may stop a run, and then
//!   as "needs you", naming what the person does.
//! - [`Kind::TokenLimit`]: a model call the team's monthly token limit
//!   refused (`token_room::refusal`). The run pauses with its checkpoint
//!   kept and resumes by itself when the month turns or the limit is
//!   raised; it never waits on a person ([`usage_limit`]).
//! - [`Kind::Unknown`]: anything else. It is CoderHelm's own problem: tried
//!   again with longer waits each time, then parked for the self-heal sweep
//!   with an internal alert for CoderHelm's maintainers and one plain line
//!   on the run page. It never stops the run for a person.
//!
//! The same error met again without progress takes the next repair
//! strategy, never the same one twice ([`next`]); the attempts are kept on
//! the run record ([`Ledger`], [`FIELD_LEDGER`]) so every step and the
//! self-heal sweep read the same history.

use serde::{Deserialize, Serialize};

use crate::handback::HumanOnly;

/// Run attribute holding the [`Ledger`] JSON.
pub const FIELD_LEDGER: &str = "recovery";
/// Run attribute holding the error as it was raised (the run page and
/// `error_message` carry the plain words).
pub const FIELD_ERROR_DETAIL: &str = "error_detail";
/// Run attribute holding the error's kind code ([`Kind::code`]).
pub const FIELD_ERROR_KIND: &str = "error_kind";
/// Run attribute: the continuation message the self-heal sweep sends to
/// resume the run from its checkpoint (a `WorkerMessage` as JSON).
pub const FIELD_RESUME_MESSAGE: &str = "resume_message";

/// Tries of a transient error with no progress before the run stops.
pub const MAX_TRANSIENT_TRIES: usize = 5;
/// Tries of an error nobody classified, with longer waits each time, before
/// the run is parked for the self-heal sweep.
pub const MAX_UNKNOWN_TRIES: usize = 3;
/// The longest backoff (SQS takes up to 900 seconds).
pub const MAX_BACKOFF_SECS: u32 = 600;

/// What kind of error a pass met.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Kind {
    Transient,
    Repairable,
    NeedsPerson,
    /// The team's monthly token limit refused a model call: a pause.
    TokenLimit,
    Unknown,
}

impl Kind {
    pub fn code(self) -> &'static str {
        match self {
            Kind::Transient => "transient",
            Kind::Repairable => "repairable",
            Kind::NeedsPerson => "needs_person",
            Kind::TokenLimit => "token_limit",
            Kind::Unknown => "unknown",
        }
    }

    /// Whether CoderHelm gets past this kind by itself: the self-heal
    /// sweep resumes a run that stopped on it.
    pub fn resumable(self) -> bool {
        matches!(self, Kind::Transient | Kind::Repairable)
    }

    /// Whether a run that stopped on this kind is parked as `failed` for
    /// the self-heal sweep: what CoderHelm gets past by itself, and an error
    /// of its own nobody classified (its maintainers are alerted, and a
    /// release may fix it; the sweep resumes it only when this release
    /// parked it: [`FIELD_ERROR_KIND`] is `unknown`). A token limit pause
    /// is woken by the limit, never parked.
    pub fn parks(self) -> bool {
        self.resumable() || self == Kind::Unknown
    }
}

/// A state CoderHelm can repair.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "repair", rename_all = "snake_case")]
pub enum Repair {
    /// A compare or ref read answered 404: `head` (or `base`) isn't in
    /// `owner/repo`. Empty names when the error didn't say.
    MissingRef {
        owner: String,
        repo: String,
        base: String,
        head: String,
    },
    /// The branch is behind its base, conflicts with it, or was rebased
    /// under the run (not a fast forward).
    BranchBehind {
        owner: String,
        repo: String,
        branch: String,
    },
    /// A pull request of the run's own was closed.
    ClosedOwnPr {
        owner: String,
        repo: String,
        number: u64,
    },
    /// A label the run adds doesn't exist in the repository.
    MissingLabel {
        owner: String,
        repo: String,
        name: String,
    },
    /// The installation token expired or was refused as bad credentials.
    ExpiredToken,
    /// The run's own steps stopped making progress ("steps N and N+1 made no
    /// progress"): trying the same step again meets the same stop, so the
    /// repair changes where the run resumes, and past that the run is parked
    /// as CoderHelm's own problem, never handed to a person.
    Stalled,
}

impl Repair {
    /// The ways to repair it, tried in order: an error met again without
    /// progress takes the next one.
    pub fn strategies(&self) -> &'static [Strategy] {
        match self {
            Repair::MissingRef { .. } => &[
                Strategy::ReconcileCheckpoint,
                Strategy::RecreateBranch,
                Strategy::RestartFromPlan,
            ],
            Repair::BranchBehind { .. } => &[Strategy::UpdateFromBase, Strategy::RestartFromPlan],
            Repair::ClosedOwnPr { .. } => &[Strategy::ReopenPr, Strategy::RestartFromPlan],
            Repair::MissingLabel { .. } => &[Strategy::CreateLabel],
            Repair::ExpiredToken => &[Strategy::RefreshToken, Strategy::RefreshToken],
            Repair::Stalled => &[Strategy::RestartFromPlan],
        }
    }

    pub fn code(&self) -> &'static str {
        match self {
            Repair::MissingRef { .. } => "missing_ref",
            Repair::BranchBehind { .. } => "branch_behind",
            Repair::ClosedOwnPr { .. } => "closed_own_pr",
            Repair::MissingLabel { .. } => "missing_label",
            Repair::ExpiredToken => "expired_token",
            Repair::Stalled => "stalled",
        }
    }
}

/// The words every no-progress stop of the run's own steps carries
/// (`steps::plan_stall_reason` and the implement stall's reason).
const STALL_MARKS: &[&str] = &["made no progress"];

/// How such a stop begins ("Stopped: steps 3 and 4 made no progress ..."),
/// lowercased as `classify` reads it.
const STALL_LEAD: &str = "stopped: steps ";

/// One way to repair a [`Repair`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Strategy {
    /// The checkpoint names a branch that isn't in the run's repository
    /// (another repository's branch in a multi-repo run, or one never
    /// pushed): the checkpoint goes back to the plan, so the pass starts on
    /// the branch that repository's own name gives, created before any
    /// compare. A deleted base moves to the repository's default branch.
    ReconcileCheckpoint,
    /// The run's own missing branch is created from the base.
    RecreateBranch,
    /// The pass starts again from the plan (never planned again): its
    /// branch is set up afresh by the usual branch start, which keeps a
    /// branch with an open pull request and never drops a person's commits.
    RestartFromPlan,
    /// The base is merged into the branch.
    UpdateFromBase,
    /// The run's own closed pull request is reopened.
    ReopenPr,
    /// The label is created.
    CreateLabel,
    /// A new installation token is fetched.
    RefreshToken,
}

impl Strategy {
    pub fn code(self) -> &'static str {
        match self {
            Strategy::ReconcileCheckpoint => "reconcile_checkpoint",
            Strategy::RecreateBranch => "recreate_branch",
            Strategy::RestartFromPlan => "restart_from_plan",
            Strategy::UpdateFromBase => "update_from_base",
            Strategy::ReopenPr => "reopen_pr",
            Strategy::CreateLabel => "create_label",
            Strategy::RefreshToken => "refresh_token",
        }
    }
}

/// An error, read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Classified {
    pub kind: Kind,
    pub repair: Option<Repair>,
    /// For [`Kind::NeedsPerson`]: why only a person can do it.
    pub person: Option<HumanOnly>,
    /// The error in plain words: never a URL, a JSON body or a status dump.
    pub plain: String,
    /// The same error, met again, has the same signature.
    pub signature: String,
}

/// A GitHub HTTP error as `status_error_message` and reqwest write it:
/// "HTTP status client error (404 Not Found) for url (https://...)".
#[derive(Debug, Clone, PartialEq, Eq)]
struct HttpError {
    status: u16,
    phrase: String,
    url: String,
}

fn http_error(text: &str) -> Option<HttpError> {
    let at = text.find("HTTP status ")?;
    let rest = &text[at..];
    let open = rest.find('(')?;
    let close = rest[open..].find(')')? + open;
    let inside = &rest[open + 1..close];
    let (code, phrase) = inside.split_once(' ').unwrap_or((inside, ""));
    let status = code.trim().parse::<u16>().ok()?;
    let url = rest
        .find("for url (")
        .map(|u| {
            let s = &rest[u + "for url (".len()..];
            s[..s.find(')').unwrap_or(s.len())].to_string()
        })
        .unwrap_or_default();
    Some(HttpError {
        status,
        phrase: phrase.trim().to_string(),
        url,
    })
}

/// `owner`, `repo` and the path after them, from a GitHub API URL.
fn repo_path(url: &str) -> Option<(String, String, String)> {
    let at = url.find("/repos/")?;
    let rest = &url[at + "/repos/".len()..];
    let rest = rest.split(['?', '#']).next().unwrap_or(rest);
    let mut parts = rest.splitn(3, '/');
    let owner = parts.next()?.to_string();
    let repo = parts.next()?.to_string();
    let path = parts.next().unwrap_or("").to_string();
    (!owner.is_empty() && !repo.is_empty()).then_some((owner, repo, path))
}

fn contains_any(t: &str, marks: &[&str]) -> bool {
    marks.iter().any(|m| t.contains(m))
}

/// Marks of an error that passes by itself.
const TRANSIENT_MARKS: &[&str] = &[
    "too many requests",
    "rate limit",
    "secondary rate",
    "throttl",
    "slow down",
    "provisionedthroughputexceeded",
    "requestlimitexceeded",
    "serviceunavailable",
    "service unavailable",
    "internalservererror",
    "internal server error",
    "bad gateway",
    "gateway timeout",
    "temporarily unavailable",
    "overloaded",
    "timed out",
    "timeout",
    "time limit",
    "connection reset",
    "connection refused",
    "connection closed",
    "broken pipe",
    "error sending request",
    "dispatch failure",
    "dns error",
    "unexpected eof",
    "worker process was terminated",
    "no response",
];

/// The codes of an outage of CoderHelm's own servers, as an error's text
/// carries them (`hybrid::client::CallError` writes its code in brackets).
const OUTAGE_CODES: &[&str] = &["(broker_unavailable)", "(broker_unreachable)"];

/// After the name of a branch whose commits a run goes on from, when GitHub
/// doesn't have it any more (the worker's `kept_work`).
pub const WORK_GONE: &str = "which has the work this run goes on from, isn't on GitHub any more";

/// Reads an error (its text with its causes, `run_fail::error_text`).
pub fn classify(text: &str) -> Classified {
    let raw = text.trim();
    let t = raw.to_lowercase();
    let http = http_error(raw);
    let mk = |kind: Kind, repair: Option<Repair>, person: Option<HumanOnly>| {
        let plain = plain_words(raw, kind, repair.as_ref(), http.as_ref());
        let signature = signature(raw, repair.as_ref());
        Classified {
            kind,
            repair,
            person,
            plain,
            signature,
        }
    };
    if raw.is_empty() {
        return mk(Kind::Unknown, None, None);
    }

    // The push gate stopped a change that holds a secret: a person looks
    // at it, never a retry. Said with where it is, never the value.
    if let Some(detail) = crate::push_gate::outgoing::stopped_in(raw) {
        return Classified {
            kind: Kind::NeedsPerson,
            repair: None,
            person: Some(HumanOnly::PersonAction),
            plain: format!("{}{detail}", crate::push_gate::outgoing::STOP_LEAD),
            signature: signature(raw, None),
        };
    }

    // The person's commits the run builds on are gone: only they can put
    // them back, and nothing is planned without them.
    if raw.contains(WORK_GONE) {
        return mk(Kind::NeedsPerson, None, Some(HumanOnly::PersonAction));
    }

    // The team's monthly token limit refused a model call, in either
    // wording: a pause that resumes by itself, never a person's step.
    if crate::token_room::refusal(raw).is_some() || crate::token_watch::read_refusal(raw).is_some()
    {
        return mk(Kind::TokenLimit, None, Some(HumanOnly::UsageLimit));
    }

    // CoderHelm's own servers didn't answer (the codes `hybrid::client`
    // gives an outage, which every such error carries wherever it was
    // wrapped): it passes by itself, and no person has anything to do.
    if contains_any(&t, OUTAGE_CODES) {
        return mk(Kind::Transient, None, None);
    }

    // Only a person has it.
    if let Some(h) = crate::handback::human_only_in(raw) {
        return mk(Kind::NeedsPerson, None, Some(h));
    }
    if t.contains("limit exceeded") && t.contains("settings") {
        return mk(Kind::NeedsPerson, None, Some(HumanOnly::UsageLimit));
    }
    if http.as_ref().is_some_and(|h| h.status == 403)
        && !contains_any(&t, &["rate limit", "secondary rate"])
    {
        return mk(Kind::NeedsPerson, None, Some(HumanOnly::MissingAccess));
    }

    // A token CoderHelm fetches again.
    if http.as_ref().is_some_and(|h| h.status == 401)
        || contains_any(
            &t,
            &[
                "bad credentials",
                "token expired",
                "token has expired",
                "expired token",
            ],
        )
    {
        return mk(Kind::Repairable, Some(Repair::ExpiredToken), None);
    }

    // The run's own steps stopped making progress: a state CoderHelm
    // changes (where the run resumes), never a retry of the same step and
    // never an unknown error.
    // Only the steps' own stop, which leads the error: never the words
    // somewhere in a cause or a quoted output.
    if http.is_none() && t.starts_with(STALL_LEAD) && contains_any(&t, STALL_MARKS) {
        return mk(Kind::Repairable, Some(Repair::Stalled), None);
    }

    // A pause.
    if let Some(h) = &http {
        if h.status >= 500 || h.status == 429 || h.status == 408 {
            return mk(Kind::Transient, None, None);
        }
    }
    if contains_any(&t, TRANSIENT_MARKS) {
        return mk(Kind::Transient, None, None);
    }

    let (owner, repo, path) = http
        .as_ref()
        .and_then(|h| repo_path(&h.url))
        .unwrap_or_default();

    // A state CoderHelm puts right.
    if http.as_ref().is_some_and(|h| h.status == 404) {
        if let Some(refs) = path.strip_prefix("compare/") {
            let refs = refs.replace("%2F", "/").replace("%2f", "/");
            let (base, head) = refs
                .split_once("...")
                .or_else(|| refs.split_once(".."))
                .unwrap_or(("", refs.as_str()));
            return mk(
                Kind::Repairable,
                Some(Repair::MissingRef {
                    owner,
                    repo,
                    base: base.to_string(),
                    head: head.to_string(),
                }),
                None,
            );
        }
        for prefix in ["git/ref/heads/", "git/refs/heads/", "branches/"] {
            if let Some(b) = path.strip_prefix(prefix) {
                return mk(
                    Kind::Repairable,
                    Some(Repair::MissingRef {
                        owner,
                        repo,
                        base: String::new(),
                        head: b.to_string(),
                    }),
                    None,
                );
            }
        }
    }
    if let Some(base) = deleted_base(raw) {
        return mk(
            Kind::Repairable,
            Some(Repair::MissingRef {
                owner: base.0,
                repo: base.1,
                base: base.2,
                head: String::new(),
            }),
            None,
        );
    }
    if contains_any(
        &t,
        &[
            "reference does not exist",
            "no commit found for",
            "branch not found",
            "not a valid ref",
        ],
    ) {
        return mk(
            Kind::Repairable,
            Some(Repair::MissingRef {
                owner,
                repo,
                base: String::new(),
                head: String::new(),
            }),
            None,
        );
    }
    if contains_any(
        &t,
        &[
            "merge conflict",
            "not mergeable",
            "not a fast forward",
            "not a fast-forward",
            "head branch was modified",
            "base branch was modified",
            "is behind its base",
        ],
    ) {
        let branch = path
            .strip_prefix("git/refs/heads/")
            .unwrap_or("")
            .to_string();
        return mk(
            Kind::Repairable,
            Some(Repair::BranchBehind {
                owner,
                repo,
                branch,
            }),
            None,
        );
    }
    if t.contains("label") && contains_any(&t, &["does not exist", "not found"]) {
        let name = backticked(raw).unwrap_or_default();
        return mk(
            Kind::Repairable,
            Some(Repair::MissingLabel { owner, repo, name }),
            None,
        );
    }
    if contains_any(
        &t,
        &["pull request is closed", "pr is closed", "was closed"],
    ) {
        let number = path
            .strip_prefix("pulls/")
            .and_then(|p| p.split('/').next())
            .and_then(|n| n.parse().ok())
            .unwrap_or(0);
        return mk(
            Kind::Repairable,
            Some(Repair::ClosedOwnPr {
                owner,
                repo,
                number,
            }),
            None,
        );
    }
    mk(Kind::Unknown, None, None)
}

/// The words [`deleted_base_error`] writes.
const DELETED_BASE: &str = "the base branch `";

/// The error a compare raises when its base is what's missing: the
/// classifier reads it back as a [`Repair::MissingRef`] with the base set.
pub fn deleted_base_error(owner: &str, repo: &str, base: &str) -> String {
    format!("{DELETED_BASE}{base}` doesn't exist in {owner}/{repo} (it was deleted or renamed)")
}

fn deleted_base(raw: &str) -> Option<(String, String, String)> {
    let at = raw.find(DELETED_BASE)?;
    let rest = &raw[at + DELETED_BASE.len()..];
    let end = rest.find('`')?;
    let base = rest[..end].to_string();
    let rest = rest[end..].strip_prefix("` doesn't exist in ")?;
    let full = rest.split_whitespace().next()?;
    let (owner, repo) = full.split_once('/')?;
    Some((owner.to_string(), repo.to_string(), base))
}

fn backticked(raw: &str) -> Option<String> {
    let a = raw.find('`')?;
    let b = raw[a + 1..].find('`')? + a + 1;
    Some(raw[a + 1..b].to_string())
}

/// The same error has the same signature: ids, numbers and hashes are
/// dropped, a repair is named by what it repairs.
pub fn signature(raw: &str, repair: Option<&Repair>) -> String {
    if let Some(r) = repair {
        return match r {
            Repair::MissingRef {
                owner,
                repo,
                base,
                head,
            } => format!("missing_ref:{owner}/{repo}:{base}...{head}").to_lowercase(),
            Repair::BranchBehind {
                owner,
                repo,
                branch,
            } => format!("branch_behind:{owner}/{repo}:{branch}").to_lowercase(),
            Repair::ClosedOwnPr {
                owner,
                repo,
                number,
            } => format!("closed_own_pr:{owner}/{repo}#{number}").to_lowercase(),
            Repair::MissingLabel { owner, repo, name } => {
                format!("missing_label:{owner}/{repo}:{name}").to_lowercase()
            }
            Repair::ExpiredToken => "expired_token".into(),
            Repair::Stalled => "stalled".into(),
        };
    }
    let mut out = String::new();
    let mut last_hash = false;
    for c in raw.to_lowercase().chars() {
        if c.is_ascii_digit() {
            if !last_hash {
                out.push('#');
            }
            last_hash = true;
        } else {
            out.push(c);
            last_hash = false;
        }
    }
    let squashed = out.split_whitespace().collect::<Vec<_>>().join(" ");
    crate::truncate_str(&squashed, 200).to_string()
}

/// Text with every URL and JSON body taken out.
fn without_dumps(raw: &str) -> String {
    let mut s = raw.to_string();
    // "for url (...)" and anything that follows a JSON body.
    if let Some(i) = s.find(" for url (") {
        let tail = &s[i + " for url (".len()..];
        let end = tail.find(')').map(|e| i + " for url (".len() + e + 1);
        s = match end {
            Some(e) => format!("{}{}", &s[..i], &s[e..]),
            None => s[..i].to_string(),
        };
    }
    if let Some(i) = s.find(": {") {
        s.truncate(i);
    }
    if let Some(i) = s.find('{') {
        s.truncate(i);
    }
    let words: Vec<&str> = s
        .split_whitespace()
        .filter(|w| !w.starts_with("http://") && !w.starts_with("https://"))
        .collect();
    words
        .join(" ")
        .trim_end_matches([':', ',', ';', ' '])
        .to_string()
}

fn plain_words(raw: &str, kind: Kind, repair: Option<&Repair>, http: Option<&HttpError>) -> String {
    let status = http
        .map(|h| format!("{} {}", h.status, h.phrase).trim().to_string())
        .unwrap_or_default();
    let said = |what: &str| {
        if status.is_empty() {
            format!("{what}.")
        } else {
            format!("{what} (GitHub answered {status}).")
        }
    };
    match repair {
        Some(Repair::MissingRef {
            owner,
            repo,
            base,
            head,
        }) => {
            let at = if owner.is_empty() {
                String::new()
            } else {
                format!(" in {owner}/{repo}")
            };
            match (base.is_empty(), head.is_empty()) {
                (_, false) if !base.is_empty() => said(&format!(
                    "The branch `{head}` isn't{at} yet, so it couldn't be compared with `{base}`"
                )),
                (_, false) => said(&format!("The branch `{head}` isn't{at}")),
                (false, true) => format!(
                    "The base branch `{base}` isn't{at} any more (it was deleted or renamed)."
                ),
                (true, true) => said(&format!("A branch or commit the run uses isn't{at}")),
            }
        }
        Some(Repair::BranchBehind { branch, .. }) => said(&format!(
            "The branch{} is behind its base or conflicts with it",
            if branch.is_empty() {
                String::new()
            } else {
                format!(" `{branch}`")
            }
        )),
        Some(Repair::ClosedOwnPr { number, .. }) => {
            if *number > 0 {
                format!("CoderHelm's pull request #{number} was closed.")
            } else {
                "CoderHelm's pull request was closed.".to_string()
            }
        }
        Some(Repair::MissingLabel { name, .. }) => {
            format!("The label `{name}` doesn't exist in the repository.")
        }
        Some(Repair::ExpiredToken) => {
            "GitHub refused CoderHelm's access token (it expired or was revoked).".to_string()
        }
        Some(Repair::Stalled) => {
            let what = without_dumps(raw);
            format!(
                "The run's steps stopped making progress: {}.",
                crate::truncate_str(
                    what.trim_start_matches("Stopped:")
                        .trim()
                        .trim_end_matches('.'),
                    300
                )
            )
        }
        None => match kind {
            Kind::Transient if http.is_some() => {
                format!("GitHub didn't answer for a moment ({status}).")
            }
            Kind::Transient => {
                let what = without_dumps(raw);
                format!(
                    "A service the run uses didn't answer for a moment: {}.",
                    crate::truncate_str(what.trim_end_matches('.'), 240)
                )
            }
            _ => {
                let what = without_dumps(raw);
                let what = if what.is_empty() {
                    if status.is_empty() {
                        "The run stopped on an error without a message".to_string()
                    } else {
                        format!("GitHub answered {status}")
                    }
                } else {
                    what
                };
                format!(
                    "{}.",
                    crate::truncate_str(what.trim_end_matches('.'), 400).trim_end_matches('.')
                )
            }
        },
    }
}

/// One attempt to get past an error.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Attempt {
    pub signature: String,
    pub kind: String,
    /// The strategy taken (its code), or `retry`.
    pub strategy: String,
    /// Where the run stood (`progress_mark`): the same error at the same
    /// mark is a repeat with no progress.
    pub mark: String,
    #[serde(default)]
    pub at: String,
}

/// The attempts a run made to get past its errors.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Ledger {
    #[serde(default)]
    pub attempts: Vec<Attempt>,
    /// The code versions the self-heal sweep resumed the run at: at most
    /// once per run per deploy.
    #[serde(default)]
    pub healed_at: Vec<String>,
    /// How many releases tried the run again after its steps stopped making
    /// progress ([`Ledger::one_more_stall_try`]).
    #[serde(default)]
    pub stall_tries: u32,
    /// Why the self-heal sweep leaves the run for good (its ticket is done,
    /// went to someone else, or has a pull request): empty while it doesn't.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub left: String,
}

/// Releases that try a stalled run again. Each try builds for real, so it
/// is bounded: a run that stops at the same place after this many updates
/// says so, and no longer promises another try.
pub const MAX_STALL_TRIES: u32 = 3;

/// Attempts kept on the record (oldest dropped first).
const MAX_ATTEMPTS_KEPT: usize = 40;

impl Ledger {
    pub fn from_json(s: &str) -> Ledger {
        serde_json::from_str(s).unwrap_or_default()
    }

    pub fn to_json(&self) -> String {
        serde_json::to_string(self).unwrap_or_else(|_| "{}".into())
    }

    /// Earlier attempts at this error with no progress since.
    pub fn repeats(&self, signature: &str, mark: &str) -> usize {
        self.attempts
            .iter()
            .filter(|a| a.signature == signature && a.mark == mark)
            .count()
    }

    pub fn record(&mut self, c: &Classified, strategy: &str, mark: &str, at: &str) {
        self.attempts.push(Attempt {
            signature: c.signature.clone(),
            kind: c.kind.code().to_string(),
            strategy: strategy.to_string(),
            mark: mark.to_string(),
            at: at.to_string(),
        });
        if self.attempts.len() > MAX_ATTEMPTS_KEPT {
            let drop = self.attempts.len() - MAX_ATTEMPTS_KEPT;
            self.attempts.drain(..drop);
        }
    }

    /// Whether the self-heal sweep already resumed the run at `version`.
    pub fn healed_at_version(&self, version: &str) -> bool {
        self.healed_at.iter().any(|v| v == version)
    }

    /// One more try at an error nobody classified, for a new release: the
    /// tries of earlier releases used the count up, and with nothing left
    /// the sweep would only say the same line again.
    pub fn one_more_try(&mut self) {
        let unknown = Kind::Unknown.code();
        let mut spare = MAX_UNKNOWN_TRIES.saturating_sub(1);
        self.attempts.reverse();
        self.attempts.retain(|a| {
            if a.kind != unknown {
                return true;
            }
            let keep = spare > 0;
            spare = spare.saturating_sub(1);
            keep
        });
        self.attempts.reverse();
    }

    /// The same for a run whose steps stopped making progress (`c`): its one
    /// repair is free to run again, and the try is counted.
    pub fn one_more_stall_try(&mut self, c: &Classified) {
        self.attempts.retain(|a| a.signature != c.signature);
        self.stall_tries = self.stall_tries.saturating_add(1);
    }

    /// Whether a new release tries the run again after `c`.
    pub fn tries_again(&self, c: &Classified) -> bool {
        self.left.is_empty() && (!c.stalled() || self.stall_tries < MAX_STALL_TRIES)
    }

    pub fn mark_healed(&mut self, version: &str) {
        if !self.healed_at_version(version) {
            self.healed_at.push(version.to_string());
            if self.healed_at.len() > 10 {
                self.healed_at.remove(0);
            }
        }
    }
}

/// Where a run stands for the ledger: the pass of its checkpoint and its
/// step's progress mark (branch head and gate).
pub fn progress_mark(checkpoint_pass: &str, step_mark: &str) -> String {
    format!("{checkpoint_pass}|{step_mark}")
}

/// What the run does next about an error.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Next {
    /// Try the pass again after `delay_secs`.
    Retry { delay_secs: u32 },
    /// Run this repair, then resume the pass from its checkpoint.
    Repair { repair: Repair, strategy: Strategy },
    /// Stop as "needs you".
    NeedsYou(NeedsYou),
    /// CoderHelm's own problem, tried again with no luck: the run is parked
    /// for the self-heal sweep, with an internal alert ([`own_problem_line`]).
    Park,
}

/// A run stopped for a person: what they do, and why, in plain words.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NeedsYou {
    pub why: HumanOnly,
    /// One action, ending in how the run goes on by itself ("Restore the
    /// branch `main` in acme/site, then say so in a comment on the ticket;
    /// the run continues by itself when the comment arrives": `run_wake`).
    pub action: String,
    /// Why, in plain words.
    pub detail: String,
    /// The kind of the error it stopped on, as it was classified when the
    /// stop was decided (kept as the run's `error_kind`, never read again
    /// from the words).
    pub kind: Kind,
    /// A wait on the token limit, typed: the run resumes by itself
    /// (`token_room`). `None` for every other wait.
    pub pause: Option<crate::token_room::Pause>,
}

/// The backoff before try `n` (0-based) of a transient error.
pub fn backoff_secs(n: usize) -> u32 {
    let secs = 30u32.saturating_mul(1u32 << n.min(6) as u32);
    secs.min(MAX_BACKOFF_SECS)
}

/// The decision for an error met at `mark`, given what was tried before.
pub fn next(c: &Classified, ledger: &Ledger, mark: &str) -> Next {
    let repeats = ledger.repeats(&c.signature, mark);
    match c.kind {
        Kind::NeedsPerson => Next::NeedsYou(needs_person(c)),
        Kind::Transient => {
            if repeats >= MAX_TRANSIENT_TRIES {
                Next::NeedsYou(NeedsYou {
                    pause: None,
                    kind: c.kind,
                    why: HumanOnly::Unrepaired,
                    action: crate::run_wake::by_comment(
                        "Check that the service the error below names answers again",
                    ),
                    detail: format!(
                        "{} CoderHelm tried again {repeats} times with longer waits each time and \
                         it still didn't answer.",
                        c.plain
                    ),
                })
            } else {
                Next::Retry {
                    delay_secs: backoff_secs(repeats),
                }
            }
        }
        Kind::Repairable => {
            let repair = c.repair.clone().unwrap_or(Repair::MissingRef {
                owner: String::new(),
                repo: String::new(),
                base: String::new(),
                head: String::new(),
            });
            match repair.strategies().get(repeats) {
                Some(s) => Next::Repair {
                    strategy: *s,
                    repair,
                },
                // A stall its repair didn't move is CoderHelm's own: parked
                // with its maintainers alerted, never a person's step.
                None if repair == Repair::Stalled => Next::Park,
                None => Next::NeedsYou(unrepaired(c, &repair, repeats)),
            }
        }
        Kind::TokenLimit => Next::NeedsYou(usage_limit(&c.plain)),
        Kind::Unknown => {
            if repeats >= MAX_UNKNOWN_TRIES {
                Next::Park
            } else {
                Next::Retry {
                    delay_secs: backoff_secs(repeats),
                }
            }
        }
    }
}

impl Classified {
    /// The run's own steps stopped making progress.
    pub fn stalled(&self) -> bool {
        self.repair == Some(Repair::Stalled)
    }

    /// CoderHelm's own problem, never the ticket's or a person's: an error
    /// nobody classified, or steps that stopped making progress.
    pub fn own_problem(&self) -> bool {
        self.kind == Kind::Unknown || self.stalled()
    }
}

/// What the run page says when no update tries a stalled run again.
pub fn stall_spent_line(c: &Classified) -> String {
    format!("{} {STALL_SPENT}", c.plain.trim())
}

/// A stalled run after its last try ([`MAX_STALL_TRIES`]).
pub const STALL_SPENT: &str = "CoderHelm tried the run again after its last updates and it \
     stopped at the same place, so it doesn't try again by itself. Press Retry to start the \
     ticket again.";

/// The one plain line for an error nobody classified: CoderHelm's own
/// problem (`person_only::OwnProblem`), with what happens next: the run has
/// stopped, and the self-heal sweep gives it one more try after a release.
/// Never a person's step.
pub fn own_problem_line(c: &Classified) -> String {
    let plain = c
        .plain
        .replace("This is CoderHelm's own failure, not the ticket's.", "");
    format!("{} {OWN_PROBLEM_NEXT}", plain.trim())
}

/// What happens after CoderHelm stopped on a problem of its own.
pub const OWN_PROBLEM_NEXT: &str = "The run stopped on this problem of CoderHelm's own. \
     CoderHelm tries the run again after its next update.";

/// The wait for the team's token limit: a typed pause ([`crate::token_room::Pause`])
/// read from the refusal's own words, at `now`. The run resumes by itself
/// when the month turns or an admin raises the limit; nobody is asked to do
/// anything.
pub fn usage_limit_at(reason: &str, now: chrono::DateTime<chrono::Utc>) -> NeedsYou {
    if let Some(d) = crate::token_watch::read_refusal(reason) {
        return paused(crate::token_room::Pause::day_limit_reached(&d, now));
    }
    match crate::token_room::refusal(reason) {
        Some(r) => paused(crate::token_room::Pause::limit_reached(&r, now)),
        None => {
            let c = Classified {
                kind: Kind::NeedsPerson,
                repair: None,
                person: Some(HumanOnly::UsageLimit),
                plain: plain_words(reason.trim(), Kind::NeedsPerson, None, None),
                signature: signature(reason, None),
            };
            needs_person(&c)
        }
    }
}

/// [`usage_limit_at`] now. The one ending every run at the limit takes.
pub fn usage_limit(reason: &str) -> NeedsYou {
    usage_limit_at(reason, chrono::Utc::now())
}

/// The wait for a typed pause on the token limit (a refused call, or a new
/// run with too little room left): its one line is both what the run page
/// says and why.
pub fn paused(p: crate::token_room::Pause) -> NeedsYou {
    NeedsYou {
        kind: Kind::TokenLimit,
        why: HumanOnly::UsageLimit,
        action: p.line.clone(),
        detail: p.line.clone(),
        pause: Some(p),
    }
}

/// The action for an error CoderHelm couldn't get past by itself: the one
/// thing the error names, put right by a person, and how the run goes on.
fn unrepaired_action() -> String {
    crate::run_wake::by_comment(
        "Put right what the error below names (CoderHelm can't change it from the run)",
    )
}

/// What a person does for a wait on `why`, and how the run goes on: by
/// itself, when what it waits for arrives (`run_wake`). Only an approval and
/// a person's own stop of the run are decisions the run waits for where
/// they are made.
pub fn person_action(why: HumanOnly) -> String {
    use crate::run_wake::by_comment;
    match why {
        HumanOnly::Credential => by_comment("Add the credential the error below names"),
        HumanOnly::MissingAccess => "Give the CoderHelm GitHub app the access the error below \
             names (on GitHub: Settings, Installed GitHub Apps, CoderHelm, Repository access); the run \
             continues by itself once GitHub reports the access, or when a comment on the \
             ticket says it is given"
            .to_string(),
        HumanOnly::ProductDecision => "Write the product decision in a comment on the ticket; \
             the run continues by itself when the comment arrives"
            .to_string(),
        HumanOnly::AmbiguousTicket => "Say in a comment on the ticket which reading is meant; \
             the run continues by itself when the comment arrives"
            .to_string(),
        HumanOnly::HeldByAnother => by_comment("Finish or hand over the other work on this ticket"),
        HumanOnly::UsageLimit => "Raise or clear the team's usage limit in Settings; the run \
             continues by itself once the new limit is saved and allows it"
            .to_string(),
        HumanOnly::Approval => crate::run_wake::APPROVAL_ACTION.to_string(),
        HumanOnly::PersonAction => "Decide whether the run goes on: press Retry on the run in \
             CoderHelm to start it again, or leave it stopped"
            .to_string(),
        HumanOnly::Unrepaired => unrepaired_action(),
    }
}

/// Whether an error is GitHub refusing the CoderHelm GitHub app: only then
/// is the app's access a person's step.
pub fn github_refused(detail: &str) -> bool {
    let t = detail.to_lowercase();
    [
        "github",
        "resource not accessible by integration",
        "repository access",
        "turn the repository on",
        "app isn't installed",
        "the app wasn't granted",
        "the app lacks",
    ]
    .iter()
    .any(|m| t.contains(m))
}

/// [`person_action`] for a wait whose error reads `detail`: missing access
/// that isn't GitHub's names the access the error names, never the GitHub
/// app's settings.
pub fn person_action_for(why: HumanOnly, detail: &str) -> String {
    if why == HumanOnly::MissingAccess && !github_refused(detail) {
        return crate::run_wake::by_comment(
            "Give CoderHelm the access the error below names, or attach what it needed to the \
             ticket",
        );
    }
    person_action(why)
}

fn needs_person(c: &Classified) -> NeedsYou {
    let why = c.person.unwrap_or(HumanOnly::Unrepaired);
    // A push the gate stopped for a secret: the person checks the line.
    let action = if crate::push_gate::outgoing::stopped_in(&c.plain).is_some() {
        crate::push_gate::outgoing::stop_action()
    } else if c.plain.contains(WORK_GONE) {
        "Push the branch again, then press Retry on the run in CoderHelm".to_string()
    } else {
        person_action_for(why, &c.plain)
    };
    NeedsYou {
        kind: c.kind,
        why,
        action,
        detail: c.plain.clone(),
        pause: None,
    }
}

fn unrepaired(c: &Classified, repair: &Repair, tried: usize) -> NeedsYou {
    let action = match repair {
        Repair::MissingRef {
            owner,
            repo,
            base,
            head,
        } if head.is_empty() && !base.is_empty() => crate::run_wake::by_comment(&format!(
            "Restore the branch `{base}` in {owner}/{repo}, or set the repository's default \
             branch on GitHub"
        )),
        Repair::MissingRef { owner, repo, .. } if !owner.is_empty() => crate::run_wake::by_comment(
            &format!("Restore the branch the error below names in {owner}/{repo} on GitHub"),
        ),
        Repair::MissingRef { .. } => {
            crate::run_wake::by_comment("Restore the branch the error below names on GitHub")
        }
        Repair::BranchBehind { .. } => crate::run_wake::by_comment(
            "Resolve the conflicts with the base branch on the pull request",
        ),
        Repair::ClosedOwnPr { .. } => "Decide whether the work goes on: reopen the pull request \
             on GitHub to go on with it, or press Retry on the run in CoderHelm to start a new one"
            .to_string(),
        Repair::MissingLabel { name, .. } => crate::run_wake::by_comment(&format!(
            "Create the label `{name}` in the repository (GitHub, Issues, Labels)"
        )),
        Repair::ExpiredToken => "Install the CoderHelm GitHub app again on GitHub if it was \
             removed or suspended; the run continues by itself once GitHub reports the install"
            .to_string(),
        // Never reached (`next` parks a stall), named for completeness.
        Repair::Stalled => crate::run_wake::by_comment(
            "Say on the ticket what should change about the work; CoderHelm goes on from its plan",
        ),
    };
    NeedsYou {
        kind: c.kind,
        why: if matches!(repair, Repair::ExpiredToken) {
            HumanOnly::Credential
        } else {
            HumanOnly::Unrepaired
        },
        action,
        detail: format!(
            "{} CoderHelm tried {tried} way{} to repair it and the run met the same error each time.",
            c.plain,
            if tried == 1 { "" } else { "s" }
        ),
        pause: None,
    }
}

/// How a stop for `reason` ends the run, for the one failed-status write
/// (`run_fail`): parked as `failed` for the self-heal sweep when CoderHelm
/// gets past it by itself, else "needs you" with what a person does. An
/// error nobody classified never ends a run as `failed`.
pub fn ending(reason: &str) -> Ending {
    let c = classify(reason);
    if c.kind.parks() {
        Ending::Parked(c)
    } else {
        let needs = match c.kind {
            Kind::TokenLimit => usage_limit(reason),
            _ => needs_person(&c),
        };
        Ending::NeedsYou(c, Box::new(needs))
    }
}

/// See [`ending`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Ending {
    Parked(Classified),
    NeedsYou(Classified, Box<NeedsYou>),
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_github_apps_words_are_only_for_githubs_refusal() {
        let aws = person_action_for(
            HumanOnly::MissingAccess,
            "No access to the gateway's routes from the team's AWS role.",
        );
        assert!(!aws.contains("GitHub"), "{aws}");
        assert!(aws.contains("the access the error below names"), "{aws}");
        let gh = person_action_for(
            HumanOnly::MissingAccess,
            "GitHub refused it (HTTP 403): Resource not accessible by integration.",
        );
        assert!(gh.contains("CoderHelm GitHub app"), "{gh}");
        assert_eq!(
            person_action_for(HumanOnly::ProductDecision, "anything"),
            person_action(HumanOnly::ProductDecision)
        );
    }

    const INCIDENT: &str = "HTTP status client error (404 Not Found) for url \
        (https://api.github.com/repos/acme/infra-live/compare/main...coderhelm/tk-1-web-api): \
        {\"message\":\"Not Found\",\"documentation_url\":\"https://docs.github.com/rest/commits/commits#compare-two-commits\",\"status\":\"404\"}";

    #[test]
    fn a_compare_404_is_a_missing_branch_the_run_repairs() {
        let c = classify(INCIDENT);
        assert_eq!(c.kind, Kind::Repairable);
        assert_eq!(
            c.repair,
            Some(Repair::MissingRef {
                owner: "acme".into(),
                repo: "infra-live".into(),
                base: "main".into(),
                head: "coderhelm/tk-1-web-api".into(),
            })
        );
        assert!(!c.plain.contains("http"), "{}", c.plain);
        assert!(!c.plain.contains('{'), "{}", c.plain);
        assert!(c
            .plain
            .contains("`coderhelm/tk-1-web-api` isn't in acme/infra-live yet"));
    }

    #[test]
    fn kinds_of_errors() {
        for t in [
            "HTTP status server error (502 Bad Gateway) for url (https://api.github.com/repos/a/b/pulls)",
            "HTTP status client error (429 Too Many Requests) for url (https://api.github.com/x)",
            "operation timed out",
            "dispatch failure: io error: connection reset by peer",
            "ThrottlingException: Rate exceeded",
            "Run timed out (worker process was terminated)",
            "The step reached its time limit and the run couldn't continue in a fresh step: x.",
        ] {
            assert_eq!(classify(t).kind, Kind::Transient, "{t}");
        }
        assert_eq!(
            classify("HTTP status client error (401 Unauthorized) for url (https://api.github.com/x): Bad credentials").repair,
            Some(Repair::ExpiredToken)
        );
        assert_eq!(
            classify("HTTP status client error (403 Forbidden) for url (https://api.github.com/repos/a/b/pulls): Resource not accessible by integration").kind,
            Kind::NeedsPerson
        );
        assert_eq!(
            classify("Monthly token limit exceeded (5 / 4 tokens). Increase your limit in Settings under Token Limit.").person,
            Some(HumanOnly::UsageLimit)
        );
        assert!(matches!(
            classify("HTTP status client error (409 Conflict) for url (https://api.github.com/repos/a/b/merges): Merge conflict").repair,
            Some(Repair::BranchBehind { .. })
        ));
        assert_eq!(
            classify(&deleted_base_error("a", "b", "develop")).repair,
            Some(Repair::MissingRef {
                owner: "a".into(),
                repo: "b".into(),
                base: "develop".into(),
                head: String::new()
            })
        );
        assert_eq!(
            classify("Multi-repo pipeline produced no PRs").kind,
            Kind::Unknown
        );
    }

    #[test]
    fn a_repeat_without_progress_takes_the_next_strategy_then_stops_for_a_person() {
        let c = classify(INCIDENT);
        let mut l = Ledger::default();
        let mut taken = Vec::new();
        loop {
            match next(&c, &l, "implement|abc") {
                Next::Repair { strategy, .. } => {
                    taken.push(strategy);
                    l.record(&c, strategy.code(), "implement|abc", "t");
                }
                Next::NeedsYou(n) => {
                    assert!(n.detail.contains("tried 3 ways"));
                    assert!(!n.detail.contains("api.github.com"));
                    break;
                }
                Next::Retry { .. } | Next::Park => panic!("a repairable error is repaired"),
            }
        }
        assert_eq!(
            taken,
            vec![
                Strategy::ReconcileCheckpoint,
                Strategy::RecreateBranch,
                Strategy::RestartFromPlan
            ]
        );
        // Progress since (a new mark) starts the strategies over.
        assert!(matches!(
            next(&c, &l, "implement|def"),
            Next::Repair {
                strategy: Strategy::ReconcileCheckpoint,
                ..
            }
        ));
    }

    #[test]
    fn transient_errors_back_off_then_stop() {
        let c = classify(
            "HTTP status server error (503 Service Unavailable) for url (https://api.github.com/x)",
        );
        let mut l = Ledger::default();
        let mut delays = Vec::new();
        while let Next::Retry { delay_secs } = next(&c, &l, "m") {
            delays.push(delay_secs);
            l.record(&c, "retry", "m", "t");
        }
        assert_eq!(delays, vec![30, 60, 120, 240, 480]);
        assert!(delays.iter().all(|d| *d <= MAX_BACKOFF_SECS));
    }

    /// An error nobody classified is CoderHelm's own: tried again with
    /// longer waits, then parked for the self-heal sweep. It never stops the
    /// run for a person.
    #[test]
    fn an_unclassified_error_is_retried_with_backoff_then_parked_never_a_person() {
        let c = classify("Something nobody has seen before: frobnicator returned 7");
        assert_eq!(c.kind, Kind::Unknown);
        let mut l = Ledger::default();
        let mut delays = Vec::new();
        loop {
            match next(&c, &l, "m") {
                Next::Retry { delay_secs } => {
                    delays.push(delay_secs);
                    l.record(&c, "retry", "m", "t");
                }
                Next::Park => break,
                other => panic!("an unknown error never waits on a person: {other:?}"),
            }
        }
        assert_eq!(delays, vec![30, 60, 120]);
        assert!(matches!(
            ending("Something nobody has seen before"),
            Ending::Parked(..)
        ));
        let line = own_problem_line(&c);
        assert!(line.contains("frobnicator returned"), "{line}");
        assert_eq!(crate::rendered::person_text(&line), None, "{line}");
        assert!(!line.contains("doesn't know how to repair"), "{line}");
    }

    /// A model call the token limit refused, in either wording, is a typed
    /// pause: never an unknown error, never a person's step.
    #[test]
    fn a_token_limit_refusal_is_a_pause() {
        for reason in [
            "Monthly new tokens limit reached (40.3M of 40M). New model calls are stopped until \
             the month turns or an admin raises the limit in Settings, Token limits.",
            "Implement failed: Monthly cache write tokens limit reached (8.8M of 8M). New model \
             calls are stopped.",
            "Monthly token limit exceeded (5 / 4 tokens). Increase your limit in Settings under \
             Token Limit.",
        ] {
            let c = classify(reason);
            assert_eq!(c.kind, Kind::TokenLimit, "{reason}");
            assert!(!c.kind.parks(), "{reason}");
            let n = match next(&c, &Ledger::default(), "m") {
                Next::NeedsYou(n) => n,
                other => panic!("{other:?}"),
            };
            assert_eq!(n.why, HumanOnly::UsageLimit);
            let p = n.pause.clone().expect("typed");
            assert_eq!(n.action, p.line);
            assert!(n.action.starts_with("Paused: this month's"), "{}", n.action);
            assert!(!n.action.contains("Retry"), "{}", n.action);
            assert!(matches!(ending(reason), Ending::NeedsYou(_, ref e) if e.pause.is_some()));
        }
        let at = chrono::DateTime::parse_from_rfc3339("2026-11-30T21:00:00Z")
            .unwrap()
            .with_timezone(&chrono::Utc);
        let n = usage_limit_at(
            "Monthly new tokens limit reached (40.3M of 40M). New model calls are stopped.",
            at,
        );
        assert_eq!(n.kind, Kind::TokenLimit);
        assert_eq!(
            n.action,
            "Paused: this month's token limit is used up (40.3M of 40M). Resumes by itself on \
             Dec 1, 00:00 UTC when the month turns, or as soon as an admin raises the limit."
        );
    }

    #[test]
    fn signatures_ignore_ids() {
        assert_eq!(
            signature("run 01ABC failed at step 3", None),
            signature("run 01ABC failed at step 4", None)
        );
    }

    #[test]
    fn plain_words_never_carry_a_dump() {
        let c = classify(
            "HTTP status client error (422 Unprocessable Entity) for url (https://api.github.com/repos/a/b/pulls): {\"message\":\"Validation Failed\"}",
        );
        assert_eq!(c.kind, Kind::Unknown);
        assert!(!c.plain.contains("https://"), "{}", c.plain);
        assert!(!c.plain.contains('{'), "{}", c.plain);
    }

    #[test]
    fn the_ledger_round_trips_and_heals_once_per_version() {
        let mut l = Ledger::default();
        l.mark_healed("v1");
        l.mark_healed("v1");
        assert_eq!(l.healed_at, vec!["v1"]);
        let back = Ledger::from_json(&l.to_json());
        assert!(back.healed_at_version("v1"));
        assert!(!back.healed_at_version("v2"));
        assert_eq!(Ledger::from_json("not json"), Ledger::default());
    }

    /// CoderHelm's own servers not answering is read as passing by itself,
    /// by the code its error carries, wherever a pass wrapped it: never an
    /// error nobody classified (parked after three tries), and never a
    /// person's step.
    #[test]
    fn an_outage_of_coderhelms_own_servers_is_transient_wherever_it_is_wrapped() {
        use crate::hybrid::client::{answer_error, CallError, UNAVAILABLE, UNREACHABLE};
        let gateway = answer_error(404, &serde_json::Value::Null);
        let silent = CallError {
            status: None,
            code: UNREACHABLE.into(),
            message: "CoderHelm's servers didn't answer: operation timed out".into(),
            retry_at: None,
        };
        for e in [&gateway, &silent] {
            assert!(OUTAGE_CODES.contains(&format!("({})", e.code).as_str()));
            for text in [
                e.to_string(),
                format!("GitHub rejected the coder's writes to the branch: src/a.ts: {e}"),
            ] {
                let c = classify(&text);
                assert_eq!(c.kind, Kind::Transient, "{text}");
                assert_eq!(c.person, None);
                assert!(c.kind.resumable());
            }
        }
        assert_eq!(gateway.code, UNAVAILABLE);
        // A refusal the broker gave with its own reason is not an outage.
        let refused = answer_error(
            403,
            &serde_json::json!({"code": "broker_not_linked", "error": "That GitHub installation isn't linked to this install."}),
        );
        assert_ne!(classify(&refused.to_string()).kind, Kind::Transient);
    }
}
