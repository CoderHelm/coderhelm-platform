use base64::{engine::general_purpose::STANDARD as B64, Engine};
use common::branch_commits::{more_ahead, not_all_by, whose, written_by_app};
pub(crate) use common::branch_commits::{NOT_OWN, TOO_MANY};
use jsonwebtoken::{encode, Algorithm, EncodingKey, Header};
use reqwest::Client;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::{SystemTime, UNIX_EPOCH};

use super::git_mode;
use super::repo_snapshot::RepoSnapshot;

const API_BASE: &str = "https://api.github.com";

/// The contents API's URL for `path`, at `git_ref` when one is given. Each
/// segment of the path and the ref are percent-encoded: a repository's file
/// can be named `%5Fmarkdown` (Next.js spells a route folder that starts
/// with `_` that way), and sent as it is GitHub decodes it to `_markdown`
/// and answers 404 for a file that is there.
pub(crate) fn contents_url(owner: &str, repo: &str, path: &str, git_ref: Option<&str>) -> String {
    let path = common::repo_read::path_url(path.trim_start_matches('/'));
    match git_ref {
        Some(r) => format!(
            "{API_BASE}/repos/{owner}/{repo}/contents/{path}?ref={}",
            common::knowledge::sources::connector::enc(r)
        ),
        None => format!("{API_BASE}/repos/{owner}/{repo}/contents/{path}"),
    }
}

/// Tarballs larger than this are not snapshotted (Lambda memory guard);
/// search falls back to the GitHub Code Search API for such repos.
const MAX_TARBALL_BYTES: usize = 150 * 1024 * 1024;

/// Cached installation token.
struct CachedToken {
    token: String,
    expires_at: u64,
    /// What GitHub granted the token.
    permissions: std::collections::BTreeMap<String, String>,
}

/// A repo snapshot plus the commit SHA it reflects. `base_sha` starts as the
/// branch tip the tarball was downloaded at and advances as the platform's own
/// commits are mirrored in — so at any moment it names exactly the last commit
/// this pass has "seen". Write paths compare the live tip against it to detect
/// foreign commits (e.g. a user's local push) that the snapshot never saw:
/// writing snapshot-era file bodies over those would silently revert them.
#[derive(Clone)]
struct CachedSnapshot {
    snap: Arc<RepoSnapshot>,
    base_sha: String,
}

/// A single inline PR review comment. `line` is the (1-indexed) line in the PR
/// diff the comment anchors to; for a multi-line range, set `start_line` (&lt; line).
/// `side` is "RIGHT" (added/context) or "LEFT" (deleted). The anchored line(s)
/// must be part of the diff.
#[derive(Debug, Clone)]
pub struct InlineComment {
    pub path: String,
    pub line: u64,
    pub start_line: Option<u64>,
    pub side: String,
    pub body: String,
}

/// Turn a non-2xx response into an error that CARRIES GitHub's response body.
/// `error_for_status()` discarded it, so a 422 surfaced only as "422
/// Unprocessable Entity" with no hint of which field GitHub rejected.
/// The message keeps the status line, so existing status checks still match.
async fn ok_or_body(
    resp: reqwest::Response,
) -> Result<reqwest::Response, Box<dyn std::error::Error + Send + Sync>> {
    let status = resp.status();
    if status.is_success() {
        return Ok(resp);
    }
    let url = resp.url().clone();
    let header = |name: &str| {
        resp.headers()
            .get(name)
            .and_then(|v| v.to_str().ok())
            .map(str::to_string)
    };
    let (retry_after, remaining, reset) = (
        header("retry-after"),
        header("x-ratelimit-remaining"),
        header("x-ratelimit-reset"),
    );
    let body = resp.text().await.unwrap_or_default();
    let message = status_error_message(status, url.as_str(), &body);
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    match rate_limit_wait(
        status.as_u16(),
        retry_after.as_deref(),
        remaining.as_deref(),
        reset.as_deref(),
        &body,
        now,
    ) {
        Some(wait_secs) => Err(Box::new(RateLimited::logged(wait_secs, message, "github"))),
        None => Err(message.into()),
    }
}

/// What a text written into a public repository says when all of it came
/// from a private one.
pub const LEFT_OUT: &str =
    "This concerns code in a private repository of the installation, so the details are left out here.";

/// The repository (`owner/name`) a REST write goes to, from its URL.
pub fn write_target(url: &str) -> Option<String> {
    let rest = url.split("/repos/").nth(1)?;
    let mut parts = rest.split('/');
    let owner = parts.next().filter(|s| !s.is_empty())?;
    let name = parts.next().filter(|s| !s.is_empty())?;
    Some(format!("{owner}/{name}"))
}

/// A write's JSON as it may reach a public repository: every text a
/// person reads there (a `body`, a `title`, a commit or dismissal
/// `message`, each inline comment's `body`) with what work posting to that
/// repository read in a private one taken out
/// (`common::repo_reach::guard_public`). A private repository, or one
/// nothing private was read for, gets the JSON as it was. Every POST,
/// PATCH and PUT this client sends goes through here, so code, commits,
/// pull requests, reviews, comments and releases are held alike.
///
/// On every repository, public or private, the texts then lose any install
/// id the public text guard flags (`common::outbound_text::scrub_payload`):
/// an Actions job id, a run's ULID, a team id or an account id.
pub fn public_payload(installation: u64, url: &str, v: &serde_json::Value) -> serde_json::Value {
    common::outbound_text::scrub_payload(&held_for_public(installation, url, v))
}

/// [`public_payload`]'s first half: what was read in a private repository
/// taken out of a write to a public one.
fn held_for_public(installation: u64, url: &str, v: &serde_json::Value) -> serde_json::Value {
    let Some(target) = write_target(url) else {
        return v.clone();
    };
    if common::repo_reach::private_for(installation, &target).is_empty() {
        return v.clone();
    }
    let mut out = v.clone();
    let guard = |o: &mut serde_json::Map<String, serde_json::Value>| {
        for key in ["body", "title", "message"] {
            if let Some(t) = o.get(key).and_then(|t| t.as_str()) {
                let kept = common::repo_reach::guard_public(installation, &target, t);
                if kept != t {
                    // A text left empty still says something true.
                    let kept = if kept.trim().is_empty() {
                        LEFT_OUT.to_string()
                    } else {
                        kept
                    };
                    o.insert(key.into(), serde_json::Value::String(kept));
                }
            }
        }
    };
    if let Some(o) = out.as_object_mut() {
        guard(o);
        if let Some(cs) = o.get_mut("comments").and_then(|c| c.as_array_mut()) {
            for c in cs {
                if let Some(co) = c.as_object_mut() {
                    guard(co);
                }
            }
        }
    }
    out
}

/// A write's JSON as GitHub takes it: a `body` (and each inline comment's
/// `body`) within GitHub's 65,536-character limit, fitted by
/// `common::pr_body_fit` (required sections and CoderHelm's markers kept,
/// long lists shortened), and a `title` within its 256. Every POST, PATCH
/// and review PUT this client sends goes through here, so no caller can
/// send a body GitHub refuses for its size.
pub fn bounded_payload(v: &serde_json::Value) -> serde_json::Value {
    use common::pr_body_fit as fit;
    let mut out = v.clone();
    let Some(o) = out.as_object_mut() else {
        return out;
    };
    if let Some(b) = o.get("body").and_then(|b| b.as_str()) {
        if !fit::fits(b) || b.len() > fit::BODY_TARGET {
            let fitted = fit::fit(b);
            o.insert("body".into(), serde_json::Value::String(fitted));
        }
    }
    if let Some(t) = o.get("title").and_then(|t| t.as_str()) {
        if t.chars().count() > fit::GITHUB_TITLE_MAX {
            let fitted = fit::fit_title(t);
            o.insert("title".into(), serde_json::Value::String(fitted));
        }
    }
    if let Some(cs) = o.get_mut("comments").and_then(|c| c.as_array_mut()) {
        for c in cs {
            if let Some(b) = c.get("body").and_then(|b| b.as_str()) {
                if b.len() > fit::BODY_TARGET {
                    c["body"] = serde_json::Value::String(fit::fit(b));
                }
            }
        }
    }
    out
}

/// GitHub refused a request for its rate limit (primary or secondary). The
/// message is the usual status line, so string checks still match; the wait
/// is how long GitHub asked for.
#[derive(Debug)]
pub struct RateLimited {
    pub wait_secs: u64,
    message: String,
}

impl std::fmt::Display for RateLimited {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for RateLimited {}

impl RateLimited {
    /// The error, logged once as the structured rate-limit line
    /// (`common::github_budget::RATE_LIMITED_EVENT`) the install alarms on.
    fn logged(wait_secs: u64, message: String, source: &'static str) -> Self {
        tracing::warn!(
            event = common::github_budget::RATE_LIMITED_EVENT,
            source,
            wait_secs,
            "GitHub request rate limited: {message}"
        );
        RateLimited { wait_secs, message }
    }

    /// A request not sent (`common::github_budget`). A limit spent or a
    /// share kept for runs or people is logged as the rate-limit line; a
    /// sweep at its own hourly cap is pacing, with GitHub's budget left, so
    /// it is an info line the alarm doesn't count.
    fn held(wait_secs: u64, message: String, why: common::github_budget::Hold) -> Self {
        if why.alarms() {
            return Self::logged(wait_secs, message, "budget");
        }
        tracing::info!(
            event = PACED_EVENT,
            wait_secs,
            "A sweep's GitHub request waits for its next hour: {message}"
        );
        RateLimited { wait_secs, message }
    }
}

/// The line a sweep's request held at the sweep's own hourly cap is logged
/// with: not a rate limit, GitHub's budget is left.
pub const PACED_EVENT: &str = "github_sweep_paced";

#[cfg(test)]
impl RateLimited {
    pub fn for_test(wait_secs: u64) -> Self {
        RateLimited {
            wait_secs,
            message: "GitHub API error 429: rate limit".to_string(),
        }
    }
}

/// When a response is a rate limit, how long to wait before asking again:
/// a 429, or a 403 with no requests left or a body that says rate limit.
/// `retry-after` wins, then the primary limit's reset time, else a minute.
fn rate_limit_wait(
    status: u16,
    retry_after: Option<&str>,
    remaining: Option<&str>,
    reset: Option<&str>,
    body: &str,
    now: u64,
) -> Option<u64> {
    let spent = remaining.map(str::trim) == Some("0");
    let limited = status == 429
        || (status == 403 && (spent || body.to_ascii_lowercase().contains("rate limit")));
    if !limited {
        return None;
    }
    let after = retry_after.and_then(|s| s.trim().parse::<u64>().ok());
    let until_reset = reset
        .and_then(|s| s.trim().parse::<u64>().ok())
        .filter(|_| spent)
        .map(|r| r.saturating_sub(now) + 1);
    Some(after.or(until_reset).unwrap_or(60).max(1))
}

pub use common::github_budget::Budget;

/// The last budget each installation's responses reported, in this process.
/// A branch CoderHelm moved in this process and has not yet reconciled.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct MovedBranch {
    pub installation_id: u64,
    pub owner: String,
    pub repo: String,
    pub branch: String,
}

static MOVED: std::sync::LazyLock<Mutex<Vec<MovedBranch>>> =
    std::sync::LazyLock::new(|| Mutex::new(Vec::new()));

fn note_branch_moved(installation_id: u64, owner: &str, repo: &str, branch: &str) {
    let m = MovedBranch {
        installation_id,
        owner: owner.to_string(),
        repo: repo.to_string(),
        branch: branch.to_string(),
    };
    if let Ok(mut moved) = MOVED.lock() {
        if !moved.contains(&m) {
            moved.push(m);
        }
    }
}

/// The branches moved since the last call, each once.
pub fn take_moved_branches() -> Vec<MovedBranch> {
    MOVED
        .lock()
        .map(|mut m| std::mem::take(&mut *m))
        .unwrap_or_default()
}

/// The branch a request moves when it succeeds, as (owner, repo, branch):
/// a ref update or creation, a file written or deleted through the
/// contents API, or a merge into a branch. `None` for every other request.
pub fn branch_moved_by(method: &str, path: &str, body: &[u8]) -> Option<(String, String, String)> {
    if !matches!(method, "POST" | "PATCH" | "PUT" | "DELETE") {
        return None;
    }
    let rest = path.strip_prefix("/repos/")?;
    let mut parts = rest.splitn(3, '/');
    let (owner, repo, tail) = (parts.next()?, parts.next()?, parts.next()?);
    let json = || serde_json::from_slice::<serde_json::Value>(body).ok();
    let field = |k: &str| json().and_then(|v| v[k].as_str().map(String::from));
    let branch = if let Some(b) = tail.strip_prefix("git/refs/heads/") {
        // A deleted branch has no head to describe.
        (method == "PATCH").then(|| b.to_string())?
    } else if tail == "git/refs" && method == "POST" {
        field("ref")?.strip_prefix("refs/heads/")?.to_string()
    } else if tail.starts_with("contents/") && matches!(method, "PUT" | "DELETE") {
        field("branch")?
    } else if tail == "merges" && method == "POST" {
        field("base")?
    } else {
        return None;
    };
    (!branch.is_empty()).then(|| (owner.to_string(), repo.to_string(), branch))
}

/// Where a request writes on GitHub.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Written {
    Branch {
        owner: String,
        repo: String,
        branch: String,
    },
    /// Some branch the request doesn't name (GitHub then takes the default
    /// one), or that can't be told.
    Unnamed,
}

/// GraphQL changes that write a branch. CoderHelm sends none of them.
const REF_MUTATIONS: &[&str] = &[
    "createCommitOnBranch",
    "createRef",
    "deleteRef",
    "mergeBranch",
    "updatePullRequestBranch",
    "updateRef",
];

/// The branch a request creates, moves, writes to, renames or deletes, by
/// any of GitHub's ways. `None` for every other request; merging a pull
/// request is one of those, it has its own rules.
pub(crate) fn branch_written_by(method: &str, path: &str, body: &[u8]) -> Option<Written> {
    if !matches!(method, "POST" | "PATCH" | "PUT" | "DELETE") {
        return None;
    }
    if path == "/graphql" {
        // The query only: its variables may be somebody's words.
        let query = serde_json::from_slice::<serde_json::Value>(body)
            .ok()
            .and_then(|v| v["query"].as_str().map(String::from))
            .unwrap_or_else(|| String::from_utf8_lossy(body).into_owned());
        return REF_MUTATIONS
            .iter()
            .any(|m| query.contains(m))
            .then_some(Written::Unnamed);
    }
    let mut parts = path.strip_prefix("/repos/")?.splitn(3, '/');
    let (owner, repo, tail) = (parts.next()?, parts.next()?, parts.next()?);
    let field = |k: &str| {
        let v = serde_json::from_slice::<serde_json::Value>(body).ok()?;
        v[k].as_str().map(String::from)
    };
    // These two take a full ref too.
    let short = |b: String| {
        let b = b.strip_prefix("refs/").unwrap_or(&b);
        b.strip_prefix("heads/").unwrap_or(b).to_string()
    };
    let plain = |b: &str| urlencoding::decode(b).ok().map(|b| b.into_owned());
    let branch = if let Some(name) = tail.strip_prefix("git/refs/") {
        let name = plain(name)?;
        Some(name.strip_prefix("heads/")?.to_string())
    } else if tail == "git/refs" {
        match field("ref") {
            Some(r) => Some(r.strip_prefix("refs/heads/")?.to_string()),
            None => None,
        }
    } else if tail.starts_with("contents/") || tail == "merge-upstream" {
        field("branch").map(short)
    } else if tail == "merges" {
        field("base").map(short)
    } else if let Some(b) = tail
        .strip_prefix("branches/")
        .and_then(|b| b.strip_suffix("/rename"))
    {
        plain(b)
    } else if tail.starts_with("pulls/") && tail.ends_with("/update-branch") {
        None
    } else {
        return None;
    };
    Some(match branch.filter(|b| !b.is_empty()) {
        Some(branch) => Written::Branch {
            owner: owner.to_string(),
            repo: repo.to_string(),
            branch,
        },
        None => Written::Unnamed,
    })
}

/// A write that wasn't sent: it goes to the repository's default branch, or
/// nothing says it doesn't.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NotToDefault(String);

impl std::fmt::Display for NotToDefault {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for NotToDefault {}

static BUDGETS: std::sync::LazyLock<Mutex<HashMap<u64, Budget>>> =
    std::sync::LazyLock::new(|| Mutex::new(HashMap::new()));

/// The budget a response's headers report. Only the core REST budget:
/// search and GraphQL have budgets of their own.
fn budget_from(
    resource: Option<&str>,
    remaining: Option<&str>,
    limit: Option<&str>,
    reset: Option<&str>,
) -> Option<Budget> {
    if resource.is_some_and(|r| r.trim() != "core") {
        return None;
    }
    let n = |s: Option<&str>| s.and_then(|v| v.trim().parse::<u64>().ok());
    Some(Budget {
        remaining: n(remaining)?,
        limit: n(limit).filter(|l| *l > 0)?,
        reset: n(reset).unwrap_or(0),
    })
}

/// Records the budget an installation's response reported, success or not.
pub fn observe_budget(installation_id: u64, headers: &reqwest::header::HeaderMap) {
    let h = |name: &str| headers.get(name).and_then(|v| v.to_str().ok());
    if let Some(b) = budget_from(
        h("x-ratelimit-resource"),
        h("x-ratelimit-remaining"),
        h("x-ratelimit-limit"),
        h("x-ratelimit-reset"),
    ) {
        record_budget(installation_id, b);
        super::github_budget::budget_seen(installation_id, GitHubClient::now_epoch());
    }
}

pub fn record_budget(installation_id: u64, b: Budget) {
    if let Ok(mut m) = BUDGETS.lock() {
        m.insert(installation_id, b);
    }
}

pub fn budget_of(installation_id: u64) -> Option<Budget> {
    BUDGETS.lock().ok()?.get(&installation_id).copied()
}

/// Background work spends only while at least half the hourly budget is
/// left, so live work (reviews, runs) always has the rest.
pub const BACKGROUND_SHARE_PCT: u64 = common::github_budget::RUN_RESERVE_PCT;

/// How long background work waits before spending again: None while the
/// budget has headroom (or none was seen yet), else the seconds until the
/// reset (at least a minute). `now`: epoch seconds.
pub fn background_wait(b: Option<Budget>, now: u64) -> Option<u64> {
    let b = b?;
    if b.remaining * 100 >= b.limit * BACKGROUND_SHARE_PCT {
        return None;
    }
    if b.reset > 0 && b.reset <= now {
        // Past the reset: the next response tells the new budget.
        return None;
    }
    Some(b.reset.saturating_sub(now).max(60))
}

/// How long GitHub asked to wait, when this error is its rate limit. Reads
/// the typed error, and the status line for errors that lost their type.
pub fn rate_limited(e: &(dyn std::error::Error + Send + Sync + 'static)) -> Option<u64> {
    if let Some(r) = e.downcast_ref::<RateLimited>() {
        return Some(r.wait_secs);
    }
    let m = e.to_string();
    (m.contains("(429 Too Many Requests)")
        || (m.contains("(403 Forbidden)") && m.to_ascii_lowercase().contains("rate limit")))
    .then_some(60)
}

/// GitHub can't be used for a while (`common::github_wait`): the pass stops
/// here and the run waits until `until`, then goes on by itself. Never a
/// failure of the work, and never the coder's.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GitHubPaused {
    pub cause: common::github_wait::Cause,
    /// When the run may go on (epoch seconds).
    pub until: u64,
}

impl GitHubPaused {
    /// A wait of `wait_secs` from now.
    pub fn after(cause: common::github_wait::Cause, wait_secs: u64) -> Self {
        Self {
            cause,
            until: common::github_wait::until(GitHubClient::now_epoch(), wait_secs),
        }
    }
}

impl std::fmt::Display for GitHubPaused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&common::github_wait::waiting_text(self.cause, self.until))
    }
}

impl std::error::Error for GitHubPaused {}

/// Seconds a moment of GitHub failing (a 5xx, no answer) waits before the
/// run tries again.
pub const OUTAGE_WAIT_SECS: u64 = 60;

/// Waits before each resend of a request GitHub failed for a moment (a 5xx
/// or no answer): two more tries within about four seconds, well inside a
/// pass's budget. Short in tests.
#[cfg(not(test))]
const TRANSIENT_RETRY_MS: [u64; 2] = [1_000, 3_000];
#[cfg(test)]
const TRANSIENT_RETRY_MS: [u64; 2] = [10, 20];

/// Pure: a status GitHub answers for a moment it can't serve (its 5xx);
/// rate limits (403, 429) have their own wait and are never resent here.
fn transient_status(status: u16) -> bool {
    (500..=599).contains(&status)
}

/// Pure: whether a request may be sent again after a 5xx or no answer
/// without doing its work twice: reads (GET, HEAD), edits that set a value
/// (PATCH: the same body lands the same), and GraphQL queries (a POST to
/// `/graphql` whose document isn't a mutation). Creating things (POST),
/// merging (PUT) and deleting are never resent.
pub fn retries_safely(method: &str, path: &str, body: &[u8]) -> bool {
    match method {
        "GET" | "HEAD" | "PATCH" => true,
        "POST" if path.ends_with("/graphql") => serde_json::from_slice::<serde_json::Value>(body)
            .ok()
            .and_then(|v| v["query"].as_str().map(str::to_string))
            .is_some_and(|q| {
                let q = q.trim_start();
                !q.starts_with("mutation") && !q.contains("mutation ") && !q.contains("mutation{")
            }),
        _ => false,
    }
}

/// Whether a request to `url` went to GitHub's API.
fn is_github_url(url: &str) -> bool {
    url.starts_with(API_BASE) || url.contains("://api.github.com/")
}

/// Whether this error is GitHub refusing for a while, and how long to wait:
/// its rate limit (primary or secondary), a 5xx from its API, or its API not
/// answering (timeout, refused or reset connection). Anything else (a 404, a
/// 422, a 403 for a permission) is a real answer and None. Walks the error's
/// sources, and reads the status line of errors that lost their type.
pub fn outside_wait(
    e: &(dyn std::error::Error + 'static),
) -> Option<(common::github_wait::Cause, u64)> {
    use common::github_wait::Cause;
    let mut cur: Option<&(dyn std::error::Error + 'static)> = Some(e);
    while let Some(err) = cur {
        if let Some(p) = err.downcast_ref::<GitHubPaused>() {
            let left = p.until.saturating_sub(GitHubClient::now_epoch());
            return Some((p.cause, left.max(1)));
        }
        if let Some(r) = err.downcast_ref::<RateLimited>() {
            return Some((Cause::RateLimit, r.wait_secs));
        }
        if let Some(r) = err.downcast_ref::<reqwest::Error>() {
            let github = r.url().is_some_and(|u| is_github_url(u.as_str()));
            let transient = r.is_timeout() || r.is_connect() || r.is_request() || r.is_body();
            if github && transient {
                return Some((Cause::Outage, OUTAGE_WAIT_SECS));
            }
            if github && r.status().is_some_and(|s| s.is_server_error()) {
                return Some((Cause::Outage, OUTAGE_WAIT_SECS));
            }
        }
        cur = err.source();
    }
    let m = e.to_string();
    if m.contains("(429 Too Many Requests)")
        || (m.contains("(403 Forbidden)") && m.to_ascii_lowercase().contains("rate limit"))
    {
        return Some((Cause::RateLimit, 60));
    }
    outage_in_text(&m).then_some((Cause::Outage, OUTAGE_WAIT_SECS))
}

/// What a compare's 404 means, from which of its two refs exist.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Compare404 {
    /// The head isn't pushed yet: nothing to compare, so no diff.
    NoDiffYet,
    /// The base is gone (deleted or renamed).
    BaseGone,
    /// Both are there: the 404 is about something else (the repository,
    /// access), returned as it is.
    AsIs,
}

pub fn compare_404(base_there: bool, head_there: bool) -> Compare404 {
    match (base_there, head_there) {
        (false, _) => Compare404::BaseGone,
        (true, false) => Compare404::NoDiffYet,
        (true, true) => Compare404::AsIs,
    }
}

/// A comparison with nothing in it, shaped like GitHub's.
pub fn empty_compare() -> serde_json::Value {
    serde_json::json!({
        "status": "identical",
        "ahead_by": 0,
        "behind_by": 0,
        "total_commits": 0,
        "commits": [],
        "files": [],
    })
}

/// A 5xx from GitHub's API, as `status_error_message` writes it.
fn outage_in_text(m: &str) -> bool {
    m.contains("HTTP status server error (5") && m.contains("api.github.com")
}

/// Until when each installation's GitHub is known to refuse requests (epoch
/// seconds), and why, in this process: its rate limit (every request made
/// while it holds fails), or a 5xx or no answer a moment ago. A decision
/// that reads GitHub's failures as answers ("no file on the branch") checks
/// this first and waits instead.
static LIMITED: std::sync::LazyLock<Mutex<HashMap<u64, (u64, common::github_wait::Cause)>>> =
    std::sync::LazyLock::new(|| Mutex::new(HashMap::new()));

/// Until when a response says the installation is limited: a 429, or a 403
/// with no requests left (until the reset) or a `retry-after`.
fn limited_until_from(
    status: u16,
    retry_after: Option<&str>,
    remaining: Option<&str>,
    reset: Option<&str>,
    now: u64,
) -> Option<u64> {
    let spent = remaining.map(str::trim) == Some("0");
    let after = retry_after.and_then(|s| s.trim().parse::<u64>().ok());
    let limited = status == 429 || (status == 403 && (spent || after.is_some()));
    if !limited {
        return None;
    }
    let until_reset = reset
        .and_then(|s| s.trim().parse::<u64>().ok())
        .filter(|_| spent);
    Some(after.map(|a| now + a).or(until_reset).unwrap_or(now + 60))
}

/// Notes a response that says GitHub can't be used for a while. True when
/// it was the rate limit.
fn note_limited(installation_id: u64, headers: &reqwest::header::HeaderMap, status: u16) -> bool {
    let h = |name: &str| headers.get(name).and_then(|v| v.to_str().ok());
    let now = GitHubClient::now_epoch();
    if let Some(until) = limited_until_from(
        status,
        h("retry-after"),
        h("x-ratelimit-remaining"),
        h("x-ratelimit-reset"),
        now,
    ) {
        mark_limited(installation_id, until);
        // The hourly REST budget itself is gone (not a search or secondary
        // limit, which pass in a minute): nothing more is sent until then.
        if core_spent(
            status,
            h("x-ratelimit-resource"),
            h("x-ratelimit-remaining"),
        ) {
            super::github_budget::limit_spent(installation_id, until, now);
        }
        return true;
    } else if (500..=599).contains(&status) {
        mark_outside(
            installation_id,
            common::github_wait::Cause::Outage,
            now + OUTAGE_WAIT_SECS,
        );
    }
    false
}

/// Whether a refused response says the hourly REST budget is used up: no
/// requests left on the `core` resource (or on one GitHub didn't name).
fn core_spent(status: u16, resource: Option<&str>, remaining: Option<&str>) -> bool {
    matches!(status, 403 | 429)
        && remaining.map(str::trim) == Some("0")
        && resource.is_none_or(|r| r.trim() == "core")
}

/// The error of a request that wasn't sent (`common::github_budget`), in
/// the words of the rate limit it would have met, so every caller that
/// knows GitHub's limit reads it as one.
fn not_sent_message(url: &str, why: common::github_budget::Hold) -> String {
    format!(
        "HTTP status client error (403 Forbidden) for url ({url}): not sent, {}; API rate limit, \
         the work waits for the reset",
        why.as_str()
    )
}

/// Keeps a successful read GitHub gave a validator (or one that can't
/// change), so the next ask costs nothing (`github_cache`), and hands the
/// caller the same response. Anything else passes through as it came.
async fn keep_read(
    key: &str,
    url: &str,
    resp: reqwest::Response,
) -> Result<reqwest::Response, Box<dyn std::error::Error + Send + Sync>> {
    use super::github_cache as cache;
    let h = resp.headers();
    let etag = h
        .get(reqwest::header::ETAG)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_string();
    let small = resp
        .content_length()
        .is_none_or(|n| n as usize <= cache::MAX_ENTRY_BYTES);
    let json = h
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|t| t.contains("json") || t.contains("diff") || t.contains("patch"));
    if resp.status() != reqwest::StatusCode::OK
        || !small
        || !json
        || (etag.is_empty() && !cache::immutable(url))
    {
        return Ok(resp);
    }
    let headers: Vec<(String, String)> = cache::KEPT_HEADERS
        .iter()
        .filter_map(|n| Some((n.to_string(), h.get(*n)?.to_str().ok()?.to_string())))
        .collect();
    let body = resp.bytes().await?.to_vec();
    let kept = cache::Kept {
        etag,
        headers,
        body,
    };
    let again = kept
        .response(url)
        .ok_or("a kept read could not be answered")?;
    cache::put(key, kept);
    Ok(again)
}

/// Records that the installation is rate limited until `until` (epoch
/// seconds).
pub fn mark_limited(installation_id: u64, until: u64) {
    mark_outside(
        installation_id,
        common::github_wait::Cause::RateLimit,
        until,
    );
}

/// Records that GitHub refuses the installation's requests until `until`.
/// A rate limit is never shortened by a later, shorter outage.
pub fn mark_outside(installation_id: u64, cause: common::github_wait::Cause, until: u64) {
    if let Ok(mut m) = LIMITED.lock() {
        let now = GitHubClient::now_epoch();
        let e = m
            .entry(installation_id)
            .or_insert((0, common::github_wait::Cause::Outage));
        if e.0 <= now || until > e.0 {
            *e = (until, cause);
        }
    }
}

/// Why GitHub refuses the installation's requests right now and for how
/// many more seconds, when it does.
pub fn outside_for(installation_id: u64) -> Option<(common::github_wait::Cause, u64)> {
    let (until, cause) = *LIMITED.lock().ok()?.get(&installation_id)?;
    let now = GitHubClient::now_epoch();
    (until > now).then(|| (cause, until - now))
}

fn status_error_message(status: reqwest::StatusCode, url: &str, body: &str) -> String {
    let kind = if status.is_client_error() {
        "client"
    } else {
        "server"
    };
    let body = common::truncate_str(body.trim(), 2000);
    if body.is_empty() {
        format!("HTTP status {kind} error ({status}) for url ({url})")
    } else {
        format!("HTTP status {kind} error ({status}) for url ({url}): {body}")
    }
}

/// Pure: what a read of a branch says about its protection. GitHub answers
/// 404 for a branch that isn't there: a deleted branch protects nothing, so
/// that is an answer (false), never an error the caller must guess from.
fn protected_of(
    read: Result<serde_json::Value, Box<dyn std::error::Error + Send + Sync>>,
) -> Result<bool, Box<dyn std::error::Error + Send + Sync>> {
    match read {
        Ok(b) => Ok(b["protected"].as_bool().unwrap_or(false)),
        Err(e) if is_not_found(&*e) => Ok(false),
        Err(e) => Err(e),
    }
}

/// Did this request fail because the thing does not exist? Matches the
/// status line `status_error_message` writes.
pub fn is_not_found(e: &(dyn std::error::Error + Send + Sync)) -> bool {
    e.to_string().contains("(404 Not Found)")
}

/// How the error for a file that was read, and holds no text, ends.
const NOT_TEXT: &str = "is not UTF-8 text";

/// Whether the file is there and was read, but holds no text.
pub fn is_not_text(e: &(dyn std::error::Error + Send + Sync)) -> bool {
    e.to_string().ends_with(NOT_TEXT)
}

/// What a contents-API response says about a file's body.
#[derive(Debug, PartialEq)]
enum ContentsBody {
    /// The body, decoded.
    Text(String),
    /// Too large for the contents API (over 1 MB it sends `encoding: none`
    /// and no content): read the git blob with this sha instead.
    Blob(String),
}

/// Decode a contents-API response for `path`. A file whose `size` says it
/// has bytes never decodes to an empty string: it is either sent to the blob
/// API or reported as an error.
fn contents_body(path: &str, data: &serde_json::Value) -> Result<ContentsBody, String> {
    if data.is_array() {
        return Err(format!("'{path}' is a directory, not a file"));
    }
    let size = data.get("size").and_then(|s| s.as_u64()).unwrap_or(0);
    let encoding = data.get("encoding").and_then(|e| e.as_str()).unwrap_or("");
    let content = data.get("content").and_then(|c| c.as_str()).unwrap_or("");
    let clean = content.replace(['\n', '\r'], "");
    if size > 0 && (clean.is_empty() || encoding == "none") {
        let sha = data
            .get("sha")
            .and_then(|s| s.as_str())
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                format!(
                    "'{path}' is {size} bytes but GitHub sent neither its content nor a blob sha"
                )
            })?;
        return Ok(ContentsBody::Blob(sha.to_string()));
    }
    Ok(ContentsBody::Text(decode_base64_text(path, &clean)?))
}

/// Decode a git-blob response for `path`. Errors rather than returning an
/// empty string for a blob that has bytes.
fn blob_text(path: &str, data: &serde_json::Value) -> Result<String, String> {
    let size = data.get("size").and_then(|s| s.as_u64()).unwrap_or(0);
    let content = data.get("content").and_then(|c| c.as_str()).unwrap_or("");
    let text = match data.get("encoding").and_then(|e| e.as_str()) {
        Some("utf-8") => content.to_string(),
        _ => decode_base64_text(path, &content.replace(['\n', '\r'], ""))?,
    };
    if text.is_empty() && size > 0 {
        return Err(format!(
            "'{path}' is {size} bytes but GitHub returned no content for it, even from the blob API"
        ));
    }
    Ok(text)
}

fn decode_base64_text(path: &str, clean: &str) -> Result<String, String> {
    let bytes = B64
        .decode(clean)
        .map_err(|e| format!("'{path}': content is not valid base64 ({e})"))?;
    String::from_utf8(bytes).map_err(|_| format!("'{path}' {NOT_TEXT}"))
}

/// The refusal for writing `content` over a file of `existing_size` bytes
/// (None = the file does not exist), or None when the write is allowed.
/// Blank content over a file with bytes is refused: removal must be explicit.
fn empty_overwrite_refusal(
    path: &str,
    content: &str,
    existing_size: Option<u64>,
) -> Option<String> {
    let existing = existing_size.unwrap_or(0);
    (content.trim().is_empty() && existing > 0).then(|| {
        format!(
            "refused: this write would replace '{path}' ({existing} bytes) with empty content. \
             That usually means the source read came back empty, not that the file should be emptied. \
             Re-read the file; if it really should go, delete it explicitly instead of writing nothing."
        )
    })
}

/// What [`GitHubClient::start_branch`] did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BranchStart {
    /// The branch didn't exist; it starts at the base.
    Created,
    /// A leftover branch with no open pull request was moved to the base.
    Reset,
    /// The branch has an open pull request: kept at its head.
    KeptOpenPr,
}

impl BranchStart {
    /// The progress note for `branch` started from `base`.
    pub fn note(self, branch: &str, base: &str) -> String {
        match self {
            BranchStart::Created => format!("Created branch {branch} from {base}"),
            BranchStart::Reset => format!(
                "Restarted branch {branch} from {base}: an earlier attempt left it with no open \
                 pull request, so its commits were dropped and the work starts over there"
            ),
            BranchStart::KeptOpenPr => format!(
                "Branch {branch} has an open pull request: continuing from its head, nothing reset"
            ),
        }
    }
}

/// The highest `-N` a run tries for a branch of its own next to a
/// teammate's.
pub const MAX_ALTERNATE_BRANCH: u32 = 20;

/// The `n`th branch next to `branch` (`coderhelm/acme-12-2`).
pub fn alternate_branch(branch: &str, n: u32) -> String {
    format!("{branch}-{n}")
}

/// A teammate's branch the run left as it is, and the one it used.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LeftBranch {
    /// The ticket's branch, with the teammate's commits on it.
    pub left: String,
    /// Who made those commits.
    pub who: Vec<String>,
    /// The branch the run works on instead.
    pub used: String,
    /// The run is the first to take `used` (it didn't exist yet): the line
    /// is said once, never again at each step.
    pub first: bool,
}

impl LeftBranch {
    /// The one line the run page and the ticket say.
    pub fn line(&self) -> String {
        let whose = if self.who.is_empty() {
            "a teammate's".to_string()
        } else {
            format!("{}'s", self.who.join(" and "))
        };
        format!(
            "`{}` holds {whose} commits with no pull request, so it was left as it is; this run \
             works on `{}`.",
            self.left, self.used
        )
    }
}

/// What a run may do with its existing branch before it starts work.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ResetDecision {
    /// Only CoderHelm's own commits and no open pull request: restart it.
    Reset,
    /// An open pull request: keep its head, never reset.
    KeepOpenPr,
    /// Commits someone else made (their names): leave the branch alone.
    NotOurs(Vec<String>),
}

/// A commit CoderHelm made: its GitHub author is a bot (an app's
/// `name[bot]`), or, with no linked account, its author email is a bot's
/// noreply address.
/// A commit that changed file modes says so in the run's log: the tool call
/// that made it carries the line, and the worker's log names the branch.
fn note_mode_changes(branch: &str, changes: &[git_mode::ModeChange]) {
    let Some(line) = git_mode::note(changes) else {
        return;
    };
    tracing::warn!(branch, changes = %line, "A commit CoderHelm made changed file modes");
    crate::agent::tool_outcome::remark(line);
}

/// A commit's own branch while it is merged ([`GitHubClient::merge_commit`]).
const HELD_PREFIX: &str = "coderhelm-rebase/";

pub fn is_bot_commit(c: &serde_json::Value) -> bool {
    common::person_lines::is_bot_commit(c, None)
}

/// Whether a run's existing branch may be restarted from its base: never
/// with an open pull request, never when any commit ahead of the base
/// (`ahead`, from a compare) holds work of someone other than CoderHelm's
/// `app`, as its author, its committer or a co-author, and never when the
/// list may be cut short (`complete` false).
pub fn reset_decision(
    has_open_pr: bool,
    ahead: &[serde_json::Value],
    complete: bool,
    app: &str,
) -> ResetDecision {
    if has_open_pr {
        return ResetDecision::KeepOpenPr;
    }
    let mut who: Vec<String> = ahead
        .iter()
        .filter(|c| !(is_bot_commit(c) && written_by_app(c, app)))
        .map(|c| whose(c, app))
        .collect();
    who.sort();
    who.dedup();
    if !complete && who.is_empty() {
        who.push("commits past the 250 GitHub lists".to_string());
    }
    if who.is_empty() {
        ResetDecision::Reset
    } else {
        ResetDecision::NotOurs(who)
    }
}

/// The plain sentence a CI fix gets when the installation can't read
/// Actions (its job logs).
pub fn actions_unreadable() -> String {
    common::github_grants::limit_note(
        "actions",
        "CI failures are read from check annotations and check names, not the job logs,",
    )
}

/// GitHub REST API client using installation token auth.
/// The body that asks GitHub for a script's token: only these
/// repositories, only reads.
pub fn script_token_request(repos: &[String]) -> serde_json::Value {
    serde_json::json!({
        "repositories": repos,
        "permissions": {
            "contents": "read",
            "metadata": "read",
            "pull_requests": "read",
            "issues": "read"
        }
    })
}

pub struct GitHubClient {
    app_id: String,
    private_key: String,
    installation_id: u64,
    http: Client,
    token_cache: Mutex<Option<CachedToken>>,
    /// Repo snapshots keyed by "owner/repo@ref". `None` marks a failed fetch
    /// so we don't re-download a too-large tarball on every search.
    snapshots: tokio::sync::RwLock<HashMap<String, Option<CachedSnapshot>>>,
    /// While a caller records ([`Self::record_validators`]): the URL and
    /// `ETag` of each read it made, to ask later whether any changed.
    validators: Mutex<Option<Vec<(String, String)>>>,
    /// The commits people made on each branch CoderHelm writes to, keyed by
    /// "owner/repo:branch" and read again only when the branch gains a
    /// commit that isn't CoderHelm's (`common::person_lines`).
    person_edits: tokio::sync::Mutex<HashMap<String, PersonCache>>,
    /// The commits CoderHelm wrote from its machines' work, as the run names
    /// them ([`Self::set_own_commits`]).
    own_commits: Mutex<Vec<common::local_runs::landing::Own>>,
    /// Who may approve ([`Self::may_approve`]), by repository, login and
    /// commit.
    approvers: tokio::sync::Mutex<HashMap<String, bool>>,
    /// A person asked for the round now writing: their ask is their answer,
    /// so their own lines may change ([`Self::set_person_asked`]).
    person_asked: std::sync::atomic::AtomicBool,
    /// What the round that is writing may not take out ([`Self::holding`]).
    hold: Mutex<Option<crate::passes::green_fix::Hold>>,
    /// Those fixes, by branch ("owner/repo:branch"), read once.
    pub(crate) green_fixes: tokio::sync::Mutex<HashMap<String, crate::passes::green_fix::Held>>,
    /// What writes left as a person had it, per pull request
    /// ("owner/repo#n"): the one note on it lists them all.
    person_kept: Mutex<HashMap<String, Vec<common::person_lines::Kept>>>,
    /// A CI workflow may be written: only the setup pull request a person
    /// asked for ([`Self::allow_workflow_writes`]).
    workflow_writes: std::sync::atomic::AtomicBool,
    /// Each repository's default branch ("owner/repo"), read once
    /// ([`Self::never_the_default`]).
    defaults: Mutex<HashMap<String, String>>,
    /// The person's pull request the round this client was made in works on
    /// (`clients::kept`): what it may push there.
    kept: Option<std::sync::Arc<super::kept::Kept>>,
}

/// The most of CoderHelm's newest commits [`GitHubClient::fold_own_churn`]
/// reads one by one.
const MAX_FOLD_COMMITS: usize = 40;

/// Where CoderHelm's newest run of its own commits starts among a
/// compare's `commits` (oldest first): after the last commit that is a
/// person's or a merge. `commits.len()` when the newest isn't its own.
pub fn own_tail_start(commits: &[serde_json::Value]) -> usize {
    commits
        .iter()
        .rposition(|c| !is_bot_commit(c) || c["parents"].as_array().is_some_and(|p| p.len() > 1))
        .map_or(0, |i| i + 1)
}

/// How a run of CoderHelm's own commits folds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Fold {
    /// Files the commits changed and then put back.
    pub churn: Vec<String>,
    /// The one commit's message; `None` when the commits change nothing
    /// together and are dropped.
    pub message: Option<String>,
}

impl Fold {
    /// The progress note for folding `n` commits.
    pub fn note(&self, n: usize) -> String {
        let files: Vec<String> = self
            .churn
            .iter()
            .take(5)
            .map(|f| format!("`{f}`"))
            .collect();
        let more = self.churn.len().saturating_sub(5);
        let files = if more > 0 {
            format!("{} and {more} more", files.join(", "))
        } else {
            files.join(", ")
        };
        match self.message {
            None => format!(
                "Dropped CoderHelm's last {n} commits: together they changed nothing ({files} \
                 changed and put back)"
            ),
            Some(_) => format!(
                "Folded CoderHelm's last {n} commits into one: {files} changed and put back, so \
                 no commit carries them"
            ),
        }
    }
}

/// The fold of a run of CoderHelm's own commits (`touched`: each commit's
/// message and files, oldest first) whose changes together are `net`:
/// `None` when no file was changed and put back. The one commit keeps the
/// message of the first commit that changed a file that stays changed.
pub fn fold_plan(touched: &[(String, Vec<String>)], net: &[String]) -> Option<Fold> {
    let mut churn: Vec<String> = Vec::new();
    for (_, files) in touched {
        for f in files {
            if !net.contains(f) && !churn.contains(f) {
                churn.push(f.clone());
            }
        }
    }
    if churn.is_empty() {
        return None;
    }
    let message = if net.is_empty() {
        None
    } else {
        touched
            .iter()
            .find(|(_, files)| files.iter().any(|f| net.contains(f)))
            .map(|(m, _)| m.clone())
            .or_else(|| Some("Apply changes".to_string()))
    };
    Some(Fold { churn, message })
}

/// A round a person may or may not have asked for: see
/// [`GitHubClient::person_asked_round`].
pub struct PersonAskedRound<'a>(&'a GitHubClient);

impl Drop for PersonAskedRound<'_> {
    fn drop(&mut self) {
        self.0.set_person_asked(false);
    }
}

/// A round that may not take out a fix: see [`GitHubClient::holding`].
pub(crate) struct Holding<'a>(&'a GitHubClient);

impl Drop for Holding<'_> {
    fn drop(&mut self) {
        *self.0.hold.lock().unwrap_or_else(|p| p.into_inner()) = None;
    }
}

/// The people's commits on a branch, as of its tip `tip`.
#[derive(Clone, Default)]
struct PersonCache {
    tip: String,
    /// The branch's open pull request.
    pr: Option<u64>,
    edits: Vec<common::person_lines::PersonEdit>,
}

/// The most of a branch's people's commits whose patches are read: the
/// newest, which are the ones a round is likely to write over.
const MAX_PERSON_COMMITS: usize = 30;

/// Which of a compare's `commits` the run names as written from its machines'
/// work: from each tip back to the commit it was written on, one parent at a
/// time. A commit's name holds its whole history, so nobody else's can be
/// between the two.
pub fn machine_commits<'a>(
    commits: &[serde_json::Value],
    named: impl Iterator<Item = &'a common::local_runs::landing::Own>,
) -> std::collections::HashSet<String> {
    let parent = |c: &serde_json::Value| {
        let parents = c["parents"].as_array().filter(|p| p.len() == 1)?;
        parents[0]["sha"].as_str().map(String::from)
    };
    let known: HashMap<&str, Option<String>> = commits
        .iter()
        .filter_map(|c| Some((c["sha"].as_str()?, parent(c))))
        .collect();
    let mut own = std::collections::HashSet::new();
    for o in named {
        let mut at = o.tip.clone();
        while at != o.base {
            let Some(Some(before)) = known.get(at.as_str()) else {
                break;
            };
            own.insert(std::mem::replace(&mut at, before.clone()));
        }
    }
    own
}

/// The people's commits among a compare's `commits` (oldest first): not
/// CoderHelm's ([`is_bot_commit`]) and not a merge of another branch (its
/// lines are that branch's, not this person's work), nor one in `own`
/// ([`machine_commits`]), newest [`MAX_PERSON_COMMITS`] kept.
pub fn person_commits(
    commits: &[serde_json::Value],
    own: &std::collections::HashSet<String>,
) -> Vec<(String, String)> {
    let mut out: Vec<(String, String)> = commits
        .iter()
        .filter(|c| !is_bot_commit(c))
        .filter(|c| !c["sha"].as_str().is_some_and(|sha| own.contains(sha)))
        .filter(|c| c["parents"].as_array().map_or(0, |p| p.len()) <= 1)
        .filter_map(|c| {
            let sha = c["sha"].as_str()?.to_string();
            let who = c["author"]["login"]
                .as_str()
                .or_else(|| c["commit"]["author"]["name"].as_str())
                .unwrap_or("a person")
                .to_string();
            Some((sha, who))
        })
        .collect();
    let skip = out.len().saturating_sub(MAX_PERSON_COMMITS);
    out.drain(..skip);
    out
}

#[derive(Serialize)]
struct JwtClaims {
    iat: u64,
    exp: u64,
    iss: String,
}

#[derive(Deserialize)]
struct TokenResponse {
    token: String,
    /// What the installation granted this token (see `common::github_grants`).
    #[serde(default)]
    permissions: serde_json::Value,
}

/// Whether an installation token carries a permission, and whether the
/// installation is known not to have granted it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct PermissionState {
    /// None: not known (no token read yet).
    pub token_has: Option<bool>,
    /// The installation hasn't granted it (its owner hasn't accepted it).
    pub installation_lacks: bool,
    /// Through CoderHelm's hosted token service, which didn't say what the
    /// installation has (a release before it did).
    pub broker_unaware: bool,
}

/// True when the issue/PR was closed by a bot account (the app's own push),
/// false when a person closed it or the closer is unknown.
pub fn closed_by_a_bot(issue: &serde_json::Value) -> bool {
    issue["closed_by"]["type"].as_str() == Some("Bot")
}

impl GitHubClient {
    pub fn new(
        app_id: &str,
        private_key: &str,
        installation_id: u64,
        http: &Client,
    ) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        Ok(Self {
            app_id: app_id.to_string(),
            private_key: private_key.to_string(),
            installation_id,
            http: http.clone(),
            token_cache: Mutex::new(None),
            snapshots: tokio::sync::RwLock::new(HashMap::new()),
            validators: Mutex::new(None),
            person_edits: tokio::sync::Mutex::new(HashMap::new()),
            own_commits: Mutex::new(Vec::new()),
            approvers: Default::default(),
            person_asked: std::sync::atomic::AtomicBool::new(false),
            hold: Mutex::new(None),
            green_fixes: Default::default(),
            person_kept: Mutex::new(HashMap::new()),
            workflow_writes: std::sync::atomic::AtomicBool::new(false),
            defaults: Mutex::new(HashMap::new()),
            kept: super::kept::current(),
        })
    }

    /// The kept pull request, when `branch` is its branch.
    fn kept_branch(&self, owner: &str, repo: &str, branch: &str) -> Option<&super::kept::Kept> {
        self.kept
            .as_deref()
            .filter(|k| k.is_branch(owner, repo, branch))
    }

    /// Whether `branch` is a person's, on a pull request CoderHelm keeps
    /// ready.
    pub fn keeps(&self, owner: &str, repo: &str, branch: &str) -> bool {
        self.kept_branch(owner, repo, branch).is_some()
    }

    /// Whether `number` is a person's pull request CoderHelm keeps ready:
    /// its title, description, labels, state and merge are theirs, and its
    /// one status comment is all CoderHelm posts in the conversation.
    fn is_kept_pr(&self, owner: &str, repo: &str, number: u64) -> bool {
        self.kept
            .as_deref()
            .is_some_and(|k| k.is_pr(owner, repo, number))
    }

    /// Asks, right before a push to a person's branch, whether it may go out
    /// (`Kept::may_push`), with everything read from GitHub now.
    async fn may_push_kept(
        &self,
        kept: &super::kept::Kept,
        owner: &str,
        repo: &str,
        live_head: Option<&str>,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let pr = self.get_pull_request(owner, repo, kept.number).await?;
        let protected = self.branch_is_protected(owner, repo, &kept.branch).await?;
        let head = match live_head {
            Some(h) => h.to_string(),
            None => self.get_ref(owner, repo, &kept.branch).await?,
        };
        kept.may_push(&pr, protected, &head).await
    }

    /// On a kept pull request a change that asks less of a check is refused
    /// before it is written, read against the pull request's own branch, so
    /// a check loosened in two steps is seen as well
    /// (`common::pr_care::weakened`).
    async fn check_not_weaker(
        &self,
        owner: &str,
        repo: &str,
        files: &[FileOp],
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let Some(kept) = self.kept.as_deref().filter(|k| k.is_repo(owner, repo)) else {
            return Ok(());
        };
        let mut changed = Vec::new();
        for f in files {
            let (path, new) = match f {
                FileOp::Write { path, content } => (path, Some(content.as_str())),
                FileOp::Delete { path } => (path, None),
            };
            let old = match self.read_file_live(owner, repo, path, &kept.branch).await {
                Ok(c) => Some(c),
                Err(e) if is_not_found(&*e) => None,
                Err(e) => return Err(e),
            };
            changed.push(match (old, new) {
                (None, None) => continue,
                (Some(_), None) => (path.clone(), "removed".to_string(), String::new()),
                (old, Some(new)) => (
                    path.clone(),
                    if old.is_some() { "modified" } else { "added" }.to_string(),
                    super::kept::patch(path, old.as_deref().unwrap_or(""), new),
                ),
            });
        }
        let found = common::pr_care::weakened(&changed);
        if found.is_empty() {
            return Ok(());
        }
        tracing::warn!(
            pr = kept.number,
            "a change that weakens a check was refused"
        );
        Err(common::pr_care::weakened_refusal(&found).into())
    }

    /// Lets this client write a CI workflow file. Only a setup pull request
    /// a person asked for (the e2e workflow) turns it on; every other write
    /// of a workflow is refused ([`Self::check_outgoing`]).
    pub fn allow_workflow_writes(&self, on: bool) {
        self.workflow_writes
            .store(on, std::sync::atomic::Ordering::SeqCst);
    }

    /// The gate every write to GitHub passes first
    /// (`common::push_gate::outgoing`): a guarded path (a CI workflow,
    /// CODEOWNERS, a git hook) is refused, and a secret on a line the write
    /// adds stops it. Only a file with a hit is read again, to keep lines
    /// already on the branch out of it.
    pub(super) async fn check_outgoing(
        &self,
        owner: &str,
        repo: &str,
        branch: &str,
        files: &[FileOp],
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        use common::push_gate::outgoing::{self as out, Guarded};
        let workflows = self
            .workflow_writes
            .load(std::sync::atomic::Ordering::SeqCst);
        for f in files {
            let path = match f {
                FileOp::Write { path, .. } | FileOp::Delete { path } => path,
            };
            match out::guarded_path(path) {
                Some(Guarded::Workflow) if workflows && self.kept.is_none() => {}
                Some(guarded) => {
                    tracing::warn!(path, ?guarded, "push gate: a guarded path refused");
                    return Err(Box::new(out::PathRefused {
                        path: path.clone(),
                        guarded,
                    }));
                }
                None => {}
            }
        }
        self.check_not_weaker(owner, repo, files).await?;
        let mut hits = Vec::new();
        for f in files {
            let FileOp::Write { path, content } = f else {
                continue;
            };
            if out::secret_hits(path, content).is_empty() {
                continue;
            }
            let before = self.read_file_live(owner, repo, path, branch).await.ok();
            hits.extend(out::new_secret_hits(path, content, before.as_deref()));
        }
        if hits.is_empty() {
            return Ok(());
        }
        let stopped = out::Stopped { hits };
        tracing::warn!(
            owner,
            repo,
            branch,
            at = %stopped.hits.iter().map(|h| h.said()).collect::<Vec<_>>().join(", "),
            "push gate: a secret stopped the write"
        );
        Err(Box::new(stopped))
    }

    /// The commits CoderHelm wrote from its machines' work
    /// (`common::local_runs::landing::Own`): no write is held for them.
    pub async fn set_own_commits(&self, own: Vec<common::local_runs::landing::Own>) {
        let before = {
            let mut kept = self.own_commits.lock().unwrap_or_else(|p| p.into_inner());
            std::mem::replace(&mut *kept, own.clone())
        };
        if before != own {
            // Whose each commit is was read without them.
            self.person_edits.lock().await.clear();
        }
    }

    /// Whether a person asked for the round now writing (a review or a
    /// comment of theirs): their ask is their answer, so a write may change
    /// lines they wrote. Set at the start of such a round, cleared after.
    pub fn set_person_asked(&self, asked: bool) {
        self.person_asked
            .store(asked, std::sync::atomic::Ordering::SeqCst);
    }

    /// [`Self::set_person_asked`] for one round: cleared when the returned
    /// value drops, however the round ends.
    pub fn person_asked_round(&self, asked: bool) -> PersonAskedRound<'_> {
        self.set_person_asked(asked);
        PersonAskedRound(self)
    }

    /// While the returned value lives, no write takes out what `hold` keeps
    /// of a fix the pull request's checks passed with
    /// (`green_fix::refuses_write`).
    pub(crate) fn holding(&self, hold: Option<crate::passes::green_fix::Hold>) -> Holding<'_> {
        *self.hold.lock().unwrap_or_else(|p| p.into_inner()) = hold;
        Holding(self)
    }

    async fn hold_green(
        &self,
        owner: &str,
        repo: &str,
        branch: &str,
        ops: &[FileOp],
    ) -> Result<(), String> {
        let hold = *self.hold.lock().unwrap_or_else(|p| p.into_inner());
        match hold {
            Some(h) => {
                crate::passes::green_fix::refuses_write(self, h, (owner, repo, branch), ops).await
            }
            None => Ok(()),
        }
    }

    /// The edits people made on `branch` past its pull request's base, and
    /// the pull request. `None` when they couldn't be read (the write goes
    /// on: an API hiccup never bricks a round).
    async fn people_on(
        &self,
        owner: &str,
        repo: &str,
        branch: &str,
    ) -> Option<(Option<u64>, Vec<common::person_lines::PersonEdit>)> {
        let key = format!("{owner}/{repo}:{branch}");
        let tip = self.get_ref(owner, repo, branch).await.ok()?;
        let cached = self.person_edits.lock().await.get(&key).cloned();
        if let Some(c) = &cached {
            if c.tip == tip {
                return Some((c.pr, c.edits.clone()));
            }
            // Only CoderHelm's own commits since: the people's are as read.
            if let Ok(new) = self.compare_commits(owner, repo, &c.tip, &tip, 100).await {
                if !new.is_empty() && new.len() < 100 && new.iter().all(is_bot_commit) {
                    let mut c = c.clone();
                    c.tip = tip.clone();
                    self.person_edits.lock().await.insert(key, c.clone());
                    return Some((c.pr, c.edits));
                }
            }
        }
        // A round's WIP branch starts at its pull request's head: the
        // people's commits are the pull request's.
        let wip = common::run_round::wip_branch("");
        let pr_branch = branch.strip_prefix(wip.as_str()).unwrap_or(branch);
        let prs = self
            .get(&format!(
                "{API_BASE}/repos/{owner}/{repo}/pulls?head={owner}:{pr_branch}&state=open&per_page=1"
            ))
            .await
            .ok()?;
        let Some(pr) = prs.as_array().and_then(|a| a.first()) else {
            // No pull request: nobody reviews the branch yet, and a
            // person's commits on it keep it from being restarted
            // (`start_branch`).
            let c = PersonCache {
                tip,
                ..Default::default()
            };
            self.person_edits.lock().await.insert(key, c);
            return Some((None, Vec::new()));
        };
        let number = pr["number"].as_u64();
        let base = pr["base"]["ref"].as_str()?.to_string();
        let commits = self
            .compare_commits(owner, repo, &base, branch, 250)
            .await
            .ok()?;
        let own = {
            let named = self.own_commits.lock().unwrap_or_else(|p| p.into_inner());
            let here = format!("{owner}/{repo}");
            let named = named.iter().filter(|o| o.repo.eq_ignore_ascii_case(&here));
            machine_commits(&commits, named)
        };
        let mut edits = Vec::new();
        for (sha, who) in person_commits(&commits, &own) {
            let c = self
                .get(&format!("{API_BASE}/repos/{owner}/{repo}/commits/{sha}"))
                .await
                .ok()?;
            for f in c["files"].as_array().into_iter().flatten() {
                let (Some(path), Some(patch)) = (f["filename"].as_str(), f["patch"].as_str())
                else {
                    continue;
                };
                edits.push(common::person_lines::PersonEdit::from_patch(
                    &sha, &who, path, patch,
                ));
            }
        }
        let c = PersonCache {
            tip,
            pr: number,
            edits,
        };
        self.person_edits.lock().await.insert(key, c.clone());
        Some((c.pr, c.edits))
    }

    /// `ops` held against the commits people made on `branch`
    /// (`common::person_lines`): a write that takes out a line a person
    /// added, or puts back one they removed, is not committed, and the pull
    /// request's one note says what CoderHelm disagrees with and asks them.
    /// `Err` is the refusal the coder reads. The write is one piece of work:
    /// it goes through exactly as given or not at all, so a file is never a
    /// mix of two versions and what the caller holds is what was written.
    pub async fn hold_for_people(
        &self,
        owner: &str,
        repo: &str,
        branch: &str,
        ops: Vec<FileOp>,
    ) -> Result<Vec<FileOp>, String> {
        use common::person_lines as pl;
        // On a person's own pull request every line is theirs: a round fixes
        // them because they asked, and a fix they took back out is never
        // made again (`pr_care::took_back`).
        if self.person_asked.load(std::sync::atomic::Ordering::SeqCst) || self.kept.is_some() {
            return Ok(ops);
        }
        let Some((pr, edits)) = self.people_on(owner, repo, branch).await else {
            tracing::warn!(
                branch,
                "could not read the people's commits on the branch; the write goes on unheld"
            );
            return Ok(ops);
        };
        if edits.is_empty() {
            return Ok(ops);
        }
        let mut kept: Vec<pl::Kept> = Vec::new();
        for op in &ops {
            let path = match op {
                FileOp::Write { path, .. } | FileOp::Delete { path } => path,
            };
            if !edits.iter().any(|e| e.path == *path) {
                continue;
            }
            let current = match self.read_file_live(owner, repo, path, branch).await {
                Ok(c) => Some(c),
                Err(e) if is_not_found(&*e) => None,
                Err(_) => continue,
            };
            match op {
                FileOp::Write { content, .. } => {
                    kept.extend(pl::guard(path, current.as_deref(), content, &edits));
                }
                FileOp::Delete { .. } => {
                    kept.extend(
                        current
                            .as_deref()
                            .and_then(|c| pl::guard_delete(path, c, &edits)),
                    );
                }
            }
        }
        if kept.is_empty() {
            return Ok(ops);
        }
        tracing::warn!(
            branch,
            kept = kept.len(),
            "a write would undo a person's commit on the branch: not committed"
        );
        if let Some(n) = pr {
            self.note_people_kept(owner, repo, n, &kept).await;
        }
        Err(pl::refusal(&kept))
    }

    /// Writes the pull request's one note on what CoderHelm left as a person
    /// had it: edited in place, never a second comment.
    async fn note_people_kept(
        &self,
        owner: &str,
        repo: &str,
        pr: u64,
        kept: &[common::person_lines::Kept],
    ) {
        use common::person_lines as pl;
        let key = format!("{owner}/{repo}#{pr}");
        let all = {
            let mut m = self.person_kept.lock().unwrap();
            let all = pl::merge(m.get(&key).map(Vec::as_slice).unwrap_or(&[]), kept);
            m.insert(key, all.clone());
            all
        };
        // Written here, not through the conversation layer: it still keeps
        // the thread rules.
        let body = common::comment_style::tidy(
            &pl::note(&all),
            &common::conversation::Place::github(owner, repo, pr),
        );
        let existing = self
            .list_issue_comments(owner, repo, pr)
            .await
            .unwrap_or_default()
            .into_iter()
            .find(|c| {
                c["body"]
                    .as_str()
                    .is_some_and(|b| b.contains(pl::NOTE_MARKER))
                    && c["user"]["type"].as_str() == Some("Bot")
            })
            .and_then(|c| c["id"].as_u64());
        let res = match existing {
            Some(id) => self.edit_issue_comment(owner, repo, id, &body).await,
            None => self.create_issue_comment(owner, repo, pr, &body).await,
        };
        if let Err(e) = res {
            tracing::warn!(pr, error = %e, "could not write the note on a person's lines kept");
        }
    }

    /// Starts recording the validator (`ETag`) of every read made from now
    /// until [`Self::take_validators`].
    pub fn record_validators(&self) {
        if let Ok(mut v) = self.validators.lock() {
            *v = Some(Vec::new());
        }
    }

    /// The reads recorded since [`Self::record_validators`], each with the
    /// validator GitHub gave it, and stops recording.
    pub fn take_validators(&self) -> Vec<(String, String)> {
        self.validators
            .lock()
            .ok()
            .and_then(|mut v| v.take())
            .unwrap_or_default()
    }

    fn note_validator(&self, resp: &reqwest::Response) {
        if !resp.status().is_success() {
            return;
        }
        let Some(etag) = resp
            .headers()
            .get(reqwest::header::ETAG)
            .and_then(|v| v.to_str().ok())
        else {
            return;
        };
        if let Ok(mut v) = self.validators.lock() {
            if let Some(list) = v.as_mut() {
                list.push((resp.url().to_string(), etag.to_string()));
            }
        }
    }

    /// Whether every one of these reads would answer what it answered when
    /// its validator was recorded: each is asked again as a conditional
    /// request (`If-None-Match`), which GitHub answers 304 and doesn't
    /// count against the hourly budget while nothing changed. False at the
    /// first read that changed or couldn't be asked, and for an empty list.
    pub async fn unchanged(&self, validators: &[(String, String)]) -> bool {
        if validators.is_empty() {
            return false;
        }
        for (url, etag) in validators {
            if !(is_github_url(url) || cfg!(test)) || etag.is_empty() {
                return false;
            }
            let Ok(headers) = self.auth_headers().await else {
                return false;
            };
            let mut req = self
                .http
                .get(url)
                .header(reqwest::header::IF_NONE_MATCH, etag);
            for (k, v) in headers {
                req = req.header(k, v);
            }
            match self.send_tracked(req).await {
                Ok(resp) if resp.status() == reqwest::StatusCode::NOT_MODIFIED => {}
                _ => return false,
            }
        }
        true
    }

    fn now_epoch() -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs()
    }

    fn generate_jwt(&self) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
        let now = Self::now_epoch();
        let claims = JwtClaims {
            iat: now.saturating_sub(60),
            exp: now + 600,
            iss: self.app_id.clone(),
        };
        let key = EncodingKey::from_rsa_pem(self.private_key.as_bytes())?;
        let token = encode(&Header::new(Algorithm::RS256), &claims, &key)?;
        Ok(token)
    }

    /// An installation token (cached until shortly before it expires), for
    /// callers that make their own GitHub requests (knowledge sync).
    pub async fn installation_token(
        &self,
    ) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
        self.get_installation_token().await
    }

    /// A token for a script run in the sandbox: read-only (contents, pull
    /// requests, issues, metadata), limited to `repos` (names in this
    /// installation's account), never cached and never shared with the
    /// worker's own calls. GitHub ends it after an hour at most; the caller
    /// revokes it as soon as the script ends ([`Self::revoke_token`]). A
    /// hybrid install whose broker issues tokens can't scope one this way.
    pub async fn read_only_token(
        &self,
        repos: &[String],
    ) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
        if common::hybrid::client::github_via_broker(&self.private_key) {
            return Err("this install's GitHub tokens come from its broker, which can't issue a read-only token for a script".into());
        }
        if repos.is_empty() {
            return Err("name the repositories the script reads".into());
        }
        let jwt = self.generate_jwt()?;
        let mut req = self
            .http
            .post(format!(
                "{API_BASE}/app/installations/{}/access_tokens",
                self.installation_id
            ))
            .header("Authorization", format!("Bearer {jwt}"))
            .header("Accept", "application/vnd.github+json")
            .header("X-GitHub-Api-Version", "2022-11-28")
            .json(&script_token_request(repos));
        if let Some(mode) = common::stateless_s2s_token_mode() {
            req = req.header(common::STATELESS_S2S_TOKEN_HEADER, mode);
        }
        let resp: TokenResponse = req.send().await?.error_for_status()?.json().await?;
        Ok(resp.token)
    }

    /// Ends a token now (`DELETE /installation/token`, authenticated with
    /// the token itself). Best effort: GitHub ends it within the hour anyway.
    pub async fn revoke_token(&self, token: &str) {
        let r = self
            .http
            .delete(format!("{API_BASE}/installation/token"))
            .header("Authorization", format!("Bearer {token}"))
            .header("Accept", "application/vnd.github+json")
            .header("X-GitHub-Api-Version", "2022-11-28")
            .send()
            .await;
        if let Err(e) = r {
            tracing::warn!(error = %e, "Could not revoke a script's GitHub token; it ends within the hour");
        }
    }

    async fn get_installation_token(
        &self,
    ) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
        // A hybrid install without its own app: CoderHelm's broker (it caches).
        if common::hybrid::client::github_via_broker(&self.private_key) {
            // Kept as the broker's error, so callers can tell an outage on
            // CoderHelm's side from GitHub's own refusal.
            return common::hybrid::client::github_token(&self.http, self.installation_id)
                .await
                .map_err(|e| Box::new(e) as Box<dyn std::error::Error + Send + Sync>);
        }
        // Check cache
        {
            let cache = self.token_cache.lock().unwrap();
            if let Some(ref cached) = *cache {
                if Self::now_epoch() < cached.expires_at.saturating_sub(300) {
                    return Ok(cached.token.clone());
                }
            }
        }

        let jwt = self.generate_jwt()?;
        let mut req = self
            .http
            .post(format!(
                "{API_BASE}/app/installations/{}/access_tokens",
                self.installation_id
            ))
            .header("Authorization", format!("Bearer {jwt}"))
            .header("Accept", "application/vnd.github+json")
            .header("X-GitHub-Api-Version", "2022-11-28");
        // Pin the token format (stateless JWT-style by default) instead of
        // following GitHub's rollout; tokens are handled as opaque strings.
        if let Some(mode) = common::stateless_s2s_token_mode() {
            req = req.header(common::STATELESS_S2S_TOKEN_HEADER, mode);
        }
        let resp: TokenResponse = req.send().await?.error_for_status()?.json().await?;
        common::github_grants::record(self.installation_id, &resp.permissions);

        let mut cache = self.token_cache.lock().unwrap();
        *cache = Some(CachedToken {
            token: resp.token.clone(),
            expires_at: Self::now_epoch() + 3600,
            permissions: common::hybrid::broker::granted_permissions(&serde_json::json!({
                "permissions": resp.permissions
            })),
        });

        Ok(resp.token)
    }

    /// Whether this installation's token carries `permission` (GitHub's key,
    /// e.g. `vulnerability_alerts`), read from the token's own grant.
    pub async fn permission_state(&self, permission: &str) -> PermissionState {
        if self.get_installation_token().await.is_err() {
            return PermissionState::default();
        }
        if common::hybrid::client::github_via_broker(&self.private_key) {
            let Some(g) = common::hybrid::client::token_grant(self.installation_id) else {
                return PermissionState::default();
            };
            let has = g.permissions.contains_key(permission);
            return PermissionState {
                token_has: Some(has),
                installation_lacks: !has
                    && (g.withheld.iter().any(|w| w == permission) || g.installation_known),
                broker_unaware: !has && !g.installation_known,
            };
        }
        let perms = self
            .token_cache
            .lock()
            .unwrap()
            .as_ref()
            .map(|c| c.permissions.clone())
            .unwrap_or_default();
        if perms.is_empty() {
            return PermissionState::default();
        }
        let has = perms.contains_key(permission);
        PermissionState {
            token_has: Some(has),
            // An unnarrowed token has all the installation granted.
            installation_lacks: !has,
            broker_unaware: false,
        }
    }

    /// This app's bot login ("{slug}[bot]"), when it can be read: who
    /// CoderHelm's own pull requests are opened by.
    pub async fn bot_login(&self) -> Option<String> {
        self.app_bot_login().await.ok()
    }

    /// This GitHub App as GitHub describes it (`GET /app`, with the app's
    /// own token): its slug and its owner.
    async fn get_app(&self) -> Result<serde_json::Value, Box<dyn std::error::Error + Send + Sync>> {
        let jwt = self.generate_jwt()?;
        Ok(self
            .http
            .get(format!("{API_BASE}/app"))
            .header("Authorization", format!("Bearer {jwt}"))
            .header("Accept", "application/vnd.github+json")
            .header("User-Agent", "coderhelm-worker")
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?)
    }

    /// The GitHub login of this app's bot user ("{slug}[bot]") — the identity
    /// stamped as committer on every commit the platform creates via the API.
    /// Used to distinguish our own commits from foreign (user) commits.
    pub async fn app_bot_login(&self) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
        if common::hybrid::client::github_via_broker(&self.private_key) {
            self.get_installation_token().await?;
            return common::hybrid::client::bot_login()
                .ok_or_else(|| "the broker named no bot".into());
        }
        let resp = self.get_app().await?;
        let slug = resp
            .get("slug")
            .and_then(|v| v.as_str())
            .ok_or("Missing slug in GET /app response")?;
        Ok(format!("{slug}[bot]"))
    }

    async fn auth_headers(
        &self,
    ) -> Result<
        Vec<(reqwest::header::HeaderName, reqwest::header::HeaderValue)>,
        Box<dyn std::error::Error + Send + Sync>,
    > {
        let token = self.get_installation_token().await?;
        Ok(vec![
            (
                reqwest::header::AUTHORIZATION,
                format!("token {token}").parse()?,
            ),
            (
                reqwest::header::ACCEPT,
                "application/vnd.github+json".parse()?,
            ),
        ])
    }

    /// Refuses a write to the repository's default branch, and one that
    /// can't be told from it. CoderHelm's work gets there by a pull request
    /// that is merged, and by nothing else.
    async fn never_the_default(
        &self,
        to: Written,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let refused = |why: String| -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
            tracing::warn!(%why, "A write to a branch wasn't sent");
            Err(Box::new(NotToDefault(why)))
        };
        let Written::Branch {
            owner,
            repo,
            branch,
        } = to
        else {
            return refused("the write names no branch, so it wasn't sent".into());
        };
        let default = match self.default_once(&owner, &repo).await {
            Ok(Some(d)) => d,
            Ok(None) => {
                return refused(format!(
                    "GitHub names no default branch for {owner}/{repo}, so nothing was written to `{branch}`"
                ))
            }
            // "Not found" is about the repository here, never the branch.
            Err(e) if is_not_found(&*e) => {
                return refused(format!(
                    "{owner}/{repo} couldn't be read, so nothing was written to `{branch}`"
                ))
            }
            Err(e) => return Err(e),
        };
        if branch == default {
            return refused(format!(
                "`{branch}` is {owner}/{repo}'s default branch, and CoderHelm never writes to it"
            ));
        }
        Ok(())
    }

    /// The default branch as GitHub names it, asked once per repository.
    /// Boxed: the read goes out through [`Self::send_tracked`] too.
    fn default_once<'a>(
        &'a self,
        owner: &'a str,
        repo: &'a str,
    ) -> futures::future::BoxFuture<
        'a,
        Result<Option<String>, Box<dyn std::error::Error + Send + Sync>>,
    > {
        Box::pin(async move {
            let key = format!("{owner}/{repo}").to_ascii_lowercase();
            let known = self.defaults.lock().ok().and_then(|d| d.get(&key).cloned());
            if known.is_some() {
                return Ok(known);
            }
            let v = self
                .get(&format!("{API_BASE}/repos/{owner}/{repo}"))
                .await?;
            let named = v["default_branch"].as_str().filter(|b| !b.is_empty());
            if let (Some(b), Ok(mut d)) = (named, self.defaults.lock()) {
                d.insert(key, b.to_string());
            }
            Ok(named.map(String::from))
        })
    }

    /// Whether `branch` is the repository's default branch. An answer
    /// without one is an error.
    pub(crate) async fn is_default_branch(
        &self,
        owner: &str,
        repo: &str,
        branch: &str,
    ) -> Result<bool, Box<dyn std::error::Error + Send + Sync>> {
        match self.default_once(owner, repo).await? {
            Some(d) => Ok(d == branch),
            None => Err(format!("GitHub names no default branch for {owner}/{repo}").into()),
        }
    }

    /// Sends a request made with the installation's token: the one place
    /// every request leaves. It is counted under who made it, the budget
    /// its response reports is recorded, and it isn't sent at all when the
    /// hour's budget is spent or (for background work) is the runs'
    /// (`common::github_budget`): the caller gets the rate limit it would
    /// have met, with the wait. A read made before is asked conditionally
    /// and a read that can't change isn't asked again (`github_cache`).
    async fn send_tracked(
        &self,
        req: reqwest::RequestBuilder,
    ) -> Result<reqwest::Response, Box<dyn std::error::Error + Send + Sync>> {
        // Every request goes out here, so this is the one place a write that
        // moves a branch is seen: whoever made it, the branch is noted, and
        // the description of its pull request is rebuilt for the new head
        // (`passes::description::reconcile_moved`).
        let built = req.try_clone().and_then(|r| r.build().ok());
        // A person cancelled the run this work is for (`common::run_stop`):
        // nothing more is pushed, commented or merged. The refusal is a quiet
        // stop, never a failure that is retried, alerted or ended as failed;
        // a push whose branch moved before it stays, and one that didn't
        // move it sent nothing.
        if let Some(r) = &built {
            if !common::run_stop::write_allowed(r.method().as_str(), r.url().path()) {
                tracing::info!(method = %r.method(), path = %r.url().path(), "The run was cancelled: this write is not sent");
                return Err(Box::new(common::run_stop::RunStopped));
            }
        }
        if let Some(r) = &built {
            let body = r.body().and_then(|b| b.as_bytes()).unwrap_or_default();
            if let Some(to) = branch_written_by(r.method().as_str(), r.url().path(), body) {
                self.never_the_default(to).await?;
            }
        }
        let moving = built.as_ref().and_then(|r| {
            let body = r.body().and_then(|b| b.as_bytes()).unwrap_or_default();
            branch_moved_by(r.method().as_str(), r.url().path(), body)
        });
        let now = Self::now_epoch();
        let kept = built.as_ref().and_then(|r| self.kept_read(r));
        // Work nobody waits on shares its reads with every worker process
        // (`github_shared`): a sweep landing on a process that never made
        // this read still asks conditionally.
        let shared = super::github_shared::shares(super::github_budget::caller());
        let mut held = kept
            .as_ref()
            .and_then(|(key, _)| super::github_cache::get(key));
        if let (None, Some((key, _)), true) = (&held, &kept, shared) {
            if let Some(k) = super::github_shared::get(self.installation_id, key).await {
                super::github_cache::put(key, k.clone());
                held = Some(k);
            }
        }
        if let Some((_, url)) = &kept {
            if super::github_cache::immutable(url) {
                if let Some(resp) = held.as_ref().and_then(|k| k.response(url)) {
                    super::github_budget::served_kept(self.installation_id, now);
                    return Ok(resp);
                }
            }
        }
        let asked = held.filter(|k| !k.etag.is_empty());
        let req = match &asked {
            Some(k) => req.header(reqwest::header::IF_NONE_MATCH, k.etag.as_str()),
            None => req,
        };
        if let common::github_budget::Spend::Hold { why, wait_secs } =
            super::github_budget::admit(self.installation_id, now, asked.is_some())
        {
            let url = built.as_ref().map(|r| r.url().as_str()).unwrap_or("");
            return Err(Box::new(RateLimited::held(
                wait_secs.max(1),
                not_sent_message(url, why),
                why,
            )));
        }
        // A read (or an edit that lands the same however often it is sent)
        // that met a 5xx or no answer is sent again a moment later: GitHub's
        // 502s and dropped connections mostly pass within seconds. Only the
        // last failure reaches the caller, and only it marks GitHub outside.
        let again_ok = built.as_ref().is_some_and(|r| {
            let body = r.body().and_then(|b| b.as_bytes()).unwrap_or_default();
            retries_safely(r.method().as_str(), r.url().path(), body)
        });
        let mut req = req;
        let mut tries = 0usize;
        let sent = loop {
            let spare = if again_ok && tries < TRANSIENT_RETRY_MS.len() {
                req.try_clone()
            } else {
                None
            };
            let out = req.send().await;
            let Some(next) = spare else {
                break out;
            };
            let transient = match &out {
                Ok(r) => transient_status(r.status().as_u16()),
                Err(e) => e.is_timeout() || e.is_connect() || e.is_request() || e.is_body(),
            };
            if !transient {
                break out;
            }
            tracing::debug!(
                try_number = tries + 1,
                status = out.as_ref().ok().map(|r| r.status().as_u16()),
                "GitHub failed for a moment; sending again"
            );
            tokio::time::sleep(std::time::Duration::from_millis(TRANSIENT_RETRY_MS[tries])).await;
            tries += 1;
            req = next;
        };
        let resp = match sent {
            Ok(r) => r,
            Err(e) => {
                // GitHub not answering at all is a moment it can't be used.
                if e.is_timeout() || e.is_connect() {
                    mark_outside(
                        self.installation_id,
                        common::github_wait::Cause::Outage,
                        Self::now_epoch() + OUTAGE_WAIT_SECS,
                    );
                }
                return Err(Box::new(e));
            }
        };
        observe_budget(self.installation_id, resp.headers());
        let limited = note_limited(self.installation_id, resp.headers(), resp.status().as_u16());
        super::github_budget::responded(self.installation_id, resp.status().as_u16(), limited, now);
        if resp.status() != reqwest::StatusCode::NOT_MODIFIED {
            if let Some(r) = &built {
                super::github_budget::route_sent(
                    self.installation_id,
                    super::github_budget::route_of(r.method().as_str(), r.url().as_str()),
                    now,
                );
            }
        }
        if let (Some((owner, repo, branch)), true) = (moving, resp.status().is_success()) {
            note_branch_moved(self.installation_id, &owner, &repo, &branch);
        }
        let Some((key, url)) = kept else {
            return Ok(resp);
        };
        // Unchanged since it was kept: GitHub didn't count it, and the
        // caller reads what it answered then.
        if let (Some(k), reqwest::StatusCode::NOT_MODIFIED) = (&asked, resp.status()) {
            if let Some(again) = k.response(&url) {
                return Ok(again);
            }
        }
        let answered = keep_read(&key, &url, resp).await?;
        // A read that came back whole and was kept is kept for the other
        // processes too, when it is new or changed.
        if shared && answered.status() == reqwest::StatusCode::OK {
            if let Some(k) = super::github_cache::get(&key)
                .filter(|k| asked.as_ref().is_none_or(|a| a.etag != k.etag))
            {
                super::github_shared::put(self.installation_id, &key, &k).await;
            }
        }
        Ok(answered)
    }

    /// The key and URL a request's answer is kept under, when it is a read
    /// of GitHub's API that may be kept: a GET whose caller didn't ask
    /// conditionally itself (`unchanged` reads the 304 it asked for).
    fn kept_read(&self, r: &reqwest::Request) -> Option<(String, String)> {
        let url = r.url().as_str();
        if r.method() != reqwest::Method::GET
            || r.headers().contains_key(reqwest::header::IF_NONE_MATCH)
            || !(is_github_url(url) || cfg!(test))
            || url.contains("/tarball/")
            || url.contains("/zipball/")
            || url.contains("/logs")
        {
            return None;
        }
        let accept = r
            .headers()
            .get(reqwest::header::ACCEPT)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        Some((
            super::github_cache::key(self.installation_id, url, accept),
            url.to_string(),
        ))
    }

    /// GitHub refusing this installation's requests right now: why, and until
    /// when the run waits (see [`outside_for`]).
    pub fn outside(&self) -> Option<GitHubPaused> {
        outside_for(self.installation_id).map(|(cause, secs)| GitHubPaused::after(cause, secs))
    }

    /// Whether the current task may not spend this installation's budget
    /// now (`github_budget::held`): a sweep's loop asks before each item.
    pub fn held(&self) -> bool {
        super::github_budget::held(self.installation_id)
    }

    /// [`Self::held`] for a caller named outright.
    #[cfg(test)]
    pub fn held_as(&self, caller: &str) -> bool {
        matches!(
            super::github_budget::standing(self.installation_id, caller, Self::now_epoch()),
            common::github_budget::Spend::Hold { .. }
        )
    }

    /// How long background reads should wait for the installation's budget
    /// to refill (see [`background_wait`]); None while there is headroom.
    pub fn background_wait(&self) -> Option<u64> {
        background_wait(budget_of(self.installation_id), Self::now_epoch())
    }

    async fn get(
        &self,
        url: &str,
    ) -> Result<serde_json::Value, Box<dyn std::error::Error + Send + Sync>> {
        let headers = self.auth_headers().await?;
        let mut req = self.http.get(url);
        for (k, v) in headers {
            req = req.header(k, v);
        }
        let resp = ok_or_body(self.send_tracked(req).await?).await?;
        self.note_validator(&resp);
        Ok(resp.json().await?)
    }

    /// Fills this process with the private reads kept for the repository a
    /// write goes to (`common::repo_reach::refill`), so a write in a later
    /// invocation than the read is held to it.
    async fn refill_for(&self, url: &str) {
        if let Some(target) = write_target(url) {
            common::repo_reach::refill(self.installation_id, &target).await;
        }
    }

    async fn post(
        &self,
        url: &str,
        body: &serde_json::Value,
    ) -> Result<serde_json::Value, Box<dyn std::error::Error + Send + Sync>> {
        let headers = self.auth_headers().await?;
        self.refill_for(url).await;
        let mut req = self.http.post(url).json(&bounded_payload(&public_payload(
            self.installation_id,
            url,
            body,
        )));
        for (k, v) in headers {
            req = req.header(k, v);
        }
        let resp = ok_or_body(self.send_tracked(req).await?).await?;
        Ok(resp.json().await?)
    }

    async fn patch(
        &self,
        url: &str,
        body: &serde_json::Value,
    ) -> Result<serde_json::Value, Box<dyn std::error::Error + Send + Sync>> {
        let headers = self.auth_headers().await?;
        self.refill_for(url).await;
        let mut req = self.http.patch(url).json(&bounded_payload(&public_payload(
            self.installation_id,
            url,
            body,
        )));
        for (k, v) in headers {
            req = req.header(k, v);
        }
        let resp = ok_or_body(self.send_tracked(req).await?).await?;
        Ok(resp.json().await?)
    }

    /// GET an API path (`/repos/...`) with the installation's token, with the
    /// status whatever it is: a caller that tells "no permission" from "turned
    /// off" from "missing" reads the code and body itself.
    pub async fn get_status(
        &self,
        path: &str,
    ) -> Result<(u16, serde_json::Value), Box<dyn std::error::Error + Send + Sync>> {
        let (status, body, _) = self.get_status_link(path).await?;
        Ok((status, body))
    }

    /// [`Self::get_status`], with the response's `Link` header (how a
    /// cursor-paged endpoint names its next page).
    pub async fn get_status_link(
        &self,
        path: &str,
    ) -> Result<(u16, serde_json::Value, Option<String>), Box<dyn std::error::Error + Send + Sync>>
    {
        let headers = self.auth_headers().await?;
        let mut req = self.http.get(format!("{API_BASE}{path}"));
        for (k, v) in headers {
            req = req.header(k, v);
        }
        let resp = self.send_tracked(req).await?;
        self.note_validator(&resp);
        let status = resp.status().as_u16();
        let link = resp
            .headers()
            .get(reqwest::header::LINK)
            .and_then(|v| v.to_str().ok())
            .map(str::to_string);
        let body = resp.json().await.unwrap_or(serde_json::Value::Null);
        Ok((status, body, link))
    }

    /// GET an API path that needs `permission`. None when the installation
    /// lacks it: known from its token (no request is made), or refused now
    /// (remembered, and logged once per installation). Any other failure is
    /// an error.
    pub async fn get_granted(
        &self,
        permission: &str,
        path: &str,
    ) -> Result<Option<serde_json::Value>, Box<dyn std::error::Error + Send + Sync>> {
        if common::github_grants::lacks(self.installation_id, permission) {
            return Ok(None);
        }
        // The token's permissions are learned when it is minted.
        self.auth_headers().await?;
        if common::github_grants::lacks(self.installation_id, permission) {
            return Ok(None);
        }
        let (status, body) = self.get_status(path).await?;
        if (200..300).contains(&status) {
            return Ok(Some(body));
        }
        if common::github_grants::is_refusal(status, &body) {
            if common::github_grants::refused(self.installation_id, permission) {
                tracing::info!(
                    installation = self.installation_id,
                    permission,
                    "GitHub refused a read this installation hasn't granted; reading without it"
                );
            }
            return Ok(None);
        }
        Err(format!(
            "GitHub API error {status} for {path}: {}",
            body["message"].as_str().unwrap_or("")
        )
        .into())
    }

    /// GET an API path; an error unless GitHub answers 2xx.
    pub async fn get_api(
        &self,
        path: &str,
    ) -> Result<serde_json::Value, Box<dyn std::error::Error + Send + Sync>> {
        self.get(&format!("{API_BASE}{path}")).await
    }

    // ─── Repo snapshot (tarball-backed local search + reads) ────

    /// Download the repo tarball for a ref. One core-API request; the 302
    /// redirect to codeload is followed automatically by reqwest.
    pub async fn download_tarball(
        &self,
        owner: &str,
        repo: &str,
        git_ref: &str,
    ) -> Result<Vec<u8>, Box<dyn std::error::Error + Send + Sync>> {
        let url = format!("{API_BASE}/repos/{owner}/{repo}/tarball/{git_ref}");
        let headers = self.auth_headers().await?;
        let mut req = self.http.get(&url);
        for (k, v) in headers {
            req = req.header(k, v);
        }
        // A refusal keeps its status line, and a rate limit its wait until
        // GitHub's reset, so a caller can try again at the right time.
        let resp = ok_or_body(self.send_tracked(req).await?).await?;
        let bytes = resp.bytes().await?;
        if bytes.len() > MAX_TARBALL_BYTES {
            return Err(format!(
                "tarball too large to snapshot ({} MB)",
                bytes.len() / (1024 * 1024)
            )
            .into());
        }
        Ok(bytes.to_vec())
    }

    fn snapshot_key(owner: &str, repo: &str, git_ref: &str) -> String {
        format!("{owner}/{repo}@{git_ref}")
    }

    /// Get or lazily build the in-memory snapshot for a repo@ref.
    /// Returns None when a previous fetch failed (too large / API error) so
    /// callers fall back to per-request API access.
    ///
    /// The branch ref is resolved to a commit SHA FIRST and the tarball is
    /// downloaded by that SHA (immutable), so the snapshot is stamped with
    /// exactly the commit it contains — no resolve/download race.
    async fn snapshot(&self, owner: &str, repo: &str, git_ref: &str) -> Option<Arc<RepoSnapshot>> {
        let key = Self::snapshot_key(owner, repo, git_ref);
        if let Some(entry) = self.snapshots.read().await.get(&key) {
            return entry.clone().map(|c| c.snap);
        }
        let built = match self.get_ref(owner, repo, git_ref).await {
            Ok(base_sha) => match self.download_tarball(owner, repo, &base_sha).await {
                Ok(bytes) => match RepoSnapshot::from_tarball(&bytes) {
                    Ok(snap) => Some(CachedSnapshot {
                        snap: Arc::new(snap),
                        base_sha,
                    }),
                    Err(e) => {
                        tracing::warn!(key, error = %e, "Failed to parse repo tarball; falling back to API");
                        None
                    }
                },
                Err(e) => {
                    tracing::warn!(key, error = %e, "Failed to download repo tarball; falling back to API");
                    None
                }
            },
            Err(e) => {
                tracing::warn!(key, error = %e, "Failed to resolve ref for snapshot; falling back to API");
                None
            }
        };
        self.snapshots.write().await.insert(key, built.clone());
        built.map(|c| c.snap)
    }

    /// The repository's files at a ref, downloaded once (one tarball) and
    /// kept for this client; None when it is too large or GitHub refused.
    pub async fn code_snapshot(
        &self,
        owner: &str,
        repo: &str,
        git_ref: &str,
    ) -> Option<Arc<RepoSnapshot>> {
        self.snapshot(owner, repo, git_ref).await
    }

    /// Snapshot for a ref if one was already built (never triggers a download).
    async fn existing_snapshot(
        &self,
        owner: &str,
        repo: &str,
        git_ref: &str,
    ) -> Option<Arc<RepoSnapshot>> {
        self.snapshots
            .read()
            .await
            .get(&Self::snapshot_key(owner, repo, git_ref))
            .cloned()
            .flatten()
            .map(|c| c.snap)
    }

    /// The commit SHA the cached snapshot for this ref reflects (its
    /// freshness stamp), if a snapshot exists. Write paths use this as the
    /// expected base: a live tip that differs means commits landed that this
    /// pass has never read.
    async fn snapshot_base_sha(&self, owner: &str, repo: &str, git_ref: &str) -> Option<String> {
        self.snapshots
            .read()
            .await
            .get(&Self::snapshot_key(owner, repo, git_ref))
            .cloned()
            .flatten()
            .map(|c| c.base_sha)
    }

    /// Advance the snapshot's freshness stamp to a commit the platform itself
    /// just created (whose content is mirrored via mirror_write/mirror_delete).
    async fn advance_snapshot_base(&self, owner: &str, repo: &str, git_ref: &str, new_sha: &str) {
        if let Some(Some(entry)) = self
            .snapshots
            .write()
            .await
            .get_mut(&Self::snapshot_key(owner, repo, git_ref))
        {
            entry.base_sha = new_sha.to_string();
        }
    }

    /// Files changed between two commits (compare API), for write-time
    /// conflict detection against foreign commits.
    async fn changed_files_between(
        &self,
        owner: &str,
        repo: &str,
        base_sha: &str,
        head_sha: &str,
    ) -> Result<Vec<String>, Box<dyn std::error::Error + Send + Sync>> {
        let url = format!("{API_BASE}/repos/{owner}/{repo}/compare/{base_sha}...{head_sha}");
        let data = self.get(&url).await?;
        let files = data.get("files").and_then(|f| f.as_array());
        // Pagination fail-safe: the compare API returns at most 300 files in one
        // page. At the cap the list may be truncated, so a changed path beyond
        // it would be missed and its file silently reverted. Signal the caller
        // (which treats an error as "all paths conflict") rather than under-report.
        if files.map(|a| a.len()).unwrap_or(0) >= 300 {
            return Err(
                "compare file list truncated (>=300 files) — cannot verify write freshness".into(),
            );
        }
        Ok(files
            .map(|files| {
                files
                    .iter()
                    .flat_map(|f| [f.get("filename"), f.get("previous_filename")])
                    .filter_map(|p| p.and_then(|v| v.as_str()))
                    .map(|s| s.to_string())
                    .collect()
            })
            .unwrap_or_default())
    }

    /// Mirror a committed write into any snapshot held for this ref.
    async fn mirror_write(
        &self,
        owner: &str,
        repo: &str,
        git_ref: &str,
        path: &str,
        content: &str,
    ) {
        if let Some(snap) = self.existing_snapshot(owner, repo, git_ref).await {
            snap.apply_write(path, content).await;
        }
    }

    /// Mirror a committed delete into any snapshot held for this ref.
    async fn mirror_delete(&self, owner: &str, repo: &str, git_ref: &str, path: &str) {
        if let Some(snap) = self.existing_snapshot(owner, repo, git_ref).await {
            snap.apply_delete(path).await;
        }
    }

    /// Drop a cached snapshot after a server-side mutation we can't mirror
    /// (merges). The next search re-downloads the tarball at the new head.
    async fn invalidate_snapshot(&self, owner: &str, repo: &str, git_ref: &str) {
        self.snapshots
            .write()
            .await
            .remove(&Self::snapshot_key(owner, repo, git_ref));
    }

    // ─── Tree / File reads ──────────────────────────────────────

    /// Get the repository's default branch name.
    pub async fn get_default_branch(
        &self,
        owner: &str,
        repo: &str,
    ) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
        let url = format!("{API_BASE}/repos/{owner}/{repo}");
        let data = self.get(&url).await?;
        let branch = data
            .get("default_branch")
            .and_then(|v| v.as_str())
            .unwrap_or("main")
            .to_string();
        Ok(branch)
    }

    /// Get the repository's primary language and description from GitHub.
    pub async fn get_repo_info(
        &self,
        owner: &str,
        repo: &str,
    ) -> Result<(Option<String>, Option<String>), Box<dyn std::error::Error + Send + Sync>> {
        let url = format!("{API_BASE}/repos/{owner}/{repo}");
        let data = self.get(&url).await?;
        let language = data
            .get("language")
            .and_then(|v| v.as_str())
            .map(|s| s.to_string());
        let description = data
            .get("description")
            .and_then(|v| v.as_str())
            .map(|s| s.to_string());
        Ok((language, description))
    }

    /// Get the full recursive file tree.
    pub async fn get_tree(
        &self,
        owner: &str,
        repo: &str,
        git_ref: &str,
    ) -> Result<Vec<TreeEntry>, Box<dyn std::error::Error + Send + Sync>> {
        if let Some(snap) = self.existing_snapshot(owner, repo, git_ref).await {
            return Ok(snap
                .tree()
                .await
                .into_iter()
                .map(|path| TreeEntry {
                    path,
                    entry_type: "blob".to_string(),
                    sha: String::new(),
                })
                .collect());
        }
        let url = format!("{API_BASE}/repos/{owner}/{repo}/git/trees/{git_ref}?recursive=1");
        let data = self.get(&url).await?;
        // GitHub silently truncates trees over 100k entries / 7MB. A partial
        // tree makes agents conclude files don't exist — build the snapshot
        // (full tarball) for the complete listing instead.
        if data.get("truncated").and_then(|v| v.as_bool()) == Some(true) {
            if let Some(snap) = self.snapshot(owner, repo, git_ref).await {
                return Ok(snap
                    .tree()
                    .await
                    .into_iter()
                    .map(|path| TreeEntry {
                        path,
                        entry_type: "blob".to_string(),
                        sha: String::new(),
                    })
                    .collect());
            }
            tracing::warn!(
                owner,
                repo,
                "git tree truncated and snapshot unavailable — file list incomplete"
            );
        }
        let tree: Vec<TreeEntry> =
            serde_json::from_value(data.get("tree").cloned().unwrap_or(serde_json::json!([])))?;
        Ok(tree)
    }

    /// Every file at a commit with its size in bytes, straight from the API.
    /// Errors when GitHub cuts the list short, so a caller never mistakes a
    /// partial list for the whole repository.
    pub async fn list_files_with_sizes(
        &self,
        owner: &str,
        repo: &str,
        sha: &str,
    ) -> Result<Vec<(String, u64)>, Box<dyn std::error::Error + Send + Sync>> {
        let url = format!("{API_BASE}/repos/{owner}/{repo}/git/trees/{sha}?recursive=1");
        let data = self.get(&url).await?;
        if data.get("truncated").and_then(|v| v.as_bool()) == Some(true) {
            return Err("the repository is too large to list in one read".into());
        }
        Ok(data
            .get("tree")
            .and_then(|t| t.as_array())
            .into_iter()
            .flatten()
            .filter(|e| e.get("type").and_then(|t| t.as_str()) == Some("blob"))
            .filter_map(|e| {
                Some((
                    e.get("path")?.as_str()?.to_string(),
                    e.get("size").and_then(|s| s.as_u64()).unwrap_or(0),
                ))
            })
            .collect())
    }

    /// Read a single file (base64 decoded). Served from the repo snapshot
    /// when one is held for this ref; API otherwise (and for binary or
    /// oversized files the snapshot doesn't index).
    pub async fn read_file(
        &self,
        owner: &str,
        repo: &str,
        path: &str,
        git_ref: &str,
    ) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
        if let Some(snap) = self.existing_snapshot(owner, repo, git_ref).await {
            if let Some(content) = snap.read_file(path).await {
                return Ok(content);
            }
        }
        self.read_file_live(owner, repo, path, git_ref).await
    }

    /// Like `read_file`, but a file that does not exist at `git_ref` is
    /// `Ok(None)`. Every other failure stays an error, so a caller deciding
    /// "deleted vs. present" never reads a failed fetch as a deletion.
    pub async fn read_file_if_exists(
        &self,
        owner: &str,
        repo: &str,
        path: &str,
        git_ref: &str,
    ) -> Result<Option<String>, Box<dyn std::error::Error + Send + Sync>> {
        match self.read_file(owner, repo, path, git_ref).await {
            Ok(content) => Ok(Some(content)),
            Err(e) if is_not_found(&*e) => Ok(None),
            Err(e) => Err(e),
        }
    }

    /// Read a file straight from the LIVE API, bypassing the snapshot cache.
    /// Used where staleness is dangerous — the 409 reconcile must compare
    /// against what is ACTUALLY on the branch, not our (possibly stale) mirror.
    ///
    /// The contents API carries no body for files over 1 MB (`encoding:
    /// none`); those are read from their git blob. A file with bytes is never
    /// returned as an empty string: callers write what they read back to the
    /// branch, and an empty read once replaced a 28,915-line lockfile.
    pub async fn read_file_live(
        &self,
        owner: &str,
        repo: &str,
        path: &str,
        git_ref: &str,
    ) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
        let url = contents_url(owner, repo, path, Some(git_ref));
        let data = self.get(&url).await?;
        match contents_body(path, &data)? {
            ContentsBody::Text(text) => Ok(text),
            ContentsBody::Blob(sha) => {
                let url = format!("{API_BASE}/repos/{owner}/{repo}/git/blobs/{sha}");
                let blob = self.get(&url).await?;
                Ok(blob_text(path, &blob)?)
            }
        }
    }

    /// Size in bytes of `path` at `git_ref`, or None when it does not exist.
    /// Metadata only: the contents API reports `size` even for files too
    /// large to carry a body.
    async fn existing_file_size(
        &self,
        owner: &str,
        repo: &str,
        path: &str,
        git_ref: &str,
    ) -> Result<Option<u64>, Box<dyn std::error::Error + Send + Sync>> {
        let url = contents_url(owner, repo, path, Some(git_ref));
        match self.get(&url).await {
            Ok(data) => Ok(Some(data.get("size").and_then(|s| s.as_u64()).unwrap_or(0))),
            Err(e) if is_not_found(&*e) => Ok(None),
            Err(e) => Err(e),
        }
    }

    /// Does `path` exist at `git_ref`? Metadata only, so a presence check on
    /// a large lockfile does not download it.
    pub async fn file_exists(&self, owner: &str, repo: &str, path: &str, git_ref: &str) -> bool {
        if let Some(snap) = self.existing_snapshot(owner, repo, git_ref).await {
            if snap.read_file(path).await.is_some() {
                return true;
            }
        }
        matches!(
            self.existing_file_size(owner, repo, path, git_ref).await,
            Ok(Some(_))
        )
    }

    /// Refuse to write empty content over a file that has bytes. Emptying a
    /// file is never what a write means here; it is what an empty or failed
    /// read looks like by the time it reaches a write (8 fix cycles once kept
    /// "restoring" a lockfile to nothing). Removing a file must be an explicit
    /// delete. Only empty writes cost the extra lookup.
    async fn guard_empty_overwrite(
        &self,
        owner: &str,
        repo: &str,
        path: &str,
        git_ref: &str,
        content: &str,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        if !content.trim().is_empty() {
            return Ok(());
        }
        let existing = self
            .existing_file_size(owner, repo, path, git_ref)
            .await
            .map_err(|e| {
                format!(
                    "refusing to write empty content to '{path}': could not confirm the file is \
                     empty or absent on '{git_ref}' ({e}). Delete the file explicitly if that is the intent."
                )
            })?;
        match empty_overwrite_refusal(path, content, existing) {
            Some(msg) => Err(msg.into()),
            None => Ok(()),
        }
    }

    /// Get the SHA of a file at a given ref (for update operations).
    pub async fn get_file_sha(
        &self,
        owner: &str,
        repo: &str,
        path: &str,
        git_ref: &str,
    ) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
        let url = contents_url(owner, repo, path, Some(git_ref));
        let data = self.get(&url).await?;
        data.get("sha")
            .and_then(|s| s.as_str())
            .map(|s| s.to_string())
            .ok_or_else(|| "No SHA in response".into())
    }

    /// Read specific line range from a file (1-indexed, inclusive).
    pub async fn read_file_lines(
        &self,
        owner: &str,
        repo: &str,
        path: &str,
        git_ref: &str,
        start_line: usize,
        end_line: usize,
    ) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
        let full = self.read_file(owner, repo, path, git_ref).await?;
        let lines: Vec<&str> = full.lines().collect();
        let start = start_line.saturating_sub(1).min(lines.len());
        // Guard against a model-supplied inverted range (start > end): clamp
        // end up to start so the slice can never panic.
        let end = end_line.min(lines.len()).max(start);
        let mut result = String::new();
        for (i, line) in lines[start..end].iter().enumerate() {
            result.push_str(&format!("{:>4} | {}\n", start + i + 1, line));
        }
        if end < lines.len() {
            result.push_str(&format!("... ({} more lines)\n", lines.len() - end));
        }
        Ok(result)
    }

    /// Search code in a repository. Backed by an in-memory snapshot of the
    /// repo at `git_ref` (built from one tarball download on first search):
    /// no code-search rate limit, and results reflect the working branch
    /// including the agent's own commits — the Code Search API only indexes
    /// the default branch and lags pushes. Falls back to the API when the
    /// repo is too large to snapshot.
    pub async fn search_code(
        &self,
        owner: &str,
        repo: &str,
        git_ref: &str,
        query: &str,
    ) -> Result<Vec<SearchResult>, Box<dyn std::error::Error + Send + Sync>> {
        if let Some(snap) = self.snapshot(owner, repo, git_ref).await {
            return Ok(snap
                .search(query)
                .await
                .into_iter()
                .map(|m| SearchResult {
                    path: m.path,
                    matches: m.fragments,
                })
                .collect());
        }
        self.search_code_api(owner, repo, query).await
    }

    /// Lines of code per language under `under` ("" for the whole
    /// repository), counted from the repository snapshot: one tarball
    /// download, no shell. See `passes::line_count`.
    pub async fn count_lines(
        &self,
        owner: &str,
        repo: &str,
        git_ref: &str,
        under: &str,
    ) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
        let snap = self
            .snapshot(owner, repo, git_ref)
            .await
            .ok_or("the repository's snapshot isn't available (too large, or GitHub refused)")?;
        let mut counter = crate::passes::line_count::Counter::new(under);
        snap.visit(&mut |path, text| counter.add(path, text)).await;
        Ok(counter.report())
    }

    /// Cross-repo code search across a whole ORG (code search API + `org:`
    /// qualifier). One call surfaces consumers of a symbol in sibling repos
    /// without downloading them — the basis for cross-repo blast radius.
    /// Default-branch only and rate-limited (~10/min); callers must use it
    /// sparingly and treat any error as "no signal", never fatal. Returns
    /// (repo_full_name, path) hits.
    pub async fn search_org_code(
        &self,
        org: &str,
        query: &str,
    ) -> Result<Vec<(String, String)>, Box<dyn std::error::Error + Send + Sync>> {
        let raw_query = format!("{query} org:{org}");
        let encoded_query = urlencoding::encode(&raw_query);
        let url = format!("{API_BASE}/search/code?q={encoded_query}&per_page=30");
        let headers = self.auth_headers().await?;
        let mut req = self.http.get(&url);
        for (k, v) in &headers {
            req = req.header(k, v);
        }
        let resp = self.send_tracked(req).await?.error_for_status()?;
        let data: serde_json::Value = resp.json().await?;
        let items = data
            .get("items")
            .and_then(|v| v.as_array())
            .cloned()
            .unwrap_or_default();
        Ok(items
            .iter()
            .filter_map(|item| {
                let repo = item
                    .get("repository")?
                    .get("full_name")?
                    .as_str()?
                    .to_string();
                let path = item.get("path")?.as_str()?.to_string();
                Some((repo, path))
            })
            .collect())
    }

    /// Legacy Code Search API path — default-branch only, 10 requests/min.
    async fn search_code_api(
        &self,
        owner: &str,
        repo: &str,
        query: &str,
    ) -> Result<Vec<SearchResult>, Box<dyn std::error::Error + Send + Sync>> {
        let raw_query = format!("{query} repo:{owner}/{repo}");
        let encoded_query = urlencoding::encode(&raw_query);
        let url = format!("{API_BASE}/search/code?q={encoded_query}&per_page=10");
        // Use text-match+json accept header to get matching fragments
        let headers = self.auth_headers().await?;
        let mut req = self.http.get(&url);
        for (k, v) in &headers {
            if k == reqwest::header::ACCEPT {
                req = req.header(k, "application/vnd.github.text-match+json");
            } else {
                req = req.header(k, v);
            }
        }
        let resp = self.send_tracked(req).await?.error_for_status()?;
        let data: serde_json::Value = resp.json().await?;
        let items = data
            .get("items")
            .and_then(|v| v.as_array())
            .cloned()
            .unwrap_or_default();
        let results: Vec<SearchResult> = items
            .iter()
            .filter_map(|item| {
                let path = item.get("path")?.as_str()?.to_string();
                let matches: Vec<String> = item
                    .get("text_matches")
                    .and_then(|v| v.as_array())
                    .map(|arr| {
                        arr.iter()
                            .filter_map(|m| m.get("fragment").and_then(|f| f.as_str()))
                            .map(|s| s.to_string())
                            .collect()
                    })
                    .unwrap_or_default();
                Some(SearchResult { path, matches })
            })
            .collect();
        Ok(results)
    }

    /// List directory contents.
    pub async fn list_directory(
        &self,
        owner: &str,
        repo: &str,
        path: &str,
        git_ref: &str,
    ) -> Result<Vec<DirEntry>, Box<dyn std::error::Error + Send + Sync>> {
        if let Some(snap) = self.existing_snapshot(owner, repo, git_ref).await {
            if let Some(entries) = snap.list_directory(path).await {
                return Ok(entries
                    .into_iter()
                    .filter_map(|line| {
                        let (entry_type, name) = line.split_once(": ")?;
                        let full_path = if path.is_empty() || path == "." || path == "/" {
                            name.to_string()
                        } else {
                            format!("{}/{}", path.trim_matches('/'), name)
                        };
                        Some(DirEntry {
                            name: name.to_string(),
                            entry_type: entry_type.to_string(),
                            path: full_path,
                        })
                    })
                    .collect());
            }
        }
        let url = contents_url(owner, repo, path, Some(git_ref));
        let data = self.get(&url).await?;
        let entries: Vec<DirEntry> = serde_json::from_value(data)?;
        Ok(entries)
    }

    // ─── Branch operations ──────────────────────────────────────

    /// Get SHA for a branch.
    pub async fn get_ref(
        &self,
        owner: &str,
        repo: &str,
        branch: &str,
    ) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
        // Callers (reviewers, snapshot) also pass a full commit SHA. It is
        // already the answer; `git/ref/heads/<sha>` is always a 404.
        if is_commit_sha(branch) {
            return Ok(branch.to_ascii_lowercase());
        }
        let url = format!("{API_BASE}/repos/{owner}/{repo}/git/ref/heads/{branch}");
        let data = self.get(&url).await?;
        let sha = data
            .pointer("/object/sha")
            .and_then(|v| v.as_str())
            .ok_or("Missing sha in ref response")?;
        Ok(sha.to_string())
    }

    /// The commit a plugin source's ref points at: "" is the default
    /// branch, `tags/<name>` a tag (an annotated tag is followed to its
    /// commit), a hex string of 7 to 40 characters a commit, anything else
    /// a branch.
    pub async fn resolve_ref(
        &self,
        owner: &str,
        repo: &str,
        git_ref: &str,
    ) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
        let git_ref = git_ref.trim();
        if git_ref.is_empty() {
            let branch = self.get_default_branch(owner, repo).await?;
            return self.get_ref(owner, repo, &branch).await;
        }
        if let Some(tag) = git_ref.strip_prefix("tags/") {
            let url = format!("{API_BASE}/repos/{owner}/{repo}/git/ref/tags/{tag}");
            let data = self.get(&url).await?;
            let sha = data
                .pointer("/object/sha")
                .and_then(|v| v.as_str())
                .ok_or("Missing sha in tag ref")?;
            if data.pointer("/object/type").and_then(|v| v.as_str()) == Some("tag") {
                let t = self
                    .get(&format!("{API_BASE}/repos/{owner}/{repo}/git/tags/{sha}"))
                    .await?;
                return Ok(t
                    .pointer("/object/sha")
                    .and_then(|v| v.as_str())
                    .ok_or("Missing sha in tag")?
                    .to_string());
            }
            return Ok(sha.to_string());
        }
        if (7..40).contains(&git_ref.len()) && git_ref.chars().all(|c| c.is_ascii_hexdigit()) {
            let c = self
                .get(&format!(
                    "{API_BASE}/repos/{owner}/{repo}/commits/{git_ref}"
                ))
                .await?;
            return Ok(c["sha"]
                .as_str()
                .ok_or("Missing sha in commit")?
                .to_string());
        }
        self.get_ref(owner, repo, git_ref).await
    }

    /// The tree SHA at `branch`'s tip. Trees are content-addressed: two equal
    /// tree SHAs mean byte-identical file sets, whatever commits lie between.
    pub async fn get_tree_sha(
        &self,
        owner: &str,
        repo: &str,
        branch: &str,
    ) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
        let sha = self.get_ref(owner, repo, branch).await?;
        let url = format!("{API_BASE}/repos/{owner}/{repo}/git/commits/{sha}");
        let data = self.get(&url).await?;
        data.pointer("/tree/sha")
            .and_then(|v| v.as_str())
            .map(|s| s.to_string())
            .ok_or_else(|| "Missing tree sha in commit".into())
    }

    /// Fast-forward-only ref update (compare-and-swap): points `branch` at
    /// `sha` with `force:false`, so GitHub REJECTS a non-fast-forward move
    /// (another writer raced us). Returns Ok(false) on that conflict so the
    /// caller can rebuild on the new tip; Ok(true) on success. This is what
    /// turns concurrent branch writes from "silently drop a commit" into
    /// "serialize by retry."
    async fn update_ref_ff(
        &self,
        owner: &str,
        repo: &str,
        branch: &str,
        sha: &str,
    ) -> Result<bool, Box<dyn std::error::Error + Send + Sync>> {
        let kept = self.kept_branch(owner, repo, branch);
        if let Some(k) = kept {
            self.may_push_kept(k, owner, repo, None).await?;
        }
        let url = format!("{API_BASE}/repos/{owner}/{repo}/git/refs/heads/{branch}");
        let headers = self.auth_headers().await?;
        let mut req = self
            .http
            .patch(&url)
            .json(&serde_json::json!({"sha": sha, "force": false}));
        for (k, v) in headers {
            req = req.header(k, v);
        }
        let resp = self.send_tracked(req).await?;
        match resp.status().as_u16() {
            200 => {
                if let Some(k) = kept {
                    k.pushed(sha).await;
                }
                Ok(true)
            }
            409 | 422 => Ok(false), // non-fast-forward — someone advanced the ref
            _ => {
                let status = resp.status();
                let body = resp.text().await.unwrap_or_default();
                Err(format!("update ref failed: {status} {body}").into())
            }
        }
    }

    /// Collapse all of `branch`'s commits into a SINGLE commit on top of
    /// `base_branch`, preserving the exact final tree (the diff is identical).
    /// Turns a run's 10-30 noisy per-tool-call commits into one clean commit.
    /// MUST only be called when no other writer is touching the branch (the
    /// sequential main flow before the PR exists) — it force-rewrites history.
    /// Best-effort: returns Err without mutating on any problem.
    pub async fn squash_branch(
        &self,
        owner: &str,
        repo: &str,
        branch: &str,
        base_branch: &str,
        message: &str,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        if self.kept_branch(owner, repo, branch).is_some() {
            return Err(super::kept::no_force());
        }
        let base_sha = self.get_ref(owner, repo, base_branch).await?;
        let branch_sha = self.get_ref(owner, repo, branch).await?;
        if branch_sha == base_sha {
            return Ok(()); // nothing to squash
        }
        // FOREIGN-COMMIT GUARD: the force-rewrite below is only safe when
        // every commit being collapsed is our own. If anyone else (a user's
        // local push) has committed to this branch, squashing from our view
        // of the tree would erase their work — so we skip the cosmetic squash
        // and keep full history instead. Fails safe: any doubt → no squash.
        match self.app_bot_login().await {
            Ok(bot_login) => {
                let compare_url =
                    format!("{API_BASE}/repos/{owner}/{repo}/compare/{base_sha}...{branch_sha}");
                let cmp = self.get(&compare_url).await?;
                // Pagination fail-safe: the compare API returns at most 250
                // commits in one page. If the branch has more, a user commit
                // beyond the page would go undetected and the force-squash would
                // erase it — so any truncation means skip the squash.
                let total_commits = cmp
                    .get("total_commits")
                    .and_then(|v| v.as_u64())
                    .unwrap_or(0);
                let returned_commits = cmp
                    .get("commits")
                    .and_then(|c| c.as_array())
                    .map(|a| a.len())
                    .unwrap_or(0);
                if total_commits as usize > returned_commits || returned_commits >= 250 {
                    tracing::warn!(
                        branch,
                        total_commits,
                        returned_commits,
                        "skipping squash: too many commits to verify authorship (compare pagination) — preserving history"
                    );
                    return Ok(());
                }
                let foreign: Vec<String> = cmp
                    .get("commits")
                    .and_then(|c| c.as_array())
                    .map(|commits| {
                        commits
                            .iter()
                            .filter(|c| {
                                c.pointer("/committer/login").and_then(|v| v.as_str())
                                    != Some(bot_login.as_str())
                            })
                            .filter_map(|c| c.get("sha").and_then(|v| v.as_str()))
                            .map(|s| s[..7.min(s.len())].to_string())
                            .collect()
                    })
                    .unwrap_or_default();
                if !foreign.is_empty() {
                    tracing::warn!(
                        branch,
                        foreign_commits = %foreign.join(", "),
                        "skipping squash: branch contains commits not authored by the app — preserving history"
                    );
                    return Ok(());
                }
            }
            Err(e) => {
                tracing::warn!(branch, error = %e, "could not resolve app bot login — skipping squash (fail-safe)");
                return Ok(());
            }
        }
        if self.fix_stays_in_history(owner, repo, branch).await {
            return Ok(());
        }
        // Tree of the branch's current tip = the full accumulated result.
        let commit_url = format!("{API_BASE}/repos/{owner}/{repo}/git/commits/{branch_sha}");
        let tree_sha = self
            .get(&commit_url)
            .await?
            .pointer("/tree/sha")
            .and_then(|v| v.as_str())
            .ok_or("Missing tree sha in branch commit")?
            .to_string();
        // Don't squash if it would produce an empty diff vs base (guards
        // against a base that already contains the tree).
        let base_tree = self
            .get(&format!(
                "{API_BASE}/repos/{owner}/{repo}/git/commits/{base_sha}"
            ))
            .await?
            .pointer("/tree/sha")
            .and_then(|v| v.as_str())
            .map(|s| s.to_string());
        if base_tree.as_deref() == Some(tree_sha.as_str()) {
            return Ok(()); // no net change
        }
        // A linear history of the app's own commits is squashed into a few
        // logical commits (`git_conventions::squash_groups`) on the commit
        // it started from, each taking its run's last tree; anything else
        // (a merge of the base in it) becomes one commit on the base.
        let listed: Vec<serde_json::Value> = self
            .get(&format!(
                "{API_BASE}/repos/{owner}/{repo}/compare/{base_sha}...{branch_sha}"
            ))
            .await?
            .get("commits")
            .and_then(|c| c.as_array())
            .cloned()
            .unwrap_or_default();
        let linear = !listed.is_empty()
            && listed.iter().all(|c| {
                c.get("parents")
                    .and_then(|p| p.as_array())
                    .is_some_and(|p| p.len() == 1)
            });
        let infos: Vec<common::git_conventions::CommitInfo> = listed
            .iter()
            .map(|c| common::git_conventions::CommitInfo {
                sha: c["sha"].as_str().unwrap_or("").to_string(),
                subject: c["commit"]["message"]
                    .as_str()
                    .unwrap_or("")
                    .lines()
                    .next()
                    .unwrap_or("")
                    .to_string(),
            })
            .collect();
        let key = common::git_conventions::subject_key(message);
        let groups = common::git_conventions::squash_groups(&infos, message, key.as_deref());
        let start = listed
            .first()
            .and_then(|c| c.pointer("/parents/0/sha"))
            .and_then(|v| v.as_str())
            .map(String::from);
        let new_sha = match (linear && groups.len() > 1, start) {
            (true, Some(mut parent)) => {
                for g in &groups {
                    let (tree, _) = self.commit_tree_parents(owner, repo, &g.last_sha).await?;
                    parent = self
                        .put_commit(
                            owner,
                            repo,
                            &g.message,
                            &tree,
                            std::slice::from_ref(&parent),
                        )
                        .await?;
                }
                parent
            }
            _ => {
                let new_commit = self
                    .post(
                        &format!("{API_BASE}/repos/{owner}/{repo}/git/commits"),
                        &serde_json::json!({
                            "message": message,
                            "tree": tree_sha,
                            "parents": [base_sha],
                        }),
                    )
                    .await?;
                new_commit
                    .get("sha")
                    .and_then(|v| v.as_str())
                    .ok_or("Missing sha in squash commit")?
                    .to_string()
            }
        };
        // Someone pushed since this was read: nothing is rewritten.
        if self.get_ref(owner, repo, branch).await? != branch_sha {
            return Ok(());
        }
        let new_sha = new_sha.as_str();
        // Force-update: intentional history rewrite (single-writer context).
        let ref_url = format!("{API_BASE}/repos/{owner}/{repo}/git/refs/heads/{branch}");
        self.patch(
            &ref_url,
            &serde_json::json!({"sha": new_sha, "force": true}),
        )
        .await?;
        self.invalidate_snapshot(owner, repo, branch).await;
        Ok(())
    }

    /// Whether `branch` holds a fix its checks passed with (`green_fix`). Its
    /// commit, with the checks on it, is what says so: the history is never
    /// rewritten then, nor when GitHub didn't say.
    async fn fix_stays_in_history(&self, owner: &str, repo: &str, branch: &str) -> bool {
        match crate::passes::green_fix::on_branch(self, owner, repo, branch).await {
            Ok(fixes) => !fixes.is_empty(),
            Err(why) => {
                tracing::warn!(branch, why, "the branch's history stays as it is");
                true
            }
        }
    }

    /// Folds away churn in the newest of CoderHelm's commits on `branch`:
    /// when its own commits since the last commit that isn't its own (a
    /// person's, or a merge) change a file and then put it back, those
    /// commits become one commit that carries only what changed (or none,
    /// when nothing did), so the pull request never shows an edit and its
    /// "restore" as commits of their own. A person's commits and every
    /// commit before them are never rewritten; the branch moves only if no
    /// one pushed since it was read. `Ok(Some(note))` when it folded.
    pub async fn fold_own_churn(
        &self,
        owner: &str,
        repo: &str,
        branch: &str,
    ) -> Result<Option<String>, Box<dyn std::error::Error + Send + Sync>> {
        if self.kept_branch(owner, repo, branch).is_some() {
            return Ok(None);
        }
        let prs = self
            .get(&format!(
                "{API_BASE}/repos/{owner}/{repo}/pulls?head={owner}:{branch}&state=open&per_page=1"
            ))
            .await?;
        let Some(base) = prs
            .as_array()
            .and_then(|a| a.first())
            .and_then(|p| p["base"]["ref"].as_str())
        else {
            return Ok(None);
        };
        let commits = self.compare_commits(owner, repo, base, branch, 250).await?;
        if commits.len() >= 250 {
            return Ok(None);
        }
        let start = own_tail_start(&commits);
        let tail = &commits[start..];
        if tail.len() < 2
            || tail.len() > MAX_FOLD_COMMITS
            || self.fix_stays_in_history(owner, repo, branch).await
        {
            return Ok(None);
        }
        let (Some(tip), Some(parent)) = (
            tail.last().and_then(|c| c["sha"].as_str()),
            tail[0]["parents"][0]["sha"].as_str(),
        ) else {
            return Ok(None);
        };
        let mut touched: Vec<(String, Vec<String>)> = Vec::new();
        for c in tail {
            let sha = c["sha"].as_str().unwrap_or_default();
            let (_, files) = self.commit_stats(owner, repo, sha).await?;
            touched.push((
                c["commit"]["message"].as_str().unwrap_or("").to_string(),
                files,
            ));
        }
        let net = self.changed_files_between(owner, repo, parent, tip).await?;
        let Some(fold) = fold_plan(&touched, &net) else {
            return Ok(None);
        };
        let to = match &fold.message {
            None => parent.to_string(),
            Some(message) => {
                let tree = self.git_commit(owner, repo, tip).await?["tree"]["sha"]
                    .as_str()
                    .ok_or("Missing tree sha in tip commit")?
                    .to_string();
                self.new_commit(
                    owner,
                    repo,
                    serde_json::json!({ "message": message, "tree": tree, "parents": [parent] }),
                )
                .await?
            }
        };
        if !self.move_with_lease(owner, repo, branch, tip, &to).await? {
            return Ok(None);
        }
        Ok(Some(fold.note(tail.len())))
    }

    /// Create a new branch from an existing ref.
    pub async fn create_branch(
        &self,
        owner: &str,
        repo: &str,
        branch: &str,
        from_ref: &str,
    ) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
        self.start_branch(owner, repo, branch, from_ref)
            .await
            .map(|(sha, _)| sha)
    }

    /// Creates `branch` at `from_ref`, or says what it did with a branch of
    /// that name that already exists ([`BranchStart`]), so a run's progress
    /// note never says "created" over work it kept.
    pub async fn start_branch(
        &self,
        owner: &str,
        repo: &str,
        branch: &str,
        from_ref: &str,
    ) -> Result<(String, BranchStart), Box<dyn std::error::Error + Send + Sync>> {
        if self.kept_branch(owner, repo, branch).is_some() {
            return Err(super::kept::no_force());
        }
        let sha = self.get_ref(owner, repo, from_ref).await?;
        let url = format!("{API_BASE}/repos/{owner}/{repo}/git/refs");
        let headers = self.auth_headers().await?;
        let mut req = self.http.post(&url).json(&serde_json::json!({
            "ref": format!("refs/heads/{branch}"),
            "sha": sha,
        }));
        for (k, v) in &headers {
            req = req.header(k.clone(), v.clone());
        }
        let resp = self.send_tracked(req).await?;

        if resp.status() == reqwest::StatusCode::UNPROCESSABLE_ENTITY {
            // Branch already exists. INVARIANT: a branch with an OPEN PR is
            // never force-reset to base — resetting makes the head identical to
            // base, which empties the PR's diff and makes GitHub AUTO-CLOSE the
            // PR (observed live: a conflict-resolution run wiped a PR this way).
            // With an open PR we continue from the branch's current head; only
            // a stale, PR-less leftover branch is reset. When GitHub can't say
            // whether it has an open PR, nothing is reset: a failed lookup
            // used to read as "no PR" and wiped the branch.
            let prs_url = format!(
                "{API_BASE}/repos/{owner}/{repo}/pulls?head={owner}:{branch}&state=open&per_page=1"
            );
            let has_open_pr = match self.get(&prs_url).await {
                Ok(v) => v.as_array().is_some_and(|a| !a.is_empty()),
                Err(e) => {
                    return Err(format!(
                        "branch {branch} already exists and GitHub couldn't say whether it has an \
                         open pull request ({e}); it was left as it is"
                    )
                    .into())
                }
            };
            if has_open_pr {
                let head = self.get_ref(owner, repo, branch).await?;
                tracing::info!(
                    branch,
                    "Branch has an open PR — continuing from its head, NOT resetting to base"
                );
                return Ok((head, BranchStart::KeptOpenPr));
            }
            // Only CoderHelm's own branch is restarted: every commit it holds
            // past the base must be CoderHelm's. A person's commits on it are
            // never thrown away.
            let ahead = self
                .compare_commits(owner, repo, from_ref, branch, 250)
                .await
                .map_err(|e| {
                    format!(
                        "branch {branch} already exists and its commits couldn't be read ({e}); \
                         it was left as it is"
                    )
                })?;
            let complete = ahead.len() < 250;
            let app = match ahead.is_empty() {
                true => String::new(),
                false => self.app_bot_login().await?,
            };
            if let ResetDecision::NotOurs(who) = reset_decision(false, &ahead, complete, &app) {
                return Err(format!(
                    "branch {branch} already exists with commits CoderHelm didn't make ({}) and no \
                     open pull request, so it wasn't restarted. Open a pull request from it to \
                     continue there, or rename or delete it to start over",
                    who.join(", ")
                )
                .into());
            }
            let update_url = format!("{API_BASE}/repos/{owner}/{repo}/git/refs/heads/{branch}");
            let data = self
                .patch(
                    &update_url,
                    &serde_json::json!({ "sha": sha, "force": true }),
                )
                .await?;
            let new_sha = data
                .pointer("/object/sha")
                .and_then(|v| v.as_str())
                .ok_or("Missing sha in update ref response")?;
            return Ok((new_sha.to_string(), BranchStart::Reset));
        }

        let data: serde_json::Value = resp.error_for_status()?.json().await?;
        let new_sha = data
            .pointer("/object/sha")
            .and_then(|v| v.as_str())
            .ok_or("Missing sha in create branch response")?;
        Ok((new_sha.to_string(), BranchStart::Created))
    }

    /// Who holds `branch` when it carries commits CoderHelm didn't make and
    /// no open pull request (their names); `None` when it is free: missing,
    /// with an open pull request, or only CoderHelm's own commits.
    pub(crate) async fn held_by_others(
        &self,
        owner: &str,
        repo: &str,
        branch: &str,
        base: &str,
    ) -> Result<Option<Vec<String>>, Box<dyn std::error::Error + Send + Sync>> {
        if !self.ref_exists(owner, repo, branch).await? {
            return Ok(None);
        }
        if self
            .find_open_pr_for_branch(owner, repo, branch)
            .await?
            .is_some()
        {
            return Ok(None);
        }
        let ahead = self.compare_commits(owner, repo, base, branch, 250).await?;
        let complete = ahead.len() < 250;
        let app = match ahead.is_empty() {
            true => String::new(),
            false => self.app_bot_login().await?,
        };
        Ok(match reset_decision(false, &ahead, complete, &app) {
            ResetDecision::NotOurs(who) => Some(who),
            _ => None,
        })
    }

    /// The branch a run starts on in place of `branch` when a teammate's
    /// work is on it (commits CoderHelm didn't make, no open pull request):
    /// the first of `<branch>-2`, `<branch>-3`, ... that is free or
    /// CoderHelm's own, so every step of the run lands on the same one.
    /// The teammate's branch is never touched. `Ok(None)`: `branch` itself
    /// is free.
    pub async fn branch_clear_of_others(
        &self,
        owner: &str,
        repo: &str,
        branch: &str,
        base: &str,
    ) -> Result<Option<LeftBranch>, Box<dyn std::error::Error + Send + Sync>> {
        let base = if base.trim().is_empty() {
            self.get_default_branch(owner, repo).await?
        } else {
            base.to_string()
        };
        let Some(who) = self.held_by_others(owner, repo, branch, &base).await? else {
            return Ok(None);
        };
        for n in 2..=MAX_ALTERNATE_BRANCH {
            let alt = alternate_branch(branch, n);
            if self
                .held_by_others(owner, repo, &alt, &base)
                .await?
                .is_none()
            {
                let first = !self.ref_exists(owner, repo, &alt).await?;
                return Ok(Some(LeftBranch {
                    left: branch.to_string(),
                    who,
                    used: alt,
                    first,
                }));
            }
        }
        Ok(None)
    }

    // ─── Merge ───────────────────────────────────────────────────

    /// Merge one branch into another via the GitHub Merges API.
    /// Returns Ok(true) if merge succeeded or was already up-to-date,
    /// Ok(false) if there are merge conflicts (HTTP 409). The commit says it
    /// is GitHub's own merge ([`CLEAN_MERGE`]).
    pub async fn merge_branch(
        &self,
        owner: &str,
        repo: &str,
        base: &str,
        head: &str,
        message: &str,
    ) -> Result<bool, Box<dyn std::error::Error + Send + Sync>> {
        let kept = self.kept_branch(owner, repo, base);
        if let Some(k) = kept {
            self.may_push_kept(k, owner, repo, None).await?;
        }
        let url = format!("{API_BASE}/repos/{owner}/{repo}/merges");
        let headers = self.auth_headers().await?;
        let mut req = self.http.post(&url).json(&public_payload(
            self.installation_id,
            &url,
            &serde_json::json!({
                "base": base,
                "head": head,
                "commit_message": format!("{message}\n\n{CLEAN_MERGE}"),
            }),
        ));
        for (k, v) in &headers {
            req = req.header(k.clone(), v.clone());
        }
        let resp = self.send_tracked(req).await?;
        match resp.status().as_u16() {
            201 => {
                self.invalidate_snapshot(owner, repo, base).await;
                if let Some(k) = kept {
                    let made: serde_json::Value = resp.json().await?;
                    k.pushed(made["sha"].as_str().unwrap_or("")).await;
                }
                Ok(true) // merged
            }
            204 => Ok(true),  // already up-to-date
            409 => Ok(false), // conflict
            _ => {
                let status = resp.status();
                let body = resp.text().await.unwrap_or_default();
                Err(format!("merge_branch failed: {status} {body}").into())
            }
        }
    }

    // ─── Bringing a branch up to date with its base ─────────────

    /// Merges `head` into the branch `into` with the merges API and returns
    /// the new commit, `None` on a conflict (409). `Some(Null)` when `into`
    /// already had it (204).
    async fn merge_returning(
        &self,
        owner: &str,
        repo: &str,
        into: &str,
        head: &str,
        message: &str,
    ) -> Result<Option<serde_json::Value>, Box<dyn std::error::Error + Send + Sync>> {
        let kept = self.kept_branch(owner, repo, into);
        if let Some(k) = kept {
            self.may_push_kept(k, owner, repo, None).await?;
        }
        let url = format!("{API_BASE}/repos/{owner}/{repo}/merges");
        let headers = self.auth_headers().await?;
        let mut req = self.http.post(&url).json(&public_payload(
            self.installation_id,
            &url,
            &serde_json::json!({
                "base": into,
                "head": head,
                "commit_message": message,
            }),
        ));
        for (k, v) in &headers {
            req = req.header(k.clone(), v.clone());
        }
        let resp = self.send_tracked(req).await?;
        match resp.status().as_u16() {
            201 => {
                let made: serde_json::Value = resp.json().await?;
                if let Some(k) = kept {
                    k.pushed(made["sha"].as_str().unwrap_or("")).await;
                }
                Ok(Some(made))
            }
            204 => Ok(Some(serde_json::Value::Null)),
            409 => Ok(None),
            _ => {
                let status = resp.status();
                let body = resp.text().await.unwrap_or_default();
                Err(format!("merge failed: {status} {body}").into())
            }
        }
    }

    /// A commit object from the git data API (tree, parents, author).
    async fn git_commit(
        &self,
        owner: &str,
        repo: &str,
        sha: &str,
    ) -> Result<serde_json::Value, Box<dyn std::error::Error + Send + Sync>> {
        self.get(&format!(
            "{API_BASE}/repos/{owner}/{repo}/git/commits/{sha}"
        ))
        .await
    }

    /// Writes a commit object and returns its sha.
    async fn new_commit(
        &self,
        owner: &str,
        repo: &str,
        body: serde_json::Value,
    ) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
        let c = self
            .post(
                &format!("{API_BASE}/repos/{owner}/{repo}/git/commits"),
                &body,
            )
            .await?;
        c["sha"]
            .as_str()
            .map(String::from)
            .ok_or_else(|| "Missing sha in new commit".into())
    }

    /// Points a scratch ref at `sha`, rewriting it (scratch refs only).
    async fn move_scratch_ref(
        &self,
        owner: &str,
        repo: &str,
        branch: &str,
        sha: &str,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        if self.kept_branch(owner, repo, branch).is_some() {
            return Err(super::kept::no_force());
        }
        self.patch(
            &format!("{API_BASE}/repos/{owner}/{repo}/git/refs/heads/{branch}"),
            &serde_json::json!({"sha": sha, "force": true}),
        )
        .await?;
        Ok(())
    }

    /// Whether the branch is protected (classic branch protection).
    /// Readable with metadata access. A branch that isn't there (deleted
    /// after its pull request merged) protects nothing: false, not an error.
    pub async fn branch_is_protected(
        &self,
        owner: &str,
        repo: &str,
        branch: &str,
    ) -> Result<bool, Box<dyn std::error::Error + Send + Sync>> {
        protected_of(
            self.get(&format!(
                "{API_BASE}/repos/{owner}/{repo}/branches/{}",
                urlencoding::encode(branch)
            ))
            .await,
        )
    }

    /// The branch protection's force push setting: `Some(true)` when force
    /// pushes are allowed. Needs read access to administration; callers
    /// treat an error as not known.
    pub async fn force_pushes_allowed(
        &self,
        owner: &str,
        repo: &str,
        branch: &str,
    ) -> Result<Option<bool>, Box<dyn std::error::Error + Send + Sync>> {
        let p = self
            .get(&format!(
                "{API_BASE}/repos/{owner}/{repo}/branches/{}/protection",
                urlencoding::encode(branch)
            ))
            .await?;
        Ok(p.pointer("/allow_force_pushes/enabled")
            .and_then(|v| v.as_bool()))
    }

    /// Whether the repository's merge settings allow squash merging. `None`
    /// when GitHub doesn't say.
    pub async fn allows_squash_merge(&self, owner: &str, repo: &str) -> Option<bool> {
        self.get(&format!("{API_BASE}/repos/{owner}/{repo}"))
            .await
            .ok()
            .and_then(|r| r["allow_squash_merge"].as_bool())
    }

    /// Whether every commit on `head` that `base` lacks (merge commits
    /// aside: a rebase drops them) was made by this app. Only then may the
    /// branch's history be rewritten. Any doubt (more commits than one page
    /// shows, an unknown committer) is `false`.
    pub async fn only_app_commits(
        &self,
        owner: &str,
        repo: &str,
        base: &str,
        head: &str,
    ) -> Result<bool, Box<dyn std::error::Error + Send + Sync>> {
        let bot = self.app_bot_login().await?;
        let cmp = self
            .get(&format!(
                "{API_BASE}/repos/{owner}/{repo}/compare/{base}...{head}"
            ))
            .await?;
        Ok(commits_all_by(&cmp, &bot))
    }

    /// Rebases `branch` onto `base` on GitHub's side: each of the branch's
    /// own commits (merge commits are dropped, as `git rebase` does) is
    /// replayed on top of the base with the merges API (a three-way merge
    /// against the commit's parent, which is a cherry-pick), keeping its
    /// message and author, on a scratch ref. The result must hold exactly
    /// the code a merge of the base would (that is the check), and the
    /// branch is then moved with a lease: only if it still points at
    /// `lease`. Nothing is pushed unless all of that holds.
    pub async fn rebase_branch(
        &self,
        owner: &str,
        repo: &str,
        branch: &str,
        base: &str,
        lease: &str,
    ) -> Result<RebaseResult, Box<dyn std::error::Error + Send + Sync>> {
        let base_sha = self.get_ref(owner, repo, base).await?;
        let cmp = self
            .get(&format!(
                "{API_BASE}/repos/{owner}/{repo}/compare/{base_sha}...{lease}"
            ))
            .await?;
        if cmp["behind_by"].as_u64() == Some(0) {
            return Ok(RebaseResult::UpToDate);
        }
        let Some(steps) = replay_steps(&cmp) else {
            return Ok(RebaseResult::NotClean(
                "too many commits to replay".to_string(),
            ));
        };
        let scratch = format!(
            "{HELD_PREFIX}{branch}-{}",
            chrono::Utc::now().timestamp_millis()
        );
        self.create_branch(owner, repo, &scratch, &base_sha).await?;
        let result = self
            .replay(owner, repo, &scratch, &base_sha, lease, &steps)
            .await;
        let _ = self.delete_branch(owner, repo, &scratch).await;
        let (tip, tip_tree) = match result? {
            Ok(t) => t,
            Err(why) => return Ok(RebaseResult::NotClean(why)),
        };

        // The check: a rebase holds the same code as merging the base in.
        let check = format!("{scratch}-check");
        self.create_branch(owner, repo, &check, lease).await?;
        let merged = self
            .merge_returning(owner, repo, &check, &base_sha, "rebase check")
            .await;
        let _ = self.delete_branch(owner, repo, &check).await;
        let merged_tree = match merged? {
            Some(c) => c
                .pointer("/commit/tree/sha")
                .and_then(|v| v.as_str())
                .map(String::from),
            None => None,
        };
        if merged_tree.as_deref() != Some(tip_tree.as_str()) {
            return Ok(RebaseResult::NotClean(
                "the rebased code differs from a merge of the base".to_string(),
            ));
        }

        // The lease: only if nobody pushed since.
        if self.get_ref(owner, repo, branch).await? != lease {
            return Ok(RebaseResult::Moved);
        }
        self.move_scratch_ref(owner, repo, branch, &tip).await?;
        self.invalidate_snapshot(owner, repo, branch).await;
        Ok(RebaseResult::Rebased(tip))
    }

    // ─── Building a change on another branch, file by file ─────

    /// Every commit in `base...head`, oldest first, following GitHub's
    /// pages until the compare's `total_commits` are all listed. An error
    /// when they can't all be read: a partial list would leave work out.
    pub async fn compare_all_commits(
        &self,
        owner: &str,
        repo: &str,
        base: &str,
        head: &str,
    ) -> Result<Vec<serde_json::Value>, Box<dyn std::error::Error + Send + Sync>> {
        let mut out = Vec::new();
        let mut total = 0usize;
        for page in 1..=200u32 {
            let data = self
                .get(&format!(
                    "{API_BASE}/repos/{owner}/{repo}/compare/{base}...{head}?per_page=100&page={page}"
                ))
                .await?;
            total = data["total_commits"].as_u64().unwrap_or(0) as usize;
            let batch = data["commits"].as_array().cloned().unwrap_or_default();
            let empty = batch.is_empty();
            out.extend(batch);
            if out.len() >= total || empty {
                break;
            }
        }
        if out.len() < total {
            return Err(format!(
                "GitHub listed {} of the {total} commits in {base}...{head}",
                out.len()
            )
            .into());
        }
        Ok(out)
    }

    /// A commit's tree and parents (the git data API).
    pub async fn commit_tree_parents(
        &self,
        owner: &str,
        repo: &str,
        sha: &str,
    ) -> Result<(String, Vec<String>), Box<dyn std::error::Error + Send + Sync>> {
        let c = self.git_commit(owner, repo, sha).await?;
        let tree = c["tree"]["sha"]
            .as_str()
            .ok_or("Missing tree sha in commit")?
            .to_string();
        let parents = c["parents"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|p| p["sha"].as_str().map(String::from))
            .collect();
        Ok((tree, parents))
    }

    /// A tree's entries by path: the whole tree in one read when GitHub
    /// returns it complete, else `None` (the caller walks it level by level
    /// with [`Self::tree_level`]).
    pub async fn tree_all(
        &self,
        owner: &str,
        repo: &str,
        tree: &str,
    ) -> Result<Option<HashMap<String, GitEntry>>, Box<dyn std::error::Error + Send + Sync>> {
        let data = self
            .get(&format!(
                "{API_BASE}/repos/{owner}/{repo}/git/trees/{tree}?recursive=1"
            ))
            .await?;
        if data["truncated"].as_bool().unwrap_or(false) {
            return Ok(None);
        }
        Ok(Some(
            data["tree"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|e| Some((e["path"].as_str()?.to_string(), GitEntry::from_json(e)?)))
                .collect(),
        ))
    }

    /// One level of a tree: each name and its entry, directories (`tree`)
    /// included.
    pub async fn tree_level(
        &self,
        owner: &str,
        repo: &str,
        tree: &str,
    ) -> Result<Vec<(String, GitEntry)>, Box<dyn std::error::Error + Send + Sync>> {
        let data = self
            .get(&format!("{API_BASE}/repos/{owner}/{repo}/git/trees/{tree}"))
            .await?;
        Ok(data["tree"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|e| {
                Some((
                    e["path"].as_str()?.to_string(),
                    GitEntry {
                        mode: e["mode"].as_str().unwrap_or("").to_string(),
                        kind: e["type"].as_str()?.to_string(),
                        sha: e["sha"].as_str()?.to_string(),
                    },
                ))
            })
            .collect())
    }

    /// Each of `paths`' entry in the tree of `rev` (a commit or tree sha),
    /// read level by level: only the directories on the paths are read,
    /// and a level named by its sha is never asked twice. A path that isn't
    /// there, or is a directory, is left out.
    pub async fn entries_at(
        &self,
        owner: &str,
        repo: &str,
        rev: &str,
        paths: &[&str],
    ) -> Result<HashMap<String, GitEntry>, Box<dyn std::error::Error + Send + Sync>> {
        let mut levels: HashMap<String, Vec<(String, GitEntry)>> = HashMap::new();
        let mut dirs: HashMap<String, Option<String>> = HashMap::new();
        dirs.insert(String::new(), Some(rev.to_string()));
        let mut out = HashMap::new();
        for path in paths {
            let (dir, name) = path.rsplit_once('/').unwrap_or(("", path));
            // The directory's tree, walked down from the root once.
            let mut walked = String::new();
            let mut cur = dirs[""].clone();
            for part in dir.split('/').filter(|p| !p.is_empty()) {
                if !walked.is_empty() {
                    walked.push('/');
                }
                walked.push_str(part);
                if let Some(t) = dirs.get(&walked) {
                    cur = t.clone();
                    continue;
                }
                cur = match cur {
                    Some(t) => {
                        if !levels.contains_key(&t) {
                            let l = self.tree_level(owner, repo, &t).await?;
                            levels.insert(t.clone(), l);
                        }
                        levels[&t]
                            .iter()
                            .find(|(n, e)| n == part && e.kind == "tree")
                            .map(|(_, e)| e.sha.clone())
                    }
                    None => None,
                };
                dirs.insert(walked.clone(), cur.clone());
            }
            let Some(t) = cur else { continue };
            if !levels.contains_key(&t) {
                let l = self.tree_level(owner, repo, &t).await?;
                levels.insert(t.clone(), l);
            }
            if let Some((_, e)) = levels[&t]
                .iter()
                .find(|(n, e)| n == name && e.kind != "tree")
            {
                out.insert(path.to_string(), e.clone());
            }
        }
        Ok(out)
    }

    /// A blob's bytes.
    pub async fn blob_bytes(
        &self,
        owner: &str,
        repo: &str,
        sha: &str,
    ) -> Result<Vec<u8>, Box<dyn std::error::Error + Send + Sync>> {
        let b = self
            .get(&format!("{API_BASE}/repos/{owner}/{repo}/git/blobs/{sha}"))
            .await?;
        let content = b["content"].as_str().ok_or("Missing blob content")?;
        if b["encoding"].as_str() == Some("utf-8") {
            return Ok(content.as_bytes().to_vec());
        }
        let clean: String = content.chars().filter(|c| !c.is_whitespace()).collect();
        Ok(B64.decode(clean)?)
    }

    /// Writes a blob and returns its sha.
    pub async fn put_blob(
        &self,
        owner: &str,
        repo: &str,
        bytes: &[u8],
    ) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
        let b = self
            .post(
                &format!("{API_BASE}/repos/{owner}/{repo}/git/blobs"),
                &serde_json::json!({"content": B64.encode(bytes), "encoding": "base64"}),
            )
            .await?;
        b["sha"]
            .as_str()
            .map(String::from)
            .ok_or_else(|| "Missing blob sha".into())
    }

    /// Writes the tree `base_tree` with `changes` laid over it (`None`
    /// removes the path) and returns its sha.
    pub async fn put_tree(
        &self,
        owner: &str,
        repo: &str,
        base_tree: &str,
        changes: &[(String, Option<GitEntry>)],
    ) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
        let entries = changes
            .iter()
            .map(|(path, e)| git_mode::tree_entry(path, e.as_ref()))
            .collect::<Result<Vec<_>, _>>()?;
        // An empty base: a tree of only these entries.
        let body = if base_tree.is_empty() {
            serde_json::json!({"tree": entries})
        } else {
            serde_json::json!({"base_tree": base_tree, "tree": entries})
        };
        let t = self
            .post(&format!("{API_BASE}/repos/{owner}/{repo}/git/trees"), &body)
            .await?;
        t["sha"]
            .as_str()
            .map(String::from)
            .ok_or_else(|| "Missing tree sha".into())
    }

    /// Writes a commit of `tree` on `parents` and returns its sha.
    pub async fn put_commit(
        &self,
        owner: &str,
        repo: &str,
        message: &str,
        tree: &str,
        parents: &[String],
    ) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
        self.new_commit(
            owner,
            repo,
            serde_json::json!({"message": message, "tree": tree, "parents": parents}),
        )
        .await
    }

    /// Writes a commit of `tree` on `parents` with its author and committer
    /// named (`(name, email)` each) and returns its sha: a round written on
    /// a person's machine keeps them as its author, with CoderHelm's App as
    /// the committer.
    #[allow(clippy::too_many_arguments)]
    pub async fn put_commit_as(
        &self,
        owner: &str,
        repo: &str,
        message: &str,
        tree: &str,
        parents: &[String],
        author: (&str, &str),
        committer: (&str, &str),
    ) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
        self.new_commit(
            owner,
            repo,
            commit_as_body(message, tree, parents, author, committer),
        )
        .await
    }

    /// The deployments on commit `sha`, each with its newest statuses (the
    /// deployments listing filtered by sha, then each one's statuses), for
    /// `common::preview_find::deployments`. Empty when the installation
    /// can't read deployments.
    pub async fn deployments_with_statuses(
        &self,
        owner: &str,
        repo: &str,
        sha: &str,
    ) -> Result<
        Vec<(serde_json::Value, Vec<serde_json::Value>)>,
        Box<dyn std::error::Error + Send + Sync>,
    > {
        let Some(deps) = self
            .get_granted(
                "deployments",
                &format!("/repos/{owner}/{repo}/deployments?sha={sha}&per_page=20"),
            )
            .await?
        else {
            return Ok(Vec::new());
        };
        let mut out = Vec::new();
        for d in deps.as_array().into_iter().flatten().take(20) {
            let Some(id) = d["id"].as_u64() else {
                continue;
            };
            let st = self
                .get_granted(
                    "deployments",
                    &format!("/repos/{owner}/{repo}/deployments/{id}/statuses?per_page=10"),
                )
                .await?
                .and_then(|v| v.as_array().cloned())
                .unwrap_or_default();
            out.push((d.clone(), st));
        }
        Ok(out)
    }

    /// When commit `sha` was made (its committer's time, RFC 3339).
    pub async fn commit_time(
        &self,
        owner: &str,
        repo: &str,
        sha: &str,
    ) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
        let c = self.git_commit(owner, repo, sha).await?;
        Ok(c["committer"]["date"]
            .as_str()
            .or_else(|| c["author"]["date"].as_str())
            .unwrap_or("")
            .to_string())
    }

    /// Moves a ref outside `refs/heads/` (no workflow starts on it; only for
    /// CoderHelm's own refs, such as the one its pull request screenshots
    /// are kept on) from `from` to `to` without force: GitHub refuses the
    /// move when the ref no longer points at an ancestor of `to`, so a
    /// commit another writer put on it in the meantime is never dropped.
    /// With `from` `None` the ref is created, and creating one that exists
    /// is refused the same way.
    pub async fn advance_own_ref(
        &self,
        owner: &str,
        repo: &str,
        name: &str,
        from: Option<&str>,
        to: &str,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let name = name.trim_start_matches("refs/");
        if name.starts_with("heads/") || name.starts_with("tags/") || !name.contains('/') {
            return Err(
                format!("`refs/{name}` is not a ref CoderHelm keeps its own files on").into(),
            );
        }
        match from {
            Some(_) => self
                .patch(
                    &format!("{API_BASE}/repos/{owner}/{repo}/git/refs/{name}"),
                    &serde_json::json!({"sha": to, "force": false}),
                )
                .await
                .map(|_| ()),
            None => self
                .post(
                    &format!("{API_BASE}/repos/{owner}/{repo}/git/refs"),
                    &serde_json::json!({"ref": format!("refs/{name}"), "sha": to}),
                )
                .await
                .map(|_| ()),
        }
    }

    /// Points CoderHelm's own hidden ref `refs/coderhelm/<name>` at `to`,
    /// creating it or moving it wherever it was (never a branch: nothing
    /// runs CI on it, and no pull request sees it).
    pub async fn set_hidden_ref(
        &self,
        owner: &str,
        repo: &str,
        name: &str,
        to: &str,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let name = name
            .trim_start_matches("refs/")
            .trim_start_matches("coderhelm/");
        if name.is_empty() || name.contains("..") {
            return Err("not a hidden ref name".into());
        }
        let full = format!("coderhelm/{name}");
        if self.own_ref(owner, repo, &full).await.is_some() {
            self.patch(
                &format!("{API_BASE}/repos/{owner}/{repo}/git/refs/{full}"),
                &serde_json::json!({"sha": to, "force": true}),
            )
            .await
            .map(|_| ())
        } else {
            self.post(
                &format!("{API_BASE}/repos/{owner}/{repo}/git/refs"),
                &serde_json::json!({"ref": format!("refs/{full}"), "sha": to}),
            )
            .await
            .map(|_| ())
        }
    }

    /// The commit a ref outside `refs/heads/` points at, if it exists.
    pub async fn own_ref(&self, owner: &str, repo: &str, name: &str) -> Option<String> {
        let name = name.trim_start_matches("refs/");
        self.get(&format!("{API_BASE}/repos/{owner}/{repo}/git/ref/{name}"))
            .await
            .ok()?
            .pointer("/object/sha")?
            .as_str()
            .map(str::to_string)
    }

    /// Moves `branch` forward to `to` only if it still points at `lease` and
    /// `to` contains it: never a force push, so nothing on the branch is
    /// rewritten. `false` (nothing moved) when someone pushed since; an error
    /// when GitHub refuses the move (not a fast forward).
    pub async fn fast_forward(
        &self,
        owner: &str,
        repo: &str,
        branch: &str,
        lease: &str,
        to: &str,
    ) -> Result<bool, Box<dyn std::error::Error + Send + Sync>> {
        if self.get_ref(owner, repo, branch).await? != lease {
            return Ok(false);
        }
        let kept = self.kept_branch(owner, repo, branch);
        if let Some(k) = kept {
            self.may_push_kept(k, owner, repo, Some(lease)).await?;
        }
        self.patch(
            &format!("{API_BASE}/repos/{owner}/{repo}/git/refs/heads/{branch}"),
            &serde_json::json!({"sha": to, "force": false}),
        )
        .await?;
        if let Some(k) = kept {
            k.pushed(to).await;
        }
        self.invalidate_snapshot(owner, repo, branch).await;
        Ok(true)
    }

    /// Sets `path`'s mode on `branch` in one commit that changes nothing
    /// else (`git_mode::mode_move` decides the entry): `Ok(None)` when the
    /// path already has that mode, `Err` with why when the move is refused
    /// or the branch moved meanwhile. `links`: a restore may put a symbolic
    /// link back whose text is already exactly the source's.
    #[allow(clippy::too_many_arguments)]
    pub async fn set_mode(
        &self,
        owner: &str,
        repo: &str,
        branch: &str,
        path: &str,
        want: SetModeTo<'_>,
        message: &str,
        links: bool,
    ) -> Result<Option<(String, git_mode::ModeChange)>, String> {
        let head = self
            .get_ref(owner, repo, branch)
            .await
            .map_err(|e| format!("couldn't read `{branch}`: {e}"))?;
        let current = self
            .entries_at(owner, repo, &head, &[path])
            .await
            .map_err(|e| format!("couldn't read `{path}` on `{branch}`: {e}"))?
            .remove(path);
        let source = match want {
            SetModeTo::Executable(_) => None,
            SetModeTo::Like(rev) => self
                .entries_at(owner, repo, rev, &[path])
                .await
                .map_err(|e| format!("couldn't read `{path}` at `{rev}`: {e}"))?
                .remove(path),
        };
        let wanted = match want {
            SetModeTo::Executable(x) => git_mode::Want::Executable(x),
            SetModeTo::Like(_) => git_mode::Want::Like(source.as_ref()),
        };
        let Some(entry) = git_mode::mode_move(path, current.as_ref(), wanted, links)? else {
            return Ok(None);
        };
        let change = git_mode::ModeChange {
            path: path.to_string(),
            from: current.map(|c| c.mode).unwrap_or_default(),
            to: entry.mode.clone(),
        };
        let fail = |e: Box<dyn std::error::Error + Send + Sync>| e.to_string();
        let (tree, _) = self
            .commit_tree_parents(owner, repo, &head)
            .await
            .map_err(fail)?;
        let tree = self
            .put_tree(owner, repo, &tree, &[(path.to_string(), Some(entry))])
            .await
            .map_err(fail)?;
        let message = git_mode::with_trailer(message, std::slice::from_ref(&change));
        let commit = self
            .put_commit(owner, repo, &message, &tree, std::slice::from_ref(&head))
            .await
            .map_err(fail)?;
        if !self
            .fast_forward(owner, repo, branch, &head, &commit)
            .await
            .map_err(fail)?
        {
            return Err(format!(
                "`{branch}` moved while `{path}`'s mode was being set; nothing was pushed"
            ));
        }
        Ok(Some((commit, change)))
    }

    /// The merge base of `base` and `head` and the paths the comparison
    /// changes (first page, up to 300), in one request.
    pub async fn merge_base_and_files(
        &self,
        owner: &str,
        repo: &str,
        base: &str,
        head: &str,
    ) -> Result<(String, Vec<String>), Box<dyn std::error::Error + Send + Sync>> {
        let url = format!("{API_BASE}/repos/{owner}/{repo}/compare/{base}...{head}");
        let data = self.get(&url).await?;
        let mb = data["merge_base_commit"]["sha"]
            .as_str()
            .ok_or("the comparison named no merge base")?
            .to_string();
        let files: Vec<String> = data["files"]
            .as_array()
            .map(|arr| {
                arr.iter()
                    .filter_map(|f| f["filename"].as_str().map(String::from))
                    .collect()
            })
            .unwrap_or_default();
        if files.len() >= COMPARE_FILES_PAGE {
            tracing::warn!(
                owner,
                repo,
                files = files.len(),
                "The comparison lists one page of files; paths past it aren't read"
            );
        }
        Ok((mb, files))
    }

    /// Moves `branch` on to `to`, which holds everything on it: `false`
    /// (nothing moved) when it no longer does.
    pub async fn move_forward(
        &self,
        owner: &str,
        repo: &str,
        branch: &str,
        to: &str,
    ) -> Result<bool, Box<dyn std::error::Error + Send + Sync>> {
        let moved = self.update_ref_ff(owner, repo, branch, to).await?;
        if moved {
            self.invalidate_snapshot(owner, repo, branch).await;
        }
        Ok(moved)
    }

    /// Makes `branch` at `sha`: `false` (nothing changed) when there is one of
    /// that name already.
    pub async fn new_branch_at(
        &self,
        owner: &str,
        repo: &str,
        branch: &str,
        sha: &str,
    ) -> Result<bool, Box<dyn std::error::Error + Send + Sync>> {
        if self.kept_branch(owner, repo, branch).is_some() {
            return Err(super::kept::no_force());
        }
        let url = format!("{API_BASE}/repos/{owner}/{repo}/git/refs");
        let mut req = self.http.post(&url).json(&serde_json::json!({
            "ref": format!("refs/heads/{branch}"),
            "sha": sha,
        }));
        for (k, v) in self.auth_headers().await? {
            req = req.header(k, v);
        }
        let resp = self.send_tracked(req).await?;
        if resp.status() != reqwest::StatusCode::UNPROCESSABLE_ENTITY {
            ok_or_body(resp).await?;
            return Ok(true);
        }
        let why = resp.text().await.unwrap_or_default();
        match why.contains("already exists") {
            true => Ok(false),
            false => Err(format!("GitHub refused the branch: {why}").into()),
        }
    }

    /// Whether every commit on `head` that `base` doesn't have is CoderHelm's
    /// own. `false` too when there are more than can be listed.
    pub async fn only_own(
        &self,
        owner: &str,
        repo: &str,
        base: &str,
        head: &str,
    ) -> Result<bool, Box<dyn std::error::Error + Send + Sync>> {
        let not = self.not_own(owner, repo, base, head).await?;
        Ok(not.is_none())
    }

    /// Why the commits on `head` that `base` doesn't have aren't all
    /// CoderHelm's own ([`NOT_OWN`], [`TOO_MANY`]); `None` when they are.
    pub(crate) async fn not_own(
        &self,
        owner: &str,
        repo: &str,
        base: &str,
        head: &str,
    ) -> Result<Option<&'static str>, Box<dyn std::error::Error + Send + Sync>> {
        if head == base {
            return Ok(None);
        }
        let mut ahead = Vec::new();
        for page in 1.. {
            let url = format!(
                "{API_BASE}/repos/{owner}/{repo}/compare/{base}...{head}?per_page=100&page={page}"
            );
            if !more_ahead(&mut ahead, &self.get(&url).await?)? {
                break;
            }
        }
        if ahead.is_empty() {
            return Ok(None);
        }
        let app = self.app_bot_login().await?;
        Ok(not_all_by(&ahead, &app))
    }

    /// The commit `branch` is at, for a round whose work will take the place
    /// of what is on it since `base`: "" when there is no such branch. `Err`
    /// when a commit there isn't CoderHelm's own, or that can't be told.
    pub async fn own_head(
        &self,
        owner: &str,
        repo: &str,
        branch: &str,
        base: &str,
    ) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
        let head = match self.get_ref(owner, repo, branch).await {
            Ok(h) => h,
            Err(e) if is_not_found(&*e) => return Ok(String::new()),
            Err(e) => return Err(e),
        };
        match self.not_own(owner, repo, base, &head).await? {
            None => Ok(head),
            Some(why) => Err(format!("`{branch}` {why}").into()),
        }
    }

    /// A new commit with the files of `sha`, on top of both `head` and `sha`:
    /// a branch at `head` can move forward to it. No branch moves here.
    pub async fn in_place_of(
        &self,
        owner: &str,
        repo: &str,
        head: &str,
        sha: &str,
        message: &str,
    ) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
        let tree = self.git_commit(owner, repo, sha).await?["tree"]["sha"].clone();
        if !tree.is_string() {
            return Err("Missing tree sha in commit".into());
        }
        let body = serde_json::json!({
            "message": message,
            "tree": tree,
            "parents": [head, sha],
        });
        self.new_commit(owner, repo, body).await
    }

    /// Merges the commit `sha`, which no branch has to have, into `branch`:
    /// `false` when the two clash. A branch of its own holds the commit until
    /// GitHub has answered, and is gone afterwards either way.
    pub async fn merge_commit(
        &self,
        owner: &str,
        repo: &str,
        branch: &str,
        sha: &str,
        message: &str,
    ) -> Result<bool, Box<dyn std::error::Error + Send + Sync>> {
        let held = format!("{HELD_PREFIX}{branch}-{}", ulid::Ulid::new());
        let merged = match self.new_branch_at(owner, repo, &held, sha).await {
            Ok(true) => self.merge_branch(owner, repo, branch, &held, message).await,
            Ok(false) => Err(format!("`{held}` was there already").into()),
            Err(e) => Err(e),
        };
        // Also when GitHub's answer to making it was lost.
        if let Err(e) = self.delete_branch(owner, repo, &held).await {
            tracing::warn!(branch = held, error = %e, "A branch held for a merge wasn't deleted");
        }
        merged
    }

    /// Moves `branch` to `to` only if it still points at `lease`: `false`
    /// (nothing moved) when someone pushed since.
    pub async fn move_with_lease(
        &self,
        owner: &str,
        repo: &str,
        branch: &str,
        lease: &str,
        to: &str,
    ) -> Result<bool, Box<dyn std::error::Error + Send + Sync>> {
        if self.get_ref(owner, repo, branch).await? != lease {
            return Ok(false);
        }
        self.move_scratch_ref(owner, repo, branch, to).await?;
        self.invalidate_snapshot(owner, repo, branch).await;
        Ok(true)
    }

    /// Replays `steps` on the scratch ref starting at `base_sha`. The new
    /// tip and its tree, or why it couldn't (a step conflicted).
    #[allow(clippy::type_complexity)]
    async fn replay(
        &self,
        owner: &str,
        repo: &str,
        scratch: &str,
        base_sha: &str,
        lease: &str,
        steps: &[ReplayStep],
    ) -> Result<Result<(String, String), String>, Box<dyn std::error::Error + Send + Sync>> {
        let mut tip = base_sha.to_string();
        let mut tip_tree = self.git_commit(owner, repo, base_sha).await?["tree"]["sha"]
            .as_str()
            .ok_or("Missing tree sha in base commit")?
            .to_string();
        for step in steps {
            // A stand-in for the commit's parent holding the tip's code:
            // merging the commit into it applies just the commit's change.
            let stand_in = self
                .new_commit(
                    owner,
                    repo,
                    serde_json::json!({
                        "message": "rebase step",
                        "tree": tip_tree,
                        "parents": [step.parent],
                    }),
                )
                .await?;
            self.move_scratch_ref(owner, repo, scratch, &stand_in)
                .await?;
            let applied = match self
                .merge_returning(owner, repo, scratch, &step.sha, "rebase step")
                .await?
            {
                None => {
                    return Ok(Err(format!(
                        "commit {} conflicts with the base",
                        &step.sha[..7.min(step.sha.len())]
                    )))
                }
                Some(serde_json::Value::Null) => continue,
                Some(c) => c
                    .pointer("/commit/tree/sha")
                    .and_then(|v| v.as_str())
                    .ok_or("Missing tree sha in merge")?
                    .to_string(),
            };
            // A commit the base already carries replays to nothing.
            if applied == tip_tree {
                continue;
            }
            let mut body = serde_json::json!({
                "message": step.message,
                "tree": applied,
                "parents": [tip],
            });
            if !step.author.is_null() {
                body["author"] = step.author.clone();
            }
            tip = self.new_commit(owner, repo, body).await?;
            tip_tree = applied;
        }
        if tip == base_sha {
            return Ok(Err(format!(
                "nothing of {} is left after the base",
                &lease[..7.min(lease.len())]
            )));
        }
        Ok(Ok((tip, tip_tree)))
    }

    // ─── Single file write ──────────────────────────────────────

    /// Whether a write of text at `path` on `branch` must go through a tree
    /// to keep the path's mode: it is an executable file there. `Err` (the
    /// refusal) when it is a symbolic link or a submodule.
    async fn needs_tree_write(
        &self,
        owner: &str,
        repo: &str,
        branch: &str,
        path: &str,
    ) -> Result<bool, Box<dyn std::error::Error + Send + Sync>> {
        let tip = self.get_ref(owner, repo, branch).await?;
        let here = self.entries_at(owner, repo, &tip, &[path]).await?;
        Ok(match here.get(path) {
            Some(e) => git_mode::for_content(path, Some(e), None)? != git_mode::FILE,
            None => false,
        })
    }

    /// Create or update a single file via Contents API.
    #[allow(clippy::too_many_arguments)]
    pub async fn write_file(
        &self,
        owner: &str,
        repo: &str,
        path: &str,
        content: &str,
        branch: &str,
        message: &str,
        sha: Option<&str>,
    ) -> Result<serde_json::Value, Box<dyn std::error::Error + Send + Sync>> {
        // The contents API names no mode: a path that isn't a plain file
        // (an executable script) is written through a tree, which keeps it.
        if self.needs_tree_write(owner, repo, branch, path).await? {
            let op = FileOp::Write {
                path: path.to_string(),
                content: content.to_string(),
            };
            let sha = self
                .batch_write(owner, repo, branch, message, std::slice::from_ref(&op))
                .await?;
            return Ok(serde_json::json!({"commit": {"sha": sha}}));
        }
        // A person's lines on the branch stay theirs: a write that
        // would undo one is not committed (`hold_for_people`).
        let held = self
            .hold_for_people(
                owner,
                repo,
                branch,
                vec![FileOp::Write {
                    path: path.to_string(),
                    content: content.to_string(),
                }],
            )
            .await?;
        let content: &str = match held.first() {
            Some(FileOp::Write { content, .. }) => content,
            _ => return Err(format!("nothing of the write to '{path}' is left to commit").into()),
        };
        self.hold_green(owner, repo, branch, &held).await?;
        // Nothing guarded, no secret, whoever wrote it.
        self.check_outgoing(owner, repo, branch, &held).await?;
        self.guard_empty_overwrite(owner, repo, path, branch, content)
            .await?;
        let url = contents_url(owner, repo, path, None);
        let encoded = B64.encode(content.as_bytes());
        // FRESHNESS CONTRACT (same as batch_write): if the branch tip moved
        // past what this pass's snapshot reflects AND this file is among the
        // foreign changes, refuse — writing our (snapshot-era) body would
        // silently revert the newer commit. The caller must re-read and
        // reapply on top of current content.
        if let Some(expected) = self.snapshot_base_sha(owner, repo, branch).await {
            let live = self.get_ref(owner, repo, branch).await?;
            if live != expected {
                let foreign = self
                    .changed_files_between(owner, repo, &expected, &live)
                    .await
                    .unwrap_or_else(|_| vec![path.to_string()]);
                if foreign.iter().any(|p| p == path) {
                    // Drop the stale snapshot so the re-read this error asks
                    // for returns LIVE content; keeping it re-served the old
                    // body and the write was refused again, forever.
                    self.invalidate_snapshot(owner, repo, branch).await;
                    return Err(format!(
                        "branch advanced upstream: '{path}' was changed by a commit this pass has not read. \
                         Re-read the file and reapply the change on top of its current content."
                    )
                    .into());
                }
                self.invalidate_snapshot(owner, repo, branch).await;
            }
        }
        // A 409/422 mid-flight means the file changed under us DURING the
        // write — the old behavior (refetch sha, re-PUT the same body) would
        // steamroll that concurrent change. One retry is allowed only for the
        // stale-sha bookkeeping case where the file's CURRENT content already
        // equals what we are writing (idempotent replay); anything else is a
        // real conflict and errors out for the caller to re-read.
        let mut cur_sha = sha.map(|s| s.to_string());
        let mut retried = false;
        let kept = self.kept_branch(owner, repo, branch);
        if let Some(k) = kept {
            self.may_push_kept(k, owner, repo, None).await?;
        }
        loop {
            let mut body = serde_json::json!({
                "message": message,
                "content": encoded,
                "branch": branch,
            });
            if let Some(ref s) = cur_sha {
                body["sha"] = serde_json::json!(s);
            }
            let headers = self.auth_headers().await?;
            self.refill_for(&url).await;
            let mut req =
                self.http
                    .put(&url)
                    .json(&public_payload(self.installation_id, &url, &body));
            for (k, v) in headers {
                req = req.header(k, v);
            }
            let resp = self.send_tracked(req).await?;
            let status = resp.status().as_u16();
            if (200..300).contains(&status) {
                let result: serde_json::Value = resp.json().await?;
                self.mirror_write(owner, repo, branch, path, content).await;
                if let Some(new_sha) = result.pointer("/commit/sha").and_then(|v| v.as_str()) {
                    if let Some(k) = kept {
                        k.pushed(new_sha).await;
                    }
                    self.advance_snapshot_base(owner, repo, branch, new_sha)
                        .await;
                }
                return Ok(result);
            }
            if (status == 409 || status == 422) && !retried {
                retried = true;
                // Compare against LIVE content, not the snapshot — a snapshot
                // read here returns our own mirrored body and would falsely
                // "reconcile" (re-PUT) over a user's concurrent push, reverting
                // it. Only truly-idempotent replays (live == intended) proceed.
                let current_content = self.read_file_live(owner, repo, path, branch).await;
                let current_sha = self.get_file_sha(owner, repo, path, branch).await;
                match (current_content, current_sha) {
                    (Ok(cc), Ok(cs)) if cc == content => {
                        // Someone already wrote exactly this content — or our
                        // sha was stale bookkeeping. Safe to reconcile.
                        tracing::info!(
                            path,
                            "write_file conflict resolved: current content already matches"
                        );
                        cur_sha = Some(cs);
                        continue;
                    }
                    _ => {
                        // The snapshot may hold our own mirrored body; drop it
                        // so the re-read sees what is actually on the branch.
                        self.invalidate_snapshot(owner, repo, branch).await;
                        return Err(format!(
                            "write_file conflict: '{path}' changed concurrently on '{branch}'. \
                             Re-read the file and reapply the change on top of its current content."
                        )
                        .into());
                    }
                }
            }
            let body_txt = resp.text().await.unwrap_or_default();
            return Err(format!("write_file failed: {status} {body_txt}").into());
        }
    }

    // ─── Batch write (atomic multi-file commit) ─────────────────

    /// Atomic multi-file commit via git trees API: each path keeps its mode,
    /// and a new one is a plain file ([`Self::batch_write_from`]).
    pub async fn batch_write(
        &self,
        owner: &str,
        repo: &str,
        branch: &str,
        message: &str,
        files: &[FileOp],
    ) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
        self.batch_write_from(owner, repo, branch, message, files, &HashMap::new())
            .await
    }

    /// [`Self::batch_write`] where a new path takes the mode of its entry
    /// in `sources` (a file a sandbox build left executable).
    pub async fn batch_write_from(
        &self,
        owner: &str,
        repo: &str,
        branch: &str,
        message: &str,
        files: &[FileOp],
        sources: &HashMap<String, GitEntry>,
    ) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
        self.write_all(owner, repo, branch, message, files, (sources, None))
            .await
    }

    /// [`Self::batch_write`] of files written for the branch as it stood at
    /// `seen`: refused when one of them changed there since.
    pub async fn batch_write_since(
        &self,
        owner: &str,
        repo: &str,
        branch: &str,
        message: &str,
        files: &[FileOp],
        seen: &str,
    ) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
        let from = (&HashMap::new(), Some(seen));
        self.write_all(owner, repo, branch, message, files, from)
            .await
    }

    async fn write_all(
        &self,
        owner: &str,
        repo: &str,
        branch: &str,
        message: &str,
        files: &[FileOp],
        (sources, seen): (&HashMap<String, GitEntry>, Option<&str>),
    ) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
        // A person's lines on the branch stay theirs: a write that
        // would undo one is not committed (`hold_for_people`).
        let held = self
            .hold_for_people(owner, repo, branch, files.to_vec())
            .await?;
        let files = held.as_slice();
        self.hold_green(owner, repo, branch, files).await?;
        // Nothing guarded, no secret, whoever wrote it.
        self.check_outgoing(owner, repo, branch, files).await?;
        // An empty Write over a file with bytes is refused before anything is
        // created; a removal must come as FileOp::Delete.
        for f in files {
            if let FileOp::Write { path, content } = f {
                self.guard_empty_overwrite(owner, repo, path, branch, content)
                    .await?;
            }
        }
        // Blobs are content-addressed and immutable — create them once, reuse
        // across retries. Their modes are read per attempt from the tree
        // each attempt builds on (`git_mode`).
        let blobs = self.put_text_blobs(owner, repo, files).await?;

        // Build tree + commit ON THE CURRENT TIP and update the ref with a
        // fast-forward-only CAS. If another writer raced us, rebuild on their
        // new tip (base_tree = new ref preserves their commit) and retry.
        //
        // FRESHNESS CONTRACT: the CAS protects the ref transition, not file
        // content — these blob bodies came from this pass's snapshot. If the
        // live tip holds commits the snapshot never saw (a user's local push,
        // another writer), overlaying snapshot-era bodies would silently
        // revert them. So when the tip != the snapshot's stamp, we diff the
        // foreign range: disjoint from our write-set → safe, proceed on the
        // new tip (and drop the now-stale snapshot); overlapping → REFUSE the
        // write with the conflicting paths so the caller re-reads fresh state
        // instead of reverting someone's work.
        let write_paths: Vec<&str> = files
            .iter()
            .map(|f| match f {
                FileOp::Write { path, .. } => path.as_str(),
                FileOp::Delete { path } => path.as_str(),
            })
            .collect();
        let tree_url = format!("{API_BASE}/repos/{owner}/{repo}/git/trees");
        let commit_url = format!("{API_BASE}/repos/{owner}/{repo}/git/commits");
        let mut commit_sha = String::new();
        let mut committed = false;
        let mut landed_modes = Vec::new();
        for attempt in 0..6u32 {
            let branch_sha = self.get_ref(owner, repo, branch).await?;
            let stamp = self.snapshot_base_sha(owner, repo, branch).await;
            for expected in stamp.into_iter().chain(seen.map(String::from)) {
                if branch_sha != expected {
                    let foreign = self
                        .changed_files_between(owner, repo, &expected, &branch_sha)
                        .await
                        .unwrap_or_else(|e| {
                            tracing::warn!(branch, error = %e, "compare failed during freshness check — treating all write paths as conflicting");
                            write_paths.iter().map(|p| p.to_string()).collect()
                        });
                    let conflicts: Vec<&String> = foreign
                        .iter()
                        .filter(|p| write_paths.contains(&p.as_str()))
                        .collect();
                    if !conflicts.is_empty() {
                        // Same as write_file: the re-read must see live content.
                        self.invalidate_snapshot(owner, repo, branch).await;
                        return Err(format!(
                            "branch advanced upstream: {} commit(s) landed after this pass read the repo, touching file(s) this write would overwrite: {}. \
                             Re-read the current content of these files and reapply the change on top of it.",
                            &branch_sha[..7.min(branch_sha.len())],
                            conflicts
                                .iter()
                                .map(|s| s.as_str())
                                .collect::<Vec<_>>()
                                .join(", ")
                        )
                        .into());
                    }
                    tracing::warn!(
                        branch,
                        expected_base = %expected,
                        live_tip = %branch_sha,
                        "branch advanced upstream in files disjoint from this write — proceeding on the new tip and dropping the stale snapshot"
                    );
                    self.invalidate_snapshot(owner, repo, branch).await;
                }
            }
            // Each path keeps the mode it has on the tip this commit builds
            // on: an executable stays executable, and text is never written
            // over a symbolic link or a submodule.
            let existing = self
                .entries_at(owner, repo, &branch_sha, &write_paths)
                .await?;
            let changes = git_mode::overlay(&blobs, &existing, sources)?;
            let modes = git_mode::changes(|p| existing.get(p), &changes);
            let blob_entries = changes
                .iter()
                .map(|(path, e)| git_mode::tree_entry(path, e.as_ref()))
                .collect::<Result<Vec<_>, _>>()?;
            let tree = self
                .post(
                    &tree_url,
                    &serde_json::json!({ "base_tree": branch_sha, "tree": blob_entries }),
                )
                .await?;
            let tree_sha = tree
                .get("sha")
                .and_then(|v| v.as_str())
                .ok_or("Missing tree sha")?;
            let commit = self
                .post(
                    &commit_url,
                    &serde_json::json!({
                        "message": git_mode::with_trailer(message, &modes),
                        "tree": tree_sha,
                        "parents": [branch_sha],
                    }),
                )
                .await?;
            landed_modes = modes;
            commit_sha = commit
                .get("sha")
                .and_then(|v| v.as_str())
                .ok_or("Missing commit sha")?
                .to_string();
            if self.update_ref_ff(owner, repo, branch, &commit_sha).await? {
                committed = true;
                break;
            }
            tracing::warn!(
                branch,
                attempt,
                "batch_write ref conflict — another writer advanced the branch; rebuilding on new tip"
            );
            tokio::time::sleep(std::time::Duration::from_millis(300 * (attempt as u64 + 1))).await;
        }
        if !committed {
            return Err(
                "batch_write: branch kept advancing under concurrent writes (6 retries)".into(),
            );
        }
        note_mode_changes(branch, &landed_modes);

        for f in files {
            match f {
                FileOp::Write { path, content } => {
                    self.mirror_write(owner, repo, branch, path, content).await;
                }
                FileOp::Delete { path } => {
                    self.mirror_delete(owner, repo, branch, path).await;
                }
            }
        }
        // The snapshot now reflects this commit — advance its freshness stamp.
        self.advance_snapshot_base(owner, repo, branch, &commit_sha)
            .await;

        Ok(commit_sha)
    }

    /// Writes each `FileOp::Write`'s text as a blob: each path with its
    /// blob, `None` for a removal.
    async fn put_text_blobs(
        &self,
        owner: &str,
        repo: &str,
        files: &[FileOp],
    ) -> Result<Vec<(String, Option<String>)>, Box<dyn std::error::Error + Send + Sync>> {
        let blob_url = format!("{API_BASE}/repos/{owner}/{repo}/git/blobs");
        let mut out = Vec::with_capacity(files.len());
        for f in files {
            match f {
                FileOp::Write { path, content } => {
                    let blob = self
                        .post(
                            &blob_url,
                            &serde_json::json!({
                                "content": content,
                                "encoding": "utf-8",
                            }),
                        )
                        .await?;
                    let sha = blob
                        .get("sha")
                        .and_then(|v| v.as_str())
                        .ok_or("Missing blob sha")?
                        .to_string();
                    out.push((path.clone(), Some(sha)));
                }
                FileOp::Delete { path } => out.push((path.clone(), None)),
            }
        }
        Ok(out)
    }

    /// Create a merge commit with two parents (for conflict resolution):
    /// the branch's tree with `changes` laid over it, each an entry already
    /// carrying its mode (taken whole from the side it came from, or merged
    /// by [`git_mode::merged`]); `None` removes the path. Returns the commit
    /// and the modes it changed against the branch, which its message also
    /// names.
    #[allow(clippy::too_many_arguments)]
    pub async fn create_merge_commit(
        &self,
        owner: &str,
        repo: &str,
        branch: &str,
        branch_sha: &str,
        base_sha: &str,
        message: &str,
        changes: &[(String, Option<GitEntry>)],
    ) -> Result<(String, Vec<git_mode::ModeChange>), Box<dyn std::error::Error + Send + Sync>> {
        // Get the branch commit's tree as the base tree
        let commit_url = format!("{API_BASE}/repos/{owner}/{repo}/git/commits/{branch_sha}");
        let commit_data = self.get(&commit_url).await?;
        let base_tree = commit_data
            .pointer("/tree/sha")
            .and_then(|v| v.as_str())
            .ok_or("Missing tree sha in branch commit")?;

        let paths: Vec<&str> = changes.iter().map(|(p, _)| p.as_str()).collect();
        let before = self.entries_at(owner, repo, branch_sha, &paths).await?;
        if self.kept_branch(owner, repo, branch).is_some() {
            let theirs = self.entries_at(owner, repo, base_sha, &paths).await?;
            self.merge_not_weaker(owner, repo, changes, [&before, &theirs])
                .await?;
        }
        let modes = git_mode::changes(|p| before.get(p), changes);
        let tree_entries = changes
            .iter()
            .map(|(path, e)| git_mode::tree_entry(path, e.as_ref()))
            .collect::<Result<Vec<_>, _>>()?;

        // Create tree with resolved files overlaid on branch tree
        let tree_url = format!("{API_BASE}/repos/{owner}/{repo}/git/trees");
        let tree = self
            .post(
                &tree_url,
                &serde_json::json!({
                    "base_tree": base_tree,
                    "tree": tree_entries,
                }),
            )
            .await?;
        let tree_sha = tree
            .get("sha")
            .and_then(|v| v.as_str())
            .ok_or("Missing tree sha")?;

        // Create merge commit with TWO parents
        let new_commit_url = format!("{API_BASE}/repos/{owner}/{repo}/git/commits");
        let commit = self
            .post(
                &new_commit_url,
                &serde_json::json!({
                    "message": git_mode::with_trailer(&message.replace(CLEAN_MERGE, ""), &modes),
                    "tree": tree_sha,
                    "parents": [branch_sha, base_sha],
                }),
            )
            .await?;
        let commit_sha = commit
            .get("sha")
            .and_then(|v| v.as_str())
            .ok_or("Missing commit sha")?
            .to_string();

        // Update branch ref with fast-forward-only CAS. If the branch advanced
        // during the (slow, LLM-driven) merge, the resolved content is stale —
        // fail cleanly so resolve_conflicts re-runs against the new tip rather
        // than clobbering the concurrent commit with a stale merge.
        if !self.update_ref_ff(owner, repo, branch, &commit_sha).await? {
            return Err(
                "create_merge_commit: branch advanced during conflict resolution; retry".into(),
            );
        }

        // Merge commit pulls in base content we can't mirror file-by-file.
        self.invalidate_snapshot(owner, repo, branch).await;
        note_mode_changes(branch, &modes);

        Ok((commit_sha, modes))
    }

    /// A merge on a kept pull request may take either side as it is; a file
    /// resolved into something new must keep the checks both sides had.
    async fn merge_not_weaker(
        &self,
        owner: &str,
        repo: &str,
        changes: &[(String, Option<GitEntry>)],
        sides: [&HashMap<String, GitEntry>; 2],
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let text = |sha: String| async move {
            self.blob_bytes(owner, repo, &sha)
                .await
                .map(|b| String::from_utf8_lossy(&b).into_owned())
        };
        let mut found: Vec<String> = Vec::new();
        for (path, entry) in changes {
            let now = entry.as_ref().map(|e| e.sha.as_str());
            let had: Vec<Option<&str>> = sides
                .iter()
                .map(|s| s.get(path).map(|e| e.sha.as_str()))
                .collect();
            let Some(now) = now.filter(|_| !had.contains(&now)) else {
                continue;
            };
            let new = text(now.to_string()).await?;
            let mut both: Option<Vec<String>> = None;
            for old in had {
                let old = match old {
                    Some(sha) => text(sha.to_string()).await?,
                    None => String::new(),
                };
                let weaker = common::pr_care::weakened(&[(
                    path.clone(),
                    "modified".to_string(),
                    super::kept::patch(path, &old, &new),
                )]);
                both = Some(match both {
                    None => weaker,
                    Some(b) => b.into_iter().filter(|w| weaker.contains(w)).collect(),
                });
            }
            found.extend(both.unwrap_or_default());
        }
        if found.is_empty() {
            Ok(())
        } else {
            Err(common::pr_care::weakened_refusal(&found).into())
        }
    }

    // ─── Diff ───────────────────────────────────────────────────

    /// Compare two refs.
    ///
    /// A 404 is read before it is returned: a `head` that isn't pushed yet
    /// (a run's branch before its first write) is "no diff yet", an empty
    /// comparison, never an error; a `base` that is gone says so in words
    /// the run's recovery reads (`run_recovery::deleted_base_error`).
    pub async fn get_diff(
        &self,
        owner: &str,
        repo: &str,
        base: &str,
        head: &str,
    ) -> Result<serde_json::Value, Box<dyn std::error::Error + Send + Sync>> {
        let url = format!("{API_BASE}/repos/{owner}/{repo}/compare/{base}...{head}");
        match self.get(&url).await {
            Ok(v) => Ok(v),
            Err(e) if is_not_found(&*e) => {
                let base_there = self.ref_exists(owner, repo, base).await?;
                let head_there = self.ref_exists(owner, repo, head).await?;
                match compare_404(base_there, head_there) {
                    Compare404::NoDiffYet => Ok(empty_compare()),
                    Compare404::BaseGone => {
                        Err(common::run_recovery::deleted_base_error(owner, repo, base).into())
                    }
                    Compare404::AsIs => Err(e),
                }
            }
            Err(e) => Err(e),
        }
    }

    /// Whether `branch` (or a commit) is in the repository. `Ok(false)` only
    /// for GitHub's 404; any other error is returned.
    pub async fn ref_exists(
        &self,
        owner: &str,
        repo: &str,
        branch: &str,
    ) -> Result<bool, Box<dyn std::error::Error + Send + Sync>> {
        match self.get_ref(owner, repo, branch).await {
            Ok(sha) => Ok(!sha.is_empty()),
            Err(e) if is_not_found(&*e) => Ok(false),
            Err(e) => Err(e),
        }
    }

    /// Creates a label in the repository (an existing one is kept).
    pub async fn create_label(
        &self,
        owner: &str,
        repo: &str,
        name: &str,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let url = format!("{API_BASE}/repos/{owner}/{repo}/labels");
        match self
            .post(
                &url,
                &serde_json::json!({ "name": name, "color": "ededed" }),
            )
            .await
        {
            Ok(_) => Ok(()),
            // 422: it exists already.
            Err(e) if e.to_string().contains("(422 ") => Ok(()),
            Err(e) => Err(e),
        }
    }

    /// Drops the cached installation token: the next request fetches a new one.
    pub fn forget_token(&self) {
        if let Ok(mut cache) = self.token_cache.lock() {
            *cache = None;
        }
    }

    // ─── Issues ─────────────────────────────────────────────────

    /// Create a comment on an issue.
    pub async fn create_issue_comment(
        &self,
        owner: &str,
        repo: &str,
        issue_number: u64,
        body: &str,
    ) -> Result<serde_json::Value, Box<dyn std::error::Error + Send + Sync>> {
        if self.is_kept_pr(owner, repo, issue_number)
            && !self.kept.as_deref().is_some_and(|k| k.takes_answer())
        {
            return Ok(serde_json::Value::Null);
        }
        let url = format!("{API_BASE}/repos/{owner}/{repo}/issues/{issue_number}/comments");
        self.post(&url, &serde_json::json!({"body": body})).await
    }

    /// Deletes a comment of CoderHelm's own on an issue or pull request.
    pub async fn delete_issue_comment(
        &self,
        owner: &str,
        repo: &str,
        comment_id: u64,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let url = format!("{API_BASE}/repos/{owner}/{repo}/issues/comments/{comment_id}");
        let headers = self.auth_headers().await?;
        let mut req = self.http.delete(&url);
        for (k, v) in &headers {
            req = req.header(k.clone(), v.clone());
        }
        ok_or_body(self.send_tracked(req).await?).await?;
        Ok(())
    }

    /// Edit an existing issue comment by comment ID.
    pub async fn edit_issue_comment(
        &self,
        owner: &str,
        repo: &str,
        comment_id: u64,
        body: &str,
    ) -> Result<serde_json::Value, Box<dyn std::error::Error + Send + Sync>> {
        let url = format!("{API_BASE}/repos/{owner}/{repo}/issues/comments/{comment_id}");
        self.patch(&url, &serde_json::json!({"body": body})).await
    }

    /// A reaction (`eyes`, `+1`, ...) on a comment: an issue or pull
    /// request conversation comment, or a review (line) comment.
    pub async fn add_reaction(
        &self,
        owner: &str,
        repo: &str,
        comment_id: u64,
        line: bool,
        content: &str,
    ) -> Result<serde_json::Value, Box<dyn std::error::Error + Send + Sync>> {
        let kind = if line { "pulls" } else { "issues" };
        let url = format!("{API_BASE}/repos/{owner}/{repo}/{kind}/comments/{comment_id}/reactions");
        self.post(&url, &serde_json::json!({ "content": content }))
            .await
    }

    /// Takes CoderHelm's reaction `reaction_id` off a comment.
    pub async fn remove_reaction(
        &self,
        owner: &str,
        repo: &str,
        comment_id: u64,
        line: bool,
        reaction_id: u64,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let kind = if line { "pulls" } else { "issues" };
        let url = format!(
            "{API_BASE}/repos/{owner}/{repo}/{kind}/comments/{comment_id}/reactions/{reaction_id}"
        );
        self.delete_url(&url).await
    }

    /// Add one or more labels to an issue/PR. Additive (GitHub keeps existing
    /// labels) and creates any label that doesn't exist yet. Used to hand a PR
    /// off to the repo's own label-triggered CI (e.g. a deploy workflow).
    pub async fn add_labels(
        &self,
        owner: &str,
        repo: &str,
        issue_number: u64,
        labels: &[String],
    ) -> Result<serde_json::Value, Box<dyn std::error::Error + Send + Sync>> {
        if self.is_kept_pr(owner, repo, issue_number) {
            return Ok(serde_json::Value::Null);
        }
        let url = format!("{API_BASE}/repos/{owner}/{repo}/issues/{issue_number}/labels");
        self.post(&url, &serde_json::json!({ "labels": labels }))
            .await
    }

    /// Takes one label off an issue/PR (the label stays in the repo).
    pub async fn remove_label(
        &self,
        owner: &str,
        repo: &str,
        issue_number: u64,
        label: &str,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        if self.is_kept_pr(owner, repo, issue_number) {
            return Ok(());
        }
        let url = format!(
            "{API_BASE}/repos/{owner}/{repo}/issues/{issue_number}/labels/{}",
            urlencoding::encode(label)
        );
        self.delete_url(&url).await
    }

    /// One repo label (`name`, `color`, `description`), None when the repo
    /// has no label of that name.
    pub async fn get_label(
        &self,
        owner: &str,
        repo: &str,
        label: &str,
    ) -> Result<Option<serde_json::Value>, Box<dyn std::error::Error + Send + Sync>> {
        let url = format!(
            "{API_BASE}/repos/{owner}/{repo}/labels/{}",
            urlencoding::encode(label)
        );
        match self.get(&url).await {
            Ok(v) => Ok(Some(v)),
            Err(e) if is_not_found(&*e) => Ok(None),
            Err(e) => Err(e),
        }
    }

    /// Whether any issue or pull request (open or closed) carries `label`.
    pub async fn label_in_use(
        &self,
        owner: &str,
        repo: &str,
        label: &str,
    ) -> Result<bool, Box<dyn std::error::Error + Send + Sync>> {
        let url = format!(
            "{API_BASE}/repos/{owner}/{repo}/issues?state=all&per_page=1&labels={}",
            urlencoding::encode(label)
        );
        Ok(self
            .get(&url)
            .await?
            .as_array()
            .is_some_and(|a| !a.is_empty()))
    }

    /// Deletes a repo label. Used only for a label CoderHelm itself created
    /// by mistake that nothing else uses.
    pub async fn delete_label(
        &self,
        owner: &str,
        repo: &str,
        label: &str,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let url = format!(
            "{API_BASE}/repos/{owner}/{repo}/labels/{}",
            urlencoding::encode(label)
        );
        self.delete_url(&url).await
    }

    async fn delete_url(&self, url: &str) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let headers = self.auth_headers().await?;
        let mut req = self.http.delete(url);
        for (k, v) in headers {
            req = req.header(k, v);
        }
        ok_or_body(self.send_tracked(req).await?).await?;
        Ok(())
    }

    /// Every label defined in the repo (name + description), all pages.
    pub async fn list_repo_labels(
        &self,
        owner: &str,
        repo: &str,
    ) -> Result<Vec<(String, String)>, Box<dyn std::error::Error + Send + Sync>> {
        let mut out = Vec::new();
        for page in 1..=10u32 {
            let url = format!("{API_BASE}/repos/{owner}/{repo}/labels?per_page=100&page={page}");
            let batch: Vec<serde_json::Value> = serde_json::from_value(self.get(&url).await?)?;
            let done = batch.len() < 100;
            out.extend(batch.iter().map(|l| {
                (
                    l["name"].as_str().unwrap_or("").to_string(),
                    l["description"].as_str().unwrap_or("").to_string(),
                )
            }));
            if done {
                break;
            }
        }
        Ok(out)
    }

    // ─── History (read-only) ───────────────────────────────────

    /// GET a path under `/repos/{owner}/{repo}/` (built by the history tool
    /// from checked inputs). Only ever a GET.
    pub async fn get_repo_path(
        &self,
        owner: &str,
        repo: &str,
        rest: &str,
    ) -> Result<serde_json::Value, Box<dyn std::error::Error + Send + Sync>> {
        let url = format!(
            "{API_BASE}/repos/{owner}/{repo}/{}",
            rest.trim_start_matches('/')
        );
        self.get(&url).await
    }

    /// Hides one of CoderHelm's own comments as outdated, or shows it again
    /// (`common::conversation_io::hide_request`). Only the conversation
    /// layer and the review tidy (`passes::review_tidy`) call it, for
    /// CoderHelm's own comments.
    pub async fn hide_own_comment(
        &self,
        node_id: &str,
        hidden: bool,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let v = self
            .post(
                &format!("{API_BASE}/graphql"),
                &common::conversation_io::hide_request(node_id, hidden),
            )
            .await?;
        match common::conversation_io::graphql_error(&v) {
            Some(e) => Err(e.into()),
            None => Ok(()),
        }
    }

    /// One GraphQL query, refused unless it only reads.
    pub async fn graphql_read(
        &self,
        query: &str,
        variables: serde_json::Value,
    ) -> Result<serde_json::Value, Box<dyn std::error::Error + Send + Sync>> {
        let read = common::live::graphql::check_read_only(query).map_err(|e| e.message)?;
        let v = self
            .post(
                &format!("{API_BASE}/graphql"),
                &serde_json::json!({ "query": read.text, "variables": variables }),
            )
            .await?;
        if let Some(errs) = v["errors"].as_array().filter(|e| !e.is_empty()) {
            let msg: Vec<&str> = errs.iter().filter_map(|e| e["message"].as_str()).collect();
            return Err(msg.join("; ").into());
        }
        Ok(v["data"].clone())
    }

    /// [`Self::graphql_read`] that keeps what GitHub answered beside its
    /// errors: a field the installation's permissions don't cover comes
    /// back null with a `FORBIDDEN` error naming its path, and the rest of
    /// the page is still good. The errors are returned with the data; only
    /// an answer with no data at all is an error.
    pub async fn graphql_read_partial(
        &self,
        query: &str,
        variables: serde_json::Value,
    ) -> Result<(serde_json::Value, Vec<serde_json::Value>), Box<dyn std::error::Error + Send + Sync>>
    {
        let read = common::live::graphql::check_read_only(query).map_err(|e| e.message)?;
        let v = self
            .post(
                &format!("{API_BASE}/graphql"),
                &serde_json::json!({ "query": read.text, "variables": variables }),
            )
            .await?;
        common::pr_record::split_graphql(v).map_err(Into::into)
    }

    // ─── Pull requests ─────────────────────────────────────────

    /// Get a single pull request.
    pub async fn get_pull_request(
        &self,
        owner: &str,
        repo: &str,
        pr_number: u64,
    ) -> Result<serde_json::Value, Box<dyn std::error::Error + Send + Sync>> {
        let url = format!("{API_BASE}/repos/{owner}/{repo}/pulls/{pr_number}");
        self.get(&url).await
    }

    /// Whether `login` can read the repository now (any collaborator
    /// permission from read up), from GitHub's collaborator permission.
    /// False when the login isn't a plain GitHub login or the answer can't
    /// be read: what a person can't be shown to read is left out.
    pub async fn can_read(&self, owner: &str, repo: &str, login: &str) -> bool {
        let valid = !login.is_empty()
            && login.len() <= 39
            && login.chars().all(crate::passes::local_run::is_login_char);
        if !valid {
            return false;
        }
        let url = format!("{API_BASE}/repos/{owner}/{repo}/collaborators/{login}/permission");
        match self.get(&url).await {
            Ok(v) => matches!(
                v["role_name"].as_str().or(v["permission"].as_str()),
                Some("admin" | "maintain" | "write" | "triage" | "read")
            ),
            Err(_) => false,
        }
    }

    /// Whether `login` has write access or higher to the repository, from
    /// GitHub's collaborator permission (the same check the comment commands
    /// make, `common::merge_gate::has_write_access`). False when the login
    /// isn't a plain GitHub login or the answer can't be read.
    pub async fn has_write_access(&self, owner: &str, repo: &str, login: &str) -> bool {
        self.write_access(owner, repo, login)
            .await
            .unwrap_or_else(|e| {
                tracing::info!(owner, repo, login, error = %e, "No permission answer for the commenter");
                false
            })
    }

    /// The same, with an unread answer told apart from a no.
    pub async fn write_access(
        &self,
        owner: &str,
        repo: &str,
        login: &str,
    ) -> Result<bool, Box<dyn std::error::Error + Send + Sync>> {
        let valid = !login.is_empty()
            && login.len() <= 39
            && login.chars().all(crate::passes::local_run::is_login_char);
        if !valid {
            return Ok(false);
        }
        let url = format!("{API_BASE}/repos/{owner}/{repo}/collaborators/{login}/permission");
        match self.get(&url).await {
            Ok(v) => Ok(common::merge_gate::has_write_access(&v)),
            Err(e) if is_not_found(e.as_ref()) => Ok(false),
            Err(e) => Err(e),
        }
    }

    /// Whether an approval by `login` counts: they can write to the
    /// repository. Asked once for each commit, and again right before a merge.
    pub async fn may_approve(
        &self,
        owner: &str,
        repo: &str,
        login: &str,
        sha: &str,
    ) -> Result<bool, Box<dyn std::error::Error + Send + Sync>> {
        let key = format!("{owner}/{repo} {login} {sha}");
        let mut known = self.approvers.lock().await;
        if let Some(may) = known.get(&key) {
            return Ok(*may);
        }
        let may = self.write_access(owner, repo, login).await?;
        known.insert(key, may);
        Ok(may)
    }

    /// The commits on a pull request (first 100).
    pub async fn list_pr_commits(
        &self,
        owner: &str,
        repo: &str,
        pr_number: u64,
    ) -> Result<Vec<serde_json::Value>, Box<dyn std::error::Error + Send + Sync>> {
        let url = format!("{API_BASE}/repos/{owner}/{repo}/pulls/{pr_number}/commits?per_page=100");
        let v = self.get(&url).await?;
        Ok(v.as_array().cloned().unwrap_or_default())
    }

    /// A commit's changed files, every page of them (GitHub lists 300 a
    /// page, up to 3000): each path, the path it was renamed from, its patch.
    pub async fn commit_changes(
        &self,
        owner: &str,
        repo: &str,
        sha: &str,
    ) -> Result<Vec<CommitFile>, Box<dyn std::error::Error + Send + Sync>> {
        let mut out = Vec::new();
        for page in 1..=10u32 {
            let v = self
                .get(&format!(
                    "{API_BASE}/repos/{owner}/{repo}/commits/{sha}?page={page}"
                ))
                .await?;
            let files = v["files"].as_array().cloned().unwrap_or_default();
            let n = files.len();
            out.extend(files.iter().map(|f| CommitFile {
                path: f["filename"].as_str().unwrap_or("").to_string(),
                previous: f["previous_filename"].as_str().map(String::from),
                patch: f["patch"].as_str().unwrap_or("").to_string(),
            }));
            if n < 300 {
                break;
            }
        }
        Ok(out)
    }

    /// An issue (title, body, author), as the issues endpoint returns it.
    pub async fn get_issue(
        &self,
        owner: &str,
        repo: &str,
        issue_number: u64,
    ) -> Result<serde_json::Value, Box<dyn std::error::Error + Send + Sync>> {
        self.get(&format!(
            "{API_BASE}/repos/{owner}/{repo}/issues/{issue_number}"
        ))
        .await
    }

    /// The login of whoever closed a PR, via the issues endpoint (the PR
    /// object doesn't carry `closed_by`). None if open, merged, or unknown.
    pub async fn get_pr_closed_by(
        &self,
        owner: &str,
        repo: &str,
        pr_number: u64,
    ) -> Option<String> {
        let url = format!("{API_BASE}/repos/{owner}/{repo}/issues/{pr_number}");
        let data = self.get(&url).await.ok()?;
        data.get("closed_by")
            .and_then(|v| v.get("login"))
            .and_then(|v| v.as_str())
            .map(|s| s.to_string())
    }

    /// Create a pull request.
    #[allow(clippy::too_many_arguments)]
    pub async fn create_pull_request(
        &self,
        owner: &str,
        repo: &str,
        title: &str,
        body: &str,
        head: &str,
        base: &str,
        draft: bool,
    ) -> Result<serde_json::Value, Box<dyn std::error::Error + Send + Sync>> {
        let url = format!("{API_BASE}/repos/{owner}/{repo}/pulls");
        // No body reaches GitHub naming issue #0 (`passes::outcome`).
        let body = common::description_lint::clean(&crate::passes::outcome::guard_body(body));
        self.post(
            &url,
            &serde_json::json!({
                "title": title,
                "body": body,
                "head": head,
                "base": base,
                "draft": draft,
            }),
        )
        .await
    }

    /// Close an issue as completed (a ticket CoderHelm filed that is no
    /// longer needed).
    pub async fn close_issue(
        &self,
        owner: &str,
        repo: &str,
        issue_number: u64,
    ) -> Result<serde_json::Value, Box<dyn std::error::Error + Send + Sync>> {
        let url = format!("{API_BASE}/repos/{owner}/{repo}/issues/{issue_number}");
        self.patch(
            &url,
            &serde_json::json!({"state": "closed", "state_reason": "completed"}),
        )
        .await
    }

    /// Close a pull request.
    pub async fn close_pull_request(
        &self,
        owner: &str,
        repo: &str,
        pr_number: u64,
    ) -> Result<serde_json::Value, Box<dyn std::error::Error + Send + Sync>> {
        if self.is_kept_pr(owner, repo, pr_number) {
            return Ok(serde_json::Value::Null);
        }
        let url = format!("{API_BASE}/repos/{owner}/{repo}/pulls/{pr_number}");
        self.patch(&url, &serde_json::json!({"state": "closed"}))
            .await
    }

    /// Post a review verdict on a PR. `event` is "APPROVE", "REQUEST_CHANGES",
    /// or "COMMENT". Note: GitHub rejects APPROVE/REQUEST_CHANGES from the same
    /// identity that authored the PR — the reviewer pass falls back to "COMMENT"
    /// in that case so the verdict is still recorded.
    pub async fn create_pr_review(
        &self,
        owner: &str,
        repo: &str,
        pr_number: u64,
        event: &str,
        body: &str,
    ) -> Result<serde_json::Value, Box<dyn std::error::Error + Send + Sync>> {
        if self.is_kept_pr(owner, repo, pr_number) {
            return Ok(serde_json::Value::Null);
        }
        let url = format!("{API_BASE}/repos/{owner}/{repo}/pulls/{pr_number}/reviews");
        self.post(&url, &serde_json::json!({ "event": event, "body": body }))
            .await
    }

    /// Post a review with INLINE line-level comments in a single call. `commit_id`
    /// pins the review to the reviewed head so comments land on the right lines;
    /// each comment anchors to a line (or start_line..line range) that MUST be part
    /// of the diff or GitHub 422s the whole review. Callers should pre-filter to
    /// changed lines and fall back to `create_pr_review` (body-only) on error so a
    /// single bad anchor never drops the verdict.
    #[allow(clippy::too_many_arguments)]
    pub async fn create_pr_review_inline(
        &self,
        owner: &str,
        repo: &str,
        pr_number: u64,
        commit_id: &str,
        event: &str,
        body: &str,
        comments: &[InlineComment],
    ) -> Result<serde_json::Value, Box<dyn std::error::Error + Send + Sync>> {
        if self.is_kept_pr(owner, repo, pr_number) {
            return Ok(serde_json::Value::Null);
        }
        let url = format!("{API_BASE}/repos/{owner}/{repo}/pulls/{pr_number}/reviews");
        let comments_json: Vec<serde_json::Value> = comments
            .iter()
            .map(|c| {
                let mut o = serde_json::json!({
                    "path": c.path,
                    "line": c.line,
                    "side": c.side,
                    "body": c.body,
                });
                if let Some(sl) = c.start_line {
                    if sl < c.line {
                        o["start_line"] = serde_json::json!(sl);
                        o["start_side"] = serde_json::json!(c.side);
                    }
                }
                o
            })
            .collect();
        let mut payload = serde_json::json!({
            "event": event,
            "body": body,
            "comments": comments_json,
        });
        if !commit_id.is_empty() {
            payload["commit_id"] = serde_json::json!(commit_id);
        }
        self.post(&url, &payload).await
    }

    /// Merge a PR, but ONLY if its head still equals `sha` (a blast-radius guard:
    /// a commit pushed after the review moves the head and GitHub returns 409, so
    /// unreviewed code is never merged). A 405 means GitHub refused the merge
    /// (branch protection, required reviews or checks, a conflict); its message
    /// is kept so the caller can show the actual reason. Any other status is a
    /// hard error so the caller never treats a failure as a merge.
    /// `merge_method` is "squash" | "merge" | "rebase".
    ///
    /// `judged_base`: the base tip the gate judged unable to change this
    /// head's build (`passes::base_change::judge`), or `None`. A moved base
    /// merges only when its tip is still exactly that commit.
    ///
    /// `writers`: whose machines wrote some of it. Somebody else approved it.
    #[allow(clippy::too_many_arguments)]
    pub async fn merge_pull_request(
        &self,
        owner: &str,
        repo: &str,
        pr_number: u64,
        sha: &str,
        merge_method: &str,
        judged_base: Option<&str>,
        writers: &[String],
    ) -> Result<MergeOutcome, Box<dyn std::error::Error + Send + Sync>> {
        if self.is_kept_pr(owner, repo, pr_number) {
            return Err(
                "The team's own auto-merge setting merges this pull request, never a round on it."
                    .into(),
            );
        }
        let pr = self.get_pull_request(owner, repo, pr_number).await?;
        // Who can write here is asked again too.
        self.approvers.lock().await.clear();
        // First of all, a person approved what CoderHelm or another app
        // wrote, whoever asks for this merge.
        if crate::passes::review_actions::lacks_person(self, owner, repo, &pr, sha).await? {
            return Ok(MergeOutcome::NeedsPerson);
        }
        if let Some(why) = self.guard_refusal(owner, repo, &pr, sha).await? {
            return Ok(MergeOutcome::NotMergeable(why));
        }
        // The head's checks ran on the base as it was then. When the base
        // has commits the head lacks, those checks never saw the merged
        // result (two pull requests can each pass and break the base
        // together), so nothing is merged until the base is brought in and
        // CI passes on that commit, unless the gate judged that exact base
        // tip unable to change what the head builds (its files, the packages
        // they build with, lockfiles, the toolchain and CI config untouched).
        // GitHub's "branch must be up to date" rule does this only where a
        // repository turned it on, and an admin merge skips it: this holds
        // on every repository CoderHelm merges in. An unreadable comparison
        // is an error, never a merge.
        let base = pr["base"]["ref"]
            .as_str()
            .filter(|b| !b.is_empty())
            .ok_or("the pull request has no base branch")?;
        let (compared, base_tip) = self.compare_status_and_tip(owner, repo, base, sha).await?;
        match common::merge_gate::base_standing(&compared) {
            Some(common::merge_gate::BaseStanding::Current) => {}
            Some(common::merge_gate::BaseStanding::Moved)
                if judged_base.is_some_and(|t| !t.is_empty() && t == base_tip) => {}
            Some(common::merge_gate::BaseStanding::Moved) => {
                return Ok(MergeOutcome::BaseMoved(base.to_string()));
            }
            None => {
                return Err(format!(
                    "could not tell whether {sha} contains `{base}` (compare: {compared:?})"
                )
                .into());
            }
        }
        if crate::passes::review_actions::lacks_somebody_else(self, owner, repo, &pr, sha, writers)
            .await?
        {
            return Ok(MergeOutcome::NeedsPerson);
        }
        let url = format!("{API_BASE}/repos/{owner}/{repo}/pulls/{pr_number}/merge");
        let headers = self.auth_headers().await?;
        let mut req = self.http.put(&url).json(&serde_json::json!({
            "sha": sha,
            "merge_method": merge_method,
        }));
        for (k, v) in headers {
            req = req.header(k, v);
        }
        let resp = self.send_tracked(req).await?;
        let status = resp.status().as_u16();
        if status == 200 {
            return Ok(MergeOutcome::Merged);
        }
        let text = resp.text().await.unwrap_or_default();
        let reason = serde_json::from_str::<serde_json::Value>(&text)
            .ok()
            .and_then(|v| v["message"].as_str().map(str::to_string))
            .unwrap_or_else(|| text.clone());
        match status {
            405 => Ok(MergeOutcome::NotMergeable(reason)),
            409 => Ok(MergeOutcome::HeadMoved(reason)),
            _ => Err(format!("merge failed ({status}): {text}").into()),
        }
    }

    /// The customer details guard holds every merge CoderHelm makes, the
    /// armed auto-merge, a merge queue entry and any other: a failing or
    /// running guard on the head, or none yet on a public repository, and
    /// nothing is merged or queued. A failed read is an error, never a merge.
    async fn guard_refusal(
        &self,
        owner: &str,
        repo: &str,
        pr: &serde_json::Value,
        sha: &str,
    ) -> Result<Option<String>, Box<dyn std::error::Error + Send + Sync>> {
        let public = pr["base"]["repo"]["private"].as_bool() == Some(false);
        let guarded = public && self.customer_guard_checks(owner).await?;
        let runs = self.customer_guard_runs(owner, repo, sha).await?;
        let guard = common::customer_guard::guard_state(&runs);
        let head_age = if guarded && guard == common::customer_guard::GuardState::Missing {
            self.commit_age_secs(owner, repo, sha).await?
        } else {
            None
        };
        Ok(common::customer_guard::merge_refusal(guard, guarded, head_age).map(str::to_string))
    }

    /// Adds a PR to its base branch's merge queue (GraphQL
    /// `enqueuePullRequest`), but ONLY at head `sha` (`expectedHeadOid`:
    /// GitHub refuses a head that moved). The queue then tests the PR merged
    /// with the base and the entries ahead of it, and merges it when those
    /// checks pass. `Queued` when it is in the queue (already, or now); the
    /// customer details guard holds it like any merge. `writers`: as for
    /// [`Self::merge_pull_request`].
    pub async fn enqueue_pull_request(
        &self,
        owner: &str,
        repo: &str,
        pr_number: u64,
        sha: &str,
        writers: &[String],
    ) -> Result<MergeOutcome, Box<dyn std::error::Error + Send + Sync>> {
        if self.is_kept_pr(owner, repo, pr_number) {
            return Err(
                "The team's own auto-merge setting merges this pull request, never a round on it."
                    .into(),
            );
        }
        let pr = self.get_pull_request(owner, repo, pr_number).await?;
        // Who can write here is asked again too.
        self.approvers.lock().await.clear();
        // First of all, a person approved what CoderHelm or another app
        // wrote, whoever asks for this merge.
        if crate::passes::review_actions::lacks_person(self, owner, repo, &pr, sha).await? {
            return Ok(MergeOutcome::NeedsPerson);
        }
        if let Some(why) = self.guard_refusal(owner, repo, &pr, sha).await? {
            return Ok(MergeOutcome::NotMergeable(why));
        }
        if pr["head"]["sha"].as_str() != Some(sha) {
            return Ok(MergeOutcome::HeadMoved(format!(
                "the head is no longer {sha}"
            )));
        }
        let id = pr["node_id"]
            .as_str()
            .filter(|s| !s.is_empty())
            .ok_or("the pull request has no node id")?;
        if crate::passes::review_actions::lacks_somebody_else(self, owner, repo, &pr, sha, writers)
            .await?
        {
            return Ok(MergeOutcome::NeedsPerson);
        }
        let v = self
            .post(
                &format!("{API_BASE}/graphql"),
                &serde_json::json!({
                    "query": "mutation($id:ID!,$sha:GitObjectID!){ enqueuePullRequest(input:{pullRequestId:$id, expectedHeadOid:$sha}){ mergeQueueEntry{ state position } } }",
                    "variables": { "id": id, "sha": sha },
                }),
            )
            .await?;
        Ok(common::merge_standing::enqueue_outcome(&v).into())
    }

    /// Takes a PR (`id`: its node id) out of the merge queue it is in.
    pub async fn dequeue_pull_request(
        &self,
        id: &str,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let v = self
            .post(
                &format!("{API_BASE}/graphql"),
                &serde_json::json!({
                    "query": "mutation($id:ID!){ dequeuePullRequest(input:{id:$id}){ mergeQueueEntry{ state } } }",
                    "variables": { "id": id },
                }),
            )
            .await?;
        match v["errors"].as_array().filter(|e| !e.is_empty()) {
            Some(e) => Err(format!("GitHub didn't take it out of the merge queue: {e:?}").into()),
            None => Ok(()),
        }
    }

    /// The PR's place in its base branch's merge queue, and the reason it
    /// last left it (GraphQL `mergeQueueEntry` and the newest
    /// `RemovedFromMergeQueueEvent`), as GitHub answers it, for
    /// `common::merge_standing::queue_read`. A reason GitHub doesn't answer
    /// reads as unknown; no answer at all is an error.
    pub async fn merge_queue_state(
        &self,
        owner: &str,
        repo: &str,
        pr_number: u64,
    ) -> Result<serde_json::Value, Box<dyn std::error::Error + Send + Sync>> {
        let (data, _errors) = self
            .graphql_read_partial(
                "query($owner:String!,$name:String!,$pr:Int!){ repository(owner:$owner,name:$name){ pullRequest(number:$pr){ id merged headRefOid mergeQueueEntry{ state position headCommit{ oid } } timelineItems(last:1, itemTypes:[REMOVED_FROM_MERGE_QUEUE_EVENT]){ nodes{ ... on RemovedFromMergeQueueEvent{ reason createdAt beforeCommit{ oid } } } } } } }",
                serde_json::json!({ "owner": owner, "name": repo, "pr": pr_number }),
            )
            .await?;
        Ok(data["repository"]["pullRequest"].clone())
    }

    /// Seconds since `sha` was committed (its committer date); None when
    /// GitHub gives no date.
    pub async fn commit_age_secs(
        &self,
        owner: &str,
        repo: &str,
        sha: &str,
    ) -> Result<Option<i64>, Box<dyn std::error::Error + Send + Sync>> {
        let c = self
            .get(&format!("{API_BASE}/repos/{owner}/{repo}/commits/{sha}"))
            .await?;
        Ok(c["commit"]["committer"]["date"]
            .as_str()
            .and_then(|d| chrono::DateTime::parse_from_rfc3339(d).ok())
            .map(|d| chrono::Utc::now().timestamp() - d.timestamp()))
    }

    /// Whether `sha` is a commit CoderHelm's app made (its author or its
    /// committer is the app's bot, `person_lines::is_bot_commit`), for why a merge stays blocked
    /// (`common::own_push::blocked`).
    pub async fn commit_by_app(
        &self,
        owner: &str,
        repo: &str,
        sha: &str,
    ) -> Result<bool, Box<dyn std::error::Error + Send + Sync>> {
        let bot = self.app_bot_login().await?;
        let c = self
            .get(&format!("{API_BASE}/repos/{owner}/{repo}/commits/{sha}"))
            .await?;
        Ok(common::person_lines::is_bot_commit(&c, Some(&bot)))
    }

    /// Whether the customer details guard checks `owner`'s public
    /// repositories on this deployment (`common::customer_guard::checks_repo`).
    pub async fn customer_guard_checks(
        &self,
        owner: &str,
    ) -> Result<bool, Box<dyn std::error::Error + Send + Sync>> {
        if common::public_urls::self_hosted() {
            return Ok(true);
        }
        let app_owner = self.app_owner_login().await?;
        Ok(common::customer_guard::checks_repo(
            false,
            owner,
            Some(&app_owner),
        ))
    }

    /// The account that owns this GitHub App (GitHub's `GET /app`), read
    /// once per process.
    pub async fn app_owner_login(
        &self,
    ) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
        static OWNER: std::sync::Mutex<Option<String>> = std::sync::Mutex::new(None);
        if let Some(o) = OWNER.lock().ok().and_then(|g| g.clone()) {
            return Ok(o);
        }
        if common::hybrid::client::github_via_broker(&self.private_key) {
            // CoderHelm's app through the broker is a self-hosted install,
            // which never asks (`customer_guard_checks`).
            return Err("the app's owner is not known through the broker".into());
        }
        let resp = self.get_app().await?;
        let owner = resp["owner"]["login"]
            .as_str()
            .filter(|o| !o.is_empty())
            .ok_or("Missing owner in GET /app response")?
            .to_string();
        if let Ok(mut g) = OWNER.lock() {
            *g = Some(owner.clone());
        }
        Ok(owner)
    }

    /// The customer details guard's check runs on `sha`, every one of them
    /// (`common::customer_guard::guard_state` takes the newest).
    pub async fn customer_guard_runs(
        &self,
        owner: &str,
        repo: &str,
        sha: &str,
    ) -> Result<Vec<serde_json::Value>, Box<dyn std::error::Error + Send + Sync>> {
        let name = common::customer_guard::CHECK_NAME.replace(' ', "%20");
        let url = format!(
            "{API_BASE}/repos/{owner}/{repo}/commits/{sha}/check-runs?check_name={name}&filter=all&per_page=100"
        );
        let v = self.get(&url).await?;
        Ok(v["check_runs"].as_array().cloned().unwrap_or_default())
    }

    /// Every commit of a pull request, oldest first (GitHub lists up to 250).
    pub async fn list_pr_commits_all(
        &self,
        owner: &str,
        repo: &str,
        pr_number: u64,
    ) -> Result<Vec<serde_json::Value>, Box<dyn std::error::Error + Send + Sync>> {
        let v = self
            .get_pages(
                &format!("{API_BASE}/repos/{owner}/{repo}/pulls/{pr_number}/commits"),
                3,
            )
            .await?;
        Ok(v.as_array().cloned().unwrap_or_default())
    }

    /// Every file a pull request changes, as GitHub lists them (its path,
    /// status and patch; up to 3000).
    pub async fn list_pull_files_all(
        &self,
        owner: &str,
        repo: &str,
        pr_number: u64,
    ) -> Result<Vec<serde_json::Value>, Box<dyn std::error::Error + Send + Sync>> {
        let v = self
            .get_pages(
                &format!("{API_BASE}/repos/{owner}/{repo}/pulls/{pr_number}/files"),
                30,
            )
            .await?;
        Ok(v.as_array().cloned().unwrap_or_default())
    }

    /// List open PRs for a repo (newest first), used by the review-reminder sweep.
    pub async fn list_open_pulls(
        &self,
        owner: &str,
        repo: &str,
    ) -> Result<serde_json::Value, Box<dyn std::error::Error + Send + Sync>> {
        let url = format!(
            "{API_BASE}/repos/{owner}/{repo}/pulls?state=open&sort=created&direction=desc&per_page=100"
        );
        self.get(&url).await
    }

    /// Every open PR of a repo, oldest first, up to `max_pages` pages of 100
    /// (the stale PR cleanup reads them all, a page at a time).
    pub async fn list_open_pulls_all(
        &self,
        owner: &str,
        repo: &str,
        max_pages: u32,
    ) -> Result<Vec<serde_json::Value>, Box<dyn std::error::Error + Send + Sync>> {
        let mut out = Vec::new();
        for page in 1..=max_pages {
            let url = format!(
                "{API_BASE}/repos/{owner}/{repo}/pulls?state=open&sort=created&direction=asc&per_page=100&page={page}"
            );
            let batch = match self.get(&url).await? {
                serde_json::Value::Array(b) => b,
                other => return Err(format!("expected a JSON array, got {other}").into()),
            };
            let done = batch.len() < 100;
            out.extend(batch);
            if done {
                break;
            }
        }
        Ok(out)
    }

    /// The files an open PR changes, as (path, patch), first 100.
    pub async fn list_pull_files(
        &self,
        owner: &str,
        repo: &str,
        number: u64,
    ) -> Result<Vec<(String, String)>, Box<dyn std::error::Error + Send + Sync>> {
        let url = format!("{API_BASE}/repos/{owner}/{repo}/pulls/{number}/files?per_page=100");
        let v = self.get(&url).await?;
        Ok(v.as_array()
            .into_iter()
            .flatten()
            .filter_map(|f| {
                Some((
                    f["filename"].as_str()?.to_string(),
                    f["patch"].as_str().unwrap_or("").to_string(),
                ))
            })
            .collect())
    }

    /// Every submitted review on a PR, oldest first (the two-key auto-merge
    /// gate reads approvals and dismissals from it). All pages: GitHub lists
    /// reviews chronologically, so on a busy PR the newest ones sit past the
    /// first page.
    pub async fn list_pr_reviews(
        &self,
        owner: &str,
        repo: &str,
        pr_number: u64,
    ) -> Result<serde_json::Value, Box<dyn std::error::Error + Send + Sync>> {
        self.get_pages(
            &format!("{API_BASE}/repos/{owner}/{repo}/pulls/{pr_number}/reviews"),
            10,
        )
        .await
    }

    /// The issue/PR timeline (labels, draft changes, reviews, ...), oldest first.
    pub async fn list_issue_timeline(
        &self,
        owner: &str,
        repo: &str,
        issue_number: u64,
    ) -> Result<serde_json::Value, Box<dyn std::error::Error + Send + Sync>> {
        self.get_pages(
            &format!("{API_BASE}/repos/{owner}/{repo}/issues/{issue_number}/timeline"),
            10,
        )
        .await
    }

    /// The issue/PR events (closed, reopened, merged, ...), oldest first: a
    /// `closed` event carries who closed it (`actor`) and when.
    pub async fn list_issue_events(
        &self,
        owner: &str,
        repo: &str,
        issue_number: u64,
    ) -> Result<serde_json::Value, Box<dyn std::error::Error + Send + Sync>> {
        self.get_pages(
            &format!("{API_BASE}/repos/{owner}/{repo}/issues/{issue_number}/events"),
            5,
        )
        .await
    }

    /// GET a list endpoint page by page (100 per page) and concatenate the
    /// arrays, up to `max_pages`. Stops at the first short page.
    async fn get_pages(
        &self,
        base_url: &str,
        max_pages: u32,
    ) -> Result<serde_json::Value, Box<dyn std::error::Error + Send + Sync>> {
        let mut items: Vec<serde_json::Value> = Vec::new();
        for page in 1..=max_pages {
            let batch = match self
                .get(&format!("{base_url}?per_page=100&page={page}"))
                .await?
            {
                serde_json::Value::Array(b) => b,
                other => return Err(format!("expected a JSON array, got {other}").into()),
            };
            let done = batch.len() < 100;
            items.extend(batch);
            if done {
                break;
            }
        }
        Ok(serde_json::Value::Array(items))
    }

    /// Rewrites the body of a submitted review (CoderHelm rewrites only its
    /// own superseded reviews, through the conversation layer).
    pub async fn update_review_body(
        &self,
        owner: &str,
        repo: &str,
        pr_number: u64,
        review_id: u64,
        body: &str,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let url = format!("{API_BASE}/repos/{owner}/{repo}/pulls/{pr_number}/reviews/{review_id}");
        let headers = self.auth_headers().await?;
        self.refill_for(&url).await;
        let mut req = self.http.put(&url).json(&public_payload(
            self.installation_id,
            &url,
            &serde_json::json!({ "body": body }),
        ));
        for (k, v) in headers {
            req = req.header(k, v);
        }
        ok_or_body(self.send_tracked(req).await?).await?;
        Ok(())
    }

    /// Every review thread on a PR with its comments' authors, review ids
    /// and whether each is hidden (what superseding CoderHelm's earlier
    /// reviews reads). Raw GraphQL nodes, oldest comment first.
    pub async fn list_review_threads_detail(
        &self,
        owner: &str,
        repo: &str,
        pr_number: u64,
    ) -> Result<Vec<serde_json::Value>, Box<dyn std::error::Error + Send + Sync>> {
        let mut out = Vec::new();
        let mut cursor: Option<String> = None;
        for _ in 0..10 {
            let data = self
                .graphql_read(
                    "query($owner:String!,$name:String!,$pr:Int!,$after:String){ repository(owner:$owner,name:$name){ pullRequest(number:$pr){ reviewThreads(first:100, after:$after){ pageInfo{ hasNextPage endCursor } nodes{ id isResolved isOutdated line originalLine path comments(first:50){ nodes{ id url isMinimized body author{ login __typename } pullRequestReview{ databaseId } } } } } } } }",
                    serde_json::json!({ "owner": owner, "name": repo, "pr": pr_number, "after": cursor }),
                )
                .await?;
            let threads = &data["repository"]["pullRequest"]["reviewThreads"];
            out.extend(threads["nodes"].as_array().cloned().unwrap_or_default());
            if !threads["pageInfo"]["hasNextPage"]
                .as_bool()
                .unwrap_or(false)
            {
                break;
            }
            cursor = threads["pageInfo"]["endCursor"].as_str().map(String::from);
        }
        Ok(out)
    }

    /// Every submitted review on a PR with whether it is hidden (REST's
    /// review list doesn't say). Raw GraphQL nodes: `databaseId`,
    /// `isMinimized`.
    pub async fn list_review_minimized(
        &self,
        owner: &str,
        repo: &str,
        pr_number: u64,
    ) -> Result<Vec<serde_json::Value>, Box<dyn std::error::Error + Send + Sync>> {
        let mut out = Vec::new();
        let mut cursor: Option<String> = None;
        for _ in 0..10 {
            let data = self
                .graphql_read(
                    common::conversation_io::REVIEWS_MINIMIZED_QUERY,
                    serde_json::json!({ "owner": owner, "name": repo, "pr": pr_number, "after": cursor }),
                )
                .await?;
            let reviews = &data["repository"]["pullRequest"]["reviews"];
            out.extend(reviews["nodes"].as_array().cloned().unwrap_or_default());
            if !reviews["pageInfo"]["hasNextPage"]
                .as_bool()
                .unwrap_or(false)
            {
                break;
            }
            cursor = reviews["pageInfo"]["endCursor"].as_str().map(String::from);
        }
        Ok(out)
    }

    /// Dismiss a review on a PR (CoderHelm dismisses only its own stale
    /// "changes requested" reviews). A repo may restrict who can dismiss.
    pub async fn dismiss_review(
        &self,
        owner: &str,
        repo: &str,
        pr_number: u64,
        review_id: u64,
        message: &str,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        if self.is_kept_pr(owner, repo, pr_number) {
            return Ok(());
        }
        let url = format!(
            "{API_BASE}/repos/{owner}/{repo}/pulls/{pr_number}/reviews/{review_id}/dismissals"
        );
        let headers = self.auth_headers().await?;
        self.refill_for(&url).await;
        let mut req = self.http.put(&url).json(&public_payload(
            self.installation_id,
            &url,
            &serde_json::json!({
                "message": message,
                "event": "DISMISS",
            }),
        ));
        for (k, v) in headers {
            req = req.header(k, v);
        }
        ok_or_body(self.send_tracked(req).await?).await?;
        Ok(())
    }

    /// Replaces the body of a review already posted (no new notification).
    pub async fn update_pr_review(
        &self,
        owner: &str,
        repo: &str,
        pr_number: u64,
        review_id: u64,
        body: &str,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let url = format!("{API_BASE}/repos/{owner}/{repo}/pulls/{pr_number}/reviews/{review_id}");
        let headers = self.auth_headers().await?;
        self.refill_for(&url).await;
        let mut req = self.http.put(&url).json(&bounded_payload(&public_payload(
            self.installation_id,
            &url,
            &serde_json::json!({ "body": body }),
        )));
        for (k, v) in headers {
            req = req.header(k, v);
        }
        ok_or_body(self.send_tracked(req).await?).await?;
        Ok(())
    }

    /// List tags on a repo (used to compute the next semver release tag).
    pub async fn list_tags(
        &self,
        owner: &str,
        repo: &str,
    ) -> Result<serde_json::Value, Box<dyn std::error::Error + Send + Sync>> {
        let url = format!("{API_BASE}/repos/{owner}/{repo}/tags?per_page=100");
        self.get(&url).await
    }

    /// Commits in `base...head` (oldest first), up to `max` (GitHub caps a
    /// compare page at 250; we page with per_page=100).
    pub async fn compare_commits(
        &self,
        owner: &str,
        repo: &str,
        base: &str,
        head: &str,
        max: usize,
    ) -> Result<Vec<serde_json::Value>, Box<dyn std::error::Error + Send + Sync>> {
        let mut out = Vec::new();
        for page in 1..=10u32 {
            let url = format!(
                "{API_BASE}/repos/{owner}/{repo}/compare/{base}...{head}?per_page=100&page={page}"
            );
            let data = self.get(&url).await?;
            let batch = data["commits"].as_array().cloned().unwrap_or_default();
            let done = batch.len() < 100;
            out.extend(batch);
            if done || out.len() >= max {
                break;
            }
        }
        out.truncate(max);
        Ok(out)
    }

    /// GitHub's comparison status of `head` against `base`: "ahead", "behind",
    /// "identical" or "diverged". `head` contains `base` when "ahead"/"identical".
    pub async fn compare_status(
        &self,
        owner: &str,
        repo: &str,
        base: &str,
        head: &str,
    ) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
        Ok(self
            .compare_status_and_tip(owner, repo, base, head)
            .await?
            .0)
    }

    /// [`Self::compare_status`] and the commit `base` stood at for that
    /// comparison (`base_commit.sha`; empty when GitHub doesn't say).
    pub async fn compare_status_and_tip(
        &self,
        owner: &str,
        repo: &str,
        base: &str,
        head: &str,
    ) -> Result<(String, String), Box<dyn std::error::Error + Send + Sync>> {
        let url = format!("{API_BASE}/repos/{owner}/{repo}/compare/{base}...{head}?per_page=1");
        let v = self.get(&url).await?;
        let text = |p: &str| {
            v.pointer(p)
                .and_then(|s| s.as_str())
                .unwrap_or("")
                .to_string()
        };
        Ok((text("/status"), text("/base_commit/sha")))
    }

    /// Recent commits on `sha` (newest first) — used when there is no previous
    /// release tag to compare against.
    pub async fn recent_commits(
        &self,
        owner: &str,
        repo: &str,
        sha: &str,
        max: usize,
    ) -> Result<Vec<serde_json::Value>, Box<dyn std::error::Error + Send + Sync>> {
        let url = format!(
            "{API_BASE}/repos/{owner}/{repo}/commits?sha={sha}&per_page={}",
            max.min(100)
        );
        Ok(self
            .get(&url)
            .await?
            .as_array()
            .cloned()
            .unwrap_or_default())
    }

    /// Pull requests associated with a commit (the PR that merged it).
    pub async fn pulls_for_commit(
        &self,
        owner: &str,
        repo: &str,
        sha: &str,
    ) -> Result<Vec<serde_json::Value>, Box<dyn std::error::Error + Send + Sync>> {
        let url = format!("{API_BASE}/repos/{owner}/{repo}/commits/{sha}/pulls?per_page=10");
        Ok(self
            .get(&url)
            .await?
            .as_array()
            .cloned()
            .unwrap_or_default())
    }

    /// The GitHub Release for `tag`, if one exists (any error → None).
    pub async fn get_release_by_tag(
        &self,
        owner: &str,
        repo: &str,
        tag: &str,
    ) -> Option<serde_json::Value> {
        let url = format!("{API_BASE}/repos/{owner}/{repo}/releases/tags/{tag}");
        self.get(&url).await.ok()
    }

    /// Create a GitHub Release for an existing tag, as a draft when `draft`.
    pub async fn create_release(
        &self,
        owner: &str,
        repo: &str,
        tag: &str,
        name: &str,
        body: &str,
        draft: bool,
    ) -> Result<serde_json::Value, Box<dyn std::error::Error + Send + Sync>> {
        let url = format!("{API_BASE}/repos/{owner}/{repo}/releases");
        self.post(
            &url,
            &serde_json::json!({
                "tag_name": tag,
                // A release title is public text too; `name` isn't scrubbed
                // by key (labels and check names share it).
                "name": common::outbound_text::scrub(name),
                "body": body,
                "draft": draft,
                "prerelease": false,
            }),
        )
        .await
    }

    /// One release by id (drafts included, which the by-tag read never
    /// returns). `Ok(None)` when it no longer exists.
    pub async fn get_release(
        &self,
        owner: &str,
        repo: &str,
        id: u64,
    ) -> Result<Option<serde_json::Value>, Box<dyn std::error::Error + Send + Sync>> {
        match self
            .get(&format!("{API_BASE}/repos/{owner}/{repo}/releases/{id}"))
            .await
        {
            Ok(v) => Ok(Some(v)),
            Err(e) if is_not_found(&*e) => Ok(None),
            Err(e) => Err(e),
        }
    }

    /// Change a release's fields (`body`, `draft`, ...).
    pub async fn update_release(
        &self,
        owner: &str,
        repo: &str,
        id: u64,
        fields: &serde_json::Value,
    ) -> Result<serde_json::Value, Box<dyn std::error::Error + Send + Sync>> {
        self.patch(
            &format!("{API_BASE}/repos/{owner}/{repo}/releases/{id}"),
            fields,
        )
        .await
    }

    /// Whether the repository has immutable releases turned on. `None` when
    /// GitHub doesn't say (no permission, an error): the caller then goes
    /// by each release's own `immutable` field.
    pub async fn immutable_releases(&self, owner: &str, repo: &str) -> Option<bool> {
        match self
            .get_status(&format!("/repos/{owner}/{repo}/immutable-releases"))
            .await
        {
            Ok((200, v)) => v["enabled"].as_bool(),
            // GitHub answers 404 for a repository with them off.
            Ok((404, _)) => Some(false),
            _ => None,
        }
    }

    /// Workflow runs on a ref (a tag's runs carry the tag as `head_branch`,
    /// whatever started them), newest first.
    pub async fn list_runs_for_ref(
        &self,
        owner: &str,
        repo: &str,
        git_ref: &str,
    ) -> Result<Vec<serde_json::Value>, Box<dyn std::error::Error + Send + Sync>> {
        let url = format!(
            "{API_BASE}/repos/{owner}/{repo}/actions/runs?branch={}&per_page=50",
            urlencoding::encode(git_ref)
        );
        Ok(self.get(&url).await?["workflow_runs"]
            .as_array()
            .cloned()
            .unwrap_or_default())
    }

    /// The latest finished runs of one workflow (by file name), any ref.
    pub async fn finished_workflow_runs(
        &self,
        owner: &str,
        repo: &str,
        workflow_file: &str,
    ) -> Result<Vec<serde_json::Value>, Box<dyn std::error::Error + Send + Sync>> {
        let url = format!(
            "{API_BASE}/repos/{owner}/{repo}/actions/workflows/{}/runs?status=completed&per_page=10",
            urlencoding::encode(workflow_file)
        );
        Ok(self.get(&url).await?["workflow_runs"]
            .as_array()
            .cloned()
            .unwrap_or_default())
    }

    /// Create an ANNOTATED tag pointing at `sha` (a release tag after an
    /// approved merge): first the tag OBJECT (tagger + message — what `git
    /// cat-file -t` reports as `tag`), then the ref pointing at that object.
    /// Lightweight tags (a bare ref at the commit) break org release
    /// conventions and some tag-triggered deploy setups, so we never cut them.
    /// Idempotency is the caller's job — GitHub 422s on a ref that already
    /// exists.
    pub async fn create_tag_ref(
        &self,
        owner: &str,
        repo: &str,
        tag: &str,
        sha: &str,
    ) -> Result<serde_json::Value, Box<dyn std::error::Error + Send + Sync>> {
        let obj_url = format!("{API_BASE}/repos/{owner}/{repo}/git/tags");
        let tag_obj = self
            .post(
                &obj_url,
                &serde_json::json!({
                    "tag": tag,
                    "message": format!("Release {tag}\n\nCut automatically by CoderHelm after an approved merge."),
                    "object": sha,
                    "type": "commit",
                    "tagger": {
                        "name": "coderhelm[bot]",
                        "email": "coderhelm[bot]@users.noreply.github.com",
                        "date": chrono::Utc::now().to_rfc3339(),
                    }
                }),
            )
            .await?;
        let obj_sha = tag_obj["sha"]
            .as_str()
            .ok_or("Missing sha in tag object response")?;
        let url = format!("{API_BASE}/repos/{owner}/{repo}/git/refs");
        self.post(
            &url,
            &serde_json::json!({ "ref": format!("refs/tags/{tag}"), "sha": obj_sha }),
        )
        .await
    }

    /// Mark a draft PR as ready for review using the GraphQL API.
    /// The REST `PATCH {"draft": false}` does NOT work — GitHub requires the
    /// `markPullRequestAsReady` GraphQL mutation.
    pub async fn mark_pr_ready(
        &self,
        node_id: &str,
    ) -> Result<serde_json::Value, Box<dyn std::error::Error + Send + Sync>> {
        // By node id, so any pull request: a kept round changes no draft state.
        if self.kept.is_some() {
            return Ok(serde_json::Value::Null);
        }
        let query = serde_json::json!({
            "query": "mutation($id: ID!) { markPullRequestReadyForReview(input: { pullRequestId: $id }) { pullRequest { isDraft } } }",
            "variables": { "id": node_id }
        });
        let url = "https://api.github.com/graphql";
        let resp = self.post(url, &query).await?;
        if let Some(errors) = resp.get("errors") {
            return Err(format!("GraphQL errors: {}", errors).into());
        }
        Ok(resp)
    }

    /// Put a pull request back to draft (GraphQL only, like marking ready).
    /// The pull request stays open and its branch is untouched.
    pub async fn convert_pr_to_draft(
        &self,
        node_id: &str,
    ) -> Result<serde_json::Value, Box<dyn std::error::Error + Send + Sync>> {
        // By node id, so any pull request: a kept round changes no draft state.
        if self.kept.is_some() {
            return Ok(serde_json::Value::Null);
        }
        let query = serde_json::json!({
            "query": "mutation($id: ID!) { convertPullRequestToDraft(input: { pullRequestId: $id }) { pullRequest { isDraft } } }",
            "variables": { "id": node_id }
        });
        let resp = self.post("https://api.github.com/graphql", &query).await?;
        if let Some(errors) = resp.get("errors") {
            return Err(format!("GraphQL errors: {}", errors).into());
        }
        Ok(resp)
    }

    /// Conversation comments on an issue or PR, oldest first.
    pub async fn list_issue_comments(
        &self,
        owner: &str,
        repo: &str,
        issue_number: u64,
    ) -> Result<Vec<serde_json::Value>, Box<dyn std::error::Error + Send + Sync>> {
        let mut comments: Vec<serde_json::Value> = Vec::new();
        for page in 1..=5u32 {
            let url = format!(
                "{API_BASE}/repos/{owner}/{repo}/issues/{issue_number}/comments?per_page=100&page={page}"
            );
            let data = self.get(&url).await?;
            let batch: Vec<serde_json::Value> = serde_json::from_value(data)?;
            let done = batch.len() < 100;
            comments.extend(batch);
            if done {
                break;
            }
        }
        Ok(comments)
    }

    /// Get review comments on a PR.
    pub async fn get_review_comments(
        &self,
        owner: &str,
        repo: &str,
        pr_number: u64,
    ) -> Result<Vec<serde_json::Value>, Box<dyn std::error::Error + Send + Sync>> {
        // Paginate: GitHub's default page size is 30, and the bot's own
        // replies count toward it — an active PR blows past one page fast,
        // making newer reviewer comments invisible and already-answered
        // ones look unanswered.
        let mut comments: Vec<serde_json::Value> = Vec::new();
        for page in 1..=5u32 {
            let url = format!(
                "{API_BASE}/repos/{owner}/{repo}/pulls/{pr_number}/comments?per_page=100&page={page}"
            );
            let data = self.get(&url).await?;
            let batch: Vec<serde_json::Value> = serde_json::from_value(data)?;
            let done = batch.len() < 100;
            comments.extend(batch);
            if done {
                break;
            }
        }
        Ok(comments)
    }

    /// Reply to a review comment thread.
    pub async fn reply_to_review_comment(
        &self,
        owner: &str,
        repo: &str,
        pr_number: u64,
        comment_id: u64,
        body: &str,
    ) -> Result<serde_json::Value, Box<dyn std::error::Error + Send + Sync>> {
        let url = format!(
            "{API_BASE}/repos/{owner}/{repo}/pulls/{pr_number}/comments/{comment_id}/replies"
        );
        self.post(&url, &serde_json::json!({"body": body})).await
    }

    /// Resolve a PR review thread by its GraphQL node ID.
    pub async fn resolve_review_thread(
        &self,
        thread_id: &str,
    ) -> Result<serde_json::Value, Box<dyn std::error::Error + Send + Sync>> {
        let query = serde_json::json!({
            "query": "mutation($id: ID!) { resolveReviewThread(input: { threadId: $id }) { thread { isResolved } } }",
            "variables": { "id": thread_id }
        });
        let resp = self.post("https://api.github.com/graphql", &query).await?;
        // GraphQL reports failures in-band with HTTP 200.
        if let Some(errors) = resp.get("errors") {
            return Err(format!("GraphQL errors: {errors}").into());
        }
        Ok(resp)
    }

    /// CoderHelm's own inline review threads on a PR (the thread's first comment
    /// was written by the bot), open and resolved, each with the replies under it.
    pub async fn list_bot_review_threads(
        &self,
        owner: &str,
        repo: &str,
        pr_number: u64,
    ) -> Result<Vec<BotReviewThread>, Box<dyn std::error::Error + Send + Sync>> {
        let mut out = Vec::new();
        let mut cursor: Option<String> = None;
        for _ in 0..10 {
            let query = serde_json::json!({
                "query": "query($owner:String!,$name:String!,$pr:Int!,$after:String){ repository(owner:$owner,name:$name){ pullRequest(number:$pr){ reviewThreads(first:100, after:$after){ pageInfo{ hasNextPage endCursor } nodes{ id isResolved isOutdated path line originalLine resolvedBy{ login } comments(first:30){ nodes{ databaseId author{ login } body } } } } } } }",
                "variables": { "owner": owner, "name": repo, "pr": pr_number, "after": cursor }
            });
            let resp = self.post("https://api.github.com/graphql", &query).await?;
            if let Some(errors) = resp.get("errors") {
                return Err(format!("GraphQL errors: {errors}").into());
            }
            let threads = &resp["data"]["repository"]["pullRequest"]["reviewThreads"];
            for t in threads["nodes"].as_array().into_iter().flatten() {
                let comments = t["comments"]["nodes"]
                    .as_array()
                    .cloned()
                    .unwrap_or_default();
                let Some(first) = comments.first() else {
                    continue;
                };
                let login =
                    |c: &serde_json::Value| c["author"]["login"].as_str().unwrap_or("").to_string();
                if !login(first).contains("coderhelm") {
                    continue;
                }
                let resolved = t["isResolved"].as_bool().unwrap_or(false);
                let resolved_by = t["resolvedBy"]["login"].as_str().unwrap_or("");
                out.push(BotReviewThread {
                    root_id: first["databaseId"].as_u64().unwrap_or(0),
                    replies: comments[1..]
                        .iter()
                        .map(|c| ThreadReply {
                            by_bot: login(c).contains("coderhelm"),
                            author: login(c),
                            body: c["body"].as_str().unwrap_or("").to_string(),
                        })
                        .collect(),
                    resolved,
                    resolved_by_person: resolved && !resolved_by.contains("coderhelm"),
                    id: t["id"].as_str().unwrap_or("").to_string(),
                    path: t["path"].as_str().unwrap_or("").to_string(),
                    line: t["line"]
                        .as_u64()
                        .or_else(|| t["originalLine"].as_u64())
                        .unwrap_or(0),
                    outdated: t["isOutdated"].as_bool().unwrap_or(false),
                    body: first["body"].as_str().unwrap_or("").to_string(),
                });
            }
            if !threads["pageInfo"]["hasNextPage"]
                .as_bool()
                .unwrap_or(false)
            {
                break;
            }
            cursor = threads["pageInfo"]["endCursor"].as_str().map(String::from);
        }
        Ok(out)
    }

    /// Get review thread IDs for specific comment node IDs.
    /// Queries the PR's review threads, builds a comment→thread map,
    /// and returns only entries matching the given comment_node_ids.
    pub async fn get_review_thread_ids(
        &self,
        owner: &str,
        repo: &str,
        pr_number: u64,
        comment_node_ids: &[&str],
    ) -> Result<std::collections::HashMap<String, String>, Box<dyn std::error::Error + Send + Sync>>
    {
        let wanted: std::collections::HashSet<&str> = comment_node_ids.iter().copied().collect();
        let mut map = std::collections::HashMap::new();
        let mut cursor: Option<String> = None;

        loop {
            let after = cursor
                .as_deref()
                .map(|c| format!(", after: \"{}\"", c))
                .unwrap_or_default();
            let query_str = format!(
                r#"query {{ repository(owner: "{owner}", name: "{repo}") {{ pullRequest(number: {pr_number}) {{ reviewThreads(first: 50{after}) {{ pageInfo {{ hasNextPage endCursor }} nodes {{ id comments(first: 10) {{ nodes {{ id }} }} }} }} }} }} }}"#,
            );
            let resp = self
                .post(
                    "https://api.github.com/graphql",
                    &serde_json::json!({"query": query_str}),
                )
                .await?;

            let threads = resp
                .pointer("/data/repository/pullRequest/reviewThreads/nodes")
                .and_then(|v| v.as_array());

            if let Some(nodes) = threads {
                for thread in nodes {
                    let thread_id = thread["id"].as_str().unwrap_or("");
                    if let Some(comments) =
                        thread.pointer("/comments/nodes").and_then(|v| v.as_array())
                    {
                        for comment in comments {
                            if let Some(cid) = comment["id"].as_str() {
                                if wanted.contains(cid) {
                                    map.insert(cid.to_string(), thread_id.to_string());
                                }
                            }
                        }
                    }
                }
            }

            let has_next = resp
                .pointer("/data/repository/pullRequest/reviewThreads/pageInfo/hasNextPage")
                .and_then(|v| v.as_bool())
                .unwrap_or(false);
            if has_next {
                cursor = resp
                    .pointer("/data/repository/pullRequest/reviewThreads/pageInfo/endCursor")
                    .and_then(|v| v.as_str())
                    .map(|s| s.to_string());
            } else {
                break;
            }
        }

        Ok(map)
    }

    // ─── Check runs ─────────────────────────────────────────────

    /// One check run's annotations, as (path, title, message).
    pub async fn check_run_annotation_list(
        &self,
        owner: &str,
        repo: &str,
        check_run_id: u64,
    ) -> Result<Vec<(String, String, String)>, Box<dyn std::error::Error + Send + Sync>> {
        let v = self
            .get(&format!(
                "{API_BASE}/repos/{owner}/{repo}/check-runs/{check_run_id}/annotations?per_page=50"
            ))
            .await?;
        Ok(v.as_array()
            .into_iter()
            .flatten()
            .map(|a| {
                let t = |k: &str| a[k].as_str().unwrap_or("").to_string();
                (t("path"), t("title"), t("message"))
            })
            .collect())
    }

    /// Download check run / action job logs.
    pub async fn get_check_run_logs(
        &self,
        owner: &str,
        repo: &str,
        job_id: u64,
    ) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
        let url = format!("{API_BASE}/repos/{owner}/{repo}/actions/jobs/{job_id}/logs");
        let headers = self.auth_headers().await?;
        let mut req = self.http.get(&url);
        for (k, v) in headers {
            req = req.header(k, v);
        }
        let resp = self.send_tracked(req).await?.error_for_status()?;
        Ok(resp.text().await?)
    }

    /// The failing jobs' logs of a workflow run's newest attempt, each headed
    /// by its job and the step that failed, after a line naming jobs that
    /// failed on an earlier attempt and passed when re-run (flaky). An error
    /// when the run's jobs can't be read; without the Actions permission the
    /// error is [`actions_unreadable`]'s sentence, and no request is made
    /// once that is known.
    pub async fn get_workflow_run_logs(
        &self,
        owner: &str,
        repo: &str,
        run_id: u64,
    ) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
        let path =
            format!("/repos/{owner}/{repo}/actions/runs/{run_id}/jobs?filter=all&per_page=100");
        let Some(listing) = self.get_granted("actions", &path).await? else {
            return Err(actions_unreadable().into());
        };
        let jobs = common::actions_jobs::read(&listing);
        let mut out = String::new();
        if let Some(line) = common::actions_jobs::flaky_line(&jobs) {
            out.push_str(&line);
            out.push_str("\n\n");
        }
        if jobs.failed.is_empty() {
            out.push_str("(no failed jobs found)");
            return Ok(out);
        }
        for (n, job) in jobs.failed.iter().take(3).enumerate() {
            if n > 0 {
                out.push_str("\n---\n");
            }
            out.push_str(&common::actions_jobs::log_header(job));
            out.push('\n');
            match self.get_check_run_logs(owner, repo, job.id).await {
                Ok(log) => out.push_str(&log),
                Err(e) => out.push_str(&format!("(failed to download job {} logs: {e})\n", job.id)),
            }
        }
        Ok(out)
    }

    /// List check runs for a git ref (branch name or SHA), but for
    /// CoderHelm's own UI proof while it waits for them
    /// (`common::ui_proof::without_waiting`).
    pub async fn list_check_runs_for_ref(
        &self,
        owner: &str,
        repo: &str,
        git_ref: &str,
    ) -> Result<serde_json::Value, Box<dyn std::error::Error + Send + Sync>> {
        let all = self.list_every_check_run(owner, repo, git_ref).await?;
        Ok(common::ui_proof::without_waiting(all))
    }

    /// The same with CoderHelm's own UI proof while it waits, for the merge
    /// gate: a proof the repository requires is waited for.
    pub async fn list_every_check_run(
        &self,
        owner: &str,
        repo: &str,
        git_ref: &str,
    ) -> Result<serde_json::Value, Box<dyn std::error::Error + Send + Sync>> {
        let url =
            format!("{API_BASE}/repos/{owner}/{repo}/commits/{git_ref}/check-runs?per_page=100");
        let mut all = self.get(&url).await?;
        // GitHub lists 100 at a time, and at most 1,000.
        for page in 2..=10 {
            let listed = all["check_runs"].as_array().map_or(0, Vec::len);
            if listed < (page - 1) * 100 {
                break;
            }
            let mut more = self.get(&format!("{url}&page={page}")).await?;
            let more = more["check_runs"].as_array_mut().map(std::mem::take);
            let more = more.ok_or("GitHub's list of checks couldn't be read")?;
            if let Some(runs) = all["check_runs"].as_array_mut() {
                runs.extend(more);
            }
        }
        Ok(all)
    }

    /// The check runs named `name` on commit `head`.
    pub async fn list_named_checks(
        &self,
        owner: &str,
        repo: &str,
        head: &str,
        name: &str,
    ) -> Result<serde_json::Value, Box<dyn std::error::Error + Send + Sync>> {
        let name = urlencoding::encode(name);
        self.get(&format!(
            "{API_BASE}/repos/{owner}/{repo}/commits/{head}/check-runs?check_name={name}&per_page=100"
        ))
        .await
    }

    /// Create a check run on `head_sha` (needs the app's checks:write
    /// permission; without it GitHub answers 403, see `common::review_check::is_refusal`).
    /// `body` is the API's request body; returns the new check run's id.
    pub async fn create_check_run(
        &self,
        owner: &str,
        repo: &str,
        body: &serde_json::Value,
    ) -> Result<u64, Box<dyn std::error::Error + Send + Sync>> {
        let url = format!("{API_BASE}/repos/{owner}/{repo}/check-runs");
        let out = self.post(&url, body).await?;
        out["id"]
            .as_u64()
            .ok_or_else(|| "check run created without an id".into())
    }

    /// The "CoderHelm review" check runs on commit `head`.
    pub async fn list_review_checks(
        &self,
        owner: &str,
        repo: &str,
        head: &str,
    ) -> Result<serde_json::Value, Box<dyn std::error::Error + Send + Sync>> {
        self.get(&common::review_check::list_url(owner, repo, head))
            .await
    }

    /// Update a check run this app created (status, conclusion, output).
    pub async fn update_check_run(
        &self,
        owner: &str,
        repo: &str,
        check_run_id: u64,
        body: &serde_json::Value,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let url = format!("{API_BASE}/repos/{owner}/{repo}/check-runs/{check_run_id}");
        self.patch(&url, body).await.map(|_| ())
    }

    /// The combined commit status on a ref (`statuses` holds the newest of
    /// each context). None when the installation can't read commit statuses.
    pub async fn commit_statuses(
        &self,
        owner: &str,
        repo: &str,
        git_ref: &str,
    ) -> Result<Option<serde_json::Value>, Box<dyn std::error::Error + Send + Sync>> {
        self.get_granted(
            "statuses",
            &format!("/repos/{owner}/{repo}/commits/{git_ref}/status?per_page=100"),
        )
        .await
    }

    /// A ref's CI: its check runs with its commit statuses folded in, in the
    /// `check-runs` listing's shape (see `common::commit_ci`). Every "is CI
    /// green" decision reads this, so a repository that reports CI through
    /// statuses is never read as green or as having no CI. Statuses the
    /// installation can't read are left out; a status read that fails
    /// otherwise is too, since the check runs alone are still an answer.
    pub async fn list_ci_for_ref(
        &self,
        owner: &str,
        repo: &str,
        git_ref: &str,
    ) -> Result<serde_json::Value, Box<dyn std::error::Error + Send + Sync>> {
        let runs = self.list_check_runs_for_ref(owner, repo, git_ref).await?;
        let statuses = match self.commit_statuses(owner, repo, git_ref).await {
            Ok(s) => s,
            Err(e) => {
                tracing::warn!(owner, repo, git_ref, error = %e, "Could not read commit statuses");
                None
            }
        };
        Ok(common::commit_ci::merge(runs, statuses.as_ref()))
    }

    /// Fetch annotations from failed check runs on a branch — useful as fallback
    /// when workflow logs are inaccessible (403). Annotations contain lint errors,
    /// test failures, etc. with file paths and line numbers.
    pub async fn get_check_run_annotations(
        &self,
        owner: &str,
        repo: &str,
        branch: &str,
    ) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
        let checks = self.list_check_runs_for_ref(owner, repo, branch).await?;
        let mut all_annotations = String::new();

        for check in checks["check_runs"].as_array().unwrap_or(&vec![]) {
            let conclusion = check["conclusion"].as_str().unwrap_or("");
            if conclusion != "failure" {
                continue;
            }
            let check_name = check["name"].as_str().unwrap_or("unknown");
            let check_id = check["id"].as_u64().unwrap_or(0);
            if check_id == 0 {
                continue;
            }

            // Fetch annotations for this check run
            let url = format!(
                "{API_BASE}/repos/{owner}/{repo}/check-runs/{check_id}/annotations?per_page=50"
            );
            match self.get(&url).await {
                Ok(annotations) => {
                    let ann_array = annotations.as_array().cloned().unwrap_or_default();
                    if ann_array.is_empty() {
                        continue;
                    }
                    all_annotations.push_str(&format!("\n--- {check_name} ---\n"));
                    for ann in &ann_array {
                        let path = ann["path"].as_str().unwrap_or("");
                        let start_line = ann["start_line"].as_u64().unwrap_or(0);
                        let msg = ann["message"].as_str().unwrap_or("");
                        let level = ann["annotation_level"].as_str().unwrap_or("error");
                        all_annotations.push_str(&format!("{level}: {path}:{start_line}: {msg}\n"));
                    }
                }
                Err(_) => continue,
            }
        }

        // Also grab the output summary/text from failed checks (often has error details)
        for check in checks["check_runs"].as_array().unwrap_or(&vec![]) {
            let conclusion = check["conclusion"].as_str().unwrap_or("");
            if conclusion != "failure" {
                continue;
            }
            let check_name = check["name"].as_str().unwrap_or("unknown");
            if let Some(output) = check.get("output") {
                let summary = output["summary"].as_str().unwrap_or("");
                let text = output["text"].as_str().unwrap_or("");
                if !summary.is_empty() || !text.is_empty() {
                    all_annotations.push_str(&format!("\n--- {check_name} output ---\n"));
                    if !summary.is_empty() {
                        all_annotations.push_str(&format!("{summary}\n"));
                    }
                    if !text.is_empty() {
                        // char-safe: annotation text is arbitrary lint/test
                        // output; a raw byte slice panics on a multibyte char
                        // at the cut and (panic=abort) hard-kills the worker.
                        all_annotations
                            .push_str(&format!("{}\n", common::truncate_str(text, 3000)));
                    }
                }
            }
        }

        Ok(all_annotations)
    }

    /// List pull requests (state: "open", "closed", "all").
    pub async fn list_pull_requests(
        &self,
        owner: &str,
        repo: &str,
        state: &str,
        per_page: u32,
    ) -> Result<serde_json::Value, Box<dyn std::error::Error + Send + Sync>> {
        let url = format!(
            "{API_BASE}/repos/{owner}/{repo}/pulls?state={state}&per_page={per_page}&sort=updated&direction=desc"
        );
        self.get(&url).await
    }

    /// The first open pull request that merges into `branch`.
    pub(crate) async fn open_pull_into(
        &self,
        owner: &str,
        repo: &str,
        branch: &str,
    ) -> Result<Option<u64>, Box<dyn std::error::Error + Send + Sync>> {
        let url = format!(
            "{API_BASE}/repos/{owner}/{repo}/pulls?state=open&base={}&per_page=1",
            urlencoding::encode(branch)
        );
        let data = self.get(&url).await?;
        let Some(open) = data.as_array() else {
            return Err("GitHub's list of pull requests isn't one".into());
        };
        let into = open
            .iter()
            .find(|p| p["base"]["ref"].as_str() == Some(branch));
        Ok(into.map(|p| p["number"].as_u64().unwrap_or(0)))
    }

    /// Find an open PR for a specific head branch. Returns None if no open PR exists.
    pub async fn find_open_pr_for_branch(
        &self,
        owner: &str,
        repo: &str,
        branch: &str,
    ) -> Result<Option<serde_json::Value>, Box<dyn std::error::Error + Send + Sync>> {
        let url = format!(
            "{API_BASE}/repos/{owner}/{repo}/pulls?state=open&head={owner}:{branch}&per_page=1"
        );
        let data = self.get(&url).await?;
        Ok(data.as_array().and_then(|arr| arr.first().cloned()))
    }

    /// The closed pull requests whose head is `branch` of this repository,
    /// merged or not, newest first (first page of 30).
    pub async fn closed_pulls_from(
        &self,
        owner: &str,
        repo: &str,
        branch: &str,
    ) -> Result<Vec<serde_json::Value>, Box<dyn std::error::Error + Send + Sync>> {
        let url = format!(
            "{API_BASE}/repos/{owner}/{repo}/pulls?state=closed&head={owner}:{branch}&per_page=30"
        );
        Ok(self
            .get(&url)
            .await?
            .as_array()
            .cloned()
            .unwrap_or_default())
    }

    /// The commits on `branch` made since `since` (Unix seconds), by their
    /// sha: the newest thousand at most.
    pub async fn commits_since(
        &self,
        owner: &str,
        repo: &str,
        branch: &str,
        since: i64,
    ) -> Result<std::collections::HashSet<String>, Box<dyn std::error::Error + Send + Sync>> {
        let at = urlencoding::encode(branch);
        let since = chrono::DateTime::from_timestamp(since, 0).ok_or("no such time")?;
        let since = since.format("%Y-%m-%dT%H:%M:%SZ");
        let mut all = std::collections::HashSet::new();
        for page in 1..=10 {
            let url = format!(
                "{API_BASE}/repos/{owner}/{repo}/commits?sha={at}&since={since}&per_page=100&page={page}"
            );
            let read = self.get(&url).await?;
            let commits = read.as_array().ok_or("GitHub listed no commits")?;
            let shas = commits.iter().filter_map(|c| c["sha"].as_str());
            all.extend(shas.map(str::to_string));
            if commits.len() < 100 {
                break;
            }
        }
        Ok(all)
    }

    /// The pull requests that merged into `branch` since `since` (Unix
    /// seconds), all of them, as GitHub lists them.
    pub async fn pulls_merged_into(
        &self,
        owner: &str,
        repo: &str,
        branch: &str,
        since: i64,
    ) -> Result<Vec<serde_json::Value>, Box<dyn std::error::Error + Send + Sync>> {
        let base = urlencoding::encode(branch);
        let before = |v: &serde_json::Value| {
            let at = v.as_str().map(chrono::DateTime::parse_from_rfc3339);
            matches!(at, Some(Ok(at)) if at.timestamp() < since)
        };
        let mut merged = Vec::new();
        for page in 1.. {
            let url = format!(
                "{API_BASE}/repos/{owner}/{repo}/pulls?state=closed&base={base}&sort=updated&direction=desc&per_page=100&page={page}"
            );
            let read = self.get(&url).await?;
            let pulls = read.as_array().ok_or("GitHub listed no pull requests")?;
            let of = pulls.iter().filter(|p| p["merged_at"].is_string());
            merged.extend(of.filter(|p| !before(&p["merged_at"])).cloned());
            let last = pulls.last().is_none_or(|p| before(&p["updated_at"]));
            if last || pulls.len() < 100 {
                break;
            }
        }
        Ok(merged)
    }

    /// List the files changed between base and head (compare API). The
    /// endpoint returns at most 300 files in one response; callers treat a
    /// near-cap result as "too large to trust" and fall back to unscoped.
    pub async fn compare_changed_files(
        &self,
        owner: &str,
        repo: &str,
        base: &str,
        head: &str,
    ) -> Result<Vec<String>, Box<dyn std::error::Error + Send + Sync>> {
        let url = format!("{API_BASE}/repos/{owner}/{repo}/compare/{base}...{head}");
        let data = self.get(&url).await?;
        Ok(data["files"]
            .as_array()
            .map(|arr| {
                arr.iter()
                    .filter_map(|f| f["filename"].as_str().map(String::from))
                    .collect()
            })
            .unwrap_or_default())
    }

    /// One commit's own size and files: lines added plus removed (its
    /// `stats`), and the paths it touched (first page, up to 300).
    pub async fn commit_stats(
        &self,
        owner: &str,
        repo: &str,
        sha: &str,
    ) -> Result<(u64, Vec<String>), Box<dyn std::error::Error + Send + Sync>> {
        let v = self
            .get(&format!("{API_BASE}/repos/{owner}/{repo}/commits/{sha}"))
            .await?;
        let total = v["stats"]["total"].as_u64().unwrap_or_else(|| {
            v["stats"]["additions"].as_u64().unwrap_or(0)
                + v["stats"]["deletions"].as_u64().unwrap_or(0)
        });
        let files = v["files"]
            .as_array()
            .map(|a| {
                a.iter()
                    .filter_map(|f| f["filename"].as_str().map(String::from))
                    .collect()
            })
            .unwrap_or_default();
        Ok((total, files))
    }

    /// Find the most recent closed-but-unmerged PR for a head branch.
    /// A branch force-reset to base auto-closes its PR ("all commits
    /// removed"); reopening that PR preserves its number, comments, and
    /// review history instead of churning out a new PR per re-run.
    pub async fn find_reopenable_pr_for_branch(
        &self,
        owner: &str,
        repo: &str,
        branch: &str,
    ) -> Result<Option<serde_json::Value>, Box<dyn std::error::Error + Send + Sync>> {
        let url = format!(
            "{API_BASE}/repos/{owner}/{repo}/pulls?state=closed&head={owner}:{branch}&sort=created&direction=desc&per_page=5"
        );
        let data = self.get(&url).await?;
        let Some(pr) = data
            .as_array()
            .and_then(|arr| arr.iter().find(|pr| pr["merged_at"].is_null()).cloned())
        else {
            return Ok(None);
        };
        // Only a PR GitHub closed for us (a force-reset removed its commits) is
        // ours to reopen. A PR a person closed stays closed.
        let Some(number) = pr["number"].as_u64() else {
            return Ok(None);
        };
        let issue = self
            .get(&format!("{API_BASE}/repos/{owner}/{repo}/issues/{number}"))
            .await?;
        Ok(closed_by_a_bot(&issue).then_some(pr))
    }

    /// Update a pull request's title.
    pub async fn update_pr_title(
        &self,
        owner: &str,
        repo: &str,
        pr_number: u64,
        title: &str,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        if self.is_kept_pr(owner, repo, pr_number) {
            return Ok(());
        }
        let url = format!("{API_BASE}/repos/{owner}/{repo}/pulls/{pr_number}");
        self.patch(&url, &serde_json::json!({"title": title}))
            .await?;
        Ok(())
    }

    /// Replace a pull request's description.
    pub async fn update_pr_body(
        &self,
        owner: &str,
        repo: &str,
        pr_number: u64,
        body: &str,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        if self.is_kept_pr(owner, repo, pr_number) {
            return Ok(());
        }
        let url = format!("{API_BASE}/repos/{owner}/{repo}/pulls/{pr_number}");
        let body = common::description_lint::clean(&crate::passes::outcome::guard_body(body));
        self.patch(&url, &serde_json::json!({"body": body})).await?;
        Ok(())
    }

    /// Move an open pull request onto another base branch.
    pub async fn set_pull_base(
        &self,
        owner: &str,
        repo: &str,
        pr_number: u64,
        base: &str,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        if self.is_kept_pr(owner, repo, pr_number) {
            return Ok(());
        }
        let url = format!("{API_BASE}/repos/{owner}/{repo}/pulls/{pr_number}");
        self.patch(&url, &serde_json::json!({"base": base})).await?;
        Ok(())
    }

    /// Reopen a closed pull request.
    pub async fn reopen_pull_request(
        &self,
        owner: &str,
        repo: &str,
        pr_number: u64,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        if self.is_kept_pr(owner, repo, pr_number) {
            return Ok(());
        }
        let url = format!("{API_BASE}/repos/{owner}/{repo}/pulls/{pr_number}");
        self.patch(&url, &serde_json::json!({"state": "open"}))
            .await?;
        Ok(())
    }

    /// List recent commits on a branch.
    pub async fn list_commits(
        &self,
        owner: &str,
        repo: &str,
        branch: &str,
        per_page: u32,
    ) -> Result<serde_json::Value, Box<dyn std::error::Error + Send + Sync>> {
        let url =
            format!("{API_BASE}/repos/{owner}/{repo}/commits?sha={branch}&per_page={per_page}");
        self.get(&url).await
    }

    /// Get file content from the default branch (HEAD).
    pub async fn get_file_content(
        &self,
        owner: &str,
        repo: &str,
        path: &str,
    ) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
        self.read_file(owner, repo, path, "HEAD").await
    }

    /// Create a GitHub issue and return (issue_number, issue_url).
    pub async fn create_issue(
        &self,
        owner: &str,
        repo: &str,
        title: &str,
        body: &str,
    ) -> Result<(u64, String), Box<dyn std::error::Error + Send + Sync>> {
        let url = format!("{API_BASE}/repos/{owner}/{repo}/issues");
        let payload = serde_json::json!({ "title": title, "body": body });
        let data = self.post(&url, &payload).await?;
        let number = data["number"].as_u64().unwrap_or(0);
        let html_url = data["html_url"].as_str().unwrap_or("").to_string();
        Ok((number, html_url))
    }

    /// Create a GitHub issue with labels (GitHub makes a label that doesn't
    /// exist yet) and return (issue_number, issue_url).
    pub async fn create_labelled_issue(
        &self,
        owner: &str,
        repo: &str,
        title: &str,
        body: &str,
        labels: &[String],
    ) -> Result<(u64, String), Box<dyn std::error::Error + Send + Sync>> {
        let url = format!("{API_BASE}/repos/{owner}/{repo}/issues");
        let payload = serde_json::json!({ "title": title, "body": body, "labels": labels });
        let data = self.post(&url, &payload).await?;
        let number = data["number"].as_u64().unwrap_or(0);
        let html_url = data["html_url"].as_str().unwrap_or("").to_string();
        Ok((number, html_url))
    }

    /// The issues (open or closed, not pull requests) carrying `label`, as
    /// (number, title, url), newest first, up to 100.
    pub async fn issues_with_label(
        &self,
        owner: &str,
        repo: &str,
        label: &str,
    ) -> Result<Vec<(u64, String, String)>, Box<dyn std::error::Error + Send + Sync>> {
        let url = format!(
            "{API_BASE}/repos/{owner}/{repo}/issues?state=all&per_page=100&labels={}",
            urlencoding::encode(label)
        );
        let data = self.get(&url).await?;
        Ok(data
            .as_array()
            .map(|a| {
                a.iter()
                    .filter(|i| i.get("pull_request").is_none())
                    .filter_map(|i| {
                        Some((
                            i["number"].as_u64()?,
                            i["title"].as_str()?.to_string(),
                            i["html_url"].as_str().unwrap_or("").to_string(),
                        ))
                    })
                    .collect()
            })
            .unwrap_or_default())
    }

    // ─── Actions: E2E results ───────────────────────────────────

    /// POST that expects no response body (GitHub answers 201/204 empty).
    async fn post_empty(
        &self,
        url: &str,
        body: &serde_json::Value,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let headers = self.auth_headers().await?;
        self.refill_for(url).await;
        let mut req = self.http.post(url).json(&bounded_payload(&public_payload(
            self.installation_id,
            url,
            body,
        )));
        for (k, v) in headers {
            req = req.header(k, v);
        }
        ok_or_body(self.send_tracked(req).await?).await?;
        Ok(())
    }

    /// Artifacts a workflow run produced: (id, name, size in bytes, expired).
    pub async fn list_run_artifacts(
        &self,
        owner: &str,
        repo: &str,
        run_id: u64,
    ) -> Result<Vec<(u64, String, u64, bool)>, Box<dyn std::error::Error + Send + Sync>> {
        let url =
            format!("{API_BASE}/repos/{owner}/{repo}/actions/runs/{run_id}/artifacts?per_page=100");
        let data = self.get(&url).await?;
        Ok(data["artifacts"]
            .as_array()
            .into_iter()
            .flatten()
            .map(|a| {
                (
                    a["id"].as_u64().unwrap_or(0),
                    a["name"].as_str().unwrap_or("").to_string(),
                    a["size_in_bytes"].as_u64().unwrap_or(0),
                    a["expired"].as_bool().unwrap_or(false),
                )
            })
            .collect())
    }

    /// An artifact's zip. GitHub redirects to storage; the token is not sent
    /// along to the other host. Refused when bigger than `max_bytes`.
    pub async fn download_artifact(
        &self,
        owner: &str,
        repo: &str,
        artifact_id: u64,
        max_bytes: usize,
    ) -> Result<Vec<u8>, Box<dyn std::error::Error + Send + Sync>> {
        let url = format!("{API_BASE}/repos/{owner}/{repo}/actions/artifacts/{artifact_id}/zip");
        let headers = self.auth_headers().await?;
        let mut req = self.http.get(&url);
        for (k, v) in headers {
            req = req.header(k, v);
        }
        let mut resp = self.send_tracked(req).await?.error_for_status()?;
        let mut buf = Vec::new();
        while let Some(chunk) = resp.chunk().await? {
            if buf.len() + chunk.len() > max_bytes {
                return Err(
                    format!("artifact larger than {} MB", max_bytes / (1024 * 1024)).into(),
                );
            }
            buf.extend_from_slice(&chunk);
        }
        Ok(buf)
    }

    /// Re-runs only the failed jobs of a run.
    pub async fn rerun_failed_jobs(
        &self,
        owner: &str,
        repo: &str,
        run_id: u64,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let url =
            format!("{API_BASE}/repos/{owner}/{repo}/actions/runs/{run_id}/rerun-failed-jobs");
        self.post_empty(&url, &serde_json::json!({})).await
    }

    /// Deletes a branch, whatever is on it: only for the short-lived branches
    /// CoderHelm makes itself, and those a team asked to have deleted. A run's
    /// branch goes through [`GitHubClient::delete_own_branch`].
    pub async fn delete_branch(
        &self,
        owner: &str,
        repo: &str,
        branch: &str,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        if self.kept_branch(owner, repo, branch).is_some() {
            return Err("A person's branch is never deleted.".into());
        }
        let url = format!("{API_BASE}/repos/{owner}/{repo}/git/refs/heads/{branch}");
        let headers = self.auth_headers().await?;
        let mut req = self.http.delete(&url);
        for (k, v) in headers {
            req = req.header(k, v);
        }
        ok_or_body(self.send_tracked(req).await?).await?;
        Ok(())
    }

    /// Deletes a run's branch when every commit on it that `base` doesn't have
    /// is CoderHelm's own; `Err` with why it stays otherwise, also when that
    /// can't be read or somebody pushed meanwhile. `base` empty: the
    /// repository's default branch.
    pub async fn delete_own_branch(
        &self,
        owner: &str,
        repo: &str,
        branch: &str,
        base: &str,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let base = match base {
            "" => self.get_default_branch(owner, repo).await?,
            b => b.to_string(),
        };
        let head = self.own_head(owner, repo, branch, &base).await?;
        if head.is_empty() {
            return Ok(());
        }
        self.delete_branch_at(owner, repo, branch, &head).await
    }

    /// Deletes a branch while it is still at `sha`: a commit pushed since
    /// keeps it.
    pub async fn delete_branch_at(
        &self,
        owner: &str,
        repo: &str,
        branch: &str,
        sha: &str,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        if self.get_ref(owner, repo, branch).await? != sha {
            return Err(format!("somebody pushed to `{branch}` since, so it is kept").into());
        }
        self.delete_branch(owner, repo, branch).await
    }

    /// Files a compare changed, with their status and patch.
    pub async fn compare_files_with_patches(
        &self,
        owner: &str,
        repo: &str,
        base: &str,
        head: &str,
    ) -> Result<Vec<(String, String, String)>, Box<dyn std::error::Error + Send + Sync>> {
        let url = format!("{API_BASE}/repos/{owner}/{repo}/compare/{base}...{head}");
        let data = self.get(&url).await?;
        Ok(data["files"]
            .as_array()
            .into_iter()
            .flatten()
            .map(|f| {
                (
                    f["filename"].as_str().unwrap_or("").to_string(),
                    f["status"].as_str().unwrap_or("").to_string(),
                    f["patch"].as_str().unwrap_or("").to_string(),
                )
            })
            .collect())
    }

    /// The repository's branch names, at most `max` (100 per page).
    pub async fn list_branches(
        &self,
        owner: &str,
        repo: &str,
        max: usize,
    ) -> Result<Vec<String>, Box<dyn std::error::Error + Send + Sync>> {
        let mut out = Vec::new();
        for page in 1..=10u32 {
            let url = format!("{API_BASE}/repos/{owner}/{repo}/branches?per_page=100&page={page}");
            let v = self.get(&url).await?;
            let batch: Vec<String> = v
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|b| b["name"].as_str().map(String::from))
                .collect();
            let done = batch.len() < 100;
            out.extend(batch);
            if done || out.len() >= max {
                break;
            }
        }
        out.truncate(max);
        Ok(out)
    }

    /// The files one commit changed.
    pub async fn commit_files(
        &self,
        owner: &str,
        repo: &str,
        sha: &str,
    ) -> Result<Vec<String>, Box<dyn std::error::Error + Send + Sync>> {
        let url = format!("{API_BASE}/repos/{owner}/{repo}/commits/{sha}");
        let v = self.get(&url).await?;
        Ok(v["files"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|f| f["filename"].as_str().map(String::from))
            .collect())
    }

    /// Starts a workflow by its file name on a branch, with inputs.
    pub async fn dispatch_workflow(
        &self,
        owner: &str,
        repo: &str,
        workflow_file: &str,
        git_ref: &str,
        inputs: &serde_json::Value,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let url =
            format!("{API_BASE}/repos/{owner}/{repo}/actions/workflows/{workflow_file}/dispatches");
        self.post_empty(
            &url,
            &serde_json::json!({ "ref": git_ref, "inputs": inputs }),
        )
        .await
    }

    /// Ensure a label exists in the repo, creating it if missing.
    pub async fn ensure_label(
        &self,
        owner: &str,
        repo: &str,
        label: &str,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let url = format!("{API_BASE}/repos/{owner}/{repo}/labels/{label}");
        let headers = self.auth_headers().await?;
        let mut req = self.http.get(&url);
        for (k, v) in &headers {
            req = req.header(k, v);
        }
        let resp = self.send_tracked(req).await?;
        if resp.status().is_success() {
            return Ok(());
        }
        // Label doesn't exist — create it
        let create_url = format!("{API_BASE}/repos/{owner}/{repo}/labels");
        let payload = serde_json::json!({ "name": label, "color": "7B61FF", "description": "Managed by CoderHelm" });
        self.post(&create_url, &payload).await?;
        Ok(())
    }

    /// Add a label to a GitHub issue.
    pub async fn add_label(
        &self,
        owner: &str,
        repo: &str,
        issue_number: u64,
        label: &str,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        if self.is_kept_pr(owner, repo, issue_number) {
            return Ok(());
        }
        let url = format!("{API_BASE}/repos/{owner}/{repo}/issues/{issue_number}/labels");
        let payload = serde_json::json!({ "labels": [label] });
        self.post(&url, &payload).await?;
        Ok(())
    }

    // ─── Test fixes: history, checks and re-runs ────────────────

    /// The installation this client acts for.
    pub fn installation_id(&self) -> u64 {
        self.installation_id
    }

    /// Commits on the default branch that touched `path`, newest first,
    /// since `since` (RFC 3339) when given.
    pub async fn commits_for_path(
        &self,
        owner: &str,
        repo: &str,
        path: &str,
        since: Option<&str>,
        per_page: u32,
    ) -> Result<Vec<serde_json::Value>, Box<dyn std::error::Error + Send + Sync>> {
        let mut url = format!(
            "{API_BASE}/repos/{owner}/{repo}/commits?path={}&per_page={}",
            urlencoding::encode(path),
            per_page.min(100)
        );
        if let Some(s) = since.filter(|s| !s.is_empty()) {
            url.push_str(&format!("&since={}", urlencoding::encode(s)));
        }
        Ok(self
            .get(&url)
            .await?
            .as_array()
            .cloned()
            .unwrap_or_default())
    }

    /// One workflow run.
    pub async fn get_workflow_run(
        &self,
        owner: &str,
        repo: &str,
        run_id: u64,
    ) -> Result<serde_json::Value, Box<dyn std::error::Error + Send + Sync>> {
        self.get(&format!(
            "{API_BASE}/repos/{owner}/{repo}/actions/runs/{run_id}"
        ))
        .await
    }

    /// Runs of one workflow (by file name) on a branch, newest first.
    pub async fn list_workflow_runs(
        &self,
        owner: &str,
        repo: &str,
        workflow_file: &str,
        branch: &str,
    ) -> Result<Vec<serde_json::Value>, Box<dyn std::error::Error + Send + Sync>> {
        let url = format!(
            "{API_BASE}/repos/{owner}/{repo}/actions/workflows/{}/runs?branch={}&per_page=20",
            urlencoding::encode(workflow_file),
            urlencoding::encode(branch)
        );
        Ok(self.get(&url).await?["workflow_runs"]
            .as_array()
            .cloned()
            .unwrap_or_default())
    }

    /// Every workflow run whose `head_sha` is `sha` (any workflow, any event),
    /// newest first.
    pub async fn list_workflow_runs_for_sha(
        &self,
        owner: &str,
        repo: &str,
        sha: &str,
    ) -> Result<Vec<serde_json::Value>, Box<dyn std::error::Error + Send + Sync>> {
        let url = format!(
            "{API_BASE}/repos/{owner}/{repo}/actions/runs?head_sha={}&per_page=100",
            urlencoding::encode(sha)
        );
        Ok(self.get(&url).await?["workflow_runs"]
            .as_array()
            .cloned()
            .unwrap_or_default())
    }

    /// The environments a waiting workflow run is held for (each entry has
    /// `environment.name` and `environment.html_url`).
    pub async fn pending_deployments(
        &self,
        owner: &str,
        repo: &str,
        run_id: u64,
    ) -> Result<Vec<serde_json::Value>, Box<dyn std::error::Error + Send + Sync>> {
        let url =
            format!("{API_BASE}/repos/{owner}/{repo}/actions/runs/{run_id}/pending_deployments");
        Ok(self
            .get(&url)
            .await?
            .as_array()
            .cloned()
            .unwrap_or_default())
    }

    /// Push runs of one workflow (by id) on `branch` created at or after
    /// `created_from` (an ISO 8601 time), newest first.
    pub async fn list_push_runs_since(
        &self,
        owner: &str,
        repo: &str,
        workflow_id: u64,
        branch: &str,
        created_from: &str,
    ) -> Result<Vec<serde_json::Value>, Box<dyn std::error::Error + Send + Sync>> {
        let url = format!(
            "{API_BASE}/repos/{owner}/{repo}/actions/workflows/{workflow_id}/runs?branch={}&event=push&created={}&per_page=100",
            urlencoding::encode(branch),
            urlencoding::encode(&format!(">={created_from}"))
        );
        Ok(self.get(&url).await?["workflow_runs"]
            .as_array()
            .cloned()
            .unwrap_or_default())
    }

    /// The newest push runs of one workflow (by id), on any branch or tag,
    /// newest first: a job's recent record.
    pub async fn list_recent_push_runs(
        &self,
        owner: &str,
        repo: &str,
        workflow_id: u64,
        per_page: usize,
    ) -> Result<Vec<serde_json::Value>, Box<dyn std::error::Error + Send + Sync>> {
        let url = format!(
            "{API_BASE}/repos/{owner}/{repo}/actions/workflows/{workflow_id}/runs?event=push&per_page={}",
            per_page.clamp(1, 100)
        );
        Ok(self.get(&url).await?["workflow_runs"]
            .as_array()
            .cloned()
            .unwrap_or_default())
    }

    /// The runs of one workflow (by its file name) created since `since`
    /// (RFC 3339) that succeeded, newest first: on `branch`, or on any branch
    /// or tag when it is empty.
    pub async fn list_passed_runs_since(
        &self,
        owner: &str,
        repo: &str,
        workflow_file: &str,
        branch: &str,
        since: &str,
    ) -> Result<Vec<serde_json::Value>, Box<dyn std::error::Error + Send + Sync>> {
        let on = match branch {
            "" => String::new(),
            b => format!("&branch={}", urlencoding::encode(b)),
        };
        let url = format!(
            "{API_BASE}/repos/{owner}/{repo}/actions/workflows/{}/runs?status=success{on}&created={}&per_page=100",
            urlencoding::encode(workflow_file),
            urlencoding::encode(&format!(">={since}"))
        );
        Ok(self.get(&url).await?["workflow_runs"]
            .as_array()
            .cloned()
            .unwrap_or_default())
    }

    /// Runs a whole workflow run again (every job, so a skipped one is
    /// evaluated again).
    pub async fn rerun_workflow_run(
        &self,
        owner: &str,
        repo: &str,
        run_id: u64,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        self.post_empty(
            &format!("{API_BASE}/repos/{owner}/{repo}/actions/runs/{run_id}/rerun"),
            &serde_json::json!({}),
        )
        .await
    }

    /// The rules that apply to a branch (rulesets), readable with metadata
    /// access.
    pub async fn branch_rules(
        &self,
        owner: &str,
        repo: &str,
        branch: &str,
    ) -> Result<serde_json::Value, Box<dyn std::error::Error + Send + Sync>> {
        self.get(&format!(
            "{API_BASE}/repos/{owner}/{repo}/rules/branches/{}",
            urlencoding::encode(branch)
        ))
        .await
    }

    /// A ruleset, with the branches it is for. One of the organization is
    /// found through the repository too.
    pub(crate) async fn ruleset(
        &self,
        owner: &str,
        repo: &str,
        id: u64,
    ) -> Result<serde_json::Value, Box<dyn std::error::Error + Send + Sync>> {
        self.get(&format!("{API_BASE}/repos/{owner}/{repo}/rulesets/{id}"))
            .await
    }

    /// A branch as GitHub describes it, `None` when it isn't there.
    pub(crate) async fn branch_read(
        &self,
        owner: &str,
        repo: &str,
        branch: &str,
    ) -> Result<Option<serde_json::Value>, Box<dyn std::error::Error + Send + Sync>> {
        let name = urlencoding::encode(branch);
        let url = format!("{API_BASE}/repos/{owner}/{repo}/branches/{name}");
        match self.get(&url).await {
            Err(e) if is_not_found(&*e) => Ok(None),
            other => other.map(Some),
        }
    }

    /// The classic protection rule that covers a branch, with the pattern
    /// it is written for. Null when there is none; an error when the app
    /// may not read it.
    pub(crate) async fn classic_rule(
        &self,
        owner: &str,
        repo: &str,
        branch: &str,
    ) -> Result<serde_json::Value, Box<dyn std::error::Error + Send + Sync>> {
        let data = self
            .graphql_read(
                "query($owner:String!,$name:String!,$ref:String!){ repository(owner:$owner,name:$name){ ref(qualifiedName:$ref){ branchProtectionRule{ pattern requiresApprovingReviews restrictsPushes lockBranch } } } }",
                serde_json::json!({ "owner": owner, "name": repo, "ref": format!("refs/heads/{branch}") }),
            )
            .await?;
        Ok(data["repository"]["ref"]["branchProtectionRule"].clone())
    }

    /// Classic branch protection of a branch (needs read access to
    /// administration; callers treat an error as not known).
    pub async fn branch_protection(
        &self,
        owner: &str,
        repo: &str,
        branch: &str,
    ) -> Result<serde_json::Value, Box<dyn std::error::Error + Send + Sync>> {
        self.get(&format!(
            "{API_BASE}/repos/{owner}/{repo}/branches/{}/protection",
            urlencoding::encode(branch)
        ))
        .await
    }

    /// GitHub's own reading of a pull request's required reviews: its
    /// `reviewDecision` (`APPROVED`, `REVIEW_REQUIRED`, `CHANGES_REQUESTED`),
    /// `None` when the branch requires no reviews.
    pub async fn pr_review_decision(
        &self,
        owner: &str,
        repo: &str,
        pr_number: u64,
    ) -> Result<Option<String>, Box<dyn std::error::Error + Send + Sync>> {
        let data = self
            .graphql_read(
                "query($owner:String!,$name:String!,$pr:Int!){ repository(owner:$owner,name:$name){ pullRequest(number:$pr){ reviewDecision } } }",
                serde_json::json!({ "owner": owner, "name": repo, "pr": pr_number }),
            )
            .await?;
        Ok(data["repository"]["pullRequest"]["reviewDecision"]
            .as_str()
            .map(str::to_string))
    }

    /// Classic branch protection's required status checks (needs read
    /// access to administration; callers treat an error as none).
    pub async fn required_status_checks(
        &self,
        owner: &str,
        repo: &str,
        branch: &str,
    ) -> Result<serde_json::Value, Box<dyn std::error::Error + Send + Sync>> {
        self.get(&format!(
            "{API_BASE}/repos/{owner}/{repo}/branches/{}/protection/required_status_checks",
            urlencoding::encode(branch)
        ))
        .await
    }
}

// ─── Types ──────────────────────────────────────────────────

#[derive(Debug, Deserialize)]
#[allow(dead_code)]
pub struct TreeEntry {
    pub path: String,
    #[serde(rename = "type")]
    pub entry_type: String,
    pub sha: String,
}

#[derive(Debug, Deserialize)]
#[allow(dead_code)]
pub struct DirEntry {
    pub name: String,
    #[serde(rename = "type")]
    pub entry_type: String,
    pub path: String,
}

/// The most files GitHub's comparison lists in one reply.
pub const COMPARE_FILES_PAGE: usize = 300;

/// What [`GitHubClient::set_mode`] sets a path to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SetModeTo<'a> {
    /// An executable file (true) or a plain file (false).
    Executable(bool),
    /// The mode the path has at this ref.
    Like(&'a str),
}

/// A path's entry in a git tree: its mode, type (`blob`, `commit` for a
/// submodule) and object sha.
/// The body of a commit written with its author and committer named.
pub fn commit_as_body(
    message: &str,
    tree: &str,
    parents: &[String],
    author: (&str, &str),
    committer: (&str, &str),
) -> serde_json::Value {
    serde_json::json!({
        "message": message,
        "tree": tree,
        "parents": parents,
        "author": {"name": author.0, "email": author.1},
        "committer": {"name": committer.0, "email": committer.1},
    })
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GitEntry {
    pub mode: String,
    pub kind: String,
    pub sha: String,
}

impl GitEntry {
    /// A tree listing's entry; `None` for a directory (a `tree`).
    pub fn from_json(e: &serde_json::Value) -> Option<GitEntry> {
        let kind = e["type"].as_str()?;
        (kind != "tree").then(|| GitEntry {
            // Never a guessed mode: an entry with none is refused when
            // written (`git_mode::tree_entry`).
            mode: e["mode"].as_str().unwrap_or("").to_string(),
            kind: kind.to_string(),
            sha: e["sha"].as_str().unwrap_or("").to_string(),
        })
    }
}

/// One file a commit changed: its path, the path it was renamed from, its
/// patch (empty for a binary or very large file).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct CommitFile {
    pub path: String,
    pub previous: Option<String>,
    pub patch: String,
}

/// File operation for batch_write.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FileOp {
    Write { path: String, content: String },
    Delete { path: String },
}

/// Code search result.
/// How a rebase on GitHub's side went.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RebaseResult {
    /// The branch was moved to the rebased tip.
    Rebased(String),
    /// The branch already had everything of the base.
    UpToDate,
    /// The branch's commits didn't replay cleanly (why); nothing pushed.
    NotClean(String),
    /// Someone pushed to the branch meanwhile; nothing pushed.
    Moved,
}

/// One commit to replay onto the base.
#[derive(Debug, Clone, PartialEq)]
pub struct ReplayStep {
    pub sha: String,
    pub parent: String,
    pub message: String,
    /// The original author (name, email, date), kept on the new commit.
    pub author: serde_json::Value,
}

/// Most commits a rebase replays; more falls back to a merge.
pub const MAX_REPLAY: usize = 100;

/// The commits a rebase replays, oldest first, from a compare of the base
/// and the branch: merge commits are dropped (as `git rebase` does). `None`
/// when the compare doesn't list them all, or there are too many.
pub fn replay_steps(compare: &serde_json::Value) -> Option<Vec<ReplayStep>> {
    let commits = compare["commits"].as_array()?;
    let total = compare["total_commits"].as_u64().unwrap_or(0) as usize;
    if total > commits.len() || commits.len() >= 250 {
        return None;
    }
    let steps: Vec<ReplayStep> = commits
        .iter()
        .filter_map(|c| {
            let parents = c["parents"].as_array()?;
            if parents.len() != 1 {
                return None;
            }
            Some(ReplayStep {
                sha: c["sha"].as_str()?.to_string(),
                parent: parents[0]["sha"].as_str()?.to_string(),
                message: c
                    .pointer("/commit/message")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_string(),
                author: c
                    .pointer("/commit/author")
                    .cloned()
                    .unwrap_or(serde_json::Value::Null),
            })
        })
        .collect();
    (steps.len() <= MAX_REPLAY).then_some(steps)
}

/// Whether a compare's commits (merge commits aside) were all committed by
/// `login`. A truncated list is `false`: an unseen commit may be someone's.
pub fn commits_all_by(compare: &serde_json::Value, login: &str) -> bool {
    let Some(commits) = compare["commits"].as_array() else {
        return false;
    };
    let total = compare["total_commits"].as_u64().unwrap_or(0) as usize;
    if total > commits.len() || commits.len() >= 250 {
        return false;
    }
    commits
        .iter()
        .filter(|c| c["parents"].as_array().map(|p| p.len()).unwrap_or(0) <= 1)
        .all(|c| c.pointer("/committer/login").and_then(|v| v.as_str()) == Some(login))
}

#[cfg(test)]
mod rebase_tests {
    #[test]
    fn a_leftover_branch_restarts_only_when_it_is_coderhelms_and_has_no_pr() {
        const APP: &str = "acme-coderhelm[bot]";
        let reset_decision =
            |pr: bool, ahead: &[Value], complete: bool| reset_decision(pr, ahead, complete, APP);
        let by_app = json!({"login": APP, "type": "Bot"});
        let bot = json!({"author": by_app, "committer": by_app});
        let its_email =
            json!({"name": "x", "email": format!("123+{APP}@users.noreply.github.com")});
        let bot_email = json!({
            "author": null,
            "commit": {"author": its_email, "committer": its_email}
        });
        let person = serde_json::json!({"author": {"login": "pat", "type": "User"}});
        let unlinked = serde_json::json!({
            "author": null,
            "commit": {"author": {"name": "Sam Doe", "email": "sam@example.com"}}
        });
        // CoderHelm's commits only, no pull request: restart.
        assert_eq!(
            reset_decision(false, &[bot.clone(), bot_email.clone()], true),
            ResetDecision::Reset
        );
        assert_eq!(reset_decision(false, &[], true), ResetDecision::Reset);
        // An open pull request: never reset.
        assert_eq!(
            reset_decision(true, std::slice::from_ref(&bot), true),
            ResetDecision::KeepOpenPr
        );
        // A person's commit on it: left alone, and the note names them.
        assert_eq!(
            reset_decision(false, &[bot.clone(), person, unlinked], true),
            ResetDecision::NotOurs(vec!["Sam Doe".to_string(), "pat".to_string()])
        );
        // A list GitHub may have cut short: not restarted.
        assert!(matches!(
            reset_decision(false, std::slice::from_ref(&bot), false),
            ResetDecision::NotOurs(_)
        ));
        // CoderHelm's by name, with a person's work in it: a squash made on
        // GitHub, and a commit somebody amended.
        let squash = json!({
            "author": by_app,
            "committer": {"login": "web-flow"},
            "commit": {"message": "Restyle\n\nCo-authored-by: Sam Doe <sam@example.com>"}
        });
        let amended = json!({"author": by_app, "committer": {"login": "pat"}});
        for (theirs, who) in [(squash, "Sam Doe"), (amended, "pat")] {
            assert_eq!(
                reset_decision(false, &[bot.clone(), theirs], true),
                ResetDecision::NotOurs(vec![who.to_string()])
            );
        }
        // One a machine's round wrote for its person is theirs too.
        let for_ana = json!({"author": {"login": "ana"}, "committer": by_app});
        assert_eq!(
            reset_decision(false, &[for_ana], true),
            ResetDecision::NotOurs(vec!["ana".to_string()])
        );
        // More than GitHub lists: that is what is said, not that somebody
        // else's are there.
        let many = vec![bot; common::branch_commits::LISTED];
        assert_eq!(not_all_by(&many, APP), Some(TOO_MANY));
        assert_eq!(not_all_by(&many[1..], APP), None);
    }

    /// Commits GitHub counts but doesn't list are never taken for none.
    #[test]
    fn a_compare_that_leaves_commits_out_is_an_error() {
        let page = |listed: usize, total: u64| json!({"commits": vec![json!({"sha": "a"}); listed], "total_commits": total});
        let mut ahead = vec![];
        assert_eq!(more_ahead(&mut ahead, &page(0, 0)), Ok(false));
        assert_eq!(more_ahead(&mut ahead, &page(100, 130)), Ok(true));
        assert_eq!(more_ahead(&mut ahead, &page(30, 130)), Ok(false));
        assert_eq!(ahead.len(), 130);
        // A short page isn't the end while some are missing.
        let mut ahead = vec![];
        assert_eq!(more_ahead(&mut ahead, &page(40, 41)), Ok(true));
        assert!(more_ahead(&mut ahead, &page(0, 41)).is_err());
        assert!(more_ahead(&mut vec![], &page(0, 3)).is_err());
        for without in ["commits", "total_commits"] {
            let mut p = page(1, 1);
            p.as_object_mut().unwrap().remove(without);
            assert!(more_ahead(&mut vec![], &p).is_err(), "{without}");
        }
        // Enough to say there are too many.
        assert_eq!(
            more_ahead(&mut vec![], &page(common::branch_commits::LISTED, 900)),
            Ok(false)
        );
    }

    use super::*;
    use serde_json::{json, Value};

    fn commit(sha: &str, parents: &[&str], by: &str) -> serde_json::Value {
        json!({
            "sha": sha,
            "parents": parents.iter().map(|p| json!({"sha": p})).collect::<Vec<_>>(),
            "commit": {"message": format!("msg {sha}"), "author": {"name": "a", "email": "a@x", "date": "2026-01-01T00:00:00Z"}},
            "committer": {"login": by},
        })
    }

    #[test]
    fn a_rebase_replays_the_branch_commits_and_drops_merges_of_the_base() {
        let cmp = json!({
            "total_commits": 3,
            "commits": [
                commit("c1", &["b0"], "app[bot]"),
                commit("m1", &["c1", "b1"], "web-flow"),
                commit("c2", &["m1"], "app[bot]"),
            ],
        });
        let steps = replay_steps(&cmp).unwrap();
        assert_eq!(
            steps
                .iter()
                .map(|s| (s.sha.as_str(), s.parent.as_str()))
                .collect::<Vec<_>>(),
            vec![("c1", "b0"), ("c2", "m1")]
        );
        assert_eq!(steps[0].message, "msg c1");
        assert_eq!(steps[0].author["email"], "a@x");
        // Merge commits don't make a branch someone else's.
        assert!(commits_all_by(&cmp, "app[bot]"));
    }

    #[test]
    fn a_person_s_commit_or_an_unseen_one_keeps_the_history() {
        let theirs = json!({
            "total_commits": 2,
            "commits": [commit("c1", &["b0"], "app[bot]"), commit("c2", &["c1"], "someone")],
        });
        assert!(!commits_all_by(&theirs, "app[bot]"));
        let truncated = json!({
            "total_commits": 300,
            "commits": [commit("c1", &["b0"], "app[bot]")],
        });
        assert!(!commits_all_by(&truncated, "app[bot]"));
        assert!(replay_steps(&truncated).is_none());
    }
}

/// The last line of a merge GitHub made itself, with no conflict, for
/// CoderHelm. GitHub names the same author and committer on a merge whose
/// conflicts CoderHelm resolved, so only this line tells them apart
/// (`review_actions::has_own_commit`).
pub const CLEAN_MERGE: &str = "CoderHelm-Merge: no conflicts";

/// Result of a SHA-guarded merge attempt.
#[derive(Debug, PartialEq, Eq)]
pub enum MergeOutcome {
    Merged,
    /// CoderHelm or another app wrote the change and no person approved it.
    /// GitHub was not asked.
    NeedsPerson,
    /// GitHub refused the merge (405); carries GitHub's message.
    NotMergeable(String),
    /// The head moved past the reviewed SHA (409); carries GitHub's message.
    HeadMoved(String),
    /// The base branch (named) has commits the head lacks, so the head's
    /// checks never ran on the merged result. Nothing was merged.
    BaseMoved(String),
    /// In the base branch's merge queue: GitHub merges it once the queue's
    /// checks pass on the merged result. Nothing merged yet.
    Queued,
}

impl From<common::merge_standing::Enqueued> for MergeOutcome {
    fn from(e: common::merge_standing::Enqueued) -> Self {
        use common::merge_standing::Enqueued;
        match e {
            Enqueued::Queued => MergeOutcome::Queued,
            Enqueued::HeadMoved(r) => MergeOutcome::HeadMoved(r),
            Enqueued::Refused(r) => MergeOutcome::NotMergeable(r),
        }
    }
}

/// Did a person (not a bot) convert this PR back to draft after it was last
/// marked ready? Returns their login. `timeline` is the issue timeline,
/// oldest first. A PR opened as a draft has no conversion event at all.
pub fn human_converted_to_draft(timeline: &serde_json::Value) -> Option<String> {
    let events = timeline.as_array()?;
    let last = events.iter().rev().find(|e| {
        matches!(
            e["event"].as_str(),
            Some("convert_to_draft") | Some("ready_for_review")
        )
    })?;
    if last["event"].as_str() != Some("convert_to_draft") {
        return None;
    }
    let actor = &last["actor"];
    let login = actor["login"].as_str().unwrap_or("");
    let is_bot = actor["type"].as_str() == Some("Bot")
        || login.ends_with("[bot]")
        || login.to_ascii_lowercase().contains("coderhelm");
    (!is_bot && !login.is_empty()).then(|| login.to_string())
}

/// Whether a person marked the pull request ready: its last ready or draft
/// event is a ready-for-review by someone who is not CoderHelm.
pub fn human_marked_ready(timeline: &serde_json::Value) -> bool {
    let Some(events) = timeline.as_array() else {
        return false;
    };
    let Some(last) = events.iter().rev().find(|e| {
        matches!(
            e["event"].as_str(),
            Some("convert_to_draft") | Some("ready_for_review")
        )
    }) else {
        return false;
    };
    let login = last["actor"]["login"].as_str().unwrap_or("");
    let is_bot = last["actor"]["type"].as_str() == Some("Bot")
        || login.ends_with("[bot]")
        || login.to_ascii_lowercase().contains("coderhelm");
    last["event"].as_str() == Some("ready_for_review") && !is_bot && !login.is_empty()
}

#[cfg(test)]
mod human_draft_tests {
    use super::human_converted_to_draft;
    use serde_json::json;

    fn ev(event: &str, login: &str, kind: &str) -> serde_json::Value {
        json!({"event": event, "actor": {"login": login, "type": kind}})
    }

    #[test]
    fn a_person_marking_it_ready_is_read_and_a_bot_is_not() {
        use super::human_marked_ready;
        let human = json!([
            ev("convert_to_draft", "coderhelm[bot]", "Bot"),
            ev("ready_for_review", "alice", "User")
        ]);
        assert!(human_marked_ready(&human));
        let bot = json!([ev("ready_for_review", "coderhelm[bot]", "Bot")]);
        assert!(!human_marked_ready(&bot));
        let back = json!([
            ev("ready_for_review", "alice", "User"),
            ev("convert_to_draft", "alice", "User")
        ]);
        assert!(!human_marked_ready(&back));
        assert!(!human_marked_ready(&json!([])));
    }

    #[test]
    fn a_person_s_draft_after_coderhelm_marked_ready_is_respected() {
        let tl = json!([
            ev("ready_for_review", "coderhelm[bot]", "Bot"),
            ev("labeled", "someone", "User"),
            ev("convert_to_draft", "alice", "User"),
        ]);
        assert_eq!(human_converted_to_draft(&tl).as_deref(), Some("alice"));
    }

    #[test]
    fn ready_after_the_person_s_draft_clears_it() {
        let tl = json!([
            ev("convert_to_draft", "alice", "User"),
            ev("ready_for_review", "alice", "User"),
        ]);
        assert_eq!(human_converted_to_draft(&tl), None);
    }

    #[test]
    fn a_bot_conversion_or_none_is_not_a_person_s_draft() {
        assert_eq!(
            human_converted_to_draft(&json!([ev("convert_to_draft", "coderhelm[bot]", "Bot")])),
            None
        );
        assert_eq!(
            human_converted_to_draft(&json!([ev("labeled", "a", "User")])),
            None
        );
    }
}

pub struct SearchResult {
    pub path: String,
    pub matches: Vec<String>,
}

/// A comment written under the first one in a review thread.
#[derive(Debug, Clone)]
pub struct ThreadReply {
    pub author: String,
    pub by_bot: bool,
    pub body: String,
}

/// One of CoderHelm's own inline review threads.
#[derive(Debug, Clone)]
pub struct BotReviewThread {
    /// GraphQL node id (what resolveReviewThread takes).
    pub id: String,
    /// The REST id of the thread's first comment (what a reply's
    /// `in_reply_to_id` names); 0 when unknown.
    pub root_id: u64,
    pub path: String,
    pub line: u64,
    /// GitHub marks a thread outdated when its anchored lines changed.
    pub outdated: bool,
    /// The bot's original comment.
    pub body: String,
    /// What was written under it, oldest first.
    pub replies: Vec<ThreadReply>,
    pub resolved: bool,
    /// A person (not CoderHelm) resolved the thread.
    pub resolved_by_person: bool,
}

/// A full 40-character hex commit SHA (as opposed to a branch name).
pub(crate) fn is_commit_sha(s: &str) -> bool {
    s.len() == 40 && s.bytes().all(|b| b.is_ascii_hexdigit())
}

#[cfg(test)]
mod commit_sha_tests {
    use super::is_commit_sha;

    #[test]
    fn full_hex_sha_is_a_commit_not_a_branch() {
        assert!(is_commit_sha("0123456789abcdef0123456789abcdef01234567"));
        assert!(is_commit_sha("0123456789ABCDEF0123456789ABCDEF01234567"));
        assert!(!is_commit_sha("main"));
        assert!(!is_commit_sha("coderhelm/fix-login"));
        assert!(!is_commit_sha("0123456789abcdef")); // short SHA: let GitHub resolve
        assert!(!is_commit_sha("g123456789abcdef0123456789abcdef01234567"));
    }

    #[tokio::test]
    async fn get_ref_returns_a_sha_without_calling_github() {
        // No network and no credentials: if get_ref tried the refs API this
        // would error. A SHA is already resolved.
        let client = super::GitHubClient::new("1", "", 0, &reqwest::Client::new()).unwrap();
        let sha = "ABCDEF0123456789abcdef0123456789abcdef01";
        assert_eq!(
            client.get_ref("o", "r", sha).await.unwrap(),
            sha.to_ascii_lowercase()
        );
    }
}

#[cfg(test)]
mod token_format_tests {
    /// GitHub's stateless installation tokens are ~520-char JWT-style strings
    /// (`ghs_…` with two dots). They must work as an opaque Authorization value.
    #[test]
    fn stateless_installation_token_is_a_valid_auth_header() {
        let token = format!(
            "ghs_{}.{}.{}",
            "a".repeat(40),
            "b".repeat(300),
            "c-_9".repeat(44)
        );
        assert!(token.len() >= 520);
        let v: reqwest::header::HeaderValue = format!("token {token}").parse().unwrap();
        assert_eq!(v.to_str().unwrap(), format!("token {token}"));
    }
}

#[cfg(test)]
mod status_error_tests {
    use super::*;

    #[test]
    fn error_carries_status_and_github_body() {
        let m = status_error_message(
            reqwest::StatusCode::UNPROCESSABLE_ENTITY,
            "https://api.github.com/repos/o/r/pulls/1/reviews",
            r#"{"message":"Unprocessable Entity","errors":["Line could not be resolved"]}"#,
        );
        assert!(m.contains("422"));
        assert!(m.contains("client error"));
        assert!(m.contains("Line could not be resolved"));
    }

    /// The incident: every write came back "403 ... API rate limit
    /// exceeded". That is GitHub's limit, a wait until its reset; a 5xx is a
    /// short wait; a real refusal (permission, unprocessable) is not a wait.
    #[test]
    fn github_refusing_for_a_while_is_told_apart_from_a_real_answer() {
        use common::github_wait::Cause;
        let limited: Box<dyn std::error::Error + Send + Sync> = Box::new(RateLimited {
            wait_secs: 1_700,
            message: "HTTP status client error (403 Forbidden) for url \
                      (https://api.github.com/repos/o/r/git/trees): API rate limit exceeded"
                .into(),
        });
        assert_eq!(outside_wait(&*limited), Some((Cause::RateLimit, 1_700)));
        // The same, after something turned it into text.
        let text: Box<dyn std::error::Error + Send + Sync> = limited.to_string().into();
        assert_eq!(outside_wait(&*text).map(|w| w.0), Some(Cause::RateLimit));
        let bad_gateway: Box<dyn std::error::Error + Send + Sync> = status_error_message(
            reqwest::StatusCode::BAD_GATEWAY,
            "https://api.github.com/repos/o/r/compare/main...x",
            "",
        )
        .into();
        assert_eq!(
            outside_wait(&*bad_gateway),
            Some((Cause::Outage, OUTAGE_WAIT_SECS))
        );
        for real in [
            status_error_message(
                reqwest::StatusCode::FORBIDDEN,
                "https://api.github.com/repos/o/r/contents/a",
                "Resource not accessible by integration",
            ),
            status_error_message(
                reqwest::StatusCode::UNPROCESSABLE_ENTITY,
                "https://api.github.com/repos/o/r/git/refs",
                "Reference update failed",
            ),
            "Missing path".to_string(),
        ] {
            let e: Box<dyn std::error::Error + Send + Sync> = real.clone().into();
            assert_eq!(outside_wait(&*e), None, "{real}");
        }
        // A paused pass's error says when it goes on, plainly.
        let paused: Box<dyn std::error::Error + Send + Sync> =
            Box::new(GitHubPaused::after(Cause::RateLimit, 600));
        let (cause, left) = outside_wait(&*paused).unwrap();
        assert_eq!(cause, Cause::RateLimit);
        assert!((600..=606).contains(&left), "{left}");
        assert!(paused
            .to_string()
            .starts_with("Waiting for GitHub's hourly limit; continues by itself at "));
    }

    #[test]
    fn a_limited_installation_is_known_until_its_reset() {
        let now = 10_000;
        assert_eq!(
            limited_until_from(403, None, Some("0"), Some("12000"), now),
            Some(12_000)
        );
        assert_eq!(
            limited_until_from(403, Some("90"), Some("40"), None, now),
            Some(10_090),
            "a secondary limit"
        );
        assert_eq!(limited_until_from(429, None, None, None, now), Some(10_060));
        assert_eq!(limited_until_from(403, None, Some("12"), None, now), None);
        assert_eq!(
            limited_until_from(200, None, Some("0"), Some("12000"), now),
            None
        );
        let inst = 555_000_111;
        assert_eq!(outside_for(inst), None);
        mark_limited(inst, GitHubClient::now_epoch() + 300);
        assert!(outside_for(inst)
            .is_some_and(|(c, s)| c == common::github_wait::Cause::RateLimit && s <= 300));
        mark_limited(inst + 1, GitHubClient::now_epoch().saturating_sub(5));
        assert_eq!(outside_for(inst + 1), None, "a reset in the past is over");
    }

    #[test]
    fn empty_body_keeps_the_status_line() {
        let m = status_error_message(reqwest::StatusCode::BAD_GATEWAY, "u", "  ");
        assert_eq!(m, "HTTP status server error (502 Bad Gateway) for url (u)");
    }

    #[test]
    fn only_a_404_reads_as_not_found() {
        let missing: Box<dyn std::error::Error + Send + Sync> =
            status_error_message(reqwest::StatusCode::NOT_FOUND, "u", "").into();
        assert!(is_not_found(&*missing));
        // A 403 (rate limit, file too large) is a failed read, never "deleted".
        let forbidden: Box<dyn std::error::Error + Send + Sync> =
            status_error_message(reqwest::StatusCode::FORBIDDEN, "u", "too_large").into();
        assert!(!is_not_found(&*forbidden));
    }

    #[test]
    fn background_reads_keep_half_the_budget_for_live_work() {
        let now = 1_000;
        let b = budget_from(Some("core"), Some("2600"), Some("5000"), Some("4000")).unwrap();
        assert_eq!(background_wait(Some(b), now), None);
        // Below half: wait for the reset.
        let low = budget_from(None, Some("2499"), Some("5000"), Some("4000")).unwrap();
        assert_eq!(background_wait(Some(low), now), Some(3000));
        // Past the reset, or never seen: spend, the next response tells.
        assert_eq!(background_wait(Some(low), 5000), None);
        assert_eq!(background_wait(None, now), None);
        // Search and GraphQL budgets are their own, never the core one.
        assert_eq!(
            budget_from(Some("search"), Some("1"), Some("30"), Some("4000")),
            None
        );
        // Every response is recorded per installation.
        let mut h = reqwest::header::HeaderMap::new();
        h.insert("x-ratelimit-remaining", "10".parse().unwrap());
        h.insert("x-ratelimit-limit", "5000".parse().unwrap());
        h.insert("x-ratelimit-reset", "4000".parse().unwrap());
        observe_budget(987_654_321, &h);
        assert_eq!(
            budget_of(987_654_321),
            Some(Budget {
                remaining: 10,
                limit: 5000,
                reset: 4000
            })
        );
        assert_eq!(budget_of(987_654_322), None);
    }

    #[test]
    fn rate_limits_are_told_apart_with_their_wait() {
        let now = 1_000;
        // Primary limit spent: wait until the reset.
        assert_eq!(
            rate_limit_wait(403, None, Some("0"), Some("1300"), "", now),
            Some(301)
        );
        // Secondary limit: retry-after wins.
        assert_eq!(
            rate_limit_wait(
                403,
                Some("45"),
                Some("12"),
                None,
                "You have exceeded a secondary rate limit",
                now
            ),
            Some(45)
        );
        assert_eq!(rate_limit_wait(429, None, None, None, "", now), Some(60));
        // Other refusals are not rate limits.
        assert_eq!(
            rate_limit_wait(
                403,
                None,
                Some("4000"),
                None,
                "Resource not accessible by integration",
                now
            ),
            None
        );
        assert_eq!(rate_limit_wait(404, None, Some("0"), None, "", now), None);

        let typed: Box<dyn std::error::Error + Send + Sync> = Box::new(RateLimited {
            wait_secs: 120,
            message: status_error_message(reqwest::StatusCode::FORBIDDEN, "u", "x"),
        });
        assert_eq!(rate_limited(&*typed), Some(120));
        // Still reads as the status line it carries.
        assert!(typed.to_string().contains("(403 Forbidden)"));
        assert!(!is_not_found(&*typed));
        let text: Box<dyn std::error::Error + Send + Sync> = status_error_message(
            reqwest::StatusCode::FORBIDDEN,
            "u",
            "API rate limit exceeded",
        )
        .into();
        assert_eq!(rate_limited(&*text), Some(60));
        let other: Box<dyn std::error::Error + Send + Sync> =
            status_error_message(reqwest::StatusCode::FORBIDDEN, "u", "too_large").into();
        assert_eq!(rate_limited(&*other), None);
    }
}

#[cfg(test)]
mod file_body_tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn small_file_decodes_from_the_contents_api() {
        // GitHub wraps base64 at 60 columns.
        let data = json!({"size": 11, "encoding": "base64", "sha": "abc",
                          "content": "aGVsbG8g\nd29ybGQ=\n"});
        assert_eq!(
            contents_body("a.txt", &data),
            Ok(ContentsBody::Text("hello world".into()))
        );
    }

    #[test]
    fn large_file_goes_to_the_blob_api_not_an_empty_string() {
        // The prod shape: a 1.2 MB pnpm-lock.yaml comes back with
        // `encoding: none` and an empty body.
        let data = json!({"size": 1_200_000, "encoding": "none", "sha": "b10b", "content": ""});
        assert_eq!(
            contents_body("pnpm-lock.yaml", &data),
            Ok(ContentsBody::Blob("b10b".into()))
        );
        // Same when the content key is missing outright.
        let data = json!({"size": 5, "sha": "b10b"});
        assert_eq!(
            contents_body("x", &data),
            Ok(ContentsBody::Blob("b10b".into()))
        );
        // No sha to fall back to: an error, never "".
        let data = json!({"size": 5, "encoding": "none"});
        assert!(contents_body("x", &data).is_err());
    }

    #[test]
    fn a_genuinely_empty_file_reads_as_empty() {
        let data = json!({"size": 0, "encoding": "base64", "sha": "e69d", "content": ""});
        assert_eq!(
            contents_body("x", &data),
            Ok(ContentsBody::Text(String::new()))
        );
    }

    #[test]
    fn a_directory_is_an_error_not_an_empty_file() {
        assert!(contents_body("src", &json!([{"name": "a.rs"}])).is_err());
    }

    #[test]
    fn blob_decodes_and_refuses_to_come_back_empty() {
        let data = json!({"size": 11, "encoding": "base64", "content": "aGVsbG8g\nd29ybGQ="});
        assert_eq!(blob_text("x", &data).unwrap(), "hello world");
        let data = json!({"size": 3, "encoding": "utf-8", "content": "abc"});
        assert_eq!(blob_text("x", &data).unwrap(), "abc");
        let data = json!({"size": 1_200_000, "encoding": "base64", "content": ""});
        assert!(blob_text("pnpm-lock.yaml", &data).is_err());
        let data = json!({"size": 0, "encoding": "base64", "content": ""});
        assert_eq!(blob_text("x", &data).unwrap(), "");
    }

    #[test]
    fn empty_content_never_replaces_a_file_with_bytes() {
        let refusal = empty_overwrite_refusal("pnpm-lock.yaml", "", Some(1_200_000));
        assert!(refusal
            .as_deref()
            .is_some_and(|m| m.contains("pnpm-lock.yaml") && m.contains("delete it explicitly")));
        // Whitespace is as empty as nothing.
        assert!(empty_overwrite_refusal("a", " \n", Some(10)).is_some());
        // Allowed: real content, a new file, or an already-empty file.
        assert!(empty_overwrite_refusal("a", "x", Some(10)).is_none());
        assert!(empty_overwrite_refusal("a", "", None).is_none());
        assert!(empty_overwrite_refusal("a", "", Some(0)).is_none());
    }

    #[tokio::test]
    async fn non_empty_writes_skip_the_lookup() {
        // No network and no credentials: a lookup here would error.
        let client = GitHubClient::new("1", "", 0, &reqwest::Client::new()).unwrap();
        assert!(client
            .guard_empty_overwrite("o", "r", "a", "main", "content")
            .await
            .is_ok());
        // An empty write that cannot verify the target is refused, not let through.
        assert!(client
            .guard_empty_overwrite("o", "r", "a", "main", "")
            .await
            .is_err());
    }
}

#[cfg(test)]
mod reopen_tests {
    use super::closed_by_a_bot;
    use serde_json::json;

    #[test]
    fn only_a_bot_closed_pr_is_reopened() {
        assert!(closed_by_a_bot(
            &json!({"closed_by": {"login": "app[bot]", "type": "Bot"}})
        ));
        assert!(!closed_by_a_bot(
            &json!({"closed_by": {"login": "someone", "type": "User"}})
        ));
        assert!(!closed_by_a_bot(&json!({"closed_by": null})));
        assert!(!closed_by_a_bot(&json!({})));
    }
}

#[cfg(test)]
mod body_limit_tests {
    use super::*;
    use common::pr_body_fit::{fits, GITHUB_BODY_MAX, GITHUB_TITLE_MAX};
    use serde_json::json;

    fn huge_body() -> String {
        let mut s = String::from(
            "Source ticket: SEC-1\n\n## Summary\n\nFixes 229 advisories.\n\n## Advisory\n\n",
        );
        for i in 0..3000 {
            s.push_str(&format!(
                "- GHSA-{i:04}-aaaa-bbbb · CVSS 7.5 · CWE-400 · published 2026-01-01\n"
            ));
        }
        s.push_str("\n## Verification\n\n- [ ] CI passes\n\n<!-- coderhelm:security -->\n");
        s
    }

    /// A stacked branch deleted after its pull request merged reads 404
    /// "Branch not found": it protects nothing, so the stack pass reads it
    /// as unprotected instead of warning that protection couldn't be read.
    #[test]
    fn a_branch_that_is_gone_is_not_protected() {
        let gone: Result<serde_json::Value, Box<dyn std::error::Error + Send + Sync>> =
            Err("HTTP status client error (404 Not Found) for url (https://api.github.com/repos/acme/web/branches/feature-x): {\"message\":\"Branch not found\"}".into());
        assert!(!protected_of(gone).unwrap());
        assert!(protected_of(Ok(json!({"protected": true}))).unwrap());
        assert!(!protected_of(Ok(json!({"protected": false}))).unwrap());
        let failed: Result<serde_json::Value, Box<dyn std::error::Error + Send + Sync>> =
            Err("HTTP status server error (502 Bad Gateway) for url (https://api.github.com/repos/acme/web/branches/main)".into());
        assert!(protected_of(failed).is_err());
    }

    /// A client whose token is already cached: no app key needed.
    fn client() -> GitHubClient {
        let c = GitHubClient::new("1", "test-key", 0, &reqwest::Client::new()).unwrap();
        *c.token_cache.lock().unwrap() = Some(CachedToken {
            token: "t".into(),
            expires_at: GitHubClient::now_epoch() + 3600,
            permissions: Default::default(),
        });
        c
    }

    /// A server that answers each request with the next status of
    /// `statuses` (the last one again once they run out), counting requests.
    async fn answering(
        statuses: Vec<u16>,
    ) -> (String, std::sync::Arc<std::sync::atomic::AtomicUsize>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let count = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let seen = count.clone();
        tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    return;
                };
                let mut buf = vec![0u8; 1 << 16];
                let _ = sock.read(&mut buf).await;
                let n = seen.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                let status = statuses[n.min(statuses.len() - 1)];
                let body = if status == 200 {
                    "{\"ok\":true}"
                } else {
                    "{\"message\":\"Server Error\"}"
                };
                let head = format!("HTTP/1.1 {status} X\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n", body.len());
                let _ = sock.write_all(head.as_bytes()).await;
                let _ = sock.write_all(body.as_bytes()).await;
                let _ = sock.shutdown().await;
            }
        });
        (format!("http://{addr}"), count)
    }

    /// A cancel right before a push: the blobs, tree and commit made before
    /// it are harmless objects, the branch update after it is never sent, and
    /// the run knows which write it held back. Before `run_stop`, the
    /// branch moved after the person cancelled.
    #[tokio::test]
    async fn a_cancel_right_before_a_push_sends_nothing_that_moves_the_branch() {
        use std::sync::atomic::Ordering;
        let (base, count) = answering(vec![200]).await;
        let stop = common::run_stop::Stop::new("run-1", 0);
        let firing = std::sync::Arc::clone(&stop);
        let c = client();
        common::run_stop::scope(std::sync::Arc::clone(&stop), async {
            c.post(
                &format!("{base}/repos/o/r/git/commits"),
                &json!({"message": "m"}),
            )
            .await
            .unwrap();
            assert_eq!(count.load(Ordering::SeqCst), 1);
            firing.fire();
            let e = c
                .patch(
                    &format!("{base}/repos/o/r/git/refs/heads/coderhelm/fix-1"),
                    &json!({"sha": "abc"}),
                )
                .await
                .unwrap_err();
            assert!(common::run_stop::is_stop(&*e), "{e}");
            let e = c
                .post(
                    &format!("{base}/repos/o/r/issues/1/comments"),
                    &json!({"body": "x"}),
                )
                .await
                .unwrap_err();
            assert!(common::run_stop::is_stop(&*e), "{e}");
            // Reads, and ending our own check run, still go.
            c.get(&format!("{base}/repos/o/r/pulls/1")).await.unwrap();
            c.patch(
                &format!("{base}/repos/o/r/check-runs/9"),
                &json!({"status": "completed"}),
            )
            .await
            .unwrap();
        })
        .await;
        assert_eq!(
            count.load(Ordering::SeqCst),
            3,
            "the push and the comment never reached GitHub"
        );
        assert_eq!(
            stop.held(),
            vec![
                "PATCH /repos/o/r/git/refs/heads/coderhelm/fix-1".to_string(),
                "POST /repos/o/r/issues/1/comments".to_string(),
            ]
        );
    }

    /// GitHub's 502 for a moment (a pull request sync's search, a review
    /// check's listing, a status comment's edit) is sent again and the
    /// caller gets the answer, with no warning for the blip; a call that
    /// creates something is never sent twice.
    #[tokio::test]
    async fn a_moment_of_github_failing_is_sent_again() {
        use std::sync::atomic::Ordering;
        let (base, count) = answering(vec![502, 200]).await;
        let got = client()
            .get(&format!("{base}/repos/o/r/rules/branches/main"))
            .await
            .unwrap();
        assert_eq!(got["ok"], true);
        assert_eq!(count.load(Ordering::SeqCst), 2);

        let (base, count) = answering(vec![502, 503, 200]).await;
        let got = client()
            .patch(
                &format!("{base}/repos/o/r/issues/comments/1"),
                &json!({"body": "x"}),
            )
            .await
            .unwrap();
        assert_eq!(got["ok"], true);
        assert_eq!(count.load(Ordering::SeqCst), 3);

        // Spent: the last failure is the caller's, after three tries.
        let (base, count) = answering(vec![502]).await;
        let e = client()
            .get(&format!("{base}/repos/o/r/pulls/1"))
            .await
            .unwrap_err();
        assert!(e.to_string().contains("502"), "{e}");
        assert_eq!(count.load(Ordering::SeqCst), 3);

        // A create is sent once whatever GitHub answered.
        let (base, count) = answering(vec![502, 200]).await;
        assert!(client()
            .post(
                &format!("{base}/repos/o/r/issues/1/comments"),
                &json!({"body": "x"})
            )
            .await
            .is_err());
        assert_eq!(count.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn only_requests_that_land_the_same_twice_are_sent_again() {
        assert!(retries_safely("GET", "/repos/o/r/pulls", b""));
        assert!(retries_safely(
            "PATCH",
            "/repos/o/r/issues/comments/1",
            b"{}"
        ));
        assert!(retries_safely(
            "POST",
            "/graphql",
            br#"{"query":"query($q: String!) { search(query: $q) { issueCount } }"}"#
        ));
        assert!(!retries_safely(
            "POST",
            "/graphql",
            br#"{"query":"mutation { enablePullRequestAutoMerge(input: {}) { clientMutationId } }"}"#
        ));
        assert!(!retries_safely("POST", "/repos/o/r/pulls", b"{}"));
        assert!(!retries_safely("PUT", "/repos/o/r/pulls/1/merge", b"{}"));
        assert!(!retries_safely(
            "DELETE",
            "/repos/o/r/git/refs/heads/x",
            b""
        ));
    }

    /// A server that keeps each request's body and answers `{"number": 7}`.
    async fn capture() -> (String, std::sync::Arc<Mutex<Vec<String>>>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let seen = std::sync::Arc::new(Mutex::new(Vec::new()));
        let kept = seen.clone();
        tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    return;
                };
                let mut raw = Vec::new();
                let mut buf = vec![0u8; 1 << 16];
                // Headers, then the body to its Content-Length.
                loop {
                    let n = sock.read(&mut buf).await.unwrap_or(0);
                    if n == 0 {
                        break;
                    }
                    raw.extend_from_slice(&buf[..n]);
                    let text = String::from_utf8_lossy(&raw).to_string();
                    if let Some(h) = text.find("\r\n\r\n") {
                        let len = text[..h]
                            .lines()
                            .find_map(|l| {
                                let l = l.to_ascii_lowercase();
                                l.strip_prefix("content-length:")
                                    .map(|v| v.trim().parse::<usize>().unwrap_or(0))
                            })
                            .unwrap_or(0);
                        if raw.len() >= h + 4 + len {
                            kept.lock()
                                .unwrap()
                                .push(String::from_utf8_lossy(&raw[h + 4..]).to_string());
                            break;
                        }
                    }
                }
                let body = "{\"number\":7}";
                let head = format!("HTTP/1.1 201 Created\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n", body.len());
                let _ = sock.write_all(head.as_bytes()).await;
                let _ = sock.write_all(body.as_bytes()).await;
                let _ = sock.shutdown().await;
            }
        });
        (format!("http://{addr}"), seen)
    }

    /// What reaches GitHub for a pull request, a description update, an
    /// issue and a comment is never over GitHub's limit, whatever the
    /// caller wrote; required sections and markers stay.
    #[tokio::test]
    async fn no_write_sends_a_body_over_githubs_limit() {
        let body = huge_body();
        assert!(body.chars().count() > 2 * GITHUB_BODY_MAX);
        let (base, seen) = capture().await;
        let c = client();
        let pr = json!({"title": "t".repeat(400), "body": body, "head": "b", "base": "main", "draft": true});
        let made = c
            .post(&format!("{base}/repos/o/r/pulls"), &pr)
            .await
            .unwrap();
        assert_eq!(made["number"], 7);
        c.patch(&format!("{base}/repos/o/r/pulls/7"), &json!({"body": body}))
            .await
            .unwrap();
        c.post(
            &format!("{base}/repos/o/r/issues/7/comments"),
            &json!({"body": body}),
        )
        .await
        .unwrap();
        c.post_empty(
            &format!("{base}/repos/o/r/issues"),
            &json!({"title": "x", "body": body}),
        )
        .await
        .unwrap();
        let sent = seen.lock().unwrap().clone();
        assert_eq!(sent.len(), 4);
        for raw in sent {
            let v: serde_json::Value = serde_json::from_str(&raw).unwrap();
            let b = v["body"].as_str().unwrap();
            assert!(fits(b), "{} chars sent", b.chars().count());
            assert!(b.starts_with("Source ticket: SEC-1"));
            assert!(b.contains("## Summary\n\nFixes 229 advisories."));
            assert!(b.contains("## Verification\n\n- [ ] CI passes"));
            assert!(b.contains("<!-- coderhelm:security -->"));
            if let Some(t) = v["title"].as_str() {
                assert!(t.chars().count() <= GITHUB_TITLE_MAX);
            }
        }
    }

    #[test]
    fn a_body_within_the_limit_is_sent_unchanged() {
        let p = json!({"title": "fix: x", "body": "Closes #4\n\n## Summary\nx"});
        assert_eq!(bounded_payload(&p), p);
        let p = json!({"sha": "abc", "force": false});
        assert_eq!(bounded_payload(&p), p);
    }

    /// Every request leaves through `send_tracked`, which notes a branch a
    /// successful write moved: a new method that pushes cannot pass it by.
    #[test]
    fn every_push_is_seen_in_one_place() {
        let src = include_str!("github.rs");
        let code = &src[..src.find("#[cfg(test)]\nmod ").unwrap_or(src.len())];
        // Five sends in all: `send_tracked`, two reads that mint the
        // installation's token and name the app, and a script's read-only
        // token minted and revoked (neither touches a branch). Another is a
        // request that could move a branch unseen.
        assert_eq!(code.matches(".send()").count(), 5);
        for raw in [
            "self.http.put(",
            "self.http.delete(",
            "self.http.post(",
            "self.http.patch(",
        ] {
            for (i, _) in code.match_indices(raw) {
                // To the end of the method that builds it.
                let rest = &code[i..];
                let after = &rest[..rest.find("\n    }\n").unwrap_or(rest.len())];
                assert!(
                    after.contains("self.send_tracked(req)"),
                    "a write is built and not sent through send_tracked: {}",
                    after.lines().next().unwrap_or("")
                );
            }
        }
        let tracked = &code[code.find("async fn send_tracked(").unwrap()..];
        let tracked = &tracked[..tracked.find("\n    }\n").unwrap()];
        assert!(tracked.contains("branch_moved_by("));
        assert!(tracked.contains("note_branch_moved("));
        // No pass talks to the refs, contents or merges endpoints itself.
        fn walk(dir: &std::path::Path, out: &mut Vec<std::path::PathBuf>) {
            for e in std::fs::read_dir(dir).unwrap().flatten() {
                let p = e.path();
                if p.is_dir() {
                    walk(&p, out);
                } else if p.extension().is_some_and(|x| x == "rs") {
                    out.push(p);
                }
            }
        }
        let mut files = vec![];
        walk(
            &std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src/passes"),
            &mut files,
        );
        for f in files {
            if f.to_string_lossy().contains("/incidents/") {
                continue;
            }
            let text = std::fs::read_to_string(&f).unwrap();
            // The code, without the file's own tests (which quote GitHub's
            // error messages, URLs and all).
            let text = &text[..text.find("#[cfg(test)]").unwrap_or(text.len())];
            for l in text.lines().filter(|l| !l.trim_start().starts_with("//")) {
                assert!(
                    !(l.contains("api.github.com")
                        && (l.contains("git/refs") || l.contains("/merges"))),
                    "{} moves a branch past the client: {l}",
                    f.display()
                );
            }
        }
    }

    #[test]
    fn a_request_that_moves_a_branch_names_it() {
        let moved = |m: &str, p: &str, b: &str| branch_moved_by(m, p, b.as_bytes());
        let on = |b: &str| Some(("acme".to_string(), "site".to_string(), b.to_string()));
        assert_eq!(
            moved(
                "PATCH",
                "/repos/acme/site/git/refs/heads/coderhelm/sec-1",
                r#"{"sha":"a"}"#
            ),
            on("coderhelm/sec-1")
        );
        assert_eq!(
            moved(
                "POST",
                "/repos/acme/site/git/refs",
                r#"{"ref":"refs/heads/wip/x","sha":"a"}"#
            ),
            on("wip/x")
        );
        assert_eq!(
            moved(
                "PUT",
                "/repos/acme/site/contents/package.json",
                r#"{"branch":"fix","content":""}"#
            ),
            on("fix")
        );
        assert_eq!(
            moved(
                "POST",
                "/repos/acme/site/merges",
                r#"{"base":"fix","head":"main"}"#
            ),
            on("fix")
        );
        // Reads, a deleted branch, a tag, a pull request's body, a commit
        // object: none moves a branch.
        for (m, p, b) in [
            ("GET", "/repos/acme/site/git/refs/heads/fix", ""),
            ("DELETE", "/repos/acme/site/git/refs/heads/fix", ""),
            (
                "POST",
                "/repos/acme/site/git/refs",
                r#"{"ref":"refs/tags/v1","sha":"a"}"#,
            ),
            ("PATCH", "/repos/acme/site/pulls/7", r#"{"body":"x"}"#),
            ("POST", "/repos/acme/site/git/commits", r#"{"message":"x"}"#),
            ("POST", "/app/installations/1/access_tokens", ""),
        ] {
            assert_eq!(moved(m, p, b), None, "{m} {p}");
        }
        note_branch_moved(7, "acme", "site", "fix");
        note_branch_moved(7, "acme", "site", "fix");
        let taken = take_moved_branches();
        assert_eq!(
            taken
                .iter()
                .filter(|m| m.branch == "fix" && m.installation_id == 7)
                .count(),
            1
        );
    }

    #[test]
    fn every_way_to_write_a_branch_names_it() {
        let w = |m: &str, p: &str, b: &str| branch_written_by(m, p, b.as_bytes());
        let on = |b: &str| {
            Some(Written::Branch {
                owner: "acme".into(),
                repo: "site".into(),
                branch: b.into(),
            })
        };
        for (m, p, b) in [
            (
                "PATCH",
                "git/refs/heads/main",
                r#"{"sha":"a","force":true}"#,
            ),
            ("PATCH", "git/refs/heads/m%61in", r#"{"sha":"a"}"#),
            ("DELETE", "git/refs/heads/main", ""),
            ("POST", "git/refs", r#"{"ref":"refs/heads/main","sha":"a"}"#),
            ("PUT", "contents/a.txt", r#"{"branch":"main"}"#),
            ("DELETE", "contents/a.txt", r#"{"branch":"main"}"#),
            ("POST", "merges", r#"{"base":"main","head":"x"}"#),
            ("POST", "merge-upstream", r#"{"branch":"main"}"#),
            ("PUT", "contents/a.txt", r#"{"branch":"refs/heads/main"}"#),
            ("POST", "merges", r#"{"base":"refs/heads/main","head":"x"}"#),
            ("POST", "branches/main/rename", r#"{"new_name":"x"}"#),
        ] {
            let path = format!("/repos/acme/site/{p}");
            assert_eq!(w(m, &path, b), on("main"), "{m} {p}");
        }
        assert_eq!(
            w("PATCH", "/repos/acme/site/git/refs/heads/fix%2Fa", ""),
            on("fix/a")
        );
        // GitHub takes the default branch where none is named.
        for (m, p, b) in [
            ("PUT", "/repos/acme/site/contents/a.txt", "{}"),
            ("POST", "/repos/acme/site/git/refs", ""),
            ("PUT", "/repos/acme/site/pulls/7/update-branch", ""),
            (
                "POST",
                "/graphql",
                r#"{"query":"mutation { createCommitOnBranch(input: $i) { clientMutationId } }"}"#,
            ),
        ] {
            assert_eq!(w(m, p, b), Some(Written::Unnamed), "{m} {p}");
        }
        for (m, p, b) in [
            ("GET", "/repos/acme/site/git/refs/heads/main", ""),
            (
                "POST",
                "/repos/acme/site/git/refs",
                r#"{"ref":"refs/tags/v1"}"#,
            ),
            ("PATCH", "/repos/acme/site/git/refs/coderhelm/kept", ""),
            ("PUT", "/repos/acme/site/pulls/7/merge", r#"{"sha":"a"}"#),
            ("POST", "/repos/acme/site/git/commits", "{}"),
            (
                "POST",
                "/graphql",
                r#"{"query":"mutation { resolveReviewThread }"}"#,
            ),
            (
                "POST",
                "/graphql",
                r#"{"query":"query { viewer }","variables":{"q":"updateRef"}}"#,
            ),
        ] {
            assert_eq!(w(m, p, b), None, "{m} {p}");
        }
    }

    /// Every method that writes a body sends it through `post`, `patch` or
    /// `post_empty`, which bound it: none builds its own request around it.
    #[test]
    fn every_body_write_goes_through_the_bound() {
        let src = include_str!("github.rs");
        for f in [
            "pub async fn create_pull_request(",
            "pub async fn update_pr_body(",
            "pub async fn create_issue(",
            "pub async fn create_labelled_issue(",
            "pub async fn create_issue_comment(",
            "pub async fn edit_issue_comment(",
            "pub async fn create_pr_review(",
            "pub async fn create_pr_review_inline(",
        ] {
            let at = src.find(f).unwrap_or_else(|| panic!("{f} is gone"));
            let rest = &src[at..];
            let end = rest[1..]
                .find("\n    pub async fn ")
                .map_or(rest.len(), |i| i + 1);
            let body = &rest[..end];
            assert!(
                body.contains("self.post(") || body.contains("self.patch("),
                "{f} sends its body some other way"
            );
        }
        for send in ["async fn post(", "async fn patch(", "async fn post_empty("] {
            let at = src.find(send).unwrap();
            let rest = &src[at..at + 600];
            // Bounded, and held for a public repository first.
            let flat: String = rest.split_whitespace().collect();
            assert!(flat.contains("self.refill_for(url).await;"), "{send}");
            assert!(
                flat.contains("bounded_payload(body)")
                    || flat.contains(
                        "bounded_payload(&public_payload(self.installation_id,url,body,))"
                    ),
                "{send}"
            );
        }
    }

    /// Whether `public_payload`, as the client's code (not its tests)
    /// defines it, ends in `common::outbound_text::scrub_payload`.
    fn public_payload_scrubs(src: &str) -> bool {
        let code = src.split("\n#[cfg(test)]\nmod ").next().unwrap_or("");
        let Some(at) = code.find("pub fn public_payload(") else {
            return false;
        };
        let body = &code[at..];
        let body = &body[..body.find("\n}\n").unwrap_or(body.len())];
        let flat: String = body.split_whitespace().collect();
        flat.contains("common::outbound_text::scrub_payload(&held_for_public(installation,url,v))")
    }

    /// Every write's texts lose an install's ids on any repository, public
    /// or private: `public_payload` ends in the scrub, and a body sent
    /// around it carries no text (`common::outbound_text`).
    #[test]
    fn every_write_loses_install_ids() {
        let src = include_str!("github.rs");
        assert!(
            public_payload_scrubs(src),
            "public_payload no longer ends in the scrub"
        );
        // The check can fail: a copy whose public_payload skips the scrub
        // is refused (the tests below this line are not what is read).
        let bypassed = src.replacen(
            "common::outbound_text::scrub_payload(&held_for_public(installation, url, v))",
            "held_for_public(installation, url, v)",
            1,
        );
        assert_ne!(bypassed, src, "the planted bypass found its line");
        assert!(!public_payload_scrubs(&bypassed));
        let url = "https://api.github.com/repos/acme/web/pulls";
        let body = serde_json::json!({
            "title": "Fix the lint job 314159265358",
            "head": "fix-lint",
            "body": "[log](https://github.com/acme/web/actions/runs/31415926535/job/314159265358) · [run log](https://app.example.com/runs/detail?id=01HZX3K9QW7E5R2T8Y4V6P1M0N)",
        });
        let sent = bounded_payload(&public_payload(4242, url, &body));
        assert_eq!(sent["title"], "Fix the lint job (id left out)");
        assert_eq!(sent["body"], "log · run log");
        assert_eq!(sent["head"], "fix-lint");
        // A merge's message too.
        let merge = public_payload(
            4242,
            "https://api.github.com/repos/acme/web/merges",
            &serde_json::json!({"base": "a", "head": "b", "commit_message": "Merge for TEAM#a1b2c3"}),
        );
        assert_eq!(merge["commit_message"], "Merge for (id left out)");
    }
}

#[cfg(test)]
pub(crate) mod budget_tests {
    use super::*;
    use crate::clients::github_budget as ledger;
    use common::github_budget::caller as who;

    pub(crate) fn client(installation_id: u64) -> GitHubClient {
        let c =
            GitHubClient::new("1", "test-key", installation_id, &reqwest::Client::new()).unwrap();
        *c.token_cache.lock().unwrap() = Some(CachedToken {
            token: "t".into(),
            expires_at: GitHubClient::now_epoch() + 3600,
            permissions: Default::default(),
        });
        c
    }

    /// A GitHub that answers a read with a validator and its budget, the
    /// same read asked conditionally with 304, and `/spent` with the hourly
    /// limit used up. Returns its address and how many requests reached it.
    pub(crate) async fn github(remaining: u64) -> (String, Arc<std::sync::atomic::AtomicUsize>) {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let hits = Arc::new(AtomicUsize::new(0));
        let counted = hits.clone();
        let reset = GitHubClient::now_epoch() + 731;
        tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    return;
                };
                let mut buf = vec![0u8; 1 << 14];
                let n = sock.read(&mut buf).await.unwrap_or(0);
                let text = String::from_utf8_lossy(&buf[..n]).to_ascii_lowercase();
                counted.fetch_add(1, Ordering::SeqCst);
                let budget = |left: u64| {
                    format!(
                        "x-ratelimit-resource: core\r\nx-ratelimit-limit: 5000\r\n\
                         x-ratelimit-remaining: {left}\r\nx-ratelimit-reset: {reset}\r\n"
                    )
                };
                let out = if text.starts_with("get /spent") {
                    let body = "{\"message\":\"API rate limit exceeded for installation.\"}";
                    format!(
                        "HTTP/1.1 403 Forbidden\r\n{}content-type: application/json\r\n\
                         content-length: {}\r\nconnection: close\r\n\r\n{body}",
                        budget(0),
                        body.len()
                    )
                } else if text.contains("if-none-match: \"v1\"") {
                    format!(
                        "HTTP/1.1 304 Not Modified\r\n{}connection: close\r\n\r\n",
                        budget(remaining)
                    )
                } else {
                    let body = "{\"state\":\"open\"}";
                    format!(
                        "HTTP/1.1 200 OK\r\netag: \"v1\"\r\n{}content-type: application/json\r\n\
                         content-length: {}\r\nconnection: close\r\n\r\n{body}",
                        budget(remaining),
                        body.len()
                    )
                };
                let _ = sock.write_all(out.as_bytes()).await;
                let _ = sock.shutdown().await;
            }
        });
        (format!("http://{addr}"), hits)
    }

    /// A read of `url` as any of the client's reads makes it.
    pub(crate) async fn read(
        c: &GitHubClient,
        url: &str,
    ) -> Result<serde_json::Value, Box<dyn std::error::Error + Send + Sync>> {
        c.get(url).await
    }

    pub(crate) fn counts(installation_id: u64) -> HashMap<&'static str, ledger::Counts> {
        ledger::drain_of(installation_id)
            .into_iter()
            .flat_map(|u| u.counts)
            .collect()
    }

    /// A read asked again with its validator comes back 304: nothing
    /// changed, and it isn't counted against the budget.
    #[tokio::test]
    async fn an_unchanged_read_is_asked_conditionally_and_costs_nothing() {
        use std::sync::atomic::Ordering;
        let id = 920_001;
        let (base, hits) = github(4_000).await;
        let c = client(id);
        let url = format!("{base}/repos/o/r/pulls/7");
        ledger::scoped(who::SWEEP_PR_WATCH, async {
            c.record_validators();
            let pr = c.get(&url).await.unwrap();
            assert_eq!(pr["state"], "open");
            let validators = c.take_validators();
            assert_eq!(validators, vec![(url.clone(), "\"v1\"".to_string())]);
            // Not recording any more. The same read again is asked with its
            // validator, comes back 304 and reads as it did.
            assert_eq!(c.get(&url).await.unwrap()["state"], "open");
            assert!(c.take_validators().is_empty());

            assert!(c.unchanged(&validators).await);
            // A validator GitHub doesn't know is a changed read.
            let moved = vec![(url.clone(), "\"v0\"".to_string())];
            assert!(!c.unchanged(&moved).await);
            // Nothing to ask is not "unchanged".
            assert!(!c.unchanged(&[]).await);
        })
        .await;
        assert_eq!(hits.load(Ordering::SeqCst), 4);
        let spent = counts(id);
        assert_eq!(
            spent[who::SWEEP_PR_WATCH],
            ledger::Counts {
                sent: 2,
                not_modified: 2,
                ..Default::default()
            }
        );
        // The budget the responses reported is the one every caller reads.
        assert_eq!(budget_of(id).unwrap().remaining, 4_000);
    }

    /// Below the runs' share, a sweep's request never leaves; a run's does.
    #[tokio::test]
    async fn a_sweep_request_is_not_sent_into_the_share_kept_for_runs() {
        use std::sync::atomic::Ordering;
        let id = 920_002;
        let (base, hits) = github(2_000).await;
        let c = client(id);
        let url = format!("{base}/repos/o/r/pulls/7");
        // The first response tells the budget: 2,000 of 5,000 left.
        ledger::scoped(who::RUN, async { c.get(&url).await.unwrap() }).await;
        assert_eq!(hits.load(Ordering::SeqCst), 1);
        let e = ledger::scoped(who::SWEEP_SECURITY, async { c.get(&url).await })
            .await
            .unwrap_err();
        assert_eq!(
            hits.load(Ordering::SeqCst),
            1,
            "the sweep's read never left"
        );
        // It reads as the limit, with the wait until the reset.
        let wait = rate_limited(&*e).expect("a rate limit");
        assert!((700..=731).contains(&wait), "{wait}");
        assert_eq!(
            outside_wait(&*e).map(|(c, _)| c),
            Some(common::github_wait::Cause::RateLimit)
        );
        assert!(c.held_as(who::SWEEP_SECURITY));
        // Work a person waits on still goes.
        for caller in [who::RUN, who::FIX_ROUND, who::REVIEW] {
            ledger::scoped(caller, async { c.get(&url).await.unwrap() }).await;
            assert!(!c.held_as(caller));
        }
        assert_eq!(hits.load(Ordering::SeqCst), 4);
        let spent = counts(id);
        assert_eq!(spent[who::SWEEP_SECURITY].held, 1);
        assert_eq!(spent[who::SWEEP_SECURITY].sent, 0);
        // The run's second read of the same pull request came back 304.
        assert_eq!(spent[who::RUN].sent, 1);
        assert_eq!(spent[who::RUN].not_modified, 1);
    }

    /// The same read made again by any code in the process is asked
    /// conditionally and costs nothing while it is unchanged; a read named
    /// by a full commit SHA is never asked twice; a write is never kept.
    #[tokio::test]
    async fn a_read_made_before_costs_nothing_and_one_that_cant_change_is_not_asked_again() {
        use std::sync::atomic::Ordering;
        let id = 920_004;
        let (base, hits) = github(4_000).await;
        let pr = format!("{base}/repos/o/r/pulls/9");
        let blob = format!("{base}/repos/o/r/git/blobs/0123456789abcdef0123456789abcdef01234567");
        ledger::scoped(who::RUN, async {
            // Two clients, as two passes of one step make: one process.
            for c in [client(id), client(id)] {
                for _ in 0..3 {
                    assert_eq!(c.get(&pr).await.unwrap()["state"], "open");
                    assert_eq!(c.get(&blob).await.unwrap()["state"], "open");
                }
            }
            // Another installation's reads are its own.
            let other = client(id + 1);
            other.get(&pr).await.unwrap();
        })
        .await;
        // The pull request: once whole, five times 304. The blob: once.
        // The other installation: once.
        assert_eq!(hits.load(Ordering::SeqCst), 1 + 5 + 1 + 1);
        let spent = counts(id);
        assert_eq!(
            spent[who::RUN],
            ledger::Counts {
                sent: 2,
                not_modified: 5,
                cached: 5,
                ..Default::default()
            }
        );
        counts(id + 1);
        let routes = ledger::drain_routes(id);
        assert_eq!(
            ledger::routes_field(&routes),
            "run GET /repos/:o/:r/git/blobs/:sha=1; run GET /repos/:o/:r/pulls/:n=1"
        );
        ledger::drain_routes(id + 1);
    }

    /// Once GitHub says the hour's budget is gone, no caller sends another
    /// request until the reset: each gets the limit, with the wait, at once.
    #[tokio::test]
    async fn after_the_limit_is_met_nothing_is_sent_until_the_reset() {
        use std::sync::atomic::Ordering;
        let id = 920_003;
        let (base, hits) = github(0).await;
        let c = client(id);
        let first = ledger::scoped(who::FIX_ROUND, async {
            c.get(&format!("{base}/spent")).await
        })
        .await
        .unwrap_err();
        let wait = rate_limited(&*first).expect("the limit");
        assert!((700..=732).contains(&wait), "{wait}");
        assert_eq!(hits.load(Ordering::SeqCst), 1);
        for caller in [who::FIX_ROUND, who::RUN, who::SWEEP_PR_WATCH] {
            let e = ledger::scoped(caller, async {
                c.get(&format!("{base}/repos/o/r/git/ref/heads/b")).await
            })
            .await
            .unwrap_err();
            let again = rate_limited(&*e).expect("the limit, not a failure");
            assert!((690..=732).contains(&again), "{again}");
            assert!(e.to_string().contains("rate limit"));
        }
        assert_eq!(
            hits.load(Ordering::SeqCst),
            1,
            "one refusal, not one per call"
        );
        assert!(ledger::limited_until(id, GitHubClient::now_epoch()).is_some());
        let spent = counts(id);
        assert_eq!(spent[who::FIX_ROUND].limited, 1);
        assert_eq!(spent[who::FIX_ROUND].held, 1);
        assert_eq!(spent[who::RUN].held, 1);
    }

    /// A search or secondary limit passes in a minute: it never stops the
    /// installation's other requests for the hour.
    #[test]
    fn only_the_hourly_rest_budget_stops_every_request() {
        assert!(core_spent(403, Some("core"), Some("0")));
        assert!(core_spent(403, None, Some("0")));
        assert!(core_spent(429, Some("core"), Some("0")));
        assert!(!core_spent(403, Some("search"), Some("0")));
        assert!(!core_spent(403, Some("graphql"), Some("0")));
        assert!(!core_spent(403, Some("core"), Some("12")));
        assert!(!core_spent(403, Some("core"), None));
        assert!(!core_spent(404, Some("core"), Some("0")));
    }
}

/// A person's command is answered with the same reaction calls the gateway
/// acknowledged it with (`common::review_ack`).
impl common::review_ack::Reactions for GitHubClient {
    async fn add(
        &self,
        owner: &str,
        repo: &str,
        ack: &common::review_ack::Ack,
        content: &str,
    ) -> Option<u64> {
        match self
            .add_reaction(owner, repo, ack.comment_id, ack.line, content)
            .await
        {
            Ok(v) => v["id"].as_u64(),
            Err(e) => {
                tracing::warn!(owner, repo, comment = ack.comment_id, error = %e, "Could not react to the comment");
                None
            }
        }
    }

    async fn remove(
        &self,
        owner: &str,
        repo: &str,
        ack: &common::review_ack::Ack,
        id: u64,
    ) -> bool {
        self.remove_reaction(owner, repo, ack.comment_id, ack.line, id)
            .await
            .is_ok()
    }
}
