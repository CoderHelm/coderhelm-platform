//! Stacked pull requests whose base already merged.
//!
//! A pull request stacked on another targets that pull request's branch.
//! GitHub moves it to the merged pull request's base only when that branch
//! is deleted; CoderHelm never deleted a branch after its merge, so a
//! stacked pull request kept a base nothing reads any more, and the merge
//! gate merged it there: "merged", and none of it on the default branch.
//!
//! Three places close that:
//!
//! - [`on_merged`]: when a pull request merges (CoderHelm's, or anyone's
//!   where the repository's `retarget_stacked` setting says so), each open
//!   pull request based on its branch moves to its base, the new base is
//!   merged into it (GitHub's merge, a signed commit; a conflict goes to the
//!   merge gate's own conflict path), and it is reviewed again there. A
//!   branch that is CoderHelm's goes once nothing is based on it.
//! - [`gate`]: the merge gate never merges into a branch that is not the
//!   default branch (nor the configured release branch) when that branch is
//!   the head of a pull request that already merged and nothing reads it
//!   any more. It moves the pull request first and waits for the review on
//!   the new base; where the merged pull request was a person's and the
//!   setting is off, it holds it for a person to move instead.
//! - [`sweep_repo`]: on the pull request watch sweep, open pull requests
//!   still based on such a branch are moved, and a pull request CoderHelm
//!   merged into one in the last [`WINDOW_DAYS`] days gets a
//!   "Land #N on main" pull request with its change picked onto the branch
//!   the dead one merged into. Nothing is opened when that branch already
//!   holds the change. Each landing is claimed once, the claim goes back
//!   when the landing fails, and a sweep opens at most [`MAX_LANDINGS`] per
//!   repository.
//!
//! A branch is still read, so never dead, while an open pull request comes
//! from it, while it is protected, or once it was the head of more than one
//! merged pull request: a long-lived branch such as `develop`.

use std::collections::{BTreeMap, HashMap};

use serde_json::Value;
use tracing::{info, warn};

use crate::clients::github::GitHubClient;
use crate::WorkerState;

pub type Error = Box<dyn std::error::Error + Send + Sync>;

/// Merged pull requests this recent are looked at for a lost merge.
pub const WINDOW_DAYS: i64 = 30;
/// Landing pull requests one sweep opens per repository.
pub const MAX_LANDINGS: usize = 3;
/// Pull requests moved per merge, or per repository per sweep.
pub const MAX_RETARGETS: usize = 20;
/// How far a chain of merged branches is followed to a live one.
pub const MAX_HOPS: usize = 5;
/// The branch a landing pull request comes from.
pub const LAND_PREFIX: &str = "coderhelm/land-";
/// A landing claim outlives the window it is looked for in.
pub const LAND_CLAIM_SECS: u64 = 40 * 86_400;
/// Repositories one sweep looks at, all teams together.
pub const MAX_REPOS: usize = 20;
/// GitHub requests one repository's look may cost.
pub const SWEEP_REQUESTS: u64 = 12;

// ─── Pure reads ─────────────────────────────────────────────────────────────

fn s<'a>(v: &'a Value, ptr: &str) -> &'a str {
    v.pointer(ptr).and_then(Value::as_str).unwrap_or("")
}

/// CoderHelm's own account.
pub fn is_own(login: &str) -> bool {
    common::stale_prs::is_own(login)
}

/// The pull request's branch is in the repository it targets (not a fork).
pub fn same_repo(pr: &Value) -> bool {
    let head = s(pr, "/head/repo/full_name");
    !head.is_empty() && head.eq_ignore_ascii_case(s(pr, "/base/repo/full_name"))
}

fn ts(v: &Value) -> Option<i64> {
    v.as_str()
        .and_then(|t| chrono::DateTime::parse_from_rfc3339(t).ok())
        .map(|t| t.timestamp())
}

/// One merged pull request, as far as the stack cares.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Merged {
    pub number: u64,
    /// Its head branch: dead once it merged.
    pub branch: String,
    /// The branch it merged into.
    pub into: String,
    pub merged_at: i64,
    /// Its head commit when it merged.
    pub head_sha: String,
    pub author: String,
    pub title: String,
}

/// Pure: a closed pull request that merged, from this repository's branch.
pub fn merged_of(pr: &Value) -> Option<Merged> {
    let merged_at = ts(&pr["merged_at"])?;
    if !same_repo(pr) {
        return None;
    }
    Some(Merged {
        number: pr["number"].as_u64()?,
        branch: s(pr, "/head/ref").to_string(),
        into: s(pr, "/base/ref").to_string(),
        merged_at,
        head_sha: s(pr, "/head/sha").to_string(),
        author: s(pr, "/user/login").to_string(),
        title: s(pr, "/title").to_string(),
    })
    .filter(|m| !m.branch.is_empty() && !m.into.is_empty())
}

/// Pure: may CoderHelm move what is stacked on this merged pull request?
/// Always for its own; for a person's only where the repository says so.
pub fn may_retarget(merged: &Value, setting: bool) -> bool {
    merged["merged"].as_bool() == Some(true)
        && same_repo(merged)
        && (is_own(s(merged, "/user/login")) || setting)
}

/// Pure: the open pull requests based on `branch`.
pub fn stacked_on<'a>(open: &'a [Value], branch: &str) -> Vec<&'a Value> {
    open.iter()
        .filter(|p| s(p, "/base/ref") == branch && !branch.is_empty())
        .take(MAX_RETARGETS)
        .collect()
}

/// Pure: the merged pull request's branch may go: it is CoderHelm's (its
/// pull request, in this repository, not the default or release branch)
/// and no open pull request is based on it any more.
pub fn may_delete(merged: &Value, default: &str, release: Option<&str>, open: &[Value]) -> bool {
    let branch = s(merged, "/head/ref");
    is_own(s(merged, "/user/login"))
        && same_repo(merged)
        && !branch.is_empty()
        && branch != default
        && Some(branch) != release
        && !open.iter().any(|p| s(p, "/base/ref") == branch)
}

/// Pure: a base the gate merges into without asking.
pub fn live_by_name(base: &str, default: &str, release: Option<&str>) -> bool {
    base == default || Some(base) == release
}

/// Pure: the branches whose pull request merged, by branch. A branch that
/// was the head of more than one merged pull request is a long-lived one
/// (a `develop` released into `main` again and again) that keeps taking
/// work, never a stacked base: it is left out.
pub fn dead_branches(closed: &[Value]) -> BTreeMap<String, Merged> {
    let mut out: BTreeMap<String, Merged> = BTreeMap::new();
    let mut reused: Vec<String> = Vec::new();
    for m in closed.iter().filter_map(merged_of) {
        if out.get(&m.branch).is_some_and(|had| had.number != m.number) {
            reused.push(m.branch.clone());
        } else {
            out.insert(m.branch.clone(), m);
        }
    }
    for b in reused {
        out.remove(&b);
    }
    out
}

/// Pure: an open pull request from `branch` (in this repository) carries
/// it on, so the branch is still read whatever merged from it before.
pub fn carried_on(branch: &str, open: &[Value]) -> bool {
    !branch.is_empty()
        && open
            .iter()
            .any(|p| same_repo(p) && s(p, "/head/ref") == branch)
}

/// Pure: may the stack code act on what sits on `under`'s branch? Always
/// when CoderHelm opened `under`; for a person's only where the
/// repository's `retarget_stacked` setting says so.
pub fn may_act_on(under: &Merged, setting: bool) -> bool {
    is_own(&under.author) || setting
}

/// A branch whose pull request merged is still read when an open pull
/// request carries it on or the branch is protected (a long-lived branch
/// the team keeps). A failed protection lookup counts as read: nothing is
/// moved or landed on a guess.
async fn still_read<R: Repo + ?Sized>(r: &R, branch: &str, open: &[Value]) -> bool {
    carried_on(branch, open) || r.protected(branch).await
}

/// Pure: where a pull request based on `base` belongs: along the merged
/// branches (`dead`) to the first live one, at most [`MAX_HOPS`] steps.
pub fn live_base(
    base: &str,
    default: &str,
    release: Option<&str>,
    dead: &BTreeMap<String, Merged>,
) -> String {
    let mut at = base.to_string();
    for _ in 0..MAX_HOPS {
        if live_by_name(&at, default, release) {
            break;
        }
        match dead.get(&at) {
            Some(m) => at = m.into.clone(),
            None => break,
        }
    }
    at
}

/// A pull request merged into a branch that was already dead: its change
/// never reached `target`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Lost {
    pub pr: Merged,
    /// The pull request whose branch it merged into, merged before it.
    pub under: Merged,
    /// Where the change belongs.
    pub target: String,
}

/// Pure: the lost merges among `closed` (merged by anyone so far; the
/// caller keeps the ones CoderHelm merged): merged inside the window into a
/// branch whose own pull request had merged before.
pub fn lost(
    closed: &[Value],
    dead: &BTreeMap<String, Merged>,
    now: i64,
    default: &str,
    release: Option<&str>,
) -> Vec<Lost> {
    let mut out: Vec<Lost> = closed
        .iter()
        .filter_map(merged_of)
        .filter(|m| now - m.merged_at <= WINDOW_DAYS * 86_400)
        .filter(|m| !live_by_name(&m.into, default, release))
        .filter_map(|m| {
            let under = dead.get(&m.into)?.clone();
            (under.merged_at < m.merged_at).then(|| Lost {
                target: live_base(&under.into, default, release, dead),
                under,
                pr: m,
            })
        })
        .collect();
    out.sort_by_key(|l| l.pr.merged_at);
    out
}

pub fn land_branch(n: u64) -> String {
    format!("{LAND_PREFIX}{n}")
}

pub fn land_title(l: &Lost) -> String {
    format!("Land #{} on {}", l.pr.number, l.target)
}

/// The landing commit's message.
pub fn land_message(l: &Lost) -> String {
    format!(
        "Land #{} on {}\n\n#{} merged into `{}` after #{} had merged that branch into `{}`, \
         so its change never reached `{}`. This is that change, picked onto `{}`.",
        l.pr.number,
        l.target,
        l.pr.number,
        l.pr.into,
        l.under.number,
        l.under.into,
        l.target,
        l.target
    )
}

pub fn land_body(l: &Lost) -> String {
    format!(
        "## Summary\n\n#{n} (\"{title}\") was merged into `{dead}`, the branch of #{under}. \
         #{under} had already merged into `{into}`, so nothing read `{dead}` any more and #{n}'s \
         change never reached `{target}`.\n\n## Changes\n\n#{n}'s own change, picked onto \
         `{target}` in one commit.\n\n## Verification\n\nThe pick is GitHub's own three way merge \
         of #{n}'s head onto `{target}`, from the point #{n} last shared with #{under}. It \
         changes `{target}`, so the change was not there yet.",
        n = l.pr.number,
        title = l.pr.title.replace('"', "'"),
        dead = l.pr.into,
        under = l.under.number,
        into = l.under.into,
        target = l.target,
    )
}

/// The lost pull request's number in a `land#N` claim key.
fn land_number(key: &str) -> u64 {
    key.strip_prefix("land#")
        .and_then(|n| n.parse().ok())
        .unwrap_or(0)
}

/// The claim that makes one landing pull request per lost merge, ever.
pub fn land_claim_sk(owner: &str, repo: &str, n: u64) -> String {
    format!(
        "STACKLAND#{}/{}#{n}",
        owner.to_ascii_lowercase(),
        repo.to_ascii_lowercase()
    )
}

/// The merge gate's status line for a pull request it moved.
pub fn moved_line(from: &str, under: u64, to: &str) -> String {
    format!(
        "`{from}` is the branch of #{under}, which already merged into `{to}`, so nothing \
         merged into `{from}` reaches `{to}`. CoderHelm moved this pull request to `{to}`, \
         brings `{to}` in, and merges once the review of it there clears"
    )
}

// ─── What the work needs from GitHub and storage ────────────────────────────

/// How bringing the new base in went.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BaseIn {
    /// Merged in (GitHub's merge commit): the new head.
    Merged(String),
    /// It conflicts: the merge gate's conflict path takes it.
    ToGate,
    /// A fork's branch: nothing CoderHelm can push.
    Fork,
    Failed(String),
}

/// How picking a lost change onto its target went.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Picked {
    /// The target already holds the change: nothing to land.
    Already,
    /// The change is on this new branch, one commit past the target.
    Branch(String),
    /// It conflicts with the target: nothing pushed.
    Conflict,
}

#[async_trait::async_trait]
pub trait Repo: Send + Sync {
    async fn default_branch(&self) -> Result<String, Error>;
    /// The configured release branch, if one is set.
    async fn release_branch(&self) -> Option<String>;
    async fn pull(&self, n: u64) -> Result<Value, Error>;
    async fn open_pulls(&self) -> Result<Vec<Value>, Error>;
    /// Recently closed pull requests, newest first.
    async fn closed_pulls(&self) -> Result<Vec<Value>, Error>;
    /// Closed pull requests whose head is `branch`.
    async fn closed_from(&self, branch: &str) -> Result<Vec<Value>, Error>;
    async fn set_base(&self, n: u64, base: &str) -> Result<(), Error>;
    async fn bring_base_in(&self, pr: &Value, base: &str) -> BaseIn;
    /// CoderHelm reviews the pull request again (at `head`, on its new base).
    async fn review(&self, pr: &Value, head: &str);
    /// Deletes `branch`, only while it is still at `at` (`None`: a branch
    /// CoderHelm made itself a moment ago).
    async fn delete_branch(&self, branch: &str, at: Option<&str>) -> Result<(), Error>;
    /// `l`'s change (its head past the point it last shared with the
    /// branch it was stacked on) picked onto `l.target`, on `branch`.
    async fn pick(&self, l: &Lost, branch: &str, message: &str) -> Result<Picked, Error>;
    async fn open_pr(&self, title: &str, body: &str, head: &str, base: &str) -> Result<u64, Error>;
    /// Whether the branch is protected; true when that cannot be read.
    async fn protected(&self, branch: &str) -> bool;
    /// Once per key, ever: false when claimed before.
    async fn claim(&self, key: &str) -> bool;
    /// Gives a claim back, so a landing that failed is tried again.
    async fn release(&self, key: &str);
    /// Whether people's merges move what is stacked on them too.
    fn retarget_setting(&self) -> bool;
}

/// One pull request moved, and how its new base came in.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Moved {
    pub pr: u64,
    pub from: String,
    pub to: String,
    pub base_in: BaseIn,
}

async fn move_one<R: Repo + ?Sized>(r: &R, pr: &Value, to: &str) -> Result<Moved, Error> {
    let n = pr["number"].as_u64().unwrap_or(0);
    let from = s(pr, "/base/ref").to_string();
    r.set_base(n, to).await?;
    let base_in = r.bring_base_in(pr, to).await;
    match &base_in {
        BaseIn::Merged(head) => r.review(pr, head).await,
        BaseIn::Fork | BaseIn::Failed(_) => r.review(pr, s(pr, "/head/sha")).await,
        BaseIn::ToGate => {}
    }
    info!(pr = n, %from, %to, ?base_in, "Moved a stacked pull request off a merged branch");
    Ok(Moved {
        pr: n,
        from,
        to: to.to_string(),
        base_in,
    })
}

/// What a merge did to the pull requests stacked on it.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct AfterMerge {
    pub moved: Vec<Moved>,
    pub deleted: bool,
}

/// A pull request merged: each open pull request based on its branch moves
/// to its base, and the branch goes when it is CoderHelm's.
pub async fn on_merged<R: Repo + ?Sized>(r: &R, merged: &Value) -> Result<AfterMerge, Error> {
    let mut out = AfterMerge::default();
    if !may_retarget(merged, r.retarget_setting()) {
        return Ok(out);
    }
    let branch = s(merged, "/head/ref").to_string();
    let to = s(merged, "/base/ref").to_string();
    let open = r.open_pulls().await?;
    let stacked = stacked_on(&open, &branch);
    // A long-lived branch merging (a `develop` released into `main`) is
    // still read: what is based on it stays.
    if !stacked.is_empty() && still_read(r, &branch, &open).await {
        return Ok(out);
    }
    if !stacked.is_empty() {
        // The merge itself counts even before GitHub's list shows it.
        let mut from = r.closed_from(&branch).await?;
        from.push(merged.clone());
        if !dead_branches(&from).contains_key(&branch) {
            return Ok(out);
        }
    }
    for pr in stacked {
        match move_one(r, pr, &to).await {
            Ok(m) => out.moved.push(m),
            Err(e) => {
                warn!(pr = pr["number"].as_u64().unwrap_or(0), error = %e, "Could not move a stacked pull request");
            }
        }
    }
    let default = r.default_branch().await?;
    let release = r.release_branch().await;
    // Read again: only a branch nothing is based on any more goes.
    let open = r.open_pulls().await?;
    if may_delete(merged, &default, release.as_deref(), &open) {
        // At the merged head only: a commit pushed after the merge is nowhere
        // else.
        match r.delete_branch(&branch, Some(s(merged, "/head/sha"))).await {
            Ok(()) => out.deleted = true,
            Err(e) => warn!(%branch, error = %e, "Could not delete a merged branch"),
        }
    }
    Ok(out)
}

/// What the merge gate found about the base.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Gate {
    /// A base merging into reaches what it should.
    Live,
    /// The base was a merged pull request's branch: moved to `to`.
    Moved { under: u64, moved: Moved },
    /// The base was the branch of a person's merged pull request and the
    /// repository's `retarget_stacked` setting is off: not merged into, and
    /// not moved either. The gate waits for a person to move it.
    Held { under: u64, to: String },
}

/// The merge gate's status line for a pull request it holds.
pub fn held_line(from: &str, under: u64, to: &str) -> String {
    format!(
        "`{from}` is the branch of #{under}, which already merged into `{to}`, so nothing \
         merged into `{from}` reaches `{to}`. CoderHelm does not merge here; move this pull \
         request to `{to}` (or turn on `retarget_stacked` to let CoderHelm move it)"
    )
}

/// The merge gate, before merging: a base that is not the default branch
/// (nor the release branch), is the head of a pull request that already
/// merged, and is no longer read (no open pull request carries it on, and
/// it is not protected) is never merged into. The pull request moves first
/// and the gate waits for the review there; where the merged pull request
/// was a person's and the repository's setting is off, it is held instead.
pub async fn gate<R: Repo + ?Sized>(r: &R, pr: &Value) -> Result<Gate, Error> {
    let base = s(pr, "/base/ref");
    let default = match s(pr, "/base/repo/default_branch") {
        "" => r.default_branch().await?,
        d => d.to_string(),
    };
    let release = r.release_branch().await;
    if live_by_name(base, &default, release.as_deref()) {
        return Ok(Gate::Live);
    }
    let mut dead: BTreeMap<String, Merged> = BTreeMap::new();
    let mut open: Option<Vec<Value>> = None;
    let mut at = base.to_string();
    for _ in 0..MAX_HOPS {
        if live_by_name(&at, &default, release.as_deref()) {
            break;
        }
        let closed = r.closed_from(&at).await?;
        let Some(m) = dead_branches(&closed).remove(&at) else {
            break;
        };
        if open.is_none() {
            open = Some(r.open_pulls().await?);
        }
        if still_read(r, &at, open.as_deref().unwrap_or(&[])).await {
            break;
        }
        at = m.into.clone();
        dead.insert(m.branch.clone(), m);
    }
    let Some(under) = dead.get(base).cloned() else {
        return Ok(Gate::Live);
    };
    let to = live_base(base, &default, release.as_deref(), &dead);
    if !may_act_on(&under, r.retarget_setting()) {
        return Ok(Gate::Held {
            under: under.number,
            to,
        });
    }
    let moved = move_one(r, pr, &to).await?;
    Ok(Gate::Moved {
        under: under.number,
        moved,
    })
}

/// Pure: the dead branches something still looks up: the base of an open
/// pull request, the branch a merge went into, or a hop on a chain.
fn looked_up(dead: &BTreeMap<String, Merged>, open: &[Value], closed: &[Value]) -> Vec<String> {
    let mut out: Vec<String> = open
        .iter()
        .map(|p| s(p, "/base/ref").to_string())
        .chain(closed.iter().filter_map(merged_of).map(|m| m.into))
        .chain(dead.values().map(|m| m.into.clone()))
        .filter(|n| dead.contains_key(n))
        .collect();
    out.sort();
    out.dedup();
    out
}

/// How one landing went.
enum Landing {
    Already,
    Conflict,
    Opened(u64),
}

/// Picks a lost change onto its target and opens its landing pull request.
/// A landing branch left without a pull request is deleted again.
async fn land<R: Repo + ?Sized>(r: &R, l: &Lost) -> Result<Landing, Error> {
    match r
        .pick(l, &land_branch(l.pr.number), &land_message(l))
        .await?
    {
        Picked::Already => Ok(Landing::Already),
        Picked::Conflict => Ok(Landing::Conflict),
        Picked::Branch(b) => match r
            .open_pr(&land_title(l), &land_body(l), &b, &l.target)
            .await
        {
            Ok(n) => Ok(Landing::Opened(n)),
            Err(e) => {
                if let Err(d) = r.delete_branch(&b, None).await {
                    warn!(branch = %b, error = %d, "Lost merge: could not delete the landing branch left without a pull request");
                }
                Err(e)
            }
        },
    }
}

/// What one repository's sweep did.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Swept {
    pub moved: Vec<Moved>,
    /// `(lost pull request, landing pull request)`.
    pub landed: Vec<(u64, u64)>,
    /// Lost pull requests whose change the target already holds.
    pub already: Vec<u64>,
    /// Lost pull requests whose change conflicts with the target.
    pub conflicts: Vec<u64>,
    /// Lost pull requests whose landing failed this sweep (claim given back).
    pub failed: Vec<u64>,
}

/// The backstop for one repository: open pull requests still based on a
/// merged branch move, and each lost merge CoderHelm made gets its landing
/// pull request.
pub async fn sweep_repo<R: Repo + ?Sized>(r: &R, now: i64) -> Result<Swept, Error> {
    let mut out = Swept::default();
    let default = r.default_branch().await?;
    let release = r.release_branch().await;
    let open = r.open_pulls().await?;
    let closed = r.closed_pulls().await?;
    let mut dead = dead_branches(&closed);
    // A branch still read is not dead, whatever merged from it before.
    for b in looked_up(&dead, &open, &closed) {
        if still_read(r, &b, &open).await {
            dead.remove(&b);
        }
    }
    let setting = r.retarget_setting();
    let mut moved = 0;
    for pr in &open {
        let base = s(pr, "/base/ref");
        if live_by_name(base, &default, release.as_deref()) {
            continue;
        }
        let Some(under) = dead.get(base) else {
            continue;
        };
        if !may_act_on(under, setting) || moved >= MAX_RETARGETS {
            continue;
        }
        let to = live_base(base, &default, release.as_deref(), &dead);
        match move_one(r, pr, &to).await {
            Ok(m) => {
                moved += 1;
                out.moved.push(m);
            }
            Err(e) => {
                warn!(pr = pr["number"].as_u64().unwrap_or(0), error = %e, "Sweep: could not move a stacked pull request")
            }
        }
    }
    let mut landed = 0;
    for l in lost(&closed, &dead, now, &default, release.as_deref()) {
        if landed >= MAX_LANDINGS {
            break;
        }
        // Only a merge CoderHelm made is CoderHelm's to land.
        let full = match r.pull(l.pr.number).await {
            Ok(full) => full,
            Err(e) => {
                warn!(pr = l.pr.number, error = %e, "Lost merge: could not read the pull request; tried again next sweep");
                continue;
            }
        };
        if !is_own(s(&full, "/merged_by/login")) {
            continue;
        }
        let key = format!("land#{}", l.pr.number);
        if !r.claim(&key).await {
            continue;
        }
        landed += 1;
        match land(r, &l).await {
            Ok(Landing::Already) => {
                info!(pr = l.pr.number, target = %l.target, "Lost merge: the target already holds the change");
                out.already.push(l.pr.number);
            }
            Ok(Landing::Conflict) => {
                warn!(pr = l.pr.number, target = %l.target, "Lost merge: its change conflicts with the target; nothing opened");
                out.conflicts.push(l.pr.number);
            }
            Ok(Landing::Opened(n)) => {
                info!(
                    pr = l.pr.number,
                    landing = n,
                    "Lost merge: landing pull request opened"
                );
                out.landed.push((l.pr.number, n));
            }
            Err(e) => {
                // Nothing final happened: the claim goes back, so the next
                // sweep tries this landing again.
                r.release(&key).await;
                warn!(pr = l.pr.number, error = %e, "Lost merge: landing failed; tried again next sweep");
                out.failed.push(l.pr.number);
            }
        }
    }
    Ok(out)
}

// ─── GitHub and storage ─────────────────────────────────────────────────────

/// The [`Repo`] of one repository on GitHub.
pub struct GhRepo<'a> {
    pub state: &'a WorkerState,
    pub github: &'a GitHubClient,
    pub team_id: &'a str,
    pub installation_id: u64,
    pub owner: &'a str,
    pub repo: &'a str,
    pub cfg: &'a super::review_actions::OnApproveConfig,
    /// A branch that may hold a person's work and is never deleted.
    pub keep: String,
}

#[async_trait::async_trait]
impl Repo for GhRepo<'_> {
    async fn default_branch(&self) -> Result<String, Error> {
        self.github.get_default_branch(self.owner, self.repo).await
    }

    async fn release_branch(&self) -> Option<String> {
        let cfg = super::release_notes::ReleaseNotesConfig::load(
            self.state,
            self.team_id,
            self.owner,
            self.repo,
        )
        .await;
        Some(cfg.branch.trim().to_string()).filter(|b| !b.is_empty())
    }

    async fn pull(&self, n: u64) -> Result<Value, Error> {
        self.github.get_pull_request(self.owner, self.repo, n).await
    }

    async fn open_pulls(&self) -> Result<Vec<Value>, Error> {
        self.github
            .list_open_pulls_all(self.owner, self.repo, 3)
            .await
    }

    async fn closed_pulls(&self) -> Result<Vec<Value>, Error> {
        Ok(self
            .github
            .list_pull_requests(self.owner, self.repo, "closed", 100)
            .await?
            .as_array()
            .cloned()
            .unwrap_or_default())
    }

    async fn closed_from(&self, branch: &str) -> Result<Vec<Value>, Error> {
        self.github
            .closed_pulls_from(self.owner, self.repo, branch)
            .await
    }

    async fn set_base(&self, n: u64, base: &str) -> Result<(), Error> {
        self.github
            .set_pull_base(self.owner, self.repo, n, base)
            .await
    }

    async fn bring_base_in(&self, pr: &Value, base: &str) -> BaseIn {
        let branch = s(pr, "/head/ref");
        if !same_repo(pr) || branch.is_empty() {
            return BaseIn::Fork;
        }
        let (owner, repo) = (self.owner, self.repo);
        if let Err(e) =
            super::shared_branch::check(self.state, self.github, self.team_id, owner, repo, branch)
                .await
        {
            return BaseIn::Failed(e.to_string());
        }
        let message = format!("Merge {base} into {branch}");
        match self
            .github
            .merge_branch(self.owner, self.repo, branch, base, &message)
            .await
        {
            Ok(true) => match self.github.get_ref(self.owner, self.repo, branch).await {
                Ok(head) => BaseIn::Merged(head),
                Err(e) => BaseIn::Failed(e.to_string()),
            },
            Ok(false) => {
                // A conflict: the merge gate resolves it on its own path
                // (`await_merge::keep_current`) when auto-merge is on.
                if self.cfg.auto_merge {
                    super::await_merge::arm(
                        self.state,
                        self.team_id,
                        self.installation_id,
                        self.owner,
                        self.repo,
                        pr["number"].as_u64().unwrap_or(0),
                        s(pr, "/head/sha"),
                        base,
                        is_own(s(pr, "/user/login")),
                    )
                    .await;
                }
                BaseIn::ToGate
            }
            Err(e) => BaseIn::Failed(e.to_string()),
        }
    }

    async fn review(&self, pr: &Value, head: &str) {
        super::review_pr::review_after_base_merge(
            self.state,
            self.team_id,
            self.installation_id,
            (self.owner, self.repo, pr["number"].as_u64().unwrap_or(0)),
            head,
        )
        .await;
    }

    async fn delete_branch(&self, branch: &str, at: Option<&str>) -> Result<(), Error> {
        if branch == self.keep {
            return Err("a person had its run, so it is kept".into());
        }
        let (gh, owner, repo) = (self.github, self.owner, self.repo);
        match at {
            None => gh.delete_branch(owner, repo, branch).await,
            Some(at) => gh.delete_branch_at(owner, repo, branch, at).await,
        }
    }

    async fn pick(&self, l: &Lost, branch: &str, message: &str) -> Result<Picked, Error> {
        let (gh, owner, repo) = (self.github, self.owner, self.repo);
        // The point the lost pull request last shared with the one it was
        // stacked on: everything before it is already on the target.
        let cmp = gh
            .get_diff(owner, repo, &l.under.head_sha, &l.pr.head_sha)
            .await?;
        let from = cmp
            .pointer("/merge_base_commit/sha")
            .and_then(Value::as_str)
            .ok_or("no merge base for the lost change")?
            .to_string();
        let onto = gh.get_ref(owner, repo, &l.target).await?;
        let (onto_tree, _) = gh.commit_tree_parents(owner, repo, &onto).await?;
        // GitHub's three way merge: a scratch branch holds the target's tree
        // on top of `from`, and the lost head is merged into it.
        let scratch = format!("{LAND_PREFIX}scratch-{}", ulid::Ulid::new());
        let side = gh
            .put_commit(
                owner,
                repo,
                "Land: target tree",
                &onto_tree,
                std::slice::from_ref(&from),
            )
            .await?;
        gh.create_branch(owner, repo, &scratch, &side).await?;
        let merged = gh
            .merge_branch(owner, repo, &scratch, &l.pr.head_sha, message)
            .await;
        let tip = match &merged {
            Ok(true) => gh.get_ref(owner, repo, &scratch).await.ok(),
            _ => None,
        };
        let _ = gh.delete_branch(owner, repo, &scratch).await;
        if !merged? {
            return Ok(Picked::Conflict);
        }
        let tip = tip.ok_or("the landing merge left no commit")?;
        let (tree, _) = gh.commit_tree_parents(owner, repo, &tip).await?;
        if tree == onto_tree {
            return Ok(Picked::Already);
        }
        let commit = gh.put_commit(owner, repo, message, &tree, &[onto]).await?;
        // A landing branch an earlier failed try left behind: the claim on
        // this landing is ours, so no pull request comes from it.
        let _ = gh.delete_branch(owner, repo, branch).await;
        gh.create_branch(owner, repo, branch, &commit).await?;
        Ok(Picked::Branch(branch.to_string()))
    }

    async fn open_pr(&self, title: &str, body: &str, head: &str, base: &str) -> Result<u64, Error> {
        let pr = self
            .github
            .create_pull_request(self.owner, self.repo, title, body, head, base, false)
            .await?;
        Ok(pr["number"].as_u64().unwrap_or(0))
    }

    async fn protected(&self, branch: &str) -> bool {
        match self
            .github
            .branch_is_protected(self.owner, self.repo, branch)
            .await
        {
            Ok(p) => p,
            Err(e) => {
                warn!(%branch, error = %e, "Stack: could not read the branch's protection; left as it is");
                true
            }
        }
    }

    async fn claim(&self, key: &str) -> bool {
        common::claim::claim(
            &self.state.dynamo,
            &self.state.config.settings_table_name,
            self.team_id,
            &land_claim_sk(self.owner, self.repo, land_number(key)),
            LAND_CLAIM_SECS,
        )
        .await
            == common::claim::Claim::Won
    }

    async fn release(&self, key: &str) {
        common::claim::release(
            &self.state.dynamo,
            &self.state.config.settings_table_name,
            self.team_id,
            &land_claim_sk(self.owner, self.repo, land_number(key)),
        )
        .await
    }

    fn retarget_setting(&self) -> bool {
        self.cfg.retarget_stacked
    }
}

/// The worker's handler for a merged pull request (`stack_merged`).
pub async fn after_merge(
    state: &WorkerState,
    msg: &crate::models::StackMergedMessage,
) -> Result<(), Error> {
    let github = GitHubClient::new(
        &state.secrets.github_app_id,
        &state.secrets.github_private_key,
        msg.installation_id,
        &state.http,
    )?;
    let (owner, repo) = (msg.repo_owner.as_str(), msg.repo_name.as_str());
    let cfg = super::review_actions::OnApproveConfig::load(state, &msg.team_id, owner, repo).await;
    let merged = github.get_pull_request(owner, repo, msg.pr_number).await?;
    let full = format!("{owner}/{repo}");
    let keep = match super::pr_holder::keeps_branch(state, &msg.team_id, &full, msg.pr_number).await
    {
        true => s(&merged, "/head/ref").to_string(),
        false => String::new(),
    };
    let r = GhRepo {
        state,
        github: &github,
        team_id: &msg.team_id,
        installation_id: msg.installation_id,
        owner,
        repo,
        cfg: &cfg,
        keep,
    };
    let done = on_merged(&r, &merged).await?;
    if !done.moved.is_empty() || done.deleted {
        info!(pr = msg.pr_number, moved = ?done.moved, deleted = done.deleted, "Merged pull request: stacked pull requests moved");
    }
    Ok(())
}

/// The backstop, on the pull request watch sweep: each repository with a
/// merge gate armed in the gate records' life (30 days) is looked at once.
/// Returns `owner/repo: what` for each repository where something moved.
pub(crate) async fn sweep(
    state: &WorkerState,
    budget: &mut crate::clients::github_budget::SweepGate,
    clients: &mut HashMap<u64, GitHubClient>,
) -> Vec<String> {
    let now = chrono::Utc::now().timestamp();
    let mut report = Vec::new();
    let mut looked = 0;
    for team in super::learning_wait::teams(state).await {
        let repos = super::await_merge::gated_repos(state, &team).await;
        for (owner, repo, installation_id) in repos {
            if looked >= MAX_REPOS {
                return report;
            }
            if !budget.allows(state, installation_id, SWEEP_REQUESTS).await {
                continue;
            }
            if let std::collections::hash_map::Entry::Vacant(v) = clients.entry(installation_id) {
                match GitHubClient::new(
                    &state.secrets.github_app_id,
                    &state.secrets.github_private_key,
                    installation_id,
                    &state.http,
                ) {
                    Ok(g) => {
                        v.insert(g);
                    }
                    Err(_) => continue,
                }
            }
            looked += 1;
            let cfg =
                super::review_actions::OnApproveConfig::load(state, &team, &owner, &repo).await;
            let r = GhRepo {
                state,
                github: &clients[&installation_id],
                team_id: &team,
                installation_id,
                owner: &owner,
                repo: &repo,
                cfg: &cfg,
                keep: String::new(),
            };
            match sweep_repo(&r, now).await {
                Ok(done) => {
                    if !done.moved.is_empty()
                        || !done.landed.is_empty()
                        || !done.conflicts.is_empty()
                        || !done.failed.is_empty()
                    {
                        report.push(format!(
                            "{owner}/{repo}: moved {:?}, landed {:?}, conflicts {:?}, failed {:?}",
                            done.moved.iter().map(|m| m.pr).collect::<Vec<_>>(),
                            done.landed,
                            done.conflicts,
                            done.failed
                        ));
                    }
                }
                Err(e) => {
                    warn!(%owner, %repo, error = %e, "Stack sweep: could not look at the repository")
                }
            }
        }
    }
    report
}
