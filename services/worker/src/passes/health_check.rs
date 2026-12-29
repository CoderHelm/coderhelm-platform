//! Async, baseline-aware post-merge health check. Enqueued (with an SQS
//! delay) by the on-approve auto-merge; it does NOT block the review.
//!
//! It judges the MERGE COMMIT's own deploy, never the branch head: the check
//! runs on `merge_sha` plus the Actions workflow runs whose `head_sha` is the
//! merge commit (push runs, never pull request runs). Other merges moving the
//! branch head don't change what it reads. When a later commit's run
//! supersedes this commit's deploy (the workflow cancelled or skipped it), it
//! follows the next run of that workflow whose commit contains the merge
//! commit, and says so in the result.
//!
//! It waits as long as the deploy actually runs: no attempt count ends it.
//! Each tick is a NEW queue message (never a re-receive of this one), with a
//! back-off of 1, 2, 5, then 10 minutes. The deploy's own limits bound the
//! wait (GitHub stops a job at its timeout, 6 hours at most); an 8-hour safety
//! ceiling after the merge is logged loudly and names the job still running.
//!
//! It posts a verdict only:
//!   - 💚 after the deploy completed and stayed clean for the watch window,
//!     which starts when the merge commit's deploy completes;
//!   - 🔴 on check failures that are NEW vs. the pre-merge baseline, naming
//!     each failing check or job with its link;
//!   - 🟡 when the deploy was cancelled and no later run deployed the
//!     commit (a manual cancel is not a failure);
//!   - nothing when the commit has no check or deploy at all after a grace
//!     period.
//!
//! A job held for an environment approval is not stuck: the comment reports
//! everything that finished and names the job waiting for approval, in which
//! environment, with a link. The check keeps watching (the safety ceiling
//! does not count the wait) and updates the same comment once the approved
//! deploy finishes.
//!
//! One comment per merge, edited in place on a later verdict. It reports; it
//! never rolls back a shared branch.
//!
//! A failed deploy of CoderHelm's own change is read before a revert is
//! proposed (`deploy_failure`): its jobs may run again once first. After the
//! failure was reported, the watch asks GitHub once an hour for two days
//! ([`later_look`]) whether a later deploy that holds the merge passed, and
//! says on the comment and the revert that it is probably not needed. It
//! closes nothing.

use crate::clients::github::GitHubClient;
use crate::models::{FollowedDeploy, HealthCheckMessage};
use crate::WorkerState;
use common::messages::{LaterDeploy, LaterJob, RanAgain};
use std::collections::HashSet;
use tracing::{error, info, warn};

/// A green deploy does NOT end the check: it STARTS the watch window. A
/// deploy that looks fine one minute after it finishes can start failing ten
/// minutes in; 💚 posts only after the merge commit stays clean this long.
const WATCH_WINDOW_SECS: i64 = 15 * 60;
/// How long a merge commit may show no check or run at all before the check
/// concludes there is nothing to watch (and stays quiet).
const NO_DEPLOY_GRACE_SECS: i64 = 15 * 60;
/// Safety ceiling after the merge. GitHub itself stops a job after its
/// timeout (6 hours at most), so a deploy still running here is stuck; the
/// comment then names the job and since when. Logged as an error.
const SAFETY_CEILING_SECS: i64 = 8 * 60 * 60;
/// SQS caps a message delay at 15 minutes.
const MAX_DELAY_SECS: i64 = 900;
/// Back-off between ticks while the deploy runs: 1, 2, 5, then 10 minutes.
const BACKOFF_SECS: [i64; 4] = [60, 120, 300, 600];
/// During the watch window, look again at least this often so a failure
/// that appears mid-window is reported quickly.
const WATCH_TICK_SECS: i64 = 300;
/// How many superseded hops to follow in one tick (a run cancelled by a run
/// that was itself cancelled by a later one).
const MAX_FOLLOW_HOPS: usize = 5;

const FAILING: [&str; 4] = ["failure", "timed_out", "cancelled", "startup_failure"];

/// One check or job of the deploy being judged.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Job {
    /// The check run's id: an Actions job's own id too.
    pub id: u64,
    pub name: String,
    pub status: String,
    pub conclusion: String,
    pub url: String,
    pub started_at: String,
    pub completed_at: String,
    /// The check suite it belongs to (a workflow run's `check_suite_id`).
    pub suite_id: u64,
    pub head_sha: String,
    /// Held for an approval in this environment (empty name when GitHub
    /// didn't say which).
    pub environment: Option<String>,
    /// Cancelled, and no later run deployed the commit: not a failure.
    pub cancelled_undeployed: bool,
}

impl Job {
    pub fn from_check_run(v: &serde_json::Value) -> Job {
        let s = |k: &str| v[k].as_str().unwrap_or("").to_string();
        Job {
            id: v["id"].as_u64().unwrap_or(0),
            name: s("name"),
            status: s("status"),
            conclusion: s("conclusion"),
            url: s("html_url"),
            started_at: s("started_at"),
            completed_at: s("completed_at"),
            suite_id: v["check_suite"]["id"].as_u64().unwrap_or(0),
            head_sha: s("head_sha"),
            ..Default::default()
        }
    }

    /// A workflow run that has no jobs to show yet (queued, waiting on a
    /// concurrency group) or never started one (startup failure).
    fn from_run(r: &WfRun) -> Job {
        Job {
            name: r.name.clone(),
            status: r.status.clone(),
            conclusion: r.conclusion.clone(),
            url: r.url.clone(),
            started_at: if r.run_started_at.is_empty() {
                r.created_at.clone()
            } else {
                r.run_started_at.clone()
            },
            completed_at: if r.status == "completed" {
                r.updated_at.clone()
            } else {
                String::new()
            },
            suite_id: r.suite_id,
            head_sha: r.head_sha.clone(),
            ..Default::default()
        }
    }

    pub fn done(&self) -> bool {
        self.status == "completed"
    }

    pub fn failed(&self) -> bool {
        self.done() && !self.cancelled_undeployed && FAILING.contains(&self.conclusion.as_str())
    }

    /// Held for an environment approval: waiting on a person, not stuck.
    pub fn awaiting_approval(&self) -> bool {
        !self.done() && (self.status == "waiting" || self.environment.is_some())
    }
}

/// One Actions workflow run.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct WfRun {
    pub id: u64,
    pub workflow_id: u64,
    pub name: String,
    pub status: String,
    pub conclusion: String,
    pub url: String,
    pub head_sha: String,
    pub head_branch: String,
    pub event: String,
    pub created_at: String,
    pub run_started_at: String,
    pub updated_at: String,
    pub suite_id: u64,
    /// Its workflow's file.
    pub path: String,
}

impl WfRun {
    pub fn from_json(v: &serde_json::Value) -> WfRun {
        let s = |k: &str| v[k].as_str().unwrap_or("").to_string();
        WfRun {
            id: v["id"].as_u64().unwrap_or(0),
            workflow_id: v["workflow_id"].as_u64().unwrap_or(0),
            name: s("name"),
            status: s("status"),
            conclusion: s("conclusion"),
            url: s("html_url"),
            head_sha: s("head_sha"),
            head_branch: s("head_branch"),
            event: s("event"),
            created_at: s("created_at"),
            run_started_at: s("run_started_at"),
            updated_at: s("updated_at"),
            suite_id: v["check_suite_id"].as_u64().unwrap_or(0),
            path: s("path"),
        }
    }

    /// A deploy of the commit itself, not a pull request's checks.
    fn deploys_commit(&self) -> bool {
        !self.event.starts_with("pull_request")
    }

    /// The workflow dropped this run for a later one (concurrency).
    pub fn superseded(&self) -> bool {
        self.status == "completed" && matches!(self.conclusion.as_str(), "cancelled" | "skipped")
    }
}

/// The later runs of a superseded run's workflow that could have deployed
/// its commit: same workflow, push, created after it, a different commit;
/// oldest first. The first one whose commit contains the merge commit is the
/// deploy that includes it.
pub fn successor_candidates(superseded: &WfRun, later: &[WfRun]) -> Vec<WfRun> {
    let mut out: Vec<WfRun> = later
        .iter()
        .filter(|r| {
            r.workflow_id == superseded.workflow_id
                && r.id != superseded.id
                && r.event == "push"
                && r.head_sha != superseded.head_sha
                && r.created_at >= superseded.created_at
        })
        .cloned()
        .collect();
    out.sort_by(|a, b| a.created_at.cmp(&b.created_at).then(a.id.cmp(&b.id)));
    out
}

/// How many recent push runs of a workflow make a job's record.
const RECORD_RUNS: usize = 20;

/// The runs a job's record is read from, out of its workflow's recent push
/// runs (`recent`): the finished runs on the same ref kind before `run`
/// (newest first; superseded ones left out, they ran nothing), and, for a
/// run on `base_branch`, the later finished runs there (oldest first): the
/// branch only moves forward, so each holds the merge. A run on a tag is
/// compared with other tag runs. Also says where the record was read.
pub fn record_window(
    run: &WfRun,
    recent: &[WfRun],
    base_branch: &str,
) -> (Vec<WfRun>, Vec<WfRun>, String) {
    let on_branch = run.head_branch == base_branch;
    let same_ref = |r: &&WfRun| {
        r.id != run.id
            && r.head_sha != run.head_sha
            && r.status == "completed"
            && !r.superseded()
            && (r.head_branch == base_branch) == on_branch
    };
    let mut before: Vec<WfRun> = recent
        .iter()
        .filter(same_ref)
        .filter(|r| r.created_at < run.created_at)
        .cloned()
        .collect();
    before.sort_by(|a, b| b.created_at.cmp(&a.created_at).then(b.id.cmp(&a.id)));
    let mut later: Vec<WfRun> = if on_branch {
        recent
            .iter()
            .filter(same_ref)
            .filter(|r| r.created_at > run.created_at)
            .cloned()
            .collect()
    } else {
        Vec::new()
    };
    later.sort_by(|a, b| a.created_at.cmp(&b.created_at).then(a.id.cmp(&b.id)));
    let on = if on_branch {
        format!("`{base_branch}`")
    } else {
        "release tags".to_string()
    };
    (before, later, on)
}

/// A superseded run of the merge commit, followed to the run that deployed it.
#[derive(Debug, Clone, Default)]
pub struct Follow {
    pub superseded: WfRun,
    pub successor: WfRun,
    /// The successor's check runs (filtered to its suite by `assemble`).
    pub successor_checks: Vec<Job>,
}

/// The jobs that make up the merge commit's deploy: the commit's own check
/// runs and workflow runs, with each superseded run replaced by the run that
/// deployed the commit. Anything on another commit is ignored, so other
/// merges moving the branch head never change the verdict.
pub fn assemble(
    merge_sha: &str,
    own_checks: &[Job],
    own_runs: &[WfRun],
    follows: &[Follow],
) -> Vec<Job> {
    let followed_suites: HashSet<u64> = follows.iter().map(|f| f.superseded.suite_id).collect();
    let mut jobs: Vec<Job> = own_checks
        .iter()
        .filter(|j| j.head_sha.is_empty() || j.head_sha == merge_sha)
        .filter(|j| j.suite_id == 0 || !followed_suites.contains(&j.suite_id))
        .cloned()
        .collect();
    let runs = own_runs
        .iter()
        .filter(|r| r.head_sha == merge_sha && r.deploys_commit())
        .filter(|r| !followed_suites.contains(&r.suite_id));
    for r in runs {
        if !jobs.iter().any(|j| j.suite_id == r.suite_id) {
            jobs.push(Job::from_run(r));
        }
    }
    for f in follows {
        let theirs: Vec<Job> = f
            .successor_checks
            .iter()
            .filter(|j| j.suite_id == f.successor.suite_id)
            .cloned()
            .collect();
        if theirs.is_empty() {
            jobs.push(Job::from_run(&f.successor));
        } else {
            jobs.extend(theirs);
        }
    }
    jobs
}

/// A workflow run held for environment approval.
#[derive(Debug, Clone, Default)]
pub struct Approval {
    pub suite_id: u64,
    pub environments: Vec<String>,
    /// The run's page, where the deploy is reviewed.
    pub run_url: String,
}

/// Marks the jobs held for an approval and the jobs of runs that were
/// cancelled with no later run deploying the commit (`orphans`).
pub fn mark(mut jobs: Vec<Job>, approvals: &[Approval], orphans: &[WfRun]) -> Vec<Job> {
    for a in approvals {
        let env = a.environments.join(", ");
        let held = |j: &Job| j.suite_id == a.suite_id && j.status == "waiting";
        let target = if jobs.iter().any(held) {
            None
        } else {
            jobs.iter()
                .position(|j| j.suite_id == a.suite_id && !j.done())
        };
        for (i, j) in jobs.iter_mut().enumerate() {
            if held(j) || target == Some(i) {
                j.environment = Some(env.clone());
                if !a.run_url.is_empty() {
                    j.url = a.run_url.clone();
                }
            }
        }
    }
    for o in orphans {
        let mut any = false;
        for j in jobs.iter_mut().filter(|j| j.suite_id == o.suite_id) {
            if j.done() && j.conclusion == "cancelled" {
                j.cancelled_undeployed = true;
                any = true;
            }
        }
        if !any {
            jobs.retain(|j| !(j.suite_id == o.suite_id && j.name == o.name && j.url == o.url));
            let mut j = Job::from_run(o);
            j.cancelled_undeployed = true;
            jobs.push(j);
        }
    }
    jobs
}

/// What the check does after one look.
#[derive(Debug, Clone, PartialEq)]
pub enum Next {
    /// Look again in `delay` seconds (a new queue message).
    Wait {
        delay: i64,
        green_since: Option<i64>,
    },
    /// Post (or update) the one comment for this merge.
    Post(Verdict),
    /// Nothing to watch: no check or deploy ever showed up for the commit.
    Quiet,
    /// Everything else finished; `waiting` is held for an approval. Post or
    /// update the comment with what finished, then look again in `delay`.
    Interim {
        finished: usize,
        failed: Vec<Job>,
        waiting: Vec<Job>,
        delay: i64,
    },
}

#[derive(Debug, Clone, PartialEq)]
pub enum Verdict {
    /// The deploy completed and stayed clean for the watch window.
    Green,
    /// Checks failing that were not failing before the merge.
    Failed(Vec<Job>),
    /// The safety ceiling passed with these jobs still running.
    StillRunning(Vec<Job>),
    /// The deploy was cancelled and nothing later deployed the commit.
    Cancelled(Vec<Job>),
    /// The deploy finished; what failed in it is older than the merge or
    /// fails on its own, so none of it is blamed on the merge.
    NotBlamed(Vec<Excused>),
}

impl Verdict {
    /// The failures a red verdict names; none for any other.
    pub fn failed_jobs(&self) -> Vec<Job> {
        match self {
            Verdict::Failed(jobs) => jobs.clone(),
            _ => Vec::new(),
        }
    }
}

/// Why a failure in the merge's deploy is not blamed on the merge.
#[derive(Debug, Clone, PartialEq)]
pub enum Why {
    /// Failing on the commit the merge sits on (its first parent).
    RedOnParent(String),
    /// Failed on the run of the same workflow just before this one: the
    /// last deploy before this merge.
    RedOnLastRun(String),
    /// Failed on `failed` of the `of` runs before this one, on `on`.
    Flaky {
        failed: usize,
        of: usize,
        on: String,
    },
    /// A later run on the branch, which holds the merge, passed it.
    PassedLater(String),
}

/// A failure the comment names with why it is not the merge's.
#[derive(Debug, Clone, PartialEq)]
pub struct Excused {
    pub job: Job,
    pub why: Why,
}

/// Who a failure that is new against the parent belongs to.
#[derive(Debug, Clone, PartialEq)]
pub enum Blame {
    /// New, attributable and confirmed: green on the parent, no failure in
    /// its recent record, and no later run passed it. It failed on this
    /// merge's commit only.
    Merge,
    /// New against the parent, but its recent record could not be read: it
    /// is reported red, and no revert is opened on an unconfirmed failure.
    Unconfirmed,
    /// Not the merge's.
    Not(Why),
}

/// A job's recent record on the ref its run is on.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Record {
    /// The finished runs of its workflow before this one, newest first: the
    /// commit and whether this job failed there.
    pub before: Vec<(String, bool)>,
    /// The first later run on the branch (which holds the merge) that
    /// passed, by its commit.
    pub passed_later: Option<String>,
    /// Where the record was read: the branch, or "release tags".
    pub on: String,
}

/// Who a failure new against the parent belongs to, from the job's recent
/// record (`None`: the record could not be read). Measured, never a list of
/// names: a job that failed on the run just before, or on any run in its
/// recent record, fails without this merge; one a later run passed did not
/// stay broken by it.
pub fn blame(record: Option<&Record>) -> Blame {
    let Some(r) = record else {
        return Blame::Unconfirmed;
    };
    if let Some((sha, true)) = r.before.first() {
        return Blame::Not(Why::RedOnLastRun(sha.clone()));
    }
    let failed = r.before.iter().filter(|(_, f)| *f).count();
    if failed > 0 {
        return Blame::Not(Why::Flaky {
            failed,
            of: r.before.len(),
            on: r.on.clone(),
        });
    }
    if let Some(sha) = &r.passed_later {
        return Blame::Not(Why::PassedLater(sha.clone()));
    }
    Blame::Merge
}

/// The failures in the deploy that are on the baseline (failing on the
/// commit the merge sits on).
pub fn old_failures(jobs: &[Job], baseline: &HashSet<String>, parent: &str) -> Vec<Excused> {
    jobs.iter()
        .filter(|j| j.failed() && baseline.contains(&j.name))
        .map(|j| Excused {
            job: j.clone(),
            why: Why::RedOnParent(parent.to_string()),
        })
        .collect()
}

/// What the comment says beside its verdict.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Notes {
    /// Failures named with why they are not the merge's.
    pub excused: Vec<Excused>,
    /// Red, but not confirmed as the merge's: no revert for these.
    pub unconfirmed: Vec<Job>,
    /// The default branch, when it does not hold the deployed commit.
    pub off_default: Option<String>,
}

/// A verdict after each failure was judged.
#[derive(Debug, Clone, PartialEq)]
pub struct Settled {
    pub verdict: Verdict,
    pub notes: Notes,
    /// The failures a revert may cite: new, attributable and confirmed.
    pub confirmed: Vec<Job>,
}

/// The verdict once every failure is judged: red only for failures that
/// are the merge's (confirmed or not yet confirmable); everything else is
/// named in one line with why it is not blamed on the merge.
pub fn settle(verdict: Verdict, old: Vec<Excused>, blames: Vec<(Job, Blame)>) -> Settled {
    let mut red: Vec<Job> = Vec::new();
    let mut confirmed: Vec<Job> = Vec::new();
    let mut unconfirmed: Vec<Job> = Vec::new();
    let mut excused = old;
    for (job, b) in blames {
        match b {
            Blame::Merge => {
                confirmed.push(job.clone());
                red.push(job);
            }
            Blame::Unconfirmed => {
                unconfirmed.push(job.clone());
                red.push(job);
            }
            Blame::Not(why) => excused.push(Excused { job, why }),
        }
    }
    let verdict = match verdict {
        Verdict::Failed(_) if !red.is_empty() => Verdict::Failed(red),
        Verdict::Failed(_) | Verdict::Green if !excused.is_empty() => {
            Verdict::NotBlamed(std::mem::take(&mut excused))
        }
        Verdict::Failed(_) => Verdict::Green,
        v => v,
    };
    Settled {
        verdict,
        notes: Notes {
            excused,
            unconfirmed,
            off_default: None,
        },
        confirmed,
    }
}

/// The delay before the next tick while the deploy runs.
pub fn backoff(ticks: u32) -> i64 {
    let i = (ticks as usize).min(BACKOFF_SECS.len() - 1);
    BACKOFF_SECS[i].min(MAX_DELAY_SECS)
}

fn epoch(ts: &str) -> Option<i64> {
    chrono::DateTime::parse_from_rfc3339(ts)
        .ok()
        .map(|t| t.timestamp())
}

/// One look at the merge commit's deploy, with the safety ceiling counted
/// from the merge.
#[cfg(test)]
pub fn decide(
    now: i64,
    merged_at: i64,
    ticks: u32,
    green_since: Option<i64>,
    jobs: &[Job],
    baseline: &HashSet<String>,
) -> Next {
    decide_from(
        now,
        merged_at,
        merged_at,
        ticks,
        green_since,
        jobs,
        baseline,
    )
}

/// One look at the merge commit's deploy. No branch of this ever gives up
/// because of time while the deploy is still running, except the safety
/// ceiling, which counts from `ceiling_from` (the merge, or the last look
/// that saw an approval wait) and names what is running. An approval wait
/// never hits the ceiling.
pub fn decide_from(
    now: i64,
    merged_at: i64,
    ceiling_from: i64,
    ticks: u32,
    green_since: Option<i64>,
    jobs: &[Job],
    baseline: &HashSet<String>,
) -> Next {
    if jobs.is_empty() {
        if now - merged_at < NO_DEPLOY_GRACE_SECS {
            return Next::Wait {
                delay: backoff(ticks),
                green_since: None,
            };
        }
        return Next::Quiet;
    }
    let new_failures: Vec<Job> = jobs
        .iter()
        .filter(|j| j.failed() && !baseline.contains(&j.name))
        .cloned()
        .collect();
    let active: Vec<Job> = jobs
        .iter()
        .filter(|j| !j.done() && !j.awaiting_approval())
        .cloned()
        .collect();
    if !active.is_empty() {
        if now - ceiling_from.max(merged_at) >= SAFETY_CEILING_SECS {
            return Next::Post(Verdict::StillRunning(active));
        }
        return Next::Wait {
            delay: backoff(ticks),
            green_since: None,
        };
    }
    let waiting: Vec<Job> = jobs
        .iter()
        .filter(|j| j.awaiting_approval())
        .cloned()
        .collect();
    if !waiting.is_empty() {
        return Next::Interim {
            finished: jobs.len() - waiting.len(),
            failed: new_failures,
            waiting,
            delay: backoff(ticks),
        };
    }
    if !new_failures.is_empty() {
        return Next::Post(Verdict::Failed(new_failures));
    }
    let cancelled: Vec<Job> = jobs
        .iter()
        .filter(|j| j.cancelled_undeployed)
        .cloned()
        .collect();
    if !cancelled.is_empty() {
        return Next::Post(Verdict::Cancelled(cancelled));
    }
    // Completed and clean: the window starts when the deploy completed.
    let completed = jobs.iter().filter_map(|j| epoch(&j.completed_at)).max();
    let since = completed.or(green_since).unwrap_or(now).min(now);
    let watched = now - since;
    if watched >= WATCH_WINDOW_SECS {
        return Next::Post(Verdict::Green);
    }
    Next::Wait {
        delay: (WATCH_WINDOW_SECS - watched).clamp(30, WATCH_TICK_SECS),
        green_since: Some(since),
    }
}

/// The hidden marker that ties a comment to one merge.
pub fn marker(merge_sha: &str) -> String {
    format!("<!-- coderhelm:post-merge-health {merge_sha} -->")
}

fn short(sha: &str) -> &str {
    &sha[..sha.len().min(7)]
}

fn link(name: &str, url: &str) -> String {
    if url.is_empty() {
        format!("**{name}**")
    } else {
        format!("[**{name}**]({url})")
    }
}

fn waiting_line(j: &Job) -> String {
    match j.environment.as_deref() {
        Some(env) if !env.is_empty() => format!(
            "- {} is waiting for approval in **{env}**",
            link(&j.name, &j.url)
        ),
        _ => format!("- {} is waiting for approval", link(&j.name, &j.url)),
    }
}

pub(super) fn job_line(j: &Job) -> String {
    let what = if j.done() {
        j.conclusion.replace('_', " ")
    } else {
        j.status.replace('_', " ")
    };
    let since = if j.started_at.is_empty() {
        String::new()
    } else {
        format!(", started {}", j.started_at)
    };
    if j.url.is_empty() {
        format!("- **{}** ({what}{since})", j.name)
    } else {
        format!("- [**{}**]({}) ({what}{since})", j.name, j.url)
    }
}

fn why_text(w: &Why) -> String {
    match w {
        Why::RedOnParent(p) if p.is_empty() => "already failing before the merge".to_string(),
        Why::RedOnParent(p) => format!(
            "already failing on `{}`, the commit this merge sits on",
            short(p)
        ),
        Why::RedOnLastRun(p) => format!(
            "it also failed on the run before this one, on `{}`",
            short(p)
        ),
        Why::Flaky { failed, of, on } => {
            format!("it failed on {failed} of the {of} runs before this one on {on}")
        }
        Why::PassedLater(p) => format!(
            "it passed again on `{}`, a later commit that holds this merge",
            short(p)
        ),
    }
}

/// The one line that names what failed and why it is not blamed on the
/// merge.
pub fn excused_line(excused: &[Excused]) -> String {
    format!(
        "Failed, but not blamed on this merge: {}.",
        excused
            .iter()
            .map(|e| format!("{} ({})", link(&e.job.name, &e.job.url), why_text(&e.why)))
            .collect::<Vec<_>>()
            .join("; ")
    )
}

/// The line said when the default branch does not hold the deployed commit.
pub fn off_default_line(merge_sha: &str, default_branch: &str) -> String {
    format!(
        "⚠️ `{default_branch}` does not hold `{}`: this deploy ran code from another branch, not \
         what `{default_branch}` holds.",
        short(merge_sha)
    )
}

/// The comment for one verdict on one merge, with nothing beside it.
#[cfg(test)]
pub fn render(merge_sha: &str, verdict: &Verdict, follows: &[Follow]) -> String {
    render_with(merge_sha, verdict, follows, &Notes::default())
}

/// The comment for one verdict on one merge, with what the check found
/// beside it: failures not blamed on the merge, red ones it could not
/// confirm, and a deployed commit the default branch does not hold.
pub fn render_with(
    merge_sha: &str,
    verdict: &Verdict,
    follows: &[Follow],
    notes: &Notes,
) -> String {
    let sha = short(merge_sha);
    let mut out = match (verdict, notes.off_default.as_deref()) {
        (Verdict::Green, Some(d)) => format!(
            "⚠️ **Post-merge health check: deployed, but not from `{d}`**: the deploy of `{sha}` \
             completed and stayed green for the full {}-minute watch window, but `{d}` does not \
             hold `{sha}`, so this is not called healthy: what went out is code `{d}` does not \
             have.",
            WATCH_WINDOW_SECS / 60
        ),
        (Verdict::NotBlamed(excused), _) => format!(
            "🟡 **Post-merge health check: nothing failed because of this merge**: the deploy \
             of `{sha}` finished. {}",
            excused_line(excused)
        ),
        (v, _) => base_text(sha, v),
    };
    if !notes.excused.is_empty() {
        out.push_str("\n\n");
        out.push_str(&excused_line(&notes.excused));
    }
    if !notes.unconfirmed.is_empty() {
        out.push_str(&format!(
            "\n\nNo revert for {}: I could not read its recent runs to confirm this merge caused it.",
            notes
                .unconfirmed
                .iter()
                .map(|j| link(&j.name, &j.url))
                .collect::<Vec<_>>()
                .join(", ")
        ));
    }
    if let (Some(d), false) = (
        notes.off_default.as_deref(),
        matches!(verdict, Verdict::Green),
    ) {
        out.push_str("\n\n");
        out.push_str(&off_default_line(merge_sha, d));
    }
    finish(out, merge_sha, follows)
}

fn base_text(sha: &str, verdict: &Verdict) -> String {
    match verdict {
        Verdict::NotBlamed(excused) => excused_line(excused),
        Verdict::Green => format!(
            "💚 **Post-merge health check passed**: the deploy of `{sha}` completed and stayed \
             green for the full {}-minute watch window (no new failures vs. the pre-merge \
             baseline).",
            WATCH_WINDOW_SECS / 60
        ),
        Verdict::Failed(jobs) => format!(
            "🔴 **Post-merge health check FAILED**: the merge of `{sha}` has NEW failing \
             check(s) that were not failing before the merge:\n\n{}\n\nFailures that were \
             already there before the merge were ignored. Rolling a deploy back needs the \
             approval of whoever owns it: should `{sha}` be rolled back?",
            jobs.iter().map(job_line).collect::<Vec<_>>().join("\n")
        ),
        Verdict::StillRunning(jobs) => format!(
            "⏳ **Post-merge health check: the deploy of `{sha}` is still running {} hours after \
             the merge.** GitHub normally stops a job long before this, so it looks stuck:\n\n{}\n\n\
             No new failures so far. Check the run above.",
            SAFETY_CEILING_SECS / 3600,
            jobs.iter().map(job_line).collect::<Vec<_>>().join("\n")
        ),
        Verdict::Cancelled(jobs) => format!(
            "🟡 **Post-merge health check: deploy cancelled**: the deploy for `{sha}` was \
             cancelled; nothing later deployed it.\n\n{}\n\nNo new failures in what ran. \
             Run the deploy again if this commit should go out.",
            jobs.iter().map(job_line).collect::<Vec<_>>().join("\n")
        ),
    }
}

/// The comment while part of the deploy waits for an approval: the result of
/// everything that finished, then what is waiting and where.
pub fn render_interim(
    merge_sha: &str,
    finished: usize,
    failed: &[Job],
    waiting: &[Job],
    follows: &[Follow],
) -> String {
    let sha = short(merge_sha);
    let waits = waiting
        .iter()
        .map(waiting_line)
        .collect::<Vec<_>>()
        .join("\n");
    let out = if !failed.is_empty() {
        format!(
            "🔴 **Post-merge health check FAILED**: the merge of `{sha}` has NEW failing \
             check(s) that were not failing before the merge:\n\n{}\n\nFailures that were \
             already there before the merge were ignored. Rolling a deploy back needs the \
             approval of whoever owns it: should `{sha}` be rolled back?\n\nStill to come:\n\n{waits}\n\nI'll update this comment once it is \
             approved and finishes.",
            failed.iter().map(job_line).collect::<Vec<_>>().join("\n")
        )
    } else if finished > 0 {
        format!(
            "⏸ **Post-merge health check: waiting for approval.** Everything in the deploy of \
             `{sha}` that has finished passed, with no new failures vs. the pre-merge \
             baseline.\n\n{waits}\n\nI'll keep watching and update this comment once it is \
             approved and the deploy finishes."
        )
    } else {
        format!(
            "⏸ **Post-merge health check: waiting for approval.** The deploy of `{sha}` is \
             held for approval:\n\n{waits}\n\nI'll keep watching and update this comment once \
             it is approved and the deploy finishes."
        )
    };
    finish(out, merge_sha, follows)
}

/// Appends what was followed and the merge marker.
fn finish(mut out: String, merge_sha: &str, follows: &[Follow]) -> String {
    let sha = short(merge_sha);
    for f in follows {
        let name = if f.successor.name.is_empty() {
            "the deploy".to_string()
        } else {
            format!("**{}**", f.successor.name)
        };
        let link = if f.successor.url.is_empty() {
            name
        } else {
            format!("[{name}]({})", f.successor.url)
        };
        out.push_str(&format!(
            "\n\nThis commit's own run was superseded by a later merge, so I followed {link} \
             for `{}`, which includes `{sha}`.",
            short(&f.successor.head_sha)
        ));
    }
    out.push_str("\n\n");
    out.push_str(&marker(merge_sha));
    out
}

/// The next tick: a NEW queue message (its own receive count) with the
/// state carried forward. Returns the body and its delay.
pub fn tick_message(msg: &HealthCheckMessage, delay: i64) -> Option<(String, i32)> {
    let mut next = msg.clone();
    next.attempts += 1;
    let mut v = serde_json::to_value(&next).ok()?;
    v.as_object_mut()?
        .insert("type".to_string(), serde_json::json!("health_check"));
    Some((v.to_string(), delay.clamp(0, MAX_DELAY_SECS) as i32))
}

/// Names of base-branch checks (check runs and commit statuses) currently
/// in a failing conclusion.
pub async fn failing_checks(
    github: &GitHubClient,
    owner: &str,
    repo: &str,
    git_ref: &str,
) -> Vec<String> {
    let Ok(v) = github.list_ci_for_ref(owner, repo, git_ref).await else {
        return vec![];
    };
    v["check_runs"]
        .as_array()
        .map(|runs| {
            runs.iter()
                .map(Job::from_check_run)
                .filter(|j| j.failed())
                .map(|j| j.name)
                .collect()
        })
        .unwrap_or_default()
}

type BoxErr = Box<dyn std::error::Error + Send + Sync>;

async fn check_runs_of(
    github: &GitHubClient,
    msg: &HealthCheckMessage,
    sha: &str,
) -> Result<Vec<Job>, BoxErr> {
    let v = github
        .list_check_runs_for_ref(&msg.repo_owner, &msg.repo_name, sha)
        .await?;
    Ok(v["check_runs"]
        .as_array()
        .map(|a| a.iter().map(Job::from_check_run).collect())
        .unwrap_or_default())
}

async fn runs_of(
    github: &GitHubClient,
    msg: &HealthCheckMessage,
    sha: &str,
) -> Result<Vec<WfRun>, BoxErr> {
    Ok(github
        .list_workflow_runs_for_sha(&msg.repo_owner, &msg.repo_name, sha)
        .await?
        .iter()
        .map(WfRun::from_json)
        .filter(|r| r.head_sha == sha)
        .collect())
}

/// The run that deployed `superseded`'s commit: the first later run of the
/// same workflow on the same branch whose commit contains the merge commit.
async fn find_successor(
    github: &GitHubClient,
    msg: &HealthCheckMessage,
    superseded: &WfRun,
) -> Result<Option<WfRun>, BoxErr> {
    let branch = if superseded.head_branch.is_empty() {
        msg.base_branch.as_str()
    } else {
        superseded.head_branch.as_str()
    };
    let later: Vec<WfRun> = github
        .list_push_runs_since(
            &msg.repo_owner,
            &msg.repo_name,
            superseded.workflow_id,
            branch,
            &superseded.created_at,
        )
        .await?
        .iter()
        .map(WfRun::from_json)
        .collect();
    for c in successor_candidates(superseded, &later) {
        let status = github
            .compare_status(&msg.repo_owner, &msg.repo_name, &msg.merge_sha, &c.head_sha)
            .await?;
        if matches!(status.as_str(), "ahead" | "identical") {
            return Ok(Some(c));
        }
    }
    Ok(None)
}

/// Whether `job` failed on `run` (another commit's run of its workflow): a
/// run that succeeded ran it clean; a failed run is read job by job, since
/// one red job in a workflow says nothing of the others.
async fn failed_on(
    github: &GitHubClient,
    msg: &HealthCheckMessage,
    job: &Job,
    run: &WfRun,
) -> Result<bool, BoxErr> {
    if !FAILING.contains(&run.conclusion.as_str()) {
        return Ok(false);
    }
    Ok(check_runs_of(github, msg, &run.head_sha)
        .await?
        .iter()
        .any(|j| j.suite_id == run.suite_id && j.name == job.name && j.failed()))
}

/// A failing job's recent record: its workflow's recent push runs, each
/// earlier one read for this job. `None` when the job is not an Actions
/// job of the deploy or GitHub could not say.
async fn record_of(
    github: &GitHubClient,
    msg: &HealthCheckMessage,
    job: &Job,
    runs: &[WfRun],
) -> Option<Record> {
    let run = runs
        .iter()
        .find(|r| job.suite_id != 0 && r.suite_id == job.suite_id)?;
    let recent: Vec<WfRun> = github
        .list_recent_push_runs(
            &msg.repo_owner,
            &msg.repo_name,
            run.workflow_id,
            RECORD_RUNS,
        )
        .await
        .map_err(|e| warn!(pr = msg.pr_number, job = %job.name, error = %e, "Health check: could not read the job's recent runs"))
        .ok()?
        .iter()
        .map(WfRun::from_json)
        .collect();
    let (before, later, on) = record_window(run, &recent, &msg.base_branch);
    let mut record = Record {
        on,
        ..Default::default()
    };
    for r in &before {
        let failed = failed_on(github, msg, job, r).await.ok()?;
        record.before.push((r.head_sha.clone(), failed));
    }
    record.passed_later = later
        .iter()
        .find(|r| r.conclusion == "success")
        .map(|r| r.head_sha.clone());
    Some(record)
}

/// Each failure new against the parent, with who it belongs to.
async fn blames_of(
    github: &GitHubClient,
    msg: &HealthCheckMessage,
    failed: &[Job],
    runs: &[WfRun],
) -> Vec<(Job, Blame)> {
    let mut out = Vec::new();
    for j in failed {
        let record = record_of(github, msg, j, runs).await;
        out.push((j.clone(), blame(record.as_ref())));
    }
    out
}

/// The default branch, when it does not hold the merge commit (a deploy of
/// a commit only another branch has). `None` when it holds it or GitHub
/// could not say: the check claims only what it read.
async fn off_default(github: &GitHubClient, msg: &HealthCheckMessage) -> Option<String> {
    let (owner, repo) = (msg.repo_owner.as_str(), msg.repo_name.as_str());
    let default_branch = github.get_default_branch(owner, repo).await.ok()?;
    let status = github
        .compare_status(owner, repo, &msg.merge_sha, &default_branch)
        .await
        .map_err(|e| warn!(pr = msg.pr_number, error = %e, "Health check: could not read whether the default branch holds the merge"))
        .ok()?;
    (!super::review_actions::default_branch_holds(&status)).then_some(default_branch)
}

/// The merge's deploy as read: its jobs, the follows (for the comment), the
/// follows to carry forward, and the workflow runs the jobs belong to.
type Deploy = (Vec<Job>, Vec<Follow>, Vec<FollowedDeploy>, Vec<WfRun>);

/// Reads the merge commit's deploy, following superseded runs.
async fn read_deploy(github: &GitHubClient, msg: &HealthCheckMessage) -> Result<Deploy, BoxErr> {
    let own_checks = check_runs_of(github, msg, &msg.merge_sha).await?;
    let own_runs = runs_of(github, msg, &msg.merge_sha).await?;
    let mut follows: Vec<Follow> = Vec::new();
    let mut carried: Vec<FollowedDeploy> = Vec::new();
    let mut orphans: Vec<WfRun> = Vec::new();
    for run in own_runs
        .iter()
        .filter(|r| r.deploys_commit() && r.superseded())
    {
        let mut current = run.clone();
        let mut found: Option<WfRun> = None;
        for _ in 0..MAX_FOLLOW_HOPS {
            // Reuse the run found on an earlier tick, if any.
            let known = msg
                .followed
                .iter()
                .find(|f| f.superseded_run_id == current.id)
                .cloned();
            let next = match known {
                Some(k) => github
                    .get_workflow_run(&msg.repo_owner, &msg.repo_name, k.run_id)
                    .await
                    .ok()
                    .map(|v| WfRun::from_json(&v)),
                None => None,
            };
            let next = match next {
                Some(n) => Some(n),
                None => find_successor(github, msg, &current).await?,
            };
            let Some(next) = next else { break };
            carried.push(FollowedDeploy {
                superseded_run_id: current.id,
                run_id: next.id,
                head_sha: next.head_sha.clone(),
            });
            let again = next.superseded();
            found = Some(next.clone());
            if !again {
                break;
            }
            current = next;
        }
        match found {
            Some(successor) => {
                let successor_checks = check_runs_of(github, msg, &successor.head_sha).await?;
                follows.push(Follow {
                    superseded: run.clone(),
                    successor,
                    successor_checks,
                });
            }
            // Cancelled and nothing later deployed it: not a failure.
            None if run.conclusion == "cancelled" => orphans.push(run.clone()),
            None => {}
        }
    }
    // Runs held for an environment approval, and where.
    let mut approvals: Vec<Approval> = Vec::new();
    let live = own_runs
        .iter()
        .filter(|r| r.deploys_commit() && !r.superseded())
        .chain(follows.iter().map(|f| &f.successor));
    for r in live.filter(|r| r.status == "waiting") {
        let environments = github
            .pending_deployments(&msg.repo_owner, &msg.repo_name, r.id)
            .await
            .unwrap_or_default()
            .iter()
            .filter_map(|d| d["environment"]["name"].as_str().map(String::from))
            .collect();
        approvals.push(Approval {
            suite_id: r.suite_id,
            environments,
            run_url: r.url.clone(),
        });
    }
    let jobs = mark(
        assemble(&msg.merge_sha, &own_checks, &own_runs, &follows),
        &approvals,
        &orphans,
    );
    let runs: Vec<WfRun> = own_runs
        .iter()
        .filter(|r| r.deploys_commit())
        .cloned()
        .chain(follows.iter().map(|f| f.successor.clone()))
        .collect();
    Ok((jobs, follows, carried, runs))
}

pub async fn run(state: &WorkerState, msg: HealthCheckMessage) -> Result<(), BoxErr> {
    let github = GitHubClient::new(
        &state.secrets.github_app_id,
        &state.secrets.github_private_key,
        msg.installation_id,
        &state.http,
    )?;
    let now = chrono::Utc::now().timestamp();
    let mut msg = msg;
    if msg.later.is_some() {
        later_look(state, &github, msg, now).await;
        return Ok(());
    }
    let merged_at = *msg.merged_at.get_or_insert(now);

    let (jobs, follows, carried, runs) = match read_deploy(&github, &msg).await {
        Ok(r) => r,
        Err(e) => {
            // A failed read is no verdict: look again on the next tick.
            if now - merged_at < SAFETY_CEILING_SECS {
                warn!(pr = msg.pr_number, error = %e, "Health check: could not read the deploy, looking again");
                send_tick(state, &msg, backoff(msg.attempts)).await;
            } else {
                error!(pr = msg.pr_number, sha = %msg.merge_sha, error = %e,
                    "Health check: safety ceiling reached and the deploy could not be read");
            }
            return Ok(());
        }
    };
    msg.followed = carried;

    // An approval wait is a person's turn, not a stuck deploy: the safety
    // ceiling counts from the last look that saw one.
    if jobs.iter().any(Job::awaiting_approval) {
        msg.approval_seen_at = Some(now);
    }
    let ceiling_from = msg.approval_seen_at.unwrap_or(merged_at);
    let baseline: HashSet<String> = msg.baseline_failed.iter().cloned().collect();
    match decide_from(
        now,
        merged_at,
        ceiling_from,
        msg.attempts,
        msg.green_since,
        &jobs,
        &baseline,
    ) {
        Next::Interim {
            finished,
            failed,
            waiting,
            delay,
        } => {
            msg.green_since = None;
            if speaks(msg.quiet, None) {
                // Only what is the merge's is red while the rest waits.
                let failed: Vec<Job> = if failed.is_empty() {
                    failed
                } else {
                    settle(
                        Verdict::Failed(Vec::new()),
                        Vec::new(),
                        blames_of(&github, &msg, &failed, &runs).await,
                    )
                    .verdict
                    .failed_jobs()
                };
                let body = render_interim(&msg.merge_sha, finished, &failed, &waiting, &follows);
                upsert_comment(&github, &msg, &body).await;
            }
            info!(
                pr = msg.pr_number,
                sha = %msg.merge_sha,
                waiting = ?waiting.iter().map(|j| (&j.name, &j.environment)).collect::<Vec<_>>(),
                delay,
                "Health check: deploy waiting for approval, reported what finished"
            );
            send_tick(state, &msg, delay).await;
        }
        Next::Wait { delay, green_since } => {
            msg.green_since = green_since;
            info!(
                pr = msg.pr_number,
                sha = %msg.merge_sha,
                running = jobs.iter().filter(|j| !j.done()).count(),
                watching = green_since.is_some(),
                delay,
                "Health check: looking again"
            );
            send_tick(state, &msg, delay).await;
        }
        Next::Quiet => {
            info!(
                pr = msg.pr_number,
                sha = %msg.merge_sha,
                "Health check: no checks or deploy for the merge commit, nothing to report"
            );
        }
        Next::Post(verdict) => {
            if let Verdict::StillRunning(running) = &verdict {
                // A job GitHub left running for hours (a stuck CodeQL or
                // deploy run) is the repository's, and the pull request is
                // told below: an outcome, not CoderHelm failing.
                warn!(
                    pr = msg.pr_number,
                    sha = %msg.merge_sha,
                    running = ?running.iter().map(|j| (&j.name, &j.url, &j.started_at)).collect::<Vec<_>>(),
                    "Health check: a job still running at the safety ceiling; the pull request is told"
                );
            }
            // Each failure is judged before anything is said: what was red
            // on the parent, failed on the run before, fails across the
            // job's recent record or passed again later is named with why,
            // never blamed on the merge.
            let candidates = verdict.failed_jobs();
            let blames = if candidates.is_empty() {
                Vec::new()
            } else {
                blames_of(&github, &msg, &candidates, &runs).await
            };
            let old = old_failures(&jobs, &baseline, &msg.baseline_sha);
            let Settled {
                verdict,
                mut notes,
                confirmed,
            } = settle(verdict, old, blames);
            // A deploy that was run again after it failed is spoken for: its
            // comment says red until this look.
            let ran_again = msg.ran_again.clone();
            if !speaks(msg.quiet && ran_again.is_none(), Some(&verdict)) {
                info!(pr = msg.pr_number, sha = %msg.merge_sha, ?verdict, "Health check: quiet watch, nothing failed because of the merge, nothing to report");
                return Ok(());
            }
            // A deploy of a commit the default branch does not hold is
            // never called healthy, and is said on every verdict.
            notes.off_default = off_default(&github, &msg).await;
            let mut body = render_with(&msg.merge_sha, &verdict, &follows, &notes);
            // A failed deploy of CoderHelm's own change, new, attributable
            // to this merge and confirmed: its log is read, its jobs may run
            // again once, and the revert is opened, ready for the team's
            // approval, with what was read as its evidence. Never merged
            // here, and never for a failure not confirmed.
            let mut did = None;
            if let (Verdict::Failed(_), false) = (&verdict, confirmed.is_empty()) {
                let last = !revert_looks_again(now, merged_at);
                match propose_revert(state, &github, &msg, &confirmed, &runs, last).await {
                    Did::NotOurs => {}
                    // Its revert is open and its comment says so. The worker
                    // that did it may have died before its next message: the
                    // look for a later deploy goes on from here too.
                    Did::SaidAlready { revert, comment } => {
                        msg.later =
                            later_of(&github, &msg, &confirmed, &runs, (revert, comment), now)
                                .await;
                        if msg.later.is_some() {
                            send_tick(state, &msg, LATER_EVERY_SECS).await;
                        }
                        return Ok(());
                    }
                    Did::Said(s) => {
                        body = told(&body, &s.brief, &s.line);
                        did = Some(s);
                    }
                }
            } else if let Some(r) = &ran_again {
                body = with_revert_line(&body, &passed_again_line(&verdict, r));
                passed_again(state, &msg, &verdict, r).await;
            }
            upsert_comment(&github, &msg, &body).await;
            match did {
                // The jobs run again, or GitHub failed for a moment while
                // the revert was built: the watch looks again, and that look
                // builds it (one per merge).
                Some(Said {
                    again: Some(delay),
                    ran_again,
                    ..
                }) => {
                    msg.ran_again = ran_again.or(msg.ran_again.take());
                    if revert_looks_again(now, merged_at) {
                        send_tick(state, &msg, delay).await;
                    }
                }
                Some(s) => {
                    msg.later =
                        later_of(&github, &msg, &confirmed, &runs, (s.revert, body), now).await;
                    if msg.later.is_some() {
                        send_tick(state, &msg, LATER_EVERY_SECS).await;
                    }
                }
                None => {}
            }
            info!(pr = msg.pr_number, sha = %msg.merge_sha, ?verdict, "Health check reported");
        }
    }
    Ok(())
}

/// Whether a look's result is said on the pull request. A quiet watch (a
/// merge nobody asked a report for) speaks only for a failed deploy.
pub fn speaks(quiet: bool, verdict: Option<&Verdict>) -> bool {
    !quiet || matches!(verdict, Some(Verdict::Failed(_)))
}

/// The failed verdict's comment with what CoderHelm did about it: the
/// question it used to end on is answered by the revert's own line.
pub fn with_revert_line(body: &str, line: &str) -> String {
    const ASK: &str = " Rolling a deploy back needs the approval";
    const ASK_END: &str = "be rolled back?";
    if let (Some(a), Some(b)) = (body.find(ASK), body.find(ASK_END)) {
        if b > a {
            return format!("{} {line}{}", &body[..a], &body[b + ASK_END.len()..]);
        }
    }
    match body.rfind("\n\n<!--") {
        Some(i) => format!("{}\n\n{line}{}", &body[..i], &body[i..]),
        None => format!("{body}\n\n{line}"),
    }
}

/// The comment on a failure that was read: what failed, what is live and
/// what CoderHelm did about it. A comment shows five lines and anything past
/// them is cut, so the decision keeps its place: what `body` says beside the
/// failure is added only where there is room, but a deploy from another
/// branch is always said.
pub fn told(body: &str, brief: &[String], line: &str) -> String {
    const MAX: usize = common::comment_style::MAX_LINES;
    let mut parts = body.split("\n\n");
    let head = parts.next().unwrap_or("").trim().to_string();
    let rest: Vec<&str> = parts
        .map(str::trim)
        .filter(|p| !p.starts_with("- ") && !p.contains(" Rolling a deploy back needs"))
        .collect();
    let (mark, rest): (Vec<&str>, Vec<&str>) =
        rest.into_iter().partition(|p| p.starts_with("<!--"));
    let (warned, rest): (Vec<&str>, Vec<&str>) = rest.into_iter().partition(|p| p.starts_with('⚠'));
    let mut brief = brief.to_vec();
    let fixed = 1 + warned.len() + line.lines().count();
    brief.truncate(MAX.saturating_sub(fixed).max(1));
    let room = MAX.saturating_sub(fixed + brief.len());
    let mut out = vec![head];
    out.extend(warned.iter().map(|p| p.to_string()));
    out.extend(brief);
    out.push(line.to_string());
    out.extend(rest.iter().take(room).map(|p| p.to_string()));
    out.extend(mark.iter().map(|p| p.to_string()));
    out.join("\n\n")
}

/// [`told`] once a later deploy that holds the change passed: that goes
/// first, then what failed and what was done about it.
fn told_later(comment: &str, later: &str, merge_sha: &str) -> String {
    let lines: Vec<&str> = comment
        .lines()
        .map(str::trim)
        .filter(|l| !l.is_empty() && !l.starts_with("<!--"))
        .collect();
    let mut out = vec![lines.first().copied().unwrap_or(""), later];
    out.extend(lines.iter().find(|l| l.starts_with("- ")));
    if let Some(last) = lines
        .last()
        .filter(|l| lines.len() > 1 && !l.starts_with("- "))
    {
        out.push(last);
    }
    let mark = marker(merge_sha);
    out.push(&mark);
    out.join("\n\n")
}

/// Whether a revert GitHub failed to build for a moment is built again on
/// a later look: while the merge is inside the watch's safety ceiling, the
/// same bound every other look of the watch has.
pub fn revert_looks_again(now: i64, merged_at: i64) -> bool {
    now - merged_at < SAFETY_CEILING_SECS
}

/// What was done about a failed deploy.
enum Did {
    /// Somebody else's pull request: nothing but the report.
    NotOurs,
    /// The revert is open and the comment names it.
    SaidAlready {
        revert: u64,
        comment: String,
    },
    Said(Said),
}

struct Said {
    /// What failed and what is live, for the comment.
    brief: Vec<String>,
    /// What the comment says about it.
    line: String,
    /// Look again in this many seconds: nothing is settled yet.
    again: Option<i64>,
    ran_again: Option<RanAgain>,
    /// The open revert, 0 for none.
    revert: u64,
}

/// The deploy of a merge failed on checks that passed before it. When the
/// merged pull request is CoderHelm's own, the failure is read
/// (`deploy_failure::read`) and the revert pull request is opened (or
/// found) where it calls for one, with what was read as its evidence. The
/// watch looks again while the failed jobs run a second time, or to build
/// the revert when GitHub failed for a moment
/// (`deploy_revert::Outcome::Retry`).
async fn propose_revert(
    state: &WorkerState,
    github: &GitHubClient,
    msg: &HealthCheckMessage,
    failed: &[Job],
    runs: &[WfRun],
    last: bool,
) -> Did {
    let Some(run_id) = super::review_pr::lookup_run_by_pr(
        state,
        &msg.team_id,
        &msg.repo_owner,
        &msg.repo_name,
        msg.pr_number,
    )
    .await
    else {
        return Did::NotOurs;
    };
    if let Some((revert, comment)) = revert_said(github, msg).await {
        return Did::SaidAlready { revert, comment };
    }
    let read = super::deploy_failure::read(state, github, msg, &run_id, failed, runs, last).await;
    let mut said = Said {
        brief: read.brief,
        line: String::new(),
        again: None,
        ran_again: None,
        revert: 0,
    };
    let line = match read.next {
        super::deploy_failure::Next::Wait { line, secs, ran } => {
            said.again = Some(secs);
            said.ran_again = Some(ran);
            line
        }
        super::deploy_failure::Next::Report(line) => line,
        super::deploy_failure::Next::Revert { confirmed } => {
            let outcome = super::deploy_revert::propose(
                github,
                &super::deploy_revert::Request {
                    owner: &msg.repo_owner,
                    repo: &msg.repo_name,
                    pr_number: msg.pr_number,
                    merge_sha: &msg.merge_sha,
                    base_branch: &msg.base_branch,
                    cause: if confirmed {
                        super::deploy_revert::Cause::DeployFailed
                    } else {
                        super::deploy_revert::Cause::DeployFailedUnconfirmed
                    },
                    evidence: &read.evidence,
                },
            )
            .await;
            if matches!(outcome, super::deploy_revert::Outcome::Retry(_)) && !last {
                said.again = Some(backoff(msg.attempts));
            }
            if let super::deploy_revert::Outcome::Opened { number, .. }
            | super::deploy_revert::Outcome::Exists { number, .. } = &outcome
            {
                said.revert = *number;
            }
            let line = super::deploy_revert::report_line(&outcome);
            if confirmed {
                line
            } else {
                format!("The cause isn't confirmed: the failure doesn't show that this change broke it. {line}")
            }
        }
    };
    super::add_progress_note(
        state,
        &msg.team_id,
        &run_id,
        &format!(
            "The deploy of the merge `{}` failed on checks that passed before it ({}). {}",
            short(&msg.merge_sha),
            failed
                .iter()
                .map(|j| j.name.as_str())
                .collect::<Vec<_>>()
                .join(", "),
            line.replace('\n', " ")
        ),
    )
    .await;
    said.line = line;
    Did::Said(said)
}

/// Whether the merge's revert is open and the comment on the merged pull
/// request names it: a look that comes twice has nothing to add. The
/// revert's number and that comment.
async fn revert_said(github: &GitHubClient, msg: &HealthCheckMessage) -> Option<(u64, String)> {
    let (owner, repo) = (msg.repo_owner.as_str(), msg.repo_name.as_str());
    let branch = super::deploy_revert::branch(msg.pr_number, &msg.merge_sha);
    let open = github
        .find_open_pr_for_branch(owner, repo, &branch)
        .await
        .ok()??;
    let number = open["number"].as_u64()?;
    let revert = format!("#{number}");
    // `#4` is not named by `#41`.
    let names = |b: &str| {
        b.match_indices(&revert)
            .any(|(i, m)| !b[i + m.len()..].starts_with(|c: char| c.is_ascii_digit()))
    };
    // The comment's own slot: posting it drops every other marker.
    let mark = format!("health:{}", msg.merge_sha);
    github
        .list_issue_comments(owner, repo, msg.pr_number)
        .await
        .unwrap_or_default()
        .iter()
        .filter_map(|c| c["body"].as_str())
        .find(|b| b.contains(&mark) && names(b))
        .map(|b| (number, b.to_string()))
}

/// What is said of a deploy that failed, was run again and did not fail.
fn passed_again_line(v: &Verdict, r: &RanAgain) -> String {
    let how = match v {
        Verdict::Green | Verdict::NotBlamed(_) if r.taken => {
            "It failed once and passed when CoderHelm ran the failed jobs again on the same \
             commit, so no revert was opened."
        }
        Verdict::Green | Verdict::NotBlamed(_) => {
            "It failed once and then passed on the same commit, so no revert was opened."
        }
        _ if !r.taken => "It failed once.",
        _ => "It failed once and CoderHelm ran the failed jobs again on the same commit.",
    };
    format!("{how} The first time: {}", r.failure)
}

/// A deploy that failed and passed on one commit goes on the repository's
/// record of flaky checks, which later failures are judged with.
async fn passed_again(state: &WorkerState, msg: &HealthCheckMessage, v: &Verdict, r: &RanAgain) {
    if *v != Verdict::Green {
        return;
    }
    super::flaky::observe(
        state,
        &msg.team_id,
        &format!("{}/{}", msg.repo_owner, msg.repo_name),
        &r.workflows,
        &common::flaky_checks::Observation {
            kind: common::flaky_checks::Kind::PassedOnRerun,
            at: chrono::Utc::now().to_rfc3339(),
            pr: msg.pr_number,
            sha: msg.merge_sha.clone(),
            line: String::new(),
        },
    )
    .await;
}

/// How often GitHub is asked for a later deploy, and for how long.
const LATER_EVERY_SECS: i64 = 3600;
const LATER_FOR_SECS: i64 = 2 * 24 * 3600;
/// Later commits compared with the merge in one look.
const LATER_COMMITS: usize = 10;

/// One look for a later deploy that holds the merge and passed the jobs
/// that failed. Found, the comment and the revert's description say the
/// revert is probably not needed; it stays open for people to decide. No
/// event reaches the worker for a deploy a person's merge starts, so it is
/// asked once an hour. A queue message waits 15 minutes at most: the ones in
/// between ask nothing.
async fn later_look(
    state: &WorkerState,
    github: &GitHubClient,
    mut msg: HealthCheckMessage,
    now: i64,
) {
    let Some(mut l) = msg.later.clone() else {
        return;
    };
    if now >= l.next {
        let (owner, repo) = (msg.repo_owner.as_str(), msg.repo_name.as_str());
        let mut revert_body = None;
        if l.revert > 0 {
            match github.get_pull_request(owner, repo, l.revert).await {
                Ok(p) if p["state"].as_str() != Some("open") => return,
                Ok(p) => revert_body = Some(p["body"].as_str().unwrap_or("").to_string()),
                Err(e) => {
                    warn!(pr = l.revert, error = %e, "Health check: could not read the revert")
                }
            }
        }
        match later_pass(github, &msg, &l).await {
            Ok(Some((sha, url))) => {
                let run = if url.is_empty() {
                    "A later deploy".to_string()
                } else {
                    format!("[A later deploy]({url})")
                };
                let what = format!(
                    "{run} passed on `{}`, which holds this change: {}.",
                    short(&sha),
                    l.jobs
                        .iter()
                        .map(|j| format!("`{}`", j.name))
                        .collect::<Vec<_>>()
                        .join(", ")
                );
                let mut said = what.clone();
                if let Some(body) = revert_body {
                    said.push_str(&format!(
                        "\nThe revert #{} is probably not needed. CoderHelm leaves it open: \
                         people decide.",
                        l.revert
                    ));
                    let line = format!("{what} CoderHelm leaves this open: people decide.");
                    if let Some(b) = super::deploy_revert::with_later_pass(&body, &line) {
                        if let Err(e) =
                            super::description::save(github, owner, repo, l.revert, &b).await
                        {
                            warn!(pr = l.revert, error = %e, "Health check: could not say on the revert that a later deploy passed");
                        }
                    }
                }
                let body = told_later(&l.comment, &said, &msg.merge_sha);
                upsert_comment(github, &msg, &body).await;
                return;
            }
            Ok(None) => {}
            Err(e) => {
                warn!(pr = msg.pr_number, error = %e, "Health check: could not look for a later deploy")
            }
        }
        l.next = now + LATER_EVERY_SECS;
    }
    if l.next - l.since > LATER_FOR_SECS {
        return;
    }
    let delay = l.next - now;
    msg.later = Some(l);
    send_tick(state, &msg, delay).await;
}

/// A tag's name with its numbers left out: `v1.2.3` and `v1.10.0` are the
/// same kind of release, `v1.2.3-rc.1` is another.
fn tag_kind(tag: &str) -> String {
    let mut out = String::new();
    for c in tag.chars() {
        match c {
            c if !c.is_ascii_digit() => out.push(c),
            _ if out.ends_with('#') => {}
            _ => out.push('#'),
        }
    }
    out
}

/// What a later deploy must pass to say anything about this failure. `None`
/// when a failed job's workflow or the step it failed at isn't known:
/// nothing could be compared.
async fn later_of(
    github: &GitHubClient,
    msg: &HealthCheckMessage,
    failed: &[Job],
    runs: &[WfRun],
    (revert, comment): (u64, String),
    now: i64,
) -> Option<LaterDeploy> {
    let at = (msg.repo_owner.as_str(), msg.repo_name.as_str());
    let mut listed: Option<(u64, Vec<serde_json::Value>)> = None;
    let mut jobs: Vec<LaterJob> = Vec::new();
    for j in failed {
        let run = runs
            .iter()
            .find(|r| j.suite_id != 0 && r.suite_id == j.suite_id && !r.path.is_empty())?;
        let of_run = match listed.take().filter(|(id, _)| *id == run.id) {
            Some((_, l)) => l,
            None => super::deploy_failure::jobs_of(github, at, run.id).await,
        };
        let step = of_run
            .iter()
            .find(|l| l["id"].as_u64() == Some(j.id))
            .map(super::deploy_failure::failed_step)
            .filter(|s| !s.is_empty())?;
        listed = Some((run.id, of_run));
        jobs.push(LaterJob {
            name: j.name.clone(),
            step,
            workflow: workflow_path(run).to_string(),
            tag: if run.head_branch == msg.base_branch {
                String::new()
            } else {
                tag_kind(&run.head_branch)
            },
            failed_at: epoch(&j.completed_at).unwrap_or(now),
        });
    }
    (!jobs.is_empty()).then_some(LaterDeploy {
        revert,
        jobs,
        since: now,
        next: now + LATER_EVERY_SECS,
        comment,
    })
}

/// Whether a run's job ran the step that had failed, and it passed. A job
/// can pass with its deploy step skipped, and then nothing was deployed; so
/// it is when a step after it or another job that says it deploys was.
async fn passed_the_step(
    github: &GitHubClient,
    msg: &HealthCheckMessage,
    job: &LaterJob,
    run: u64,
) -> bool {
    let at = (msg.repo_owner.as_str(), msg.repo_name.as_str());
    let listed = super::deploy_failure::jobs_of(github, at, run).await;
    let named = |l: &serde_json::Value| l["name"].as_str() == Some(job.name.as_str());
    let left_out = |v: &serde_json::Value| {
        v["conclusion"].as_str() == Some("skipped")
            && common::deploy_stats::says_deploy(v["name"].as_str().unwrap_or(""))
    };
    let after = |l: &serde_json::Value| {
        let steps = l["steps"].as_array().cloned().unwrap_or_default();
        steps
            .into_iter()
            .skip_while(|s| s["name"].as_str() != Some(job.step.as_str()))
            .skip(1)
            .any(|s| left_out(&s))
    };
    if listed
        .iter()
        .any(|l| if named(l) { after(l) } else { left_out(l) })
    {
        return false;
    }
    let steps: Vec<&serde_json::Value> = listed
        .iter()
        .filter(|l| named(l))
        .filter_map(|l| l["steps"].as_array())
        .flatten()
        .filter(|s| !job.step.is_empty() && s["name"].as_str() == Some(job.step.as_str()))
        .collect();
    !steps.is_empty()
        && steps
            .iter()
            .all(|s| s["conclusion"].as_str() == Some("success"))
}

/// A run's workflow file, without the ref GitHub may add to it.
fn workflow_path(r: &WfRun) -> &str {
    r.path.split('@').next().unwrap_or("")
}

/// The successful runs that could pass `job` later: of its own workflow, on
/// the base branch, or on a tag of the same kind when it failed on one. A
/// pull request's own branch says nothing of a deploy.
async fn runs_like(
    github: &GitHubClient,
    msg: &HealthCheckMessage,
    job: &LaterJob,
) -> Result<Vec<WfRun>, BoxErr> {
    let (owner, repo) = (msg.repo_owner.as_str(), msg.repo_name.as_str());
    let since = chrono::DateTime::from_timestamp(msg.merged_at.unwrap_or(job.failed_at) - 60, 0)
        .unwrap_or_default()
        .format("%Y-%m-%dT%H:%M:%SZ")
        .to_string();
    let file = job.workflow.rsplit('/').next().unwrap_or("");
    let branch = if job.tag.is_empty() {
        msg.base_branch.as_str()
    } else {
        ""
    };
    let listed = github
        .list_passed_runs_since(owner, repo, file, branch, &since)
        .await?;
    let listed: Vec<WfRun> = listed.iter().map(WfRun::from_json).collect();
    let mut out = Vec::new();
    for r in listed {
        if workflow_path(&r) != job.workflow || !r.deploys_commit() {
            continue;
        }
        let same_kind = if job.tag.is_empty() {
            r.head_branch == msg.base_branch
        } else {
            // A branch can be named like a tag.
            tag_kind(&r.head_branch) == job.tag
                && github
                    .resolve_ref(owner, repo, &format!("tags/{}", r.head_branch))
                    .await
                    .is_ok()
        };
        if same_kind {
            out.push(r);
        }
    }
    Ok(out)
}

/// The commit and link of a deploy that holds the merge and passed every job
/// that failed, with the step it failed at, each in its own workflow and
/// after its failure: the merge's own, run again by a person, or a later one.
async fn later_pass(
    github: &GitHubClient,
    msg: &HealthCheckMessage,
    l: &LaterDeploy,
) -> Result<Option<(String, String)>, BoxErr> {
    let (owner, repo) = (msg.repo_owner.as_str(), msg.repo_name.as_str());
    let mut by_job: Vec<(&LaterJob, Vec<WfRun>)> = Vec::new();
    for job in &l.jobs {
        by_job.push((job, runs_like(github, msg, job).await?));
    }
    let Some((_, first)) = by_job.first() else {
        return Ok(None);
    };
    // Newest first, as GitHub lists them.
    let mut commits: Vec<&str> = Vec::new();
    for r in first {
        if !commits.contains(&r.head_sha.as_str()) {
            commits.push(&r.head_sha);
        }
    }
    for sha in commits.into_iter().take(LATER_COMMITS) {
        if sha != msg.merge_sha {
            let status = github
                .compare_status(owner, repo, &msg.merge_sha, sha)
                .await?;
            if status != "ahead" {
                continue;
            }
        }
        let checks = check_runs_of(github, msg, sha).await?;
        let mut links: Vec<String> = Vec::new();
        for (job, runs) in &by_job {
            for r in runs.iter().filter(|r| r.head_sha == sha) {
                let passed = checks.iter().any(|c| {
                    c.name == job.name
                        && c.suite_id == r.suite_id
                        && c.conclusion == "success"
                        && epoch(&c.completed_at).is_some_and(|t| t > job.failed_at)
                });
                if passed && passed_the_step(github, msg, job, r.id).await {
                    links.push(r.url.clone());
                    break;
                }
            }
        }
        if links.len() == by_job.len() {
            let url = links.swap_remove(0);
            return Ok(Some((sha.to_string(), url)));
        }
    }
    Ok(None)
}

/// One comment per merge: edit the one already posted for this merge, or
/// post it.
async fn upsert_comment(github: &GitHubClient, msg: &HealthCheckMessage, body: &str) {
    let mark = marker(&msg.merge_sha);
    let existing = github
        .list_issue_comments(&msg.repo_owner, &msg.repo_name, msg.pr_number)
        .await
        .ok()
        .and_then(|cs| {
            cs.iter()
                .find(|c| c["body"].as_str().is_some_and(|b| b.contains(&mark)))
                .map(|c| (c["id"].as_u64(), c["body"].as_str() == Some(body)))
        });
    let res = match existing {
        // Already says this (an approval wait seen again): nothing to edit.
        Some((_, true)) => return,
        Some((Some(_), false)) => {
            crate::passes::conversation::edit_own(
                github,
                &msg.repo_owner,
                &msg.repo_name,
                msg.pr_number,
                &format!("health:{}", msg.merge_sha),
                body,
            )
            .await
        }
        Some((None, false)) | None => {
            crate::passes::conversation::github(
                github,
                &msg.repo_owner,
                &msg.repo_name,
                msg.pr_number,
                common::conversation::Say::status(&format!("health:{}", msg.merge_sha), body),
            )
            .await
        }
    };
    if let Err(e) = res {
        warn!(pr = msg.pr_number, error = %e, "Health check: could not post the verdict");
    }
}

/// The baseline of a merge: the checks failing on the commit it sits on
/// (its first parent), and that commit. Never read from a branch name: by
/// the time a watch starts, the branch's head is the merge itself (or a
/// later merge), whose own early failures would hide in the baseline and
/// whose old ones would not be there.
pub async fn parent_baseline(
    github: &GitHubClient,
    owner: &str,
    repo: &str,
    merge_sha: &str,
) -> (String, Vec<String>) {
    match github.commit_tree_parents(owner, repo, merge_sha).await {
        Ok((_, parents)) => match parents.first() {
            Some(parent) => (
                parent.clone(),
                failing_checks(github, owner, repo, parent).await,
            ),
            None => (String::new(), Vec::new()),
        },
        Err(e) => {
            warn!(repo = %format!("{owner}/{repo}"), sha = %short(merge_sha), error = %e, "Health check: could not read the merge's parent; no baseline");
            (String::new(), Vec::new())
        }
    }
}

/// Schedule the first health check after a merge (SQS-delayed), with the
/// baseline read from the merge commit's first parent. Returns false if the
/// queue isn't configured.
#[allow(clippy::too_many_arguments)]
pub async fn schedule(
    state: &WorkerState,
    github: &GitHubClient,
    team_id: &str,
    installation_id: u64,
    owner: &str,
    repo: &str,
    pr_number: u64,
    base_branch: &str,
    merge_sha: &str,
) -> bool {
    // The one watch of this merge: `schedule_own` finds it and starts none.
    let _ = common::claim::claim(
        &state.dynamo,
        &state.config.settings_table_name,
        team_id,
        &watch_claim_sk(owner, repo, merge_sha),
        WATCH_CLAIM_SECS,
    )
    .await;
    let (baseline_sha, baseline_failed) = parent_baseline(github, owner, repo, merge_sha).await;
    let msg = HealthCheckMessage {
        team_id: team_id.to_string(),
        installation_id,
        repo_owner: owner.to_string(),
        repo_name: repo.to_string(),
        pr_number,
        base_branch: base_branch.to_string(),
        merge_sha: merge_sha.to_string(),
        baseline_failed,
        baseline_sha,
        attempts: 0,
        green_since: None,
        merged_at: Some(chrono::Utc::now().timestamp()),
        followed: Vec::new(),
        approval_seen_at: None,
        quiet: false,
        ran_again: None,
        later: None,
    };
    send_tick(state, &msg, backoff(0)).await
}

/// How long one claim on a merge's deploy watch holds: longer than any
/// deploy is watched.
const WATCH_CLAIM_SECS: u64 = 24 * 3600;

/// Watches the deploy of CoderHelm's own pull request merged by anyone
/// (`pr_watch`): quiet unless it fails. The checks failing before the
/// merge are read from the commit the merge sits on. One watch per merge
/// commit: a merge whose watch the team's own setting already started is
/// left to it. True when a watch runs for the merge (this one or that).
pub async fn schedule_own(
    state: &WorkerState,
    github: &GitHubClient,
    team_id: &str,
    installation_id: u64,
    (owner, repo, pr_number): (&str, &str, u64),
    base_branch: &str,
    merge_sha: &str,
) -> bool {
    if merge_sha.is_empty() || base_branch.is_empty() {
        return false;
    }
    let sk = watch_claim_sk(owner, repo, merge_sha);
    let table = &state.config.settings_table_name;
    if common::claim::claim(&state.dynamo, table, team_id, &sk, WATCH_CLAIM_SECS).await
        == common::claim::Claim::Held
    {
        return true;
    }
    let (baseline_sha, baseline) = parent_baseline(github, owner, repo, merge_sha).await;
    let msg = HealthCheckMessage {
        team_id: team_id.to_string(),
        installation_id,
        repo_owner: owner.to_string(),
        repo_name: repo.to_string(),
        pr_number,
        base_branch: base_branch.to_string(),
        merge_sha: merge_sha.to_string(),
        baseline_failed: baseline,
        baseline_sha,
        attempts: 0,
        green_since: None,
        merged_at: Some(chrono::Utc::now().timestamp()),
        followed: Vec::new(),
        approval_seen_at: None,
        quiet: true,
        ran_again: None,
        later: None,
    };
    if send_tick(state, &msg, backoff(0)).await {
        true
    } else {
        common::claim::release(&state.dynamo, table, team_id, &sk).await;
        false
    }
}

/// The claim one deploy watch of a merge commit holds.
pub fn watch_claim_sk(owner: &str, repo: &str, merge_sha: &str) -> String {
    format!("DEPLOYWATCH#{owner}/{repo}#{merge_sha}")
}

/// Send the next tick as a new message. The handler always completes the
/// message it received, so the check never relies on SQS re-delivering it.
/// Returns true on a successful send.
async fn send_tick(state: &WorkerState, msg: &HealthCheckMessage, delay: i64) -> bool {
    if state.config.ticket_queue_url.is_empty() {
        return false;
    }
    let Some((body, delay)) = tick_message(msg, delay) else {
        warn!("Health check: failed to serialize the next tick");
        return false;
    };
    for attempt in 1..=3 {
        match state
            .sqs
            .send_message()
            .queue_url(&state.config.ticket_queue_url)
            .message_body(body.clone())
            .delay_seconds(delay)
            .send()
            .await
        {
            Ok(_) => return true,
            Err(e) => warn!(attempt, error = %e, "Health check: sending the next tick failed"),
        }
    }
    error!(pr = msg.pr_number, sha = %msg.merge_sha, "Health check: could not send the next tick");
    false
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_tag_is_like_another_of_its_kind_only() {
        assert_eq!(tag_kind("v1.2.3"), "v#.#.#");
        assert_eq!(tag_kind("v1.2.3"), tag_kind("v1.10.0"));
        assert_ne!(tag_kind("v1.2.3"), tag_kind("v1.2.3-rc.1"));
        assert_ne!(tag_kind("web-1.2.3"), tag_kind("api-1.2.3"));
    }

    pub(crate) fn job(name: &str, status: &str, conclusion: &str, suite: u64, sha: &str) -> Job {
        Job {
            name: name.into(),
            status: status.into(),
            conclusion: conclusion.into(),
            url: format!("https://github.com/o/r/actions/runs/{suite}/job/1"),
            started_at: "2026-10-28T15:00:00Z".into(),
            completed_at: if status == "completed" {
                "2026-10-28T15:45:00Z".into()
            } else {
                String::new()
            },
            suite_id: suite,
            head_sha: sha.into(),
            ..Default::default()
        }
    }

    fn t(s: &str) -> i64 {
        epoch(s).unwrap()
    }

    fn none() -> HashSet<String> {
        HashSet::new()
    }

    #[test]
    fn backoff_grows_to_ten_minutes_and_stays_under_the_sqs_cap() {
        let d: Vec<i64> = (0..8).map(backoff).collect();
        assert_eq!(&d[..5], &[60, 120, 300, 600, 600]);
        assert!(d.iter().all(|x| *x <= 900));
    }

    #[test]
    fn a_running_deploy_waits_at_any_tick_count_before_the_ceiling() {
        let merged = t("2026-10-28T15:00:00Z");
        let jobs = vec![job("deploy-prod", "in_progress", "", 1, "m")];
        for ticks in [0, 15, 40, 400] {
            let now = merged + 6 * 3600;
            assert!(matches!(
                decide(now, merged, ticks, None, &jobs, &none()),
                Next::Wait { .. }
            ));
        }
    }

    #[test]
    fn green_window_starts_when_the_deploy_completes() {
        let merged = t("2026-10-28T15:00:00Z");
        let jobs = vec![job("deploy", "completed", "success", 1, "m")];
        // Completed at 15:45: at 15:50 the window has 10 minutes left.
        match decide(t("2026-10-28T15:50:00Z"), merged, 9, None, &jobs, &none()) {
            Next::Wait { delay, green_since } => {
                assert_eq!(green_since, Some(t("2026-10-28T15:45:00Z")));
                assert!(delay <= WATCH_TICK_SECS);
            }
            other => panic!("{other:?}"),
        }
        assert_eq!(
            decide(t("2026-10-28T16:00:00Z"), merged, 12, None, &jobs, &none()),
            Next::Post(Verdict::Green)
        );
    }

    #[test]
    fn no_deploy_waits_out_the_grace_period_then_stays_quiet() {
        let merged = 1_000_000;
        assert!(matches!(
            decide(merged + 300, merged, 2, None, &[], &none()),
            Next::Wait { .. }
        ));
        assert_eq!(
            decide(merged + NO_DEPLOY_GRACE_SECS, merged, 5, None, &[], &none()),
            Next::Quiet
        );
    }

    #[test]
    fn new_failures_are_reported_and_baseline_ones_ignored() {
        let merged = t("2026-10-28T15:00:00Z");
        let jobs = vec![
            job("lint", "completed", "failure", 1, "m"),
            job("e2e", "completed", "failure", 2, "m"),
            job("deploy", "completed", "success", 3, "m"),
        ];
        let baseline: HashSet<String> = ["lint".to_string()].into();
        match decide(t("2026-10-28T15:50:00Z"), merged, 9, None, &jobs, &baseline) {
            Next::Post(Verdict::Failed(f)) => {
                assert_eq!(f.len(), 1);
                assert_eq!(f[0].name, "e2e");
                let body = render("abcdef1234", &Verdict::Failed(f), &[]);
                assert!(body.contains("[**e2e**](https://github.com/o/r/actions/runs/2/job/1)"));
                assert!(!body.contains("lint"));
            }
            other => panic!("{other:?}"),
        }
        // Only baseline failures: green, not failed.
        let only_old = vec![
            job("lint", "completed", "failure", 1, "m"),
            job("deploy", "completed", "success", 3, "m"),
        ];
        assert_eq!(
            decide(
                t("2026-10-28T16:10:00Z"),
                merged,
                9,
                None,
                &only_old,
                &baseline
            ),
            Next::Post(Verdict::Green)
        );
    }

    #[test]
    fn the_safety_ceiling_names_the_running_job_and_since_when() {
        let merged = t("2026-10-28T15:00:00Z");
        let jobs = vec![
            job("build", "completed", "success", 1, "m"),
            job("deploy-prod", "in_progress", "", 2, "m"),
        ];
        let v = decide(
            merged + SAFETY_CEILING_SECS,
            merged,
            60,
            None,
            &jobs,
            &none(),
        );
        let Next::Post(verdict @ Verdict::StillRunning(_)) = v else {
            panic!("{v:?}")
        };
        let body = render("abcdef1234", &verdict, &[]);
        assert!(body.contains("[**deploy-prod**](https://github.com/o/r/actions/runs/2/job/1)"));
        assert!(body.contains("started 2026-10-28T15:00:00Z"));
        assert!(!body.contains("build"));
        assert!(!body.to_lowercase().contains("inconclusive"));
    }

    #[test]
    fn every_comment_carries_the_merge_marker() {
        for v in [
            Verdict::Green,
            Verdict::Failed(vec![job("e2e", "completed", "failure", 1, "m")]),
            Verdict::StillRunning(vec![job("d", "queued", "", 1, "m")]),
        ] {
            let body = render("abcdef1234", &v, &[]);
            assert!(body.ends_with(&marker("abcdef1234")));
            assert!(!body.to_lowercase().contains("inconclusive"));
        }
    }

    #[test]
    fn a_tick_is_a_new_message_with_its_state() {
        let msg = HealthCheckMessage {
            pr_number: 7,
            merge_sha: "m".into(),
            attempts: 3,
            merged_at: Some(100),
            green_since: Some(200),
            followed: vec![FollowedDeploy {
                superseded_run_id: 1,
                run_id: 2,
                head_sha: "n".into(),
            }],
            ..Default::default()
        };
        let (body, delay) = tick_message(&msg, 5000).unwrap();
        assert_eq!(delay, 900, "SQS caps a delay at 15 minutes");
        let v: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(v["type"], "health_check");
        assert_eq!(v["attempts"], 4);
        let back: crate::models::WorkerMessage = serde_json::from_str(&body).unwrap();
        let crate::models::WorkerMessage::HealthCheck(back) = back else {
            panic!()
        };
        assert_eq!(back.merged_at, Some(100));
        assert_eq!(back.green_since, Some(200));
        assert_eq!(back.followed, msg.followed);
    }

    #[test]
    fn an_old_message_without_the_new_fields_still_reads() {
        let raw = r#"{"type":"health_check","team_id":"T","installation_id":1,"repo_owner":"o","repo_name":"r","pr_number":1,"base_branch":"main","merge_sha":"m","attempts":14}"#;
        let m: crate::models::WorkerMessage = serde_json::from_str(raw).unwrap();
        let crate::models::WorkerMessage::HealthCheck(m) = m else {
            panic!()
        };
        assert_eq!(m.merged_at, None);
        assert!(m.followed.is_empty());
    }

    #[test]
    fn successor_candidates_are_later_push_runs_of_the_same_workflow_oldest_first() {
        let cancelled = WfRun {
            id: 10,
            workflow_id: 5,
            head_sha: "m".into(),
            event: "push".into(),
            created_at: "2026-10-28T15:00:00Z".into(),
            status: "completed".into(),
            conclusion: "cancelled".into(),
            ..Default::default()
        };
        let mk = |id, wf, sha: &str, ev: &str, at: &str| WfRun {
            id,
            workflow_id: wf,
            head_sha: sha.into(),
            event: ev.into(),
            created_at: at.into(),
            ..Default::default()
        };
        let later = vec![
            mk(14, 5, "q", "push", "2026-10-28T15:20:00Z"),
            mk(12, 5, "n", "push", "2026-10-28T15:05:00Z"),
            mk(11, 6, "n", "push", "2026-10-28T15:04:00Z"),
            mk(13, 5, "p", "pull_request", "2026-10-28T15:06:00Z"),
            mk(9, 5, "o", "push", "2026-10-28T14:00:00Z"),
            cancelled.clone(),
        ];
        let ids: Vec<u64> = successor_candidates(&cancelled, &later)
            .iter()
            .map(|r| r.id)
            .collect();
        assert_eq!(ids, vec![12, 14]);
    }

    fn waiting_run_approval() -> Approval {
        Approval {
            suite_id: 2,
            environments: vec!["production".into()],
            run_url: "https://github.com/o/r/actions/runs/2".into(),
        }
    }

    #[test]
    fn an_approval_wait_reports_what_finished_and_never_hits_the_ceiling() {
        let merged = t("2026-10-28T15:00:00Z");
        let jobs = mark(
            vec![
                job("build", "completed", "success", 1, "m"),
                job("deploy-staging", "completed", "success", 2, "m"),
                job("deploy-production", "waiting", "", 2, "m"),
            ],
            &[waiting_run_approval()],
            &[],
        );
        // Ten hours after the merge, still waiting on a person: no ceiling.
        let now = merged + 10 * 3600;
        let next = decide_from(now, merged, now, 50, None, &jobs, &none());
        let Next::Interim {
            finished,
            failed,
            waiting,
            delay,
        } = next
        else {
            panic!("{next:?}")
        };
        assert_eq!(finished, 2);
        assert!(failed.is_empty());
        assert!(delay <= 900);
        let body = render_interim("abcdef1234", finished, &failed, &waiting, &[]);
        assert!(body.contains(
            "[**deploy-production**](https://github.com/o/r/actions/runs/2) is waiting for approval in **production**"
        ));
        assert!(body.contains("that has finished passed"));
        assert!(body.ends_with(&marker("abcdef1234")));
        assert!(!body.to_lowercase().contains("stuck"));
        // Even counted from the merge, an approval wait is never "still running".
        assert!(matches!(
            decide(now, merged, 50, None, &jobs, &none()),
            Next::Interim { .. }
        ));
    }

    #[test]
    fn an_approval_wait_with_a_new_failure_reports_the_failure_and_keeps_watching() {
        let jobs = mark(
            vec![
                job("e2e-staging", "completed", "failure", 2, "m"),
                job("deploy-production", "waiting", "", 2, "m"),
            ],
            &[waiting_run_approval()],
            &[],
        );
        let merged = t("2026-10-28T15:00:00Z");
        let Next::Interim {
            finished,
            failed,
            waiting,
            ..
        } = decide(merged + 3600, merged, 9, None, &jobs, &none())
        else {
            panic!()
        };
        let body = render_interim("abcdef1234", finished, &failed, &waiting, &[]);
        assert!(body.starts_with("🔴"));
        assert!(body.contains("e2e-staging"));
        assert!(body.contains("is waiting for approval in **production**"));
    }

    #[test]
    fn a_waiting_run_without_jobs_is_marked_on_the_run() {
        let run = WfRun {
            id: 2,
            name: "Deploy".into(),
            status: "waiting".into(),
            url: "https://github.com/o/r/actions/runs/2".into(),
            head_sha: "m".into(),
            event: "push".into(),
            suite_id: 2,
            ..Default::default()
        };
        let jobs = mark(
            assemble("m", &[], &[run], &[]),
            &[waiting_run_approval()],
            &[],
        );
        assert_eq!(jobs.len(), 1);
        assert!(jobs[0].awaiting_approval());
        assert_eq!(jobs[0].environment.as_deref(), Some("production"));
    }

    #[test]
    fn the_ceiling_counts_from_the_last_approval_wait() {
        let merged = t("2026-10-28T15:00:00Z");
        let jobs = vec![job("deploy-production", "in_progress", "", 2, "m")];
        // Approved after 9 hours of waiting; running an hour since: no ceiling.
        let approved = merged + 9 * 3600;
        assert!(matches!(
            decide_from(approved + 3600, merged, approved, 40, None, &jobs, &none()),
            Next::Wait { .. }
        ));
        // Running 8 hours after the approval: the ceiling names it.
        assert!(matches!(
            decide_from(
                approved + SAFETY_CEILING_SECS,
                merged,
                approved,
                90,
                None,
                &jobs,
                &none()
            ),
            Next::Post(Verdict::StillRunning(_))
        ));
    }

    #[test]
    fn a_cancel_nothing_later_deployed_is_yellow_not_red() {
        let orphan = WfRun {
            id: 2,
            name: "Deploy".into(),
            status: "completed".into(),
            conclusion: "cancelled".into(),
            url: "https://github.com/o/r/actions/runs/2".into(),
            head_sha: "m".into(),
            event: "push".into(),
            suite_id: 2,
            ..Default::default()
        };
        let jobs = mark(
            vec![
                job("build", "completed", "success", 1, "m"),
                job("deploy-production", "completed", "cancelled", 2, "m"),
            ],
            &[],
            std::slice::from_ref(&orphan),
        );
        let merged = t("2026-10-28T15:00:00Z");
        let v = decide(merged + 3600, merged, 9, None, &jobs, &none());
        let Next::Post(verdict @ Verdict::Cancelled(_)) = v else {
            panic!("{v:?}")
        };
        let body = render("abcdef1234", &verdict, &[]);
        assert!(body.starts_with("🟡"));
        assert!(body.contains("the deploy for `abcdef1` was cancelled; nothing later deployed it"));
        assert!(
            body.contains("[**deploy-production**](https://github.com/o/r/actions/runs/2/job/1)")
        );
        assert!(!body.contains("FAILED"));
        // A run with no jobs at all is shown by the run itself.
        let jobs = mark(
            assemble("m", &[], std::slice::from_ref(&orphan), &[]),
            &[],
            &[orphan],
        );
        assert_eq!(jobs.len(), 1);
        assert!(jobs[0].cancelled_undeployed && !jobs[0].failed());
    }

    #[test]
    fn a_real_failure_beside_a_cancel_is_still_red_and_baseline_still_applies() {
        let orphan = WfRun {
            suite_id: 2,
            conclusion: "cancelled".into(),
            status: "completed".into(),
            ..Default::default()
        };
        let jobs = mark(
            vec![
                job("e2e", "completed", "failure", 1, "m"),
                job("deploy", "completed", "cancelled", 2, "m"),
            ],
            &[],
            &[orphan],
        );
        let merged = t("2026-10-28T15:00:00Z");
        assert!(matches!(
            decide(merged + 3600, merged, 9, None, &jobs, &none()),
            Next::Post(Verdict::Failed(f)) if f.len() == 1 && f[0].name == "e2e"
        ));
        let baseline: HashSet<String> = ["e2e".to_string()].into();
        assert!(matches!(
            decide(merged + 3600, merged, 9, None, &jobs, &baseline),
            Next::Post(Verdict::Cancelled(_))
        ));
        // A cancelled job that is NOT an undeployed cancel still counts.
        let plain = vec![job("deploy", "completed", "cancelled", 2, "m")];
        assert!(matches!(
            decide(merged + 3600, merged, 9, None, &plain, &none()),
            Next::Post(Verdict::Failed(_))
        ));
    }
}
