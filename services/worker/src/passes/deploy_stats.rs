//! Deploys CoderHelm started (`common::deploy_stats`): a completed workflow
//! run, from its webhook or read back from GitHub's run history, recorded
//! when CoderHelm's app triggered it and it deployed somewhere.
//!
//! The backfill reads each repository's run history a week at a time and
//! saves where it stands after every page, so a pass that runs out of time,
//! or that GitHub's rate limit pauses, continues from that page. A
//! repository that keeps failing is given up on after a few tries and named
//! as not read; the team is marked done once every repository is read or
//! named. One pass reads at a time per team (a lease on the progress item).

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Instant;

use aws_sdk_dynamodb::types::AttributeValue;
use chrono::{DateTime, Duration, Utc};
use common::deploy_stats::{self as ds, JobDef};
use common::messages::{DeployRunMessage, DeployStatsBackfillMessage};
use serde_json::{json, Value};
use tracing::{info, warn};

use crate::clients::github::{is_not_found, rate_limited, GitHubClient};
use crate::WorkerState;

type GhError = Box<dyn std::error::Error + Send + Sync>;
type Item = HashMap<String, AttributeValue>;

fn av(v: &str) -> AttributeValue {
    AttributeValue::S(v.to_string())
}

fn num(n: impl ToString) -> AttributeValue {
    AttributeValue::N(n.to_string())
}

/// A workflow file's jobs are read again after this long.
const WORKFLOW_CACHE_SECS: i64 = 3600;
/// A backfill pass stops here and queues the next one, well inside the
/// worker's 15 minutes.
const PASS_BUDGET_SECS: u64 = 600;
/// How long a pass holds the team's lease: longer than any pass can run.
const LEASE_SECS: i64 = 960;
/// Run history is read a week at a time.
const CHUNK_DAYS: i64 = 7;
/// GitHub returns at most 1,000 runs for one filtered query: a range with
/// more is halved until it fits (down to an hour).
const RUNS_CAP: u64 = 1000;
const MIN_RANGE_SECS: i64 = 3600;
/// A repository that fails this many passes in a row, reading nothing, is
/// given up on and named as not read.
const MAX_REPO_ATTEMPTS: u32 = 3;
/// A repository GitHub's rate limit stops this many times in a row before it
/// reads a page is given up on too.
const MAX_REPO_PAUSES: u32 = 24;
/// The longest delay a queued message can carry.
const MAX_DELAY_SECS: u64 = 900;
/// The wait before a pass tries the repositories that failed again.
const RETRY_DELAY_SECS: u64 = 120;
/// How many times a webhook's run waits out a rate limit before it is
/// dropped.
const MAX_RUN_ATTEMPTS: u32 = 5;
/// The most GitHub requests one backfill pass makes, whatever the budget.
const MAX_PASS_REQUESTS: usize = 1000;
/// The wait before the pass after one that used its requests. Short: the
/// headroom check before every page already leaves half of GitHub's budget
/// to live work, so the gap only spaces the passes out.
const CAP_DELAY_SECS: u64 = 60;
/// Passes in a row that end in an error (no installation, a marker that
/// can't be written) before the sweep stops starting new ones.
const MAX_FAILED_PASSES: i64 = 8;
/// The most deployments of one commit read for a run's deploys.
const MAX_DEPLOYMENTS: usize = 10;

/// GitHub refused because the app has no access to Actions here.
fn is_no_access(e: &(dyn std::error::Error + Send + Sync)) -> bool {
    let m = e.to_string();
    m.contains("(403 Forbidden)") && m.contains("not accessible by integration")
}

/// Passes a rate limit up; anything else is swallowed by the caller.
fn only_pause(e: GhError) -> Result<(), GhError> {
    if rate_limited(&*e).is_some() {
        Err(e)
    } else {
        Ok(())
    }
}

fn secs(t: DateTime<Utc>) -> String {
    t.to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
}

fn parse_time(s: &str) -> Option<DateTime<Utc>> {
    DateTime::parse_from_rfc3339(s)
        .ok()
        .map(|t| t.with_timezone(&Utc))
}

/// One page of one range of a repository's run history: where a read
/// stands, saved after every page.
#[derive(Debug, Clone, PartialEq)]
pub struct Cursor {
    pub from: DateTime<Utc>,
    pub to: DateTime<Utc>,
    pub page: u32,
}

impl Cursor {
    /// GitHub's `created` filter for the range.
    pub fn created(&self) -> String {
        format!("{}..{}", secs(self.from), secs(self.to))
    }

    fn week_from(from: DateTime<Utc>, now: DateTime<Utc>) -> Option<Cursor> {
        (from < now).then(|| Cursor {
            from,
            to: (from + Duration::days(CHUNK_DAYS)).min(now),
            page: 1,
        })
    }

    /// The first range of the window.
    pub fn first(since: DateTime<Utc>, now: DateTime<Utc>) -> Option<Cursor> {
        Self::week_from(since, now)
    }

    /// The range after this one, None once the window is read to `now`.
    pub fn next(&self, now: DateTime<Utc>) -> Option<Cursor> {
        Self::week_from(self.to, now)
    }

    /// Where a repository's read continues: the saved page, unless it fell
    /// out of the window, else the window's start.
    pub fn resume(
        saved: Option<&Cursor>,
        since: DateTime<Utc>,
        now: DateTime<Utc>,
    ) -> Option<Cursor> {
        match saved {
            Some(c) if c.to > since && c.from < now => Some(c.clone()),
            _ => Self::first(since, now),
        }
    }

    /// The first half of this range, read alone when the range holds more
    /// runs than GitHub returns. None when it is already an hour or less.
    pub fn halved(&self) -> Option<Cursor> {
        let span = self.to - self.from;
        (span.num_seconds() > MIN_RANGE_SECS).then(|| Cursor {
            from: self.from,
            to: self.from + span / 2,
            page: 1,
        })
    }
}

/// Where one repository's backfill stands, from its marker.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum RepoState {
    #[default]
    New,
    Reading,
    Done,
    NoAccess,
    Gone,
    NotRead,
}

#[derive(Debug, Clone, PartialEq, Default)]
pub struct RepoMark {
    pub state: RepoState,
    pub cursor: Option<Cursor>,
    pub attempts: u32,
    pub pauses: u32,
    pub reason: String,
}

impl RepoMark {
    /// Read from the repository's marker. A marker from before `read_state`
    /// existed was only written once the repository was read.
    pub fn from_item(item: Option<&Item>) -> RepoMark {
        let Some(i) = item else {
            return RepoMark::default();
        };
        let s = |k: &str| i.get(k).and_then(|v| v.as_s().ok()).cloned();
        let n = |k: &str| {
            i.get(k)
                .and_then(|v| v.as_n().ok())
                .and_then(|x| x.parse::<u32>().ok())
                .unwrap_or(0)
        };
        let flag = |k: &str| i.get(k).and_then(|v| v.as_bool().ok()) == Some(&true);
        let state = match s("read_state").as_deref() {
            Some("reading") => RepoState::Reading,
            Some("done") => RepoState::Done,
            Some("no_access") => RepoState::NoAccess,
            Some("gone") => RepoState::Gone,
            Some("not_read") => RepoState::NotRead,
            Some(_) => RepoState::Reading,
            None if flag("no_access") => RepoState::NoAccess,
            None if flag("gone") => RepoState::Gone,
            None => RepoState::Done,
        };
        let cursor = match (
            s("cursor_from").as_deref().and_then(parse_time),
            s("cursor_to").as_deref().and_then(parse_time),
        ) {
            (Some(from), Some(to)) => Some(Cursor {
                from,
                to,
                page: n("cursor_page").max(1),
            }),
            _ => None,
        };
        RepoMark {
            state,
            cursor,
            attempts: n("attempts"),
            pauses: n("pauses"),
            reason: s("reason").unwrap_or_default(),
        }
    }
}

/// What a pass does with a repository whose read stopped on an error.
#[derive(Debug, Clone, PartialEq)]
pub enum AfterError {
    /// GitHub's rate limit: save, and continue in a pass after this wait.
    Pause(u64),
    /// Try again in the next pass.
    Retry,
    /// Stop trying: the repository is named as not read, with this reason.
    GiveUp(String),
}

/// A plain reason from an error: GitHub's status when it gave one.
fn plain_reason(message: &str) -> String {
    let status = message
        .split_once("error (")
        .and_then(|(_, rest)| rest.split_once(')'))
        .map(|(s, _)| s.to_string());
    match status {
        Some(s) => format!("GitHub answered {s}"),
        None => common::truncate_str(message.trim(), 160).to_string(),
    }
}

/// `wait`: GitHub's rate limit asked for this wait. `progressed`: the pass
/// read at least a page of this repository before the error, which starts
/// the count of failures in a row again.
pub fn after_error(
    wait: Option<u64>,
    message: &str,
    mark: &RepoMark,
    progressed: bool,
) -> AfterError {
    if let Some(w) = wait {
        let pauses = if progressed { 1 } else { mark.pauses + 1 };
        return if pauses >= MAX_REPO_PAUSES {
            AfterError::GiveUp("GitHub kept refusing for its rate limit".into())
        } else {
            AfterError::Pause(w)
        };
    }
    let attempts = if progressed { 1 } else { mark.attempts + 1 };
    if attempts >= MAX_REPO_ATTEMPTS {
        AfterError::GiveUp(plain_reason(message))
    } else {
        AfterError::Retry
    }
}

/// What the deploy reads need from GitHub and storage, so the reading is the
/// same code under test.
#[async_trait::async_trait]
pub trait Source: Send + Sync {
    /// GET a path under the repository.
    async fn get(&self, rest: &str) -> Result<Value, GhError>;
    /// A workflow file's jobs, None when it can't be read. An error only for
    /// GitHub's rate limit.
    async fn workflow_jobs(&self, path: &str) -> Result<Option<Vec<JobDef>>, GhError>;
    /// GitHub's deployments of a commit, each with its statuses (newest
    /// first). None when the installation can't read deployments.
    async fn deployments(&self, sha: &str) -> Result<Option<Vec<(Value, Vec<Value>)>>, GhError>;
    /// Writes one deploy record.
    async fn save_deploy(&self, item: Item) -> bool;
    /// Saves where the repository's backfill stands.
    async fn save_cursor(&self, cursor: &Cursor);
    /// While GitHub's budget for the installation is below the share
    /// background reads may spend: the seconds until it refills.
    fn headroom_wait(&self) -> Option<u64>;
    /// GitHub requests this pass has made so far.
    fn requests(&self) -> usize;
}

/// Pure: whether a run's workflow `path` names a file in the repository.
/// GitHub's own workflows (CodeQL default setup, Dependabot updates, Pages)
/// run under a `dynamic/...` path with no file behind it: there is nothing
/// to read, so it isn't asked (it answered 404 every time).
pub fn has_workflow_file(path: &str) -> bool {
    !path.is_empty() && !path.starts_with("dynamic/")
}

/// What the worker knows about one repository while it reads its deploys.
pub struct RepoReads<S: Source> {
    pub src: S,
    pub team_id: String,
    /// `owner/name`
    pub repo: String,
    pub bot: String,
    pub default_branch: String,
    pub setting: HashMap<String, String>,
    /// Workflow jobs by path, read once per pass.
    workflows: HashMap<String, Option<Vec<JobDef>>>,
    /// Whether a pushed ref is a tag, by name, asked once per pass.
    tags: HashMap<String, bool>,
}

impl<S: Source> RepoReads<S> {
    pub fn new(
        src: S,
        team_id: String,
        repo: String,
        bot: String,
        default_branch: String,
        setting: HashMap<String, String>,
    ) -> Self {
        RepoReads {
            src,
            team_id,
            repo,
            bot,
            default_branch,
            setting,
            workflows: HashMap::new(),
            tags: HashMap::new(),
        }
    }

    async fn jobs_of(&mut self, path: &str) -> Result<Option<Vec<JobDef>>, GhError> {
        if !has_workflow_file(path) {
            return Ok(None);
        }
        if let Some(j) = self.workflows.get(path) {
            return Ok(j.clone());
        }
        let j = self.src.workflow_jobs(path).await?;
        self.workflows.insert(path.to_string(), j.clone());
        Ok(j)
    }

    async fn is_tag(&mut self, name: &str) -> Result<bool, GhError> {
        if let Some(t) = self.tags.get(name) {
            return Ok(*t);
        }
        let path: Vec<String> = name
            .split('/')
            .map(|s| urlencoding::encode(s).into_owned())
            .collect();
        let t = match self
            .src
            .get(&format!("git/ref/tags/{}", path.join("/")))
            .await
        {
            Ok(_) => true,
            Err(e) => {
                only_pause(e)?;
                false
            }
        };
        self.tags.insert(name.to_string(), t);
        Ok(t)
    }

    async fn merged_by_us(&self, run: &Value) -> Result<bool, GhError> {
        let sha = run["head_sha"].as_str().unwrap_or("");
        if sha.is_empty() {
            return Ok(false);
        }
        match self.src.get(&format!("commits/{sha}/pulls")).await {
            Ok(v) => Ok(ds::merged_by_coderhelm(
                v.as_array().map(|a| a.as_slice()).unwrap_or(&[]),
                &self.bot,
            )),
            Err(e) => only_pause(e).map(|_| false),
        }
    }

    /// The run's workflow jobs when its workflow can deploy at all (the
    /// setting, its name, its file, its jobs read once per workflow); `None`
    /// when it can't.
    async fn may_deploy(&mut self, run: &Value) -> Result<Option<Option<Vec<JobDef>>>, GhError> {
        let path = run["path"].as_str().unwrap_or("").to_string();
        let file = path.rsplit('/').next().unwrap_or("").to_ascii_lowercase();
        let named = self.setting.contains_key(&file)
            || ds::says_deploy(run["name"].as_str().unwrap_or(""))
            || ds::says_deploy(&file);
        let jobs = self.jobs_of(&path).await?;
        let maybe = named
            || jobs
                .as_deref()
                .unwrap_or(&[])
                .iter()
                .any(|j| !j.environment.is_empty() || ds::says_deploy(&j.name));
        Ok(maybe.then_some(jobs))
    }

    /// Where a completed run deployed, whoever started it, and how that is
    /// known. GitHub's own record of where the run deployed comes first; the
    /// workflow is read only when it has none.
    async fn targets(
        &self,
        run: &Value,
        jobs: Option<&[JobDef]>,
    ) -> Result<(Vec<ds::Target>, ds::Known), GhError> {
        let run_id = run["id"].as_u64().unwrap_or(0);
        let sha = run["head_sha"].as_str().unwrap_or("");
        let recorded = if sha.is_empty() {
            Some(Vec::new())
        } else {
            self.src.deployments(sha).await?
        };
        let from_deployments = recorded
            .as_deref()
            .map(|d| ds::deployment_targets(run_id, d))
            .unwrap_or_default();
        if !from_deployments.is_empty() {
            return Ok((from_deployments, ds::Known::Deployments));
        }
        let known_by = if recorded.is_some() {
            ds::Known::Workflow
        } else {
            ds::Known::WorkflowNoAccess
        };
        // When the workflow file alone says where the run deployed, the jobs
        // that ran can't change it: no request for them, and a run that
        // deployed nothing (cancelled, skipped) costs none at all.
        if ds::jobs_settle(run, jobs, &self.setting) {
            return Ok((ds::run_targets(run, jobs, None, &self.setting), known_by));
        }
        let ran: Option<Vec<Value>> = match self
            .src
            .get(&format!("actions/runs/{run_id}/jobs?per_page=100"))
            .await
        {
            Ok(v) => v["jobs"].as_array().cloned(),
            Err(e) => {
                only_pause(e)?;
                warn!(run_id, "Deploys: could not read a run's jobs");
                None
            }
        };
        Ok((
            ds::run_targets(run, jobs, ran.as_deref(), &self.setting),
            known_by,
        ))
    }

    /// Records a completed run when CoderHelm started it and it deployed.
    /// Returns how many deploys it wrote. Everything known without asking
    /// GitHub is checked first: who started it, then whether its workflow can
    /// deploy at all (the setting, its name, its file, its jobs read once per
    /// workflow). Only a run that may be a deploy costs requests of its own.
    /// An error only for GitHub's rate limit.
    pub async fn record(&mut self, run: &Value) -> Result<usize, GhError> {
        if run["status"].as_str().is_some_and(|s| s != "completed") {
            return Ok(0);
        }
        let branch = run["head_branch"].as_str().unwrap_or("").to_string();
        let event = run["event"].as_str().unwrap_or("");
        let started = ds::started_by_coderhelm(run, &self.bot);
        // A merge queue's push of a PR CoderHelm may have merged.
        let queue_push = !started
            && ds::trigger(run).1 == "Bot"
            && event == "push"
            && !branch.is_empty()
            && branch == self.default_branch;
        if !started && !queue_push {
            return Ok(0);
        }
        let Some(jobs) = self.may_deploy(run).await? else {
            return Ok(0);
        };
        if queue_push && !self.merged_by_us(run).await? {
            return Ok(0);
        }
        let (targets, known_by) = self.targets(run, jobs.as_deref()).await?;
        if targets.is_empty() {
            return Ok(0);
        }
        let is_tag = event == "push"
            && branch != self.default_branch
            && !ds::pushed_a_branch(run)
            && self.is_tag(&branch).await?;
        let cause = ds::cause_of(run, &self.default_branch, is_tag);
        let mut written = 0;
        for t in &targets {
            let item = ds::stat_item_from(&self.team_id, &self.repo, run, cause, t, known_by);
            if self.src.save_deploy(item).await {
                written += 1;
            }
        }
        Ok(written)
    }
}

/// How one repository's backfill ended.
#[derive(Debug, PartialEq)]
pub enum RepoBackfill {
    Done,
    NoAccess,
    OutOfTime,
    /// The installation's budget is below the background share: wait this
    /// long for it to refill.
    Headroom(u64),
    /// The pass made its most requests.
    Capped,
}

/// Reads a repository's run history from `start` to `now`, saving the
/// cursor after every page. `progressed` is set once a page was read.
pub async fn backfill_repo<S: Source>(
    reads: &mut RepoReads<S>,
    start: Option<Cursor>,
    now: DateTime<Utc>,
    out_of_time: &(dyn Fn() -> bool + Send + Sync),
    progressed: &mut bool,
) -> Result<RepoBackfill, GhError> {
    let mut written = 0usize;
    let mut cur = start;
    while let Some(c) = cur.take() {
        if out_of_time() {
            return Ok(RepoBackfill::OutOfTime);
        }
        // Live work keeps its share of the budget: background reads yield
        // before every page, and stop at the pass's most requests.
        if let Some(wait) = reads.src.headroom_wait() {
            return Ok(RepoBackfill::Headroom(wait));
        }
        if reads.src.requests() >= MAX_PASS_REQUESTS {
            return Ok(RepoBackfill::Capped);
        }
        let rest = format!(
            "actions/runs?actor={}&status=completed&created={}&per_page=100&page={}",
            urlencoding::encode(&reads.bot),
            urlencoding::encode(&c.created()),
            c.page
        );
        let v = match reads.src.get(&rest).await {
            Ok(v) => v,
            Err(e) if is_no_access(&*e) => return Ok(RepoBackfill::NoAccess),
            Err(e) => return Err(e),
        };
        if c.page == 1 && v["total_count"].as_u64().unwrap_or(0) > RUNS_CAP {
            if let Some(h) = c.halved() {
                reads.src.save_cursor(&h).await;
                cur = Some(h);
                continue;
            }
            warn!(repo = %reads.repo, range = %c.created(), "Deploys backfill: more runs in an hour than GitHub lists");
        }
        let runs = v["workflow_runs"].as_array().cloned().unwrap_or_default();
        for run in &runs {
            written += reads.record(run).await?;
        }
        *progressed = true;
        let next = if runs.len() < 100 || c.page >= 10 {
            c.next(now)
        } else {
            Some(Cursor {
                page: c.page + 1,
                ..c
            })
        };
        if let Some(n) = &next {
            reads.src.save_cursor(n).await;
        }
        cur = next;
    }
    info!(repo = %reads.repo, written, "Deploys backfill: repository read");
    Ok(RepoBackfill::Done)
}

/// The live source: GitHub, and the settings table.
struct Live<'a> {
    state: &'a WorkerState,
    team_id: String,
    github: &'a GitHubClient,
    owner: String,
    name: String,
    mark_sk: String,
    /// GitHub requests made by the pass, shared by its repositories.
    requests: &'a AtomicUsize,
}

#[async_trait::async_trait]
impl Source for Live<'_> {
    fn headroom_wait(&self) -> Option<u64> {
        self.github.background_wait()
    }

    fn requests(&self) -> usize {
        self.requests.load(Ordering::Relaxed)
    }

    async fn get(&self, rest: &str) -> Result<Value, GhError> {
        self.requests.fetch_add(1, Ordering::Relaxed);
        self.github
            .get_repo_path(&self.owner, &self.name, rest)
            .await
    }

    async fn deployments(&self, sha: &str) -> Result<Option<Vec<(Value, Vec<Value>)>>, GhError> {
        let base = format!("/repos/{}/{}/deployments", self.owner, self.name);
        self.requests.fetch_add(1, Ordering::Relaxed);
        let Some(list) = self
            .github
            .get_granted(
                "deployments",
                &format!("{base}?sha={sha}&per_page={MAX_DEPLOYMENTS}"),
            )
            .await?
        else {
            return Ok(None);
        };
        let mut out = Vec::new();
        for d in list.as_array().into_iter().flatten().take(MAX_DEPLOYMENTS) {
            let Some(id) = d["id"].as_u64() else { continue };
            self.requests.fetch_add(1, Ordering::Relaxed);
            let statuses = match self
                .github
                .get_granted("deployments", &format!("{base}/{id}/statuses?per_page=10"))
                .await
            {
                Ok(Some(v)) => v.as_array().cloned().unwrap_or_default(),
                Ok(None) => return Ok(None),
                Err(e) => {
                    only_pause(e)?;
                    Vec::new()
                }
            };
            out.push((d.clone(), statuses));
        }
        Ok(Some(out))
    }

    async fn workflow_jobs(&self, path: &str) -> Result<Option<Vec<JobDef>>, GhError> {
        workflow_jobs(
            self.requests,
            self.state,
            &self.team_id,
            self.github,
            &self.owner,
            &self.name,
            path,
        )
        .await
    }

    async fn save_deploy(&self, item: Item) -> bool {
        match self
            .state
            .dynamo
            .put_item()
            .table_name(&self.state.config.settings_table_name)
            .set_item(Some(item))
            .send()
            .await
        {
            Ok(_) => true,
            Err(e) => {
                warn!(error = %e, "Deploys: could not record a deploy");
                false
            }
        }
    }

    async fn save_cursor(&self, c: &Cursor) {
        update(
            self.state,
            &self.team_id,
            &self.mark_sk,
            &[
                ("read_state", av("reading")),
                ("cursor_from", av(&secs(c.from))),
                ("cursor_to", av(&secs(c.to))),
                ("cursor_page", num(c.page)),
            ],
            &[],
        )
        .await;
    }
}

/// A workflow file's jobs, cached in settings for an hour. An error only for
/// GitHub's rate limit.
async fn workflow_jobs(
    requests: &AtomicUsize,
    state: &WorkerState,
    team_id: &str,
    github: &GitHubClient,
    owner: &str,
    repo: &str,
    path: &str,
) -> Result<Option<Vec<JobDef>>, GhError> {
    let table = &state.config.settings_table_name;
    let sk = format!("DWF#{owner}/{repo}#{path}").to_ascii_lowercase();
    let now = Utc::now().timestamp();
    if let Ok(r) = state
        .dynamo
        .get_item()
        .table_name(table)
        .key("pk", av(team_id))
        .key("sk", av(&sk))
        .send()
        .await
    {
        if let Some(i) = r.item() {
            let at: i64 = i
                .get("checked_at")
                .and_then(|v| v.as_n().ok())
                .and_then(|n| n.parse().ok())
                .unwrap_or(0);
            if now - at < WORKFLOW_CACHE_SECS {
                // A file that couldn't be read (deleted since) is asked again
                // only once the hour is up, not on every run that names it.
                if matches!(i.get("missing"), Some(AttributeValue::Bool(true))) {
                    return Ok(None);
                }
                let jobs: Vec<Value> = i
                    .get("jobs")
                    .and_then(|v| v.as_s().ok())
                    .and_then(|s| serde_json::from_str(s).ok())
                    .unwrap_or_default();
                return Ok(Some(
                    jobs.iter()
                        .map(|j| JobDef {
                            key: j["key"].as_str().unwrap_or("").into(),
                            name: j["name"].as_str().unwrap_or("").into(),
                            environment: j["environment"].as_str().unwrap_or("").into(),
                        })
                        .collect(),
                ));
            }
        }
    }
    requests.fetch_add(1, Ordering::Relaxed);
    let text = match github.read_file_live(owner, repo, path, "HEAD").await {
        Ok(t) => t,
        Err(e) => {
            if rate_limited(&*e).is_some() {
                return Err(e);
            }
            if crate::clients::github::is_not_found(&*e) {
                // Deleted or renamed since the run: an answer, kept for the
                // hour like any other.
                info!(path, "Deploys: a run's workflow file is no longer there");
            } else {
                warn!(path, error = %e, "Deploys: could not read a workflow file");
            }
            let _ = state
                .dynamo
                .put_item()
                .table_name(table)
                .item("pk", av(team_id))
                .item("sk", av(&sk))
                .item("missing", AttributeValue::Bool(true))
                .item("checked_at", num(now))
                .item("ttl", num(now + 86_400))
                .send()
                .await;
            return Ok(None);
        }
    };
    let Some(jobs) = ds::parse_workflow(&text) else {
        return Ok(None);
    };
    let stored: Vec<Value> = jobs
        .iter()
        .map(|j| json!({"key": j.key, "name": j.name, "environment": j.environment}))
        .collect();
    let _ = state
        .dynamo
        .put_item()
        .table_name(table)
        .item("pk", av(team_id))
        .item("sk", av(&sk))
        .item("jobs", av(&Value::Array(stored).to_string()))
        .item("checked_at", num(now))
        .item("ttl", num(now + 86_400))
        .send()
        .await;
    Ok(Some(jobs))
}

/// The repository's deploy workflows setting, from its review config.
pub(super) async fn deploy_workflows_setting(
    state: &WorkerState,
    team_id: &str,
    repo: &str,
) -> HashMap<String, String> {
    let item = state
        .dynamo
        .get_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", av(team_id))
        .key("sk", av(&format!("REVIEW_CONFIG#REPO#{repo}")))
        .send()
        .await
        .ok()
        .and_then(|r| r.item().cloned());
    ds::parse_deploy_workflows(
        item.as_ref()
            .and_then(|i| i.get("deploy_workflows"))
            .and_then(|v| v.as_s().ok())
            .map(String::as_str)
            .unwrap_or(""),
    )
}

async fn live_reads<'a>(
    state: &'a WorkerState,
    team_id: &str,
    github: &'a GitHubClient,
    requests: &'a AtomicUsize,
    owner: &str,
    name: &str,
    bot: &str,
) -> Result<RepoReads<Live<'a>>, GhError> {
    requests.fetch_add(1, Ordering::Relaxed);
    let default_branch = github.get_default_branch(owner, name).await?;
    let full = format!("{owner}/{name}");
    Ok(RepoReads::new(
        Live {
            state,
            team_id: team_id.to_string(),
            github,
            owner: owner.to_string(),
            name: name.to_string(),
            mark_sk: repo_sk(&full),
            requests,
        },
        team_id.to_string(),
        full.clone(),
        bot.to_string(),
        default_branch,
        deploy_workflows_setting(state, team_id, &full).await,
    ))
}

fn repo_sk(full_name: &str) -> String {
    format!(
        "{}{}",
        ds::BACKFILL_REPO_PREFIX,
        full_name.to_ascii_lowercase()
    )
}

/// Sends a message to the tickets queue, after `delay` seconds.
pub(crate) async fn send(state: &WorkerState, body: String, delay: u64) -> bool {
    if state.config.ticket_queue_url.is_empty() {
        return false;
    }
    match state
        .sqs
        .send_message()
        .queue_url(&state.config.ticket_queue_url)
        .message_body(body)
        .delay_seconds(delay.min(MAX_DELAY_SECS) as i32)
        .send()
        .await
    {
        Ok(_) => true,
        Err(e) => {
            warn!(error = %e, "Deploys: could not queue a message");
            false
        }
    }
}

/// What became of a merged change on GitHub since it merged.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Reached {
    Production(common::after_deploy::Deployed),
    /// Deployed only to this environment so far.
    Elsewhere(String),
    Nowhere,
}

/// Runs looked at for one merged change in one go, oldest first.
const MAX_REACHED_RUNS: usize = 60;

/// Where the merge commit `sha` has been deployed since `merged_at`, by
/// whoever: GitHub's deployments of the repository first (they name every
/// way of deploying that tells GitHub), then its workflow runs. A deploy
/// counts when its commit is the merge or contains it.
pub async fn reached(
    state: &WorkerState,
    team_id: &str,
    github: &GitHubClient,
    (owner, name): (&str, &str),
    sha: &str,
    merged_at: i64,
) -> Result<Reached, GhError> {
    let requests = AtomicUsize::new(0);
    let mut reads = live_reads(state, team_id, github, &requests, owner, name, "").await?;
    reached_by(&mut reads, sha, merged_at).await
}

pub async fn reached_by<S: Source>(
    reads: &mut RepoReads<S>,
    sha: &str,
    merged_at: i64,
) -> Result<Reached, GhError> {
    let mut contains: HashMap<String, bool> = HashMap::from([(sha.to_string(), true)]);
    let mut elsewhere: Option<String> = None;
    let epoch = |v: &Value| {
        v.as_str()
            .and_then(|t| DateTime::parse_from_rfc3339(t).ok())
            .map_or(0, |t| t.timestamp())
    };
    let deployments = match reads.src.get("deployments?per_page=50").await {
        Ok(v) => v.as_array().cloned().unwrap_or_default(),
        // Not granted, or none: the workflow runs still say.
        Err(e) => {
            only_pause(e)?;
            Vec::new()
        }
    };
    for d in deployments.iter().rev() {
        if epoch(&d["created_at"]) < merged_at {
            continue;
        }
        let env = d["environment"].as_str().unwrap_or("").to_string();
        let production = ds::env_of(&env) == Some(ds::Env::Production)
            || (d["production_environment"].as_bool() == Some(true) && ds::env_of(&env).is_none());
        let head = d["sha"].as_str().unwrap_or("");
        if !holds(reads, &mut contains, sha, head).await? {
            continue;
        }
        let id = d["id"].as_u64().unwrap_or(0);
        let statuses = match reads
            .src
            .get(&format!("deployments/{id}/statuses?per_page=10"))
            .await
        {
            Ok(v) => v.as_array().cloned().unwrap_or_default(),
            Err(e) => {
                only_pause(e)?;
                continue;
            }
        };
        let Some(ok) = statuses.iter().find(|s| s["state"] == "success") else {
            continue;
        };
        if production {
            let url = ["log_url", "target_url", "environment_url"]
                .iter()
                .find_map(|k| ok[*k].as_str().filter(|u| u.starts_with("https://")))
                .unwrap_or("")
                .to_string();
            return Ok(Reached::Production(common::after_deploy::Deployed {
                at: epoch(&ok["created_at"]),
                env,
                url,
            }));
        }
        elsewhere = Some(env);
    }
    let since = DateTime::from_timestamp(merged_at, 0)
        .unwrap_or_default()
        .format("%Y-%m-%dT%H:%M:%SZ")
        .to_string();
    let runs = reads
        .src
        .get(&format!(
            "actions/runs?status=completed&created={}&per_page=100",
            urlencoding::encode(&format!(">={since}"))
        ))
        .await;
    let runs = match runs {
        Ok(v) => v["workflow_runs"].as_array().cloned().unwrap_or_default(),
        Err(e) => {
            only_pause(e)?;
            Vec::new()
        }
    };
    let mut unnamed: Option<common::after_deploy::Deployed> = None;
    let on_the_branch = |r: &&Value| {
        !matches!(
            r["event"].as_str().unwrap_or(""),
            "pull_request" | "pull_request_target" | "pull_request_review" | "issue_comment"
        )
    };
    for run in runs
        .iter()
        .rev()
        .filter(on_the_branch)
        .take(MAX_REACHED_RUNS)
    {
        let Some(jobs) = reads.may_deploy(run).await? else {
            continue;
        };
        let head = run["head_sha"].as_str().unwrap_or("");
        if !holds(reads, &mut contains, sha, head).await? {
            continue;
        }
        let (targets, _) = reads.targets(run, jobs.as_deref()).await?;
        let deployed = |env: &str| common::after_deploy::Deployed {
            at: epoch(&run["updated_at"]),
            env: env.to_string(),
            url: run["html_url"].as_str().unwrap_or("").to_string(),
        };
        for t in targets.iter().filter(|t| t.outcome == "succeeded") {
            match t.env {
                ds::Env::Production => {
                    return Ok(Reached::Production(deployed(&t.name)));
                }
                // A deploy that names no environment is the repository's
                // own, unless one that says production comes.
                ds::Env::Other => {
                    unnamed.get_or_insert_with(|| {
                        deployed(run["name"].as_str().unwrap_or("its deploy workflow"))
                    });
                }
                _ => elsewhere = Some(t.name.clone()),
            }
        }
    }
    let waited = Utc::now().timestamp() - merged_at > UNNAMED_WAIT_SECS;
    Ok(match (unnamed.filter(|_| waited), elsewhere) {
        (Some(d), _) => Reached::Production(d),
        (None, Some(e)) => Reached::Elsewhere(e),
        (None, None) => Reached::Nowhere,
    })
}

/// How long a deploy that names no environment waits for one that says
/// production.
const UNNAMED_WAIT_SECS: i64 = 2 * 3_600;

/// Whether commit `head` is `sha` or contains it, asked once per commit.
async fn holds<S: Source>(
    reads: &RepoReads<S>,
    known: &mut HashMap<String, bool>,
    sha: &str,
    head: &str,
) -> Result<bool, GhError> {
    if head.is_empty() {
        return Ok(false);
    }
    if let Some(k) = known.get(head) {
        return Ok(*k);
    }
    let k = match reads
        .src
        .get(&format!("compare/{sha}...{head}?per_page=1"))
        .await
    {
        Ok(v) => matches!(v["status"].as_str(), Some("ahead" | "identical")),
        Err(e) => {
            only_pause(e)?;
            false
        }
    };
    known.insert(head.to_string(), k);
    Ok(k)
}

/// Records one completed workflow run from its webhook. GitHub's rate limit
/// sends the run back to wait, a few times, instead of dropping it.
pub async fn record_run(state: &WorkerState, msg: &DeployRunMessage) -> Result<(), String> {
    let Some(github) = super::plan_chat::github_for(state, &msg.team_id).await else {
        return Err("no GitHub installation for the team".into());
    };
    let requests = AtomicUsize::new(0);
    let outcome: Result<usize, GhError> = async {
        let bot = github.app_bot_login().await?;
        // The gateway may send every bot's run (it can't always know the
        // app's bot): another bot's run costs nothing more here.
        if !ds::may_be_ours(&msg.run, &bot) {
            return Ok(0);
        }
        let mut reads = live_reads(
            state,
            &msg.team_id,
            &github,
            &requests,
            &msg.repo_owner,
            &msg.repo_name,
            &bot,
        )
        .await?;
        reads.record(&msg.run).await
    }
    .await;
    let run_id = msg.run["id"].as_u64().unwrap_or(0);
    match outcome {
        Ok(n) => {
            if n > 0 {
                info!(run_id, deploys = n, "Deploy recorded");
            }
            Ok(())
        }
        Err(e) => match rate_limited(&*e) {
            Some(wait) if msg.attempts < MAX_RUN_ATTEMPTS => {
                let mut again = msg.clone();
                again.attempts += 1;
                let body = serde_json::to_string(&crate::models::WorkerMessage::DeployRun(again))
                    .map_err(|e| e.to_string())?;
                if send(state, body, wait).await {
                    info!(run_id, wait, "Deploy run waits out GitHub's rate limit");
                    Ok(())
                } else {
                    Err(format!("rate limited and could not queue again: {e}"))
                }
            }
            _ => Err(e.to_string()),
        },
    }
}

/// SET (and REMOVE) attributes of one settings item, creating it when new.
async fn update(
    state: &WorkerState,
    team_id: &str,
    sk: &str,
    sets: &[(&str, AttributeValue)],
    removes: &[&str],
) {
    let mut req = state
        .dynamo
        .update_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", av(team_id))
        .key("sk", av(sk));
    let mut set = vec!["#at = :at".to_string()];
    req = req
        .expression_attribute_names("#at", "at")
        .expression_attribute_values(":at", av(&Utc::now().to_rfc3339()));
    for (i, (k, v)) in sets.iter().enumerate() {
        set.push(format!("#s{i} = :s{i}"));
        req = req
            .expression_attribute_names(format!("#s{i}"), *k)
            .expression_attribute_values(format!(":s{i}"), v.clone());
    }
    let mut expr = format!("SET {}", set.join(", "));
    if !removes.is_empty() {
        let names: Vec<String> = (0..removes.len()).map(|i| format!("#r{i}")).collect();
        for (i, k) in removes.iter().enumerate() {
            req = req.expression_attribute_names(format!("#r{i}"), *k);
        }
        expr.push_str(&format!(" REMOVE {}", names.join(", ")));
    }
    match req.update_expression(expr).send().await {
        Ok(_) => index_team(state, team_id, sk).await,
        Err(e) => warn!(sk, error = %e, "Deploys backfill: could not write a marker"),
    }
}

const CURSOR_FIELDS: [&str; 3] = ["cursor_from", "cursor_to", "cursor_page"];

/// Marks a repository finished: read, no access, gone, or not read.
async fn finish_repo(state: &WorkerState, team_id: &str, sk: &str, how: &str, reason: &str) {
    let mut sets = vec![("read_state", av(how))];
    if how == "no_access" {
        sets.push(("no_access", AttributeValue::Bool(true)));
    }
    if !reason.is_empty() {
        sets.push(("reason", av(reason)));
    }
    update(state, team_id, sk, &sets, &CURSOR_FIELDS).await;
}

/// Takes the team's lease for this pass: free, expired, or already this
/// pass's own (a pass the backfill queued for itself). None while another
/// pass holds it; else when GitHub's rate limit lets reading resume (epoch
/// seconds, 0 when it isn't waiting).
async fn claim_lease(
    state: &WorkerState,
    team_id: &str,
    lease: &str,
) -> Result<Option<i64>, String> {
    let now = Utc::now().timestamp();
    let r = state
        .dynamo
        .update_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", av(team_id))
        .key("sk", av(ds::BACKFILL_PROGRESS_SK))
        .update_expression("SET #l = :l, #u = :u")
        .condition_expression("attribute_not_exists(#u) OR #u < :now OR #l = :l")
        .expression_attribute_names("#l", "lease")
        .expression_attribute_names("#u", "lease_until")
        .expression_attribute_values(":l", av(lease))
        .expression_attribute_values(":u", num(now + LEASE_SECS))
        .expression_attribute_values(":now", num(now))
        .return_values(aws_sdk_dynamodb::types::ReturnValue::AllNew)
        .send()
        .await;
    if r.is_ok() {
        index_team(state, team_id, ds::BACKFILL_PROGRESS_SK).await;
    }
    match r {
        Ok(out) => Ok(Some(
            out.attributes()
                .and_then(|a| a.get("resume_at"))
                .and_then(|v| v.as_n().ok())
                .and_then(|n| n.parse().ok())
                .unwrap_or(0),
        )),
        Err(e)
            if e.as_service_error()
                .is_some_and(|s| s.is_conditional_check_failed_exception()) =>
        {
            Ok(None)
        }
        Err(e) => Err(format!("claim the backfill lease: {e}")),
    }
}

async fn progress(state: &WorkerState, team_id: &str, sets: &[(&str, AttributeValue)]) {
    update(state, team_id, ds::BACKFILL_PROGRESS_SK, sets, &[]).await;
}

/// How a pass ended.
enum PassEnd {
    /// Every repository read or named: the team is marked done.
    Finished,
    /// Continue in another pass after this many seconds.
    Again(u64),
}

/// Queues the pass that continues this one, holding the lease until it runs.
/// Lets the lease go when it can't be queued, so the next ask starts over.
async fn queue_next_pass(state: &WorkerState, team_id: &str, lease: &str, delay: u64) {
    let delay = delay.min(MAX_DELAY_SECS);
    let until = Utc::now().timestamp() + delay as i64 + LEASE_SECS;
    progress(state, team_id, &[("lease_until", num(until))]).await;
    let body = serde_json::to_string(&crate::models::WorkerMessage::DeployStatsBackfill(
        DeployStatsBackfillMessage {
            team_id: team_id.to_string(),
            lease: Some(lease.to_string()),
        },
    ))
    .unwrap_or_default();
    if !send(state, body, delay).await {
        progress(state, team_id, &[("lease_until", num(0))]).await;
    }
}

/// Reads a team's deploys of the last `BACKFILL_DAYS` from GitHub's run
/// history. Safe to repeat: a record is keyed by its run, each repository
/// saves its cursor after every page, and one pass reads at a time. A pass
/// that runs out of time, or that GitHub's rate limit pauses, queues the
/// next one; the team is marked done once every repository is read or named
/// as not readable.
pub async fn backfill(state: &WorkerState, msg: &DeployStatsBackfillMessage) -> Result<(), String> {
    let team_id = msg.team_id.as_str();
    let read = |sk: &'static str| async move {
        state
            .dynamo
            .get_item()
            .table_name(&state.config.settings_table_name)
            .key("pk", av(team_id))
            .key("sk", av(sk))
            .send()
            .await
            .map(|r| r.item().cloned())
            .map_err(|e| format!("read {sk}: {e}"))
    };
    let done = read(ds::BACKFILL_MARKER_SK).await?;
    // Once every repository was read, a pass runs only to read a hole back
    // (`open_gap_fill`).
    let gap = match &done {
        Some(_) => match gap_open(read(ds::BACKFILL_PROGRESS_SK).await?.as_ref()) {
            Some(g) => Some(g),
            None => return Ok(()),
        },
        None => None,
    };
    let lease = msg
        .lease
        .clone()
        .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
    let Some(resume_at) = claim_lease(state, team_id, &lease).await? else {
        info!(team_id, "Deploys backfill: another pass is reading");
        return Ok(());
    };
    // GitHub asked for a longer wait than one queued delay covers: wait on
    // without asking it anything.
    let wait = resume_at - Utc::now().timestamp();
    if wait > 0 {
        queue_next_pass(state, team_id, &lease, wait as u64).await;
        return Ok(());
    }
    match backfill_pass(state, team_id, gap.is_some()).await {
        Ok(PassEnd::Finished) => {
            let mut sets = vec![("done", AttributeValue::Bool(true))];
            if let Some(g) = &gap {
                info!(team_id, gap_from = %g, "Deploys gap fill done");
                sets.push(("gap_filled_from", av(g)));
                sets.push(("gap_filled_at", av(&Utc::now().to_rfc3339())));
            }
            update(
                state,
                team_id,
                ds::BACKFILL_PROGRESS_SK,
                &sets,
                &[
                    "lease",
                    "lease_until",
                    "failed_passes",
                    "last_error",
                    "gap_from",
                ],
            )
            .await;
            Ok(())
        }
        Ok(PassEnd::Again(delay)) => {
            update(
                state,
                team_id,
                ds::BACKFILL_PROGRESS_SK,
                &[],
                &["failed_passes", "last_error"],
            )
            .await;
            queue_next_pass(state, team_id, &lease, delay).await;
            Ok(())
        }
        Err(e) => {
            // The lease goes, and the sweep starts the next pass; after
            // `MAX_FAILED_PASSES` such passes in a row it stops trying.
            let _ = state
                .dynamo
                .update_item()
                .table_name(&state.config.settings_table_name)
                .key("pk", av(team_id))
                .key("sk", av(ds::BACKFILL_PROGRESS_SK))
                .update_expression("SET lease_until = :z, last_error = :e ADD failed_passes :one")
                .expression_attribute_values(":z", num(0))
                .expression_attribute_values(":e", av(&plain_reason(&e)))
                .expression_attribute_values(":one", num(1))
                .send()
                .await;
            Err(e)
        }
    }
}

/// Whether the sweep starts a pass for a team from its progress item: the
/// backfill isn't done, no pass holds the lease (one that ended without
/// queuing the next, by an error, a timeout or a lost message, let it
/// lapse), and passes haven't kept failing.
pub fn should_resume(progress: &Item, now: i64) -> bool {
    let n = |k: &str| {
        progress
            .get(k)
            .and_then(|v| v.as_n().ok())
            .and_then(|x| x.parse::<i64>().ok())
    };
    let done = matches!(progress.get("done"), Some(AttributeValue::Bool(true)));
    !done
        && n("lease_until").unwrap_or(0) < now
        && n("failed_passes").unwrap_or(0) < MAX_FAILED_PASSES
}

/// Starts the next pass of every unfinished backfill that nothing is
/// carrying on, so a backfill never waits for someone to open Analytics.
/// Runs with the 15-minute sweep; the lease keeps it from doubling a pass.
pub async fn sweep(state: &WorkerState) -> usize {
    let now = Utc::now().timestamp();
    let mut teams = Vec::new();
    let mut health = Vec::new();
    // The teams with a progress or health item come from the settings
    // index, and their items are read by key: the settings table is never
    // scanned (a capped scan of it stopped before reaching them).
    let table = &state.config.settings_table_name;
    let members =
        match common::settings_index::members(&state.dynamo, table, &ds::index_spec()).await {
            Ok(m) => m,
            Err(e) => {
                warn!(error = %e, "Deploys backfill sweep: could not read the index");
                return 0;
            }
        };
    for pk in members {
        let (progress, health_item) = match team_items(state, &pk).await {
            Ok(x) => x,
            Err(e) => {
                warn!(team_id = %pk, error = %e, "Deploys backfill sweep: could not read the team's items");
                continue;
            }
        };
        if progress.is_none() && health_item.is_none() {
            common::settings_index::remove(&state.dynamo, table, ds::INDEX, &pk).await;
            continue;
        }
        if let Some(item) = health_item.filter(|i| health_due(i, now)) {
            health.push((pk.clone(), item));
        }
        // A finished backfill (`done` written) is never resumed.
        if let Some(item) = progress.filter(|i| !i.contains_key("done")) {
            if should_resume(&item, now) {
                teams.push((pk.clone(), gap_open(Some(&item)).is_some()));
            }
        }
    }
    let mut started = 0;
    for (team_id, filling_gap) in teams {
        // Finished before `done` was written: mark it so the sweep skips it.
        // A hole being read back runs after the marker, and carries on.
        let finished = !filling_gap
            && state
                .dynamo
                .get_item()
                .table_name(&state.config.settings_table_name)
                .key("pk", av(&team_id))
                .key("sk", av(ds::BACKFILL_MARKER_SK))
                .send()
                .await
                .ok()
                .is_some_and(|r| r.item().is_some());
        if finished {
            progress(state, &team_id, &[("done", AttributeValue::Bool(true))]).await;
            continue;
        }
        let body = serde_json::to_string(&crate::models::WorkerMessage::DeployStatsBackfill(
            DeployStatsBackfillMessage {
                team_id: team_id.clone(),
                lease: None,
            },
        ))
        .unwrap_or_default();
        if send(state, body, 0).await {
            info!(team_id, "Deploys backfill sweep: started the next pass");
            started += 1;
        }
    }
    for (team_id, item) in health {
        if check_health(state, &team_id, &item).await {
            started += 1;
        }
    }
    started
}

/// A team's backfill progress item and deploy health item, read by key.
async fn team_items(
    state: &WorkerState,
    team_id: &str,
) -> Result<(Option<Item>, Option<Item>), String> {
    let get = |sk: &'static str| async move {
        state
            .dynamo
            .get_item()
            .table_name(&state.config.settings_table_name)
            .key("pk", av(team_id))
            .key("sk", av(sk))
            .send()
            .await
            .map(|r| r.item().cloned())
            .map_err(|e| aws_sdk_dynamodb::error::DisplayErrorContext(e).to_string())
    };
    let (p, h) = tokio::join!(get(ds::BACKFILL_PROGRESS_SK), get(ds::health::SK));
    Ok((p?, h?))
}

/// Names the team in the sweep's index ([`ds::INDEX`]) when `sk` is one of
/// the items the sweep reads. A failed add waits for the daily rebuild.
async fn index_team(state: &WorkerState, team_id: &str, sk: &str) {
    if sk != ds::BACKFILL_PROGRESS_SK && sk != ds::health::SK {
        return;
    }
    if let Err(e) = common::settings_index::add(
        &state.dynamo,
        &state.config.settings_table_name,
        ds::INDEX,
        team_id,
    )
    .await
    {
        warn!(team_id, error = %e, "Deploys: could not add the team to the sweep index");
    }
}

fn item_s(i: &Item, k: &str) -> String {
    i.get(k)
        .and_then(|v| v.as_s().ok())
        .cloned()
        .unwrap_or_default()
}

fn item_n(i: &Item, k: &str) -> i64 {
    i.get(k)
        .and_then(|v| v.as_n().ok())
        .and_then(|x| x.parse().ok())
        .unwrap_or(0)
}

/// The hole a pass is reading back, from the progress item: set by
/// `open_gap_fill`, cleared when the pass finishes.
pub fn gap_open(progress: Option<&Item>) -> Option<String> {
    let p = progress?;
    if matches!(p.get("done"), Some(AttributeValue::Bool(true))) {
        return None;
    }
    Some(item_s(p, "gap_from")).filter(|g| !g.is_empty())
}

/// Whether the team's deploy health is checked in this sweep: hourly.
pub fn health_due(item: &Item, now: i64) -> bool {
    let checked = parse_time(&item_s(item, "checked_at")).map_or(0, |t| t.timestamp());
    now - checked >= ds::health::CHECK_EVERY_SECS
}

/// The team's deploy records from `since` on: when each run started, and
/// its repository. Keys only.
async fn records_since(
    state: &WorkerState,
    team_id: &str,
    since: DateTime<Utc>,
) -> Result<Vec<(DateTime<Utc>, String)>, String> {
    let mut out = Vec::new();
    let mut start: Option<Item> = None;
    // Every page: a cap would leave the newest records out.
    loop {
        let page = state
            .dynamo
            .query()
            .table_name(&state.config.settings_table_name)
            .key_condition_expression("pk = :p AND sk BETWEEN :lo AND :hi")
            .expression_attribute_values(":p", av(team_id))
            .expression_attribute_values(":lo", av(&format!("{}{}", ds::PREFIX, secs(since))))
            .expression_attribute_values(":hi", av(&format!("{}~", ds::PREFIX)))
            .projection_expression("sk")
            .set_exclusive_start_key(start.take())
            .send()
            .await
            .map_err(|e| format!("read deploy records: {e}"))?;
        out.extend(
            page.items()
                .iter()
                .filter_map(|i| ds::health::of_sk(&item_s(i, "sk"))),
        );
        match page.last_evaluated_key {
            Some(k) if !k.is_empty() => start = Some(k),
            _ => break,
        }
    }
    out.sort();
    Ok(out)
}

/// Checks one team's deploy records (`ds::health`): writes the reading the
/// Learning health page shows, logs `deploy_records_stalled` (an alarm)
/// while a busy team's deploys stopped being recorded, and opens a gap fill
/// for the first hole not read yet. True when a gap fill was started.
async fn check_health(state: &WorkerState, team_id: &str, item: &Item) -> bool {
    let now = Utc::now();
    let since = now - Duration::days(ds::health::LOOKBACK_DAYS + ds::health::BUSY_DAYS_BEFORE + 1);
    let records = match records_since(state, team_id, since).await {
        Ok(r) => r,
        Err(e) => {
            warn!(team_id, error = %e, "Deploy health: could not read the records");
            return false;
        }
    };
    let times: Vec<DateTime<Utc>> = records.iter().map(|(t, _)| *t).collect();
    let newest = times.last().map(|t| secs(*t)).unwrap_or_default();
    // Runs bots triggered since the newest record: the count when the
    // newest record changed is the mark.
    let bot_runs = item_n(item, "bot_runs").max(0);
    let mark = if item_s(item, "mark_newest") == newest {
        item_n(item, "bot_runs_mark").clamp(0, bot_runs)
    } else {
        bot_runs
    };
    let since_newest = (bot_runs - mark) as u64;
    let reading = ds::health::read(&times, since_newest, now);
    let mut sets = vec![
        ("checked_at", av(&now.to_rfc3339())),
        ("state", av(reading.as_str())),
        ("newest_at", av(&newest)),
        ("mark_newest", av(&newest)),
        ("bot_runs_mark", num(mark)),
    ];
    if let ds::health::Reading::Stalled {
        since,
        busy_days,
        bot_runs,
    } = &reading
    {
        // Matched by the worker's log alarm (infra monitoring stack).
        warn!(
            team_id,
            since = %secs(*since),
            busy_days,
            bot_runs,
            "deploy_records_stalled: a team that records deploys most days recorded none for two days while its bots kept working; reading the hole back"
        );
        sets.push(("stalled_since", av(&secs(*since))));
    }
    let progress = state
        .dynamo
        .get_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", av(team_id))
        .key("sk", av(ds::BACKFILL_PROGRESS_SK))
        .send()
        .await
        .ok()
        .and_then(|r| r.item().cloned());
    // Only after the first backfill, and one read at a time.
    let idle = progress
        .as_ref()
        .is_some_and(|p| matches!(p.get("done"), Some(AttributeValue::Bool(true))));
    let filled_from = progress
        .as_ref()
        .and_then(|p| parse_time(&item_s(p, "gap_filled_from")));
    let mut opened = false;
    if idle {
        if let Some(gap) = ds::health::first_gap(&times, now, filled_from) {
            opened = open_gap_fill(state, team_id, gap, &records, now).await;
        }
    }
    update(state, team_id, ds::health::SK, &sets, &[]).await;
    opened
}

/// Reads a hole back: each repository from its newest record before the
/// hole (`ds::health::repo_starts`) to now, by the backfill's own passes.
/// The team's marker stays; a record read again is the same item.
async fn open_gap_fill(
    state: &WorkerState,
    team_id: &str,
    gap: DateTime<Utc>,
    records: &[(DateTime<Utc>, String)],
    now: DateTime<Utc>,
) -> bool {
    let repos: Vec<String> = super::plan::fetch_team_repo_list(state, team_id)
        .await
        .into_iter()
        .map(|r| r.full_name)
        .collect();
    let floor = now - Duration::days(ds::BACKFILL_DAYS);
    let starts = ds::health::repo_starts(records, &repos, gap, floor);
    for (repo, from) in &starts {
        let sk = repo_sk(repo);
        let mark = RepoMark::from_item(
            state
                .dynamo
                .get_item()
                .table_name(&state.config.settings_table_name)
                .key("pk", av(team_id))
                .key("sk", av(&sk))
                .send()
                .await
                .ok()
                .and_then(|r| r.item().cloned())
                .as_ref(),
        );
        // A repository CoderHelm can't read, or that is gone, stays so.
        if matches!(mark.state, RepoState::NoAccess | RepoState::Gone) {
            continue;
        }
        let Some(c) = Cursor::first(*from, now) else {
            continue;
        };
        update(
            state,
            team_id,
            &sk,
            &[
                ("read_state", av("reading")),
                ("cursor_from", av(&secs(c.from))),
                ("cursor_to", av(&secs(c.to))),
                ("cursor_page", num(c.page)),
                ("attempts", num(0)),
                ("pauses", num(0)),
            ],
            &["reason"],
        )
        .await;
    }
    update(
        state,
        team_id,
        ds::BACKFILL_PROGRESS_SK,
        &[
            ("gap_from", av(&secs(gap))),
            ("gap_opened_at", av(&now.to_rfc3339())),
            ("gap_filled_from", av(&secs(gap))),
            ("lease_until", num(0)),
        ],
        &["done", "failed_passes", "last_error", "resume_at"],
    )
    .await;
    info!(team_id, gap_from = %secs(gap), repos = starts.len(), "Deploys gap fill: reading the hole back");
    let body = serde_json::to_string(&crate::models::WorkerMessage::DeployStatsBackfill(
        DeployStatsBackfillMessage {
            team_id: team_id.to_string(),
            lease: None,
        },
    ))
    .unwrap_or_default();
    // Not queued: the next sweep starts it (the progress item is unfinished).
    let _ = send(state, body, 0).await;
    true
}

/// One pass over the team's repositories. `gap`: reading a hole back after
/// the first backfill finished; the team's marker (from when deploys are
/// known, which repositories can't be read) stays as it is.
async fn backfill_pass(state: &WorkerState, team_id: &str, gap: bool) -> Result<PassEnd, String> {
    let table = &state.config.settings_table_name;
    let started = Instant::now();
    let out_of_time = move || started.elapsed().as_secs() > PASS_BUDGET_SECS;
    let Some(github) = super::plan_chat::github_for(state, team_id).await else {
        return Err("no GitHub installation for the team".into());
    };
    let bot = match github.app_bot_login().await {
        Ok(b) => b,
        Err(e) => {
            return match rate_limited(&*e) {
                Some(wait) => Ok(PassEnd::Again(wait)),
                None => Err(format!("bot login: {e}")),
            }
        }
    };
    // Below the background share of the budget: wait for the reset before
    // spending anything.
    if let Some(wait) = github.background_wait() {
        info!(
            team_id,
            wait, "Deploys backfill: leaving GitHub's budget to live work"
        );
        progress(
            state,
            team_id,
            &[("resume_at", num(Utc::now().timestamp() + wait as i64))],
        )
        .await;
        return Ok(PassEnd::Again(wait));
    }
    let requests = AtomicUsize::new(0);
    let now = Utc::now();
    let since = now - Duration::days(ds::BACKFILL_DAYS);
    let repos = super::plan::fetch_team_repo_list(state, team_id).await;
    let total = repos.len();
    let mut read = 0usize;
    let mut no_access = Vec::<String>::new();
    let mut not_read = HashMap::<String, AttributeValue>::new();
    let mut retry_later = false;
    let counts = |read: usize| [("repos_total", num(total)), ("repos_read", num(read))];
    for repo in &repos {
        let Some((owner, name)) = repo.full_name.split_once('/') else {
            read += 1;
            continue;
        };
        let sk = repo_sk(&repo.full_name);
        let mark = RepoMark::from_item(
            state
                .dynamo
                .get_item()
                .table_name(table)
                .key("pk", av(team_id))
                .key("sk", av(&sk))
                .send()
                .await
                .ok()
                .and_then(|r| r.item().cloned())
                .as_ref(),
        );
        match mark.state {
            RepoState::Done | RepoState::Gone => {
                read += 1;
                continue;
            }
            RepoState::NoAccess => {
                no_access.push(repo.full_name.clone());
                read += 1;
                continue;
            }
            RepoState::NotRead => {
                not_read.insert(repo.full_name.clone(), av(&mark.reason));
                read += 1;
                continue;
            }
            RepoState::New | RepoState::Reading => {}
        }
        if out_of_time() {
            progress(state, team_id, &counts(read)).await;
            return Ok(PassEnd::Again(0));
        }
        let mut progressed = false;
        let outcome = match live_reads(state, team_id, &github, &requests, owner, name, &bot).await
        {
            Ok(mut reads) => {
                backfill_repo(
                    &mut reads,
                    Cursor::resume(mark.cursor.as_ref(), since, now),
                    now,
                    &out_of_time,
                    &mut progressed,
                )
                .await
            }
            Err(e) => Err(e),
        };
        match outcome {
            Ok(RepoBackfill::Done) => {
                finish_repo(state, team_id, &sk, "done", "").await;
                read += 1;
            }
            Ok(RepoBackfill::NoAccess) => {
                finish_repo(state, team_id, &sk, "no_access", "").await;
                no_access.push(repo.full_name.clone());
                read += 1;
            }
            Ok(RepoBackfill::OutOfTime) => {
                info!(
                    team_id,
                    "Deploys backfill: out of time, continuing in the next pass"
                );
                progress(state, team_id, &counts(read)).await;
                return Ok(PassEnd::Again(0));
            }
            Ok(RepoBackfill::Headroom(wait)) => {
                info!(
                    team_id,
                    wait, "Deploys backfill: leaving GitHub's budget to live work"
                );
                let mut sets = counts(read).to_vec();
                sets.push(("resume_at", num(Utc::now().timestamp() + wait as i64)));
                progress(state, team_id, &sets).await;
                return Ok(PassEnd::Again(wait));
            }
            Ok(RepoBackfill::Capped) => {
                info!(
                    team_id,
                    requests = requests.load(Ordering::Relaxed),
                    "Deploys backfill: the pass made its most requests"
                );
                progress(state, team_id, &counts(read)).await;
                return Ok(PassEnd::Again(CAP_DELAY_SECS));
            }
            // Gone or no longer installed: nothing to read.
            Err(e) if is_not_found(&*e) => {
                finish_repo(state, team_id, &sk, "gone", "").await;
                read += 1;
            }
            Err(e) => {
                let message = e.to_string();
                match after_error(rate_limited(&*e), &message, &mark, progressed) {
                    AfterError::Pause(wait) => {
                        let pauses = if progressed { 1 } else { mark.pauses + 1 };
                        update(
                            state,
                            team_id,
                            &sk,
                            &[("read_state", av("reading")), ("pauses", num(pauses))],
                            &[],
                        )
                        .await;
                        info!(team_id, repo = %repo.full_name, wait, "Deploys backfill: paused by GitHub's rate limit");
                        let resume_at = Utc::now().timestamp() + wait as i64;
                        let mut sets = counts(read).to_vec();
                        sets.push(("resume_at", num(resume_at)));
                        progress(state, team_id, &sets).await;
                        return Ok(PassEnd::Again(wait));
                    }
                    AfterError::Retry => {
                        let attempts = if progressed { 1 } else { mark.attempts + 1 };
                        warn!(repo = %repo.full_name, attempts, error = %message, "Deploys backfill: could not read run history; trying again");
                        update(
                            state,
                            team_id,
                            &sk,
                            &[
                                ("read_state", av("reading")),
                                ("attempts", num(attempts)),
                                ("reason", av(&plain_reason(&message))),
                            ],
                            &[],
                        )
                        .await;
                        retry_later = true;
                    }
                    AfterError::GiveUp(reason) => {
                        warn!(repo = %repo.full_name, error = %message, "Deploys backfill: giving up on a repository");
                        finish_repo(state, team_id, &sk, "not_read", &reason).await;
                        not_read.insert(repo.full_name.clone(), av(&reason));
                        read += 1;
                    }
                }
            }
        }
        progress(state, team_id, &counts(read)).await;
    }
    progress(state, team_id, &counts(read)).await;
    if retry_later {
        return Ok(PassEnd::Again(RETRY_DELAY_SECS));
    }
    if gap {
        return Ok(PassEnd::Finished);
    }
    let mut req = state
        .dynamo
        .put_item()
        .table_name(table)
        .item("pk", av(team_id))
        .item("sk", av(ds::BACKFILL_MARKER_SK))
        .item("at", av(&Utc::now().to_rfc3339()))
        .item("since", av(&secs(since)))
        .item("repos", num(total));
    if !no_access.is_empty() {
        req = req.item("no_access", AttributeValue::Ss(no_access));
    }
    if !not_read.is_empty() {
        req = req.item("not_read", AttributeValue::M(not_read));
    }
    req.send()
        .await
        .map_err(|e| format!("write backfill marker: {e}"))?;
    info!(team_id, repos = total, "Deploys backfill done");
    Ok(PassEnd::Finished)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Mutex;

    const BOT: &str = "coderhelm[bot]";

    fn t(s: &str) -> DateTime<Utc> {
        parse_time(s).unwrap()
    }

    #[test]
    fn the_backfill_reads_the_whole_window_a_week_at_a_time() {
        let now = t("2026-11-05T12:00:00Z");
        let since = now - Duration::days(ds::BACKFILL_DAYS);
        let mut ranges = Vec::new();
        let mut c = Cursor::first(since, now);
        while let Some(x) = c {
            ranges.push(x.created());
            c = x.next(now);
        }
        assert_eq!(ranges.len(), 26);
        assert_eq!(ranges[0], "2026-05-07T12:00:00Z..2026-05-14T12:00:00Z");
        assert!(ranges.last().unwrap().ends_with("..2026-11-05T12:00:00Z"));
        // Each range starts where the last ended: nothing skipped.
        for w in ranges.windows(2) {
            assert_eq!(w[0].split("..").nth(1), w[1].split("..").next());
        }
        assert!(Cursor::first(now, now).is_none());
    }

    #[test]
    fn a_read_resumes_from_its_saved_page() {
        let now = t("2026-11-05T12:00:00Z");
        let since = now - Duration::days(ds::BACKFILL_DAYS);
        let saved = Cursor {
            from: t("2026-08-01T00:00:00Z"),
            to: t("2026-08-08T00:00:00Z"),
            page: 4,
        };
        // The saved page, not the window's start.
        assert_eq!(
            Cursor::resume(Some(&saved), since, now),
            Some(saved.clone())
        );
        // A cursor that fell out of the window starts over at its start.
        let old = Cursor {
            from: since - Duration::days(30),
            to: since - Duration::days(23),
            page: 2,
        };
        assert_eq!(
            Cursor::resume(Some(&old), since, now),
            Cursor::first(since, now)
        );
        assert_eq!(Cursor::resume(None, since, now), Cursor::first(since, now));
        // Saved and read back from the marker.
        let item: Item = HashMap::from([
            ("read_state".to_string(), av("reading")),
            ("cursor_from".to_string(), av("2026-08-01T00:00:00Z")),
            ("cursor_to".to_string(), av("2026-08-08T00:00:00Z")),
            ("cursor_page".to_string(), num(4)),
            ("attempts".to_string(), num(1)),
        ]);
        let m = RepoMark::from_item(Some(&item));
        assert_eq!(m.state, RepoState::Reading);
        assert_eq!(m.cursor, Some(saved));
        assert_eq!(m.attempts, 1);
    }

    #[test]
    fn markers_from_before_the_cursor_still_read_as_finished() {
        assert_eq!(RepoMark::from_item(None).state, RepoState::New);
        let done: Item = HashMap::from([("at".to_string(), av("x"))]);
        assert_eq!(RepoMark::from_item(Some(&done)).state, RepoState::Done);
        let no: Item = HashMap::from([("no_access".to_string(), AttributeValue::Bool(true))]);
        assert_eq!(RepoMark::from_item(Some(&no)).state, RepoState::NoAccess);
        let gone: Item = HashMap::from([("gone".to_string(), AttributeValue::Bool(true))]);
        assert_eq!(RepoMark::from_item(Some(&gone)).state, RepoState::Gone);
        let given_up: Item = HashMap::from([
            ("read_state".to_string(), av("not_read")),
            ("reason".to_string(), av("GitHub answered 502 Bad Gateway")),
        ]);
        let m = RepoMark::from_item(Some(&given_up));
        assert_eq!(m.state, RepoState::NotRead);
        assert_eq!(m.reason, "GitHub answered 502 Bad Gateway");
    }

    #[test]
    fn a_range_with_more_runs_than_github_lists_is_halved() {
        let c = Cursor {
            from: t("2026-08-01T00:00:00Z"),
            to: t("2026-08-08T00:00:00Z"),
            page: 1,
        };
        let h = c.halved().unwrap();
        assert_eq!(h.created(), "2026-08-01T00:00:00Z..2026-08-04T12:00:00Z");
        let hour = Cursor {
            from: c.from,
            to: c.from + Duration::hours(1),
            page: 1,
        };
        assert!(hour.halved().is_none());
    }

    #[test]
    fn failures_are_bounded_and_rate_limits_pause() {
        let fresh = RepoMark::default();
        let msg = "HTTP status server error (502 Bad Gateway) for url (u)";
        // A rate limit is a pause, never a failure.
        assert_eq!(
            after_error(Some(300), "x", &fresh, false),
            AfterError::Pause(300)
        );
        assert_eq!(after_error(None, msg, &fresh, false), AfterError::Retry);
        let twice = RepoMark {
            attempts: MAX_REPO_ATTEMPTS - 1,
            ..Default::default()
        };
        assert_eq!(
            after_error(None, msg, &twice, false),
            AfterError::GiveUp("GitHub answered 502 Bad Gateway".into())
        );
        // A pass that read pages before failing starts the count again.
        assert_eq!(after_error(None, msg, &twice, true), AfterError::Retry);
        let stuck = RepoMark {
            pauses: MAX_REPO_PAUSES - 1,
            ..Default::default()
        };
        assert!(matches!(
            after_error(Some(60), "x", &stuck, false),
            AfterError::GiveUp(_)
        ));
        assert_eq!(
            after_error(Some(60), "x", &stuck, true),
            AfterError::Pause(60)
        );
    }

    #[test]
    fn missing_actions_access_is_told_apart_from_other_refusals() {
        let no: GhError = "HTTP status client error (403 Forbidden) for url (u): {\"message\":\"Resource not accessible by integration\"}".into();
        assert!(is_no_access(&*no));
        let limited: GhError =
            "HTTP status client error (403 Forbidden) for url (u): API rate limit exceeded".into();
        assert!(!is_no_access(&*limited));
        assert!(rate_limited(&*limited).is_some());
        let gone: GhError = "HTTP status client error (404 Not Found) for url (u)".into();
        assert!(!is_no_access(&*gone));
    }

    /// A fake GitHub: run history by `created` range and page, workflow
    /// files by path, and every request it was asked.
    #[derive(Default)]
    struct Fake {
        runs: HashMap<(String, u32), Value>,
        workflows: HashMap<String, Vec<JobDef>>,
        asked: Mutex<Vec<String>>,
        workflow_reads: AtomicUsize,
        saved: Mutex<Vec<Cursor>>,
        deploys: AtomicUsize,
        /// Requests containing this answer with GitHub's rate limit.
        limit_on: Option<String>,
        /// The installation's budget as GitHub's last response said (the
        /// clock reads 1,000).
        budget: Mutex<Option<crate::clients::github::Budget>>,
        /// Requests the pass made before this repository.
        extra_requests: usize,
        /// The commit's deployments; None: no access to deployments.
        deployments: Option<Vec<(Value, Vec<Value>)>>,
        /// Every deploy record written.
        items: Mutex<Vec<Item>>,
    }

    fn limited() -> GhError {
        "HTTP status client error (429 Too Many Requests) for url (u)".into()
    }

    #[async_trait::async_trait]
    impl Source for &Fake {
        async fn get(&self, rest: &str) -> Result<Value, GhError> {
            self.asked.lock().unwrap().push(rest.to_string());
            if self.limit_on.as_deref().is_some_and(|l| rest.contains(l)) {
                return Err(limited());
            }
            if rest.starts_with("actions/runs?") {
                let created = rest
                    .split("created=")
                    .nth(1)
                    .and_then(|s| s.split('&').next())
                    .map(|s| urlencoding::decode(s).unwrap().into_owned())
                    .unwrap();
                let page: u32 = rest.rsplit("page=").next().unwrap().parse().unwrap();
                return Ok(self
                    .runs
                    .get(&(created, page))
                    .cloned()
                    .unwrap_or(json!({"total_count": 0, "workflow_runs": []})));
            }
            if rest.contains("/jobs") {
                return Ok(json!({"jobs": [{"name": "deploy", "conclusion": "success"}]}));
            }
            Err("HTTP status client error (404 Not Found) for url (u)".into())
        }

        async fn workflow_jobs(&self, path: &str) -> Result<Option<Vec<JobDef>>, GhError> {
            self.workflow_reads.fetch_add(1, Ordering::SeqCst);
            Ok(self.workflows.get(path).cloned())
        }

        async fn deployments(
            &self,
            _sha: &str,
        ) -> Result<Option<Vec<(Value, Vec<Value>)>>, GhError> {
            Ok(self.deployments.clone())
        }

        async fn save_deploy(&self, item: Item) -> bool {
            self.deploys.fetch_add(1, Ordering::SeqCst);
            self.items.lock().unwrap().push(item);
            true
        }

        async fn save_cursor(&self, cursor: &Cursor) {
            self.saved.lock().unwrap().push(cursor.clone());
        }

        fn headroom_wait(&self) -> Option<u64> {
            crate::clients::github::background_wait(*self.budget.lock().unwrap(), 1_000)
        }

        fn requests(&self) -> usize {
            self.asked.lock().unwrap().len() + self.extra_requests
        }
    }

    /// A GitHub that answers each request by the start of its address.
    struct Says(Vec<(&'static str, Value)>);

    #[async_trait::async_trait]
    impl Source for Says {
        async fn get(&self, rest: &str) -> Result<Value, GhError> {
            self.0
                .iter()
                .find(|(k, _)| rest.starts_with(k))
                .map(|(_, v)| v.clone())
                .ok_or_else(|| "HTTP status client error (404 Not Found) for url (u)".into())
        }
        async fn workflow_jobs(&self, _: &str) -> Result<Option<Vec<JobDef>>, GhError> {
            Ok(None)
        }
        async fn deployments(&self, _: &str) -> Result<Option<Vec<(Value, Vec<Value>)>>, GhError> {
            Ok(None)
        }
        async fn save_deploy(&self, _: Item) -> bool {
            true
        }
        async fn save_cursor(&self, _: &Cursor) {}
        fn headroom_wait(&self) -> Option<u64> {
            None
        }
        fn requests(&self) -> usize {
            0
        }
    }

    async fn went(says: Vec<(&'static str, Value)>) -> Reached {
        let merged_at = t("2026-10-30T01:00:00Z").timestamp();
        let mut r = RepoReads::new(
            Says(says),
            "TEAM#t".into(),
            "acme/web".into(),
            BOT.into(),
            "main".into(),
            HashMap::new(),
        );
        reached_by(&mut r, "aaa", merged_at).await.unwrap()
    }

    fn deployment(id: u64, env: &str, sha: &str, at: &str) -> Value {
        json!({"id": id, "environment": env, "sha": sha, "created_at": at})
    }

    #[tokio::test]
    async fn a_change_is_in_production_once_a_deploy_that_holds_it_succeeded() {
        let done = json!([{"state": "success", "created_at": "2026-10-30T02:05:00Z",
            "log_url": "https://github.com/acme/web/actions/runs/9"}]);
        let on = |list: Value, compare: &str| {
            vec![
                ("deployments?", list),
                ("deployments/", done.clone()),
                ("compare/aaa...bbb", json!({ "status": compare })),
            ]
        };
        // A later commit that contains the merge carries it.
        let later = json!([deployment(1, "production", "bbb", "2026-10-30T02:00:00Z")]);
        let Reached::Production(d) = went(on(later.clone(), "ahead")).await else {
            panic!("not in production")
        };
        assert_eq!(d.env, "production");
        assert_eq!(d.at, t("2026-10-30T02:05:00Z").timestamp());
        assert_eq!(d.url, "https://github.com/acme/web/actions/runs/9");
        // One that doesn't contain it says nothing about it.
        assert_eq!(went(on(later, "diverged")).await, Reached::Nowhere);
        // A deploy from before the merge can't hold it.
        let before = json!([deployment(1, "production", "aaa", "2026-10-30T00:30:00Z")]);
        assert_eq!(went(on(before, "ahead")).await, Reached::Nowhere);
        // Staging is not production.
        let staging = json!([deployment(1, "staging", "aaa", "2026-10-30T02:00:00Z")]);
        assert_eq!(
            went(on(staging, "ahead")).await,
            Reached::Elsewhere("staging".into())
        );
        // A deploy that failed put nothing out.
        let failed = vec![
            (
                "deployments?",
                json!([deployment(1, "production", "aaa", "2026-10-30T02:00:00Z")]),
            ),
            ("deployments/", json!([{"state": "failure"}])),
        ];
        assert_eq!(went(failed).await, Reached::Nowhere);
    }

    #[tokio::test]
    async fn without_deployments_the_deploy_workflow_says() {
        let run = |event: &str, conclusion: &str| {
            let mut r = bot_run(
                7,
                event,
                "main",
                "Deploy production",
                ".github/workflows/deploy-production.yml",
            );
            r["head_sha"] = json!("aaa");
            r["conclusion"] = json!(conclusion);
            r["updated_at"] = json!("2026-10-30T02:05:00Z");
            r["html_url"] = json!("https://github.com/acme/web/actions/runs/7");
            // Whoever started it: a person's deploy counts the same.
            r["triggering_actor"] = json!({"login": "mara", "type": "User"});
            r["actor"] = r["triggering_actor"].clone();
            vec![
                ("actions/runs?", json!({ "workflow_runs": [r] })),
                (
                    "actions/runs/7/jobs",
                    json!({"jobs": [{"name": "deploy", "conclusion": conclusion}]}),
                ),
            ]
        };
        let Reached::Production(d) = went(run("push", "success")).await else {
            panic!("not in production")
        };
        assert_eq!(d.at, t("2026-10-30T02:05:00Z").timestamp());
        assert_eq!(went(run("push", "failure")).await, Reached::Nowhere);
        // A pull request's own run deploys no merged change.
        assert_eq!(went(run("pull_request", "success")).await, Reached::Nowhere);
    }

    fn bot_run(id: u64, event: &str, branch: &str, name: &str, path: &str) -> Value {
        json!({
            "id": id, "event": event, "head_branch": branch, "name": name,
            "path": path, "status": "completed", "conclusion": "success",
            "head_sha": "abc", "created_at": "2026-10-30T01:02:03Z",
            "actor": {"login": BOT, "type": "Bot"},
            "triggering_actor": {"login": BOT, "type": "Bot"},
        })
    }

    fn reads(f: &Fake) -> RepoReads<&Fake> {
        RepoReads::new(
            f,
            "TEAM#t".into(),
            "acme/web".into(),
            BOT.into(),
            "main".into(),
            HashMap::new(),
        )
    }

    fn saved(f: &Fake, key: &str) -> Vec<String> {
        f.items
            .lock()
            .unwrap()
            .iter()
            .map(|i| i[key].as_s().unwrap().clone())
            .collect()
    }

    #[tokio::test]
    async fn deployments_say_where_a_run_went_before_its_jobs_are_read() {
        let log = "https://github.com/acme/web/actions/runs/41/job/3";
        let f = Fake {
            deployments: Some(vec![(
                json!({"environment": "prod-us"}),
                vec![json!({"state": "success", "log_url": log})],
            )]),
            ..Default::default()
        };
        // The workflow's name says production; GitHub's record says prod-us,
        // and no jobs are read.
        let n = reads(&f)
            .record(&bot_run(
                41,
                "push",
                "main",
                "Deploy",
                ".github/workflows/deploy.yml",
            ))
            .await
            .unwrap();
        assert_eq!(n, 1);
        assert_eq!(saved(&f, "environment_name"), ["prod-us"]);
        assert_eq!(saved(&f, "environment"), ["production"]);
        assert_eq!(saved(&f, "source"), ["deployments"]);
        assert!(f.asked.lock().unwrap().iter().all(|a| !a.contains("/jobs")));
    }

    #[tokio::test]
    async fn without_deployments_access_the_workflow_still_says() {
        let f = Fake::default();
        let n = reads(&f)
            .record(&bot_run(
                42,
                "push",
                "main",
                "Deploy production",
                ".github/workflows/deploy.yml",
            ))
            .await
            .unwrap();
        assert_eq!(n, 1);
        assert_eq!(saved(&f, "environment"), ["production"]);
        assert_eq!(saved(&f, "source"), ["workflow_no_deployments_access"]);
    }

    #[tokio::test]
    async fn deployments_for_other_runs_leave_the_workflow_to_say() {
        let f = Fake {
            deployments: Some(vec![(
                json!({"environment": "staging"}),
                vec![
                    json!({"state": "success", "log_url": "https://github.com/acme/web/actions/runs/9/job/1"}),
                ],
            )]),
            ..Default::default()
        };
        let n = reads(&f)
            .record(&bot_run(
                43,
                "push",
                "main",
                "Deploy production",
                ".github/workflows/deploy.yml",
            ))
            .await
            .unwrap();
        assert_eq!(n, 1);
        assert_eq!(saved(&f, "environment"), ["production"]);
        assert_eq!(saved(&f, "source"), ["workflow"]);
    }

    #[tokio::test]
    async fn a_run_that_cannot_deploy_costs_no_request_of_its_own() {
        let mut f = Fake::default();
        f.workflows.insert(
            ".github/workflows/ci.yml".into(),
            vec![JobDef {
                key: "test".into(),
                name: "test".into(),
                environment: String::new(),
            }],
        );
        let mut r = reads(&f);
        // CoderHelm's pushes to its own PR branch, a CI workflow: no tag
        // lookup, no jobs read, and the workflow file read once.
        for id in 0..50 {
            let run = bot_run(
                id,
                "push",
                "coderhelm/fix-1",
                "CI",
                ".github/workflows/ci.yml",
            );
            assert_eq!(r.record(&run).await.unwrap(), 0);
        }
        assert!(f.asked.lock().unwrap().is_empty(), "{:?}", f.asked);
        assert_eq!(f.workflow_reads.load(Ordering::SeqCst), 1);
        // A person's run is never read further.
        let mut person = bot_run(99, "push", "main", "Deploy", "d.yml");
        person["triggering_actor"] = json!({"login": "someone", "type": "User"});
        assert_eq!(r.record(&person).await.unwrap(), 0);
        assert_eq!(f.workflow_reads.load(Ordering::SeqCst), 1);
    }

    /// GitHub's own workflows (CodeQL default setup) run under a
    /// `dynamic/...` path with no file behind it: never asked for, so no
    /// 404 is read and logged on every run.
    #[tokio::test]
    async fn a_dynamic_workflow_has_no_file_to_read() {
        let f = Fake::default();
        let mut r = reads(&f);
        let run = bot_run(
            7,
            "push",
            "main",
            "CodeQL",
            "dynamic/github-code-scanning/codeql",
        );
        r.record(&run).await.unwrap();
        assert_eq!(f.workflow_reads.load(Ordering::SeqCst), 0);
        assert!(!has_workflow_file("dynamic/github-code-scanning/codeql"));
        assert!(!has_workflow_file(""));
        assert!(has_workflow_file(".github/workflows/deploy.yml"));
    }

    #[tokio::test]
    async fn a_deploy_run_is_recorded_and_its_tag_asked_once() {
        let f = Fake::default();
        let mut r = reads(&f);
        for id in 0..3 {
            let run = bot_run(id, "push", "v1.2.3", "Deploy production", "deploy.yml");
            assert_eq!(r.record(&run).await.unwrap(), 1);
        }
        let asked = f.asked.lock().unwrap().clone();
        assert_eq!(
            asked
                .iter()
                .filter(|a| a.starts_with("git/ref/tags/"))
                .count(),
            1
        );
        // "Deploy production" says where it goes and no job declares an
        // environment: the jobs that ran can't change that, so none is read.
        assert_eq!(asked.iter().filter(|a| a.contains("/jobs")).count(), 0);
        assert_eq!(f.deploys.load(Ordering::SeqCst), 3);
    }

    /// The count of earlier deploys took ~2,000 requests for 48 deploys in
    /// one repository: every run of its deploy workflows read its jobs and,
    /// per new branch, asked whether the branch was a tag, though the
    /// workflow's name already settled where it went. Replayed on that shape
    /// (preview deploys on every push to a PR branch, most of them cancelled
    /// by the next push, staging and production on the default branch), a
    /// run now costs no request of its own: only the listing pages remain.
    #[tokio::test]
    async fn deploys_named_by_their_workflow_cost_no_request_per_run() {
        let mut f = Fake::default();
        let three = |a: &str, b: &str, c: &str| {
            [a, b, c]
                .iter()
                .map(|k| JobDef {
                    key: k.to_string(),
                    name: k.to_string(),
                    environment: String::new(),
                })
                .collect::<Vec<_>>()
        };
        f.workflows.insert(
            ".github/workflows/deploy-preview.yml".into(),
            three("build", "deploy_preview_web", "comment"),
        );
        f.workflows.insert(
            ".github/workflows/deploy-staging.yml".into(),
            three("build", "deploy_staging_web", "e2e_playwright"),
        );
        let mut r = reads(&f);
        let mut deploys = 0;
        for id in 0..800u64 {
            let (mut run, counts) = match id % 50 {
                // A staging deploy from the default branch.
                0 => (
                    bot_run(
                        id,
                        "push",
                        "main",
                        "Deploy Staging",
                        ".github/workflows/deploy-staging.yml",
                    ),
                    true,
                ),
                // A preview deploy that finished.
                1..=3 => (
                    bot_run(
                        id,
                        "push",
                        &format!("coderhelm/fix-{}", id / 3),
                        "Deploy Preview",
                        ".github/workflows/deploy-preview.yml",
                    ),
                    true,
                ),
                // Most preview runs are cancelled by the next push.
                _ => {
                    let mut run = bot_run(
                        id,
                        "push",
                        &format!("coderhelm/fix-{}", id / 3),
                        "Deploy Preview",
                        ".github/workflows/deploy-preview.yml",
                    );
                    run["conclusion"] = json!("cancelled");
                    (run, false)
                }
            };
            run["pull_requests"] = json!([{"number": id / 3}]);
            if id % 50 == 0 {
                run["pull_requests"] = json!([]);
            }
            let n = r.record(&run).await.unwrap();
            assert_eq!(n, usize::from(counts), "run {id}");
            deploys += n;
        }
        let asked = f.asked.lock().unwrap().clone();
        assert_eq!(deploys, 64);
        assert!(asked.is_empty(), "no request per run: {asked:?}");
        // Each workflow file is read once.
        assert_eq!(f.workflow_reads.load(Ordering::SeqCst), 2);
    }

    /// A workflow whose jobs declare where they deploy still reads which of
    /// them ran: a skipped deploy job is no deploy.
    #[tokio::test]
    async fn jobs_that_declare_an_environment_are_still_read() {
        let mut f = Fake::default();
        f.workflows.insert(
            ".github/workflows/release.yml".into(),
            vec![JobDef {
                key: "ship".into(),
                name: "ship".into(),
                environment: "production".into(),
            }],
        );
        let mut r = reads(&f);
        let run = bot_run(
            1,
            "push",
            "main",
            "Release",
            ".github/workflows/release.yml",
        );
        r.record(&run).await.unwrap();
        let asked = f.asked.lock().unwrap().clone();
        assert_eq!(asked.iter().filter(|a| a.contains("/jobs")).count(), 1);
    }

    #[tokio::test]
    async fn a_rate_limit_stops_the_read_with_its_cursor_saved() {
        let now = t("2026-11-05T12:00:00Z");
        let start = Cursor {
            from: t("2026-10-20T00:00:00Z"),
            to: t("2026-10-27T00:00:00Z"),
            page: 1,
        };
        let full: Vec<Value> = (0..100)
            .map(|i| bot_run(i, "push", "fix", "CI", "ci.yml"))
            .collect();
        let mut f = Fake {
            limit_on: Some("page=2".into()),
            ..Default::default()
        };
        f.runs.insert(
            (start.created(), 1),
            json!({"total_count": 150, "workflow_runs": full}),
        );
        let mut r = reads(&f);
        let mut progressed = false;
        let e = backfill_repo(&mut r, Some(start.clone()), now, &|| false, &mut progressed)
            .await
            .unwrap_err();
        // A pause, not a failure: the pass requeues and continues at page 2.
        assert!(rate_limited(&*e).is_some());
        assert!(progressed);
        let saved = f.saved.lock().unwrap().clone();
        assert_eq!(
            saved.last(),
            Some(&Cursor {
                page: 2,
                ..start.clone()
            })
        );
        assert_eq!(
            after_error(
                rate_limited(&*e),
                &e.to_string(),
                &RepoMark::default(),
                true
            ),
            AfterError::Pause(60)
        );
        // The next pass picks up at that page and reads to the end.
        let f2 = Fake::default();
        let mut r2 = reads(&f2);
        let mut p2 = false;
        let resumed = Cursor::resume(saved.last(), now - Duration::days(182), now);
        let end = backfill_repo(&mut r2, resumed, now, &|| false, &mut p2)
            .await
            .unwrap();
        assert_eq!(end, RepoBackfill::Done);
        let asked = f2.asked.lock().unwrap().clone();
        assert!(asked[0].contains("page=2"), "{asked:?}");
        assert!(asked[0].contains(&urlencoding::encode(&start.created()).into_owned()));
        // Then the weeks after it, up to now.
        assert!(asked.len() >= 2);
    }

    /// The backfill took an installation's whole hourly budget and every
    /// live job failed for an hour. Background reads yield at half.
    #[tokio::test]
    async fn a_pass_yields_when_the_budget_is_down_to_half() {
        use crate::clients::github::Budget;
        let now = t("2026-11-05T12:00:00Z");
        let start = Cursor::first(now - Duration::days(30), now).unwrap();
        let f = Fake::default();
        *f.budget.lock().unwrap() = Some(Budget {
            remaining: 2_400,
            limit: 5_000,
            reset: 1_000 + 1_800,
        });
        let mut r = reads(&f);
        let mut progressed = false;
        let end = backfill_repo(&mut r, Some(start.clone()), now, &|| false, &mut progressed)
            .await
            .unwrap();
        // Not a request spent: wait for the reset.
        assert_eq!(end, RepoBackfill::Headroom(1_800));
        assert!(f.asked.lock().unwrap().is_empty());
        assert!(!progressed);
        // With headroom it reads.
        *f.budget.lock().unwrap() = Some(Budget {
            remaining: 2_500,
            limit: 5_000,
            reset: 2_800,
        });
        let end = backfill_repo(&mut r, Some(start), now, &|| false, &mut progressed)
            .await
            .unwrap();
        assert_eq!(end, RepoBackfill::Done);
        assert!(!f.asked.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn a_pass_stops_at_its_most_requests() {
        let now = t("2026-11-05T12:00:00Z");
        let start = Cursor::first(now - Duration::days(30), now).unwrap();
        let f = Fake {
            extra_requests: MAX_PASS_REQUESTS - 2,
            ..Default::default()
        };
        let mut r = reads(&f);
        let mut progressed = false;
        let end = backfill_repo(&mut r, Some(start.clone()), now, &|| false, &mut progressed)
            .await
            .unwrap();
        assert_eq!(end, RepoBackfill::Capped);
        // Two pages read, then it stops with the next one saved.
        assert_eq!(f.asked.lock().unwrap().len(), 2);
        let next = start.next(now).and_then(|c| c.next(now)).unwrap();
        assert_eq!(f.saved.lock().unwrap().last(), Some(&next));
    }

    #[tokio::test]
    async fn out_of_time_keeps_the_cursor_for_the_next_pass() {
        let now = t("2026-11-05T12:00:00Z");
        let start = Cursor::first(now - Duration::days(30), now).unwrap();
        let f = Fake::default();
        let mut r = reads(&f);
        let calls = AtomicUsize::new(0);
        // Time runs out after the first range.
        let out = || calls.fetch_add(1, Ordering::SeqCst) >= 1;
        let mut progressed = false;
        let end = backfill_repo(&mut r, Some(start.clone()), now, &out, &mut progressed)
            .await
            .unwrap();
        assert_eq!(end, RepoBackfill::OutOfTime);
        assert_eq!(
            f.saved.lock().unwrap().last(),
            start.next(now).as_ref(),
            "the next week is where the next pass starts"
        );
    }

    fn progress_item(pairs: &[(&str, AttributeValue)]) -> Item {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.clone()))
            .collect()
    }

    /// A pass that errored, timed out or lost its next message left the
    /// count at "Counting earlier deploys" until someone opened Analytics
    /// and an hour had passed. The sweep now starts the next pass as soon as
    /// the lease lapses, and leaves alone a pass that holds it.
    #[test]
    fn the_sweep_resumes_a_backfill_nothing_is_carrying_on() {
        let now = 1_800_000_000;
        // A pass ended in an error: the lease was let go.
        let dropped = progress_item(&[
            ("lease_until", num(0)),
            ("failed_passes", num(1)),
            ("repos_read", num(9)),
        ]);
        assert!(should_resume(&dropped, now));
        // The worker timed out mid-pass: its lease ran out on its own.
        let lapsed = progress_item(&[("lease_until", num(now - 1))]);
        assert!(should_resume(&lapsed, now));
        // Never had a lease field written: resume.
        assert!(should_resume(&progress_item(&[]), now));
        // A pass is reading, or the next one is queued and holds the lease.
        let held = progress_item(&[("lease_until", num(now + 1200))]);
        assert!(!should_resume(&held, now));
        // Finished: never again.
        let done = progress_item(&[("done", AttributeValue::Bool(true))]);
        assert!(!should_resume(&done, now));
    }

    /// A team whose passes keep failing (no installation any more) isn't
    /// started every 15 minutes forever.
    #[test]
    fn the_sweep_stops_after_passes_keep_failing() {
        let now = 1_800_000_000;
        let failing = progress_item(&[
            ("lease_until", num(0)),
            ("failed_passes", num(MAX_FAILED_PASSES)),
        ]);
        assert!(!should_resume(&failing, now));
        let one_short = progress_item(&[
            ("lease_until", num(0)),
            ("failed_passes", num(MAX_FAILED_PASSES - 1)),
        ]);
        assert!(should_resume(&one_short, now));
    }

    /// The backfill was marked done and never read again, so seventeen days
    /// of deploys the webhooks dropped stayed missing. A hole opened for
    /// reading back is carried by the same passes until it is read.
    #[test]
    fn a_hole_opened_for_reading_back_runs_until_it_is_read() {
        let now = 1_800_000_000;
        let open = progress_item(&[
            ("gap_from", av("2026-11-06T21:26:48Z")),
            ("lease_until", num(0)),
        ]);
        assert_eq!(
            gap_open(Some(&open)).as_deref(),
            Some("2026-11-06T21:26:48Z")
        );
        assert!(should_resume(&open, now));
        // Read: done again, and nothing left open.
        let read = progress_item(&[
            ("gap_from", av("2026-11-06T21:26:48Z")),
            ("done", AttributeValue::Bool(true)),
        ]);
        assert_eq!(gap_open(Some(&read)), None);
        assert_eq!(gap_open(Some(&progress_item(&[]))), None);
        assert_eq!(gap_open(None), None);
    }

    #[test]
    fn a_teams_deploy_health_is_checked_hourly() {
        let now = Utc::now();
        let item =
            |checked: &str| -> Item { HashMap::from([("checked_at".to_string(), av(checked))]) };
        assert!(health_due(&HashMap::new(), now.timestamp()));
        let recent = item(&(now - Duration::minutes(10)).to_rfc3339());
        assert!(!health_due(&recent, now.timestamp()));
        let old = item(&(now - Duration::minutes(61)).to_rfc3339());
        assert!(health_due(&old, now.timestamp()));
    }
}
