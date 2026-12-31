//! Execution sandbox: runs a repo's REAL build/lint/tests in an isolated,
//! credential-free AWS CodeBuild container and returns the actual output, so
//! the agent can iterate against ground truth instead of guessing blind at CI.
//!
//! Flow: the worker (which holds the GitHub token) downloads the branch tarball
//! and uploads it to S3; CodeBuild fetches ONLY that S3 object through a
//! presigned GET URL and runs the pre-derived check commands. The build role
//! has no S3 access at all (no GitHub token, no DynamoDB, no KMS either): the
//! customer's build scripts run with that role, so the only objects a build
//! can touch are the ones whose URLs it was handed — its own input, and for
//! codegen its own output key (presigned PUT).
//! The verdict is read from a log marker the buildspec emits, NOT from the
//! CodeBuild build status — that cleanly separates "checks ran and failed"
//! (build SUCCEEDED, marker exit!=0) from "the sandbox itself broke" (no
//! marker), so a sandbox fault degrades to today's blind flow, never worse.
//!
//! The buildspec that emits the marker lives in infra/lib/worker-stack.ts.

use std::time::{Duration, Instant};
use tracing::{info, warn};

use aws_sdk_codebuild::types::{EnvironmentVariable, EnvironmentVariableType, StatusType};
use aws_sdk_s3::presigning::PresigningConfig;

const MARKER_END: &str = "CODERHELM_CHECKS_END exit=";
/// What a codegen build CodeBuild timed out reports: a tooling failure.
pub const CODEGEN_TIMED_OUT: &str = "the sandbox build timed out (CodeBuild TIMED_OUT)";
const MARKER_START: &str = "===CODERHELM_CHECKS_START===";
/// Poll cadence while a build runs.
const POLL_INTERVAL: Duration = Duration::from_secs(6);
/// How often a running build's new output is read for the run's terminal,
/// and the longest it waits after a read that failed (CloudWatch allows an
/// account a few of these reads a second, shared by every build).
const SHOW_EVERY: Duration = Duration::from_secs(3);
const SHOW_WAIT_MAX: Duration = Duration::from_secs(48);
/// Absolute ceiling on how long we'll wait for one build, whatever the
/// step's deadline.
const MAX_WAIT: Duration = Duration::from_secs(12 * 60);

/// Wait `d`, or less: a person cancelling the run (`common::run_stop`)
/// ends the wait at once.
async fn nap(d: Duration) {
    tokio::select! {
        _ = tokio::time::sleep(d) => {}
        _ = common::run_stop::until_stopped() => {}
    }
}

/// What a running build's poll does next.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Next {
    /// It ended: its result is read (a build that finished stands).
    Read,
    /// The run was cancelled: the build is stopped now, its output kept.
    StopForCancel,
    /// The step's time ran out: the build is stopped.
    StopForTime,
    /// Still running: wait and look again.
    Wait,
}

pub(crate) fn next(done: bool, stopped: bool, past_time: bool) -> Next {
    if done {
        Next::Read
    } else if stopped {
        Next::StopForCancel
    } else if past_time {
        Next::StopForTime
    } else {
        Next::Wait
    }
}

/// The step's real deadline for a sandbox build: the pass's own deadline
/// when it has one, never later than the invocation's (the Lambda's
/// deadline less its margin, `common::model_stream`). Outside a Lambda
/// (tests, a local process) with no pass deadline, `MAX_WAIT` from now.
/// A check build used to run with no deadline at all: one started with two
/// minutes of the invocation left, and was still running when the
/// invocation ended.
pub fn step_deadline(pass: Option<Instant>) -> Instant {
    let invocation = common::model_stream::time_left().map(|left| Instant::now() + left);
    match (pass, invocation) {
        (Some(a), Some(b)) => a.min(b),
        (a, b) => a.or(b).unwrap_or_else(|| Instant::now() + MAX_WAIT),
    }
}

/// How long a check command may print nothing while its processes use no
/// CPU before the build says what it waits on and stops it
/// (`quiet_watch.py`). `SANDBOX_QUIET_SECS` on the worker sets it, from 30
/// seconds to 15 minutes.
pub const DEFAULT_QUIET_SECS: u64 = 180;

pub fn quiet_secs() -> u64 {
    quiet_secs_from(std::env::var("SANDBOX_QUIET_SECS").ok().as_deref())
}

fn quiet_secs_from(v: Option<&str>) -> u64 {
    v.and_then(|v| v.trim().parse::<u64>().ok())
        .filter(|v| (30..=900).contains(v))
        .unwrap_or(DEFAULT_QUIET_SECS)
}

/// The watch a check build runs its command under (`quiet_watch.py`).
const QUIET_WATCH: &str = include_str!("../../../common/src/agent_policy/quiet_watch.py");

/// The watch as a one-line Python program that unpacks and runs it: a build
/// takes it in an environment variable, whose room is small.
fn quiet_watch_packed() -> String {
    use base64::Engine;
    use std::io::Write;
    let mut z = flate2::write::ZlibEncoder::new(Vec::new(), flate2::Compression::best());
    match z.write_all(QUIET_WATCH.as_bytes()).and_then(|_| z.finish()) {
        Ok(b) => format!(
            "import base64,zlib\nexec(zlib.decompress(base64.b64decode(\"{}\")).decode())\n",
            base64::engine::general_purpose::STANDARD.encode(b)
        ),
        Err(_) => QUIET_WATCH.to_string(),
    }
}
/// Leave this much runway before the pass deadline so poll + cleanup + the
/// agent's final turn still fit. If less than this remains, don't even start.
const DEADLINE_BUFFER: Duration = Duration::from_secs(75);
/// What a check build realistically takes end to end (provisioning, source
/// download, dependency install, checks). Production builds run ~150s; starting
/// one with less runway than this got it killed mid-run by the deadline — a
/// wasted build AND a lost verdict. Used until enough builds have been
/// observed in this process to use their p90 instead.
const DEFAULT_BUILD_ESTIMATE: Duration = Duration::from_secs(180);
/// Builds observed before the measured p90 replaces the default.
const MIN_SAMPLES_FOR_P90: usize = 5;
/// Rolling window of observed check-build durations.
const MAX_SAMPLES: usize = 30;

static OBSERVED_BUILDS: std::sync::Mutex<std::collections::VecDeque<Duration>> =
    std::sync::Mutex::new(std::collections::VecDeque::new());

/// Record how long a completed check build took (start_build → terminal).
fn record_build_duration(d: Duration) {
    if let Ok(mut q) = OBSERVED_BUILDS.lock() {
        q.push_back(d);
        while q.len() > MAX_SAMPLES {
            q.pop_front();
        }
    }
}

/// Expected duration of the next build: the p90 of observed builds once there
/// are enough of them, else the default. Never below 90s (a build cannot
/// provision faster) nor above MAX_WAIT.
fn build_estimate_from(samples: &[Duration]) -> Duration {
    if samples.len() < MIN_SAMPLES_FOR_P90 {
        return DEFAULT_BUILD_ESTIMATE;
    }
    let mut v = samples.to_vec();
    v.sort();
    let idx = ((v.len() as f64) * 0.9).ceil() as usize;
    let p90 = v[idx.saturating_sub(1).min(v.len() - 1)];
    p90.clamp(Duration::from_secs(90), MAX_WAIT)
}

/// The most build time one step is asked for: what a fresh step has after
/// [`DEADLINE_BUFFER`] and its start, which reads the run and the branch and
/// may take minutes. More than that and the command never starts again.
const FULL_STEP_BUILD: Duration = Duration::from_secs(510);

/// How long one check command takes in this run, kept next to the run's
/// source so every step reads it. The estimate of every build in the
/// process says nothing about one long test suite.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct CheckTime {
    pub needs_secs: u64,
}

impl CheckTime {
    /// What a build that ran for `took` says about the next one of the same
    /// command. One the step's end cut off says only that it takes longer,
    /// so the next one gets the most a step can give.
    pub fn after(o: &CheckOutcome, took: Duration) -> Option<Self> {
        let needs = if o.ran {
            took.clamp(Duration::from_secs(90), FULL_STEP_BUILD)
        } else if o.short_of_time() {
            FULL_STEP_BUILD
        } else {
            return None;
        };
        Some(Self {
            needs_secs: needs.as_secs(),
        })
    }

    /// Whether `left` in the step fits this command.
    pub fn fits(&self, left: Duration) -> bool {
        enough_runway(left, Duration::from_secs(self.needs_secs))
    }
}

/// The reason of a build no step had the time for.
const NO_TIME: &str = "not enough time left before the pass deadline to run a sandbox build";

fn current_build_estimate() -> Duration {
    let samples: Vec<Duration> = OBSERVED_BUILDS
        .lock()
        .map(|q| q.iter().copied().collect())
        .unwrap_or_default();
    build_estimate_from(&samples)
}

/// Whether `left` fits one build of `build` (with the buffer) but not two.
pub(crate) fn in_check_window(left: Duration, build: Duration) -> bool {
    enough_runway(left, build) && left < DEADLINE_BUFFER + build * 2
}

/// Is `remaining` enough to start a build expected to take `estimate`, while
/// still leaving the post-build buffer?
fn enough_runway(remaining: Duration, estimate: Duration) -> bool {
    remaining >= DEADLINE_BUFFER + estimate
}

/// How long the presigned input/output URLs handed to a build stay valid:
/// the CodeBuild project timeout (15 min) plus time for the build to be
/// provisioned. Past this a leaked URL is useless.
const PRESIGNED_URL_TTL: Duration = Duration::from_secs(20 * 60);

/// Build env vars the worker sets; a repo's codegen env can't override them.
const RESERVED_ENV: [&str; 16] = [
    "SANDBOX_GET_URL",
    "SANDBOX_PUT_URL",
    // A script run's command and the one-time URL of its GitHub token.
    "SCRIPT_CMD",
    "SCRIPT_SETUP",
    "SANDBOX_SECRET_URL",
    "CHECKS_CMD",
    "CODEGEN_CMD",
    "NODE_VERSION",
    "TERRAFORM_VERSION",
    // The team's network allowlist and its proxy: a repo's env must not
    // widen or replace them.
    "EGRESS_ALLOW",
    "EGRESS_PROXY_B64",
    // The quiet watch a check runs under, and its limit.
    "QUIET_WATCH_B64",
    "CHECK_QUIET_SECS",
    // Names the buildspec used before presigned URLs; still never settable.
    "SANDBOX_BUCKET",
    "SANDBOX_KEY",
    "CODEGEN_OUT_KEY",
];

/// Cap on how much real output we hand back to the model (char-safe tail).
const MAX_OUTPUT_CHARS: usize = 6000;
/// The same for a check run, which prints its own share of each failing
/// step (`checks::script`): a failing suite's failures and their errors, not
/// only its last lines.
const CHECK_OUTPUT_CHARS: usize = 12_000;

/// Result of one sandbox check run.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct CheckOutcome {
    /// The check commands actually executed (marker present). When false the
    /// sandbox could not run them (timeout, infra fault) and the caller should
    /// fall back to blind CI — this is NOT a check failure.
    pub ran: bool,
    /// Checks exited 0.
    pub passed: bool,
    pub exit_code: Option<i32>,
    /// Tail of the real command output (stdout+stderr), for the agent to
    /// read. When the checks didn't run: why, then the build's last log lines.
    pub output: String,
    /// When the checks didn't run, why, in one clause people read in a PR
    /// (`the sandbox build ended FAILED and printed no result (INSTALL
    /// FAILED: ...)`). Empty when they ran.
    pub reason: String,
    /// A build ran and gave no result (the sandbox broke), as opposed to
    /// none starting for lack of time: what [`NoResults`] counts.
    pub broken: bool,
    /// The build was stopped while it waited (it went quiet, or the step's
    /// time ran out): what it waited on.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stall: Option<Stall>,
    /// The same stop happened twice in this run, so no build was started a
    /// third time: the blocker, named for people.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub blocker: Option<String>,
    /// What a stopped build had finished before the stop (`checks::so_far`).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub finished: String,
}

impl CheckOutcome {
    /// Didn't run because nothing was started (no sandbox, no time): not a
    /// fault of the sandbox.
    fn not_run(reason: impl Into<String>) -> Self {
        let reason = reason.into();
        Self {
            ran: false,
            passed: false,
            exit_code: None,
            output: reason.clone(),
            reason,
            broken: false,
            stall: None,
            blocker: None,
            finished: String::new(),
        }
    }

    /// A build ran and gave no result: `reason`, then `log_tail` (the last
    /// lines of its log) for whoever reads the detail.
    fn broke(reason: impl Into<String>, log_tail: &str) -> Self {
        let reason = reason.into();
        let output = if log_tail.trim().is_empty() {
            reason.clone()
        } else {
            format!("{reason}\n\nLast lines of the sandbox build log:\n```\n{log_tail}\n```")
        };
        Self {
            ran: false,
            passed: false,
            exit_code: None,
            output,
            reason,
            broken: true,
            stall: None,
            blocker: None,
            finished: String::new(),
        }
    }

    /// A build stopped while it waited: `stall` says on what. Quiet stops
    /// are a broken build (no result); a stop at the step's deadline is not.
    fn stalled(stall: Stall, output_tail: &str) -> Self {
        let reason = stall.reason();
        let mut o = if stall.kind == StallKind::Deadline {
            Self::not_run(reason)
        } else {
            Self::broke(reason, output_tail)
        };
        o.stall = Some(stall);
        o
    }

    /// No build started: the same stop already happened [`MAX_SAME_STALL`]
    /// times in this run.
    fn blocked(stall: Stall) -> Self {
        let blocker = stall.blocker();
        let mut o = Self::not_run(blocker.clone());
        o.stall = Some(stall);
        o.blocker = Some(blocker);
        o
    }

    /// The step was too short for it: none started, or the step's end
    /// stopped it. Not a result: the check is owed to the next step. A
    /// named blocker isn't owed again, nor a build that waited on a host the
    /// network refuses, which more time doesn't help.
    pub fn short_of_time(&self) -> bool {
        !self.ran
            && self.blocker.is_none()
            && match &self.stall {
                Some(st) => st.kind == StallKind::Deadline && st.hosts.is_empty(),
                None => self.reason == NO_TIME,
            }
    }

    /// The line the run page shows for a stopped or blocked build.
    pub fn page_line(&self) -> Option<String> {
        if let Some(b) = &self.blocker {
            return Some(b.clone());
        }
        self.stall.as_ref().map(Stall::reason)
    }
}

/// How a sandbox build ended while it waited.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StallKind {
    /// The command printed nothing and used no CPU for the quiet limit.
    #[default]
    Quiet,
    /// The step's time ran out while it ran.
    Deadline,
    /// CodeBuild's own build limit stopped it.
    TimedOut,
}

/// What a stopped build was waiting on, read from its log.
#[derive(Debug, Clone, Default, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct Stall {
    pub kind: StallKind,
    /// How long it ran quiet before it was stopped (quiet stops).
    #[serde(default)]
    pub quiet_secs: u64,
    /// The hosts the sandbox network refused it, in order.
    #[serde(default)]
    pub hosts: Vec<String>,
    /// Its last lines of output.
    #[serde(default)]
    pub last_output: Vec<String>,
    /// Its process tree when it was stopped.
    #[serde(default)]
    pub processes: Vec<String>,
    /// How many times this same stop happened in the run, this one included.
    #[serde(default)]
    pub times: u32,
}

/// The same stop this many times in one run and the command isn't run again.
pub const MAX_SAME_STALL: u32 = 2;

impl Stall {
    /// Two stops are the same when they ended the same way waiting on the
    /// same hosts.
    pub fn signature(&self) -> String {
        let mut hosts = self.hosts.clone();
        hosts.sort();
        format!("{:?}:{}", self.kind, hosts.join(","))
    }

    fn hosts_named(&self) -> String {
        let mut names = self
            .hosts
            .iter()
            .take(3)
            .cloned()
            .collect::<Vec<_>>()
            .join(", ");
        if self.hosts.len() > 3 {
            names.push_str(&format!(" and {} more", self.hosts.len() - 3));
        }
        names
    }

    /// The process it was waiting in: the deepest line of its tree.
    fn waiting_in(&self) -> Option<String> {
        self.processes
            .iter()
            .max_by_key(|l| l.len() - l.trim_start().len())
            .map(|l| {
                let l = l.trim();
                // "1234 node jest" without the pid.
                let cmd = l.split_once(' ').map_or(l, |(_, c)| c);
                common::truncate_str(cmd, 160).to_string()
            })
    }

    /// What happened, in one plain sentence or two.
    pub fn headline(&self) -> String {
        let minutes = |s: u64| {
            if s >= 120 && s.is_multiple_of(60) {
                format!("{} minutes", s / 60)
            } else {
                format!("{s} seconds")
            }
        };
        if !self.hosts.is_empty() {
            return format!(
                "The tests waited on {}, which the sandbox can't reach.",
                self.hosts_named()
            );
        }
        match self.kind {
            StallKind::Quiet => {
                let mut s = format!(
                    "The checks printed nothing for {} and were stopped",
                    minutes(self.quiet_secs)
                );
                if let Some(p) = self.waiting_in() {
                    s.push_str(&format!(" while waiting in `{p}`"));
                }
                s.push('.');
                s
            }
            StallKind::Deadline => {
                "The checks were still running when the step's time ran out and were stopped."
                    .to_string()
            }
            StallKind::TimedOut => {
                "The checks ran past the sandbox's build limit and were stopped.".to_string()
            }
        }
    }

    /// The headline and what happens next.
    pub fn reason(&self) -> String {
        let mut s = self.headline();
        if !self.hosts.is_empty() {
            let it = if self.hosts.len() == 1 { "it" } else { "them" };
            s.push_str(&format!(
                " The change is marked not verified. To let the tests reach {it}, add {} to {}.",
                self.hosts_named(),
                common::stop_rules::tooling::EGRESS_SETTING
            ));
        } else {
            s.push_str(" The change is marked not verified.");
        }
        if let Some(last) = self.last_output.last() {
            s.push_str(&format!(
                " Last output: `{}`",
                common::truncate_str(last.trim(), 200).replace('`', "'")
            ));
        }
        s
    }

    /// The named blocker once the same stop happened [`MAX_SAME_STALL`] times.
    pub fn blocker(&self) -> String {
        format!(
            "Blocked: {} This happened {} times in this run, so the sandbox doesn't run it a \
             third time.{}",
            self.headline(),
            self.times.max(MAX_SAME_STALL),
            if self.hosts.is_empty() {
                String::new()
            } else {
                let it = if self.hosts.len() == 1 { "it" } else { "them" };
                format!(
                    " Allow {} in {} and {it} run again.",
                    self.hosts_named(),
                    common::stop_rules::tooling::EGRESS_SETTING
                )
            }
        )
    }
}

/// The quiet report a check build printed (`quiet_watch.py`), with every
/// host the network refused it. Only lines of their own count.
pub fn quiet_report(log: &str) -> Option<Stall> {
    let lines: Vec<&str> = log.lines().map(str::trim).collect();
    let start = lines.iter().rposition(|l| {
        l.strip_prefix("===CODERHELM_QUIET secs=")
            .and_then(|r| r.strip_suffix("==="))
            .is_some_and(|n| n.chars().all(|c| c.is_ascii_digit()) && !n.is_empty())
    })?;
    let secs = lines[start]
        .trim_start_matches("===CODERHELM_QUIET secs=")
        .trim_end_matches("===")
        .parse()
        .unwrap_or(0);
    let mut stall = Stall {
        kind: StallKind::Quiet,
        quiet_secs: secs,
        ..Default::default()
    };
    for l in &lines[start + 1..] {
        if *l == "===CODERHELM_QUIET_END===" {
            break;
        }
        if let Some(h) = l.strip_prefix("CODERHELM_QUIET_HOST ") {
            let h = h.trim().to_ascii_lowercase();
            if !h.is_empty() && !stall.hosts.contains(&h) {
                stall.hosts.push(h);
            }
        } else if let Some(o) = l.strip_prefix("CODERHELM_QUIET_LAST ") {
            stall.last_output.push(o.to_string());
        } else if let Some(p) = lines_raw_proc(log, l) {
            stall.processes.push(p);
        }
    }
    for h in common::stop_rules::tooling::blocked_hosts(log) {
        if !stall.hosts.contains(&h) {
            stall.hosts.push(h);
        }
    }
    Some(stall)
}

/// A process line keeps its indent (the tree): read it from the raw log.
fn lines_raw_proc(log: &str, trimmed: &str) -> Option<String> {
    let rest = trimmed.strip_prefix("CODERHELM_QUIET_PROC ")?;
    let raw = log
        .lines()
        .find(|l| l.trim() == trimmed)
        .and_then(|l| l.split_once("CODERHELM_QUIET_PROC ").map(|(_, r)| r))
        .unwrap_or(rest);
    Some(raw.trim_end().to_string())
}

/// How many sandbox builds of one run may end without a result before the
/// run stops starting more: the same setup failing twice fails the same way
/// a third time, and each try costs minutes of the pass.
pub const MAX_NO_RESULT: u32 = 2;

/// Sandbox builds that ended without a result, per run, in this process: a
/// later pass of the same run (a fix round) reads the count too.
pub struct NoResults;

type NoResultEntry = (String, u32, String);

static NO_RESULTS: std::sync::Mutex<Vec<NoResultEntry>> = std::sync::Mutex::new(Vec::new());

impl NoResults {
    /// Count one more build of `key` that gave no result, with its reason;
    /// returns how many there have been.
    pub fn record(key: &str, reason: &str) -> u32 {
        let Ok(mut v) = NO_RESULTS.lock() else {
            return 0;
        };
        if let Some(e) = v.iter_mut().find(|e| e.0 == key) {
            e.1 += 1;
            e.2 = reason.to_string();
            return e.1;
        }
        if v.len() >= 200 {
            v.remove(0);
        }
        v.push((key.to_string(), 1, reason.to_string()));
        1
    }

    /// A build of `key` gave a result: the setup works.
    pub fn clear(key: &str) {
        if let Ok(mut v) = NO_RESULTS.lock() {
            v.retain(|e| e.0 != key);
        }
    }

    /// How many builds of `key` gave no result and the last reason, once
    /// that has reached [`MAX_NO_RESULT`].
    pub fn given_up(key: &str) -> Option<(u32, String)> {
        let v = NO_RESULTS.lock().ok()?;
        v.iter()
            .find(|e| e.0 == key && e.1 >= MAX_NO_RESULT)
            .map(|e| (e.1, e.2.clone()))
    }
}

/// Builds of a run whose network call the allowlist refused, in this
/// process: a later step of the same run that can't start a build of its
/// own (out of time) still reports the refused host, not the change.
pub struct EgressBlocks;

type EgressBlockEntry = (String, common::stop_rules::tooling::ToolingFailure);

static EGRESS_BLOCKS: std::sync::Mutex<Vec<EgressBlockEntry>> = std::sync::Mutex::new(Vec::new());

impl EgressBlocks {
    /// Keep the run's latest refused build.
    pub fn record(run_id: &str, failure: &common::stop_rules::tooling::ToolingFailure) {
        let Ok(mut v) = EGRESS_BLOCKS.lock() else {
            return;
        };
        v.retain(|e| e.0 != run_id);
        if v.len() >= 200 {
            v.remove(0);
        }
        v.push((run_id.to_string(), failure.clone()));
    }

    /// The run's latest refused build, if any.
    pub fn last(run_id: &str) -> Option<common::stop_rules::tooling::ToolingFailure> {
        let v = EGRESS_BLOCKS.lock().ok()?;
        v.iter().find(|e| e.0 == run_id).map(|e| e.1.clone())
    }

    /// A build of the run ran cleanly: an earlier refusal no longer stands.
    pub fn clear(run_id: &str) {
        if let Ok(mut v) = EGRESS_BLOCKS.lock() {
            v.retain(|e| e.0 != run_id);
        }
    }
}

const MARKER_CODEGEN_END: &str = "CODERHELM_CODEGEN_END exit=";
const MARKER_CODEGEN_UPLOADED: &str = "===CODERHELM_CODEGEN_UPLOADED===";
const MARKER_CODEGEN_UPLOAD_FAILED: &str = "===CODERHELM_CODEGEN_UPLOAD_FAILED===";
/// Caps on captured codegen output (regenerated files are large but
/// bounded). A generated types file for a large CMS schema passed the old
/// 5 MB cap and was dropped without a word: the run committed one of the two
/// files the generator changed and called it regenerated. A file past a cap
/// is now named in `CodegenOutcome::dropped`, never left out silently. The
/// size cap stays well under GitHub's 100 MB blob limit and the worker's
/// memory.
const MAX_CODEGEN_FILES: usize = 200;
const MAX_CODEGEN_FILE_BYTES: u64 = 50 * 1024 * 1024;

/// Result of a sandbox codegen run — the files the repo's codegen CHANGED,
/// captured for the worker to commit back to the branch (making the sandbox
/// bidirectional so the agent can regenerate generated files).
pub struct CodegenOutcome {
    /// Codegen actually ran (marker present).
    pub ran: bool,
    /// Codegen exited 0.
    pub passed: bool,
    /// (path, content) for each file codegen created or modified.
    pub changed: Vec<(String, String)>,
    /// The paths of `changed` the build left executable.
    pub executable: Vec<String>,
    /// Files codegen changed that couldn't be brought back (too large, not
    /// text, past the file cap), each with why. A run with any is not a
    /// complete regeneration.
    pub dropped: Vec<String>,
    /// Tail of the codegen output.
    pub output: String,
}

impl CodegenOutcome {
    fn not_run(reason: impl Into<String>) -> Self {
        Self {
            ran: false,
            passed: false,
            changed: Vec::new(),
            executable: Vec::new(),
            dropped: Vec::new(),
            output: reason.into(),
        }
    }
}

/// The files of a codegen build's changed-files archive: the text files to
/// commit, and the ones left out with why.
#[derive(Debug, Default, PartialEq)]
pub struct Captured {
    pub files: Vec<(String, String)>,
    pub dropped: Vec<String>,
    /// The paths of `files` the archive marks executable: a new one is
    /// committed executable (`git_mode::archive_sources`).
    pub executable: Vec<String>,
}

/// Reads a changed-files archive (tar.gz, paths from the repository root).
pub fn read_changed_tar(
    bytes: &[u8],
    max_files: usize,
    max_bytes: u64,
) -> Result<Captured, Box<dyn std::error::Error + Send + Sync>> {
    let gz = flate2::read::GzDecoder::new(bytes);
    let mut ar = tar::Archive::new(gz);
    let mut out = Captured::default();
    for entry in ar.entries()? {
        let mut entry = entry?;
        if entry.header().entry_type() != tar::EntryType::Regular {
            continue;
        }
        let path = entry.path()?.to_string_lossy().replace('\\', "/");
        let path = path.trim_start_matches("./").to_string();
        if out.files.len() >= max_files {
            out.dropped
                .push(format!("`{path}` (more than {max_files} changed files)"));
            continue;
        }
        if entry.size() > max_bytes {
            warn!(path = %path, bytes = entry.size(), "codegen: changed file over the size cap");
            out.dropped.push(format!(
                "`{path}` ({} MB, over the {} MB cap)",
                entry.size() / (1024 * 1024),
                max_bytes / (1024 * 1024)
            ));
            continue;
        }
        let executable = entry.header().mode().is_ok_and(|m| m & 0o111 != 0);
        let mut content = String::new();
        use std::io::Read;
        if entry.read_to_string(&mut content).is_err() {
            out.dropped.push(format!("`{path}` (not a text file)"));
            continue;
        }
        if executable {
            out.executable.push(path.clone());
        }
        out.files.push((path, content));
    }
    Ok(out)
}

/// A codegen build's changed-files archive, read with the worker's caps.
pub fn read_archive(bytes: &[u8]) -> Result<Captured, Box<dyn std::error::Error + Send + Sync>> {
    read_changed_tar(bytes, MAX_CODEGEN_FILES, MAX_CODEGEN_FILE_BYTES)
}

const MARKER_SCRIPT_START: &str = "===CODERHELM_SCRIPT_START===";
const MARKER_SCRIPT_END: &str = "CODERHELM_SCRIPT_END exit=";
const MARKER_SCRIPT_UPLOADED: &str = "===CODERHELM_SCRIPT_UPLOADED===";
/// A script run keeps at most this many output files, each this large.
pub const MAX_SCRIPT_FILES: usize = common::outputs::MAX_FILES;
pub const MAX_SCRIPT_FILE_BYTES: u64 = common::outputs::MAX_BYTES as u64;

/// What a script run in the sandbox came to.
#[derive(Debug, Default)]
pub struct ScriptOutcome {
    /// The script ran (its end marker was printed).
    pub ran: bool,
    pub exit_code: Option<i32>,
    /// The tail of what it printed, or why it didn't run. The caller
    /// redacts any secret it was given before showing it.
    pub output: String,
    /// The files it wrote to `$CODERHELM_OUT`, relative to that folder.
    pub files: Vec<(String, String)>,
    /// Files it wrote that couldn't be brought back, each with why.
    pub dropped: Vec<String>,
}

/// One script run: the files it runs from, the command, and the secret it
/// may read once.
pub struct ScriptRun<'r> {
    /// Unique per run of a script: the S3 folder of its objects.
    pub key: &'r str,
    /// A tar.gz whose single top folder holds the script and its files.
    pub source: Vec<u8>,
    pub cmd: &'r str,
    /// A read-only GitHub token, handed to the build through a one-time
    /// object (never in the build's environment or log); deleted when the
    /// build ends.
    pub secret: Option<&'r str>,
    /// Hosts the script needs beyond the team's allowlist (GitHub's API for
    /// a script given a token).
    pub hosts: Vec<String>,
    /// Files of `$CODERHELM_OUT` brought back at most: a skill run's whole
    /// output folder holds more than one run's outputs.
    pub max_files: usize,
}

/// The S3 keys of one script run: its source, its secret and its output.
pub fn script_keys(key: &str) -> (String, String, String) {
    let safe: String = key
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                c
            } else {
                '-'
            }
        })
        .collect();
    (
        format!("skill-run/{safe}/src.tgz"),
        format!("skill-run/{safe}/secret"),
        format!("skill-run/{safe}/out.tgz"),
    )
}

/// What a finished script build came to, from its log and its outputs.
pub fn script_outcome(log: &str, captured: Captured) -> ScriptOutcome {
    let code = parse_marker_exit(log, MARKER_SCRIPT_END);
    let window = {
        let mut at = 0;
        let mut start = None;
        for line in log.split_inclusive('\n') {
            if line.trim() == MARKER_SCRIPT_START {
                start = Some(at + line.len());
            }
            at += line.len();
        }
        start.map(|s| &log[s..]).unwrap_or(log)
    };
    let window: String = window
        .lines()
        .filter(|l| {
            let t = l.trim();
            !t.contains(MARKER_SCRIPT_END) && t != MARKER_SCRIPT_UPLOADED
        })
        .collect::<Vec<_>>()
        .join("\n");
    ScriptOutcome {
        ran: code.is_some(),
        exit_code: code,
        output: if code.is_some() {
            common::tail_str(&window, MAX_OUTPUT_CHARS).to_string()
        } else {
            format!(
                "The sandbox build gave no result for the script.\n{}",
                common::tail_str(log, MAX_OUTPUT_CHARS)
            )
        },
        files: captured.files,
        dropped: captured.dropped,
    }
}

/// Thin driver over CodeBuild + S3 + CloudWatch Logs. Holds only borrows from
/// `WorkerState`; construct it per pass.
pub struct SandboxClient<'a> {
    codebuild: &'a aws_sdk_codebuild::Client,
    s3: &'a aws_sdk_s3::Client,
    logs: &'a aws_sdk_cloudwatchlogs::Client,
    bucket: &'a str,
    project: &'a str,
    /// The team's network allowlist (comma separated), when its sandbox
    /// network is limited. The build starts the allowlist proxy with it.
    egress: Option<String>,
    /// What a script run installs before its secret is fetched.
    setup: Option<String>,
    /// Hosts the repository's generators reach (a CMS API, a remote schema),
    /// added to the list for builds that run a generator: every codegen
    /// build, and a check build whose command runs one of `generator_cmds`.
    generator_hosts: Vec<String>,
    /// The commands that run the repository's generators.
    generator_cmds: Vec<String>,
    /// The run's test environment and its install's cache key
    /// (`common::test_env`): every check build runs inside it, restoring
    /// the cached install or saving the first one.
    test_env: Option<(common::test_env::TestEnv, String)>,
    /// The run whose page hears about a check build that was stopped while
    /// it waited, or not run again (`with_run_page`).
    page: Option<RunPage<'a>>,
}

/// Where a stopped or blocked check build is said: the run's page.
struct RunPage<'a> {
    state: &'a crate::WorkerState,
    team_id: String,
    run_id: String,
}

/// The sandbox builds this invocation started and hasn't seen end, each
/// with the record of a build started before a step that points at it.
/// One event runs at a time in a Lambda, so this is per process, and it is
/// emptied as each event starts ([`new_invocation`]).
static IN_FLIGHT: std::sync::Mutex<Vec<(String, Option<String>)>> =
    std::sync::Mutex::new(Vec::new());

/// A new event: builds earlier events left running are theirs (a build a
/// step started for the next one), never this event's to stop.
pub fn new_invocation() {
    if let Ok(mut v) = IN_FLIGHT.lock() {
        v.clear();
    }
}

fn track(build_id: &str, warm: Option<&str>) {
    if let Ok(mut v) = IN_FLIGHT.lock() {
        match v.iter_mut().find(|e| e.0 == build_id) {
            Some(e) => e.1 = warm.map(str::to_string).or(e.1.take()),
            None => v.push((build_id.to_string(), warm.map(str::to_string))),
        }
    }
}

fn untrack(build_id: &str) {
    if let Ok(mut v) = IN_FLIGHT.lock() {
        v.retain(|e| e.0 != build_id);
    }
}

/// The builds this invocation started that are still running, as far as
/// it knows.
#[cfg(test)]
pub fn in_flight() -> Vec<String> {
    IN_FLIGHT
        .lock()
        .map(|v| v.iter().map(|e| e.0.clone()).collect())
        .unwrap_or_default()
}

/// Stops every sandbox build this invocation started and hasn't seen end,
/// and removes the records that point a later step at them, so the step
/// that resumes the run starts a fresh build or reads a finished result
/// instead of waiting on a stopped one. Called when the orchestration stops
/// at its time limit: a build left running ran on to CodeBuild's own limit
/// with nobody to read it. Returns how many were stopped.
pub async fn stop_in_flight(state: &crate::WorkerState) -> usize {
    let builds: Vec<(String, Option<String>)> = IN_FLIGHT
        .lock()
        .map(|mut v| std::mem::take(&mut *v))
        .unwrap_or_default();
    for (id, warm) in &builds {
        match state.codebuild.stop_build().id(id).send().await {
            Ok(_) => info!(build_id = %id, "sandbox: stopped a build at the step's time limit"),
            Err(e) => {
                warn!(build_id = %id, error = %e, "sandbox: couldn't stop a build at the step's time limit")
            }
        }
        if let Some(key) = warm {
            let _ = state
                .s3
                .delete_object()
                .bucket(&state.config.sandbox_bucket_name)
                .key(key)
                .send()
                .await;
        }
    }
    builds.len()
}

/// A run's record of a check command whose builds were stopped while they
/// waited: the last stop and how many times in a row it was the same.
#[derive(Debug, Clone, Default, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct StallRecord {
    pub signature: String,
    pub stall: Stall,
    /// The code the last stopped build checked, and what it had finished on
    /// it: a step that failed there stands when the command isn't run again.
    #[serde(default)]
    pub source: String,
    #[serde(default)]
    pub finished: String,
}

impl StallRecord {
    /// The record after one more stop: the count goes on when it is the
    /// same stop, and starts again at one when it isn't.
    pub fn after(prev: Option<StallRecord>, mut stall: Stall) -> StallRecord {
        let signature = stall.signature();
        stall.times = match prev {
            Some(p) if p.signature == signature => p.stall.times + 1,
            _ => 1,
        };
        StallRecord {
            signature,
            stall,
            ..Default::default()
        }
    }

    /// Only the step's time ran out, nothing the command waits on: it says
    /// nothing about other code.
    fn for_its_code_only(&self) -> bool {
        self.stall.kind == StallKind::Deadline && self.stall.hosts.is_empty()
    }

    /// The command isn't run again.
    pub fn blocks(&self) -> bool {
        self.stall.times >= MAX_SAME_STALL
    }
}

/// The outcome without a build when the run's record of a command blocks
/// it: the same stop [`MAX_SAME_STALL`] times. `None`: build. `source` is
/// the code to check: what the last build had finished on it still counts.
pub fn blocked_by(rec: Option<StallRecord>, source: &str) -> Option<CheckOutcome> {
    let rec = rec.filter(StallRecord::blocks)?;
    let same = rec.source == source;
    if rec.for_its_code_only() && !same {
        return None;
    }
    let mut o = CheckOutcome::blocked(rec.stall);
    if same {
        o.finished = rec.finished;
    }
    Some(o)
}

/// What a build does to the run's record of its command.
#[derive(Debug, Clone, PartialEq)]
pub enum RecordChange {
    /// One more stop: keep this record.
    Keep(StallRecord),
    /// A result: the command works, the record goes.
    Clear,
    /// No build ran (no time, no sandbox): nothing changes.
    Leave,
}

/// After a build: the record's change and the outcome with its stop
/// counted (and named as the blocker once it is the same stop again). A stop
/// at the step's own time counts for the code it checked (`source`): newer
/// code still gets its checks.
pub fn counted(
    prev: Option<StallRecord>,
    mut o: CheckOutcome,
    source: &str,
) -> (RecordChange, CheckOutcome) {
    let prev = prev.filter(|p| !p.for_its_code_only() || p.source == source);
    match o.stall.clone() {
        Some(stall) => {
            // A stop before anything ended takes back nothing an earlier
            // build had finished on the same code.
            let before = prev
                .as_ref()
                .filter(|p| p.source == source)
                .map(|p| p.finished.clone())
                .unwrap_or_default();
            let mut rec = StallRecord::after(prev, stall);
            rec.source = source.to_string();
            rec.finished = if o.finished.is_empty() {
                before
            } else {
                o.finished.clone()
            };
            if let Some(st) = o.stall.as_mut() {
                st.times = rec.stall.times;
            }
            if rec.blocks() {
                o.blocker = Some(rec.stall.blocker());
            }
            (RecordChange::Keep(rec), o)
        }
        None if o.ran => (RecordChange::Clear, o),
        None => (RecordChange::Leave, o),
    }
}

/// Where a run keeps the stop record of one check command: next to the
/// run's source (`source_key`), so every step of the run (each its own
/// invocation) reads the same record. `None` for a source of another shape.
pub fn stall_key(source_key: &str, checks_cmd: &str) -> Option<String> {
    record_key("stalls", source_key, checks_cmd)
}

/// Where a run keeps how long one check command takes ([`CheckTime`]).
pub fn time_key(source_key: &str, checks_cmd: &str) -> Option<String> {
    record_key("time", source_key, checks_cmd)
}

fn record_key(what: &str, source_key: &str, checks_cmd: &str) -> Option<String> {
    let (folder, file) = source_key.rsplit_once('/')?;
    if !folder.starts_with("sandbox/") || !file.starts_with("src-") {
        return None;
    }
    let cmd = common::sha256_hex(&[&common::whose_failure::READING.to_string(), checks_cmd]);
    Some(format!("{folder}/{what}-{}.json", &cmd[..16]))
}

/// The allowlist one build gets: the team's list (None: the network is
/// open, the team's choice), plus the generator hosts when the build runs a
/// generator. Only those hosts are added; a limited network stays limited.
pub fn build_allowlist(
    team: Option<&str>,
    generator_hosts: &[String],
    runs_generator: bool,
) -> Option<String> {
    let team = team?;
    let mut list: Vec<String> = team
        .split(',')
        .map(str::trim)
        .filter(|d| !d.is_empty())
        .map(str::to_string)
        .collect();
    if runs_generator {
        for h in generator_hosts {
            if !common::agent_policy::sandbox::domain_allowed(&list, h) {
                list.push(h.clone());
            }
        }
    }
    Some(list.join(","))
}

/// Counts a finished build's seconds for the team whose work ran it (the
/// hosted Free plan's build minutes, `common::billing::counter::metered`).
async fn meter_build(build: &aws_sdk_codebuild::types::Build) {
    common::billing::counter::count_build(
        build.id().unwrap_or(""),
        build.start_time().map(|t| t.secs()),
        build.end_time().map(|t| t.secs()),
    )
    .await;
}

/// Whether a check command runs one of the repository's generators.
pub fn runs_generator(checks_cmd: &str, generator_cmds: &[String]) -> bool {
    generator_cmds
        .iter()
        .any(|g| !g.trim().is_empty() && checks_cmd.contains(g.trim()))
}

/// A log line that is exactly `marker` (the build prints its markers on
/// lines of their own; the echoed buildspec holds them inside an `echo`).
fn printed(log: &str, marker: &str) -> bool {
    log.lines().any(|l| l.trim() == marker)
}

/// The proxy the build starts when the network is limited.
const EGRESS_PROXY: &str = include_str!("../../../common/src/agent_policy/egress_proxy.py");

impl<'a> SandboxClient<'a> {
    /// Limits the build's network to these domains (None: open, the team's
    /// choice).
    pub fn with_egress(mut self, allow: Option<Vec<String>>) -> Self {
        self.egress = allow.map(|a| a.join(","));
        self
    }

    /// A script run's install, run before its secret is fetched so no
    /// package's code sees it.
    pub fn with_setup(mut self, cmd: String) -> Self {
        self.setup = Some(cmd);
        self
    }

    /// The hosts the repository's generators need and the commands that run
    /// them: codegen builds reach those hosts too, and so does a check build
    /// whose command runs a generator. Nothing changes when the network is
    /// open.
    pub fn with_generator_hosts(mut self, hosts: Vec<String>, cmds: Vec<String>) -> Self {
        self.generator_hosts = hosts;
        self.generator_cmds = cmds;
        self
    }

    /// The environment that turns the allowlist proxy on, when limited.
    /// `cmd` is a check build's command; None for a codegen build.
    fn egress_env(
        &self,
        cmd: Option<&str>,
    ) -> Result<Vec<EnvironmentVariable>, Box<dyn std::error::Error + Send + Sync>> {
        use base64::Engine;
        let gen = cmd.is_none_or(|c| runs_generator(c, &self.generator_cmds));
        let Some(allow) = build_allowlist(self.egress.as_deref(), &self.generator_hosts, gen)
        else {
            return Ok(Vec::new());
        };
        if gen && !self.generator_hosts.is_empty() {
            info!(hosts = ?self.generator_hosts, "sandbox: generator hosts allowed for this build");
        }
        Ok(vec![
            env_var("EGRESS_ALLOW", &allow)?,
            env_var(
                "EGRESS_PROXY_B64",
                &base64::engine::general_purpose::STANDARD.encode(EGRESS_PROXY),
            )?,
        ])
    }

    pub fn new(
        codebuild: &'a aws_sdk_codebuild::Client,
        s3: &'a aws_sdk_s3::Client,
        logs: &'a aws_sdk_cloudwatchlogs::Client,
        bucket: &'a str,
        project: &'a str,
    ) -> Self {
        Self {
            codebuild,
            s3,
            logs,
            bucket,
            project,
            egress: None,
            setup: None,
            generator_hosts: Vec::new(),
            generator_cmds: Vec::new(),
            test_env: None,
            page: None,
        }
    }

    /// The run whose page says when a check build was stopped while it
    /// waited (what it waited on) or isn't run again.
    pub fn with_run_page(
        mut self,
        state: &'a crate::WorkerState,
        team_id: &str,
        run_id: &str,
    ) -> Self {
        self.page = Some(RunPage {
            state,
            team_id: team_id.to_string(),
            run_id: run_id.to_string(),
        });
        self
    }

    async fn tell_page(&self, o: &CheckOutcome) {
        let (Some(page), Some(line)) = (&self.page, o.page_line()) else {
            return;
        };
        crate::passes::add_progress_note(page.state, &page.team_id, &page.run_id, &line).await;
    }

    /// Runs every check build inside the run's test environment
    /// (`passes::test_setup::for_run`), so no round installs it again.
    pub fn with_test_env(mut self, env: Option<(common::test_env::TestEnv, String)>) -> Self {
        self.test_env = env;
        self
    }

    /// The command a check build runs and the variable that restores or
    /// saves the cached install: restore when it exists, save when not.
    async fn in_test_env(
        &self,
        checks_cmd: &str,
    ) -> Result<(String, Option<EnvironmentVariable>), Box<dyn std::error::Error + Send + Sync>>
    {
        let Some((env, key)) = &self.test_env else {
            return Ok((checks_cmd.to_string(), None));
        };
        let cached = self
            .s3
            .head_object()
            .bucket(self.bucket)
            .key(key)
            .send()
            .await
            .is_ok();
        let var = if cached {
            env_var("ENV_CACHE_GET_URL", &self.presigned_get(key).await?)?
        } else {
            env_var("ENV_CACHE_PUT_URL", &self.presigned_put(key).await?)?
        };
        info!(key = %key, cached, "sandbox: the run's test environment");
        Ok((env.wrap(checks_cmd), Some(var)))
    }

    /// Is the sandbox configured (both bucket and project set)?
    pub fn is_enabled(&self) -> bool {
        !self.bucket.is_empty() && !self.project.is_empty()
    }

    /// The time left before `deadline` and the expected build time, when
    /// one more build fits but two don't: the moment to run the checks
    /// before the step runs out. `None` without a deadline, or outside it.
    pub fn check_window(&self, deadline: Option<Instant>) -> Option<(Duration, Duration)> {
        let left = step_deadline(Some(deadline?)).saturating_duration_since(Instant::now());
        let build = current_build_estimate();
        in_check_window(left, build).then_some((left, build))
    }

    /// True if there is enough runway before `deadline` to run a build to
    /// completion: the realistic build time PLUS the post-build buffer.
    /// (Previously only buffer + one poll interval, so a build started with
    /// ~81s left and was killed at the deadline.) No pass deadline is the
    /// invocation's ([`step_deadline`]), never "all the time in the world":
    /// that started a build with two minutes of the invocation left.
    pub fn has_time(&self, deadline: Option<Instant>) -> bool {
        let remaining = step_deadline(deadline).saturating_duration_since(Instant::now());
        let estimate = current_build_estimate();
        let ok = enough_runway(remaining, estimate);
        if !ok {
            info!(
                remaining_s = remaining.as_secs(),
                estimate_s = estimate.as_secs(),
                "sandbox: not enough runway for a build, skipping"
            );
        }
        ok
    }

    /// The S3 key holding the source tarball, uploading it only when this run
    /// hasn't already uploaded that commit. `fetch` downloads the tarball and
    /// is called only on a miss. A repo's tarball runs to tens of MB, and
    /// re-uploading it on every check of an unchanged head cost minutes per
    /// check; the same commit is the same bytes, so one upload serves every
    /// check (and codegen run) of it in the run, continuations included. The
    /// bucket's 1-day lifecycle removes it.
    pub async fn ensure_source<F, Fut>(
        &self,
        run_id: &str,
        head_sha: &str,
        fetch: F,
    ) -> Result<String, Box<dyn std::error::Error + Send + Sync>>
    where
        F: FnOnce() -> Fut,
        Fut:
            std::future::Future<Output = Result<Vec<u8>, Box<dyn std::error::Error + Send + Sync>>>,
    {
        let key = source_key(run_id, head_sha);
        if self
            .s3
            .head_object()
            .bucket(self.bucket)
            .key(&key)
            .send()
            .await
            .is_ok()
        {
            info!(key = %key, "sandbox: source for this commit already uploaded — reusing");
            return Ok(key);
        }
        let tarball = fetch().await?;
        let tarball_len = tarball.len();
        self.s3
            .put_object()
            .bucket(self.bucket)
            .key(&key)
            .body(aws_sdk_s3::primitives::ByteStream::from(tarball))
            .content_type("application/gzip")
            .send()
            .await
            .map_err(|e| format!("sandbox tarball upload failed: {e}"))?;
        info!(key = %key, bytes = tarball_len, "sandbox: uploaded source tarball");
        Ok(key)
    }

    /// Run the checks in CodeBuild against the source at `source_key` (from
    /// [`Self::ensure_source`]) and return the real output. Never returns Err
    /// for an ordinary check failure — a failing build is
    /// `CheckOutcome { ran: true, passed: false, .. }`. Err is reserved for
    /// hard faults the caller should log and shrug off.
    ///
    /// `deadline` is the step's real deadline (a pass's own, or
    /// [`step_deadline`]): a build never starts without the time to finish,
    /// and is stopped before the step ends.
    pub async fn run_checks(
        &self,
        source_key: &str,
        checks_cmd: &str,
        node_version: Option<&str>,
        terraform_version: Option<&str>,
        deadline: Instant,
    ) -> Result<CheckOutcome, Box<dyn std::error::Error + Send + Sync>> {
        if !self.is_enabled() {
            return Ok(CheckOutcome::not_run("sandbox not configured"));
        }
        if let Some(o) = self.blocked(source_key, checks_cmd).await {
            return Ok(o);
        }
        // What this command took before in the run, when it ran; else what
        // builds take.
        let time_key = time_key(source_key, checks_cmd);
        let known = match &time_key {
            Some(k) => self.read_json::<CheckTime>(k).await,
            None => None,
        };
        let fits = match known {
            Some(t) => {
                t.fits(step_deadline(Some(deadline)).saturating_duration_since(Instant::now()))
            }
            None => self.has_time(Some(deadline)),
        };
        if !fits {
            return Ok(CheckOutcome::not_run(NO_TIME));
        }
        let started = Instant::now();
        // The source stays for the run's next check of the same commit.
        let o = self
            .build_and_read(
                source_key,
                checks_cmd,
                node_version,
                terraform_version,
                deadline,
            )
            .await?;
        if let (Some(k), Some(t)) = (&time_key, CheckTime::after(&o, started.elapsed())) {
            self.write_json(k, &t).await;
        }
        Ok(self.after_build(source_key, checks_cmd, o).await)
    }

    /// The outcome without a build when this run's builds of `checks_cmd`
    /// were stopped the same way [`MAX_SAME_STALL`] times: the named blocker.
    async fn blocked(&self, source_key: &str, checks_cmd: &str) -> Option<CheckOutcome> {
        let key = stall_key(source_key, checks_cmd)?;
        let o = blocked_by(self.read_json::<StallRecord>(&key).await, source_key)?;
        warn!(key = %key, "sandbox: the same stop again, not running the command a third time");
        self.tell_page(&o).await;
        Some(o)
    }

    /// Keeps the run's stop record for `checks_cmd` after a build: one
    /// more stop, or cleared by a result.
    async fn after_build(
        &self,
        source_key: &str,
        checks_cmd: &str,
        o: CheckOutcome,
    ) -> CheckOutcome {
        let Some(key) = stall_key(source_key, checks_cmd) else {
            self.tell_page(&o).await;
            return o;
        };
        let prev = if o.stall.is_some() {
            self.read_json::<StallRecord>(&key).await
        } else {
            None
        };
        let (change, o) = counted(prev, o, source_key);
        match change {
            RecordChange::Keep(rec) => self.write_json(&key, &rec).await,
            RecordChange::Clear => {
                let _ = self
                    .s3
                    .delete_object()
                    .bucket(self.bucket)
                    .key(&key)
                    .send()
                    .await;
            }
            RecordChange::Leave => {}
        }
        self.tell_page(&o).await;
        o
    }

    /// Run the repo's codegen in the sandbox and return the files it CHANGED,
    /// for the caller to commit back to the branch. Never Err for an ordinary
    /// codegen failure — that's `CodegenOutcome { ran: true, passed: false }`.
    #[allow(clippy::too_many_arguments)]
    pub async fn run_codegen(
        &self,
        run_id: &str,
        attempt: usize,
        source_key: &str,
        codegen_cmd: &str,
        node_version: Option<&str>,
        extra_env: &[(String, String)],
        deadline: Option<Instant>,
    ) -> Result<CodegenOutcome, Box<dyn std::error::Error + Send + Sync>> {
        if !self.is_enabled() {
            return Ok(CodegenOutcome::not_run("sandbox not configured"));
        }
        if !self.has_time(deadline) {
            return Ok(CodegenOutcome::not_run(
                "not enough time left before the pass deadline to run codegen",
            ));
        }
        let out_key = format!("codegen-out/{run_id}/{attempt}.tgz");
        let outcome = self
            .codegen_build_and_capture(
                source_key,
                &out_key,
                codegen_cmd,
                node_version,
                extra_env,
                deadline,
            )
            .await;
        // The output is transient; the source stays for the run's next
        // check of the same commit.
        let _ = self
            .s3
            .delete_object()
            .bucket(self.bucket)
            .key(&out_key)
            .send()
            .await;
        outcome
    }

    /// Runs a script in the sandbox and brings back what it wrote to
    /// `$CODERHELM_OUT`. Every object it used (its source, its secret, its
    /// output) is deleted when the build ends, whatever happened.
    pub async fn run_script(
        &self,
        run: ScriptRun<'_>,
        deadline: Option<Instant>,
    ) -> Result<ScriptOutcome, Box<dyn std::error::Error + Send + Sync>> {
        if !self.is_enabled() {
            return Ok(ScriptOutcome {
                output: "The code sandbox isn't set up for this install.".into(),
                ..Default::default()
            });
        }
        if !self.has_time(deadline) {
            return Ok(ScriptOutcome {
                output: "Not enough time left in this pass to run a sandbox build.".into(),
                ..Default::default()
            });
        }
        let (src_key, secret_key, out_key) = script_keys(run.key);
        let r = self
            .script_build(&run, &src_key, &secret_key, &out_key, deadline)
            .await;
        for k in [&secret_key, &src_key, &out_key] {
            let _ = self
                .s3
                .delete_object()
                .bucket(self.bucket)
                .key(k)
                .send()
                .await;
        }
        r
    }

    async fn script_build(
        &self,
        run: &ScriptRun<'_>,
        src_key: &str,
        secret_key: &str,
        out_key: &str,
        deadline: Option<Instant>,
    ) -> Result<ScriptOutcome, Box<dyn std::error::Error + Send + Sync>> {
        self.s3
            .put_object()
            .bucket(self.bucket)
            .key(src_key)
            .body(aws_sdk_s3::primitives::ByteStream::from(run.source.clone()))
            .content_type("application/gzip")
            .send()
            .await
            .map_err(|e| format!("sandbox: script upload failed: {e}"))?;
        let mut env = vec![
            env_var("SANDBOX_GET_URL", &self.presigned_get(src_key).await?)?,
            env_var("SANDBOX_PUT_URL", &self.presigned_put(out_key).await?)?,
            env_var("SCRIPT_CMD", run.cmd)?,
        ];
        if let Some(setup) = &self.setup {
            env.push(env_var("SCRIPT_SETUP", setup)?);
        }
        if let Some(secret) = run.secret {
            self.s3
                .put_object()
                .bucket(self.bucket)
                .key(secret_key)
                .body(aws_sdk_s3::primitives::ByteStream::from(
                    secret.as_bytes().to_vec(),
                ))
                .content_type("text/plain")
                .send()
                .await
                .map_err(|e| format!("sandbox: secret upload failed: {e}"))?;
            env.push(env_var(
                "SANDBOX_SECRET_URL",
                &self.presigned_get(secret_key).await?,
            )?);
        }
        if let Some(allow) = build_allowlist(self.egress.as_deref(), &run.hosts, true) {
            use base64::Engine;
            env.push(env_var("EGRESS_ALLOW", &allow)?);
            env.push(env_var(
                "EGRESS_PROXY_B64",
                &base64::engine::general_purpose::STANDARD.encode(EGRESS_PROXY),
            )?);
        }
        let started = self
            .codebuild
            .start_build()
            .project_name(self.project)
            .set_environment_variables_override(Some(env))
            .send()
            .await
            .map_err(|e| format!("codebuild start_build (script) failed: {e}"))?;
        let build_id = started
            .build_value()
            .and_then(|b| b.id())
            .ok_or("codebuild returned no build id")?
            .to_string();
        info!(build_id = %build_id, "sandbox: script build started");
        let poll_until = poll_until(step_deadline(deadline));
        loop {
            let builds = self
                .codebuild
                .batch_get_builds()
                .ids(&build_id)
                .send()
                .await
                .map_err(|e| format!("codebuild batch_get_builds failed: {e}"))?;
            let build = builds.builds().first().ok_or("no build record")?;
            let status = build.build_status();
            if !matches!(status, Some(StatusType::InProgress)) {
                meter_build(build).await;
                let (group, stream) = build
                    .logs()
                    .and_then(|l| Some((l.group_name()?.to_string(), l.stream_name()?.to_string())))
                    .unzip_or_default();
                let captured = self.download_script_out(out_key, run.max_files).await;
                let mut log = String::new();
                for attempt in 0..4 {
                    if !group.is_empty() {
                        log = self.fetch_log(&group, &stream).await.unwrap_or_default();
                    }
                    if parse_marker_exit(&log, MARKER_SCRIPT_END).is_some() || attempt == 3 {
                        break;
                    }
                    tokio::time::sleep(Duration::from_secs(3)).await;
                }
                return Ok(script_outcome(&log, captured));
            }
            if common::run_stop::stopped() {
                warn!(build_id = %build_id, "sandbox: the run was cancelled, stopping the script");
                let _ = self.codebuild.stop_build().id(&build_id).send().await;
                return Err(Box::new(common::run_stop::RunStopped));
            }
            if Instant::now() >= poll_until {
                warn!(build_id = %build_id, "sandbox: script deadline reached, stopping");
                let _ = self.codebuild.stop_build().id(&build_id).send().await;
                return Ok(ScriptOutcome {
                    output: "The script was stopped: this pass's time ran out.".into(),
                    ..Default::default()
                });
            }
            nap(POLL_INTERVAL).await;
        }
    }

    /// The S3 keys of a stdio MCP session's request and answer slot `i`.
    pub fn session_slot_keys(key: &str, i: usize) -> (String, String) {
        let (src, _, _) = script_keys(key);
        let dir = src
            .trim_end_matches("/src.tgz")
            .replacen("skill-run/", "mcp-session/", 1);
        (
            format!("{dir}/req-{i}.json"),
            format!("{dir}/resp-{i}.json"),
        )
    }

    /// Presigned URLs for a session's slots: the relay reads each request
    /// and writes each answer through them, nothing else.
    pub async fn session_slots(
        &self,
        key: &str,
        n: usize,
        ttl: Duration,
    ) -> Result<Vec<(String, String)>, Box<dyn std::error::Error + Send + Sync>> {
        let mut out = Vec::with_capacity(n);
        for i in 0..n {
            let (req, resp) = Self::session_slot_keys(key, i);
            let get = self
                .s3
                .get_object()
                .bucket(self.bucket)
                .key(&req)
                .presigned(PresigningConfig::expires_in(ttl)?)
                .await?;
            let put = self
                .s3
                .put_object()
                .bucket(self.bucket)
                .key(&resp)
                .presigned(PresigningConfig::expires_in(ttl)?)
                .await?;
            out.push((get.uri().to_string(), put.uri().to_string()));
        }
        Ok(out)
    }

    /// Starts a stdio MCP session build: the relay and the server from
    /// `source` (a tar.gz whose top folder holds `relay.py`, `manifest.json`
    /// and `server/`), with `secret` (the AWS keys) behind a one-time URL.
    /// Returns the build's id.
    pub async fn start_session(
        &self,
        key: &str,
        source: Vec<u8>,
        secret: Option<&str>,
        hosts: &[String],
        minutes: i32,
    ) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
        let (src_key, secret_key, _) = script_keys(&format!("mcp-{key}"));
        self.s3
            .put_object()
            .bucket(self.bucket)
            .key(&src_key)
            .body(aws_sdk_s3::primitives::ByteStream::from(source))
            .content_type("application/gzip")
            .send()
            .await
            .map_err(|e| format!("sandbox: session upload failed: {e}"))?;
        let mut env = vec![
            env_var("SANDBOX_GET_URL", &self.presigned_get(&src_key).await?)?,
            env_var("MCP_SESSION", "1")?,
        ];
        if let Some(secret) = secret {
            self.s3
                .put_object()
                .bucket(self.bucket)
                .key(&secret_key)
                .body(aws_sdk_s3::primitives::ByteStream::from(
                    secret.as_bytes().to_vec(),
                ))
                .content_type("application/json")
                .send()
                .await
                .map_err(|e| format!("sandbox: session secret upload failed: {e}"))?;
            env.push(env_var(
                "SANDBOX_SECRET_URL",
                &self.presigned_get(&secret_key).await?,
            )?);
        }
        if let Some(allow) = build_allowlist(self.egress.as_deref(), hosts, true) {
            use base64::Engine;
            env.push(env_var("EGRESS_ALLOW", &allow)?);
            env.push(env_var(
                "EGRESS_PROXY_B64",
                &base64::engine::general_purpose::STANDARD.encode(EGRESS_PROXY),
            )?);
        }
        let started = self
            .codebuild
            .start_build()
            .project_name(self.project)
            .timeout_in_minutes_override(minutes.clamp(5, 480))
            .set_environment_variables_override(Some(env))
            .send()
            .await
            .map_err(|e| format!("codebuild start_build (session) failed: {e}"))?;
        let id = started
            .build_value()
            .and_then(|b| b.id())
            .ok_or("codebuild returned no build id")?
            .to_string();
        info!(build_id = %id, "sandbox: stdio session started");
        Ok(id)
    }

    /// One request through a session's slot `i`, and its answer, waited for
    /// until `deadline`. The slot's objects are deleted after.
    pub async fn session_request(
        &self,
        key: &str,
        build: &str,
        i: usize,
        body: &str,
        deadline: Instant,
    ) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
        let (req, resp) = Self::session_slot_keys(key, i);
        self.s3
            .put_object()
            .bucket(self.bucket)
            .key(&req)
            .body(aws_sdk_s3::primitives::ByteStream::from(
                body.as_bytes().to_vec(),
            ))
            .content_type("application/json")
            .send()
            .await
            .map_err(|e| format!("sandbox: session request failed: {e}"))?;
        let mut checks = 0u32;
        loop {
            if let Ok(o) = self
                .s3
                .get_object()
                .bucket(self.bucket)
                .key(&resp)
                .send()
                .await
            {
                let bytes = o
                    .body
                    .collect()
                    .await
                    .map_err(|e| e.to_string())?
                    .into_bytes();
                for k in [&req, &resp] {
                    let _ = self
                        .s3
                        .delete_object()
                        .bucket(self.bucket)
                        .key(k)
                        .send()
                        .await;
                }
                return Ok(String::from_utf8_lossy(&bytes).to_string());
            }
            if Instant::now() >= deadline {
                return Err("the sandbox server gave no answer in time".into());
            }
            checks += 1;
            // Every half minute: is the session still there?
            if checks.is_multiple_of(30) {
                let builds = self.codebuild.batch_get_builds().ids(build).send().await?;
                let done = builds
                    .builds()
                    .first()
                    .is_some_and(|b| !matches!(b.build_status(), Some(StatusType::InProgress)));
                if done {
                    return Err("the sandbox session ended".into());
                }
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    }

    /// Ends a session's build (after its relay was asked to stop).
    pub async fn stop_session(&self, key: &str, build: &str) {
        let _ = self.codebuild.stop_build().id(build).send().await;
        let (src_key, secret_key, _) = script_keys(&format!("mcp-{key}"));
        for k in [src_key, secret_key] {
            let _ = self
                .s3
                .delete_object()
                .bucket(self.bucket)
                .key(k)
                .send()
                .await;
        }
    }

    /// The files a script wrote, read with the outputs' caps (none when it
    /// wrote nothing).
    async fn download_script_out(&self, out_key: &str, max_files: usize) -> Captured {
        let Ok(obj) = self
            .s3
            .get_object()
            .bucket(self.bucket)
            .key(out_key)
            .send()
            .await
        else {
            return Captured::default();
        };
        let Ok(bytes) = obj.body.collect().await.map(|b| b.into_bytes()) else {
            return Captured::default();
        };
        read_changed_tar(&bytes, max_files.max(1), MAX_SCRIPT_FILE_BYTES).unwrap_or_default()
    }

    #[allow(clippy::too_many_arguments)]
    async fn codegen_build_and_capture(
        &self,
        key: &str,
        out_key: &str,
        codegen_cmd: &str,
        node_version: Option<&str>,
        extra_env: &[(String, String)],
        deadline: Option<Instant>,
    ) -> Result<CodegenOutcome, Box<dyn std::error::Error + Send + Sync>> {
        let mut env = vec![
            env_var("SANDBOX_GET_URL", &self.presigned_get(key).await?)?,
            env_var("SANDBOX_PUT_URL", &self.presigned_put(out_key).await?)?,
            env_var("CODEGEN_CMD", codegen_cmd)?,
        ];
        env.extend(self.egress_env(None)?);
        if let Some(v) = node_version {
            env.push(env_var("NODE_VERSION", v)?);
        }
        // Repo's public codegen env (e.g. Sanity projectId/dataset). Reserved
        // build vars are protected — an env entry can't hijack the tarball or
        // output location.
        for (k, v) in extra_env {
            if is_reserved_env(k) {
                continue;
            }
            env.push(env_var(k, v)?);
        }
        let started = self
            .codebuild
            .start_build()
            .project_name(self.project)
            .set_environment_variables_override(Some(env))
            .send()
            .await
            .map_err(|e| format!("codebuild start_build (codegen) failed: {e}"))?;
        let build_id = started
            .build_value()
            .and_then(|b| b.id())
            .ok_or("codebuild returned no build id")?
            .to_string();
        info!(build_id = %build_id, "sandbox: codegen build started");
        track(&build_id, None);
        let r = self.poll_codegen(&build_id, out_key, deadline).await;
        untrack(&build_id);
        r
    }

    async fn poll_codegen(
        &self,
        build_id: &str,
        out_key: &str,
        deadline: Option<Instant>,
    ) -> Result<CodegenOutcome, Box<dyn std::error::Error + Send + Sync>> {
        let build_id = build_id.to_string();
        let poll_until = poll_until(step_deadline(deadline));
        loop {
            let builds = self
                .codebuild
                .batch_get_builds()
                .ids(&build_id)
                .send()
                .await
                .map_err(|e| format!("codebuild batch_get_builds failed: {e}"))?;
            let build = builds.builds().first().ok_or("no build record")?;
            let status = build.build_status();
            if matches!(status, Some(StatusType::TimedOut)) {
                // CodeBuild's own build timeout: the sandbox, not the change
                // and not this step's time.
                return Ok(CodegenOutcome::not_run(CODEGEN_TIMED_OUT));
            }
            if !matches!(status, Some(StatusType::InProgress)) {
                meter_build(build).await;
                let (group, stream) = build
                    .logs()
                    .and_then(|l| Some((l.group_name()?.to_string(), l.stream_name()?.to_string())))
                    .unzip_or_default();
                let build_succeeded = matches!(status, Some(StatusType::Succeeded));
                return self
                    .read_codegen_outcome(&group, &stream, out_key, build_succeeded)
                    .await;
            }
            if common::run_stop::stopped() {
                warn!(build_id = %build_id, "sandbox: the run was cancelled, stopping codegen");
                let _ = self.codebuild.stop_build().id(&build_id).send().await;
                return Err(Box::new(common::run_stop::RunStopped));
            }
            if Instant::now() >= poll_until {
                warn!(build_id = %build_id, "sandbox: codegen deadline reached, stopping");
                let _ = self.codebuild.stop_build().id(&build_id).send().await;
                return Ok(CodegenOutcome::not_run("codegen exceeded the time budget"));
            }
            nap(POLL_INTERVAL).await;
        }
    }

    async fn read_codegen_outcome(
        &self,
        group: &str,
        stream: &str,
        out_key: &str,
        build_succeeded: bool,
    ) -> Result<CodegenOutcome, Box<dyn std::error::Error + Send + Sync>> {
        Ok(codegen_outcome(self, group, stream, out_key, build_succeeded).await)
    }

    /// Download the captured tar.gz of changed files and read them into
    /// (path, content) pairs, bounded in count and per-file size; what the
    /// bounds leave out is named.
    async fn download_changed(
        &self,
        out_key: &str,
    ) -> Result<Captured, Box<dyn std::error::Error + Send + Sync>> {
        let obj = self
            .s3
            .get_object()
            .bucket(self.bucket)
            .key(out_key)
            .send()
            .await
            .map_err(|e| format!("codegen output download failed: {e}"))?;
        let bytes = obj.body.collect().await?.into_bytes();
        read_archive(&bytes)
    }

    async fn build_and_read(
        &self,
        key: &str,
        checks_cmd: &str,
        node_version: Option<&str>,
        terraform_version: Option<&str>,
        deadline: Instant,
    ) -> Result<CheckOutcome, Box<dyn std::error::Error + Send + Sync>> {
        let build_id = self
            .start_check_build(key, checks_cmd, node_version, terraform_version)
            .await?;
        self.poll_build(&build_id, checks_cmd, deadline).await
    }

    /// Starts a check build of the source at `key` and returns its id,
    /// without waiting for it.
    async fn start_check_build(
        &self,
        key: &str,
        checks_cmd: &str,
        node_version: Option<&str>,
        terraform_version: Option<&str>,
    ) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
        let (cmd, cache) = self.in_test_env(checks_cmd).await?;
        let mut env = vec![
            env_var("SANDBOX_GET_URL", &self.presigned_get(key).await?)?,
            env_var("CHECKS_CMD", &cmd)?,
        ];
        env.extend(cache);
        env.extend(self.egress_env(Some(checks_cmd))?);
        // The command runs under the quiet watch: a command that waits on
        // something (a host the network refuses) says so and stops.
        {
            use base64::Engine;
            env.push(env_var(
                "QUIET_WATCH_B64",
                &base64::engine::general_purpose::STANDARD.encode(quiet_watch_packed()),
            )?);
            env.push(env_var("CHECK_QUIET_SECS", &quiet_secs().to_string())?);
        }
        // The buildspec switches Node to this via `n` before running checks, so
        // "green in the sandbox" tracks the repo's real toolchain (it defaults
        // to 20 when unset). Prevents false REDs like a Next.js repo needing
        // >=20.9 failing on the image's default Node 18.
        if let Some(v) = node_version {
            env.push(env_var("NODE_VERSION", v)?);
        }
        // The buildspec installs this exact Terraform release (signature and
        // checksum verified) before the checks, for a repository with `.tf`
        // files. Only an exact `x.y.z` reaches the shell.
        if let Some(v) = terraform_version.filter(|v| crate::passes::terraform::is_exact(v)) {
            env.push(env_var("TERRAFORM_VERSION", v)?);
        }
        let started = self
            .codebuild
            .start_build()
            .project_name(self.project)
            .set_environment_variables_override(Some(env))
            .send()
            .await
            .map_err(|e| format!("codebuild start_build failed: {e}"))?;
        let build_id = started
            .build_value()
            .and_then(|b| b.id())
            .ok_or("codebuild returned no build id")?
            .to_string();
        info!(build_id = %build_id, "sandbox: build started");
        track(&build_id, None);
        Ok(build_id)
    }

    /// Waits for the check build `build_id` (started here or by an earlier
    /// step) and reads its result, stopping it at `deadline`.
    async fn poll_build(
        &self,
        build_id: &str,
        checks_cmd: &str,
        deadline: Instant,
    ) -> Result<CheckOutcome, Box<dyn std::error::Error + Send + Sync>> {
        let mut screen = self.screen(checks_cmd).await;
        let r = self.poll_build_until(build_id, deadline, &mut screen).await;
        if let Some(s) = screen {
            s.close(r.as_ref().ok()).await;
        }
        untrack(build_id);
        r
    }

    async fn poll_build_until(
        &self,
        build_id: &str,
        deadline: Instant,
        screen: &mut Option<Screen>,
    ) -> Result<CheckOutcome, Box<dyn std::error::Error + Send + Sync>> {
        let build_id = build_id.to_string();
        let build_started = Instant::now();

        // Poll until terminal or we run low on time. Cap by both the step's
        // deadline (minus buffer) and an absolute MAX_WAIT.
        let poll_until = poll_until(deadline);

        loop {
            let builds = self
                .codebuild
                .batch_get_builds()
                .ids(&build_id)
                .send()
                .await
                .map_err(|e| format!("codebuild batch_get_builds failed: {e}"))?;
            let build = builds
                .builds()
                .first()
                .ok_or("codebuild returned no build record")?;
            if let Some(s) = screen {
                s.knows(build);
            }

            let status = build.build_status();
            let done = !matches!(status, Some(StatusType::InProgress));
            if done {
                meter_build(build).await;
                // Pull log location before we lose the borrow.
                let (group, stream) = build
                    .logs()
                    .and_then(|l| Some((l.group_name()?.to_string(), l.stream_name()?.to_string())))
                    .unzip_or_default();
                let status_str = status.map(|s| s.as_str().to_string()).unwrap_or_default();
                let phases = phase_notes(build);
                if let Some(s) = screen {
                    s.read(self.logs, &group, &stream).await;
                }
                let mut outcome = self
                    .read_outcome(&group, &stream, &status_str, &phases)
                    .await;
                // CodeBuild's own limit stopped it: what it waited on.
                if let Ok(o) = outcome.as_mut() {
                    if matches!(status, Some(StatusType::TimedOut)) && !o.ran && o.stall.is_none() {
                        let log = self.log_of(&group, &stream).await;
                        *o = CheckOutcome::stalled(
                            stall_from_log(StallKind::TimedOut, &log),
                            &log_tail(&log, LOG_TAIL_LINES),
                        );
                        o.finished = finished_before(&log);
                    }
                }
                if matches!(&outcome, Ok(o) if o.ran) {
                    let took = build_started.elapsed();
                    record_build_duration(took);
                    info!(build_id = %build_id, secs = took.as_secs(), "sandbox: build finished");
                }
                return outcome;
            }

            if next(false, common::run_stop::stopped(), false) == Next::StopForCancel {
                warn!(build_id = %build_id, "sandbox: the run was cancelled, stopping build");
                let _ = self.codebuild.stop_build().id(&build_id).send().await;
                // The terminal keeps what the command printed so far.
                if let Some(s) = screen {
                    let (group, stream) = build
                        .logs()
                        .and_then(|l| {
                            Some((l.group_name()?.to_string(), l.stream_name()?.to_string()))
                        })
                        .unzip_or_default();
                    s.read(self.logs, &group, &stream).await;
                }
                return Err(Box::new(common::run_stop::RunStopped));
            }
            if Instant::now() >= poll_until {
                warn!(build_id = %build_id, "sandbox: deadline reached, stopping build");
                let _ = self.codebuild.stop_build().id(&build_id).send().await;
                // What it was doing when the time ran out: the hosts the
                // network refused it so far, and its last output.
                let (group, stream) = build
                    .logs()
                    .and_then(|l| Some((l.group_name()?.to_string(), l.stream_name()?.to_string())))
                    .unzip_or_default();
                let log = self.log_of(&group, &stream).await;
                let mut o = CheckOutcome::stalled(stall_from_log(StallKind::Deadline, &log), "");
                o.reason = format!(
                    "the sandbox build was stopped after {}s because the pass's time ran out{}",
                    build_started.elapsed().as_secs(),
                    match &o.stall {
                        Some(st) if !st.hosts.is_empty() => format!(" ({})", st.headline()),
                        _ => String::new(),
                    }
                );
                o.output = o.reason.clone();
                o.finished = finished_before(&log);
                return Ok(o);
            }
            let Some(s) = screen else {
                nap(POLL_INTERVAL).await;
                continue;
            };
            let (group, stream) = build
                .logs()
                .and_then(|l| Some((l.group_name()?.to_string(), l.stream_name()?.to_string())))
                .unzip_or_default();
            let again = Instant::now() + POLL_INTERVAL;
            loop {
                s.read(self.logs, &group, &stream).await;
                let left = again.saturating_duration_since(Instant::now());
                if left.is_zero() || common::run_stop::stopped() {
                    break;
                }
                nap(left.min(SHOW_EVERY)).await;
            }
        }
    }

    /// The run's terminal for the build of `checks_cmd`, its command said
    /// there; none for a build no run page follows.
    async fn screen(&self, checks_cmd: &str) -> Option<Screen> {
        let page = self.page.as_ref()?;
        let table = &page.state.config.traces_table_name;
        if table.is_empty() {
            return None;
        }
        Some(
            Screen::open(
                common::terminal::Store {
                    dynamo: page.state.dynamo.clone(),
                    table: table.clone(),
                    team: page.team_id.clone(),
                    run: page.run_id.clone(),
                },
                checks_cmd,
            )
            .await,
        )
    }

    /// A build's log so far (empty when there is none yet).
    async fn log_of(&self, group: &str, stream: &str) -> String {
        if group.is_empty() || stream.is_empty() {
            return String::new();
        }
        self.fetch_log(group, stream).await.unwrap_or_default()
    }

    async fn read_outcome(
        &self,
        group: &str,
        stream: &str,
        status_str: &str,
        phases: &[String],
    ) -> Result<CheckOutcome, Box<dyn std::error::Error + Send + Sync>> {
        if group.is_empty() || stream.is_empty() {
            return Ok(CheckOutcome::broke(
                no_result_reason(status_str, phases, "wrote no log"),
                "",
            ));
        }
        let full = self.fetch_log(group, stream).await?;
        Ok(outcome_from_log(&full, status_str, phases))
    }

    /// The checks on the tree `tree` with `checks_cmd`, reusing what an
    /// earlier step already has for that tree: its result (no build), or the
    /// build a round started for it before its step ([`Self::start_warm`]),
    /// waited for instead of a new one. A step used to rebuild the sandbox
    /// for every check, minutes each, on a tree an earlier step had checked.
    /// `anew`: neither is used, the checks run. `true` beside the outcome: it
    /// is the kept one, nothing ran now.
    #[allow(clippy::too_many_arguments)]
    pub async fn run_checks_at(
        &self,
        run_id: &str,
        tree: &str,
        source_key: &str,
        checks_cmd: &str,
        node_version: Option<&str>,
        terraform_version: Option<&str>,
        deadline: Instant,
        anew: bool,
    ) -> Result<(CheckOutcome, bool), Box<dyn std::error::Error + Send + Sync>> {
        if !self.is_enabled() {
            return Ok((CheckOutcome::not_run("sandbox not configured"), false));
        }
        if tree.is_empty() {
            return self
                .run_checks(
                    source_key,
                    checks_cmd,
                    node_version,
                    terraform_version,
                    deadline,
                )
                .await
                .map(|o| (o, false));
        }
        let (result, warm) = check_keys(run_id, tree, checks_cmd);
        let kept = if anew {
            None
        } else {
            self.read_json::<CheckOutcome>(&result).await
        };
        if let Some(o) = kept {
            info!(key = %result, "sandbox: this tree was checked already, its result stands");
            return Ok((o, true));
        }
        // A build started before a step that was stopped (the step before
        // ran out of time) has no result to wait for: start fresh.
        let warmed = if anew {
            None
        } else {
            self.read_json::<WarmBuild>(&warm).await
        };
        let started = match warmed {
            Some(w) if self.was_stopped(&w.build_id).await => {
                info!(build_id = %w.build_id, "sandbox: the build started before the step was stopped, starting a fresh one");
                let _ = self
                    .s3
                    .delete_object()
                    .bucket(self.bucket)
                    .key(&warm)
                    .send()
                    .await;
                None
            }
            w => w,
        };
        let outcome = match started {
            Some(w) => {
                if let Some(o) = self.blocked(source_key, checks_cmd).await {
                    return Ok((o, false));
                }
                info!(build_id = %w.build_id, "sandbox: waiting for the build started before the step");
                let o = self.poll_build(&w.build_id, checks_cmd, deadline).await?;
                self.after_build(source_key, checks_cmd, o).await
            }
            None => {
                self.run_checks(
                    source_key,
                    checks_cmd,
                    node_version,
                    terraform_version,
                    deadline,
                )
                .await?
            }
        };
        if outcome.ran {
            self.write_json(&result, &outcome).await;
        }
        Ok((outcome, false))
    }

    /// Starts the check build for the tree `tree` before a round's step, so
    /// it runs while the step reads and writes, outside its clock; the
    /// step's `run_checks` on the same tree waits for it
    /// ([`Self::run_checks_at`]). Nothing starts when the tree already has a
    /// result or a build. True when one started.
    #[allow(clippy::too_many_arguments)]
    pub async fn start_warm(
        &self,
        run_id: &str,
        tree: &str,
        source_key: &str,
        checks_cmd: &str,
        node_version: Option<&str>,
        terraform_version: Option<&str>,
    ) -> bool {
        if !self.is_enabled() || tree.is_empty() {
            return false;
        }
        let (result, warm) = check_keys(run_id, tree, checks_cmd);
        if self.exists(&result).await || self.exists(&warm).await {
            return false;
        }
        match self
            .start_check_build(source_key, checks_cmd, node_version, terraform_version)
            .await
        {
            Ok(build_id) => {
                track(&build_id, Some(&warm));
                self.write_json(&warm, &WarmBuild { build_id }).await;
                true
            }
            Err(e) => {
                warn!(error = %e, "sandbox: the build before the step didn't start");
                false
            }
        }
    }

    /// Whether the build `id` ended stopped (by a step at its time limit,
    /// or CodeBuild's own), so it holds no result.
    async fn was_stopped(&self, id: &str) -> bool {
        let Ok(out) = self.codebuild.batch_get_builds().ids(id).send().await else {
            return false;
        };
        out.builds().first().is_some_and(|b| {
            matches!(
                b.build_status(),
                Some(StatusType::Stopped) | Some(StatusType::TimedOut) | Some(StatusType::Fault)
            )
        })
    }

    async fn exists(&self, key: &str) -> bool {
        self.s3
            .head_object()
            .bucket(self.bucket)
            .key(key)
            .send()
            .await
            .is_ok()
    }

    async fn read_json<T: serde::de::DeserializeOwned>(&self, key: &str) -> Option<T> {
        let out = self
            .s3
            .get_object()
            .bucket(self.bucket)
            .key(key)
            .send()
            .await
            .ok()?;
        let bytes = out.body.collect().await.ok()?.into_bytes();
        serde_json::from_slice(&bytes).ok()
    }

    async fn write_json<T: serde::Serialize>(&self, key: &str, v: &T) {
        let Ok(body) = serde_json::to_vec(v) else {
            return;
        };
        if let Err(e) = self
            .s3
            .put_object()
            .bucket(self.bucket)
            .key(key)
            .body(aws_sdk_s3::primitives::ByteStream::from(body))
            .content_type("application/json")
            .send()
            .await
        {
            warn!(key, error = %e, "sandbox: couldn't keep the check's record");
        }
    }

    /// A short-lived URL that downloads exactly `key` and nothing else, for
    /// a script handed it through its one-time secret (the UI proof's
    /// source archives).
    pub async fn presign(
        &self,
        key: &str,
    ) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
        self.presigned_get(key).await
    }

    /// A short-lived URL that downloads exactly `key` and nothing else.
    async fn presigned_get(
        &self,
        key: &str,
    ) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
        let req = self
            .s3
            .get_object()
            .bucket(self.bucket)
            .key(key)
            .presigned(PresigningConfig::expires_in(PRESIGNED_URL_TTL)?)
            .await
            .map_err(|e| format!("sandbox: presigning the input URL failed: {e}"))?;
        Ok(req.uri().to_string())
    }

    /// A short-lived URL that uploads to exactly `key` and nothing else.
    async fn presigned_put(
        &self,
        key: &str,
    ) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
        let req = self
            .s3
            .put_object()
            .bucket(self.bucket)
            .key(key)
            .presigned(PresigningConfig::expires_in(PRESIGNED_URL_TTL)?)
            .await
            .map_err(|e| format!("sandbox: presigning the output URL failed: {e}"))?;
        Ok(req.uri().to_string())
    }

    /// Fetch the build's CloudWatch log stream, oldest-first, bounded.
    async fn fetch_log(
        &self,
        group: &str,
        stream: &str,
    ) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
        let mut token: Option<String> = None;
        let mut all = String::new();
        for _ in 0..6 {
            let mut req = self
                .logs
                .get_log_events()
                .log_group_name(group)
                .log_stream_name(stream)
                .start_from_head(true)
                .limit(10_000);
            if let Some(t) = &token {
                req = req.next_token(t);
            }
            let resp = req
                .send()
                .await
                .map_err(|e| format!("get_log_events failed: {e}"))?;
            for e in resp.events() {
                // What a step printed as it ran is for the terminal: the
                // result is read from what the check script reports.
                if let Some(m) = e.message().filter(|m| !common::terminal::is_live_line(m)) {
                    all.push_str(m.trim_end());
                    all.push('\n');
                }
            }
            let next = resp.next_forward_token().map(|s| s.to_string());
            // CloudWatch returns the SAME forward token once the stream is
            // exhausted — that's the stop signal.
            if next.as_deref() == token.as_deref() {
                break;
            }
            token = next;
            if all.len() > 400_000 {
                break;
            }
        }
        Ok(all)
    }
}

/// A run's terminal while one of its builds runs: what the build prints is
/// read from its log every few seconds, cleaned and kept
/// ([`common::terminal`]). A view, never a part of the result: a read or a
/// write that fails is logged and the build goes on.
struct Screen {
    store: common::terminal::Store,
    log: common::terminal::BuildLog,
    command: String,
    token: Option<String>,
    /// The secrets the build was given are known to `log`.
    knows: bool,
    /// Not read again before this (after a failed read).
    wait: Duration,
    next: Instant,
}

impl Screen {
    async fn open(store: common::terminal::Store, checks_cmd: &str) -> Self {
        use common::terminal as t;
        let screen = Self {
            log: t::BuildLog::of(checks_cmd),
            command: t::new_id(chrono::Utc::now().timestamp_millis()),
            token: None,
            knows: false,
            wait: Duration::ZERO,
            next: Instant::now(),
            store,
        };
        screen
            .keep(t::Kind::Start, &t::shown(checks_cmd), None)
            .await;
        screen
    }

    async fn keep(&self, kind: common::terminal::Kind, text: &str, exit: Option<i32>) {
        if let Err(e) = self.store.add(&self.command, kind, text, exit).await {
            warn!(run_id = %self.store.run, error = %e, "sandbox: a piece of the run's terminal wasn't kept");
        }
    }

    /// Takes what to hide from the build's own record, so a build an earlier
    /// step started is covered too.
    fn knows(&mut self, build: &aws_sdk_codebuild::types::Build) {
        if !self.knows {
            let vars = build.environment().map(|e| e.environment_variables());
            self.log.hiding(given(vars.unwrap_or_default()));
            self.knows = true;
        }
    }

    /// Keeps what the build printed since the last read.
    async fn read(&mut self, logs: &aws_sdk_cloudwatchlogs::Client, group: &str, stream: &str) {
        if group.is_empty() || stream.is_empty() || self.log.ended() || Instant::now() < self.next {
            return;
        }
        let mut text = String::new();
        // A few pages at most: the rest is read next time.
        for _ in 0..5 {
            let got = logs
                .get_log_events()
                .log_group_name(group)
                .log_stream_name(stream)
                .start_from_head(true)
                .set_next_token(self.token.clone())
                .limit(10_000)
                .send()
                .await;
            let got = match got {
                Ok(g) => g,
                Err(e) => {
                    self.wait = (self.wait * 2).clamp(SHOW_EVERY * 2, SHOW_WAIT_MAX);
                    self.next = Instant::now() + self.wait;
                    warn!(error = %aws_sdk_cloudwatchlogs::error::DisplayErrorContext(&e), "sandbox: a running build's output wasn't read");
                    break;
                }
            };
            self.wait = Duration::ZERO;
            text.push_str(
                &self
                    .log
                    .read(got.events().iter().filter_map(|e| e.message())),
            );
            let next = got.next_forward_token().map(str::to_string);
            let last = next == self.token || got.events().is_empty();
            self.token = next.or(self.token.take());
            if last {
                break;
            }
        }
        if !text.is_empty() {
            self.keep(common::terminal::Kind::Out, &text, None).await;
        }
    }

    /// Says how the command ended.
    async fn close(self, outcome: Option<&CheckOutcome>) {
        use common::terminal::Kind;
        let why = match outcome {
            Some(o) if o.ran => String::new(),
            Some(o) => self.log.said(&o.reason),
            None => "The build's result could not be read.".to_string(),
        };
        let exit = self
            .log
            .exit()
            .or_else(|| outcome.filter(|o| o.ran).and_then(|o| o.exit_code));
        self.keep(Kind::End, &why, exit).await;
    }
}

/// The variables of a check build that hold no secret. Any other is hidden
/// in what the run's terminal keeps: one added later is a secret until it is
/// named here.
const PLAIN_VARS: &[&str] = &[
    "CHECKS_CMD",
    "CHECK_QUIET_SECS",
    "QUIET_WATCH_B64",
    "EGRESS_ALLOW",
    "EGRESS_PROXY_B64",
    "NODE_VERSION",
    "TERRAFORM_VERSION",
    "NODE_OPTIONS",
];

/// What a build was given that nobody should read in its output.
fn given(vars: &[EnvironmentVariable]) -> common::terminal::Given {
    common::terminal::Given::of(
        vars.iter()
            .filter(|v| !PLAIN_VARS.contains(&v.name()))
            .map(|v| v.value()),
    )
}

fn is_reserved_env(name: &str) -> bool {
    RESERVED_ENV.contains(&name)
}

fn env_var(
    name: &str,
    value: &str,
) -> Result<EnvironmentVariable, Box<dyn std::error::Error + Send + Sync>> {
    EnvironmentVariable::builder()
        .name(name)
        .value(value)
        .r#type(EnvironmentVariableType::Plaintext)
        .build()
        .map_err(|e| format!("bad codebuild env var {name}: {e}").into())
}

/// A build started before a round's step for one tree and command.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
struct WarmBuild {
    build_id: String,
}

/// The S3 keys of a check run's result and of the build started before a
/// step, for one tree and one command: a check of the same tree with the
/// same command is the same result, as long as CoderHelm reads checks the
/// same way (`whose_failure::READING`).
pub fn check_keys(run_id: &str, tree: &str, checks_cmd: &str) -> (String, String) {
    let safe = |s: &str| {
        s.chars()
            .map(|c| {
                if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                    c
                } else {
                    '-'
                }
            })
            .collect::<String>()
    };
    let cmd = common::sha256_hex(&[&common::whose_failure::READING.to_string(), checks_cmd]);
    let cmd = &cmd[..16];
    let base = format!("sandbox/{}/checks-{}-{cmd}", safe(run_id), safe(tree));
    (format!("{base}.json"), format!("{base}.warm.json"))
}

/// The S3 key of a run's source tarball at one commit. Keyed by the commit,
/// so a check of an unchanged head finds the upload already there and a new
/// commit never reuses an older one's source.
pub fn source_key(run_id: &str, head_sha: &str) -> String {
    let safe = |s: &str| {
        s.chars()
            .map(|c| {
                if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                    c
                } else {
                    '-'
                }
            })
            .collect::<String>()
    };
    format!("sandbox/{}/src-{}.tgz", safe(run_id), safe(head_sha))
}

/// The exit code a build printed after `marker`: the last line where the
/// marker is followed by a number. CodeBuild echoes the whole buildspec
/// command into the log before running it (`Running command ... echo
/// "===CODERHELM_CHECKS_END exit=$CODE==="`), so the first occurrence of the
/// marker is the script's own text, never a result. Reading that one made
/// every check build report "no result marker" though its checks had run.
fn parse_marker_exit(log: &str, marker: &str) -> Option<i32> {
    log.lines().rev().find_map(|line| {
        let idx = line.rfind(marker)?;
        let digits: String = line[idx + marker.len()..]
            .chars()
            .take_while(|c| c.is_ascii_digit())
            .collect();
        digits.parse().ok()
    })
}

/// Where a finished codegen build's result is read from: the archive of
/// changed files it uploaded (S3) and its log (CloudWatch). The sandbox
/// client reads the real ones; the incident suite hands in recorded ones.
#[async_trait::async_trait]
pub trait CodegenSource: Sync {
    /// The changed-files archive, read (empty when there is none).
    async fn changed_files(&self, out_key: &str) -> Captured;
    /// The build's whole log (empty when unreadable).
    async fn build_log(&self, group: &str, stream: &str) -> String;
    /// How long to wait for a log that hasn't arrived yet.
    fn log_retry_delay(&self) -> Duration {
        Duration::from_secs(3)
    }
}

#[async_trait::async_trait]
impl CodegenSource for SandboxClient<'_> {
    async fn changed_files(&self, out_key: &str) -> Captured {
        self.download_changed(out_key).await.unwrap_or_default()
    }

    async fn build_log(&self, group: &str, stream: &str) -> String {
        self.fetch_log(group, stream).await.unwrap_or_default()
    }
}

/// What a finished codegen build came to, read from its archive and log.
pub async fn codegen_outcome<S: CodegenSource + ?Sized>(
    src: &S,
    group: &str,
    stream: &str,
    out_key: &str,
    build_succeeded: bool,
) -> CodegenOutcome {
    // Source of truth for "codegen produced changes" is the S3 artifact the
    // build uploads on success — NOT the CloudWatch log marker. The build
    // uploads out.tgz mid-run (before it finishes) and S3 is read-after-write
    // consistent, so the artifact is reliably there the moment the build is
    // done. The log marker, by contrast, lags CloudWatch delivery by several
    // seconds; reading it too early made the worker report "no result marker"
    // for builds that had ALREADY succeeded and uploaded the regenerated
    // files, so the agent re-ran the (expensive, always-succeeding) codegen
    // build over and over until the pass timed out. Check S3 first.
    let captured = src.changed_files(out_key).await;
    if !captured.files.is_empty() || !captured.dropped.is_empty() {
        let output =
            common::tail_str(&src.build_log(group, stream).await, MAX_OUTPUT_CHARS).to_string();
        return CodegenOutcome {
            ran: true,
            passed: true,
            changed: captured.files,
            executable: captured.executable,
            dropped: captured.dropped,
            output,
        };
    }

    // No artifact => codegen either passed with nothing to regenerate, or
    // failed. Read the log for the end marker, briefly retrying to let
    // CloudWatch flush; fall back to the CodeBuild build status if the marker
    // never lands (so a delivery lag is never mistaken for a codegen failure).
    if group.is_empty() {
        return CodegenOutcome::not_run("codegen produced no logs (infra fault)");
    }
    let mut full = String::new();
    let mut code = None;
    for attempt in 0..4 {
        full = src.build_log(group, stream).await;
        code = parse_marker_exit(&full, MARKER_CODEGEN_END);
        if code.is_some() {
            break;
        }
        if attempt < 3 {
            tokio::time::sleep(src.log_retry_delay()).await;
        }
    }
    let output = common::tail_str(&full, MAX_OUTPUT_CHARS).to_string();
    // Codegen changed files but could not hand them back: that is not
    // "nothing to regenerate", and must not be reported as a clean pass.
    if printed(&full, MARKER_CODEGEN_UPLOAD_FAILED) {
        return CodegenOutcome::not_run(format!(
            "codegen ran but its changed files could not be uploaded\n{output}"
        ));
    }
    // If the build logged an upload but the first artifact read came back empty
    // (a transient S3 read), try once more — those changes are real and must
    // not be dropped as "nothing to regenerate".
    if printed(&full, MARKER_CODEGEN_UPLOADED) {
        let retry = src.changed_files(out_key).await;
        if !retry.files.is_empty() || !retry.dropped.is_empty() {
            return CodegenOutcome {
                ran: true,
                passed: true,
                changed: retry.files,
                executable: retry.executable,
                dropped: retry.dropped,
                output,
            };
        }
    }
    // Marker exit code is authoritative for pass/fail when present; otherwise
    // trust the build status. Either way `changed` is empty here.
    let passed = match code {
        Some(c) => c == 0,
        None => build_succeeded,
    };
    CodegenOutcome {
        ran: true,
        passed,
        changed: Vec::new(),
        executable: Vec::new(),
        dropped: Vec::new(),
        output,
    }
}

/// Parse the exit code from the checks end marker.
fn parse_exit(log: &str) -> Option<i32> {
    parse_marker_exit(log, MARKER_END)
}

/// Slice the log to just the check window (from the start marker the checks
/// printed), so we hand the agent the command output and not the sandbox's
/// own plumbing. The marker counts only as a line of its own: the echoed
/// buildspec holds its text inside an `echo`.
fn extract_window(log: &str) -> String {
    let mut at = 0;
    let mut start = None;
    for line in log.split_inclusive('\n') {
        if line.trim() == MARKER_START {
            start = Some(at);
        }
        at += line.len();
    }
    match start {
        Some(s) => log[s..].to_string(),
        None => log.to_string(),
    }
}

/// When to stop waiting on a build: the buffer before the step's
/// deadline, and never past `MAX_WAIT` from now.
pub fn poll_until(deadline: Instant) -> Instant {
    let by_max = Instant::now() + MAX_WAIT;
    deadline
        .checked_sub(DEADLINE_BUFFER)
        .unwrap_or_else(Instant::now)
        .min(by_max)
}

/// What a build stopped from outside was doing, from its log so far: the
/// hosts the network refused it and its last lines of output.
pub fn stall_from_log(kind: StallKind, log: &str) -> Stall {
    let window = extract_window(log);
    let last: Vec<String> = window
        .lines()
        .map(str::trim_end)
        .filter(|l| {
            let t = l.trim();
            !t.is_empty()
                && t != MARKER_START
                && !crate::passes::checks::is_mark(t)
                && !t.starts_with("[Container]")
                && !t.starts_with(common::stop_rules::tooling::EGRESS_BLOCKED)
        })
        .map(|l| common::truncate_str(l, 300).to_string())
        .collect();
    Stall {
        kind,
        hosts: common::stop_rules::tooling::blocked_hosts(log),
        last_output: last[last.len().saturating_sub(5)..].to_vec(),
        ..Default::default()
    }
}

/// What a stopped build's checks had finished, from its log.
fn finished_before(log: &str) -> String {
    crate::passes::checks::so_far(&extract_window(log))
}

/// What a finished check build came to, read from its whole log.
pub fn outcome_from_log(full: &str, status_str: &str, phases: &[String]) -> CheckOutcome {
    // The command went quiet and the watch stopped it: what it waited on,
    // never "killed" or a code failure.
    if let Some(stall) = quiet_report(full) {
        let mut o = CheckOutcome::stalled(stall, &log_tail(full, LOG_TAIL_LINES));
        o.finished = finished_before(full);
        return o;
    }
    let exit = parse_exit(full);
    let window = crate::passes::checks::said_once(&extract_window(full));
    let output = common::tail_str(&window, CHECK_OUTPUT_CHARS).to_string();
    match exit {
        // A kill signal is a SANDBOX RESOURCE problem, not the agent's code:
        // 137 = SIGKILL (OOM), 143 = SIGTERM, 124 = coreutils `timeout`.
        // Reporting these as a code RED sent the agent chasing a "failure"
        // that was really the container running out of memory. Treat as
        // unverified -> blind fallback.
        Some(code) if code == 137 || code == 143 || code == 124 => CheckOutcome::broke(
            format!(
                "the sandbox checks were killed (exit {code}: out of memory or a timeout), a \
                 sandbox limit rather than a code failure"
            ),
            &log_tail(full, LOG_TAIL_LINES),
        ),
        Some(code) => CheckOutcome {
            ran: true,
            passed: code == 0,
            exit_code: Some(code),
            output,
            reason: String::new(),
            broken: false,
            stall: None,
            blocker: None,
            finished: String::new(),
        },
        // A finished build with no result line: the check commands never
        // reached the end (download or extract failed, image error).
        None => CheckOutcome::broke(
            no_result_reason(status_str, phases, "printed no result"),
            &log_tail(full, LOG_TAIL_LINES),
        ),
    }
}

/// How many of a build's last log lines a no-result report carries.
const LOG_TAIL_LINES: usize = 15;

/// Why a build gave no result, in one clause: its status, then each phase
/// that didn't succeed with CodeBuild's own message for it.
fn no_result_reason(status: &str, phases: &[String], missing: &str) -> String {
    let status = if status.is_empty() { "UNKNOWN" } else { status };
    let mut out = format!("the sandbox build ended {status} and {missing}");
    if !phases.is_empty() {
        out.push_str(&format!(" ({})", phases.join("; ")));
    }
    out
}

/// The phases of a build that didn't succeed, each with CodeBuild's own
/// message (`INSTALL FAILED: COMMAND_EXECUTION_ERROR ...`).
fn phase_notes(build: &aws_sdk_codebuild::types::Build) -> Vec<String> {
    build
        .phases()
        .iter()
        .filter(|p| {
            p.phase_status()
                .is_some_and(|s| !matches!(s, StatusType::Succeeded))
        })
        .map(|p| {
            let name = p.phase_type().map(|t| t.as_str()).unwrap_or("phase");
            let status = p.phase_status().map(|s| s.as_str()).unwrap_or("");
            let msg = p
                .contexts()
                .iter()
                .map(|c| {
                    [c.status_code(), c.message()]
                        .into_iter()
                        .flatten()
                        .filter(|s| !s.trim().is_empty())
                        .collect::<Vec<_>>()
                        .join(" ")
                })
                .filter(|m| !m.is_empty())
                .collect::<Vec<_>>()
                .join(" ");
            let note = if msg.is_empty() {
                format!("{name} {status}")
            } else {
                format!("{name} {status}: {msg}")
            };
            common::truncate_str(&note, 300).to_string()
        })
        .collect()
}

/// The last `n` lines of a build log that say something: CodeBuild's
/// routine report and artifact lines are left out.
fn log_tail(log: &str, n: usize) -> String {
    const ROUTINE: [&str; 6] = [
        "auto-discover",
        "Expanding",
        "Assembling file list",
        "Phase context status code:  Message:",
        "Entering phase",
        "Phase complete: UPLOAD_ARTIFACTS",
    ];
    let lines: Vec<&str> = log
        .lines()
        .filter(|l| !l.trim().is_empty() && !ROUTINE.iter().any(|r| l.contains(r)))
        .collect();
    lines[lines.len().saturating_sub(n)..]
        .iter()
        .map(|l| common::truncate_str(l, 300))
        .collect::<Vec<_>>()
        .join("\n")
}

/// Small helper: `Option<(A,B)>::unzip` with a default when None.
trait UnzipOrDefault<A, B> {
    fn unzip_or_default(self) -> (A, B);
}
impl<A: Default, B: Default> UnzipOrDefault<A, B> for Option<(A, B)> {
    fn unzip_or_default(self) -> (A, B) {
        self.unwrap_or_default()
    }
}

#[cfg(test)]
mod tests {
    /// A cancel in the middle of a long command: the poll stops waiting at
    /// once, and the build is stopped, never waited out. Before
    /// `run_stop`, the wait ran its whole interval and the build ran on to
    /// its own time limit.
    #[tokio::test(start_paused = true)]
    async fn a_cancel_stops_a_long_command_at_once_and_never_waits_it_out() {
        use std::sync::Arc;
        let stop = common::run_stop::Stop::new("run-1", 0);
        let firing = Arc::clone(&stop);
        let began = tokio::time::Instant::now();
        common::run_stop::scope(stop, async move {
            tokio::spawn(async move {
                tokio::time::sleep(std::time::Duration::from_secs(1)).await;
                firing.fire();
            });
            // A command that would run for many polls.
            super::nap(super::POLL_INTERVAL * 100).await;
            assert_eq!(
                super::next(false, common::run_stop::stopped(), false),
                super::Next::StopForCancel
            );
        })
        .await;
        assert!(began.elapsed() < std::time::Duration::from_secs(2));
        // A build that already finished stands; time running out still stops one.
        assert_eq!(super::next(true, true, false), super::Next::Read);
        assert_eq!(super::next(false, false, true), super::Next::StopForTime);
        assert_eq!(super::next(false, false, false), super::Next::Wait);
    }

    use super::*;

    #[test]
    fn the_terminal_hides_every_variable_that_is_not_known_to_be_plain() {
        let link = "https://files.fernway.example/src.tgz?X-Amz-Signature=fern0123456789abcdef01";
        let vars = [
            env_var("SANDBOX_GET_URL", link).unwrap(),
            env_var("ADDED_LATER", "basket of ferns").unwrap(),
            env_var("CHECKS_CMD", "npm run lint").unwrap(),
        ];
        let got = given(&vars).hide(&format!("{link} basket of ferns npm run lint"));
        assert_eq!(got, "[redacted] [redacted] npm run lint");
        let alone = given(&vars).hide("sign fern0123456789abcdef01");
        assert_eq!(alone, "sign [redacted]");
    }

    /// A check build's log as CodeBuild writes it: the whole buildspec
    /// command echoed first (marker text inside `echo`), then the checks.
    fn build_log(result: &str) -> String {
        format!(
            "[Container] 2026/10/22 20:38:58.014835 Running command set +e\n\
             curl -fsS --retry 3 -o /tmp/src.tgz \"$SANDBOX_GET_URL\"\n\
             if [ -n \"$CODEGEN_CMD\" ]; then\n\
             \x20 echo \"===CODERHELM_CODEGEN_START===\"; node --version\n\
             \x20 echo \"===CODERHELM_CODEGEN_END exit=$CODE===\"\n\
             else\n\
             \x20 echo \"===CODERHELM_CHECKS_START===\"; node --version\n\
             \x20 (eval \"$CHECKS_CMD\"); CODE=$?\n\
             \x20 echo \"===CODERHELM_CHECKS_END exit=$CODE===\"\n\
             fi\n\
             download: s3://bucket/sandbox/RUN/src-abc.tgz to ../tmp/src.tgz\n\
             {result}\
             [Container] 2026/10/22 20:41:07.549332 Phase complete: BUILD State: SUCCEEDED\n\
             [Container] 2026/10/22 20:41:07.549352 Phase context status code:  Message:\n\
             [Container] 2026/10/22 20:41:07.651953 No matching auto-discover report paths found\n"
        )
    }

    #[test]
    fn the_result_is_read_from_what_ran_not_the_echoed_script() {
        // The incident: every build printed its result, and the worker read
        // the echoed `exit=$CODE` first and reported "no result marker".
        let log = build_log(
            "===CODERHELM_CHECKS_START===\nv20.20.2\n=== CoderHelm check summary ===\n\
             CODERHELM_STEP 1 0\n===CODERHELM_CHECKS_END exit=0===\n",
        );
        assert_eq!(parse_exit(&log), Some(0));
        let o = outcome_from_log(&log, "SUCCEEDED", &[]);
        assert!(o.ran && o.passed && !o.broken);
        assert_eq!(o.exit_code, Some(0));
        // The agent reads the checks' output, not the echoed script.
        assert!(o
            .output
            .starts_with("===CODERHELM_CHECKS_START===\nv20.20.2"));
        assert!(!o.output.contains("eval"));

        let red = build_log(
            "===CODERHELM_CHECKS_START===\nerror TS2322\n===CODERHELM_CHECKS_END exit=2===\n",
        );
        let o = outcome_from_log(&red, "SUCCEEDED", &[]);
        assert!(o.ran && !o.passed);
        assert_eq!(o.exit_code, Some(2));
        // Codegen reads its marker the same way.
        let gen = build_log("===CODERHELM_CODEGEN_END exit=0===\n");
        assert_eq!(parse_marker_exit(&gen, MARKER_CODEGEN_END), Some(0));
    }

    #[test]
    fn the_upload_markers_count_only_when_printed_not_echoed() {
        // The incident: the echoed script holds the upload-failed marker,
        // so every codegen build without an artifact read "could not be
        // uploaded" and the generator's own failure was never seen.
        let echoed = format!(
            "{}===CODERHELM_CODEGEN_END exit=1===\n",
            build_log("")
                .replace(
                    "fi\ndownload:",
                    "  echo \"===CODERHELM_CODEGEN_UPLOADED===\"; else echo \"===CODERHELM_CODEGEN_UPLOAD_FAILED===\"; fi\nfi\ndownload:",
                )
        );
        assert!(echoed.contains(MARKER_CODEGEN_UPLOAD_FAILED));
        assert!(!printed(&echoed, MARKER_CODEGEN_UPLOAD_FAILED));
        assert!(!printed(&echoed, MARKER_CODEGEN_UPLOADED));
        let real = build_log("===CODERHELM_CODEGEN_UPLOAD_FAILED===\n");
        assert!(printed(&real, MARKER_CODEGEN_UPLOAD_FAILED));
    }

    #[test]
    fn generator_hosts_join_the_team_list_only_for_builds_that_run_a_generator() {
        let team = "registry.npmjs.org,github.com";
        let hosts = vec!["api.sanity.io".to_string(), "api.github.com".to_string()];
        assert_eq!(
            build_allowlist(Some(team), &hosts, true).as_deref(),
            // api.github.com is already covered by github.com.
            Some("registry.npmjs.org,github.com,api.sanity.io")
        );
        assert_eq!(
            build_allowlist(Some(team), &hosts, false).as_deref(),
            Some(team)
        );
        // An open network stays open; nothing is limited on the team's behalf.
        assert_eq!(build_allowlist(None, &hosts, true), None);
        let cmds = vec!["pnpm run typegen".to_string()];
        assert!(runs_generator(
            "cd apps/studio && pnpm run typegen && pnpm run lint",
            &cmds
        ));
        assert!(!runs_generator("pnpm run lint", &cmds));
        assert!(!runs_generator("pnpm run lint", &["  ".to_string()]));
    }

    #[test]
    fn a_refused_build_is_kept_for_the_run_until_one_runs_clean() {
        let run = "test-run-egress-blocks";
        assert_eq!(EgressBlocks::last(run), None);
        let f = common::stop_rules::tooling::ToolingFailure::new("pnpm run typegen", "blocked");
        EgressBlocks::record(run, &f);
        assert_eq!(EgressBlocks::last(run), Some(f));
        EgressBlocks::clear(run);
        assert_eq!(EgressBlocks::last(run), None);
    }

    #[test]
    fn a_build_without_a_result_says_why_with_its_last_log_lines() {
        let log = build_log("npm ERR! code ENOENT\nnpm ERR! path /tmp/src/package.json\n");
        let phases = vec![
            "BUILD FAILED: COMMAND_EXECUTION_ERROR Error while executing command: set +e"
                .to_string(),
        ];
        let o = outcome_from_log(&log, "FAILED", &phases);
        assert!(!o.ran && o.broken);
        assert_eq!(
            o.reason,
            "the sandbox build ended FAILED and printed no result (BUILD FAILED: \
             COMMAND_EXECUTION_ERROR Error while executing command: set +e)"
        );
        assert!(o.output.contains("npm ERR! path /tmp/src/package.json"));
        assert!(o.output.contains("Phase complete: BUILD State: SUCCEEDED"));
        assert!(!o.output.contains("auto-discover"));
        // Killed by memory: a sandbox limit, named as one.
        let oom = build_log("===CODERHELM_CHECKS_START===\n===CODERHELM_CHECKS_END exit=137===\n");
        let o = outcome_from_log(&oom, "SUCCEEDED", &[]);
        assert!(!o.ran && o.broken);
        assert!(o.reason.contains("exit 137"));
        // A build that never started for lack of time is not a broken sandbox.
        assert!(!CheckOutcome::not_run("no time").broken);
    }

    #[test]
    fn a_run_gives_up_on_a_sandbox_after_two_builds_without_a_result() {
        let key = "test-run-gives-up";
        assert_eq!(NoResults::given_up(key), None);
        assert_eq!(NoResults::record(key, "first"), 1);
        assert_eq!(NoResults::given_up(key), None);
        assert_eq!(
            NoResults::record(key, "the sandbox build ended FAILED"),
            MAX_NO_RESULT
        );
        assert_eq!(
            NoResults::given_up(key),
            Some((2, "the sandbox build ended FAILED".to_string()))
        );
        // A build with a result shows the setup works again.
        NoResults::clear(key);
        assert_eq!(NoResults::given_up(key), None);
    }

    #[test]
    fn one_commit_is_one_upload_per_run() {
        let a = source_key("01RUN", "abc123");
        assert_eq!(a, source_key("01RUN", "abc123"));
        assert_ne!(a, source_key("01RUN", "def456"));
        assert_ne!(a, source_key("01OTHER", "abc123"));
        assert_eq!(a, "sandbox/01RUN/src-abc123.tgz");
        assert!(!source_key("review-a/b", "x").contains("a/b"));
    }

    #[test]
    fn a_build_needs_its_estimate_plus_the_buffer() {
        let est = DEFAULT_BUILD_ESTIMATE;
        // The production failure: ~81s left, checks take ~150s.
        assert!(!enough_runway(Duration::from_secs(81), est));
        assert!(!enough_runway(est, est), "buffer is still required");
        assert!(enough_runway(est + DEADLINE_BUFFER, est));
    }

    #[test]
    fn estimate_uses_default_until_enough_samples() {
        let few = vec![Duration::from_secs(60); MIN_SAMPLES_FOR_P90 - 1];
        assert_eq!(build_estimate_from(&few), DEFAULT_BUILD_ESTIMATE);
    }

    #[test]
    fn estimate_is_the_p90_clamped() {
        let mut s: Vec<Duration> = (1..=10)
            .map(|i| Duration::from_secs(100 + i * 10))
            .collect();
        s.reverse();
        // 110..=200 → p90 = 190s
        assert_eq!(build_estimate_from(&s), Duration::from_secs(190));
        let fast = vec![Duration::from_secs(20); 10];
        assert_eq!(build_estimate_from(&fast), Duration::from_secs(90));
        let slow = vec![Duration::from_secs(3600); 10];
        assert_eq!(build_estimate_from(&slow), MAX_WAIT);
    }

    #[test]
    fn repo_env_cannot_replace_the_build_locations() {
        for k in [
            "SANDBOX_GET_URL",
            "SANDBOX_PUT_URL",
            "CODEGEN_CMD",
            "CHECKS_CMD",
            "NODE_VERSION",
            "TERRAFORM_VERSION",
            "EGRESS_ALLOW",
            "EGRESS_PROXY_B64",
            "SANDBOX_BUCKET",
            "SANDBOX_KEY",
            "CODEGEN_OUT_KEY",
        ] {
            assert!(is_reserved_env(k), "{k}");
        }
        assert!(!is_reserved_env("SANITY_PROJECT_ID"));
    }

    #[tokio::test]
    async fn presigned_urls_name_one_key_and_expire() {
        let s3 = aws_sdk_s3::Client::from_conf(
            aws_sdk_s3::Config::builder()
                .behavior_version(aws_sdk_s3::config::BehaviorVersion::latest())
                .region(aws_sdk_s3::config::Region::new("us-east-1"))
                .credentials_provider(aws_sdk_s3::config::Credentials::new(
                    "AKIDEXAMPLE",
                    "secret",
                    None,
                    None,
                    "test",
                ))
                .build(),
        );
        let c = aws_sdk_codebuild::Client::from_conf(
            aws_sdk_codebuild::Config::builder()
                .behavior_version(aws_sdk_codebuild::config::BehaviorVersion::latest())
                .build(),
        );
        let logs = aws_sdk_cloudwatchlogs::Client::from_conf(
            aws_sdk_cloudwatchlogs::Config::builder()
                .behavior_version(aws_sdk_cloudwatchlogs::config::BehaviorVersion::latest())
                .build(),
        );
        let sb = SandboxClient::new(&c, &s3, &logs, "sandbox-bucket", "p");
        let get = sb.presigned_get("sandbox/run-1/0.tgz").await.unwrap();
        let put = sb.presigned_put("codegen-out/run-1/0.tgz").await.unwrap();
        assert!(get.starts_with("https://"), "{get}");
        assert!(get.contains("sandbox/run-1/0.tgz"), "{get}");
        assert!(put.contains("codegen-out/run-1/0.tgz"), "{put}");
        // Plain curl sends no extra headers: only `host` may be signed.
        assert!(put.contains("X-Amz-SignedHeaders=host&"), "{put}");
        assert!(get.contains("X-Amz-SignedHeaders=host&"), "{get}");
        let ttl = format!("X-Amz-Expires={}", PRESIGNED_URL_TTL.as_secs());
        assert!(get.contains(&ttl) && put.contains(&ttl), "{get}");
    }

    /// A common layout: the generator runs in `apps/studio` and writes
    /// `../web/src/lib/sanity/sanity.types.ts`; the build lists both changed
    /// files from the repository root. Both come back, and a file over a cap
    /// is named, never dropped silently.
    #[test]
    fn both_changed_files_come_back_and_a_dropped_one_is_named() {
        fn archive(files: &[(&str, &[u8])]) -> Vec<u8> {
            let mut b = tar::Builder::new(flate2::write::GzEncoder::new(
                Vec::new(),
                flate2::Compression::fast(),
            ));
            for (p, data) in files {
                let mut h = tar::Header::new_gnu();
                h.set_size(data.len() as u64);
                h.set_mode(0o644);
                h.set_cksum();
                b.append_data(&mut h, p, *data).unwrap();
            }
            b.into_inner().unwrap().finish().unwrap()
        }
        let types = vec![b'x'; 7 * 1024 * 1024];
        let tgz = archive(&[
            ("apps/studio/schema.json", b"{}"),
            ("apps/web/src/lib/sanity/sanity.types.ts", &types),
        ]);
        let got = read_changed_tar(&tgz, MAX_CODEGEN_FILES, MAX_CODEGEN_FILE_BYTES).unwrap();
        let paths: Vec<&str> = got.files.iter().map(|(p, _)| p.as_str()).collect();
        assert_eq!(
            paths,
            [
                "apps/studio/schema.json",
                "apps/web/src/lib/sanity/sanity.types.ts"
            ],
            "the 7 MB types file passed the old 5 MB cap"
        );
        assert!(got.dropped.is_empty());
        // Past a cap: named, with why.
        let small = read_changed_tar(&tgz, MAX_CODEGEN_FILES, 5 * 1024 * 1024).unwrap();
        assert_eq!(small.files.len(), 1);
        assert_eq!(small.dropped.len(), 1);
        assert!(small.dropped[0].contains("apps/web/src/lib/sanity/sanity.types.ts"));
        assert!(small.dropped[0].contains("over the 5 MB cap"));
        let one = read_changed_tar(&tgz, 1, MAX_CODEGEN_FILE_BYTES).unwrap();
        assert!(one.dropped[0].contains("more than 1 changed files"));
    }

    #[test]
    fn no_pass_deadline_is_the_invocations_never_open_ended() {
        let c = aws_sdk_codebuild::Client::from_conf(
            aws_sdk_codebuild::Config::builder()
                .behavior_version(aws_sdk_codebuild::config::BehaviorVersion::latest())
                .build(),
        );
        let s3 = aws_sdk_s3::Client::from_conf(
            aws_sdk_s3::Config::builder()
                .behavior_version(aws_sdk_s3::config::BehaviorVersion::latest())
                .build(),
        );
        let logs = aws_sdk_cloudwatchlogs::Client::from_conf(
            aws_sdk_cloudwatchlogs::Config::builder()
                .behavior_version(aws_sdk_cloudwatchlogs::config::BehaviorVersion::latest())
                .build(),
        );
        let sb = SandboxClient::new(&c, &s3, &logs, "b", "p");
        // Outside a Lambda with no pass deadline: MAX_WAIT from now.
        assert!(sb.has_time(None));
        assert!(!sb.has_time(Some(Instant::now() + Duration::from_secs(81))));
        assert!(sb.has_time(Some(Instant::now() + Duration::from_secs(600))));
        // Inside one with two minutes left, no pass deadline is no time.
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap();
        rt.block_on(common::model_stream::with_deadline(
            tokio::time::Instant::now() + Duration::from_secs(120),
            async {
                assert!(!sb.has_time(None));
                assert!(step_deadline(None) <= Instant::now() + Duration::from_secs(121));
                // A pass deadline past the invocation's is cut to it.
                let far = Instant::now() + Duration::from_secs(3600);
                assert!(step_deadline(Some(far)) <= Instant::now() + Duration::from_secs(121));
                assert!(sb.check_window(Some(far)).is_none());
            },
        ));
    }

    #[test]
    fn the_quiet_limit_is_three_minutes_unless_set_within_bounds() {
        assert_eq!(quiet_secs_from(None), 180);
        assert_eq!(quiet_secs_from(Some("240")), 240);
        assert_eq!(quiet_secs_from(Some("5")), 180);
        assert_eq!(quiet_secs_from(Some("100000")), 180);
        assert_eq!(quiet_secs_from(Some("soon")), 180);
    }

    /// A check build that went quiet: the watch's report in its log.
    fn quiet_log(hosts: &[&str]) -> String {
        let mut body = String::from(
            "===CODERHELM_CHECKS_START===\nv20.20.2\n> vitest run\n PASS src/cart.test.ts\n",
        );
        for h in hosts {
            body.push_str(&format!("CODERHELM_EGRESS_BLOCKED {h}\n"));
        }
        body.push_str("===CODERHELM_QUIET secs=180===\n");
        for h in hosts {
            body.push_str(&format!("CODERHELM_QUIET_HOST {h}\n"));
        }
        body.push_str(
            "CODERHELM_QUIET_LAST > vitest run\nCODERHELM_QUIET_LAST  PASS src/cart.test.ts\n\
             CODERHELM_QUIET_PROC 41 bash -c pnpm test\n\
             CODERHELM_QUIET_PROC   57 node vitest run\n\
             ===CODERHELM_QUIET_END===\n===CODERHELM_CHECKS_END exit=124===\n",
        );
        build_log(&body)
    }

    #[test]
    fn a_quiet_build_says_what_it_waited_on() {
        let log = quiet_log(&["api.pay.example"]);
        let st = quiet_report(&log).expect("the report is read");
        assert_eq!(st.kind, StallKind::Quiet);
        assert_eq!(st.quiet_secs, 180);
        assert_eq!(st.hosts, vec!["api.pay.example"]);
        assert_eq!(st.last_output.len(), 2);
        assert_eq!(
            st.processes,
            vec!["41 bash -c pnpm test", "  57 node vitest run"]
        );
        let o = outcome_from_log(&log, "SUCCEEDED", &[]);
        assert!(!o.ran && o.broken);
        assert!(
            o.reason
                .starts_with("The tests waited on api.pay.example, which the sandbox can't reach."),
            "{}",
            o.reason
        );
        assert!(o.reason.contains("not verified"), "{}", o.reason);
        assert!(o
            .reason
            .contains(common::stop_rules::tooling::EGRESS_SETTING));
        // Never read as killed for memory, or as the change failing.
        assert!(!o.reason.contains("out of memory"));
        assert_eq!(o.page_line().as_deref(), Some(o.reason.as_str()));

        // No host refused: where it waited.
        let o = outcome_from_log(&quiet_log(&[]), "SUCCEEDED", &[]);
        assert!(
            o.reason
                .starts_with("The checks printed nothing for 3 minutes and were stopped while waiting in `node vitest run`."),
            "{}",
            o.reason
        );
        // The echoed buildspec alone is no report.
        assert_eq!(quiet_report(&build_log("")), None);
    }

    #[test]
    fn the_same_stop_twice_blocks_the_third_and_a_result_clears_it() {
        let stop = |hosts: &[&str]| {
            let mut o = outcome_from_log(&quiet_log(hosts), "SUCCEEDED", &[]);
            assert!(o.stall.is_some());
            o.stall.as_mut().unwrap().times = 0;
            o
        };
        assert_eq!(blocked_by(None, "a"), None);
        let (c1, o1) = counted(None, stop(&["api.pay.example"]), "a");
        let RecordChange::Keep(r1) = c1 else {
            panic!("{c1:?}")
        };
        assert_eq!(r1.stall.times, 1);
        assert_eq!(o1.blocker, None);
        assert_eq!(blocked_by(Some(r1.clone()), "a"), None);
        let (c2, o2) = counted(Some(r1.clone()), stop(&["api.pay.example"]), "b");
        let RecordChange::Keep(r2) = c2 else {
            panic!("{c2:?}")
        };
        assert_eq!(r2.stall.times, 2);
        assert!(o2
            .blocker
            .as_deref()
            .unwrap()
            .starts_with("Blocked: The tests waited on api.pay.example"));
        let third = blocked_by(Some(r2.clone()), "c").expect("not run a third time");
        assert!(!third.ran && !third.broken);
        assert!(
            third.reason.contains("doesn't run it a third time"),
            "{}",
            third.reason
        );
        assert_eq!(third.page_line(), third.blocker.clone());
        // A different stop starts the count again.
        let (c3, _) = counted(Some(r1), stop(&["cdn.other.example"]), "a");
        let RecordChange::Keep(r3) = c3 else {
            panic!("{c3:?}")
        };
        assert_eq!(r3.stall.times, 1);
        // A result clears it; no build changes nothing.
        let green = outcome_from_log(
            &build_log("===CODERHELM_CHECKS_START===\n===CODERHELM_CHECKS_END exit=0===\n"),
            "SUCCEEDED",
            &[],
        );
        assert_eq!(counted(Some(r2.clone()), green, "a").0, RecordChange::Clear);
        assert_eq!(
            counted(Some(r2), CheckOutcome::not_run("no time"), "a").0,
            RecordChange::Leave
        );
    }

    #[test]
    fn a_runs_stop_record_lives_next_to_its_source() {
        let src = source_key("run-1", "abc");
        let k = stall_key(&src, "pnpm test").unwrap();
        assert!(
            k.starts_with("sandbox/run-1/stalls-") && k.ends_with(".json"),
            "{k}"
        );
        assert_ne!(k, stall_key(&src, "pnpm lint").unwrap());
        assert_eq!(
            stall_key(&source_key("run-1", "def"), "pnpm test").unwrap(),
            k
        );
        assert_eq!(stall_key("skill-run/x/src.tgz", "pnpm test"), None);
    }

    #[test]
    fn a_build_stopped_from_outside_keeps_what_it_was_doing() {
        let log = build_log(
            "===CODERHELM_CHECKS_START===\n> jest\nCODERHELM_EGRESS_BLOCKED api.pay.example\n",
        );
        let st = stall_from_log(StallKind::Deadline, &log);
        assert_eq!(st.hosts, vec!["api.pay.example"]);
        assert_eq!(st.last_output, vec!["> jest"]);
        let o = CheckOutcome::stalled(st, "");
        // The step's time running out is no broken sandbox.
        assert!(!o.ran && !o.broken);
    }

    #[test]
    fn the_builds_an_invocation_started_are_tracked_until_they_end() {
        track("build-a:1", None);
        track("build-a:1", Some("sandbox/r/checks-t-c.warm.json"));
        assert!(in_flight().contains(&"build-a:1".to_string()));
        untrack("build-a:1");
        assert!(!in_flight().contains(&"build-a:1".to_string()));
    }

    #[test]
    fn a_script_run_reads_its_exit_and_output_and_says_when_it_gave_none() {
        let log = "Running command echo \"===CODERHELM_SCRIPT_END exit=$CODE===\"\n===CODERHELM_SCRIPT_START===\nfetched 9\n===CODERHELM_SCRIPT_END exit=2===\n";
        let o = script_outcome(log, Captured::default());
        assert!(o.ran);
        assert_eq!(o.exit_code, Some(2));
        assert_eq!(o.output, "fetched 9");
        let none = script_outcome("provisioning failed", Captured::default());
        assert!(!none.ran && none.output.contains("no result"));
        let (src, secret, out) = script_keys("run/1 x");
        assert_eq!(src, "skill-run/run-1-x/src.tgz");
        assert_eq!(secret, "skill-run/run-1-x/secret");
        assert_eq!(out, "skill-run/run-1-x/out.tgz");
        assert!(is_reserved_env("SANDBOX_SECRET_URL") && is_reserved_env("SCRIPT_CMD"));
    }
}
