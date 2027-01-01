//! One claimed round, from the clone to `finish`.
//!
//! Clone (the runner's own git, with the clone token through GIT_ASKPASS),
//! a worktree at `base_sha`, the profile and MCP config written fresh,
//! the MCP bridge on its socket, then `claude -p` in the worktree with the
//! prompt on stdin. Its stream is parsed in memory into progress; local
//! limits stop it. At the end: commit, a `diff` summary, the upload
//! (checkpoint or final), `finish`, and cleanup of the worktree and the
//! session files Claude Code left.

use std::io::{BufRead, BufReader, Read, Write};
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{self, RecvTimeoutError};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use runner_api::machines::AllowedCommand;
use runner_api::poll::TeamState;
use runner_api::progress::Summary;
use runner_api::run::{Claimed, FinishRequest, Outcome};
use runner_api::upload::{UploadKind, Verdict};
use runner_api::Readiness;
use serde::{Deserialize, Serialize};

use crate::api::{Api, ApiError};
use crate::outbox::{Buffer, Outbox};
use crate::{
    claude, git, home, keystore, log, mcp, own_evidence, profile, prompt, review, setup, stream,
    upload,
};

/// What the daemon tells a running round.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Signal {
    /// The team or the person stopped it: checkpoint, finish `stopped`.
    Stop,
    /// The kill switch: stop now, checkpoint, finish `stopped`.
    Paused,
    /// The lease moved: kill, delete, send nothing more.
    EpochMoved,
    /// The machine wipes: kill, send nothing.
    Wipe,
    /// The person took the run over: kill, commit the work so far, keep
    /// the copy and the conversation for them (`handover`), finish
    /// nothing (the round already ended on the server).
    HandedOver,
}

/// A round as the daemon sees it while it runs.
pub struct Shared {
    pub run_id: String,
    pub ticket_key: String,
    pub repo: String,
    pub round: u32,
    pub epoch: AtomicU64,
    pub token: Arc<Mutex<String>>,
    pub signal: Mutex<Option<Signal>>,
    pub alive: AtomicBool,
    /// The person interrupted the session: it waits for them.
    pub interrupted: AtomicBool,
    pub done: AtomicBool,
    pub acked_seq: AtomicU64,
    pub started: Instant,
    /// The plan task last reported, for `coderhelm status`.
    pub task: Mutex<String>,
    /// Checkpoint now (the machine just woke).
    pub checkpoint_now: AtomicBool,
    /// Messages people sent the run, not yet put into the session.
    pub inbox: Mutex<Vec<runner_api::steer::Steer>>,
    /// Every message id this round was given, so each goes in once.
    pub heard: Mutex<std::collections::HashSet<String>>,
}

/// What a round shares, for a test of one of its parts.
#[cfg(test)]
pub(crate) fn shared_for_tests(run_id: &str) -> Shared {
    Shared {
        run_id: run_id.into(),
        ticket_key: "SHOP-412".into(),
        repo: "larkspur/checkout".into(),
        round: 1,
        epoch: AtomicU64::new(1),
        token: Arc::new(Mutex::new("rt".into())),
        signal: Mutex::new(None),
        alive: AtomicBool::new(false),
        interrupted: AtomicBool::new(false),
        done: AtomicBool::new(false),
        acked_seq: AtomicU64::new(0),
        started: Instant::now(),
        task: Mutex::new(String::new()),
        checkpoint_now: AtomicBool::new(false),
        inbox: Mutex::new(Vec::new()),
        heard: Mutex::new(Default::default()),
    }
}

impl Shared {
    pub fn signal(&self, s: Signal) {
        let mut g = self.signal.lock().unwrap_or_else(|e| e.into_inner());
        // EpochMoved, Wipe and a takeover outrank the others.
        if !matches!(
            *g,
            Some(Signal::EpochMoved | Signal::Wipe | Signal::HandedOver)
        ) {
            *g = Some(s);
        }
    }
    fn current(&self) -> Option<Signal> {
        *self.signal.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Whether the person took the run over: from the lease, or from
    /// themselves at this machine.
    fn handed_over(&self) -> bool {
        if crate::orders::hand_over(&self.run_id) {
            self.signal(Signal::HandedOver);
        }
        self.current() == Some(Signal::HandedOver)
    }

    /// Whether what the round does now should end.
    fn stops(&self) -> bool {
        self.handed_over() || self.current().is_some()
    }

    /// Waits before a message is tried again; not when the round stops.
    fn wait_again(&self, secs: u64) {
        #[cfg(test)]
        let secs = secs.min(1);
        let until = Instant::now() + Duration::from_secs(secs);
        while Instant::now() < until && !self.stops() {
            std::thread::sleep(Duration::from_millis(200));
        }
    }

    /// Messages from the lease: each new one waits for the round's loop.
    pub fn hear(&self, msgs: &[runner_api::steer::Steer]) {
        if msgs.is_empty() {
            return;
        }
        let mut heard = self.heard.lock().unwrap_or_else(|e| e.into_inner());
        let mut inbox = self.inbox.lock().unwrap_or_else(|e| e.into_inner());
        for m in msgs.iter().take(20) {
            if heard.insert(m.id.clone()) {
                inbox.push(m.clone());
            }
        }
    }

    fn take_inbox(&self) -> Vec<runner_api::steer::Steer> {
        std::mem::take(&mut *self.inbox.lock().unwrap_or_else(|e| e.into_inner()))
    }
}

/// The run's journal, for recovery after a crash or reboot.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Journal {
    pub run_id: String,
    pub round: u32,
    pub epoch: u64,
    pub repo: String,
    pub worktree: String,
    #[serde(default)]
    pub session_id: String,
    #[serde(default)]
    pub pgid: i32,
    /// The round's base, for a checkpoint after a restart.
    #[serde(default)]
    pub base_sha: String,
    #[serde(default)]
    pub ticket_key: String,
    /// When the journal was written (epoch seconds).
    #[serde(default)]
    pub written: i64,
    /// The person interrupted the session and it waits for them.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub interrupted: bool,
    /// What the round still has to send, when it couldn't (no network).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending: Option<crate::checkpoint::Pending>,
    /// The round's other repositories, each with a copy of its own.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub parts: Vec<PartCopy>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PartCopy {
    pub repo: String,
    pub worktree: String,
    pub base_sha: String,
}

pub fn journal_path(run_id: &str) -> PathBuf {
    home::runs_state_dir().join(run_id).join("journal.json")
}

/// Whether a round on this machine still has its Claude working: one this
/// service holds, or one an earlier service left.
pub fn any_working() -> bool {
    let Ok(rd) = std::fs::read_dir(home::runs_state_dir()) else {
        return false;
    };
    rd.flatten()
        .filter_map(|e| std::fs::read(e.path().join("journal.json")).ok())
        .filter_map(|b| serde_json::from_slice::<Journal>(&b).ok())
        // SAFETY: signal 0 only asks whether the group is there.
        .any(|j| j.pgid > 1 && unsafe { libc::kill(-j.pgid, 0) } == 0)
}

pub fn write_journal(j: &Journal) {
    let mut j = j.clone();
    j.written = chrono::Utc::now().timestamp();
    if let Ok(b) = serde_json::to_vec(&j) {
        let _ = home::write_private(&journal_path(&j.run_id), &b);
    }
}

/// How the round ended on the machine, before upload and finish.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct End {
    pub outcome: Outcome,
    pub code: &'static str,
    pub resets_at: String,
    pub readiness: Option<Readiness>,
    /// Upload what's there: `None` none, `Some(kind)`.
    pub upload: Option<UploadKind>,
}

impl End {
    fn new(outcome: Outcome, code: &'static str, upload: Option<UploadKind>) -> End {
        End {
            outcome,
            code,
            resets_at: String::new(),
            readiness: None,
            upload,
        }
    }
}

/// The local limits, decided from the parser's state.
pub fn local_limit(p: &stream::Parser) -> Option<End> {
    if let Some(resets_at) = &p.limit_rejected {
        let mut e = End::new(Outcome::Limit, "R-PLAN-LIMIT", Some(UploadKind::Checkpoint));
        e.resets_at = resets_at.clone();
        e.readiness = Some(Readiness::PlanLimit);
        return Some(e);
    }
    if p.auth_failed {
        let mut e = End::new(
            Outcome::NotReady,
            "R-CLAUDE-SIGNED-OUT",
            Some(UploadKind::Checkpoint),
        );
        e.readiness = Some(Readiness::ClaudeSignedOut);
        return Some(e);
    }
    if let Some((_, n)) = p.worst_denials() {
        if n >= 5 {
            return Some(End::new(
                Outcome::Stopped,
                "R-DENIALS",
                Some(UploadKind::Checkpoint),
            ));
        }
    }
    if p.repeated_failure() >= 3 {
        return Some(End::new(
            Outcome::Stopped,
            "R-SAME-FAILURE",
            Some(UploadKind::Checkpoint),
        ));
    }
    None
}

/// The end of a round whose Claude exited by itself.
pub fn natural_end(p: &stream::Parser, asked: bool, stderr: &str) -> End {
    if asked {
        return End::new(Outcome::Parked, "", Some(UploadKind::Checkpoint));
    }
    if let Some(e) = local_limit(p) {
        return e;
    }
    match &p.result {
        None => {
            let low = stderr.to_ascii_lowercase();
            if low.contains("sandbox") {
                let mut e = End::new(Outcome::NotReady, "R-SANDBOX-UNAVAILABLE", None);
                e.readiness = Some(Readiness::SandboxUnavailable);
                e
            } else if low.contains("log in") || low.contains("login") || low.contains("not logged")
            {
                let mut e = End::new(Outcome::NotReady, "R-CLAUDE-SIGNED-OUT", None);
                e.readiness = Some(Readiness::ClaudeSignedOut);
                e
            } else {
                End::new(
                    Outcome::Failed,
                    "R-CLAUDE-EXITED",
                    Some(UploadKind::Checkpoint),
                )
            }
        }
        Some(r) if r.subtype == "success" && !r.is_error => {
            End::new(Outcome::Done, "", Some(UploadKind::Final))
        }
        Some(r) if r.subtype == "error_max_turns" => End::new(
            Outcome::Stopped,
            "R-MAX-TURNS",
            Some(UploadKind::Checkpoint),
        ),
        Some(_) => End::new(
            Outcome::Failed,
            "R-CLAUDE-ERROR",
            Some(UploadKind::Checkpoint),
        ),
    }
}

/// How long an interrupt waits for Claude Code to end its turn.
const UNANSWERED: Duration = Duration::from_secs(20);

/// How long Claude has to end by itself before it is killed.
const GRACE: Duration = Duration::from_secs(10);
/// The same once a person stopped the run: they are waiting for it.
const STOP_GRACE: Duration = Duration::from_secs(2);

/// How long `s` gives Claude to end by itself.
fn grace(s: Signal) -> Duration {
    match s {
        Signal::Stop | Signal::EpochMoved | Signal::Wipe => STOP_GRACE,
        // The session goes on elsewhere or later: it gets time to be saved.
        Signal::HandedOver | Signal::Paused => GRACE,
    }
}

/// Ends Claude's whole process group: asked first, then killed after
/// `grace`. What Claude started and left behind goes with it.
fn kill_group(child: &mut Child, grace: Duration) {
    let pid = child.id() as i32;
    // SAFETY: signalling our own child's process group.
    unsafe {
        libc::kill(-pid, libc::SIGTERM);
    }
    let until = Instant::now() + grace;
    while Instant::now() < until {
        // Not reaped by this look, so the group's number stays ours.
        // SAFETY: `info` is valid for the call, and zero is a valid value.
        let ended = unsafe {
            let mut info: libc::siginfo_t = std::mem::zeroed();
            let r = libc::waitid(
                libc::P_PID,
                pid as libc::id_t,
                &mut info,
                libc::WEXITED | libc::WNOHANG | libc::WNOWAIT,
            );
            r != 0 || info.si_pid() != 0
        };
        if ended {
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    // SAFETY: as above.
    unsafe {
        libc::kill(-pid, libc::SIGKILL);
    }
    let _ = child.wait();
}

/// Deletes what Claude Code keeps for a session in the CoderHelm folder.
pub fn clean_session(session_id: &str) {
    let dir = home::claude_dir();
    if !session_id.is_empty() && !session_id.contains('/') && !session_id.contains("..") {
        home::remove(&dir.join("file-history").join(session_id));
    }
    home::remove(&dir.join("shell-snapshots"));
}

/// Whether a command has a `NAME=value` in it. A flag (`--name=value`) is
/// none.
fn sets_a_variable(cmd: &str) -> bool {
    cmd.match_indices('=').any(|(at, _)| {
        let is_name = |c: char| c.is_ascii_alphanumeric() || c == '_';
        let before = cmd[..at].trim_end_matches(is_name);
        let name = &cmd[before.len()..at];
        name.starts_with(|c: char| !c.is_ascii_digit()) && !before.ends_with(['-', '.'])
    })
}

/// The words for the commands a round can't take as its checks, with why.
/// They go to CoderHelm: of the round's own commands (`left_out`) many or
/// long ones are counted, not named, and so is one that sets a variable or
/// looks like it holds a secret. What the person allowed on this machine
/// (`own`, the reasons) is only counted.
fn left_out_note(left_out: &[(String, &str)], own: &[&str]) -> Option<String> {
    let mut named = Vec::new();
    for (cmd, why) in left_out {
        let cmd = cmd.split_whitespace().collect::<Vec<_>>().join(" ");
        let one = format!("\"{cmd}\" ({why})");
        let len: usize = named.iter().map(|n: &String| n.len() + 2).sum();
        let fits = len + one.len() <= 150 && !one.chars().any(char::is_control);
        if fits && !sets_a_variable(&cmd) && runner_api::scan::text_hit(&one).is_none() {
            named.push(one);
        }
    }
    let more = left_out.len() - named.len();
    let mut list = match (named.len(), more) {
        (0, 0) => String::new(),
        (0, 1) => "1 command".to_string(),
        (0, n) => format!("{n} commands"),
        (_, 0) => named.join(", "),
        (_, n) => format!("{} and {n} more", named.join(", ")),
    };
    if let Some(why) = own.first() {
        if !list.is_empty() {
            list.push_str(", and ");
        }
        list.push_str(&format!("{} of your own allowed commands", own.len()));
        if own.iter().all(|w| w == why) {
            list.push_str(&format!(" ({why})"));
        }
    }
    (!list.is_empty()).then(|| format!("Left out of this run's checks: {list}."))
}

/// The round's own tools, when it has any: `ci_reproduce` for a CI fix
/// round with a repro brief, `run_check` for its commands.
fn local_tools(
    b: &runner_api::run::Brief,
    commands: &[String],
    worktree: &Path,
    scratch: &Path,
) -> Option<Arc<Mutex<crate::repro::Session>>> {
    let brief = b.fix.as_ref().and_then(|f| f.repro.clone());
    let commands: Vec<String> = commands
        .iter()
        .filter(|c| profile::hard_denied(c).is_none())
        .map(|c| c.split_whitespace().collect::<Vec<_>>().join(" "))
        .collect();
    if brief.is_none() && commands.is_empty() {
        return None;
    }
    if home::private_dir(scratch).is_err() {
        return None;
    }
    Some(Arc::new(Mutex::new(crate::repro::Session::new(
        worktree.to_path_buf(),
        scratch.to_path_buf(),
        &b.base_sha,
        brief,
        commands,
    ))))
}

/// Sends what the runner recorded this round, bound to the round's lease
/// and its last posted change; kept in the outbox when offline. Before an
/// upload it goes first, with the change committed and its `diff` summary
/// posted: once a final upload is taken, CoderHelm takes the lease to land
/// it, and the machine's round can send nothing more. Answers whether there
/// was anything to send.
#[allow(clippy::too_many_arguments)]
fn send_evidence(
    ctx: &Ctx,
    c: &Claimed,
    shared: &Shared,
    worktree: &Path,
    ob: &mut Outbox,
    local: Option<&Arc<Mutex<crate::repro::Session>>>,
    services: Option<&Arc<Mutex<crate::services::Round>>>,
    my_db: Option<&crate::mydb::MyDb>,
    key: [u8; 32],
    before_upload: Option<UploadKind>,
    extra: &[runner_api::evidence::Item],
) -> bool {
    if local.is_none() && services.is_none() && my_db.is_none() && extra.is_empty() {
        return false;
    }
    if let Some(kind) = before_upload {
        // The same commit the upload would make; the upload then finds
        // nothing new to commit and sends the same change.
        let msg = match kind {
            UploadKind::Final => format!("{}: finish the round", c.brief.ticket_key),
            UploadKind::Checkpoint => format!("{}: checkpoint", c.brief.ticket_key),
        };
        let _ = git::commit_all(worktree, &msg);
    }
    let commits = upload::commits_without(
        worktree,
        &c.brief.base_sha,
        &crate::project::brought_of(&c.run_id),
    )
    .unwrap_or_default();
    let diff = if commits.is_empty() {
        String::new()
    } else {
        runner_api::upload::diff_hash(&commits)
    };
    let mut items = local
        .map(|session| {
            session
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .items(&diff)
        })
        .unwrap_or_default();
    // What the round's services came to, recorded by the runner.
    if let Some(item) = services.and_then(|s| {
        let used = s.lock().unwrap_or_else(|e| e.into_inner()).used().clone();
        let started =
            !used.services.is_empty() || matches!(used.state.as_str(), "refused" | "unavailable");
        let mut used = used;
        used.redact();
        started
            .then(|| {
                runner_api::services::evidence_item(&format!("ev_services_{}", c.round), &used)
            })
            .and_then(|v| serde_json::from_value::<runner_api::evidence::Item>(v).ok())
    }) {
        items.push(item);
    }
    // The person's own dev database: each query's shape, never a row.
    if let Some(db) = my_db {
        items.extend(crate::mydb::evidence(&db.take_summaries()));
    }
    // The local review and the setup used (`own_evidence`).
    items.extend(extra.iter().cloned());
    if items.is_empty() {
        return false;
    }
    if !commits.is_empty() {
        ob.push(
            Summary::Diff {
                hash: diff.clone(),
                files: upload::file_count(&commits),
            },
            true,
        );
        if post_all(ctx, c, shared, ob).is_err() {
            return false;
        }
    }
    let post = runner_api::evidence::EvidencePost {
        round: c.round,
        epoch: shared.epoch.load(Ordering::SeqCst),
        base_sha: c.brief.base_sha.clone(),
        diff_hash: diff,
        items,
    };
    let _ = crate::evidence::send(&ctx.api, &ctx.device_id, &c.run_id, post, key);
    true
}

/// Everything a round needs from the daemon.
/// Tells the server the session took messages, or replied to them, off
/// the round's loop.
fn steer_post(ctx: &Ctx, c: &Claimed, t: &runner_api::steer::Taken) {
    let (api, dev, run, t) = (
        ctx.api.clone(),
        ctx.device_id.clone(),
        c.run_id.clone(),
        t.clone(),
    );
    std::thread::spawn(move || {
        let r: Result<serde_json::Value, ApiError> =
            api.call(&dev, &format!("/api/runner/runs/{run}/steer"), &t);
        if let Err(e) = r {
            log::event("steer_post", &[("run", &run), ("error", &e.code())]);
        }
    });
}

pub struct Ctx {
    pub api: Arc<Api>,
    pub device_id: String,
    pub team: TeamState,
    pub allowed: Vec<AllowedCommand>,
    /// Local services this machine may start, per repository (empty:
    /// none; the services tools aren't offered).
    pub services: Vec<runner_api::services::Grant>,
    pub runner_bin: PathBuf,
    pub cfg: home::Config,
    /// The person's switches this round follows (the local review, "Use my
    /// setup").
    pub person: runner_api::poll::PersonState,
}

/// The work a round goes on from, with the commit it was made on in `clone`.
/// Asked for again when the network is away for a moment.
fn sent_before(
    ctx: &Ctx,
    c: &Claimed,
    shared: &Shared,
    clone: &Path,
    pass: &git::Askpass,
) -> Option<runner_api::goes_on::SentWork> {
    let kept = crate::kept::newest(&c.run_id, &c.brief.ticket_key, &c.brief.repo);
    if let Some((_, file)) = &kept {
        crate::runs::also_kept(&c.run_id, file);
    }
    let kept_at = kept.map(|(at, _)| chrono::DateTime::<chrono::Utc>::from(at).to_rfc3339());
    let req = runner_api::goes_on::SentPost {
        round: c.round,
        epoch: shared.epoch.load(Ordering::SeqCst),
        kept_at: kept_at.unwrap_or_default(),
    };
    for i in 0..3u64 {
        std::thread::sleep(Duration::from_secs(5 * i));
        let class = match ctx.api.sent(&ctx.device_id, &c.run_id, &req) {
            Err(_) => "answer",
            Ok(w) => match git::fetch_commit(clone, &c.clone.url, pass, &w.base_sha) {
                Ok(()) => return Some(w),
                Err(e) => e.class,
            },
        };
        log::event("sent_not_got", &[("run", &c.run_id), ("class", class)]);
    }
    None
}

/// Runs one claimed round to its finish. Never panics the daemon.
pub fn run(ctx: Ctx, claimed: Claimed, shared: Arc<Shared>) {
    let run_id = claimed.run_id.clone();
    log::event(
        "run_start",
        &[("run", &run_id), ("round", &claimed.round.to_string())],
    );
    crate::runs::started(&run_id, &claimed.brief);
    let end = work(&ctx, &claimed, &shared);
    crate::runs::ended(&run_id, end.outcome, end.code);
    log::event("run_end", &[("run", &run_id), ("code", end.code)]);
    shared.alive.store(false, Ordering::SeqCst);
    shared.done.store(true, Ordering::SeqCst);
}

/// Finishes the round; false when the network never answered.
fn finish(ctx: &Ctx, c: &Claimed, shared: &Shared, e: &End) -> bool {
    let req = FinishRequest {
        round: c.round,
        epoch: shared.epoch.load(Ordering::SeqCst),
        outcome: e.outcome,
        code: e.code.to_string(),
        resets_at: e.resets_at.clone(),
        readiness: e.readiness,
    };
    for i in 0..5 {
        match ctx.api.finish(&ctx.device_id, &c.run_id, &req) {
            Ok(f) => {
                log::event("finished", &[("run", &c.run_id), ("next", &f.next)]);
                return true;
            }
            Err(_) if shared.handed_over() => return false,
            Err(err) if err.transient() => shared.wait_again(5 * (i + 1)),
            Err(err) => {
                log::event(
                    "finish_failed",
                    &[("run", &c.run_id), ("error", &err.code())],
                );
                return true;
            }
        }
    }
    false
}

pub(crate) const NOT_SAVED: &str =
    "The work couldn't be committed in the run's copy, so not all of it was sent.";

/// How a round ends that sent nothing, though it was finished.
/// `unsaved`: the work of another of its repositories couldn't be committed.
pub(crate) fn sent_nothing(worktree: &Path, unsaved: bool) -> &'static str {
    match unsaved || git::unsaved(worktree) {
        true => "R-NOT-SAVED",
        false => "R-NO-CHANGES",
    }
}

/// Commits, posts the diff summary, uploads. Returns the gate's verdict.
#[allow(clippy::too_many_arguments)]
fn upload_work(
    ctx: &Ctx,
    c: &Claimed,
    shared: &Shared,
    worktree: &Path,
    ob: &mut Outbox,
    kind: UploadKind,
    parts_sent: bool,
    recheck: Option<runner_api::recheck::Recheck>,
) -> Result<Option<Verdict>, ApiError> {
    let msg = match kind {
        UploadKind::Final => format!("{}: finish the round", c.brief.ticket_key),
        UploadKind::Checkpoint => format!("{}: checkpoint", c.brief.ticket_key),
    };
    // Half a merge is of no use to whoever goes on.
    if kind == UploadKind::Checkpoint && crate::conflict::started(worktree).is_some() {
        return Ok(None);
    }
    if let Err(e) = git::commit_all(worktree, &msg) {
        log::event(
            "work_not_committed",
            &[("run", &c.run_id), ("error", e.class)],
        );
        crate::runlog::write(&c.run_id, "error", NOT_SAVED);
        // Part of the work would land as all of it.
        if kind == UploadKind::Final {
            return Ok(None);
        }
    }
    let commits = upload::commits_without(
        worktree,
        &c.brief.base_sha,
        &crate::project::brought_of(&c.run_id),
    )
    .unwrap_or_default();
    // Nothing in the round's own repository after its parts were sent: an
    // empty final upload lands the parts.
    if commits.is_empty() && !(parts_sent && kind == UploadKind::Final) {
        return Ok(None);
    }
    crate::runs::update(&c.run_id, |e| e.state = "uploading".into());
    let mut req = upload::request(
        c.round,
        shared.epoch.load(Ordering::SeqCst),
        kind,
        &c.brief.base_sha,
        commits,
    );
    req.recheck = recheck;
    ob.push(
        Summary::Diff {
            hash: req.diff_hash.clone(),
            files: upload::file_count(&req.commits),
        },
        true,
    );
    post_all(ctx, c, shared, ob)?;
    let mut last = ApiError::Net("not tried".into());
    for i in 0..4 {
        match ctx.api.upload(&ctx.device_id, &c.run_id, &req) {
            Ok(a) => {
                crate::runlog::write(
                    &c.run_id,
                    "upload",
                    &format!(
                        "Uploaded {} commit(s): CoderHelm answered {}",
                        req.commits.len(),
                        format!("{:?}", a.verdict).to_lowercase()
                    ),
                );
                log::event(
                    "uploaded",
                    &[
                        ("run", &c.run_id),
                        ("verdict", &format!("{:?}", a.verdict).to_lowercase()),
                        ("notes", &a.notes.len().to_string()),
                    ],
                );
                if a.verdict != Verdict::Refused {
                    crate::kept::sent(&c.run_id, &c.brief.repo, worktree, "HEAD");
                    if kind == UploadKind::Final {
                        crate::kept::all_sent(&c.run_id);
                    }
                }
                return Ok(Some(a.verdict));
            }
            Err(e) if shared.handed_over() => return Err(e),
            Err(e) if e.transient() => {
                last = e;
                shared.wait_again(5 * (i + 1));
            }
            Err(e) => return Err(e),
        }
    }
    Err(last)
}

/// Uploads each part's work of a round across several repositories (a
/// final upload each, `UploadRequest::repo`): the count sent. A part the
/// gate refuses refuses the round (`None`).
fn upload_parts(
    ctx: &Ctx,
    c: &Claimed,
    shared: &Shared,
    copies: &[crate::parts::Copy],
    rechecked: &[(String, runner_api::recheck::Recheck)],
    ob: &mut Outbox,
) -> Result<Option<usize>, ApiError> {
    let msg = format!("{}: finish the round", c.brief.ticket_key);
    let mut sent = 0;
    for (repo, base, commits) in crate::parts::work(copies, &msg) {
        let mut req = upload::request(
            c.round,
            shared.epoch.load(Ordering::SeqCst),
            UploadKind::Final,
            &base,
            commits,
        );
        req.repo = repo.clone();
        req.recheck = rechecked
            .iter()
            .find(|(r, _)| *r == repo)
            .map(|(_, x)| x.clone());
        ob.push(
            Summary::Diff {
                hash: req.diff_hash.clone(),
                files: upload::file_count(&req.commits),
            },
            true,
        );
        post_all(ctx, c, shared, ob)?;
        let mut answer = Err(ApiError::Net("not tried".into()));
        for i in 0..4 {
            answer = ctx.api.upload(&ctx.device_id, &c.run_id, &req);
            match &answer {
                Err(e) if e.transient() && !shared.handed_over() => shared.wait_again(5 * (i + 1)),
                _ => break,
            }
        }
        let a = answer?;
        crate::runlog::write(
            &c.run_id,
            "upload",
            &format!(
                "Uploaded {} commit(s) of {repo}: CoderHelm answered {}",
                req.commits.len(),
                format!("{:?}", a.verdict).to_lowercase()
            ),
        );
        if a.verdict == Verdict::Refused {
            log::event("part_refused", &[("run", &c.run_id), ("repo", &repo)]);
            return Ok(None);
        }
        // A part lands only with the round's own upload, and the next round
        // begins it again when that doesn't come.
        if let Some(copy) = copies.iter().find(|p| p.repo == repo) {
            crate::kept::part_sent(&c.run_id, &repo, &copy.worktree);
        }
        sent += 1;
    }
    Ok(Some(sent))
}

fn post_all(ctx: &Ctx, c: &Claimed, shared: &Shared, ob: &mut Outbox) -> Result<(), ApiError> {
    let mut last = Ok(());
    for i in 0..4 {
        last = ob.flush(|p| ctx.api.events(&ctx.device_id, &c.run_id, p));
        match &last {
            Ok(()) => return Ok(()),
            Err(_) if shared.handed_over() => return last,
            Err(e) if e.transient() => shared.wait_again(3 * (i + 1)),
            Err(_) => return last,
        }
    }
    last
}

fn work(ctx: &Ctx, c: &Claimed, shared: &Arc<Shared>) -> End {
    let b = &c.brief;
    // A plan round reads the plan folder's mirror and writes nothing
    // (`crate::plan_space`); everything else is the coding round's.
    let plan_round = b.kind == runner_api::run::RoundKind::Plan;
    // A copy of this run its person took over stays theirs: this round's
    // own goes beside it.
    let Some(folder) = crate::handover::folder_for(&c.run_id) else {
        let e = End::new(Outcome::NotReady, "R-WORKTREE", None);
        finish(ctx, c, shared, &e);
        return e;
    };
    crate::handover::went_on(&c.run_id);
    let run_root = home::work_dir().join(&folder);
    let mut worktree = run_root.clone();
    // A round across several repositories: one copy each under the run's
    // folder, the brief's own in its folder (`crate::parts`).
    let multi = crate::parts::multi(b);
    if multi {
        worktree = crate::parts::own_copy(&run_root, b);
    }
    let part_copies: std::cell::RefCell<Vec<crate::parts::Copy>> =
        std::cell::RefCell::new(Vec::new());
    let run_dir = home::run_dir().join(&c.run_id);
    let siblings: std::cell::RefCell<Option<crate::plan_space::Copying>> =
        std::cell::RefCell::new(None);
    let key = match keystore::buffer_key() {
        Ok(k) => k,
        Err(_) => {
            let e = End::new(Outcome::NotReady, "R-KEYSTORE", None);
            finish(ctx, c, shared, &e);
            return e;
        }
    };
    let mut ob = Outbox::new(
        Buffer::open(&c.run_id, c.round, c.epoch, key),
        c.round,
        c.epoch,
    );

    // The clone and the worktree.
    let cleanup = |worktree: &Path| {
        // A plan's other repositories' worktrees first, then the ticket's.
        if let Some(c) = siblings.take() {
            crate::plan_space::remove_siblings(&c.finish());
        }
        // The worktree goes from the clone it belongs to (the person's or
        // CoderHelm's); the person's clone itself is never removed.
        let owner =
            crate::project::owner_clone(worktree).unwrap_or_else(|| home::clone_dir(&b.repo));
        // A copy whose work is nowhere else stays, with its clone
        // (`kept::let_go`). What was sent is read for that: the round's
        // folder goes after.
        let gone = crate::project::remove_worktree_of(&owner, worktree);
        if gone && !ctx.team.keep_clones {
            crate::copies::drop_clone(&b.repo);
        }
        crate::parts::remove(&part_copies.borrow(), ctx.team.keep_clones);
        if (plan_round || multi) && crate::kept::let_go(&run_root) {
            home::remove(&run_root);
        }
        crate::project::remember_brought(&c.run_id, &[]);
        home::remove_run_files(&c.run_id);
        home::remove(&home::runs_state_dir().join(&c.run_id));
    };
    // The machine is being wiped: nothing of the round stays on it.
    let nothing_stays = || {
        for (copy, _) in crate::copies::with_work(&run_root) {
            crate::copies::set_work(&copy, None);
        }
    };
    if !git::url_ok(&c.clone.url, &b.repo)
        || b.repo.split('/').count() != 2
        || b.repo.contains("..")
    {
        let e = End::new(Outcome::Failed, "R-CLONE-URL", None);
        finish(ctx, c, shared, &e);
        return e;
    }
    let mut starts = std::iter::once(&b.base_sha).chain(b.parts.iter().map(|p| &p.base_sha));
    if !starts.all(|s| runner_api::upload::looks_like_sha(s)) {
        let e = End::new(Outcome::Failed, "R-WORKTREE", None);
        finish(ctx, c, shared, &e);
        return e;
    }
    let pass = match git::Askpass::new(&c.clone.username, &c.clone.token) {
        Ok(p) => p,
        Err(_) => {
            let e = End::new(Outcome::NotReady, "R-DISK", None);
            finish(ctx, c, shared, &e);
            return e;
        }
    };
    // "How this repo runs on your machine": the person's confirmed choices.
    let choice = ctx
        .person
        .projects
        .get(&b.repo)
        .filter(|p| p.confirmed)
        .cloned();
    let mut ready = crate::project::Ready::default();
    ready.used.shell = runner_api::project::ShellChoice::Runner;
    ready.used.copy = runner_api::project::CopyFrom::OwnCopy;
    let theirs: Option<PathBuf> = choice
        .as_ref()
        .filter(|p| !p.clone.is_empty())
        .map(|p| crate::project::unlabel(&p.clone));
    let theirs_ok = theirs
        .as_ref()
        .is_some_and(|t| crate::project::clone_ok(t, &b.repo));
    // A plan round: its folder, and where each repository's worktree goes
    // under the run's own folder.
    let plan_layout = if plan_round {
        let own = theirs.clone().filter(|_| theirs_ok);
        let repos = b
            .plan_prompt
            .as_ref()
            .map(|p| p.repos.clone())
            .unwrap_or_default();
        let clones: Vec<PathBuf> = crate::plan_space::clones_of(&ctx.person.projects)
            .into_iter()
            .filter(|(r, _)| !r.eq_ignore_ascii_case(&b.repo))
            .filter(|(r, _)| repos.is_empty() || repos.iter().any(|x| x.eq_ignore_ascii_case(r)))
            .map(|(_, p)| p)
            .collect();
        let (picked, note) =
            crate::plan_space::choose(&ctx.person.plan_folder, own.as_deref(), &run_root, &clones);
        if let Some(n) = note {
            crate::runlog::write(&c.run_id, "plan", &n);
            ready.used.notes.push(n);
        }
        let l = crate::plan_space::layout(&picked, own.as_deref(), &clones, &run_root);
        worktree = l.ticket.clone();
        Some(l)
    } else {
        None
    };
    if let (Some(p), Some(t)) = (&choice, &theirs) {
        if !theirs_ok {
            // Said as it is: a clone macOS keeps from a background item is
            // not "gone".
            let note = match crate::project::clone_state(t, &b.repo) {
                crate::project::CloneState::Unreadable(why) => format!(
                    "CoderHelm couldn't read your clone at {}: {why}. This run used CoderHelm's own copy.",
                    p.clone
                ),
                _ => format!(
                    "Your clone at {} wasn't there or points at another repo now; this run used CoderHelm's own copy.",
                    p.clone
                ),
            };
            ready.used.notes.push(note);
        }
        if let (Some(folder), true) = (crate::project::privacy_folder_of(t), theirs_ok) {
            ready.used.notes.push(format!(
                "Your clone is in {folder}: macOS may ask to let CoderHelm read it, and the run waits until someone answers."
            ));
        }
        // The person's shell, in their clone's folder (where direnv and
        // mise trust it), before anything runs.
        if p.shell == runner_api::project::ShellChoice::Login && theirs_ok {
            crate::runs::preparing(&c.run_id, "Reading your shell's setup");
            let dir = Some(t.join(&p.workdir))
                .filter(|d| !p.workdir.is_empty() && d.is_dir())
                .unwrap_or_else(|| t.clone());
            match crate::project::capture(&dir, Some(t)) {
                Ok((env, _)) => {
                    ready.used.shell = runner_api::project::ShellChoice::Login;
                    ready.used.managers =
                        runner_api::project::managers_in(&runner_api::project::toolchain_env(&env));
                    ready.env = runner_api::project::toolchain_env(&env);
                    ready.full_env = env;
                }
                Err(why) => {
                    ready.used.shell_note = format!("{why} This run used the runner's PATH.");
                }
            }
        }
    }
    let mut from_clone = false;
    let mut stalled = false;
    if let (Some(p), Some(t), true) = (&choice, &theirs, theirs_ok) {
        // A plan always reads a worktree of the person's clone: it is
        // theirs to read, at the run's base.
        if p.copy == runner_api::project::CopyFrom::YourClone || plan_round {
            crate::runs::preparing(
                &c.run_id,
                "Getting the newest code and making this run's copy",
            );
            match crate::project::worktree_from_clone(
                t,
                &worktree,
                &c.clone.url,
                &pass,
                &b.base_sha,
                &ready.full_env,
                plan_round,
            ) {
                Ok(()) => {
                    from_clone = true;
                    ready.clone = t.clone();
                    ready.used.copy = runner_api::project::CopyFrom::YourClone;
                    ready.used.clone = p.clone.clone();
                    ready.git_dirs = crate::project::worktree_git_dirs(&worktree);
                }
                // The same silence would meet a second try.
                Err(why) if why == git::STALLED => stalled = true,
                Err(why) => ready
                    .used
                    .notes
                    .push(format!("{why} This run used CoderHelm's own copy.")),
            }
        }
    }
    if !from_clone && !stalled {
        crate::runs::preparing(&c.run_id, "Getting the code from GitHub");
    }
    let mut clone = Err(git::GitError { class: "failed" });
    for i in 0..3 {
        if from_clone {
            clone = Ok(ready.clone.clone());
            break;
        }
        if stalled {
            clone = Err(git::GitError { class: "stalled" });
            break;
        }
        clone = git::ensure_clone(&b.repo, &c.clone.url, &pass, &b.base_sha);
        match &clone {
            Err(e) if e.class == "network" => std::thread::sleep(Duration::from_secs(5 * (i + 1))),
            _ => break,
        }
    }
    // A conflict round's base: the commit it brings in.
    let merge = b
        .fix
        .as_ref()
        .and_then(|f| f.merge.clone())
        .filter(|_| b.kind == runner_api::run::RoundKind::Conflict);
    if let (Some(m), Ok(dir)) = (&merge, &clone) {
        if let Err(e) = git::fetch_commit(dir, &c.clone.url, &pass, &m.base_sha) {
            clone = Err(e);
        }
    }
    // The code a round that only checks starts from.
    if let (Some(k), Ok(dir)) = (&b.check_only, &clone) {
        if let Err(e) = git::fetch_commit(dir, &c.clone.url, &pass, &k.commit) {
            clone = Err(e);
        }
    }
    // The work CoderHelm has of this round, while GitHub can still be asked.
    let mut before = None;
    if let (Some(_), Ok(dir)) = (&c.sent, &clone) {
        match sent_before(ctx, c, shared, dir, &pass) {
            Some(w) => before = Some(w),
            None => {
                home::remove(&pass.script);
                let e = End::new(Outcome::NotReady, runner_api::goes_on::NOT_GOT, None);
                cleanup(&worktree);
                finish(ctx, c, shared, &e);
                return e;
            }
        }
    }
    // Where the default branch is, asked of GitHub here: what runs outside
    // Claude's sandbox takes its files from there (`crate::mainline`).
    let begin = match &clone {
        Ok(_) if !plan_round && choice.is_some() => {
            crate::mainline::Start::find(&b.repo, &c.clone.url, &pass, &b.base_sha)
        }
        _ => crate::mainline::Start {
            base: b.base_sha.clone(),
            main: None,
            origin: None,
        },
    };
    home::remove(&pass.script);
    let clone = match clone {
        Ok(d) => d,
        Err(err) => {
            let mut e = End::new(Outcome::NotReady, "R-CLONE-FAILED", None);
            if err.class == "clone_403" || err.class == "clone_404" {
                e.code = "R-CLONE-403";
                e.readiness = Some(Readiness::RepoNoAccess);
            }
            if err.class == "stalled" {
                crate::runlog::write(&c.run_id, "guard", git::STALLED);
            }
            log::event("clone_failed", &[("run", &c.run_id), ("class", err.class)]);
            finish(ctx, c, shared, &e);
            return e;
        }
    };
    let branch = format!("coderhelm/{folder}");
    if !from_clone {
        crate::runs::preparing(&c.run_id, "Making this run's copy");
    }
    if !from_clone && git::add_worktree(&clone, &worktree, &branch, &b.base_sha).is_err() {
        let e = End::new(Outcome::Failed, "R-WORKTREE", None);
        finish(ctx, c, shared, &e);
        return e;
    }
    if let Some(m) = &merge {
        if crate::conflict::start(&worktree, m).is_err() {
            cleanup(&worktree);
            let e = End::new(Outcome::Failed, "R-WORKTREE", None);
            finish(ctx, c, shared, &e);
            return e;
        }
        crate::runlog::write(
            &c.run_id,
            "start",
            &format!(
                "Brought {} in: {} to settle",
                b.base_branch,
                m.files.join(", ")
            ),
        );
    }
    if let Some(k) = &b.check_only {
        if git::out(&worktree, &["reset", "--hard", &k.commit]).is_err() {
            cleanup(&worktree);
            let e = End::new(Outcome::Failed, "R-WORKTREE", None);
            finish(ctx, c, shared, &e);
            return e;
        }
        crate::runlog::write(
            &c.run_id,
            "start",
            "Checking the code that lands: some of this machine's changes were left out",
        );
    }
    // The other repositories' copies, beside it.
    if multi {
        crate::runs::preparing(&c.run_id, "Getting the other repositories' code");
        match crate::parts::make(c, &run_root) {
            Ok(v) => {
                crate::runlog::write(
                    &c.run_id,
                    "start",
                    &format!("One copy per repository: {}", b.repos().join(", ")),
                );
                *part_copies.borrow_mut() = v;
            }
            Err(code) => {
                cleanup(&worktree);
                let e = End::new(
                    if code == "R-CLONE-FAILED" {
                        Outcome::NotReady
                    } else {
                        Outcome::Failed
                    },
                    code,
                    None,
                );
                log::event("parts_failed", &[("run", &c.run_id), ("code", code)]);
                finish(ctx, c, shared, &e);
                return e;
            }
        }
    }
    // A plan's other repositories, each in its own worktree beside it:
    // copied while Claude starts on the ticket's own.
    let others = plan_layout.as_ref().map_or(0, |l| l.siblings.len());
    if let Some(l) = plan_layout.as_ref().filter(|_| others > 0) {
        let run_id = c.run_id.clone();
        let copying = crate::plan_space::Copying::start(l.clone(), move |made| {
            let missed: Vec<String> = made
                .iter()
                .filter(|(_, _, m)| *m == crate::plan_space::Made::Not)
                .map(|(c, _, _)| crate::project::label(c))
                .collect();
            let here = match made.len() - missed.len() {
                0 => String::new(),
                1 => "The code of 1 other repository is here to read too.".into(),
                n => format!("The code of {n} other repositories is here to read too."),
            };
            let missed = if missed.is_empty() {
                String::new()
            } else {
                format!(
                    "Not read in this plan (no commit to read): {}",
                    missed.join(", ")
                )
            };
            for t in [here, missed].iter().filter(|t| !t.is_empty()) {
                crate::runlog::write(&run_id, "plan", t);
            }
        });
        siblings.replace(Some(copying));
    }
    // "Continue from my current work": the person's snapshot, when they
    // asked for this ticket to start from it here.
    if plan_round || b.check_only.is_some() || before.is_some() {
        // A plan reads the main line, never anyone's current work; checks
        // read the code that lands. And this round has work already.
    } else if let Some(n) = crate::handover::apply_from_here(&b.ticket_key, &worktree) {
        crate::runlog::write(
            &c.run_id,
            "start",
            &format!("Started from your current work ({n} files)"),
        );
    }

    // The profile, written fresh.
    let mut limits = b.limits.clone();
    if multi {
        limits.commands = crate::parts::commands(b);
    }
    if plan_round {
        // A plan runs no repository commands.
        limits.commands.clear();
    }
    // What can't be a rule is taken out here, and the person hears of it. Its
    // full text is only in the run's own log, which stays on this machine.
    let (mut left_out, mut own_left_out) = (Vec::new(), Vec::new());
    let said_here = |cmd: &str, why: &str| {
        let text = format!("Left out of this run's checks: {cmd} ({why})");
        crate::runlog::write(&c.run_id, "guard", &text);
    };
    limits
        .commands
        .retain(|cmd| match profile::hard_denied(cmd) {
            None => true,
            Some(why) => {
                said_here(cmd, why);
                left_out.push((cmd.clone(), why));
                false
            }
        });
    for a in ctx
        .allowed
        .iter()
        .filter(|a| a.on && a.repo == b.repo && !plan_round)
    {
        let shape = a.shape.trim_end_matches(" *");
        match profile::hard_denied(shape) {
            None => limits.commands.push(shape.to_string()),
            // Never dropped without a word. The runner's log can go into a
            // problem report, so the command isn't in it.
            Some(why) => {
                log::event(
                    "allowed_command_dropped",
                    &[("run", &c.run_id), ("why", why)],
                );
                said_here(shape, why);
                own_left_out.push(why);
            }
        }
    }
    if let Some(note) = left_out_note(&left_out, &own_left_out) {
        // Before the others: only so many are taken.
        ready.used.notes.insert(0, note);
    }
    if let (Some(p), false) = (&choice, plan_round) {
        ready.used.base = b.base_sha.chars().take(12).collect();
        // Submodules, LFS and encrypted files, with the person's git.
        let env_for_git = if ready.full_env.is_empty() {
            profile::claude_env(&ctx.cfg)
        } else {
            ready.full_env.clone()
        };
        if begin.sources_kept(&worktree) {
            if crate::mainline::has_sources(&worktree) {
                crate::runs::preparing(&c.run_id, "Getting submodules and large files");
            }
            let (fetched, notes) =
                crate::project::fetch_extras(&worktree, from_clone, &env_for_git);
            ready.used.fetched = fetched;
            ready.used.notes.extend(notes);
        } else if crate::mainline::has_sources(&worktree) {
            ready.used.notes.push("Submodules and LFS files weren't fetched: where they come from isn't the same as on the default branch.".into());
        }
        // The local files, from the person's clone.
        if let (Some(t), true) = (&theirs, theirs_ok) {
            if !p.files.is_empty() {
                let (brought, missing) = crate::project::bring(t, &worktree, &p.files);
                ready.brought = brought;
                ready.used.files = ready.brought.clone();
                ready.used.files_missing = missing;
                crate::project::remember_brought(&c.run_id, &ready.brought);
            }
        }
        if !p.workdir.is_empty() && worktree.join(&p.workdir).is_dir() {
            ready.workdir = Some(worktree.join(&p.workdir));
            ready.used.workdir = p.workdir.clone();
        }
        // A free port, so the run's server never meets the person's.
        if !p.port_var.is_empty() {
            if let Some(port) = crate::project::free_port() {
                ready.used.port_var = p.port_var.clone();
                ready.used.port = port;
                ready.env.push((p.port_var.clone(), port.to_string()));
            }
        }
    }
    // The run's local files (the ones brought along included) and
    // environment (the person's whole shell, when the round uses it),
    // before anything runs in the copy, setup included: every value that
    // could be a secret is held back from all the runner sends while the
    // round lasts, and a production-looking setting stops the round here
    // (`secrets`, `prodguard`).
    let claude_env = profile::claude_env(&ctx.cfg);
    // "Use my MCP servers": the person's own servers on for this repo here,
    // written to the run's own file. Their settings' values join the
    // round's held secrets and its production check below.
    let mine = {
        let mut clones: Vec<(String, PathBuf)> = Vec::new();
        if let (Some(t), true) = (&theirs, theirs_ok) {
            clones.push((b.repo.clone(), t.clone()));
        }
        for c in crate::own_mcp::known_clones(&ctx.person.projects) {
            if c.0.eq_ignore_ascii_case(&b.repo) && !clones.contains(&c) {
                clones.push(c);
            }
        }
        let full = ready.full_env.clone();
        let env = move |k: &str| {
            full.iter()
                .find(|(n, _)| n == k)
                .map(|(_, v)| v.clone())
                .or_else(|| std::env::var(k).ok())
        };
        // The Claude account's connectors, when the team allows the
        // person's own servers at all (listing them starts Claude Code).
        let account = if ctx.team.own_mcp.on {
            crate::runs::preparing(&c.run_id, "Checking your Claude connectors");
            crate::own_mcp::connectors_for_run()
        } else {
            Some(Vec::new())
        };
        let runs_claude = crate::home::PersonClaude::in_dir(&crate::home::claude_dir());
        crate::own_mcp::for_run(&crate::own_mcp::RunInput {
            run_dir: &run_dir,
            repo: &b.repo,
            clones,
            tree: &worktree,
            choices: &ctx.person.mcp,
            always: &ctx.person.allowed_tools,
            owners_ticket: c.owners_ticket,
            owner_answers: ctx.person.owner_answers,
            policy: &ctx.team.own_mcp,
            safe: &ctx.cfg.safe_env,
            env: &env,
            connectors: account.as_deref(),
            apart: (!begin.on_main()).then_some(worktree.as_path()),
            runs_claude: Some(&runs_claude),
        })
    };
    let mut pairs = crate::secrets::collect(
        &worktree,
        &crate::project::guarded_env(&claude_env, &ready.full_env),
    );
    pairs.extend(mine.pairs.iter().cloned());
    let _held = crate::secrets::Held::new(&c.run_id, pairs.clone());
    let risks = crate::prodguard::risks(&pairs, &b.repo, &ctx.cfg.safe_env);
    if let Some(first) = risks.first() {
        for r in &risks {
            crate::runlog::write(
                &c.run_id,
                "guard",
                &format!(
                    "Stopped before starting: {}. If it is safe, run: coderhelm safe {} {}",
                    r.said(),
                    b.repo,
                    r.name
                ),
            );
        }
        log::event(
            "production_settings",
            &[("run", &c.run_id), ("count", &risks.len().to_string())],
        );
        let _ = crate::notify::show(
            &format!("{}: stopped before it started", b.ticket_key),
            &format!(
                "{} looks like production. If it is safe for runs, run: coderhelm safe {} {}",
                first.name, b.repo, first.name
            ),
            "",
        );
        cleanup(&worktree);
        let e = End::new(Outcome::NotReady, "R-PRODUCTION-ENV", None);
        finish(ctx, c, shared, &e);
        return e;
    }
    let mut again: Option<crate::again::Again> = None;
    if let (Some(p), false) = (&choice, plan_round) {
        let env_for_git = if ready.full_env.is_empty() {
            profile::claude_env(&ctx.cfg)
        } else {
            ready.full_env.clone()
        };
        // Setup: the confirmed command, only when it is also allowed for
        // this repo here; as the person, outside Claude's sandbox.
        if !p.setup.is_empty() {
            let allowed: Vec<String> = limits.commands.clone();
            let not_run = |note: &str| runner_api::project::SetupRun {
                command: p.setup.clone(),
                ok: false,
                seconds: 0,
                note: note.into(),
            };
            let run = if !crate::project::Ready::may_run_setup(&p.setup, &allowed) {
                not_run("it isn't one of the commands allowed for this repo here yet")
            } else {
                crate::runs::update(&c.run_id, |e| e.state = "setting up".into());
                crate::runs::preparing(&c.run_id, &format!("Running your setup: {}", p.setup));
                let mut env = env_for_git.clone();
                env.retain(|(k, _)| !ready.env.iter().any(|(n, _)| n == k));
                env.extend(ready.env.iter().cloned());
                let extras = || {
                    if !begin.on_main() && begin.sources_kept(&worktree) {
                        crate::project::fetch_extras(&worktree, from_clone, &env_for_git);
                    }
                };
                let fresh = crate::mainline::fresh_dir(&c.run_id);
                let done = begin.prepare(&clone, &worktree, &fresh, || {
                    extras();
                    crate::project::run_setup(&c.run_id, &worktree, &p.setup, &env)
                });
                let changed = begin.changed(&worktree, &p.setup);
                if !begin.on_main() {
                    // For what this work adds, when Claude's sandbox can't.
                    ready.again = true;
                    again = Some(crate::again::Again {
                        run_id: c.run_id.clone(),
                        clone: clone.clone(),
                        copy: worktree.clone(),
                        origin: begin.origin.clone(),
                        base: b.base_sha.clone(),
                        command: p.setup.clone(),
                        env,
                        files: theirs
                            .clone()
                            .filter(|_| theirs_ok)
                            .map(|t| (t, ready.brought.clone())),
                        changed: changed.clone(),
                        sources: begin.sources_kept(&worktree),
                        scratch: home::work_dir().join(".scratch").join(&c.run_id),
                        done: Mutex::new(None),
                    });
                }
                match done {
                    Ok(Some(r)) => {
                        extras();
                        if !begin.on_main() {
                            let files = crate::again::listed(&(changed.0.clone(), 0), 120);
                            ready.used.notes.push(if files.is_empty() {
                                "Setup ran with the default branch's files. This work changes nothing about what is installed.".into()
                            } else {
                                format!("Setup ran with the default branch's files. This work changes {files}, so Claude installs what's missing in its sandbox.")
                            });
                            ready.to_install = files;
                        }
                        r
                    }
                    Ok(None) => not_run(
                        "not run: the runner couldn't check which files are the default branch's",
                    ),
                    Err(_) => {
                        cleanup(&worktree);
                        let e = End::new(Outcome::Failed, "R-WORKTREE", None);
                        finish(ctx, c, shared, &e);
                        return e;
                    }
                }
            };
            ready.used.setup = Some(run);
        }
    }
    // Only now: what runs above, outside Claude's sandbox, never runs files a
    // machine's Claude wrote.
    if let Some(w) = &before {
        use crate::goes_on::{put, Put};
        let put = put(
            &worktree,
            &w.base_sha,
            &b.base_sha,
            &w.commits,
            &home::state_dir(),
        );
        let e = match put {
            Ok(Put::There(n)) => {
                crate::kept::sent(&c.run_id, &b.repo, &worktree, "HEAD");
                let commits = if n == 1 { "commit" } else { "commits" };
                crate::runlog::write(
                    &c.run_id,
                    "start",
                    &format!("Going on from the work sent before ({n} {commits})"),
                );
                None
            }
            Ok(Put::Clashes) => {
                crate::runlog::write(
                    &c.run_id,
                    "guard",
                    "The work sent before changes the same lines as newer commits. CoderHelm keeps it.",
                );
                Some(End::new(
                    Outcome::NotReady,
                    runner_api::goes_on::CLASHES,
                    None,
                ))
            }
            Err(err) => {
                log::event("sent_not_put", &[("run", &c.run_id), ("class", err.class)]);
                Some(End::new(
                    Outcome::NotReady,
                    runner_api::goes_on::NOT_GOT,
                    None,
                ))
            }
        };
        if let Some(e) = e {
            cleanup(&worktree);
            finish(ctx, c, shared, &e);
            return e;
        }
    }
    // The run page says where the round works from the start.
    ready.used.notes.truncate(10);
    ob.push(
        Summary::Project {
            used: Box::new(ready.used.clone()),
        },
        true,
    );
    let prof = profile::RunProfile {
        // A plan's working folder is the mirror's root.
        // A round across several repositories works from the run's
        // folder, which holds every copy.
        worktree: plan_layout
            .as_ref()
            .map(|l| l.root.clone())
            .unwrap_or_else(|| {
                if multi {
                    run_root.clone()
                } else {
                    worktree.clone()
                }
            }),
        root: home::root(),
        user_home: home::user_home(),
        limits,
        keep_sessions: ctx.team.keep_sessions,
    };
    // Local services, when the team and the person allow them here.
    let services = if plan_round {
        None
    } else {
        services_for(ctx, c, &worktree, &run_dir)
    };
    // "Use my setup": the person's picks for this repository on this
    // machine, mirrored into the run's own files (never an overlay).
    let own_pick = if plan_round {
        Default::default()
    } else {
        // A repository with nothing saved uses the person's own skills,
        // helper agents and CLAUDE.md, but what they turned off.
        let saved = ctx
            .person
            .setup
            .iter()
            .find(|(r, _)| r.eq_ignore_ascii_case(&b.repo))
            .map(|(_, p)| p.clone());
        let mut p = match (saved, &ctx.person.setup_off) {
            (Some(p), Some(off)) if p.adds => p.joined(&setup::default_pick(off)),
            (Some(p), _) => p,
            (None, Some(off)) => setup::default_pick(off),
            (None, None) => Default::default(),
        };
        p.mcp.clear();
        p
    };
    let own = if own_pick.is_empty() {
        setup::Mirrored::default()
    } else {
        let (run_allow, _) = profile::command_rules(&prof.limits.commands);
        let models: Vec<String> = std::iter::once(&prof.limits.model)
            .chain(&prof.limits.fallback_models)
            .filter(|m| !m.is_empty())
            .cloned()
            .collect();
        setup::mirror(
            &run_dir,
            &b.repo,
            &own_pick,
            &ctx.team.own_setup,
            &run_allow,
            &models,
        )
    };
    // Where package managers keep what the session downloads.
    let caches = match &again {
        None => None,
        Some(a) => match profile::caches(&a.scratch) {
            Ok(dir) => Some(dir),
            Err(_) => {
                cleanup(&worktree);
                let e = End::new(Outcome::NotReady, "R-DISK", None);
                finish(ctx, c, shared, &e);
                return e;
            }
        },
    };
    let run_settings = if plan_round {
        profile::with_asks(prof.plan_settings(), &[])
    } else {
        let mut s = match &services {
            Some(_) => crate::services::with_local_binding(prof.settings()),
            None => prof.settings(),
        };
        if !own_pick.is_empty() {
            own.apply(&mut s);
        }
        mine.apply(&mut s);
        crate::project::apply_settings(&mut s, &worktree, &ready);
        if let Some(dir) = &caches {
            profile::with_caches(&mut s, dir);
        }
        // Permission asks: what the rules don't settle is put to the
        // person, with their own hosts for this repository allowed.
        let removed: Vec<String> = ctx
            .person
            .removed_commands
            .iter()
            .filter(|c| c.repo.eq_ignore_ascii_case(&b.repo))
            .map(|c| c.shape.clone())
            .collect();
        profile::with_removed(profile::with_asks(s, &asks_domains(ctx, &b.repo)), &removed)
    };
    let nonce = hex::encode(rand::random::<[u8; 16]>());
    let settings_file = run_dir.join("settings.json");
    let mcp_file = run_dir.join("mcp.json");
    let wrote = home::private_dir(&run_dir).is_ok()
        && home::write_private(&settings_file, run_settings.to_string().as_bytes()).is_ok()
        && home::write_private(
            &mcp_file,
            prof.mcp_config(
                &ctx.runner_bin,
                &c.run_id,
                &nonce,
                &mcp::socket_path(&c.run_id),
            )
            .to_string()
            .as_bytes(),
        )
        .is_ok()
        && home::write_private(
            &home::claude_dir().join("settings.json"),
            profile::base_user_settings(&home::root(), &home::user_home())
                .to_string()
                .as_bytes(),
        )
        .is_ok();
    if !wrote {
        cleanup(&worktree);
        let e = End::new(Outcome::NotReady, "R-DISK", None);
        finish(ctx, c, shared, &e);
        return e;
    }

    // The person's own dev database, when the team and the person allow
    // it for this round.
    let my_db = b
        .my_db
        .clone()
        .map(|rules| Arc::new(crate::mydb::MyDb::new(rules, &c.run_id)));
    // The runner's own tools for the round: the CI reproduction (a CI fix
    // round with a repro brief) and the round's commands, run by the
    // runner in its sandbox and recorded as evidence.
    let scratch = home::work_dir().join(".scratch").join(&c.run_id);
    let local = if plan_round {
        None
    } else {
        local_tools(b, &prof.limits.commands, &worktree, &scratch)
    };
    if let Some(l) = &local {
        let mut l = l.lock().unwrap_or_else(|e| e.into_inner());
        l.extra_env = ready.env.clone();
        l.extra_env.extend(crate::project::git_env(false));
        l.extra_write = ready.git_dirs.clone();
        l.check_dir = ready.workdir.clone();
    }
    if let (Some(l), Some(svc)) = (&local, &services) {
        l.lock().unwrap_or_else(|e| e.into_inner()).services = Some(svc.clone());
    }

    // Who asks the person what the rules don't settle (`crate::asks`).
    let asker = Arc::new(crate::asks::Asker::new(
        ctx.api.clone(),
        &ctx.device_id,
        &c.run_id,
        c.round,
        shared.clone(),
    ));
    let refused_seen = Mutex::new(Vec::<String>::new());

    // The MCP bridge.
    let (seen_tx, seen_rx) = mpsc::channel();
    let bridge = mcp::serve(
        &mcp::socket_path(&c.run_id),
        mcp::Bridge {
            nonce,
            token: shared.token.clone(),
            api: ctx.api.clone(),
            seen: seen_tx,
            services: services.clone(),
            my_db: my_db.clone(),
            local: local.clone(),
            asker: Some(asker.clone()),
            again: again.map(Arc::new),
            plan: plan_round,
        },
    );
    if bridge.is_err() {
        cleanup(&worktree);
        let e = End::new(Outcome::Failed, "R-MCP-SOCKET", None);
        finish(ctx, c, shared, &e);
        return e;
    }

    // Claude.
    let Some(bin) = claude::bin() else {
        cleanup(&worktree);
        let mut e = End::new(Outcome::NotReady, "R-CLAUDE-MISSING", None);
        e.readiness = Some(Readiness::ClaudeMissing);
        finish(ctx, c, shared, &e);
        return e;
    };
    crate::runs::preparing(&c.run_id, "Starting Claude");
    // Which program that is, asked away from the copy.
    let path = ready
        .env
        .iter()
        .chain(&claude_env)
        .find(|(k, _)| k == "PATH");
    let path = path.map(|(_, v)| v.clone()).unwrap_or_default();
    let Some(program) = claude::program(&bin, &path) else {
        crate::runlog::write(
            &c.run_id,
            "start",
            "Your version manager didn't say which claude it starts. Nothing ran.",
        );
        cleanup(&worktree);
        let mut e = End::new(Outcome::NotReady, "R-CLAUDE-MISSING", None);
        e.readiness = Some(Readiness::ClaudeMissing);
        finish(ctx, c, shared, &e);
        return e;
    };
    let claude_version = claude::version(&bin).unwrap_or_default();
    // Toolchains the person allowed the runner to install, before Claude
    // starts (outside Claude's sandbox, run by the runner).
    let toolchains_installed = own.toolchain_install && setup::mise_install(&worktree, &ctx.cfg);
    // The models to try: the one asked, its fall backs, then the plan's
    // own default (`crate::models`).
    let ladder = crate::models::ladder(&b.limits.model, &b.limits.fallback_models);
    let asked_model = b.limits.model.trim().to_string();
    let mut rung = 0usize;
    let cwd = prof.worktree.clone();
    let prompt_text = if plan_round {
        let ticket = plan_layout
            .as_ref()
            .and_then(|l| l.ticket.strip_prefix(&l.root).ok())
            .map(|r| r.to_string_lossy().to_string())
            .filter(|r| !r.is_empty())
            .unwrap_or_else(|| ".".into());
        let label = plan_layout
            .as_ref()
            .map(|l| l.label.clone())
            .unwrap_or_default();
        let mut text = prompt::build_plan(b, &label, &ticket);
        if others > 0 {
            text.push_str("\nThe other repositories are copied in while you start. One that isn't in the folder yet may come in the next minutes: begin with the ticket's repository and look again when you need it.\n");
        }
        text
    } else {
        let mut text = prompt::build(b) + &own.prompt_tail(&b.team_rules);
        if choice.is_some() {
            text.push_str(&ready.prompt_tail());
        }
        if before.is_some() {
            text.push_str(crate::goes_on::PROMPT);
        }
        text
    };
    type Input = Arc<Mutex<Option<std::process::ChildStdin>>>;
    type Started = (Child, mpsc::Receiver<String>, Arc<Mutex<String>>, Input);
    let start = |model: &str| -> Option<Started> {
        let mut p = prof.clone();
        p.limits.model = model.to_string();
        let args = if plan_round {
            profile::plan_args(p.args(&settings_file, &mcp_file, prompt::PLAN_LINE))
        } else {
            // The Claude account's connectors need the round without
            // `--strict-mcp-config` (`own_mcp::ForRun::claude_args`).
            mine.claude_args(profile::ask_args(p.args(
                &settings_file,
                &mcp_file,
                prompt::PROMPT_LINE,
            )))
        };
        // Stream-json input: the prompt is the first turn and stdin stays
        // open for what people tell the run while it works (`steer_io`).
        let (args, line) = crate::steer_io::args(args);
        let mut cmd = if b.check_only.is_some() {
            // The work is written: no coding session, only what follows
            // one. A shell that ends at once stands in for it.
            let mut sh = Command::new("/bin/sh");
            sh.args(["-c", ":"]);
            sh
        } else {
            let mut claude = Command::new(&program[0]);
            claude.args(&program[1..]).args(args);
            if !plan_round {
                let (args, out) = mine.args_now(&cwd);
                for (name, why) in out {
                    crate::runlog::write(&c.run_id, "mcp", &format!("{name} was left out: {why}"));
                }
                claude.args(own.args()).args(args);
            }
            claude
        };
        cmd.current_dir(&cwd)
            .env_clear()
            .envs(claude_env.clone())
            .envs(ready.env.iter().cloned())
            .envs(caches.iter().flat_map(|d| profile::cache_env(d)))
            .envs(crate::project::git_env(true))
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .process_group(0);
        crate::awake::lower_priority(&mut cmd, ctx.person.low_priority);
        let mut child = cmd.spawn().ok()?;
        let input: Input = Arc::new(Mutex::new(None));
        if let Some(mut stdin) = child.stdin.take() {
            let first = runner_api::steer::prompt_line(&if line.is_empty() {
                prompt_text.clone()
            } else {
                format!("{line}\n\n{prompt_text}")
            });
            let keep = input.clone();
            // Held while the prompt is written, so a message waits behind it.
            let mut slot = keep.lock().unwrap_or_else(|e| e.into_inner());
            let wrote = stdin
                .write_all(first.as_bytes())
                .and_then(|_| stdin.write_all(b"\n"))
                .and_then(|_| stdin.flush());
            if wrote.is_ok() {
                *slot = Some(stdin);
            }
        }
        let (line_tx, line_rx) = mpsc::channel::<String>();
        if let Some(out) = child.stdout.take() {
            std::thread::spawn(move || {
                for line in BufReader::new(out).lines() {
                    let Ok(l) = line else { break };
                    if line_tx.send(l).is_err() {
                        break;
                    }
                }
            });
        }
        // Only the first 4 KB of stderr, in memory, to tell a sandbox or
        // sign-in failure apart.
        let stderr_buf = Arc::new(Mutex::new(String::new()));
        if let Some(mut err) = child.stderr.take() {
            let buf = stderr_buf.clone();
            std::thread::spawn(move || {
                let mut chunk = [0u8; 1024];
                while let Ok(n) = err.read(&mut chunk) {
                    if n == 0 {
                        break;
                    }
                    let mut b = buf.lock().unwrap_or_else(|e| e.into_inner());
                    if b.len() < 4096 {
                        b.push_str(&String::from_utf8_lossy(&chunk[..n]));
                    }
                }
            });
        }
        Some((child, line_rx, stderr_buf, input))
    };
    // A plan round writes nothing in its copies.
    if !plan_round {
        let parts = part_copies.borrow();
        let parts = parts.iter();
        let parts = parts.map(|p| (p.repo.as_str(), p.worktree.as_path(), p.base_sha.as_str()));
        let own = (b.repo.as_str(), worktree.as_path(), b.base_sha.as_str());
        let copies: Vec<_> = std::iter::once(own).chain(parts).collect();
        if !crate::kept::begins(&c.run_id, &b.ticket_key, &copies) {
            cleanup(&worktree);
            let e = End::new(Outcome::NotReady, "R-DISK", None);
            finish(ctx, c, shared, &e);
            return e;
        }
    }
    let Some((mut child, mut line_rx, mut stderr_buf, mut input)) = start(&ladder[rung]) else {
        cleanup(&worktree);
        let mut e = End::new(Outcome::NotReady, "R-CLAUDE-MISSING", None);
        e.readiness = Some(Readiness::ClaudeMissing);
        finish(ctx, c, shared, &e);
        return e;
    };
    shared.alive.store(true, Ordering::SeqCst);
    let mut journal = Journal {
        run_id: c.run_id.clone(),
        round: c.round,
        epoch: c.epoch,
        repo: b.repo.clone(),
        worktree: worktree.to_string_lossy().into(),
        session_id: String::new(),
        pgid: child.id() as i32,
        base_sha: b.base_sha.clone(),
        ticket_key: b.ticket_key.clone(),
        written: 0,
        interrupted: false,
        pending: None,
        parts: part_copies
            .borrow()
            .iter()
            .map(|p| PartCopy {
                repo: p.repo.clone(),
                worktree: p.worktree.to_string_lossy().into(),
                base_sha: p.base_sha.clone(),
            })
            .collect(),
    };
    write_journal(&journal);

    let mut parser = stream::Parser::new(&cwd, &home::user_home());
    let mut own_usage = setup::Usage::of(own.plugin_dir.as_deref());
    // What `coderhelm watch` shows of the round, as it goes.
    let mut live = crate::runs::Live::default();
    let started = Instant::now();
    let mut last_progress = Instant::now();
    let wall = Duration::from_secs(u64::from(b.limits.wall_minutes.max(1)) * 60);
    let stall = Duration::from_secs(u64::from(b.limits.stall_minutes.max(1)) * 60);
    let mut asked = false;
    let mut asked_at: Option<Instant> = None;
    let mut stopped: Option<End> = None;
    let mut eof = false;
    // Permission asks waiting on the person, and a setup they said yes to:
    // the stall timer waits too.
    let mut waits = crate::asks::Waits::default();
    let mut checkpoints = crate::checkpoint::Clock::new(Instant::now());
    let mut disk_checked = Instant::now();
    // The turns sent to the session: the prompt, then people's messages.
    let mut turns = crate::steer_io::Turns::default();
    turns.prompt();
    // Time the session waited for the person after an interrupt: none of it
    // counts against the round's limits.
    let mut waited = Duration::ZERO;
    let mut waits_since: Option<Instant> = None;
    let mut interrupt_sent: Option<Instant> = None;
    // How the last turn ended, while something sent wasn't echoed yet.
    let mut turn_end = None;
    // Taken over while the copy was set up: the loop below ends it.
    shared.handed_over();
    crate::orders::clear(&c.run_id);

    loop {
        let minutes = (started.elapsed().as_secs() / 60) as u32;
        match line_rx.recv_timeout(Duration::from_millis(200)) {
            Ok(line) => {
                match turns.on_line(&line) {
                    crate::steer_io::Heard::Close => {
                        // The turn ended with nothing sent waiting: the
                        // session ends as a one-shot run does.
                        input.lock().unwrap_or_else(|e| e.into_inner()).take();
                    }
                    crate::steer_io::Heard::Read(read) => {
                        steer_post(
                            ctx,
                            c,
                            &runner_api::steer::Taken {
                                round: c.round,
                                epoch: c.epoch,
                                read,
                                ..Default::default()
                            },
                        );
                    }
                    crate::steer_io::Heard::Reply(ids, reply, read) => {
                        crate::runlog::write(&c.run_id, "reply", &reply);
                        steer_post(
                            ctx,
                            c,
                            &runner_api::steer::Taken {
                                round: c.round,
                                epoch: c.epoch,
                                replied: ids,
                                reply,
                                read,
                                ..Default::default()
                            },
                        );
                    }
                    crate::steer_io::Heard::Interrupted => {
                        waits_since = Some(Instant::now());
                        waits = Default::default();
                        shared.interrupted.store(true, Ordering::SeqCst);
                        journal.interrupted = true;
                        write_journal(&journal);
                        // The work so far is sent before anything else.
                        shared.checkpoint_now.store(true, Ordering::SeqCst);
                        crate::runs::update(&c.run_id, |e| {
                            e.state = "interrupted".into();
                            e.action.clear();
                        });
                        crate::runlog::write(
                            &c.run_id,
                            "interrupt",
                            "Interrupted. Its work is kept; it waits for you",
                        );
                    }
                    crate::steer_io::Heard::Nothing => {}
                }
                own_usage.feed(&line);
                crate::runlog::raw(&c.run_id, &line);
                // A host the sandbox refused becomes an ask for later runs.
                for host in crate::asks::refused_hosts(&line) {
                    asker.learned_domain(&host, &refused_seen);
                }
                let items = parser.feed(&line, minutes);
                // A turn's end the session goes on from isn't the round's.
                if !turns.closed && !turns.waiting {
                    turn_end = parser.result.take().or(turn_end);
                }
                for mut item in items {
                    if item.progress {
                        last_progress = Instant::now();
                    }
                    // What ran, against what CoderHelm asked for.
                    if let Summary::Started {
                        model,
                        requested_model,
                        model_note,
                        ..
                    } = &mut item.summary
                    {
                        requested_model.clone_from(&asked_model);
                        *model_note = crate::models::note(&asked_model, model);
                    }
                    crate::runs::seen(&c.run_id, &item.summary);
                    ob.push(item.summary, item.urgent);
                }
                live.tell(
                    &c.run_id,
                    &parser.doing,
                    parser.tokens_so_far(),
                    parser.reread_so_far(),
                    (parser.context_used, parser.context_limit),
                );
                if journal.session_id.is_empty() && !parser.session_id.is_empty() {
                    journal.session_id = parser.session_id.clone();
                    write_journal(&journal);
                }
            }
            Err(RecvTimeoutError::Timeout) => {}
            Err(RecvTimeoutError::Disconnected) => eof = true,
        }
        if let Some(svc) = &services {
            let mut r = svc.lock().unwrap_or_else(|e| e.into_inner());
            r.tick();
            for used in r.take_events() {
                ob.push(
                    Summary::Services {
                        used: Box::new(used),
                    },
                    true,
                );
            }
        }
        while let Ok(s) = seen_rx.try_recv() {
            match s {
                mcp::Seen::Tool(name, first, is_error) => {
                    crate::runlog::write(
                        &c.run_id,
                        "tool",
                        &format!("{name}{}: {first}", if is_error { " (error)" } else { "" }),
                    );
                }
                mcp::Seen::Step(sum) => {
                    crate::runs::seen(&c.run_id, &sum);
                    if let Summary::PlanTask { task_id, .. } = &sum {
                        *shared.task.lock().unwrap_or_else(|e| e.into_inner()) = task_id.clone();
                    }
                    last_progress = Instant::now();
                    ob.push(sum, true);
                }
                mcp::Seen::Waiting(w) => {
                    if let crate::asks::Waiting::Asked(line) = &w {
                        log::event("ask", &[("run", &c.run_id), ("line", line)]);
                    } else {
                        last_progress = Instant::now();
                    }
                    let now = waits.heard(w);
                    // An interrupted round stays so until it goes on.
                    let now = now.filter(|(state, _)| *state != "running" || !turns.waiting);
                    if let Some((state, action)) = now {
                        crate::runs::update(&c.run_id, |e| {
                            e.state = state.into();
                            e.action = crate::runlog::clean(&action);
                        });
                    }
                }
                mcp::Seen::Setup(r) => {
                    last_progress = Instant::now();
                    ready.used.setup = Some(r);
                    ob.push(
                        Summary::Project {
                            used: Box::new(ready.used.clone()),
                        },
                        true,
                    );
                }
                mcp::Seen::Asked(n) => {
                    asked = true;
                    asked_at.get_or_insert_with(Instant::now);
                    ob.push(Summary::Waiting { questions: n }, true);
                }
            }
        }
        // What the person at this machine told it, before the server does.
        let mut at_once: Vec<String> = Vec::new();
        for o in crate::orders::take(&c.run_id) {
            if o == crate::orders::Order::HandOver {
                shared.signal(Signal::HandedOver);
                kill_group(&mut child, STOP_GRACE);
                stopped = Some(End::new(Outcome::Stopped, "R-HANDED-OVER", None));
                break;
            }
            let mut slot = input.lock().unwrap_or_else(|e| e.into_inner());
            let open = !turns.closed && !asked;
            match (o, slot.as_mut()) {
                (crate::orders::Order::Interrupt, Some(stdin))
                    if open && !turns.waiting && !turns.interrupting =>
                {
                    let id = format!("i-{:08x}", rand::random::<u32>());
                    let line = crate::steer_io::interrupt_line(&id) + "\n";
                    if stdin
                        .write_all(line.as_bytes())
                        .and_then(|_| stdin.flush())
                        .is_ok()
                    {
                        turns.interrupting = true;
                        interrupt_sent = Some(Instant::now());
                        crate::runs::update(&c.run_id, |e| {
                            e.action = "interrupting".into();
                        });
                    }
                }
                (crate::orders::Order::GoOn, Some(stdin)) if open && turns.waiting => {
                    let line = runner_api::steer::prompt_line(crate::steer_io::GO_ON) + "\n";
                    if stdin
                        .write_all(line.as_bytes())
                        .and_then(|_| stdin.flush())
                        .is_ok()
                    {
                        turns.sent(Vec::new());
                        crate::runlog::write(&c.run_id, "interrupt", "It goes on");
                    }
                }
                (crate::orders::Order::Say { message, now }, _) => {
                    if now {
                        at_once.push(message.id.clone());
                    }
                    shared.hear(std::slice::from_ref(&*message));
                }
                _ => {}
            }
        }
        if stopped.is_some() {
            break;
        }
        // What people told the run: one more user turn for the session,
        // which Claude reads at its next step.
        let new = shared.take_inbox();
        if !new.is_empty() {
            let mut slot = input.lock().unwrap_or_else(|e| e.into_inner());
            if let (Some(stdin), false) = (slot.as_mut(), turns.closed) {
                let mut ids = Vec::new();
                for m in &new {
                    let mut line = runner_api::steer::input_line(m);
                    let cuts = at_once.contains(&m.id) && !turns.waiting;
                    if cuts {
                        line = crate::steer_io::at_once(&line);
                    }
                    line.push('\n');
                    if stdin
                        .write_all(line.as_bytes())
                        .and_then(|_| stdin.flush())
                        .is_ok()
                    {
                        ids.push(m.id.clone());
                        turns.sent(vec![m.id.clone()]);
                        turns.cutting |= cuts;
                        crate::runlog::write(
                            &c.run_id,
                            "said",
                            &format!(
                                "{}: {}",
                                if m.by_name.is_empty() {
                                    "A teammate"
                                } else {
                                    &m.by_name
                                },
                                m.text
                            ),
                        );
                    }
                }
                if !ids.is_empty() {
                    last_progress = Instant::now();
                    steer_post(
                        ctx,
                        c,
                        &runner_api::steer::Taken {
                            round: c.round,
                            epoch: c.epoch,
                            taken: ids,
                            ..Default::default()
                        },
                    );
                }
            }
        }
        // A turn was sent: the session works again.
        if let (Some(since), false) = (waits_since, turns.waiting) {
            waits_since = None;
            waited += since.elapsed();
            // The interrupted turn's end isn't the round's.
            parser.result = None;
            last_progress = Instant::now();
            shared.interrupted.store(false, Ordering::SeqCst);
            journal.interrupted = false;
            write_journal(&journal);
            crate::runs::update(&c.run_id, |e| e.state = "running".into());
        }
        // Signals from the daemon.
        if let Some(sig) = shared.current() {
            kill_group(&mut child, grace(sig));
            stopped = Some(match sig {
                Signal::EpochMoved => End::new(Outcome::Stopped, "R-EPOCH-MOVED", None),
                Signal::Wipe => End::new(Outcome::Stopped, "R-WIPE", None),
                Signal::HandedOver => End::new(Outcome::Stopped, "R-HANDED-OVER", None),
                Signal::Stop => {
                    End::new(Outcome::Stopped, "R-STOPPED", Some(UploadKind::Checkpoint))
                }
                Signal::Paused => {
                    End::new(Outcome::Stopped, "R-PAUSED", Some(UploadKind::Checkpoint))
                }
            });
            break;
        }
        // Local limits.
        if !turns.interrupting {
            interrupt_sent = None;
        }
        let lim = if waits_since.is_some() {
            None
        } else if interrupt_sent.is_some_and(|t| t.elapsed() > UNANSWERED) {
            // Claude Code didn't end the turn: its process ends instead. The
            // work is sent and the run still waits for the person.
            Some(End::new(
                Outcome::Stopped,
                "R-INTERRUPTED",
                Some(UploadKind::Checkpoint),
            ))
        } else if started.elapsed().saturating_sub(waited) > wall {
            Some(End::new(
                Outcome::Stopped,
                "R-WALL-TIME",
                Some(UploadKind::Checkpoint),
            ))
        } else if !waits.any() && last_progress.elapsed() > stall {
            ob.push(
                Summary::Stall {
                    minutes: (last_progress.elapsed().as_secs() / 60) as u32,
                },
                true,
            );
            Some(End::new(
                Outcome::Stopped,
                "R-STALL",
                Some(UploadKind::Checkpoint),
            ))
        } else if parser.result.is_none() {
            local_limit(&parser)
        } else {
            None
        };
        // The disk, once a minute: a build that fills it stops with a
        // checkpoint before git can't write.
        let lim = lim.or_else(|| {
            if disk_checked.elapsed() < Duration::from_secs(60) {
                return None;
            }
            disk_checked = Instant::now();
            // A disk that doesn't say how full it is never stops a run.
            crate::preflight::try_disk_free_mb(&home::root())
                .ok()
                .and_then(disk_low_midrun)
        });
        if let Some(e) = lim {
            kill_group(&mut child, GRACE);
            stopped = Some(e);
            break;
        }
        // A checkpoint every ten minutes, and at once after a wake.
        let woke = shared.checkpoint_now.load(Ordering::SeqCst);
        if checkpoints.due(Instant::now(), woke) && !asked && !plan_round {
            let r = crate::checkpoint::send(
                &ctx.api,
                &ctx.device_id,
                &c.run_id,
                &b.repo,
                c.round,
                shared.epoch.load(Ordering::SeqCst),
                &b.base_sha,
                &b.ticket_key,
                &worktree,
                &mut ob,
                UploadKind::Checkpoint,
            );
            let net_failed = matches!(&r, Err(e) if e.transient());
            if let Err(ApiError::EpochMoved) | Err(ApiError::Wipe(_)) = &r {
                shared.signal(Signal::EpochMoved);
            }
            checkpoints.tried(Instant::now(), net_failed);
            if !net_failed {
                shared.checkpoint_now.store(false, Ordering::SeqCst);
            }
        }
        if ob.due(Instant::now()) {
            match ob.flush(|p| ctx.api.events(&ctx.device_id, &c.run_id, p)) {
                Err(ApiError::EpochMoved) => {
                    shared.signal(Signal::EpochMoved);
                }
                Err(ApiError::Wipe(_)) => shared.signal(Signal::Wipe),
                _ => {}
            }
            shared.acked_seq.store(ob.acked_seq, Ordering::SeqCst);
        }
        if asked_at.is_some_and(|t| t.elapsed() > Duration::from_secs(60)) {
            // Claude should stop after `ask`; make sure it does.
            kill_group(&mut child, GRACE);
            break;
        }
        if eof {
            if let Ok(Some(_)) = child.try_wait() {
                // Claude did nothing after its last turn: that turn's end
                // is the round's, echoed or not.
                if parser.result.is_none() && turns.over && !turns.waiting {
                    parser.result = turn_end.take();
                }
                // The person's plan can't use this model: the next one.
                let stderr_now = stderr_buf.lock().unwrap_or_else(|e| e.into_inner()).clone();
                let refused = parser.model_refused
                    || (parser.result.as_ref().is_none_or(|r| r.is_error)
                        && crate::models::refused(&stderr_now));
                if refused && !asked && rung + 1 < ladder.len() {
                    rung += 1;
                    let next = if ladder[rung].is_empty() {
                        "your Claude plan's own default".to_string()
                    } else {
                        ladder[rung].clone()
                    };
                    crate::runlog::write(
                        &c.run_id,
                        "model",
                        &format!(
                            "{} isn't available on your Claude plan; trying {next}",
                            if ladder[rung - 1].is_empty() {
                                "That model"
                            } else {
                                &ladder[rung - 1]
                            }
                        ),
                    );
                    log::event(
                        "model_fallback",
                        &[("run", &c.run_id), ("to", &ladder[rung])],
                    );
                    match start(&ladder[rung]) {
                        Some((ch, rx, eb, inp)) => {
                            child = ch;
                            line_rx = rx;
                            stderr_buf = eb;
                            input = inp;
                            turns = crate::steer_io::Turns::default();
                            turns.prompt();
                            journal.pgid = child.id() as i32;
                            journal.session_id.clear();
                            write_journal(&journal);
                            parser = stream::Parser::new(&cwd, &home::user_home());
                            turn_end = None;
                            eof = false;
                            last_progress = Instant::now();
                            continue;
                        }
                        None => break,
                    }
                }
                break;
            }
            if asked {
                // Claude should stop after `ask`; make sure it does.
                kill_group(&mut child, GRACE);
                break;
            }
        }
    }
    let _ = child.wait();
    shared.alive.store(false, Ordering::SeqCst);
    crate::runs::after_session(&c.run_id, "finishing");
    // The round's services go with it, volumes and all: at its end, on a
    // lost lease, a stop, the kill switch or a wipe.
    if let Some(svc) = &services {
        let mut r = svc.lock().unwrap_or_else(|e| e.into_inner());
        r.end();
        for used in r.take_events() {
            ob.push(
                Summary::Services {
                    used: Box::new(used),
                },
                true,
            );
        }
    }
    // Anything still in the stream.
    while let Ok(line) = line_rx.try_recv() {
        for item in parser.feed(&line, (started.elapsed().as_secs() / 60) as u32) {
            ob.push(item.summary, item.urgent);
        }
    }
    home::remove(&mcp::socket_path(&c.run_id));
    // Only Claude reads the copied skills; a round kept to send later
    // leaves none behind.
    home::remove(&home::setup_dir().join(&c.run_id));
    // The person took the run over, now or while it finishes below: the
    // copy and Claude's conversation are theirs, with everything in it.
    let session = parser.session_id.clone();
    let hand_over = |ob: &mut Outbox| {
        let h = crate::handover::keep(
            &c.run_id,
            &b.ticket_key,
            &b.repo,
            c.round,
            &b.base_sha,
            &worktree,
            &session,
            ctx.team.keep_sessions,
        );
        ob.buffer.delete();
        home::remove_run_files(&c.run_id);
        home::remove(&home::runs_state_dir().join(&c.run_id));
        home::remove(&scratch);
        crate::orders::clear(&c.run_id);
        crate::handover::note_takeover(&ctx.api, &ctx.device_id, &h);
        crate::handover::send_copy(&ctx.api, &ctx.device_id, &h);
        // Taken over in a terminal here, Claude opens there by itself.
        if crate::take_session::guard(&c.run_id).is_some() {
            crate::window::yours_now(&c.run_id);
        }
        End::new(Outcome::Stopped, "R-HANDED-OVER", None)
    };
    if shared.handed_over() {
        return hand_over(&mut ob);
    }
    clean_session(&parser.session_id);

    let stderr = stderr_buf.lock().unwrap_or_else(|e| e.into_inner()).clone();
    crate::orders::clear(&c.run_id);
    shared.interrupted.store(false, Ordering::SeqCst);
    let mut end = stopped.unwrap_or_else(|| match b.check_only {
        // No session ran: the check is what the round does.
        Some(_) => End::new(Outcome::Done, "", Some(UploadKind::Final)),
        // The session ended while it waited (the machine slept, Claude Code
        // was closed): the work so far is sent, nothing failed.
        None if turns.waiting => End::new(
            Outcome::Stopped,
            "R-INTERRUPTED",
            Some(UploadKind::Checkpoint),
        ),
        None => natural_end(&parser, asked, &stderr),
    });
    // Nothing of a copy whose git folders moved goes anywhere.
    if !matches!(end.code, "R-EPOCH-MOVED" | "R-WIPE") && crate::copies::any_moved(&run_root) {
        crate::runlog::write(
            &c.run_id,
            "git",
            "The copy's git folder isn't the one this run started with, so nothing was sent.",
        );
        log::event("git_moved", &[("run", &c.run_id)]);
        end = End::new(Outcome::Failed, "R-GIT-MOVED", None);
    }
    // Claude Code changed under the round (an update by hand or by a
    // package manager): say so rather than a bare failure.
    if matches!(end.code, "R-CLAUDE-EXITED" | "R-CLAUDE-ERROR") {
        let now = claude::version(&bin).unwrap_or_default();
        if claude_changed(&claude_version, &now) {
            log::event("claude_changed", &[("run", &c.run_id), ("now", &now)]);
            end.code = "R-CLAUDE-CHANGED";
        }
    }
    if matches!(end.code, "R-EPOCH-MOVED" | "R-WIPE") {
        ob.buffer.delete();
        if end.code == "R-WIPE" {
            nothing_stays();
        }
        cleanup(&worktree);
        return end;
    }
    // A plan round: the team's plan reviewers read it, it goes back with
    // what they said, nothing uploads; the round finishes and its worktrees
    // go.
    if plan_round {
        end.upload = None;
        if end.outcome == Outcome::Done {
            let text = crate::plan_space::plan_text(&parser.result_text);
            if text.trim().is_empty() {
                end = End::new(Outcome::Failed, "R-NO-PLAN", None);
            } else {
                let ask = b.plan_prompt.as_ref();
                let ask = ask.map_or(&[][..], |p| p.reviewers.as_slice());
                let mut reviews = Vec::new();
                if !ask.is_empty() && crate::plan_review::reviewable(&text) {
                    let names: Vec<&str> = ask.iter().map(|r| r.name.as_str()).collect();
                    crate::runlog::write(
                        &c.run_id,
                        "plan",
                        &format!("Your team's reviewers read the plan: {}", names.join(", ")),
                    );
                    shared.alive.store(true, Ordering::SeqCst);
                    crate::runs::after_session(&c.run_id, "reviewing");
                    let stop = || shared.stops();
                    let rc = review::ReviewCtx {
                        claude: &program,
                        runner_bin: &ctx.runner_bin,
                        run_id: &c.run_id,
                        // The folder that holds every copy, as the planner had it.
                        worktree: &prof.worktree,
                        run_dir: &run_dir,
                        prof: &prof,
                        settings_file: &settings_file,
                        env: profile::claude_env(&ctx.cfg),
                        brief: b,
                        stop: &stop,
                        low_priority: ctx.person.low_priority,
                    };
                    let mut tokens = stream::Parser::new(&worktree, &home::user_home());
                    let minutes = (started.elapsed().as_secs() / 60) as u32;
                    reviews = crate::plan_review::run(&rc, ask, &text, &mut |l: &str| {
                        for item in tokens.feed(l, minutes) {
                            ob.push(item.summary, item.urgent);
                        }
                    });
                    shared.alive.store(false, Ordering::SeqCst);
                    crate::runs::after_session(&c.run_id, "finishing");
                }
                if shared.handed_over() {
                    return hand_over(&mut ob);
                }
                let sub = runner_api::plan_here::PlanSubmit {
                    round: c.round,
                    epoch: shared.epoch.load(Ordering::SeqCst),
                    text,
                    folder: plan_layout
                        .as_ref()
                        .map(|l| l.label.clone())
                        .unwrap_or_default(),
                    model: parser.model.clone(),
                    reviews,
                };
                let mut sent = Err(ApiError::Net(String::new()));
                for i in 0..3 {
                    sent = ctx.api.plan(&ctx.device_id, &c.run_id, &sub);
                    match &sent {
                        Err(e) if e.transient() && !shared.handed_over() => {
                            shared.wait_again(5 * (i + 1))
                        }
                        _ => break,
                    }
                }
                match sent {
                    _ if shared.handed_over() => return hand_over(&mut ob),
                    Ok(t) if t.taken => {
                        crate::runlog::write(&c.run_id, "plan", "The plan went back to CoderHelm");
                    }
                    Ok(_) => end = End::new(Outcome::Failed, "R-PLAN-REFUSED", None),
                    Err(ApiError::EpochMoved) | Err(ApiError::Wipe(_)) => {
                        ob.buffer.delete();
                        cleanup(&worktree);
                        return End::new(Outcome::Stopped, "R-EPOCH-MOVED", None);
                    }
                    Err(e) => {
                        log::event("plan_not_sent", &[("run", &c.run_id), ("error", &e.code())]);
                        end = End::new(Outcome::Failed, "R-PLAN-NOT-SENT", None);
                    }
                }
            }
        }
        let posted = post_all(ctx, c, shared, &mut ob);
        if shared.handed_over() {
            return hand_over(&mut ob);
        }
        if let Err(ApiError::EpochMoved) = posted {
            cleanup(&worktree);
            home::remove(&scratch);
            return End::new(Outcome::Stopped, "R-EPOCH-MOVED", None);
        }
        home::remove(&scratch);
        // No network for the finish: the lease lapses and CoderHelm's cloud
        // plans it; nothing is kept here.
        let _ = finish(ctx, c, shared, &end);
        if shared.handed_over() {
            return hand_over(&mut ob);
        }
        ob.buffer.delete();
        cleanup(&worktree);
        return end;
    }
    // The local self-review before the final upload: advisory, it never
    // changes what uploads.
    let mut parts_reviewed: Vec<String> = Vec::new();
    let review_end = if review::should_review(end.upload, ctx.person.local_review)
        && end.outcome == Outcome::Done
        // The change was reviewed; this round only brings the base in.
        && merge.is_none()
    {
        shared.alive.store(true, Ordering::SeqCst);
        crate::runs::after_session(&c.run_id, "reviewing");
        let token = shared
            .token
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        let rules = review::fetch_rules(&ctx.api, &token);
        let stop = || shared.stops();
        let rc = review::ReviewCtx {
            claude: &program,
            runner_bin: &ctx.runner_bin,
            run_id: &c.run_id,
            worktree: &worktree,
            run_dir: &run_dir,
            prof: &prof,
            settings_file: &settings_file,
            env: profile::claude_env(&ctx.cfg),
            brief: b,
            stop: &stop,
            low_priority: ctx.person.low_priority,
        };
        let mut fix_parser = stream::Parser::new(&worktree, &home::user_home());
        let minutes = (started.elapsed().as_secs() / 60) as u32;
        let r = review::run(&rc, rules.clone(), &mut |l: &str| {
            for item in fix_parser.feed(l, minutes) {
                ob.push(item.summary, item.urgent);
            }
        });
        // Each other repository the round changed, in its own copy.
        for p in &b.parts {
            let copies = part_copies.borrow();
            let Some(copy) = copies.iter().find(|k| k.repo == p.repo) else {
                continue;
            };
            let _ = git::commit_all(
                &copy.worktree,
                &format!("{}: finish the round", b.ticket_key),
            );
            if !crate::parts::changed(&copy.worktree, &p.base_sha) {
                continue;
            }
            let part = crate::parts::brief_of(b, p);
            let rc = review::ReviewCtx {
                worktree: &copy.worktree,
                brief: &part,
                env: profile::claude_env(&ctx.cfg),
                ..rc
            };
            let end = review::run(&rc, rules.clone(), &mut |l: &str| {
                for item in fix_parser.feed(l, minutes) {
                    ob.push(item.summary, item.urgent);
                }
            });
            if matches!(end, review::ReviewEnd::Reviewed(_)) {
                parts_reviewed.push(p.repo.clone());
            }
        }
        shared.alive.store(false, Ordering::SeqCst);
        crate::runs::after_session(&c.run_id, "finishing");
        log::event(
            "local_review",
            &[
                ("run", &c.run_id),
                (
                    "result",
                    match &r {
                        review::ReviewEnd::Reviewed(_) => "reviewed",
                        review::ReviewEnd::Skipped(code) => code,
                    },
                ),
            ],
        );
        r
    } else {
        review::ReviewEnd::Skipped("R-REVIEW-OFF")
    };
    if shared.handed_over() {
        return hand_over(&mut ob);
    }
    end.upload = review::upload_after_review(end.upload, &review_end);
    // The same commands CI runs, in a fresh copy of the finished change,
    // with a fix session for what fails (`recheck`). Advisory as well: CI
    // on the pull request decides.
    // A round across several repositories checks each in its own copy.
    let mut rechecked = None;
    let mut parts_rechecked: Vec<(String, runner_api::recheck::Recheck)> = Vec::new();
    if end.upload == Some(UploadKind::Final) && end.outcome == Outcome::Done {
        let mut fix_parser = stream::Parser::new(&worktree, &home::user_home());
        let minutes = (started.elapsed().as_secs() / 60) as u32;
        let copies = part_copies.borrow();
        let mut asked: Vec<(runner_api::run::Brief, &Path)> = vec![(b.clone(), worktree.as_path())];
        for p in &b.parts {
            if let Some(copy) = copies.iter().find(|k| k.repo == p.repo) {
                asked.push((crate::parts::brief_of(b, p), copy.worktree.as_path()));
            }
        }
        shared.alive.store(true, Ordering::SeqCst);
        if asked.iter().any(|(one, _)| one.recheck.is_some()) {
            crate::runs::after_session(&c.run_id, "checking");
        }
        for (one, dir) in &asked {
            let Some(ask) = &one.recheck else { continue };
            let _ = git::commit_all(dir, &format!("{}: finish the round", b.ticket_key));
            // A repository the round left alone has nothing to check.
            if multi && !crate::parts::changed(dir, &one.base_sha) {
                continue;
            }
            let stop = || shared.stops();
            let rc = review::ReviewCtx {
                claude: &program,
                runner_bin: &ctx.runner_bin,
                run_id: &c.run_id,
                worktree: dir,
                run_dir: &run_dir,
                prof: &prof,
                settings_file: &settings_file,
                env: profile::claude_env(&ctx.cfg),
                brief: one,
                stop: &stop,
                low_priority: ctx.person.low_priority,
            };
            let _ = home::private_dir(&scratch);
            let mut env = ready.env.clone();
            env.extend(crate::project::git_env(false));
            let r = crate::recheck::run(
                one,
                ask,
                dir,
                &stop,
                &mut |copy, cmd| {
                    let r = crate::recheck::sandboxed(copy, &scratch, &one.base_sha, &env, cmd);
                    crate::runlog::write(
                        &c.run_id,
                        "check",
                        &match &r {
                            Ok(x) => format!("{cmd}: exit {} in a fresh copy", x.exit),
                            Err(why) => format!("{cmd}: not run, {why}"),
                        },
                    );
                    r
                },
                &mut |text| {
                    let args = rc.prof.args(
                        rc.settings_file,
                        &run_dir.join("mcp.json"),
                        crate::recheck::FIX_LINE,
                    );
                    let _ = review::session(&rc, args, text, rv_minutes(), &mut |l: &str| {
                        for item in fix_parser.feed(l, minutes) {
                            ob.push(item.summary, item.urgent);
                        }
                    });
                },
            );
            let Some(mut r) = r else { continue };
            r.reviewed = if one.repo == b.repo {
                matches!(review_end, review::ReviewEnd::Reviewed(_))
            } else {
                parts_reviewed.contains(&one.repo)
            };
            r.description = match &b.check_only {
                Some(k) => k.description.clone(),
                None => runner_api::recheck::description_of(&parser.result_text),
            };
            let r = r.clean();
            if one.repo == b.repo {
                rechecked = Some(r);
            } else {
                parts_rechecked.push((one.repo.clone(), r));
            }
        }
        shared.alive.store(false, Ordering::SeqCst);
        crate::runs::after_session(&c.run_id, "finishing");
    }
    if shared.handed_over() {
        return hand_over(&mut ob);
    }
    if own_usage.listed {
        crate::own_mcp::keep_states(&mine.servers, &own_usage.failed);
    }
    let own_items = own_evidence::items(
        c.round,
        match &review_end {
            review::ReviewEnd::Reviewed(r) => Some(r),
            review::ReviewEnd::Skipped(_) => None,
        },
        Some(&own_usage.settle({
            let mut used = runner_api::setup::SetupUsed {
                toolchain_install: toolchains_installed,
                project: Some(ready.used.clone()),
                ..own.used.clone()
            };
            used.mcp.extend(mine.used.iter().cloned());
            used.dropped.extend(mine.dropped.iter().cloned());
            used
        })),
    );
    let mut evidence_sent = false;
    let mut keep_copy = false;
    if let Some(kind) = end.upload {
        evidence_sent = send_evidence(
            ctx,
            c,
            shared,
            &worktree,
            &mut ob,
            local.as_ref(),
            services.as_ref(),
            my_db.as_deref(),
            key,
            Some(kind),
            &own_items,
        );
        // Each other repository's work first, then the round's own,
        // which lands them all.
        let unsaved = multi
            && kind == UploadKind::Final
            && !crate::parts::saved(&c.run_id, &part_copies.borrow(), &b.ticket_key);
        let parts_sent = if unsaved {
            Ok(Some(0))
        } else if multi && kind == UploadKind::Final {
            upload_parts(
                ctx,
                c,
                shared,
                &part_copies.borrow(),
                &parts_rechecked,
                &mut ob,
            )
        } else {
            Ok(Some(0))
        };
        let own = match parts_sent {
            // Without one repository's work the others' aren't the round's.
            _ if unsaved => Ok(None),
            Ok(Some(n)) => upload_work(ctx, c, shared, &worktree, &mut ob, kind, n > 0, rechecked),
            // A part the gate refused: nothing of the round lands.
            Ok(None) => Ok(Some(Verdict::Refused)),
            Err(e) => Err(e),
        };
        match own {
            _ if shared.handed_over() => return hand_over(&mut ob),
            Ok(Some(Verdict::Refused)) => {
                end = End::new(Outcome::Failed, "R-UPLOAD-REFUSED", None);
            }
            Ok(None) if kind == UploadKind::Final => {
                end = End::new(Outcome::Failed, sent_nothing(&worktree, unsaved), None);
            }
            Ok(_) => {}
            Err(ApiError::EpochMoved) | Err(ApiError::Wipe(_)) => {
                ob.buffer.delete();
                cleanup(&worktree);
                return End::new(Outcome::Stopped, "R-EPOCH-MOVED", None);
            }
            Err(e) if e.transient() => {
                // No network: the work stays on this machine, with what it
                // still has to send, until the daemon can send it.
                log::event("upload_kept", &[("run", &c.run_id), ("error", &e.code())]);
                keep_pending(&mut journal, kind, &end);
                home::remove(&scratch);
                return end;
            }
            Err(ApiError::SecretInChange(where_)) => {
                // Nothing went out. The copy stays on this machine so the
                // person can see and fix it; CoderHelm goes on without it.
                crate::runlog::write(
                    &c.run_id,
                    "upload",
                    &format!(
                        "Not uploaded: {where_}. The run's copy is kept at {}.",
                        worktree.display()
                    ),
                );
                log::event("upload_secret", &[("run", &c.run_id)]);
                let _ = crate::notify::show(
                    &format!("{}: not uploaded", b.ticket_key),
                    "The change holds a value from your local files. See: coderhelm logs",
                    "",
                );
                keep_copy = true;
                end = End::new(Outcome::Failed, "R-SECRET-IN-CHANGE", None);
            }
            Err(e) => {
                log::event("upload_failed", &[("run", &c.run_id), ("error", &e.code())]);
                if end.outcome == Outcome::Done {
                    end = End::new(Outcome::Failed, "R-UPLOAD-FAILED", None);
                }
            }
        }
    }
    let posted = post_all(ctx, c, shared, &mut ob);
    if shared.handed_over() {
        return hand_over(&mut ob);
    }
    if let Err(ApiError::EpochMoved) = posted {
        cleanup(&worktree);
        home::remove(&scratch);
        return End::new(Outcome::Stopped, "R-EPOCH-MOVED", None);
    }
    if !evidence_sent {
        send_evidence(
            ctx,
            c,
            shared,
            &worktree,
            &mut ob,
            local.as_ref(),
            services.as_ref(),
            my_db.as_deref(),
            key,
            None,
            &own_items,
        );
    }
    home::remove(&scratch);
    let finished = finish(ctx, c, shared, &end);
    if shared.handed_over() {
        return hand_over(&mut ob);
    }
    if !finished {
        // The finish met no network: kept for the daemon to finish.
        keep_pending(&mut journal, UploadKind::Checkpoint, &end);
        return end;
    }
    ob.buffer.delete();
    if !keep_copy {
        cleanup(&worktree);
    }
    end
}

/// How long a session that fixes what the re-check found may take.
fn rv_minutes() -> u64 {
    runner_api::review::FIX_MINUTES
}

/// The hosts the person lets runs reach for `repo` on this machine.
fn asks_domains(ctx: &Ctx, repo: &str) -> Vec<String> {
    ctx.person
        .allowed_domains
        .iter()
        .filter(|d| d.on && d.repo.eq_ignore_ascii_case(repo))
        .map(|d| d.host.clone())
        .collect()
}

/// Marks the round's journal as kept: the daemon's salvage sends `kind`
/// and finishes with the round's outcome when the network is back.
fn keep_pending(journal: &mut Journal, kind: UploadKind, end: &End) {
    journal.pgid = 0;
    journal.pending = Some(crate::checkpoint::Pending {
        kind,
        outcome: end.outcome,
        code: end.code.to_string(),
    });
    write_journal(journal);
}

/// The disk is nearly full mid-run (under 1 GB).
pub fn disk_low_midrun(free_mb: u64) -> Option<End> {
    (free_mb < 1024).then(|| {
        let mut e = End::new(
            Outcome::NotReady,
            "R-DISK-LOW-MIDRUN",
            Some(UploadKind::Checkpoint),
        );
        e.readiness = Some(Readiness::DiskLow);
        e
    })
}

/// Claude Code's version moved between the start and the end of a round.
pub fn claude_changed(at_start: &str, now: &str) -> bool {
    !at_start.is_empty() && at_start != now
}

/// The round's services, when the grant covers its repository.
fn services_for(
    ctx: &Ctx,
    c: &Claimed,
    worktree: &Path,
    run_dir: &Path,
) -> Option<Arc<Mutex<crate::services::Round>>> {
    let grant = ctx
        .services
        .iter()
        .find(|g| g.repo.eq_ignore_ascii_case(&c.brief.repo))?
        .clone();
    let cfg = crate::services::RoundCfg {
        run_id: c.run_id.clone(),
        round: c.round,
        epoch: c.epoch,
        repo: c.brief.repo.clone(),
        base_sha: c.brief.base_sha.clone(),
        worktree: worktree.to_path_buf(),
        scratch: run_dir.join("services"),
        root: home::root(),
        home: home::user_home(),
        grant,
        // A CI fix round's job services come with the repro brief.
        job_services: c
            .brief
            .fix
            .as_ref()
            .and_then(|f| f.repro.as_ref())
            .map(|r| r.services.iter().map(|s| s.job_service()).collect())
            .unwrap_or_default(),
        compose_dir: c
            .brief
            .fix
            .as_ref()
            .and_then(|f| f.repro.as_ref())
            .and_then(|r| r.failing_step.as_ref())
            .and_then(|s| runner_api::paths::normal(s.working_directory.trim_start_matches("./")))
            .unwrap_or_default(),
    };
    Some(Arc::new(Mutex::new(crate::services::Round::new(
        cfg,
        home::clone_dir(&c.brief.repo),
    ))))
}

#[cfg(test)]
#[path = "run_rounds.rs"]
mod rounds;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn commands_a_round_leaves_out_are_named_with_their_reason() {
        assert_eq!(left_out_note(&[], &[]), None);
        let one = |c: &str, why: &'static str| (c.to_string(), why);
        let two = [
            one("npm test  && npm run lint", "shell syntax"),
            one("./gradlew test", "a path or an assignment as the program"),
        ];
        assert_eq!(
            left_out_note(&two, &[]).unwrap(),
            "Left out of this run's checks: \"npm test && npm run lint\" (shell syntax), \"./gradlew test\" (a path or an assignment as the program)."
        );
        // Long ones and secrets are counted, so that the note is always taken.
        let secret = format!("deploy --key {}{}", "AKIA", "Z7Q2M4X8R5T1W3Y6");
        let many = [
            one("npm test && npm run lint", "shell syntax"),
            one(&"x ".repeat(300), "empty or too long"),
            one(&secret, "shell syntax"),
        ];
        let note =
            left_out_note(&many, &["an interpreter without a fixed subcommand"; 12]).unwrap();
        assert!(
            note.contains("(shell syntax) and 2 more, and 12 of your own"),
            "{note}"
        );
        let used = runner_api::project::ProjectUsed {
            notes: vec![note],
            ..Default::default()
        };
        assert!(runner_api::project::check_used(&used).is_ok());
        assert_eq!(
            left_out_note(&many[1..2], &[]).unwrap(),
            "Left out of this run's checks: 1 command."
        );
        // The note is taken however full it is.
        let full = [one(&"x".repeat(133), "shell syntax")];
        let note = left_out_note(&full, &["an interpreter without a fixed subcommand"; 12]);
        let note = note.unwrap();
        assert!(note.contains("xxx") && note.len() <= 300, "{note}");
        // The person's own are counted, and so is one with a variable.
        let own = left_out_note(&[], &["shell syntax"]).unwrap();
        let said = "Left out of this run's checks: 1 of your own allowed commands (shell syntax).";
        assert_eq!(own, said);
        let own = left_out_note(&[], &["shell syntax", "a denied program"]).unwrap();
        assert!(own.ends_with("2 of your own allowed commands."), "{own}");
        for c in [
            "TOKEN=blue npm test",
            "true;TOKEN=blue npm test",
            "env 'A=b' make",
        ] {
            let note = left_out_note(&[one(c, "shell syntax")], &[]).unwrap();
            assert_eq!(note, "Left out of this run's checks: 1 command.", "{c}");
        }
        let flag = [one("node --max-old=1 a.js | tee x", "shell syntax")];
        assert!(left_out_note(&flag, &[]).unwrap().contains("--max-old=1"));
    }

    /// Starts `script` in its own group and waits until it said its line.
    fn group(script: &str) -> (Child, i32) {
        use std::io::BufRead;
        let mut child = Command::new("/bin/sh")
            .args(["-c", script])
            .stdout(Stdio::piped())
            .process_group(0)
            .spawn()
            .unwrap();
        let mut line = String::new();
        std::io::BufReader::new(child.stdout.take().unwrap())
            .read_line(&mut line)
            .unwrap();
        (child, line.trim().parse().unwrap())
    }

    /// Whether `pid` is gone within a few seconds.
    fn gone(pid: i32) -> bool {
        let until = Instant::now() + Duration::from_secs(5);
        while Instant::now() < until {
            // SAFETY: signal 0 only asks whether the process is there.
            if unsafe { libc::kill(pid, 0) } != 0 {
                return true;
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        false
    }

    #[test]
    fn a_stop_ends_a_process_that_will_not_end_and_all_it_started() {
        // Neither the process nor what it started listens to the first ask.
        let (mut child, started) =
            group("trap '' TERM; sleep 60 >/dev/null & echo $!; while :; do sleep 1; done");
        let from = Instant::now();
        kill_group(&mut child, Duration::from_millis(300));
        assert!(from.elapsed() < Duration::from_secs(5));
        assert!(gone(started));

        // The process ends when asked; what it started doesn't.
        let (mut child, started) =
            group("(trap '' TERM; exec sleep 60) >/dev/null & p=$!; sleep 0.3; echo $p; wait");
        let from = Instant::now();
        kill_group(&mut child, Duration::from_secs(30));
        assert!(from.elapsed() < Duration::from_secs(10));
        assert!(gone(started));
    }

    #[test]
    fn a_stop_leaves_a_claude_that_is_not_the_runs_alone() {
        // Two programs named `claude`: the run's, and one a person has open.
        let dir = std::env::temp_dir().join(format!("ch-two-claudes-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let bin = dir.join("claude");
        // A script of its own: some systems' `sleep` refuses another name.
        std::fs::write(&bin, "#!/bin/sh\nwhile :; do sleep 1; done\n").unwrap();
        let run = std::os::unix::fs::PermissionsExt::from_mode(0o755);
        std::fs::set_permissions(&bin, run).unwrap();
        let open = || Command::new(&bin).process_group(0).spawn().unwrap();
        let (mut theirs, mut ours) = (open(), open());
        kill_group(&mut ours, Duration::from_millis(300));
        let ended = ours.try_wait().unwrap().is_some();
        std::thread::sleep(Duration::from_millis(300));
        let survived = theirs.try_wait().unwrap().is_none();
        let _ = theirs.kill();
        let _ = theirs.wait();
        let _ = std::fs::remove_dir_all(&dir);
        assert!(ended);
        assert!(survived);
    }

    #[test]
    fn a_person_who_stops_a_run_does_not_wait_long() {
        assert_eq!(grace(Signal::Stop), STOP_GRACE);
        assert_eq!(grace(Signal::EpochMoved), STOP_GRACE);
        assert_eq!(grace(Signal::HandedOver), GRACE);
    }

    fn feed(lines: &[&str]) -> stream::Parser {
        let mut p = stream::Parser::new(Path::new("/w"), Path::new("/h"));
        for l in lines {
            p.feed(l, 1);
        }
        p
    }

    #[test]
    fn ends_from_the_stream() {
        let ok = feed(&[
            r#"{"type":"result","subtype":"success","is_error":false,"num_turns":3,"usage":{}}"#,
        ]);
        assert_eq!(natural_end(&ok, false, "").outcome, Outcome::Done);
        assert_eq!(natural_end(&ok, true, "").outcome, Outcome::Parked);
        let lim = feed(&[
            r#"{"type":"rate_limit_event","rate_limit_info":{"status":"rejected","resetsAt":1765724700}}"#,
        ]);
        let e = natural_end(&lim, false, "");
        assert_eq!(e.outcome, Outcome::Limit);
        assert!(e.resets_at.starts_with("2025-12-14T"));
        let hit = feed(&[
            r#"{"type":"result","subtype":"success","is_error":true,"num_turns":1,"result":"You've hit your session limit · resets 3:45pm","usage":{}}"#,
        ]);
        assert_eq!(natural_end(&hit, false, "").outcome, Outcome::Limit);
        let auth = feed(&[
            r#"{"type":"system","subtype":"api_retry","attempt":1,"error":"authentication_failed"}"#,
        ]);
        assert_eq!(natural_end(&auth, false, "").code, "R-CLAUDE-SIGNED-OUT");
        let out = feed(&[
            r#"{"type":"result","subtype":"success","is_error":true,"num_turns":1,"api_error":"no_credential","result":"Not logged in · Please run /login","usage":{}}"#,
        ]);
        assert_eq!(
            natural_end(&out, false, "").readiness,
            Some(Readiness::ClaudeSignedOut)
        );
        let none = feed(&[]);
        assert_eq!(
            natural_end(&none, false, "Error: sandbox required but unavailable").code,
            "R-SANDBOX-UNAVAILABLE"
        );
        let turns = feed(&[
            r#"{"type":"result","subtype":"error_max_turns","is_error":true,"num_turns":40,"usage":{}}"#,
        ]);
        assert_eq!(natural_end(&turns, false, "").code, "R-MAX-TURNS");
    }

    #[test]
    fn five_denials_of_one_class_stop_the_round() {
        let lines: Vec<String> = (0..5)
            .map(|i| format!(r#"{{"type":"system","subtype":"permission_denied","tool_name":"WebFetch","tool_use_id":"t{i}"}}"#))
            .collect();
        let refs: Vec<&str> = lines.iter().map(String::as_str).collect();
        let p = feed(&refs[..4]);
        assert!(local_limit(&p).is_none());
        let p = feed(&refs);
        assert_eq!(local_limit(&p).unwrap().code, "R-DENIALS");
    }
}
