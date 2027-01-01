//! The runs on this machine, for a person: `coderhelm runs` (what runs,
//! what waits for them, what ran lately), `coderhelm logs <ticket|run>`
//! (one run's own log, followed while it runs) and what `coderhelm watch`
//! shows live.
//!
//! What this machine did is read from this machine: the daemon's status
//! file (`daemon::read_status`), the run history it keeps
//! (`state/runs.json`, the newest [`KEEP`] runs) and each run's log
//! (`runlog`). How a run ended is CoderHelm's to say, because a round done
//! here is one part of a run: the server's last answer for each run is kept
//! in `state/run_answers.json` ([`Known`]), so the words are right from the
//! first look and without a network.

use std::collections::{HashMap, HashSet};
use std::io::{IsTerminal, Write};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use runner_api::run::RoundKind;
use runner_api::steer::{RunQuestion, RunRow};
use serde::{Deserialize, Serialize};

use crate::daemon::{read_status, Status};
use crate::handover::Handed;
use crate::style::{self, Line, Paint, Tone};
use crate::{home, runlog};

/// How many runs the history keeps.
pub const KEEP: usize = 30;

/// A plan task, as the run page names it.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Task {
    pub id: String,
    pub title: String,
    #[serde(default)]
    pub done: bool,
}

/// When a plan task moved, as the run reported it.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Moved {
    pub id: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub started_at: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub done_at: String,
    /// It reported that it can't go on with it, and nothing since.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub stuck: bool,
}

/// One run as this machine knows it.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Entry {
    pub run_id: String,
    pub ticket: String,
    #[serde(default)]
    pub title: String,
    #[serde(default)]
    pub repo: String,
    #[serde(default)]
    pub round: u32,
    /// What the round is for ([`RoundKind`]).
    #[serde(default)]
    pub kind: RoundKind,
    /// `awaiting_start`, `running`, `setting up`, `asking`, `interrupted`,
    /// `finishing`, `reviewing`, `checking`, `uploading`, `done`, `failed`,
    /// `stopped` or `not_ready`.
    pub state: String,
    /// Since when it is in this part of the round: while Claude works, asks
    /// or was interrupted it is in one ([`in_session`]).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub state_at: String,
    #[serde(default)]
    pub tasks_done: u32,
    #[serde(default)]
    pub tasks_total: u32,
    /// The plan's tasks, in order.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub plan: Vec<Task>,
    /// The plan task it works on (its id).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub task: String,
    /// What it does now, or what it asks while the state is `asking`.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub action: String,
    #[serde(default)]
    pub started_at: String,
    #[serde(default)]
    pub ended_at: String,
    /// Tokens of every round of the run on this machine.
    #[serde(default)]
    pub tokens: u64,
    /// Of those, the ones earlier rounds used.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub tokens_before: u64,
    /// Of `tokens`, the ones Claude read again from its cache.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub reread: u64,
    #[serde(default, skip_serializing_if = "is_zero")]
    pub reread_before: u64,
    /// Seconds earlier rounds worked here.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub secs_before: u64,
    /// How the round ended (`R-...`), when it did.
    #[serde(default)]
    pub code: String,
    /// Changes of the run kept here that may not have been sent (`crate::kept`),
    /// which its round doesn't go on from.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub kept: String,
    /// Since when `action` is what it is.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub action_at: String,
    /// The tasks it reported on, with when.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub moved: Vec<Moved>,
    /// The model of the round, as Claude Code names it.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub model: String,
    /// What its session holds, in tokens, and the most it can: 0 while that
    /// isn't known.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub context_used: u64,
    #[serde(default, skip_serializing_if = "is_zero")]
    pub context_limit: u64,
}

fn is_zero(n: &u64) -> bool {
    *n == 0
}

fn path() -> std::path::PathBuf {
    home::state_dir().join("runs.json")
}

pub fn list() -> Vec<Entry> {
    std::fs::read(path())
        .ok()
        .and_then(|b| serde_json::from_slice(&b).ok())
        .unwrap_or_default()
}

fn save(all: &[Entry]) {
    if let Ok(b) = serde_json::to_vec_pretty(all) {
        let _ = home::write_private(&path(), &b);
    }
}

/// One change of the history at a time: each run has its own thread.
static HISTORY: Mutex<()> = Mutex::new(());

/// Records a run (newest first), replacing what was known of it.
pub fn upsert(e: Entry) {
    let _one = HISTORY.lock().unwrap_or_else(|e| e.into_inner());
    let mut all = list();
    all.retain(|x| x.run_id != e.run_id);
    all.insert(0, e);
    all.truncate(KEEP);
    save(&all);
}

/// Changes what is known of a run, if it is known. Nothing is written when
/// nothing changed.
pub fn update(run_id: &str, f: impl FnOnce(&mut Entry)) {
    let _one = HISTORY.lock().unwrap_or_else(|e| e.into_inner());
    let mut all = list();
    if let Some(e) = all.iter_mut().find(|e| e.run_id == run_id) {
        let was = e.clone();
        f(e);
        let part = |s: &str| match in_session(s) {
            true => String::new(),
            false => s.to_string(),
        };
        if part(&e.state) != part(&was.state) {
            e.state_at = now();
        }
        if e.action != was.action {
            e.action_at = if e.action.is_empty() {
                String::new()
            } else {
                now()
            };
        }
        if *e != was {
            save(&all);
        }
    }
}

/// The states in which the round's own Claude session is there.
pub(crate) fn in_session(state: &str) -> bool {
    matches!(state, "running" | "asking" | "interrupted")
}

/// Claude's session ended and the round goes on without it, in `state`. What
/// the session did last is over.
pub fn after_session(run_id: &str, state: &str) {
    update(run_id, |e| {
        e.state = state.into();
        e.action.clear();
        e.task.clear();
    });
}

pub fn now() -> String {
    chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
}

/// What a summary means for a run's log and its row: a log line, a plan
/// task that moved, the tokens so far.
pub fn seen(run_id: &str, s: &runner_api::progress::Summary) {
    use runner_api::progress::{StepStatus, Summary};
    if let Some(t) = runlog::summary_line(s) {
        runlog::write(run_id, "step", &t);
    }
    match s {
        Summary::PlanTask {
            task_id, status, ..
        } => update(run_id, |e| {
            let done = *status == StepStatus::Done;
            moved(e, task_id, *status);
            match e.plan.iter_mut().find(|t| t.id == *task_id) {
                Some(t) => {
                    t.done |= done;
                    e.tasks_done = e.plan.iter().filter(|t| t.done).count() as u32;
                }
                None if done => e.tasks_done += 1,
                None => {}
            }
            if *status == StepStatus::Started {
                e.task.clone_from(task_id);
            } else if done && e.task == *task_id {
                e.task.clear();
            }
        }),
        Summary::Usage {
            input_tokens,
            output_tokens,
            cache_read_tokens,
            ..
        } => update(run_id, |e| {
            e.tokens = e.tokens_before + input_tokens + output_tokens;
            if let Some(n) = cache_read_tokens {
                e.reread = e.reread_before + n;
            }
        }),
        Summary::Started { model, .. } => {
            // Claude Code says how much a model holds only as it ends: what
            // an earlier run on the same model was told is this one's too.
            let limit = list()
                .iter()
                .find(|e| e.model == *model && e.context_limit > 0)
                .map_or(0, |e| e.context_limit);
            update(run_id, |e| {
                e.model.clone_from(model);
                // Its copy is set up.
                if e.state == "setting up" {
                    e.state = "running".into();
                }
                e.context_limit = limit;
            });
        }
        _ => {}
    }
}

/// Keeps when a plan task began, was done or got stuck.
fn moved(e: &mut Entry, task: &str, status: runner_api::progress::StepStatus) {
    use runner_api::progress::StepStatus as S;
    if !e.plan.iter().any(|t| t.id == task) {
        return;
    }
    let i = e.moved.iter().position(|m| m.id == task);
    let i = i.unwrap_or_else(|| {
        e.moved.push(Moved {
            id: task.to_string(),
            ..Default::default()
        });
        e.moved.len() - 1
    });
    let m = &mut e.moved[i];
    m.stuck = status == S::Blocked;
    match status {
        S::Started if m.started_at.is_empty() => m.started_at = now(),
        S::Done | S::Skipped => m.done_at = now(),
        _ => {}
    }
}

/// How often what a run does now is written down.
const LIVE_EVERY: Duration = Duration::from_secs(2);

/// What the running round does now and its tokens so far, for the watch. A
/// round changes both many times a second; this keeps the newest every
/// [`LIVE_EVERY`].
#[derive(Debug, Default)]
pub struct Live {
    written: Option<Instant>,
    doing: String,
    tokens: u64,
    limit: u64,
}

impl Live {
    /// `context`: what the session holds and the most it can, in tokens.
    pub fn tell(
        &mut self,
        run_id: &str,
        doing: &str,
        tokens: u64,
        reread: u64,
        context: (u64, u64),
    ) {
        let (used, limit) = context;
        // The limit comes once, with the session's last line.
        let told = limit != self.limit;
        if self.doing == doing && self.tokens == tokens && !told {
            return;
        }
        if !told && self.written.is_some_and(|t| t.elapsed() < LIVE_EVERY) {
            return;
        }
        self.limit = limit;
        self.written = Some(Instant::now());
        self.doing = doing.to_string();
        self.tokens = tokens;
        update(run_id, |e| {
            // Those say what Claude waits for.
            if !matches!(e.state.as_str(), "asking" | "setting up") {
                e.action = runlog::clean(doing);
            }
            e.tokens = e.tokens.max(e.tokens_before + tokens);
            e.reread = e.reread.max(e.reread_before + reread);
            if used > 0 {
                e.context_used = used;
            }
            if limit > 0 {
                e.context_limit = limit;
            }
        });
    }
}

/// A round starts on this machine.
pub fn started(run_id: &str, b: &runner_api::run::Brief) {
    crate::take_session::remember(b);
    let plan: Vec<Task> = b
        .plan
        .iter()
        .chain(b.parts.iter().flat_map(|p| &p.plan))
        .map(|t| Task {
            id: t.id.clone(),
            title: t.title.clone(),
            done: t.done,
        })
        .collect();
    let tasks = plan.len() as u32;
    // What earlier rounds of the run used here stays counted.
    let before = list()
        .into_iter()
        .find(|e| e.run_id == run_id && e.state != "awaiting_start")
        .unwrap_or_default();
    // What an earlier round reported of a task that is still the same one.
    // Where its numbers stood for two tasks each, that isn't known.
    let repeated = runner_api::run::numbers_repeat(before.plan.iter().map(|t| t.id.as_str()));
    let moved = before
        .moved
        .into_iter()
        .filter(|_| !repeated)
        .filter(|m| {
            let of = |plan: &[Task]| plan.iter().find(|t| t.id == m.id).map(|t| t.title.clone());
            of(&plan).is_some() && of(&plan) == of(&before.plan)
        })
        // This round begins it anew.
        .map(|m| Moved { stuck: false, ..m })
        .collect();
    upsert(Entry {
        moved,
        run_id: run_id.to_string(),
        ticket: b.ticket_key.clone(),
        title: b.ticket_title.clone(),
        repo: b.repo.clone(),
        round: b.round,
        kind: b.kind,
        state: "running".into(),
        tasks_done: plan.iter().filter(|t| t.done).count() as u32,
        tasks_total: tasks,
        plan,
        started_at: now(),
        tokens: before.tokens,
        tokens_before: before.tokens,
        reread: before.reread,
        reread_before: before.reread,
        secs_before: before.secs_before + worked(&before.started_at, &before.ended_at),
        ..Default::default()
    });
    runlog::write(run_id, "start", &{
        let n = match tasks {
            0 => String::new(),
            1 => ", 1 task".to_string(),
            n => format!(", {n} tasks"),
        };
        format!("{} on {}{n}", doing(b.kind), crate::view::here())
    });
    runlog::rotate();
}

/// What the runner does for a run before Claude starts (getting the code,
/// the setup command): said as it begins, so a slow one is seen.
pub fn preparing(run_id: &str, what: &str) {
    runlog::write(run_id, "prep", what);
    update(run_id, |e| e.action = runlog::clean(what));
}

/// A round goes on from the work sent before while changes of its run that
/// were never sent are kept here too, in `file`: its log and its row say so.
pub fn also_kept(run_id: &str, file: &std::path::Path) {
    let file = file.display().to_string();
    runlog::write(run_id, "kept", &kept_words(&file));
    update(run_id, |e| e.kept = file);
}

pub fn kept_words(file: &str) -> String {
    format!("Changes kept on this machine may not have been sent. The run doesn't use them: {file}")
}

/// The state a round's end leaves its row in.
pub fn end_state(outcome: runner_api::run::Outcome) -> &'static str {
    use runner_api::run::Outcome;
    match outcome {
        Outcome::Done => "done",
        Outcome::Failed => "failed",
        Outcome::NotReady => "not_ready",
        _ => "stopped",
    }
}

/// A round ended.
pub fn ended(run_id: &str, outcome: runner_api::run::Outcome, code: &str) {
    let state = end_state(outcome);
    let mut kind = RoundKind::default();
    update(run_id, |e| {
        e.state = state.into();
        e.code = code.into();
        e.ended_at = now();
        e.action.clear();
        e.task.clear();
        kind = e.kind;
    });
    let here = here_words(kind, state, code);
    // With the code for whoever looks into it; the screens leave it out.
    let mut words = here.words;
    if let Some(a) = words.get(..1).map(str::to_uppercase) {
        words.replace_range(..1, &a);
    }
    if !code.is_empty() && state != "done" {
        words.push_str(&format!(" ({code})"));
    }
    runlog::write(run_id, "end", &words);
}

/// An offer waits for the person's yes (they ask before each start).
pub fn awaiting(o: &runner_api::poll::Offer) {
    let known = list().into_iter().find(|e| e.run_id == o.run_id);
    // This round is known already: it runs, or it ran.
    if known.as_ref().is_some_and(|e| {
        e.round >= o.round && e.state != "awaiting_start" && !(o.ask && e.code == "R-INTERRUPTED")
    }) {
        return;
    }
    let known = known.unwrap_or_default();
    if known.state == "awaiting_start" && known.round == o.round {
        return;
    }
    upsert(Entry {
        run_id: o.run_id.clone(),
        ticket: o.ticket_key.clone(),
        repo: o.repo.clone(),
        round: o.round,
        kind: o.round_kind,
        state: "awaiting_start".into(),
        code: if o.ask {
            "R-INTERRUPTED".into()
        } else {
            String::new()
        },
        started_at: now(),
        ended_at: now(),
        secs_before: known.secs_before + worked(&known.started_at, &known.ended_at),
        title: known.title,
        plan: known.plan,
        moved: known.moved,
        tasks_done: known.tasks_done,
        tasks_total: known.tasks_total,
        tokens: known.tokens,
        tokens_before: known.tokens,
        reread: known.reread,
        reread_before: known.reread,
        kept: known.kept,
        ..Default::default()
    });
}

// ── What CoderHelm says of them ────────────────────────────────────────

/// The server's last word on each run, by run id.
pub type Known = HashMap<String, RunRow>;

fn known_path() -> std::path::PathBuf {
    home::state_dir().join("run_answers.json")
}

pub fn known() -> Known {
    std::fs::read(known_path())
        .ok()
        .and_then(|b| serde_json::from_slice::<Vec<RunRow>>(&b).ok())
        .unwrap_or_default()
        .into_iter()
        .map(|r| (r.run_id.clone(), r))
        .collect()
}

/// How old the time of an answer may get before the same answer is written
/// again only for its time, in seconds.
const ANSWER_AGE: i64 = 60;

/// When CoderHelm last answered about each run, as the file of its answers
/// says it (RFC 3339), at most [`ANSWER_AGE`] too early.
pub(crate) fn answered_at() -> HashMap<String, String> {
    let all: Vec<serde_json::Value> = std::fs::read(known_path())
        .ok()
        .and_then(|b| serde_json::from_slice(&b).ok())
        .unwrap_or_default();
    let of = |v: &serde_json::Value, k: &str| v[k].as_str().map(str::to_string);
    all.iter()
        .filter_map(|v| Some((of(v, "run_id")?, of(v, "answered_at")?)))
        .collect()
}

/// Keeps new answers beside the old ones: of the runs this machine lists,
/// and of the person's own runs elsewhere. `whole` when `answers` holds all
/// of those, so one that is missing goes.
pub fn learn(answers: &[RunRow], whole: bool) -> Known {
    let mut all = known();
    let before = all.clone();
    let here: Vec<String> = list().into_iter().map(|e| e.run_id).collect();
    all.retain(|id, r| here.contains(id) || (r.mine && !whole));
    for r in answers {
        if r.mine || here.contains(&r.run_id) {
            let mut r = r.clone();
            // True for a moment only, and changing all the time.
            r.live = None;
            all.insert(r.run_id.clone(), r);
        }
    }
    let (mut times, at) = (answered_at(), chrono::Utc::now().timestamp());
    let old = |r: &&RunRow| {
        let t = times.get(&r.run_id).and_then(|t| unix(t)).unwrap_or(0);
        all.contains_key(&r.run_id) && at - t >= ANSWER_AGE
    };
    if all != before || answers.iter().any(|r| old(&r)) {
        for r in answers {
            times.insert(r.run_id.clone(), now());
        }
        let mut v: Vec<&RunRow> = all.values().collect();
        v.sort_by(|a, b| b.run_id.cmp(&a.run_id));
        let v: Vec<serde_json::Value> = v
            .into_iter()
            .map(|r| {
                let mut v = serde_json::to_value(r).unwrap_or_default();
                if let Some(t) = times.get(&r.run_id) {
                    v["answered_at"] = t.as_str().into();
                }
                v
            })
            .collect();
        if let Ok(b) = serde_json::to_vec_pretty(&v) {
            let _ = home::write_private(&known_path(), &b);
        }
    }
    all
}

/// The dashboard's origin for an API server address: CoderHelm's cloud
/// serves the API on `api.` and the app on `app.`; a self-hosted install
/// serves both on one address.
pub fn app_origin(server: &str) -> String {
    let s = server.trim_end_matches('/');
    match s.split_once("://api.") {
        Some((scheme, rest)) => format!("{scheme}://app.{rest}"),
        None => s.to_string(),
    }
}

/// The run page, as the dashboard (and the server's notices) link it:
/// sign-in first when needed.
pub fn link(server: &str, run_id: &str) -> String {
    let id: String = run_id
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_'))
        .collect();
    format!("{}/runs/detail?id={id}", app_origin(server))
}

// ── Rows ───────────────────────────────────────────────────────────────

/// Where a run belongs on the screen.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Group {
    /// The person took it over: its copy here is theirs.
    WithYou,
    /// Waits until the person answers.
    NeedsYou,
    /// Working now.
    Working,
    #[default]
    Recent,
}

/// Where a run stands on the live screen. [`Group`] is what the commands
/// print; it has a run that waits for its checks among the ended ones.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord)]
pub enum Stage {
    WithYou,
    NeedsYou,
    /// Something works on it now, here or elsewhere.
    Working,
    /// It goes on by itself once something else happened ([`Row::waits`]).
    Waiting,
    #[default]
    Ended,
}

/// A state or an ending in words.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Said {
    pub tone: Tone,
    pub words: String,
    /// The same for a narrow terminal, when it is shorter.
    pub short: String,
}

fn say(tone: Tone, words: impl Into<String>, short: impl Into<String>) -> Said {
    let words = words.into();
    let short: String = short.into();
    Said {
        tone,
        short: if short.is_empty() {
            words.clone()
        } else {
            short
        },
        words,
    }
}

/// One row of `coderhelm runs`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct Row {
    pub run_id: String,
    pub ticket: String,
    pub title: String,
    pub repo: String,
    pub state: String,
    pub round: u32,
    pub kind: RoundKind,
    pub group: Group,
    /// What happened, or what it does now, in words.
    pub outcome: String,
    /// [`Entry::kept`], while the file is there.
    #[serde(skip_serializing_if = "String::is_empty")]
    pub kept: String,
    #[serde(skip)]
    pub said: Said,
    /// What it does right now, or asks.
    #[serde(skip_serializing_if = "String::is_empty")]
    pub action: String,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub plan: Vec<Task>,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub task: String,
    pub tasks_done: u32,
    pub tasks_total: u32,
    /// "3 of 7 tasks", or empty when the plan isn't known.
    pub progress: String,
    /// The round's start, for a clock that ticks. Zero once it ended.
    #[serde(skip)]
    pub since: i64,
    /// When it last did something here (a Unix time).
    #[serde(skip)]
    pub at: i64,
    /// Every round on this machine, in seconds, up to when this was read.
    pub seconds: u64,
    pub minutes: u64,
    pub tokens: u64,
    /// Of those, the ones Claude read again from its cache.
    pub tokens_reread: u64,
    pub link: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub pr_url: String,
    /// The status CoderHelm last gave for the run, empty when it hasn't.
    pub status: String,
    /// Where it works: `here`, `cloud`, or another machine's name.
    pub place: String,
    /// Whether it can still move to another place.
    pub can_move: bool,
    /// Whether this machine keeps a log of it.
    pub logged: bool,
    /// Whether it ended in a way it can be tried again from.
    pub can_retry: bool,
    /// Why it ended as it did, in one line, when that is known.
    #[serde(skip_serializing_if = "String::is_empty")]
    pub reason: String,
    /// What it waits for a person to answer (`coderhelm answer`).
    pub questions: Vec<RunQuestion>,
    /// Nothing works on it yet: it waits for its turn.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub queued: bool,
    /// The runs its ticket has, on the ticket's one row ([`by_ticket`]).
    #[serde(skip)]
    pub runs: usize,
    /// An earlier run of the ticket on the row above it.
    #[serde(skip)]
    pub earlier: bool,
    /// Where it stands on the live screen.
    #[serde(skip)]
    pub stage: Stage,
    /// What it waits for, as one sentence, while it is [`Stage::Waiting`].
    #[serde(skip)]
    pub waits: String,
    /// Since when it stands there (a Unix time), 0 when that isn't known.
    #[serde(skip)]
    pub stood: i64,
    /// Its place among the rounds this machine takes next, as CoderHelm says
    /// it: 1 is the next one, 0 when it doesn't say.
    #[serde(skip)]
    pub turn: u32,
    /// Its last sign of life (a Unix time), 0 when it isn't known: what was
    /// last written of it here, else CoderHelm's last news of it.
    #[serde(skip)]
    pub heard: i64,
    /// Where it works now, as [`Row::place`]. A run whose history is here
    /// can have gone on elsewhere.
    #[serde(skip)]
    pub works_at: String,
}

pub(crate) fn unix(at: &str) -> Option<i64> {
    chrono::DateTime::parse_from_rfc3339(at)
        .ok()
        .map(|t| t.timestamp())
}

fn worked(from: &str, to: &str) -> u64 {
    match (unix(from), unix(to)) {
        (Some(a), Some(b)) if b > a => (b - a) as u64,
        _ => 0,
    }
}

/// What a round is for, as work going on.
fn doing(kind: RoundKind) -> &'static str {
    match kind {
        RoundKind::Plan => "Planning",
        RoundKind::Initial | RoundKind::Answer | RoundKind::Continue => "Coding",
        RoundKind::ReviewFix => "Fixing what the review found",
        RoundKind::HumanReview => "Answering the review",
        RoundKind::CiFix => "Fixing the failing check",
        RoundKind::Conflict => "Settling a merge conflict",
    }
}

/// A step of the run elsewhere, as work going on.
pub fn step_words(step: &str) -> &'static str {
    match step.trim().to_ascii_lowercase().as_str() {
        s if s.starts_with("triage") || s.starts_with("plan") => "planning",
        s if s.starts_with("implement") => "coding",
        s if s.starts_with("test") => "testing",
        s if s.starts_with("security") || s.starts_with("review") => "reviewing",
        "pr" => "opening the pull request",
        s if s.starts_with("feedback") => "answering the review",
        s if s.starts_with("ci") => "fixing the failing check",
        _ => "",
    }
}

/// Why a round ended early, from its code.
fn why(code: &str) -> &'static str {
    match code {
        "R-NO-CHANGES" => "nothing was changed",
        "R-NOT-SAVED" => "the work couldn't be committed in the run's copy",
        "R-NO-PLAN" => "no plan came back",
        "R-PLAN-NOT-SENT" | "R-UPLOAD-FAILED" => "the work couldn't be sent",
        "R-PLAN-REFUSED" => "CoderHelm didn't take the plan",
        "R-UPLOAD-REFUSED" => "CoderHelm didn't take the changes",
        "R-SECRET-IN-CHANGE" => "a change held one of your local values",
        "R-WORKTREE" => "the run's copy couldn't be made",
        "R-CLONE-URL" | "R-CLONE-FAILED" => "the repository couldn't be fetched",
        "R-SENT-NOT-GOT" => "the work sent before couldn't be got into the run's copy",
        "R-SENT-CLASHES" => "newer commits change the same lines as the work sent before",
        "R-DISK" | "R-DISK-LOW-MIDRUN" => "the disk is almost full",
        "R-CLAUDE-MISSING" => "Claude Code isn't installed",
        "R-CLAUDE-SIGNED-OUT" => "Claude is signed out",
        "R-CLAUDE-CHANGED" => "Claude's sign-in changed",
        "R-CLAUDE-ERROR" | "R-CLAUDE-EXITED" => "Claude Code stopped with an error",
        "R-KEYSTORE" => "the keychain couldn't be read",
        "R-PRODUCTION-ENV" => "a setting points at production",
        "R-SANDBOX-UNAVAILABLE" => "the sandbox isn't available",
        "R-DENIALS" => "it kept asking for what runs may not do",
        "R-MAX-TURNS" | "R-WALL-TIME" => "it ran out of time",
        "R-SAME-FAILURE" => "the same test kept failing",
        "R-STALL" => "it stopped making progress",
        "R-PLAN-LIMIT" => "your Claude plan reached its limit",
        "R-RUNNER-RESTARTED" => "CoderHelm restarted here",
        "R-PAUSED" => "this machine was paused",
        "R-INTERRUPTED" => "you interrupted it",
        "R-WIPE" => "this machine was removed",
        "R-EPOCH-MOVED" => "the run went on elsewhere",
        "R-MCP-SOCKET" => "the run's tools didn't start",
        "R-GIT-MOVED" => "its copy's git folder changed, so nothing was sent",
        _ => "",
    }
}

/// What this machine alone can say of a run that isn't working here.
fn here_words(kind: RoundKind, state: &str, code: &str) -> Said {
    let w = why(code);
    let with = |what: &str| {
        if w.is_empty() {
            what.to_string()
        } else {
            format!("{what}: {w}")
        }
    };
    match (state, code) {
        (_, "R-HANDED-OVER") => say(Tone::Text, "you took it over", "yours now"),
        ("done", _) if kind == RoundKind::Plan => say(Tone::Good, "planned", ""),
        ("done", _) => say(Tone::Good, "changes sent", ""),
        ("failed", "R-NO-CHANGES") => say(Tone::Text, "nothing was changed", "no change"),
        ("failed", _) => say(Tone::Bad, with("failed"), "failed"),
        ("not_ready", _) => say(Tone::Bad, with("couldn't start here"), "not started"),
        ("stopped", _) => say(Tone::Dim, with("stopped"), "stopped"),
        (other, _) => say(Tone::Dim, other.replace('_', " "), ""),
    }
}

/// How a run that isn't working here went, with CoderHelm's word when it
/// is known: a round done here is one part of the run.
fn ending(e: &Entry, server: Option<&RunRow>) -> Said {
    let here = here_words(e.kind, &e.state, &e.code);
    let Some(s) = server else {
        return here;
    };
    let pr = match s.pr_number {
        0 if s.pr_url.is_empty() => String::new(),
        0 => s
            .pr_url
            .trim_end_matches('/')
            .rsplit('/')
            .next()
            .filter(|n| n.chars().all(|c| c.is_ascii_digit()) && !n.is_empty())
            .map(|n| format!("#{n}"))
            .unwrap_or_default(),
        n => format!("#{n}"),
    };
    let has_pr = !pr.is_empty();
    let pull = format!("pull request {pr}");
    let short_pr = format!("PR {pr}");
    match s.status.as_str() {
        "merged" if has_pr => say(Tone::Good, format!("{pull} merged"), "merged"),
        "merged" => say(Tone::Good, "merged", ""),
        "completed" | "success" if has_pr => say(Tone::Good, pull, short_pr),
        "completed" | "success" => say(Tone::Good, "done", ""),
        "awaiting_ci" if has_pr => say(
            Tone::Good,
            format!("{pull}, waiting for its checks"),
            short_pr,
        ),
        "no_change" => say(Tone::Good, "no change needed", "no change"),
        "covered_by_pr" => say(
            Tone::Good,
            "an open pull request already does it",
            "already done",
        ),
        "cancelled" => say(Tone::Dim, "cancelled", ""),
        "closed" => say(Tone::Dim, "closed", ""),
        "archived" => say(Tone::Dim, "archived", ""),
        // What this run came to; the ticket's newest run says the rest.
        "retried" if matches!(e.state.as_str(), "failed" | "stopped" | "not_ready") => here,
        "retried" => say(Tone::Dim, "tried again", ""),
        "failed" => {
            let reason = if s.reason.is_empty() {
                why(&e.code).to_string()
            } else {
                s.reason.clone()
            };
            if reason.is_empty() {
                say(Tone::Bad, "failed", "")
            } else {
                say(Tone::Bad, format!("failed: {reason}"), "failed")
            }
        }
        "needs_input" | "needs_outside_change" => say(
            Tone::Need,
            if s.reason.is_empty() {
                "waiting for your answer".to_string()
            } else {
                s.reason.clone()
            },
            "needs you",
        ),
        "paused" => say(
            Tone::Dim,
            if s.reason.is_empty() {
                "paused".to_string()
            } else {
                s.reason.clone()
            },
            "paused",
        ),
        "awaiting_setup" => say(Tone::Dim, "waiting for access to be set up", "waiting"),
        "awaiting_change" => say(Tone::Dim, "waiting for another change to merge", "waiting"),
        // Still going, but not here: what this machine did, then where the
        // run is now.
        "running" | "pending" | "queued" | "awaiting_ci" => {
            let step = step_words(&s.step);
            let planned = e.kind == RoundKind::Plan && e.state == "done";
            let did = if has_pr {
                pull
            } else if planned {
                "planned".into()
            } else if e.state == "done" {
                "coded".into()
            } else {
                String::new()
            };
            let next = match step {
                "" | "planning" if planned => "coding comes next".to_string(),
                "" => "CoderHelm goes on".to_string(),
                s => format!("now {s}"),
            };
            let short = if has_pr {
                short_pr
            } else if did.is_empty() {
                "going on".into()
            } else {
                did.clone()
            };
            if did.is_empty() {
                say(
                    Tone::Run,
                    if step.is_empty() {
                        "CoderHelm carries on with it".to_string()
                    } else {
                        format!("CoderHelm is {step}")
                    },
                    short,
                )
            } else {
                say(Tone::Run, format!("{did}, {next}"), short)
            }
        }
        _ => here,
    }
}

fn over(status: &str) -> bool {
    matches!(
        status,
        "merged"
            | "completed"
            | "success"
            | "no_change"
            | "covered_by_pr"
            | "cancelled"
            | "closed"
            | "archived"
            | "retried"
            | "failed"
    )
}

/// Why a run ended as it did: CoderHelm's word, else this machine's.
fn reason_of(e: &Entry, server: Option<&RunRow>) -> String {
    let theirs = server.map(|s| s.reason.trim()).unwrap_or_default();
    if !theirs.is_empty() {
        return theirs.to_string();
    }
    match e.state.as_str() {
        "failed" | "stopped" | "not_ready" => why(&e.code).to_string(),
        _ => String::new(),
    }
}

/// Whether CoderHelm's word on a run can't change any more by itself.
pub fn settled(status: &str) -> bool {
    matches!(
        status,
        "merged" | "no_change" | "cancelled" | "closed" | "archived" | "retried"
    )
}

/// The rows to show: the history, with what the daemon reports now for
/// runs going on (a run the daemon holds is running whatever the history
/// says) and what CoderHelm says of the others. Running first, then what
/// waits for the person, then the rest, each newest first.
pub fn rows(
    history: &[Entry],
    status: Option<&Status>,
    known: &Known,
    server: &str,
    now: i64,
) -> Vec<Row> {
    let live: Vec<&crate::daemon::RunLine> = status
        .filter(|s| !crate::follow::machine_state(Some(s), now).eq("not_running"))
        .map(|s| s.runs.iter().collect())
        .unwrap_or_default();
    let mut out: Vec<Row> = history
        .iter()
        .enumerate()
        .map(|(i, e)| {
            // A round that said how it ended is over, whatever the service
            // last wrote: when it stops, its last report stays for a while.
            let held = live
                .iter()
                .find(|r| r.run_id == e.run_id && e.ended_at.is_empty());
            let says = known.get(&e.run_id);
            let cloud = says.map(|s| s.status.clone()).unwrap_or_default();
            let state = match (held, e.state.as_str()) {
                (
                    Some(_),
                    s @ ("uploading" | "asking" | "setting up" | "interrupted" | "finishing"
                    | "reviewing" | "checking"),
                ) => s.to_string(),
                (Some(_), _) => "running".to_string(),
                // The machine stopped without saying how the round ended.
                (
                    None,
                    "running" | "uploading" | "asking" | "setting up" | "interrupted" | "finishing"
                    | "reviewing" | "checking",
                ) => "stopped".to_string(),
                (None, s) => s.to_string(),
            };
            let e = &Entry {
                state: state.clone(),
                ..e.clone()
            };
            let yes_given = state == "awaiting_start" && crate::cli::yes_given(&e.ticket);
            // A newer run of the ticket took over what this one waited for.
            let newest = !history[..i]
                .iter()
                .any(|x| x.ticket.eq_ignore_ascii_case(&e.ticket));
            let state_waits = state == "awaiting_start";
            let (group, said) = if held.is_some() {
                match state.as_str() {
                    _ if matches!(cloud.as_str(), "cancelled" | "closed") => {
                        (Group::Working, say(Tone::Dim, "Cancelling", ""))
                    }
                    "asking" => (
                        Group::NeedsYou,
                        say(
                            Tone::Need,
                            if e.action.is_empty() {
                                "Claude asks for your permission".to_string()
                            } else {
                                e.action.clone()
                            },
                            "asks you",
                        ),
                    ),
                    "interrupted" => (
                        Group::NeedsYou,
                        say(
                            Tone::Need,
                            "Interrupted. Its work is kept and it waits for you",
                            "interrupted",
                        ),
                    ),
                    "uploading" => (Group::Working, say(Tone::Run, "Sending the changes", "")),
                    "finishing" => (Group::Working, say(Tone::Run, "Finishing the round", "")),
                    "reviewing" => {
                        let what = match e.kind {
                            RoundKind::Plan => "Reviewing the plan",
                            _ => "Reviewing the change",
                        };
                        (Group::Working, say(Tone::Run, what, ""))
                    }
                    "checking" => (Group::Working, say(Tone::Run, "Running the checks", "")),
                    "setting up" => (Group::Working, say(Tone::Run, "Setting up its copy", "")),
                    _ => (Group::Working, say(Tone::Run, doing(e.kind), "")),
                }
            } else if state == "awaiting_start" && !over(&cloud) {
                if yes_given {
                    (Group::Working, say(Tone::Run, "Starting in a moment", ""))
                } else {
                    (
                        Group::NeedsYou,
                        if e.code == "R-INTERRUPTED" {
                            say(
                                Tone::Need,
                                "interrupted, waiting for your yes",
                                "interrupted",
                            )
                        } else {
                            say(Tone::Need, "waiting for your yes", "waits for you")
                        },
                    )
                }
            } else {
                let s = ending(e, says);
                let asks = cloud == "needs_input" && newest;
                (if asks { Group::NeedsYou } else { Group::Recent }, s)
            };
            let total = if e.plan.is_empty() {
                held.map(|r| r.total_tasks as u32)
                    .filter(|t| *t > 0)
                    .unwrap_or(e.tasks_total)
            } else {
                e.plan.len() as u32
            };
            let progress = if total > 0 {
                format!("{} of {total} tasks", e.tasks_done.min(total))
            } else {
                String::new()
            };
            let start = unix(&e.started_at);
            let end = unix(&e.ended_at);
            let running = held.is_some();
            let round = match (start, end) {
                (Some(s), _) if running => (now - s).max(0) as u64,
                (Some(s), Some(x)) if x > s => (x - s) as u64,
                _ => 0,
            };
            let seconds = e.secs_before + round;
            let title = if e.title.is_empty() {
                says.map(|s| s.title.clone()).unwrap_or_default()
            } else {
                e.title.clone()
            };
            Row {
                reason: if group == Group::Recent {
                    reason_of(e, says)
                } else {
                    String::new()
                },
                questions: match says {
                    Some(s) if !running => s.questions.clone(),
                    _ => Vec::new(),
                },
                queued: false,
                runs: 1,
                earlier: false,
                run_id: e.run_id.clone(),
                ticket: e.ticket.clone(),
                title,
                repo: e.repo.clone(),
                round: e.round,
                kind: e.kind,
                group,
                outcome: said.words.clone(),
                kept: e.kept.clone(),
                said,
                action: if running {
                    e.action.clone()
                } else {
                    String::new()
                },
                plan: e.plan.clone(),
                task: e.task.clone(),
                state,
                tasks_done: e.tasks_done,
                tasks_total: total,
                progress,
                since: if running { start.unwrap_or(0) } else { 0 },
                at: end.or(start).unwrap_or(0),
                seconds,
                minutes: seconds / 60,
                tokens: e.tokens,
                tokens_reread: e.reread,
                link: link(server, &e.run_id),
                pr_url: says.map(|s| s.pr_url.clone()).unwrap_or_default(),
                can_move: group == Group::NeedsYou && state_waits,
                status: cloud,
                place: "here".into(),
                logged: true,
                can_retry: held.is_none() && says.is_some_and(|s| s.can_retry),
                stage: Stage::default(),
                waits: String::new(),
                stood: 0,
                turn: 0,
                heard: 0,
                works_at: String::new(),
            }
        })
        .collect();
    for r in &mut out {
        stand(r, known.get(&r.run_id), status, now);
    }
    // The person's runs in CoderHelm's cloud and on their other machines.
    let mut others: Vec<&RunRow> = known
        .values()
        .filter(|r| r.mine && !history.iter().any(|e| e.run_id == r.run_id))
        .collect();
    others.sort_by(|a, b| b.run_id.cmp(&a.run_id));
    let this = status.map(|s| s.machine.as_str()).unwrap_or_default();
    out.extend(others.into_iter().map(|r| {
        let says = r;
        let mut r = elsewhere(r, server, now);
        // It waits for its turn on this machine.
        if !this.is_empty() && r.place == this {
            r.place = "here".into();
        }
        stand(&mut r, Some(says), status, now);
        r
    }));
    // What waits longest is first, what ended last is first; runs that work
    // keep their places.
    in_order(&mut out);
    out
}

/// Why nothing starts on this machine now, as the end of "Waits ...".
fn wait_here(status: Option<&Status>, now: i64) -> String {
    let mac = crate::view::here();
    let Some(s) = status else {
        return format!("until CoderHelm runs on {mac} again");
    };
    match crate::follow::machine_state(Some(s), now) {
        "not_running" => format!("until CoderHelm runs on {mac} again"),
        "offline" => format!("until {mac} reaches CoderHelm again"),
        "paused" => format!("until runs on {mac} aren't paused any more"),
        "not_ready" if s.readiness == [runner_api::Readiness::PlanLimit] => {
            "until your Claude plan's limit resets".to_string()
        }
        "not_ready" => format!("until {mac} is ready for runs again"),
        _ if s.slots > 0 && s.runs.len() >= s.slots as usize => match s.runs.len() {
            1 => format!("for room on {mac}: 1 run going on"),
            n => format!("for room on {mac}: {n} runs going on"),
        },
        _ => format!("for {mac} to pick it up"),
    }
}

/// Says where a run stands, what it waits for and since when.
pub(crate) fn stand(r: &mut Row, says: Option<&RunRow>, status: Option<&Status>, now: i64) {
    let this = status.map(|s| s.machine.as_str()).unwrap_or_default();
    // Where CoderHelm says that it works, which can be another place than
    // the one whose history has it.
    let place = says.map(|s| s.machine.as_str()).unwrap_or_default();
    let turn = || match place {
        "" => "Waits for its turn in CoderHelm's cloud".to_string(),
        m if m == this => format!("Waits {}", wait_here(status, now)),
        m => format!("Waits for {m} to pick it up"),
    };
    let queued =
        says.is_some_and(|s| s.queued || matches!(s.status.as_str(), "pending" | "queued"));
    let pull = match says.map(|s| s.pr_number).unwrap_or(0) {
        0 => "its pull request".to_string(),
        n => format!("pull request #{n}"),
    };
    let reason = says.map(|s| s.reason.trim()).unwrap_or_default();
    let with = |t: &str| {
        if reason.is_empty() {
            t.to_string()
        } else {
            format!("{t}: {reason}")
        }
    };
    (r.stage, r.waits) = match (r.group, r.status.as_str()) {
        (Group::WithYou, _) => (Stage::WithYou, String::new()),
        (Group::NeedsYou, _) => (Stage::NeedsYou, String::new()),
        (Group::Working, _) if r.queued => (Stage::Waiting, turn()),
        (Group::Working, _) if r.since == 0 && says.is_some_and(|s| s.interrupted) => (
            Stage::Waiting,
            match place {
                "" => "Interrupted: it waits for you".to_string(),
                m => format!("Interrupted: it waits for you on {m}"),
            },
        ),
        (Group::Working, _) if r.state == "awaiting_start" => (
            Stage::Waiting,
            format!(
                "You said yes: it starts on {} in a moment",
                crate::view::here()
            ),
        ),
        // The daemon's report is old: whether it still works isn't known.
        (Group::Working, _) => (Stage::Working, String::new()),
        (Group::Recent, "running" | "pending" | "queued") if queued => (Stage::Waiting, turn()),
        (Group::Recent, "running") => (Stage::Working, String::new()),
        (Group::Recent, "awaiting_ci") => {
            (Stage::Waiting, format!("Waits for the checks of {pull}"))
        }
        (Group::Recent, "awaiting_setup") => {
            (Stage::Waiting, with("Waits for access to be set up"))
        }
        (Group::Recent, "awaiting_change") => {
            (Stage::Waiting, with("Waits for another change to merge"))
        }
        (Group::Recent, "needs_outside_change") => (
            Stage::Waiting,
            with("Waits for a change that has to be made elsewhere"),
        ),
        (Group::Recent, "paused") => (Stage::Waiting, with("Paused")),
        (Group::Recent, _) => (Stage::Ended, String::new()),
    };
    r.stood = match r.stage {
        // A run can wait again after it worked, so only CoderHelm knows
        // since when. One that never began waits since it was made.
        Stage::Waiting if r.queued => says
            .and_then(|s| unix(&s.waits_since))
            .or_else(|| {
                let new = matches!(r.status.as_str(), "pending" | "queued");
                (new && r.seconds > 0).then(|| now - r.seconds as i64)
            })
            .unwrap_or(0),
        _ => r.at,
    };
    r.turn = says
        .filter(|_| r.stage == Stage::Waiting)
        .map_or(0, |s| s.place);
    r.works_at = match place {
        _ if r.since > 0 => "here".into(),
        "" => "cloud".into(),
        m if m == this => "here".into(),
        m => m.into(),
    };
    if r.since == 0 && r.stage == Stage::Working {
        r.heard = says.and_then(|s| unix(&s.updated_at)).unwrap_or(0);
    }
}

fn in_order(rows: &mut [Row]) {
    rows.sort_by_key(|r| match r.group {
        Group::WithYou | Group::NeedsYou => (r.group, r.at),
        Group::Working => (r.group, i64::from(r.queued)),
        Group::Recent => (r.group, -r.at),
    });
}

/// The runs that are with the person here, on top, each with what changed
/// in its copy (`files`, by run). A round that began after the takeover is
/// CoderHelm's again.
fn with_you(
    rows: &mut Vec<Row>,
    mine: &[Handed],
    server: &str,
    files: &dyn Fn(&Handed) -> Option<usize>,
) {
    for (i, h) in mine.iter().enumerate() {
        if mine[..i].iter().any(|x| x.run_id == h.run_id) {
            continue;
        }
        let at = unix(&h.at).unwrap_or(0);
        let i = match rows.iter().position(|r| r.run_id == h.run_id) {
            Some(i) if rows[i].since > at => continue,
            Some(i) => i,
            None => {
                rows.push(Row {
                    run_id: h.run_id.clone(),
                    ticket: h.ticket.clone(),
                    repo: h.repo.clone(),
                    round: h.round,
                    link: link(server, &h.run_id),
                    runs: 1,
                    ..Default::default()
                });
                rows.len() - 1
            }
        };
        let r = &mut rows[i];
        r.said = match files(h) {
            Some(0) => say(Tone::Text, "nothing changed yet", ""),
            Some(1) => say(Tone::Text, "1 file changed", ""),
            Some(n) => say(Tone::Text, format!("{n} files changed"), ""),
            None => say(Tone::Text, "yours now", ""),
        };
        r.group = Group::WithYou;
        (r.stage, r.stood) = (Stage::WithYou, at);
        r.waits.clear();
        r.state = "with_you".into();
        r.outcome = r.said.words.clone();
        r.action.clear();
        r.reason.clear();
        r.questions.clear();
        r.place = "here".into();
        r.at = at;
        r.since = 0;
        (r.can_move, r.can_retry, r.queued) = (false, false, false);
    }
    in_order(rows);
}

/// How many files the person changed in a copy. Read once, then again in
/// the background every few seconds: a screen that redraws waits for no
/// large repository.
fn changed_in(h: &Handed) -> Option<usize> {
    type Seen = HashMap<String, (Instant, Option<usize>)>;
    static SEEN: Mutex<Option<Seen>> = Mutex::new(None);
    let put = |h: &Handed, n: Option<usize>| {
        let mut g = SEEN.lock().unwrap_or_else(|e| e.into_inner());
        g.get_or_insert_with(HashMap::new)
            .insert(h.worktree.clone(), (Instant::now(), n));
    };
    let known = {
        let g = SEEN.lock().unwrap_or_else(|e| e.into_inner());
        g.as_ref().and_then(|m| m.get(&h.worktree).copied())
    };
    let Some((at, n)) = known else {
        let n = crate::give::count(h);
        put(h, n);
        return n;
    };
    if at.elapsed() > Duration::from_secs(4) {
        // Its time now, so one look goes on at a time.
        put(h, n);
        let h = h.clone();
        std::thread::spawn(move || put(&h, crate::give::count(&h)));
    }
    n
}

/// One row for each ticket: the runs that work or wait, else the newest one
/// and how it went, which says how many runs the ticket had. The earlier
/// ones come under it for the tickets in `open` (lower case). A run that
/// was only started again never stands for its ticket.
pub fn by_ticket(all: &[Row], open: &HashSet<String>) -> Vec<Row> {
    let key = |r: &Row| r.ticket.to_lowercase();
    let mut out: Vec<Row> = Vec::new();
    let mut done: HashSet<String> = HashSet::new();
    let active: Vec<&Row> = all.iter().filter(|r| r.group != Group::Recent).collect();
    for r in all {
        let k = key(r);
        if r.group == Group::Recent && active.iter().any(|a| key(a) == k) {
            continue;
        }
        let first = done.insert(k.clone());
        let mut rest: Vec<&Row> = all
            .iter()
            .filter(|x| x.group == Group::Recent && key(x) == k)
            .collect();
        // Run ids sort by when their run began.
        rest.sort_by(|a, b| b.run_id.cmp(&a.run_id));
        let mut head = r.clone();
        if r.group == Group::Recent {
            if !first {
                continue;
            }
            let Some(i) = rest.iter().position(|x| x.status != "retried") else {
                continue;
            };
            head = rest.remove(i).clone();
        } else if !first {
            // Two at once: the first one has the earlier ones.
            rest.clear();
        }
        head.runs = 1 + rest.len();
        head.earlier = false;
        out.push(head);
        if open.contains(&k) {
            out.extend(rest.into_iter().map(|x| Row {
                earlier: true,
                runs: 1,
                ..x.clone()
            }));
        }
    }
    // The newest run of a ticket gives it its place among the ended ones.
    let mut blocks: Vec<Vec<Row>> = Vec::new();
    for r in out {
        match blocks.last_mut() {
            Some(b) if r.earlier => b.push(r),
            _ => blocks.push(vec![r]),
        }
    }
    // What still goes on stands above what ended.
    blocks.sort_by_key(|b| match (b[0].stage, b[0].group) {
        (Stage::Ended, Group::Recent) => (Stage::Ended, -b[0].at),
        (s, _) => (s, 0),
    });
    blocks.concat()
}

/// A run that isn't this machine's, from what CoderHelm says of it.
pub fn elsewhere(r: &RunRow, server: &str, now: i64) -> Row {
    let going = matches!(r.status.as_str(), "running" | "pending" | "queued");
    let step = step_words(&r.step);
    let queued = going && !r.interrupted && (r.queued || r.status != "running");
    let said = if queued {
        say(Tone::Dim, "Waiting for its turn", "queued")
    } else if going {
        let mut w = if step.is_empty() { "working" } else { step }.to_string();
        if let Some(c) = w.get_mut(0..1) {
            c.make_ascii_uppercase();
        }
        if r.interrupted {
            say(
                Tone::Need,
                "interrupted, it waits for you there",
                "interrupted",
            )
        } else {
            say(Tone::Run, w, "")
        }
    } else {
        ending(&Entry::default(), Some(r))
    };
    let started = unix(&r.started_at);
    let at = unix(&r.updated_at).or(started).unwrap_or(0);
    let seconds = match started {
        Some(s) if going => (now - s).max(0) as u64,
        _ => 0,
    };
    Row {
        run_id: r.run_id.clone(),
        ticket: if r.ticket.is_empty() {
            r.run_id.chars().take(10).collect()
        } else {
            r.ticket.clone()
        },
        title: r.title.clone(),
        repo: r.repo.clone(),
        state: r.status.clone(),
        group: match r.status.as_str() {
            _ if going => Group::Working,
            "needs_input" if r.mine => Group::NeedsYou,
            _ => Group::Recent,
        },
        outcome: said.words.clone(),
        said,
        at,
        seconds,
        minutes: seconds / 60,
        link: link(server, &r.run_id),
        pr_url: r.pr_url.clone(),
        status: r.status.clone(),
        place: if r.machine.is_empty() {
            "cloud".into()
        } else {
            r.machine.clone()
        },
        can_move: r.can_move,
        can_retry: r.can_retry,
        reason: if going {
            String::new()
        } else {
            reason_of(&Entry::default(), Some(r))
        },
        questions: r.questions.clone(),
        queued,
        runs: 1,
        ..Default::default()
    }
}

/// Where a run works, in words.
pub fn place_words(place: &str) -> String {
    match place {
        "" | "here" => "on this machine".into(),
        "cloud" => "in CoderHelm's cloud".into(),
        m => format!("on {m}"),
    }
}

/// What cancelling a run does to its branch, pull request and ticket.
pub fn cancel_words(r: &Row) -> String {
    let pr = match r.pr_url.trim_end_matches('/').rsplit('/').next() {
        Some(n) if !r.pr_url.is_empty() => format!("Pull request #{n} stays open"),
        _ => "No pull request opens".to_string(),
    };
    let work = if r.since > 0 {
        "Work it hasn't sent yet is kept as a patch on this machine; its log says where."
    } else {
        "It stops at its next step."
    };
    format!(
        "Cancel {}? The run ends and can't go on. {work} {pr}, and its branch and ticket stay as they are.",
        r.ticket
    )
}

impl Row {
    /// "160k tokens": the new ones. What Claude reads again from its cache
    /// is most of the total and costs little of a plan.
    pub fn new_tokens(&self) -> String {
        tokens_words(self.tokens.saturating_sub(self.tokens_reread))
    }
}

/// "416k tokens", empty for none.
pub fn tokens_words(n: u64) -> String {
    if n >= 999_500 {
        format!("{:.1}M tokens", n as f64 / 1_000_000.0)
    } else if n >= 1_000 {
        format!("{}k tokens", (n + 500) / 1_000)
    } else if n > 0 {
        format!("{n} tokens")
    } else {
        String::new()
    }
}

/// "42s", "12m", "1h 05m".
pub fn time_words(secs: u64) -> String {
    match secs {
        0 => String::new(),
        s if s < 60 => format!("{s}s"),
        s if s < 3600 => format!("{}m", s / 60),
        s => format!("{}h {:02}m", s / 3600, (s % 3600) / 60),
    }
}

/// "now", "4m ago", "3h ago", "2d ago".
pub fn ago_words(at: i64, now: i64) -> String {
    match now - at {
        _ if at == 0 => String::new(),
        s if s < 60 => "just now".into(),
        s if s < 3600 => format!("{}m ago", s / 60),
        s if s < 86_400 => format!("{}h ago", s / 3600),
        s => format!("{}d ago", s / 86_400),
    }
}

/// The repository as a person here names it: without its owner while every
/// run has the same one.
pub fn repo_names(rows: &[Row]) -> impl Fn(&str) -> String {
    let mut owners: Vec<String> = rows
        .iter()
        .filter_map(|r| r.repo.split_once('/').map(|(o, _)| o.to_lowercase()))
        .collect();
    owners.sort();
    owners.dedup();
    let one = owners.len() <= 1;
    move |repo: &str| match repo.rsplit_once('/') {
        Some((_, name)) if one => name.to_string(),
        _ => repo.to_string(),
    }
}

pub fn current_rows() -> Vec<Row> {
    rows_with(&known())
}

pub fn rows_with(known: &Known) -> Vec<Row> {
    let cfg = home::Config::load();
    let mut out = rows(
        &list(),
        read_status().as_ref(),
        known,
        &cfg.server(),
        chrono::Utc::now().timestamp(),
    );
    for r in &mut out {
        if r.since > 0 {
            r.heard = runlog::heard(&r.run_id).max(r.since);
        }
        r.logged = r.logged && runlog::path(&r.run_id).exists();
        if !std::path::Path::new(&r.kept).exists() {
            r.kept.clear();
        }
    }
    let mine = crate::handover::waiting();
    with_you(&mut out, &mine, &cfg.server(), &changed_in);
    out
}

/// `coderhelm runs --here [--json]`: this machine's runs alone, with no
/// network.
pub fn cmd_runs(args: &[String]) -> i32 {
    let rows = current_rows();
    if args.iter().any(|a| a == "--json") {
        println!("{}", serde_json::json!({ "runs": rows }));
        return 0;
    }
    let p = Paint::stdout();
    let now = chrono::Utc::now().timestamp();
    style::print(
        &crate::view::runs_page(&rows, None, style::columns(120), now, &p),
        &p,
    );
    0
}

/// The run a ticket key or a run id names: the newest run of that ticket.
pub fn find(history: &[Entry], key: &str) -> Option<Entry> {
    let k = key.trim();
    history
        .iter()
        .find(|e| e.run_id == k)
        .or_else(|| history.iter().find(|e| e.ticket.eq_ignore_ascii_case(k)))
        .cloned()
}

/// `coderhelm logs <ticket|run> [-f | --no-follow] [--full]`. Follows by
/// default while the run is running.
pub fn cmd_logs(key: &str, args: &[String]) -> i32 {
    let Some(e) = find(&list(), key) else {
        eprintln!("No run of {key} on this machine. coderhelm runs lists them.");
        return 1;
    };
    if args.iter().any(|a| a == "--full") {
        match std::fs::read_to_string(runlog::stream_path(&e.run_id)) {
            Ok(s) => print!("{s}"),
            Err(_) => eprintln!("No raw stream kept for this run."),
        }
        return 0;
    }
    let row = || current_rows().into_iter().find(|r| r.run_id == e.run_id);
    let running = || row().is_some_and(|r| r.since > 0);
    let follow = args.iter().any(|a| a == "-f" || a == "--follow")
        || (!args.iter().any(|a| a == "--no-follow") && running());
    let p = Paint::stdout();
    let w = style::columns(usize::MAX);
    if let Some(r) = row() {
        let now = chrono::Utc::now().timestamp();
        if !style::print(&crate::view::log_head(&r, w, now, &p), &p) {
            return 0;
        }
    }
    let mut at = 0u64;
    loop {
        let (lines, next) = runlog::read_from(&e.run_id, at);
        at = next;
        let shown: Vec<Line> = lines
            .iter()
            .flat_map(|l| crate::view::log_line(l, &e.plan, w, &p))
            .collect();
        if !shown.is_empty() && !style::print(&shown, &p) {
            return 0;
        }
        if !follow || (!running() && lines.is_empty()) {
            return 0;
        }
        std::thread::sleep(Duration::from_secs(1));
    }
}

/// The machine's state in one line, with the fix when there is one.
pub fn machine_line(status: Option<&Status>, now: i64) -> String {
    // The same answer Your machine and `coderhelm status` give.
    let v = crate::follow::machine_verdict(status, now);
    match crate::cli::fix_words(&v) {
        Some(f) => format!("{} {f}", v.headline),
        None => v.headline,
    }
}

/// Whether this is a terminal a full screen can be on.
pub fn has_screen() -> bool {
    // A screen reader reads lines as they come, not a screen that redraws.
    std::env::var_os("CODERHELM_SCREEN_READER").is_none_or(|v| v.is_empty() || v == "0")
        && !crate::form::Look::detect(false, None).plain
        && std::io::stdout().is_terminal()
        && std::io::stdin().is_terminal()
}

/// `coderhelm watch`: the machine and every run on it, live. On a terminal
/// it is a full screen where each run is picked and acted on with a key
/// (`crate::watch`); otherwise it prints one line per change.
pub fn cmd_watch(args: &[String]) -> i32 {
    if args.iter().any(|a| a == "--json") {
        return crate::one::cmd_watch_json();
    }
    // One run named: the same as `attach`.
    if args.first().is_some_and(|a| !a.starts_with('-')) {
        return crate::steer_cli::cmd_attach(args);
    }
    if args.iter().any(|a| a == "--plain") || !has_screen() {
        return cmd_watch_plain();
    }
    crate::watch::run(None)
}

/// `coderhelm watch` for a reader that isn't a terminal: one line per
/// change, until the reader goes.
pub fn cmd_watch_plain() -> i32 {
    let mut last: Vec<String> = Vec::new();
    loop {
        let now = chrono::Utc::now();
        let mut lines = vec![machine_line(read_status().as_ref(), now.timestamp())];
        lines.extend(watch_lines(&by_ticket(&current_rows(), &HashSet::new())));
        for l in lines.iter().filter(|l| !last.contains(l)) {
            let at = now.with_timezone(&chrono::Local).format("%H:%M:%S");
            if writeln!(std::io::stdout(), "{at}  {l}").is_err() {
                return 0;
            }
        }
        if std::io::stdout().flush().is_err() {
            return 0;
        }
        last = lines;
        std::thread::sleep(Duration::from_secs(2));
    }
}

/// Each run in one line that only changes when the run does (no clock and
/// no token count in it).
pub fn watch_lines(rows: &[Row]) -> Vec<String> {
    if rows.is_empty() {
        return vec!["Nothing is running. A ticket shows up here as soon as it starts.".into()];
    }
    let name = repo_names(rows);
    rows.iter()
        .filter(|r| r.group != Group::Recent)
        .chain(rows.iter().filter(|r| r.group == Group::Recent).take(5))
        .map(|r| {
            let mut parts = vec![match r.group {
                Group::NeedsYou => format!("needs you: {}", r.said.words),
                Group::WithYou => "with you".to_string(),
                _ => r.said.words.clone(),
            }];
            if r.group == Group::Working && !r.progress.is_empty() {
                parts.push(r.progress.clone());
            }
            if r.place != "here" {
                parts.push(place_words(&r.place));
            }
            parts.push(name(&r.repo));
            let title = if r.title.is_empty() {
                String::new()
            } else {
                format!(
                    "  {}",
                    style::cut(&style::clean(&r.title), 60, &Paint::PLAIN)
                )
            };
            style::clean(&format!("{}{title} · {}", r.ticket, parts.join(" · ")))
        })
        .collect()
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::daemon::RunLine;

    pub const NOW: i64 = 1_800_000_000;
    pub const SERVER: &str = "https://api.coderhelm.com";

    pub fn at(mins_ago: i64) -> String {
        chrono::DateTime::from_timestamp(NOW - mins_ago * 60, 0)
            .unwrap()
            .to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
    }

    pub fn entry(run: &str, ticket: &str, state: &str) -> Entry {
        Entry {
            run_id: run.into(),
            ticket: ticket.into(),
            title: "Let shoppers save a cart for later".into(),
            repo: "fernway/shop".into(),
            round: 1,
            state: state.into(),
            tasks_done: 3,
            tasks_total: 7,
            started_at: at(12),
            ..Default::default()
        }
    }

    pub fn held(run: &str, ticket: &str) -> RunLine {
        RunLine {
            ticket_key: ticket.into(),
            minutes: 12,
            total_tasks: 7,
            run_id: run.into(),
            repo: "fernway/shop".into(),
            round: 1,
            ..Default::default()
        }
    }

    pub fn status(runs: Vec<RunLine>) -> Status {
        Status {
            at: at(0),
            machine: "Priya's MacBook".into(),
            team: "Fernway".into(),
            connected: true,
            runs,
            ..Default::default()
        }
    }

    fn answer(run: &str, status: &str) -> RunRow {
        RunRow {
            run_id: run.into(),
            status: status.into(),
            ..Default::default()
        }
    }

    fn knows(rows: &[RunRow]) -> Known {
        rows.iter().map(|r| (r.run_id.clone(), r.clone())).collect()
    }

    /// What CoderHelm says of some runs: id, status, pull request number.
    pub fn answered(all: &[(&str, &str, u64)]) -> Known {
        let rows: Vec<RunRow> = all
            .iter()
            .map(|(id, s, pr)| RunRow {
                pr_number: *pr,
                pr_url: if *pr > 0 {
                    format!("https://github.com/fernway/shop/pull/{pr}")
                } else {
                    String::new()
                },
                ..answer(id, s)
            })
            .collect();
        knows(&rows)
    }

    fn one(e: Entry, r: Option<RunRow>) -> Row {
        rows(&[e], None, &knows(&Vec::from_iter(r)), SERVER, NOW).remove(0)
    }

    #[test]
    fn links_go_to_the_app() {
        assert_eq!(
            link("https://api.coderhelm.com", "run-1"),
            "https://app.coderhelm.com/runs/detail?id=run-1"
        );
        assert_eq!(
            link("https://coderhelm.acme.example/", "run/../x"),
            "https://coderhelm.acme.example/runs/detail?id=runx"
        );
    }

    #[test]
    fn rows_put_what_waits_first_then_what_runs_then_the_rest() {
        let _h = home::testenv::home("runs-rows");
        let mut done = entry("r0", "FERN-8", "done");
        done.ended_at = at(2);
        done.tokens = 41_000;
        let history = vec![
            done,
            entry("r1", "FERN-12", "running"),
            entry("r2", "FERN-15", "awaiting_start"),
        ];
        let st = status(vec![held("r1", "FERN-12")]);
        let r = rows(&history, Some(&st), &Known::new(), SERVER, NOW);
        let groups: Vec<Group> = r.iter().map(|x| x.group).collect();
        assert_eq!(groups, [Group::NeedsYou, Group::Working, Group::Recent]);
        assert_eq!(r[1].progress, "3 of 7 tasks");
        assert_eq!((r[1].minutes, r[2].minutes), (12, 10));
        assert_eq!(r[1].said.words, "Coding");
        assert_eq!(r[0].said.words, "waiting for your yes");
        assert_eq!(r[1].link, "https://app.coderhelm.com/runs/detail?id=r1");
    }

    #[test]
    fn a_run_the_machine_no_longer_holds_is_not_shown_running() {
        for s in [
            "running",
            "uploading",
            "asking",
            "setting up",
            "finishing",
            "reviewing",
            "checking",
        ] {
            let r = one(entry("r1", "FERN-12", s), None);
            assert_eq!(r.state, "stopped", "{s}");
            assert_eq!(r.group, Group::Recent, "{s}");
        }
    }

    #[test]
    fn a_run_a_person_ended_elsewhere_says_it_is_stopping() {
        let s = status(vec![held("r1", "FERN-12")]);
        for word in ["cancelled", "closed"] {
            let mut known = Known::new();
            known.insert("r1".into(), answer("r1", word));
            let r = rows(
                &[entry("r1", "FERN-12", "running")],
                Some(&s),
                &known,
                SERVER,
                NOW,
            )
            .remove(0);
            assert_eq!(r.outcome, "Cancelling", "{word}");
        }
    }

    #[test]
    fn a_round_that_ended_is_over_while_the_last_report_still_names_it() {
        let mut e = entry("r1", "FERN-12", "stopped");
        e.ended_at = at(1);
        let s = status(vec![held("r1", "FERN-12")]);
        let r = rows(&[e.clone()], Some(&s), &Known::new(), SERVER, NOW).remove(0);
        assert_eq!((r.since, r.state.as_str()), (0, "stopped"));
        // The next round of the run is running again.
        e.state = "running".into();
        e.ended_at.clear();
        let r = rows(&[e], Some(&s), &Known::new(), SERVER, NOW).remove(0);
        assert!(r.since > 0);
    }

    #[test]
    fn a_finished_round_is_not_a_finished_run() {
        let mut plan = entry("r1", "FERN-12", "done");
        plan.kind = RoundKind::Plan;
        // This machine alone knows only its own part.
        assert_eq!(one(plan.clone(), None).outcome, "planned");
        let mut running = answer("r1", "running");
        running.step = "plan".into();
        assert_eq!(
            one(plan.clone(), Some(running.clone())).outcome,
            "planned, coding comes next"
        );
        running.step = "implement".into();
        assert_eq!(
            one(plan.clone(), Some(running.clone())).outcome,
            "planned, now coding"
        );
        running.step = "review".into();
        let coded = entry("r1", "FERN-12", "done");
        assert_eq!(one(coded.clone(), None).outcome, "changes sent");
        let r = one(coded, Some(running));
        assert_eq!(r.outcome, "coded, now reviewing");
        assert_eq!(r.said.tone, Tone::Run);
    }

    #[test]
    fn the_outcome_is_what_coderhelm_says_happened() {
        let e = || entry("r1", "FERN-12", "done");
        let said = |status: &str, pr: u64, reason: &str| {
            let mut a = answer("r1", status);
            a.pr_number = pr;
            a.reason = reason.into();
            let r = one(e(), Some(a));
            (r.outcome, r.said.short, r.said.tone, r.group)
        };
        let good = Tone::Good;
        assert_eq!(
            said("completed", 12, ""),
            (
                "pull request #12".into(),
                "PR #12".into(),
                good,
                Group::Recent
            )
        );
        assert_eq!(said("merged", 12, "").0, "pull request #12 merged");
        assert_eq!(said("no_change", 0, "").0, "no change needed");
        assert_eq!(said("cancelled", 0, "").0, "cancelled");
        let f = said("failed", 0, "The build needs a newer Node");
        assert_eq!(
            (f.0.as_str(), f.1.as_str(), f.2),
            ("failed: The build needs a newer Node", "failed", Tone::Bad)
        );
        let n = said("needs_input", 0, "Answer CoderHelm's question");
        assert_eq!(
            (n.0.as_str(), n.3),
            ("Answer CoderHelm's question", Group::NeedsYou)
        );
        // A pull request known by its address only.
        let mut a = answer("r1", "completed");
        a.pr_url = "https://github.com/fernway/shop/pull/31".into();
        assert_eq!(one(e(), Some(a)).outcome, "pull request #31");
    }

    #[test]
    fn why_a_round_stopped_is_said_in_words() {
        let mut e = entry("r1", "FERN-12", "failed");
        e.code = "R-SAME-FAILURE".into();
        assert_eq!(
            one(e.clone(), None).outcome,
            "failed: the same test kept failing"
        );
        e.state = "stopped".into();
        e.code = "R-HANDED-OVER".into();
        assert_eq!(one(e.clone(), None).outcome, "you took it over");
        // Every code the runner ends a round with has words.
        let src = include_str!("run.rs");
        for code in src.split('"').filter(|s| {
            s.starts_with("R-") && s[2..].chars().all(|c| c.is_ascii_uppercase() || c == '-')
        }) {
            // These three aren't a round's ending with a reason to name.
            if matches!(code, "R-HANDED-OVER" | "R-STOPPED" | "R-REVIEW-OFF") {
                continue;
            }
            assert!(!why(code).is_empty(), "no words for {code}");
        }
    }

    #[test]
    fn an_older_run_of_a_ticket_does_not_wait_for_the_person() {
        let h = vec![
            entry("r2", "FERN-12", "done"),
            entry("r1", "FERN-12", "done"),
        ];
        let k = knows(&[answer("r1", "needs_input"), answer("r2", "completed")]);
        let r = rows(&h, None, &k, SERVER, NOW);
        assert!(r.iter().all(|x| x.group == Group::Recent), "{r:?}");
    }

    #[test]
    fn a_ticket_that_waited_and_ended_elsewhere_stops_waiting() {
        let _h = home::testenv::home("runs-waited");
        let r = one(
            entry("r1", "FERN-12", "awaiting_start"),
            Some(answer("r1", "cancelled")),
        );
        assert_eq!((r.group, r.outcome.as_str()), (Group::Recent, "cancelled"));
    }

    #[test]
    fn a_ticket_or_a_run_id_finds_the_newest_run() {
        let h = vec![
            entry("r2", "FERN-12", "running"),
            entry("r1", "FERN-12", "done"),
        ];
        assert_eq!(find(&h, "fern-12").unwrap().run_id, "r2");
        assert_eq!(find(&h, "r1").unwrap().run_id, "r1");
        assert!(find(&h, "FERN-9").is_none());
    }

    /// The tasks' times, the model and what its session holds are kept as the
    /// round reports them, and what an earlier round on the same model was
    /// told of its size is this one's too.
    #[test]
    fn a_round_keeps_when_its_tasks_moved_and_what_its_session_holds() {
        use runner_api::progress::{StepStatus, Summary};
        let _h = home::testenv::home("runs-moved");
        let model = |m: &str| Summary::Started {
            claude_version: String::new(),
            model: m.into(),
            only_coderhelm_mcp: true,
            requested_model: String::new(),
            model_note: String::new(),
        };
        let mut e = entry("r1", "FERN-12", "running");
        e.plan = vec![Task {
            id: "t1".into(),
            ..Default::default()
        }];
        upsert(e);
        let get = |id: &str| list().into_iter().find(|e| e.run_id == id).unwrap();
        let task = |id: &str, status| {
            let s = Summary::PlanTask {
                task_id: id.into(),
                status,
                note: String::new(),
            };
            seen("r1", &s);
            get("r1").moved
        };
        // One the plan doesn't have isn't a task of it.
        assert!(task("t9", StepStatus::Started).is_empty());
        let began = task("t1", StepStatus::Started);
        assert!(!began[0].started_at.is_empty() && began[0].done_at.is_empty());
        assert!(task("t1", StepStatus::Blocked)[0].stuck);
        let done = task("t1", StepStatus::Done);
        assert!(!done[0].stuck && !done[0].done_at.is_empty());
        assert_eq!(done[0].started_at, began[0].started_at);

        seen("r1", &model("claude-opus-5-6"));
        let mut live = Live::default();
        live.tell("r1", "Editing src/date.ts", 1_000, 0, (900, 0));
        assert!(!get("r1").action_at.is_empty());
        // Right after, the last line: the size isn't lost.
        live.tell("r1", "Editing src/date.ts", 1_000, 0, (950, 1_000_000));
        let e = get("r1");
        assert_eq!((e.context_used, e.context_limit), (950, 1_000_000));
        upsert(entry("r2", "FERN-13", "running"));
        seen("r2", &model("claude-opus-5-6"));
        assert_eq!(get("r2").context_limit, 1_000_000);
        upsert(entry("r3", "FERN-14", "running"));
        seen("r3", &model("claude-sonnet-5-6"));
        assert_eq!(get("r3").context_limit, 0);
    }

    /// Each part of a round has its own start, and Claude's last step ends
    /// with its session. The setup is over once Claude starts.
    #[test]
    fn a_part_of_a_round_says_since_when_it_is() {
        use runner_api::progress::Summary;
        let _h = home::testenv::home("runs-parts");
        home::ensure().unwrap();
        let old = "2026-12-18T14:00:00Z";
        let mut e = entry("r1", "FERN-12", "setting up");
        (e.action, e.task) = ("Running your setup: npm ci".into(), "t1".into());
        e.state_at = old.into();
        upsert(e);
        let get = || find(&list(), "r1").unwrap();
        let model = Summary::Started {
            model: "claude-opus-5-6".into(),
            claude_version: "2.4.0".into(),
            only_coderhelm_mcp: true,
            requested_model: String::new(),
            model_note: String::new(),
        };
        seen("r1", &model);
        assert_eq!(get().state, "running");
        assert_ne!(get().state_at, old);
        // An interrupt is still Claude's session.
        update("r1", |e| e.state_at = old.into());
        update("r1", |e| e.state = "interrupted".into());
        assert_eq!(get().state_at, old);
        update("r1", |e| e.action = "Editing src/date.ts".into());
        after_session("r1", "checking");
        let e = get();
        assert_ne!(e.state_at, old);
        assert!(e.action.is_empty() && e.action_at.is_empty() && e.task.is_empty());
        assert!(
            !e.model.is_empty(),
            "how much it holds is told to later runs"
        );
    }

    #[test]
    fn a_task_that_was_stuck_begins_anew_in_the_next_round() {
        let _h = home::testenv::home("runs-stuck");
        home::ensure().unwrap();
        let mut e = entry("r1", "FERN-12", "stopped");
        e.plan = vec![Task {
            id: "t1".into(),
            title: "Show the date".into(),
            done: false,
        }];
        e.moved = vec![Moved {
            id: "t1".into(),
            started_at: at(9),
            stuck: true,
            ..Default::default()
        }];
        upsert(e);
        let b: runner_api::run::Brief = serde_json::from_value(serde_json::json!({
            "run_id": "r1", "round": 2, "kind": "initial", "ticket_key": "FERN-12",
            "ticket_title": "Show the date", "ticket_body": "", "repo": "fernway/shop",
            "base_branch": "main", "base_sha": "a".repeat(40), "plan_summary": "",
            "plan": [{"id": "t1", "title": "Show the date"}], "answers": [],
            "team_rules": [], "scope": [],
            "limits": {"max_turns": 5, "wall_minutes": 5, "stall_minutes": 5,
                "model": "", "commands": []},
            "brain": {}
        }))
        .unwrap();
        started("r1", &b);
        let m = list().remove(0).moved;
        assert_eq!((m[0].stuck, m[0].started_at.clone()), (false, at(9)));
        // Where two repositories each had a t1, whose time it was isn't known.
        update("r1", |e| e.plan.push(e.plan[0].clone()));
        started("r1", &b);
        assert!(list().remove(0).moved.is_empty());
    }

    #[test]
    fn the_history_keeps_the_newest_runs() {
        let _h = home::testenv::home("runs-history");
        home::ensure().unwrap();
        for i in 0..(KEEP + 5) {
            upsert(entry(&format!("r{i}"), "FERN-1", "done"));
        }
        let all = list();
        assert_eq!(all.len(), KEEP);
        assert_eq!(all[0].run_id, format!("r{}", KEEP + 4));
        update(&all[0].run_id, |e| e.tasks_done = 5);
        assert_eq!(list()[0].tasks_done, 5);
        // The same run again replaces its row.
        upsert(entry(&format!("r{}", KEEP + 4), "FERN-1", "running"));
        assert_eq!(list().len(), KEEP);
        assert_eq!(list()[0].state, "running");
    }

    fn offer(round: u32) -> runner_api::poll::Offer {
        serde_json::from_value(serde_json::json!({
            "offer_id": format!("o{round}"), "run_id": "r1", "round": round,
            "round_kind": "ci_fix", "ticket_key": "FERN-12",
            "repo": "fernway/shop", "expires_at": ""
        }))
        .unwrap()
    }

    #[test]
    fn a_later_round_waits_for_a_yes_and_keeps_the_runs_totals() {
        let _h = home::testenv::home("runs-later-round");
        home::ensure().unwrap();
        let mut e = entry("r1", "FERN-12", "done");
        e.ended_at = at(2);
        e.tokens = 41_000;
        upsert(e);
        // The round that ran isn't offered to the person again.
        awaiting(&offer(1));
        assert_eq!(list()[0].state, "done");
        awaiting(&offer(2));
        let e = &list()[0];
        assert_eq!((e.state.as_str(), e.round), ("awaiting_start", 2));
        assert_eq!((e.tokens, e.secs_before), (41_000, 600));
        assert_eq!(e.title, "Let shoppers save a cart for later");
    }

    #[test]
    fn tokens_and_plan_tasks_add_up_over_the_rounds_here() {
        use runner_api::progress::{StepStatus, Summary};
        let _h = home::testenv::home("runs-tokens");
        home::ensure().unwrap();
        let mut e = entry("r1", "FERN-12", "running");
        e.tokens = 40_000;
        e.tokens_before = 40_000;
        e.plan = vec![
            Task {
                id: "1".into(),
                title: "Add the endpoint".into(),
                done: true,
            },
            Task {
                id: "2".into(),
                title: "Show the date".into(),
                done: false,
            },
        ];
        e.tasks_done = 1;
        upsert(e);
        let step = |id: &str, status| Summary::PlanTask {
            task_id: id.into(),
            status,
            note: String::new(),
        };
        seen("r1", &step("2", StepStatus::Started));
        assert_eq!(list()[0].task, "2");
        // The same task told done twice counts once.
        seen("r1", &step("2", StepStatus::Done));
        seen("r1", &step("2", StepStatus::Done));
        assert_eq!((list()[0].tasks_done, list()[0].task.as_str()), (2, ""));
        let mut live = Live::default();
        live.tell("r1", "Editing src/date.ts", 1_000, 0, (0, 0));
        assert_eq!(list()[0].tokens, 41_000);
        assert_eq!(list()[0].action, "Editing src/date.ts");
        // Within two seconds nothing more is written.
        live.tell("r1", "Running the tests", 2_000, 0, (0, 0));
        assert_eq!(list()[0].action, "Editing src/date.ts");
        seen(
            "r1",
            &Summary::Usage {
                input_tokens: 9_000,
                output_tokens: 1_000,
                turns: 3,
                minutes: 2,
                cache_read_tokens: Some(6_000),
            },
        );
        let e = &list()[0];
        assert_eq!((e.tokens, e.reread), (50_000, 6_000));
    }

    #[test]
    fn the_servers_words_are_kept_for_the_runs_listed_here() {
        let _h = home::testenv::home("runs-known");
        home::ensure().unwrap();
        upsert(entry("r1", "FERN-12", "done"));
        learn(
            &[answer("r1", "completed"), answer("other", "failed")],
            false,
        );
        assert_eq!(known().len(), 1);
        assert_eq!(known()["r1"].status, "completed");
        // With when CoderHelm said it.
        assert!(unix(&answered_at()["r1"]).is_some());
        // The person's own runs elsewhere are kept too, until an answer with
        // all of them leaves one out.
        let mut cloud = answer("c1", "running");
        cloud.mine = true;
        learn(&[cloud], true);
        assert_eq!(known().len(), 2);
        learn(&[], false);
        assert_eq!(known().len(), 2);
        learn(&[], true);
        assert_eq!(known().len(), 1);
        assert_eq!(known()["r1"].status, "completed");
    }

    /// How long a round waits is CoderHelm's to say: a run is older than
    /// the round it waits with.
    #[test]
    fn a_round_waits_since_it_was_made_not_since_its_run_was() {
        let _h = home::testenv::home("runs-line");
        let stood = |status: &str, since: String, place: u32| {
            let says = RunRow {
                mine: true,
                queued: true,
                machine: "Priya's MacBook".into(),
                started_at: at(180),
                waits_since: since,
                place,
                ..answer("q1", status)
            };
            let mut r = elsewhere(&says, SERVER, NOW);
            stand(&mut r, Some(&says), None, NOW);
            assert_eq!(r.stage, Stage::Waiting);
            ((NOW - r.stood) / 60, r.stood, r.turn)
        };
        let (minutes, _, turn) = stood("running", at(14), 2);
        assert_eq!((minutes, turn), (14, 2));
        // An older server says neither, so this doesn't.
        let (_, since, turn) = stood("running", String::new(), 0);
        assert_eq!((since, turn), (0, 0));
    }

    #[test]
    fn the_persons_cloud_runs_stand_beside_this_machines_with_their_place() {
        let _h = home::testenv::home("runs-cloud");
        let mine = |id: &str, status: &str, machine: &str| RunRow {
            mine: true,
            machine: machine.into(),
            step: "implement".into(),
            ticket: format!("FERN-{id}"),
            started_at: at(6),
            updated_at: at(1),
            ..answer(id, status)
        };
        let k = knows(&[
            mine("c1", "running", ""),
            mine("c2", "needs_input", ""),
            mine("c3", "running", "Priya's desktop"),
            answer("c4", "running"),
        ]);
        let r = rows(&[entry("r1", "FERN-12", "done")], None, &k, SERVER, NOW);
        let got: Vec<(&str, Group, &str, u64)> = r
            .iter()
            .map(|x| (x.run_id.as_str(), x.group, x.place.as_str(), x.minutes))
            .collect();
        assert_eq!(
            got,
            [
                ("c2", Group::NeedsYou, "cloud", 0),
                ("c3", Group::Working, "Priya's desktop", 6),
                ("c1", Group::Working, "cloud", 6),
                ("r1", Group::Recent, "here", 0),
            ]
        );
        assert_eq!(r[2].said.words, "Coding");
    }

    #[test]
    fn cancelling_says_what_happens_to_the_branch_the_pull_request_and_the_ticket() {
        let mut r = one(
            entry("r1", "FERN-12", "done"),
            answered(&[("r1", "running", 31)]).remove("r1"),
        );
        let t = cancel_words(&r);
        assert!(t.contains("Pull request #31 stays open"), "{t}");
        assert!(t.contains("branch and ticket stay as they are"), "{t}");
        r.pr_url.clear();
        r.since = NOW;
        let t = cancel_words(&r);
        assert!(t.contains("No pull request opens"), "{t}");
        assert!(t.contains("Work it hasn't sent yet is kept"), "{t}");
    }

    #[test]
    fn numbers_and_times_read_well() {
        assert_eq!(tokens_words(0), "");
        assert_eq!(tokens_words(950), "950 tokens");
        assert_eq!(tokens_words(416_200), "416k tokens");
        assert_eq!(tokens_words(999_700), "1.0M tokens");
        assert_eq!(tokens_words(2_340_000), "2.3M tokens");
        assert_eq!(time_words(42), "42s");
        assert_eq!(time_words(3_900), "1h 05m");
        assert_eq!(ago_words(NOW - 240, NOW), "4m ago");
        assert_eq!(ago_words(NOW, NOW), "just now");
    }

    #[test]
    fn the_owner_shows_only_when_there_are_two() {
        let a = one(entry("r1", "FERN-12", "done"), None);
        let mut b = a.clone();
        assert_eq!(repo_names(&[a.clone(), b.clone()])("fernway/shop"), "shop");
        b.repo = "oakline/shop".into();
        assert_eq!(repo_names(&[a, b])("fernway/shop"), "fernway/shop");
    }

    #[test]
    fn without_a_terminal_each_run_is_one_line() {
        let _h = home::testenv::home("runs-lines");
        let st = status(vec![held("r1", "FERN-12")]);
        let r = rows(
            &[
                entry("r1", "FERN-12", "running"),
                entry("r0", "FERN-8", "done"),
            ],
            Some(&st),
            &Known::new(),
            SERVER,
            NOW,
        );
        assert_eq!(
            watch_lines(&r),
            [
                "FERN-12  Let shoppers save a cart for later · Coding · 3 of 7 tasks · shop",
                "FERN-8  Let shoppers save a cart for later · changes sent · shop"
            ]
        );
        assert!(watch_lines(&[])[0].contains("as soon as it starts"));
    }

    #[test]
    fn the_machine_line_says_why_nothing_would_come() {
        let mut out = status(Vec::new());
        assert!(machine_line(Some(&out), NOW).starts_with("Ready: tickets run on this "));
        out.readiness = vec![runner_api::Readiness::ClaudeSignedOut];
        assert!(
            machine_line(Some(&out), NOW).starts_with("Not running tickets: Claude is signed out")
        );
        assert!(machine_line(None, NOW).contains("service isn't running"));
    }

    #[test]
    fn what_holds_a_run_back_here_is_named() {
        use runner_api::Readiness::{ClaudeSignedOut, PlanLimit};
        let at = chrono::DateTime::from_timestamp(NOW, 0)
            .unwrap()
            .to_rfc3339();
        let mut s = Status {
            at,
            connected: true,
            slots: 2,
            ..Default::default()
        };
        assert_eq!(wait_here(Some(&s), NOW), "for this Mac to pick it up");
        s.readiness = vec![PlanLimit];
        assert_eq!(
            wait_here(Some(&s), NOW),
            "until your Claude plan's limit resets"
        );
        s.readiness = vec![PlanLimit, ClaudeSignedOut];
        assert_eq!(
            wait_here(Some(&s), NOW),
            "until this Mac is ready for runs again"
        );
        s.connected = false;
        assert_eq!(
            wait_here(Some(&s), NOW),
            "until this Mac reaches CoderHelm again"
        );
        assert_eq!(
            wait_here(None, NOW),
            "until CoderHelm runs on this Mac again"
        );
    }
}
