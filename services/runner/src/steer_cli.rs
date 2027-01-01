//! Talking to runs from the terminal: `coderhelm runs` lists the team's
//! newest runs beside this machine's, `coderhelm say <run> "..."` sends a
//! run a message, and `coderhelm attach [run]` follows a run live and
//! sends what the person types, back and forth. Ctrl-C (or Ctrl-D) leaves;
//! the run goes on. For a run working on this machine, attach shows its
//! Claude session's lines too.
//!
//! Every message goes through the run page's own path on the server
//! (`POST /api/runner/runs/{run}/say`), checked as the person's own click:
//! a working run reads it at its next step, a finished run starts a round
//! with it. On a terminal the questions use the arrow-key look of setup
//! (`crate::form`); without one, attach prints a plain stream and reads
//! nothing.

use std::collections::HashMap;
use std::io::{IsTerminal, Write};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use runner_api::asks::{Ask, AskAnswer, AskAnswerBody, AskList};
use runner_api::run_now::CANCEL;
use runner_api::steer::{Conversation, RunRow, RunRows, SayAnswer, SayPost};

use crate::api::{Api, ApiError};
use crate::form::{Keys, Look, Opt, Ui};
use crate::home;

/// What the commands need from the server.
pub trait Talk: Send + Sync {
    fn runs(&self) -> Result<Vec<RunRow>, String>;
    fn say(&self, run: &str, text: &str) -> Result<SayAnswer, String>;
    fn conversation(&self, run: &str, after: &str) -> Result<Conversation, String>;
}

/// The server, as this machine's person.
#[derive(Clone)]
pub struct Remote {
    pub api: Arc<Api>,
    pub dev: String,
    /// The person typed since the server was last told. A screen left open
    /// goes on reading; that isn't the person being there.
    pub typed: Arc<AtomicBool>,
    /// A program asks ([`for_a_program`]).
    pub program: bool,
}

static PROGRAM: AtomicBool = AtomicBool::new(false);

/// What this command reads from here on is for a program that follows runs:
/// each run comes with what it does now, and asking never counts as the
/// person being there.
pub(crate) fn for_a_program() {
    PROGRAM.store(true, Ordering::Relaxed);
}

pub(crate) fn words(e: ApiError) -> String {
    match e {
        ApiError::Refused { body, .. } => body.message,
        other => format!(
            "CoderHelm couldn't be reached ({}). Try again.",
            other.code()
        ),
    }
}

pub(crate) fn clean(id: &str) -> String {
    id.chars()
        .filter(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_'))
        .take(64)
        .collect()
}

/// Why CoderHelm didn't do `what`, and the exit code: 5 when it refused, 6
/// when it isn't known whether it did it. `look` shows that.
pub(crate) fn refusal(e: ApiError, what: &str, look: &str) -> (String, i32) {
    match e {
        // It may have arrived before the connection or the server went.
        ApiError::Net(_) | ApiError::Bad(500..) | ApiError::Refused { status: 500.., .. } => (
            format!("CoderHelm was asked to {what} and didn't say whether it did. Look before you ask again: {look}"),
            6,
        ),
        e => (words(e), 5),
    }
}

pub(crate) fn q(s: &str) -> String {
    s.bytes()
        .map(|b| match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' => (b as char).to_string(),
            _ => format!("%{b:02X}"),
        })
        .collect()
}

/// What a read says of the person: that they typed, once for each time.
fn told(typed: &AtomicBool) -> &'static str {
    if typed.swap(false, Ordering::Relaxed) {
        "&active=1"
    } else {
        ""
    }
}

impl Talk for Remote {
    fn runs(&self) -> Result<Vec<RunRow>, String> {
        let path = match self.program {
            true => "/api/runner/team-runs?now=1",
            false => "/api/runner/team-runs",
        };
        self.api
            .get::<RunRows>(&self.dev, path)
            .map(|r| r.runs)
            .map_err(words)
    }
    fn say(&self, run: &str, text: &str) -> Result<SayAnswer, String> {
        self.api
            .call(
                &self.dev,
                &format!("/api/runner/runs/{}/say", clean(run)),
                &SayPost {
                    text: text.to_string(),
                    ..Default::default()
                },
            )
            .map_err(words)
    }
    fn conversation(&self, run: &str, after: &str) -> Result<Conversation, String> {
        let mut path = format!("/api/runner/runs/{}/conversation", clean(run));
        path.push_str(&format!("?after={}{}", q(after), told(&self.typed)));
        self.api.get(&self.dev, &path).map_err(words)
    }
}

impl Remote {
    fn with_now(&self) -> &'static str {
        if self.program {
            "&now=1"
        } else {
            ""
        }
    }

    /// One run in full. `None` when the server has no such answer, as an
    /// older one.
    pub fn view(&self, run: &str) -> Result<Option<runner_api::run_now::RunView>, String> {
        let path = format!("/api/runner/runs/{}/now", clean(run));
        match self.api.get(&self.dev, &path) {
            Ok(v) => Ok(Some(v)),
            Err(ApiError::Refused { status: 404, .. } | ApiError::Bad(404)) => Ok(None),
            Err(e) => Err(words(e)),
        }
    }

    /// The person's own newest runs and these, as the server has them now.
    /// An older server answers the team's newest runs, none marked `mine`.
    pub fn runs_of(&self, ids: &[String]) -> Result<Vec<RunRow>, String> {
        let ids: Vec<String> = ids
            .iter()
            .take(runner_api::steer::MAX_IDS)
            .map(|i| clean(i))
            .collect();
        self.api
            .get::<RunRows>(
                &self.dev,
                &format!(
                    "/api/runner/team-runs?mine=1&ids={}{}{}",
                    ids.join(","),
                    told(&self.typed),
                    self.with_now()
                ),
            )
            .map(|r| r.runs)
            .map_err(words)
    }

    /// The newest runs a word finds, as on the runs page. A server from
    /// before the search answers the team's newest.
    pub fn matching(&self, word: &str) -> Result<Vec<RunRow>, String> {
        self.api
            .get::<RunRows>(
                &self.dev,
                &format!(
                    "/api/runner/team-runs?q={}{}",
                    q(word.trim()),
                    self.with_now()
                ),
            )
            .map(|r| r.runs)
            .map_err(words)
    }

    /// Tries a run again, as the button on its page does: what CoderHelm says
    /// it does now, or why not, with the exit code ([`refusal`]).
    pub fn retry(&self, run: &str, place: &str) -> Result<String, (String, i32)> {
        let post = runner_api::steer::RetryPost {
            place: place.to_string(),
        };
        match self.api.call::<_, runner_api::steer::RetryAnswer>(
            &self.dev,
            &format!("/api/runner/runs/{}/retry", clean(run)),
            &post,
        ) {
            Ok(a) => Ok(a.status),
            // A server from before this command has no such route.
            Err(ApiError::Refused { status: 404, .. } | ApiError::Bad(404)) => Err((
                "This CoderHelm can't try a run again from here yet. Open the run's page and retry it there."
                    .into(),
                5,
            )),
            Err(e) => Err(refusal(e, "try the run again", &format!("coderhelm show {run}"))),
        }
    }

    /// Answers a run's questions, as its page does. A refusal comes with
    /// the exit code: 6 when it isn't known whether the answer arrived.
    pub fn answer_questions(
        &self,
        run: &str,
        post: &runner_api::steer::AnswerPost,
    ) -> Result<runner_api::steer::AnswerDone, (String, i32)> {
        let path = format!("/api/runner/runs/{}/answer", clean(run));
        match self.api.call(&self.dev, &path, post) {
            // A server from before this command has no such route.
            Err(ApiError::Refused { status: 404, .. } | ApiError::Bad(404)) => Err((
                "This CoderHelm can't take answers from here yet. Open the run's page and answer it there."
                    .into(),
                5,
            )),
            // It may have arrived before the connection or the server went.
            Err(ApiError::Net(_) | ApiError::Bad(500..) | ApiError::Refused { status: 500.., .. }) => Err((
                format!("CoderHelm didn't say whether it got the answer. Look before you send it again: coderhelm show {run}"),
                6,
            )),
            r => r.map_err(|e| (words(e), 5)),
        }
    }

    /// Starts a ticket on this machine.
    pub fn start(&self, ticket: &str) -> Result<runner_api::steer::StartAnswer, String> {
        let post = runner_api::steer::StartPost {
            ticket: ticket.trim().to_string(),
        };
        match self.api.call(&self.dev, "/api/runner/start", &post) {
            Err(ApiError::Refused {
                status: 404,
                ref body,
                ..
            }) if body.message.is_empty() => Err(NO_START.into()),
            Err(ApiError::Bad(404)) => Err(NO_START.into()),
            r => r.map_err(words),
        }
    }

    /// Ends a run; answers as [`Remote::retry`] does.
    pub fn cancel(&self, run: &str) -> Result<String, (String, i32)> {
        match self.api.call::<_, runner_api::steer::CancelAnswer>(
            &self.dev,
            &format!("/api/runner/runs/{}/cancel", clean(run)),
            &serde_json::json!({}),
        ) {
            Ok(a) => Ok(a.status),
            // A server from before this key has no such route.
            Err(ApiError::Refused { status: 404, .. } | ApiError::Bad(404)) => Err((
                "This CoderHelm can't cancel a run from here yet. Open the run's page and cancel it there."
                    .into(),
                5,
            )),
            Err(e) => Err(refusal(e, "cancel the run", &format!("coderhelm show {run}"))),
        }
    }

    pub fn asks(&self) -> Result<Vec<Ask>, String> {
        self.api
            .call::<_, AskList>(&self.dev, "/api/runner/asks", &serde_json::json!({}))
            .map(|l| l.asks)
            .map_err(words)
    }

    /// Answers what Claude asks; says what that did.
    pub fn answer(&self, a: &Ask, answer: AskAnswer) -> Result<String, String> {
        let done: Ask = self
            .api
            .call(
                &self.dev,
                &format!(
                    "/api/runner/runs/{}/asks/{}/answer",
                    clean(&a.run_id),
                    clean(&a.ask_id)
                ),
                &AskAnswerBody { answer },
            )
            .map_err(words)?;
        let said = crate::asks::answered(done.answer);
        Ok(if done.note.is_empty() {
            said.to_string()
        } else {
            format!("{said} {}", done.note)
        })
    }
}

/// The server for this machine's person, when the machine is set up.
pub fn remote_of(cfg: &home::Config) -> Option<Remote> {
    if !cfg.enrolled() {
        return None;
    }
    Some(Remote {
        api: Arc::new(Api::new(cfg).ok()?),
        dev: cfg.device_id.clone(),
        typed: Arc::new(AtomicBool::new(!PROGRAM.load(Ordering::Relaxed))),
        program: PROGRAM.load(Ordering::Relaxed),
    })
}

fn remote() -> Result<Remote, i32> {
    let cfg = home::Config::load();
    if !cfg.enrolled() {
        eprintln!(
            "{}",
            cfg.not_connected("This machine isn't set up for CoderHelm. Run: coderhelm setup")
        );
        return Err(1);
    }
    match Api::new(&cfg) {
        Ok(a) => Ok(Remote {
            api: Arc::new(a),
            dev: cfg.device_id.clone(),
            typed: Arc::new(AtomicBool::new(!PROGRAM.load(Ordering::Relaxed))),
            program: PROGRAM.load(Ordering::Relaxed),
        }),
        Err(e) => {
            eprintln!("{e}");
            Err(1)
        }
    }
}

/// A status in words.
pub fn status_word(s: &str) -> String {
    match s {
        "running" => "working".into(),
        "awaiting_ci" => "waiting for CI".into(),
        "needs_input" => "needs you".into(),
        "completed" | "success" => "done".into(),
        other => other.replace('_', " "),
    }
}

/// The team's runs, one line each.
pub fn rows_text(rows: &[RunRow]) -> String {
    if rows.is_empty() {
        return "No runs on your team yet.\n".into();
    }
    let tw = rows
        .iter()
        .map(|r| r.ticket.chars().count())
        .max()
        .unwrap_or(0)
        .clamp(4, 14);
    let mut s = String::new();
    for r in rows {
        let title: String = r.title.chars().take(48).collect();
        s.push_str(&format!(
            "{:<tw$}  {:<15}  {:<48}  {}\n",
            r.ticket.chars().take(14).collect::<String>(),
            status_word(&r.status),
            title,
            r.run_id
        ));
    }
    s
}

/// The run a word names among `rows`: its id, a ticket key, or the start
/// of an id (six characters at least, one run only). Anything else is
/// taken as a run id as typed.
pub fn resolve(rows: &[RunRow], key: &str) -> String {
    let k = key.trim();
    if let Some(r) = rows.iter().find(|r| r.run_id == k) {
        return r.run_id.clone();
    }
    if let Some(r) = rows.iter().find(|r| r.ticket.eq_ignore_ascii_case(k)) {
        return r.run_id.clone();
    }
    if k.len() >= 6 {
        let m: Vec<&RunRow> = rows
            .iter()
            .filter(|r| r.run_id.to_lowercase().starts_with(&k.to_lowercase()))
            .collect();
        if m.len() == 1 {
            return m[0].run_id.clone();
        }
    }
    crate::runs::find(&crate::runs::list(), k)
        .map(|e| e.run_id)
        .unwrap_or_else(|| k.to_string())
}

/// What attach has shown, so each line shows once.
#[derive(Debug, Default)]
pub struct Follow {
    pub cursor: String,
    status: String,
    /// Per message: (taken shown, reply shown).
    seen: HashMap<String, (bool, bool)>,
}

fn hhmm(at: &str) -> String {
    chrono::DateTime::parse_from_rfc3339(at)
        .map(|t| t.with_timezone(&chrono::Local).format("%H:%M").to_string())
        .unwrap_or_default()
}

impl Follow {
    /// The lines new in `c`, oldest first.
    pub fn lines(&mut self, c: &Conversation) -> Vec<String> {
        let mut out: Vec<(String, String)> = Vec::new();
        for n in &c.notes {
            if n.at.as_str() > self.cursor.as_str() {
                let text = match crate::work::elsewhere(&n.text, &n.at, 0).map(|i| i.what) {
                    // A command in words needs none before them.
                    Some(crate::work::What::Tool { on, full, .. }) if !full.is_empty() => on,
                    Some(crate::work::What::Tool { verb, on, .. }) => format!("{verb} {on}"),
                    _ => n.text.clone(),
                };
                out.push((n.at.clone(), format!("{}  {text}", hhmm(&n.at))));
            }
        }
        for m in &c.messages {
            let who = if m.by_name.is_empty() {
                "A teammate"
            } else {
                &m.by_name
            };
            let e = self.seen.entry(m.id.clone()).or_insert_with(|| {
                out.push((m.at.clone(), format!("{}  {who}: {}", hhmm(&m.at), m.text)));
                (false, false)
            });
            if !m.picked_at.is_empty() && !e.0 {
                e.0 = true;
                let what = match m.picked_by.as_str() {
                    "fix_round" => {
                        "CoderHelm started a round on the pull request with it".to_string()
                    }
                    "retry" => {
                        format!("CoderHelm went on in a new run with it: {}", m.followup_run)
                    }
                    "pr_round" => String::new(),
                    _ => "CoderHelm read it".to_string(),
                };
                if !what.is_empty() {
                    out.push((
                        m.picked_at.clone(),
                        format!("{}  {what}", hhmm(&m.picked_at)),
                    ));
                }
            }
            if !m.reply.is_empty() && !e.1 {
                e.1 = true;
                out.push((
                    m.picked_at.clone() + "~",
                    format!("{}  CoderHelm: {}", hhmm(&m.picked_at), m.reply),
                ));
            }
        }
        if !self.status.is_empty() && c.status != self.status {
            out.push(("~".into(), format!("Now {}", status_word(&c.status))));
        }
        self.status.clone_from(&c.status);
        if c.cursor > self.cursor {
            self.cursor.clone_from(&c.cursor);
        }
        out.sort_by(|a, b| a.0.cmp(&b.0));
        out.into_iter().map(|(_, l)| l).collect()
    }
}

/// What `coderhelm runs --json` prints. Without the team's runs, `team` is
/// null and `team_error` says why, so a script never takes that for "none".
/// The command then ends with 1. A machine that isn't set up says so on stderr.
/// `all` has both lists as one, each run once, with what it does now. When
/// the person's own runs weren't read (`own`), `team_error` says that too.
fn runs_json<L: serde::Serialize>(
    local: &L,
    team: Option<Result<Vec<RunRow>, String>>,
    own: Option<String>,
    all: Vec<serde_json::Value>,
) -> serde_json::Value {
    let mut v = serde_json::json!({ "version": 1, "runs": local, "team": null, "all": all });
    match team {
        Some(Ok(mut rows)) => {
            rows.iter_mut().for_each(|r| r.live = None);
            v["team"] = serde_json::to_value(rows).unwrap_or_default()
        }
        Some(Err(why)) => v["team_error"] = why.into(),
        None => {}
    }
    if let (Some(why), None) = (own, v.get("team_error")) {
        v["team_error"] = why.into();
    }
    v
}

/// `coderhelm runs`: this machine's runs as before, then the team's.
pub fn cmd_runs(args: &[String]) -> i32 {
    if args.iter().any(|a| a == "--here") {
        return crate::runs::cmd_runs(args);
    }
    let json = args.iter().any(|a| a == "--json");
    if json {
        for_a_program();
    }
    let local = crate::runs::current_rows();
    let remote = remote().ok();
    let team = remote.as_ref().map(|r| r.runs());
    if json {
        let mut answered = matches!(team, Some(Ok(_)));
        // The team's newest may leave out the person's own and this
        // machine's: those are asked for by name.
        let here: Vec<String> = crate::runs::list().into_iter().map(|e| e.run_id).collect();
        let own = remote.filter(|_| answered).map(|r| r.runs_of(&here));
        let (own, unread) = match own {
            Some(Ok(rows)) => (rows, None),
            Some(Err(why)) => (Vec::new(), Some(why)),
            None => (Vec::new(), None),
        };
        answered &= unread.is_none();
        let newest = team.iter().flatten().flatten().cloned().collect();
        let all = crate::now::all(own, newest);
        println!("{}", runs_json(&local, team, unread, all));
        return i32::from(!answered);
    }
    let trouble = match &team {
        Some(Err(e)) => Some(e.clone()),
        _ => None,
    };
    let rows = team.and_then(Result::ok);
    // What the server just said of this machine's runs is the newest word.
    let local = match &rows {
        Some(rows) => crate::runs::rows_with(&crate::runs::learn(rows, false)),
        None => local,
    };
    let cfg = home::Config::load();
    let server = cfg.server();
    let p = crate::style::Paint::stdout();
    let page = crate::view::runs_page(
        &local,
        rows.as_ref()
            .map(|r| crate::view::Team {
                runs: r,
                server: &server,
            })
            .as_ref(),
        crate::style::columns(120),
        chrono::Utc::now().timestamp(),
        &p,
    );
    crate::style::print(&page, &p);
    if let Some(e) = trouble {
        eprintln!("{e}");
    }
    0
}

/// `coderhelm cancel <run> [--yes] [--json]`.
pub fn cmd_cancel(args: &[String]) -> i32 {
    let has = |f: &str| args.iter().any(|a| a == f);
    let json = has("--json");
    let Some(key) = args.iter().find(|a| !a.starts_with('-')) else {
        eprintln!("Which run? coderhelm cancel FERN-12 (coderhelm runs lists them)");
        return 2;
    };
    let r = match remote() {
        Ok(r) => r,
        Err(c) => return c,
    };
    let asked = found(&r, key);
    let trouble = asked.as_ref().err().cloned();
    let team = asked.unwrap_or_default();
    let works = |x: &RunRow| {
        let can = x.live.as_ref().map(|l| l.can.iter().any(|c| c == CANCEL));
        can.unwrap_or(x.status == "running") || crate::handover::mine(&x.run_id).is_some()
    };
    let run = match of_ticket(&team, key, works)[..] {
        [] => resolve(&team, key),
        [one] => one.run_id.clone(),
        ref more => return which(key, "can be cancelled", ids_of(more)),
    };
    let found = team.iter().any(|x| x.run_id == run)
        || crate::runs::list().iter().any(|e| e.run_id == run)
        || crate::handover::mine(&run).is_some();
    if !found {
        return crate::talk::failed(match trouble {
            Some(why) => (why, 3),
            None => (
                format!("No run {key}. coderhelm runs lists them. An older one goes by the id at the end of its page's address."),
                4,
            ),
        });
    }
    if !has("--yes") && !has("-y") {
        let now = chrono::Utc::now().timestamp();
        let row = crate::runs::rows_with(&crate::runs::learn(&team, false))
            .into_iter()
            .find(|x| x.run_id == run)
            .or_else(|| {
                let x = team.iter().find(|x| x.run_id == run)?;
                Some(crate::runs::elsewhere(
                    x,
                    &home::Config::load().server(),
                    now,
                ))
            })
            .unwrap_or_else(|| crate::runs::Row {
                ticket: key.clone(),
                ..Default::default()
            });
        eprintln!("{}", crate::runs::cancel_words(&row));
        if json || !std::io::stdin().is_terminal() {
            eprintln!("Nothing was cancelled. To cancel it: coderhelm cancel {key} --yes");
            return 2;
        }
        eprint!("Cancel it? [y/N] ");
        let mut a = String::new();
        let _ = std::io::stdin().read_line(&mut a);
        if !matches!(a.trim(), "y" | "Y" | "yes") {
            eprintln!("Not cancelled.");
            return 1;
        }
    }
    // One the person has: their copy is said, and stays.
    let theirs = crate::handover::mine(&run).is_some();
    let done = if theirs {
        crate::own_tickets::let_go(&r, key, &run)
    } else {
        r.cancel(&run).map(|_| format!("Cancelling {key}."))
    };
    let more = serde_json::json!({"cancelled": done.is_ok()});
    let done = done.map(|said| ("cancelled".to_string(), said));
    went(&run, "", json, more, done)
}

/// The newest run `key` names: a run id, its start, or a ticket.
fn newest_of(rows: &[RunRow], key: &str) -> Option<RunRow> {
    let k = key.trim().to_lowercase();
    rows.iter()
        .filter(|r| {
            r.ticket.to_lowercase() == k
                || r.run_id.to_lowercase() == k
                || (k.len() >= 6 && r.run_id.to_lowercase().starts_with(&k))
        })
        // Run ids sort by when they were made.
        .max_by(|a, b| a.run_id.cmp(&b.run_id))
        .cloned()
}

/// The runs of the ticket `key` that `fits` holds for, the newest first.
fn of_ticket<'a>(rows: &'a [RunRow], key: &str, fits: impl Fn(&RunRow) -> bool) -> Vec<&'a RunRow> {
    let named = |r: &&RunRow| r.ticket.eq_ignore_ascii_case(key.trim()) && fits(r);
    let mut v: Vec<&RunRow> = rows.iter().filter(named).collect();
    v.sort_by(|a, b| b.run_id.cmp(&a.run_id));
    v.dedup_by(|a, b| a.run_id == b.run_id);
    v
}

fn ids_of<'a>(rows: &[&'a RunRow]) -> Vec<(&'a str, &'a str)> {
    let one = |r: &&'a RunRow| (r.run_id.as_str(), r.repo.as_str());
    rows.iter().map(one).collect()
}

/// That a ticket's name isn't enough: its runs that `what`, by id and
/// repository.
pub(crate) fn name_one(key: &str, what: &str, runs: &[(&str, &str)]) -> String {
    let each = runs.iter().map(|(id, repo)| format!("\n  {id}  {repo}"));
    let why = format!("{key} has {} runs that {what}. Name one:", runs.len());
    why + &each.collect::<String>()
}

fn which(key: &str, what: &str, runs: Vec<(&str, &str)>) -> i32 {
    crate::talk::failed((name_one(key, what, &runs), 2))
}

/// `coderhelm retry <run> [--here|--cloud] [--json]`.
pub fn cmd_retry(args: &[String]) -> i32 {
    let has = |f: &str| args.iter().any(|a| a == f);
    let Some(key) = args.iter().find(|a| !a.starts_with('-')) else {
        eprintln!("Which run? coderhelm retry FERN-12 (coderhelm runs lists them)");
        return 2;
    };
    let place = match (has("--here"), has("--cloud")) {
        (true, true) => {
            eprintln!("--here or --cloud, not both.");
            return 2;
        }
        (true, _) => "here",
        (_, true) => "cloud",
        _ => "",
    };
    let r = match remote() {
        Ok(r) => r,
        Err(c) => return c,
    };
    let rows = found(&r, key).map(|mut rows| {
        // The runs this machine worked on, whatever the search answers.
        rows.extend(crate::runs::list().into_iter().map(|e| RunRow {
            run_id: e.run_id,
            ticket: e.ticket,
            ..Default::default()
        }));
        rows
    });
    if let Ok(rows) = &rows {
        // The newest one goes, unless an older one could go as well.
        let can = of_ticket(rows, key, |x| x.can_retry);
        let newest = newest_of(rows, key).is_some_and(|x| can.iter().any(|c| c.run_id == x.run_id));
        if newest && can.len() > 1 {
            return which(key, "can be tried again", ids_of(&can));
        }
    }
    let (run, ticket) = match rows.as_ref().map(|rows| newest_of(rows, key)) {
        Ok(Some(x)) => (x.run_id, x.ticket),
        Ok(None) => {
            eprintln!("No run of {key} found. An older one goes by the id at the end of its page's address.");
            return 4;
        }
        Err(e) => {
            eprintln!("{e}");
            return 3;
        }
    };
    let done = r.retry(&run, place);
    let more = serde_json::json!({"retried": done.is_ok()});
    let said = format!("Trying {ticket} again. The new run shows in a moment: coderhelm runs");
    let done = done.map(|status| (status, said));
    went(&run, &ticket, has("--json"), more, done)
}

/// Prints how what was asked of one run went: its state now and the words
/// for a person; or why it didn't, on standard error too, and the exit code.
/// The JSON has `more` beside those.
fn went(
    run: &str,
    ticket: &str,
    json: bool,
    more: serde_json::Value,
    done: Result<(String, String), (String, i32)>,
) -> i32 {
    if json {
        let mut v = more;
        v["version"] = 1.into();
        v["run_id"] = run.into();
        crate::talk::put(&mut v, "ticket", ticket);
        v["error"] = done.as_ref().err().map(|(why, _)| why.as_str()).into();
        if let Ok((status, _)) = &done {
            v["status"] = status.as_str().into();
        }
        println!("{v}");
    }
    match done {
        Ok((_, said)) => {
            if !json {
                println!("{said}");
            }
            0
        }
        Err(why) => crate::talk::failed(why),
    }
}

/// [`went`] for a command on a run of this machine.
fn went_here(
    row: &crate::runs::Row,
    json: bool,
    done: Result<(&str, String), (String, i32)>,
) -> i32 {
    let said = done.as_ref().ok().map(|(_, said)| said.clone());
    let more = serde_json::json!({"done": done.is_ok(), "said": said});
    let done = done.map(|(status, said)| (status.to_string(), said));
    went(&row.run_id, &row.ticket, json, more, done)
}

const NO_START: &str =
    "This CoderHelm can't start a ticket from here yet. Start it from the ticket or the dashboard.";

/// Sends a run a message. One that works on this machine gets it straight
/// away too, instead of with the server's next answer.
pub fn tell(
    r: &dyn Talk,
    run: &str,
    text: &str,
    now: bool,
    works_here: bool,
) -> Result<String, String> {
    let a = r.say(run, text)?;
    let Some(m) = a.message.clone().filter(|_| works_here && a.run_id == run) else {
        return Ok(a.said);
    };
    let order = crate::orders::Order::Say {
        message: Box::new(m),
        now,
    };
    match crate::orders::give(run, &order) {
        Ok(()) if now => Ok("Sent. It reads it now.".into()),
        Ok(()) => Ok("Sent. It reads it after this step.".into()),
        // The server holds it: it comes with the next lease.
        Err(_) => Ok(a.said),
    }
}

/// What a run on this machine changed so far, as a diff against where it
/// started. Its copy, branch and index stay as they are.
pub fn changes_text(run: &str, colour: bool) -> Result<String, String> {
    changes(run, colour, true)
}

/// The files a run on this machine changed so far, one a line.
pub fn changed_files(run: &str) -> Result<String, String> {
    changes(run, false, false)
}

/// How long a program that asks again gets the same [`changed_files`], in
/// seconds: git looks through the whole copy for them.
const SAME_FILES: i64 = 10;

/// [`changed_files`] for a program that follows the run.
pub fn changed_files_lately(run: &str) -> Option<String> {
    let kept = home::runs_state_dir().join(run).join("changed.json");
    let now = chrono::Utc::now().timestamp();
    let files = lately(&kept, now).or_else(|| {
        let files = differs(run, false, false).ok()?;
        if let Ok(b) = serde_json::to_vec(&(now, &files)) {
            let _ = home::write_private(&kept, &b);
        }
        Some(files)
    })?;
    (!files.trim().is_empty()).then_some(files)
}

fn lately(kept: &std::path::Path, now: i64) -> Option<String> {
    let b = std::fs::read(kept).ok()?;
    let (at, files): (i64, String) = serde_json::from_slice(&b).ok()?;
    (0..SAME_FILES).contains(&(now - at)).then_some(files)
}

fn changes(run: &str, colour: bool, patch: bool) -> Result<String, String> {
    let text = differs(run, colour, patch)?;
    if text.trim().is_empty() {
        return Err("It hasn't changed any file yet.".into());
    }
    Ok(text)
}

/// What git says of the copy against where it started, empty when nothing
/// changed.
fn differs(run: &str, colour: bool, patch: bool) -> Result<String, String> {
    let none = || "This machine has no copy of that run to read.".to_string();
    let j: crate::run::Journal = std::fs::read(crate::run::journal_path(run))
        .ok()
        .and_then(|b| serde_json::from_slice(&b).ok())
        .ok_or_else(none)?;
    let copy = std::path::PathBuf::from(&j.worktree);
    if j.base_sha.is_empty() || !copy.is_dir() {
        return Err(none());
    }
    let unread = |_| "Its copy couldn't be read just now. Try again.".to_string();
    let tip = crate::git::snapshot(&copy, &home::runs_state_dir().join(run), "changes")
        .map_err(unread)?;
    let mut args = vec![
        "diff".to_string(),
        "--no-ext-diff".into(),
        "--no-textconv".into(),
        if patch {
            "--patch-with-stat"
        } else {
            "--numstat"
        }
        .into(),
        format!("--color={}", if colour { "always" } else { "never" }),
        j.base_sha.clone(),
        tip,
        "--".into(),
        ".".into(),
    ];
    // The person's own local files in the copy aren't the run's work.
    for f in crate::project::brought_of(run) {
        args.push(format!(":(exclude,literal){f}"));
    }
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    crate::git::out(&copy, &args).map_err(unread)
}

/// The team's runs `key` may name: its newest ones, and older ones by their
/// whole id or their ticket.
fn found(r: &Remote, key: &str) -> Result<Vec<RunRow>, String> {
    let mut rows = r.runs()?;
    let by_id = |rows: &[RunRow], id: &str| rows.iter().any(|x| x.run_id == id);
    let add = |rows: &mut Vec<RunRow>, more: Vec<RunRow>| {
        for x in more {
            if !by_id(rows, &x.run_id) {
                rows.push(x);
            }
        }
    };
    if key.len() == 26 && !by_id(&rows, key) {
        add(&mut rows, r.runs_of(&[key.to_string()])?);
    }
    if !by_id(&rows, key) {
        add(&mut rows, r.matching(key)?);
    }
    Ok(rows)
}

/// The run that stands for its ticket: one that works or waits before one
/// that ended, then the newest. Run ids sort by when they were made.
fn standing(rows: impl Iterator<Item = crate::runs::Row>) -> Option<crate::runs::Row> {
    rows.max_by_key(|r| (r.group != crate::runs::Group::Recent, r.run_id.clone()))
}

fn is_named(r: &crate::runs::Row, key: &str) -> bool {
    r.run_id == key || r.ticket.eq_ignore_ascii_case(key)
}

/// Every run `key` names as CoderHelm has it now, or the words and the exit
/// code: 3 when it couldn't be asked.
pub(crate) fn all_named(key: &str) -> Result<Vec<crate::runs::Row>, (String, i32)> {
    let cfg = home::Config::load();
    let Some(r) = remote_of(&cfg) else {
        let set_up = "This machine isn't set up for CoderHelm. Run: coderhelm setup";
        return Err((cfg.not_connected(set_up).to_string(), 1));
    };
    let team = found(&r, key).map_err(|e| (e, 3))?;
    let run = resolve(&team, key);
    let now = chrono::Utc::now().timestamp();
    let rows: Vec<_> = (team.iter())
        .map(|x| crate::runs::elsewhere(x, &cfg.server(), now))
        .filter(|x| is_named(x, key) || x.run_id == run)
        .collect();
    match rows.is_empty() {
        true => Err((format!("No run {key}. coderhelm runs lists them."), 4)),
        false => Ok(rows),
    }
}

/// The run a command on this machine's work names: its row here first, else
/// CoderHelm's. Says why not otherwise, with the exit code.
pub(crate) fn named(key: Option<&String>, usage: &str) -> Result<crate::runs::Row, i32> {
    one_named(key, usage, true)
}

/// The run a command that only looks names: a ticket stands for its run
/// wherever that is.
pub(crate) fn anywhere(key: Option<&String>, usage: &str) -> Result<crate::runs::Row, i32> {
    one_named(key, usage, false)
}

/// Of the runs this machine knows, the one `key` names without a question
/// to CoderHelm: by its id, else the one it `worked` on. It also knows the
/// person's runs in the cloud; a ticket doesn't mean those here.
fn on_this_machine(
    here: &[crate::runs::Row],
    worked: &[String],
    key: &str,
) -> Option<crate::runs::Row> {
    let by_id = here.iter().find(|r| r.run_id == key).cloned();
    by_id.or_else(|| standing(here.iter().filter(|r| worked.contains(&r.run_id)).cloned()))
}

/// [`named`] for a command that does something with a run on this machine:
/// the one of a ticket's runs here that `fits`, which it `what`.
fn one_that(
    key: Option<&String>,
    usage: &str,
    what: &str,
    fits: fn(&crate::runs::Row) -> bool,
) -> Result<crate::runs::Row, i32> {
    let ticket = key.map(|k| k.trim()).unwrap_or_default();
    let mut here = crate::runs::rows_with(&crate::runs::known());
    here.retain(|r| !ticket.is_empty() && r.ticket.eq_ignore_ascii_case(ticket) && fits(r));
    match &here[..] {
        [] => named(key, usage),
        [one] => Ok(one.clone()),
        more => {
            let ids = more.iter().map(|r| (r.run_id.as_str(), r.repo.as_str()));
            Err(which(ticket, what, ids.collect()))
        }
    }
}

/// Claude codes on it here, so it can be interrupted.
fn codes(r: &crate::runs::Row) -> bool {
    r.since > 0 && r.state == "running"
}

/// It waits here for the person's word to begin or go on, as `can` has it.
fn may_go_on(r: &crate::runs::Row) -> bool {
    r.group == crate::runs::Group::NeedsYou
        && matches!(r.state.as_str(), "awaiting_start" | "interrupted")
}

fn one_named(key: Option<&String>, usage: &str, here_first: bool) -> Result<crate::runs::Row, i32> {
    let Some(key) = key.map(|k| k.trim()) else {
        eprintln!("Which run? {usage} (coderhelm runs lists them)");
        return Err(2);
    };
    let mut here = crate::runs::rows_with(&crate::runs::known());
    here.retain(|r| is_named(r, key));
    let worked: Vec<String> = match here_first {
        true => crate::runs::list().into_iter().map(|e| e.run_id).collect(),
        false => Vec::new(),
    };
    if let Some(r) = on_this_machine(&here, &worked, key) {
        return Ok(r);
    }
    match all_named(key) {
        Ok(rows) => {
            // What this machine knows of its own runs says more.
            let rows = rows.into_iter().map(|r| {
                let own = here.iter().find(|h| h.run_id == r.run_id);
                own.cloned().unwrap_or(r)
            });
            standing(rows).ok_or(4)
        }
        Err((why, code)) => standing(here.into_iter()).ok_or_else(|| {
            eprintln!("{why}");
            code
        }),
    }
}

/// Prints how a command on one run went.
fn answer(row: &crate::runs::Row, json: bool, done: &Result<String, String>, code: i32) -> i32 {
    if json {
        println!(
            "{}",
            serde_json::json!({
                "version": 1,
                "run_id": row.run_id,
                "ticket": row.ticket,
                "done": done.is_ok(),
                "said": done.as_ref().ok(),
                "error": done.as_ref().err(),
            })
        );
    } else {
        match done {
            Ok(t) => println!("{t}"),
            Err(t) => eprintln!("{t}"),
        }
    }
    if done.is_ok() {
        0
    } else {
        code
    }
}

pub(crate) fn split(args: &[String]) -> (Option<&String>, bool) {
    (
        args.iter().find(|a| !a.starts_with('-')),
        args.iter().any(|a| a == "--json"),
    )
}

/// Waits until this machine's entry of `run` is in `state`.
fn reaches(run: &str, state: &str, most: std::time::Duration) -> bool {
    let from = std::time::Instant::now();
    while from.elapsed() < most {
        if crate::runs::list()
            .iter()
            .any(|e| e.run_id == run && e.state == state)
        {
            return true;
        }
        std::thread::sleep(std::time::Duration::from_millis(100));
    }
    false
}

/// `coderhelm interrupt <run>`: its turn ends, its work is kept, it waits.
pub fn cmd_interrupt(args: &[String]) -> i32 {
    let (key, json) = split(args);
    let usage = "coderhelm interrupt FERN-12";
    let row = match one_that(key, usage, "can be interrupted", codes) {
        Ok(r) => r,
        Err(c) => return c,
    };
    if !codes(&row) {
        let why = if row.state == "interrupted" {
            format!("{} is interrupted already.", row.ticket)
        } else if row.since > 0 {
            format!(
                "Claude isn't coding on {} right now ({}), so there is nothing to interrupt.",
                row.ticket, row.said.words
            )
        } else {
            format!(
                "{} isn't working on this machine, so there is nothing to interrupt.",
                row.ticket
            )
        };
        return went_here(&row, json, Err((why, 5)));
    }
    let done = match crate::orders::give(&row.run_id, &crate::orders::Order::Interrupt) {
        Err(e) => Err((format!("It couldn't be interrupted: {e}"), 1)),
        Ok(())
            if reaches(
                &row.run_id,
                "interrupted",
                std::time::Duration::from_secs(25),
            ) =>
        {
            let said = format!(
                "{0} is interrupted. Its work is kept.\nTell it something: coderhelm say {0} \"...\"\nLet it go on:      coderhelm continue {0}",
                row.ticket
            );
            Ok(("interrupted", said))
        }
        Ok(()) => Err((
            format!(
                "{0} hasn't stopped yet. It was told to. See it: coderhelm watch {0}",
                row.ticket
            ),
            6,
        )),
    };
    went_here(&row, json, done)
}

/// `coderhelm continue <run>`: an interrupted run goes on.
pub fn cmd_continue(args: &[String]) -> i32 {
    let (key, json) = split(args);
    let usage = "coderhelm continue FERN-12";
    let row = match one_that(key, usage, "can go on", may_go_on) {
        Ok(r) => r,
        Err(c) => return c,
    };
    if !may_go_on(&row) {
        let why = match row.state.as_str() {
            // It is over, or CoderHelm took it elsewhere.
            "awaiting_start" => format!("{} doesn't wait for your yes any more.", row.ticket),
            _ => format!("{} isn't interrupted.", row.ticket),
        };
        return went_here(&row, json, Err((why, 5)));
    }
    if row.state == "awaiting_start" {
        let done = crate::cli::keep_yes(&row.ticket);
        let done = done.map(|said| ("starting", said));
        return went_here(&row, json, done.map_err(|why| (why, 1)));
    }
    let done = crate::orders::give(&row.run_id, &crate::orders::Order::GoOn)
        .map(|_| ("continuing", format!("{} goes on.", row.ticket)))
        .map_err(|e| (format!("It couldn't go on: {e}"), 1));
    went_here(&row, json, done)
}

/// `coderhelm diff <run>`.
pub fn cmd_diff(args: &[String]) -> i32 {
    let (key, json) = split(args);
    let row = match named(key, "coderhelm diff FERN-12") {
        Ok(r) => r,
        Err(c) => return c,
    };
    let colour = !json && crate::style::Paint::stdout().color;
    let done = changes_text(&row.run_id, colour);
    answer(&row, json, &done, 5)
}

/// `coderhelm stop`: says the word for what it does, and does nothing.
pub fn cmd_stop(args: &[String]) -> i32 {
    let run = args.first().map_or("<run>", String::as_str);
    eprintln!(
        "To make it wait for you: coderhelm interrupt {run}\nTo end a run: coderhelm cancel {run}\nTo go on with it yourself: coderhelm takeover {run}"
    );
    2
}

/// `coderhelm say <run> "message"`.
pub fn cmd_say(args: &[String]) -> i32 {
    // After `--` everything is the message.
    let end = args.iter().position(|a| a == "--").unwrap_or(args.len());
    let (all, args) = (args, &args[..end]);
    if args.iter().any(|a| a == "--json") {
        return crate::talk::cmd_say_json(all);
    }
    let Some(key) = args.first().filter(|a| !a.starts_with('-')) else {
        eprintln!("Which run? coderhelm say <run> \"Use the existing helper\"");
        return 2;
    };
    let r = match remote() {
        Ok(r) => r,
        Err(c) => return c,
    };
    let text: Vec<&str> = args[1..]
        .iter()
        .filter(|a| !a.starts_with("--"))
        .chain(all.iter().skip(end + 1))
        .map(String::as_str)
        .collect();
    let mut out = std::io::stdout();
    let rows = r.runs().unwrap_or_default();
    let run = resolve(&rows, key);
    let has = |f: &str| args.iter().any(|a| a == f);
    if !text.is_empty() && has("--now") {
        let text = text.join(" ");
        if let Err(e) = runner_api::steer::check(&text) {
            eprintln!("{e}");
            return 2;
        }
        let row = match named(Some(&run), "coderhelm say FERN-12 \"...\"") {
            Ok(r) => r,
            Err(c) => return c,
        };
        if row.since == 0 {
            let why = format!(
                "{} doesn't work on this machine, so it reads a message at its next step. Send it without --now.",
                row.ticket
            );
            return answer(&row, false, &Err(why), 5);
        }
        let done = tell(&r, &row.run_id, &text, true, true);
        return answer(&row, false, &done, 1);
    }
    if text.is_empty() {
        let Some(mut tty) = crate::form::Tty::open() else {
            eprintln!("Say what? coderhelm say {key} \"Use the existing helper\"");
            return 2;
        };
        let look = Look::detect(args.iter().any(|a| a == "--plain"), tty.width());
        return say_with(&r, &mut tty, &mut out, look, &run, None);
    }
    let look = Look::detect(true, None);
    let mut none = crate::form::Script::default();
    say_with(&r, &mut none, &mut out, look, &run, Some(&text.join(" ")))
}

/// `say` with its question on `keys` when no text was given.
pub fn say_with(
    t: &dyn Talk,
    keys: &mut dyn Keys,
    out: &mut dyn Write,
    look: Look,
    run: &str,
    text: Option<&str>,
) -> i32 {
    let text = match text {
        Some(t) => t.to_string(),
        None => {
            let mut ui = Ui::new(keys, out, look);
            match ui.text(
                "What should CoderHelm do?",
                "It reads it at its next step, or starts a round with it if the run has ended.",
                "",
                &runner_api::steer::check,
            ) {
                Ok(t) => t,
                Err(_) => {
                    ui.cancelled("Nothing sent.");
                    return 1;
                }
            }
        }
    };
    if let Err(e) = runner_api::steer::check(&text) {
        let _ = writeln!(out, "{e}");
        return 2;
    }
    match t.say(run, &text) {
        Ok(a) => {
            let _ = writeln!(out, "{}", a.said);
            if !a.followup_run_id.is_empty() {
                let _ = writeln!(out, "Follow it: coderhelm attach {}", a.followup_run_id);
            } else {
                let _ = writeln!(out, "Follow it: coderhelm attach {}", a.run_id);
            }
            0
        }
        Err(e) => {
            let _ = writeln!(out, "{e}");
            1
        }
    }
}

/// `coderhelm attach [run]`.
pub fn cmd_attach(args: &[String]) -> i32 {
    let r = match remote() {
        Ok(r) => r,
        Err(c) => return c,
    };
    let key = args.first().filter(|a| !a.starts_with('-')).cloned();
    let interactive = std::io::stdin().is_terminal() && std::io::stdout().is_terminal();
    let mut out = std::io::stdout();
    if !interactive {
        let Some(key) = key else {
            eprintln!("Which run? coderhelm attach <run> (coderhelm runs lists them)");
            return 2;
        };
        let run = resolve(&r.runs().unwrap_or_default(), &key);
        return stream_plain(&r, &mut out, &run, Duration::from_secs(3), usize::MAX);
    }
    let Some(mut tty) = crate::form::Tty::open() else {
        return 1;
    };
    let look = Look::detect(args.iter().any(|a| a == "--plain"), tty.width());
    if !look.plain {
        // The same screen `coderhelm watch` opens a run in.
        let rows = r.runs().unwrap_or_default();
        let run = match &key {
            Some(k) => resolve(&rows, k),
            None => {
                let mut ui = Ui::new(&mut tty, &mut out, look);
                ui.intro("coderhelm attach");
                match pick(&mut ui, &rows) {
                    Ok(run) => run,
                    Err(code) => return code,
                }
            }
        };
        drop(tty);
        return crate::watch::run(Some(run));
    }
    attach_with(
        &r,
        &mut tty,
        &mut out,
        look,
        key.as_deref(),
        Live::Terminal(r.clone()),
    )
}

/// How attach follows the run between what the person types.
pub enum Live {
    /// A thread prints what is new every two seconds, beside the typing.
    Terminal(Remote),
    /// Read once after each line typed (tests).
    Between,
}

/// Prints the run's progress and conversation until it stops working.
pub fn stream_plain(
    t: &dyn Talk,
    out: &mut dyn Write,
    run: &str,
    every: Duration,
    max_reads: usize,
) -> i32 {
    let mut f = Follow::default();
    for i in 0..max_reads {
        match t.conversation(run, &f.cursor) {
            Ok(c) => {
                if i == 0 {
                    let _ = writeln!(out, "{} {} · {}", c.ticket, c.title, status_word(&c.status));
                }
                for l in f.lines(&c) {
                    if writeln!(out, "{l}").is_err() {
                        return 0;
                    }
                }
                let _ = out.flush();
                if !c.working {
                    return 0;
                }
            }
            Err(e) => {
                let _ = writeln!(out, "{e}");
                return 1;
            }
        }
        std::thread::sleep(every);
    }
    0
}

/// Which run, with the arrow keys; `Err` is the exit code.
fn pick(ui: &mut Ui, rows: &[RunRow]) -> Result<String, i32> {
    if rows.is_empty() {
        ui.outro("No runs on your team yet.");
        return Err(0);
    }
    let opts: Vec<Opt> = rows
        .iter()
        .map(|r| {
            Opt::new(format!(
                "{} {}",
                r.ticket,
                crate::style::cut(&r.title, 50, &crate::style::Paint::PLAIN)
            ))
            .hint(status_word(&r.status))
        })
        .collect();
    match ui.select(
        "Which run?",
        "Arrow keys to move, Enter to follow it.",
        &opts,
        0,
    ) {
        Ok(i) => Ok(rows[i].run_id.clone()),
        Err(_) => {
            ui.cancelled("Nothing followed.");
            Err(1)
        }
    }
}

/// The plain session: a line at a time, for a terminal that can't redraw.
pub fn attach_with(
    t: &dyn Talk,
    keys: &mut dyn Keys,
    out: &mut dyn Write,
    look: Look,
    key: Option<&str>,
    live: Live,
) -> i32 {
    let rows = t.runs().unwrap_or_default();
    let mut ui = Ui::new(keys, out, look);
    ui.intro("coderhelm attach");
    let run = match key {
        Some(k) => resolve(&rows, k),
        None => match pick(&mut ui, &rows) {
            Ok(run) => run,
            Err(code) => return code,
        },
    };
    let mut follow = Follow::default();
    let first = match t.conversation(&run, "") {
        Ok(c) => c,
        Err(e) => {
            ui.warn(&e);
            return 1;
        }
    };
    ui.done(
        &format!("{} {}", first.ticket, first.title),
        &format!("{} · {}", status_word(&first.status), first.run_id),
    );
    for l in follow.lines(&first) {
        ui.note(&l);
    }
    ui.note("");
    ui.note("Type what CoderHelm should do and press Enter; it reads it at its next step. Ctrl-C leaves, and the run goes on.");
    let local = crate::runs::find(&crate::runs::list(), &run).map(|e| e.run_id);
    let printer = match live {
        Live::Terminal(remote) => Some(spawn_printer(remote, run.clone(), follow, local, look)),
        Live::Between => None,
    };
    let mut between = Follow::default();
    if printer.is_none() {
        between.cursor = first.cursor.clone();
        let _ = between.lines(&first);
    }
    loop {
        let _ = ui
            .out
            .write_all(format!("{}  ", look.paint("36", look.sym("›", ">"))).as_bytes());
        let _ = ui.out.flush();
        let line = match ui.keys.line() {
            Ok(Some(l)) => l,
            _ => {
                let _ = ui.out.write_all(b"\n");
                ui.outro("Left. The run goes on.");
                return 0;
            }
        };
        let text = line.trim();
        if text.is_empty() {
            continue;
        }
        match runner_api::steer::check(text).and_then(|t2| t.say(&run, &t2)) {
            Ok(a) => ui.note(&a.said),
            Err(e) => ui.warn(&e),
        }
        if printer.is_none() {
            if let Ok(c) = t.conversation(&run, &between.cursor) {
                for l in between.lines(&c) {
                    ui.note(&l);
                }
            }
        }
    }
}

fn spawn_printer(
    r: Remote,
    run: String,
    mut f: Follow,
    local: Option<String>,
    look: Look,
) -> std::thread::JoinHandle<()> {
    std::thread::spawn(move || {
        let mut at = 0u64;
        if let Some(id) = &local {
            // Only what the session writes from now on.
            at = crate::runlog::read_from(id, 0).1;
        }
        loop {
            std::thread::sleep(Duration::from_secs(2));
            let mut lines = Vec::new();
            if let Ok(c) = r.conversation(&run, &f.cursor) {
                lines.extend(f.lines(&c));
            }
            if let Some(id) = &local {
                let (ls, next) = crate::runlog::read_from(id, at);
                at = next;
                lines.extend(
                    ls.iter()
                        .map(|l| format!("claude  {}", crate::runlog::render(l))),
                );
            }
            if lines.is_empty() {
                continue;
            }
            let mut s = String::from("\r\x1b[K");
            for l in lines {
                s.push_str(&format!("{}  {}\n", look.bar(), l));
            }
            s.push_str(&format!("{}  ", look.paint("36", look.sym("›", ">"))));
            let mut o = std::io::stdout();
            let _ = o.write_all(s.as_bytes());
            let _ = o.flush();
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::form::{Key, Script};
    use runner_api::steer::{Note, Said};
    use std::sync::Mutex;

    #[derive(Default)]
    struct Fake {
        said: Mutex<Vec<(String, String)>>,
    }

    fn row(id: &str, ticket: &str, status: &str) -> RunRow {
        RunRow {
            run_id: id.into(),
            ticket: ticket.into(),
            title: "Keep the postcode on the address form".into(),
            status: status.into(),
            ..Default::default()
        }
    }

    #[test]
    fn a_ticket_stands_for_the_runs_that_fit() {
        let mut rows = vec![
            row("01JRUNAAAAAA", "SHOP-411", "running"),
            row("01JRUNBBBBBB", "SHOP-411", "running"),
            row("01JRUNBBBBBB", "shop-411", "running"),
            row("01JRUNCCCCCC", "SHOP-411", "completed"),
            row("01JRUNDDDDDD", "SHOP-412", "running"),
        ];
        rows[0].repo = "larkspur/web".into();
        let works = |r: &RunRow| r.status == "running";
        let two = of_ticket(&rows, " shop-411", works);
        let ids = ids_of(&two);
        assert_eq!(ids[0].0, "01JRUNBBBBBB");
        assert_eq!(ids[1], ("01JRUNAAAAAA", "larkspur/web"));
        assert_eq!(ids.len(), 2);
        let why = name_one("SHOP-411", "can be cancelled", &ids);
        assert!(why.starts_with("SHOP-411 has 2 runs that can be cancelled. Name one:"));
        assert!(why.ends_with("\n  01JRUNAAAAAA  larkspur/web"));
        assert!(of_ticket(&rows, "01JRUNAAAAAA", works).is_empty());
        let one = newest_of(&rows, "01jrunaaaaaa").unwrap();
        assert_eq!(one.run_id, "01JRUNAAAAAA");
    }

    /// The person's newer run in the cloud is known here too: interrupt
    /// means the one this machine works on.
    #[test]
    fn a_ticket_means_the_run_worked_on_here() {
        let known = |id: &str| crate::runs::Row {
            run_id: id.into(),
            ticket: "SHOP-411".into(),
            group: crate::runs::Group::Working,
            ..Default::default()
        };
        let here = [known("01JRUNHERE"), known("01JRUNZCLOUD")];
        let worked = ["01JRUNHERE".to_string()];
        let of =
            |worked: &[String], key: &str| on_this_machine(&here, worked, key).map(|r| r.run_id);
        assert_eq!(of(&worked, "SHOP-411").as_deref(), Some("01JRUNHERE"));
        assert_eq!(of(&worked, "01JRUNZCLOUD").as_deref(), Some("01JRUNZCLOUD"));
        assert_eq!(of(&[], "SHOP-411"), None);
    }

    impl Talk for Fake {
        fn runs(&self) -> Result<Vec<RunRow>, String> {
            Ok(vec![
                row("01JRUNAAAAAA", "SHOP-411", "completed"),
                row("01JRUNBBBBBB", "SHOP-412", "running"),
            ])
        }
        fn say(&self, run: &str, text: &str) -> Result<SayAnswer, String> {
            self.said.lock().unwrap().push((run.into(), text.into()));
            Ok(SayAnswer {
                run_id: run.into(),
                route: "live".into(),
                said: "CoderHelm reads it at its next step and replies here.".into(),
                ..Default::default()
            })
        }
        fn conversation(&self, run: &str, _after: &str) -> Result<Conversation, String> {
            let said = self.said.lock().unwrap().clone();
            Ok(Conversation {
                run_id: run.into(),
                status: "running".into(),
                ticket: "SHOP-412".into(),
                title: "Keep the postcode".into(),
                working: true,
                notes: vec![Note {
                    at: "2026-12-18T15:00:00.000Z".into(),
                    text: "Editing src/address/Form.tsx".into(),
                }],
                messages: said
                    .iter()
                    .enumerate()
                    .map(|(i, (_, t))| Said {
                        id: format!("m{i}"),
                        at: "2026-12-18T15:00:05.000Z".into(),
                        by_name: "Priya Raman".into(),
                        text: t.clone(),
                        picked_at: "2026-12-18T15:00:09.000Z".into(),
                        picked_by: "local:dev-1".into(),
                        reply: "I'll leave the migration alone and use parse_postcode.".into(),
                        ..Default::default()
                    })
                    .collect(),
                cursor: "2026-12-18T15:00:09.000Z".into(),
                ..Default::default()
            })
        }
    }

    #[test]
    fn a_screen_left_open_isnt_someone_there() {
        let typed = AtomicBool::new(true);
        assert_eq!((told(&typed), told(&typed)), ("&active=1", ""));
        typed.store(true, Ordering::Relaxed);
        assert_eq!(told(&typed), "&active=1");
    }

    #[test]
    fn a_ticket_names_its_newest_run() {
        let row = |id: &str, t: &str| RunRow {
            run_id: id.into(),
            ticket: t.into(),
            ..Default::default()
        };
        let rows = [
            row("01AAAAAA1", "FERN-12"),
            row("01CCCCCC3", "FERN-12"),
            row("01BBBBBB2", "FERN-9"),
        ];
        let id = |k: &str| newest_of(&rows, k).map(|r| r.run_id);
        assert_eq!(id("fern-12").as_deref(), Some("01CCCCCC3"));
        assert_eq!(id("01AAAA").as_deref(), Some("01AAAAAA1"));
        assert_eq!(id("FERN-1"), None);
    }

    #[test]
    fn attach_picks_a_run_with_the_arrows_and_talks_back_and_forth() {
        let fake = Fake::default();
        let mut keys = Script::keys(&[Key::Down, Key::Enter]);
        keys.lines = ["Don't touch the migration; use the existing helper\n"]
            .iter()
            .map(|s| s.to_string())
            .collect();
        let mut out = Vec::new();
        let code = attach_with(
            &fake,
            &mut keys,
            &mut out,
            Look::test(),
            None,
            Live::Between,
        );
        let out = String::from_utf8_lossy(&out);
        assert_eq!(code, 0);
        assert_eq!(
            fake.said.lock().unwrap()[0],
            (
                "01JRUNBBBBBB".to_string(),
                "Don't touch the migration; use the existing helper".to_string()
            )
        );
        assert!(out.contains("Which run?"), "{out}");
        assert!(out.contains("SHOP-412 Keep the postcode"), "{out}");
        assert!(out.contains("Editing src/address/Form.tsx"), "{out}");
        assert!(
            out.contains("Priya Raman: Don't touch the migration"),
            "{out}"
        );
        assert!(out.contains("CoderHelm read it"), "{out}");
        assert!(
            out.contains("CoderHelm: I'll leave the migration alone"),
            "{out}"
        );
        assert!(out.contains("Left. The run goes on."), "{out}");
    }

    #[test]
    fn escape_at_the_pick_sends_nothing() {
        let fake = Fake::default();
        let mut keys = Script::keys(&[Key::Esc]);
        let mut out = Vec::new();
        let code = attach_with(
            &fake,
            &mut keys,
            &mut out,
            Look::test(),
            None,
            Live::Between,
        );
        assert_eq!(code, 1);
        assert!(fake.said.lock().unwrap().is_empty());
    }

    #[test]
    fn say_asks_for_the_words_when_none_were_given() {
        let fake = Fake::default();
        let mut keys = Script::keys(&[
            Key::Char('u'),
            Key::Char('s'),
            Key::Char('e'),
            Key::Char(' '),
            Key::Char('i'),
            Key::Char('t'),
            Key::Enter,
        ]);
        let mut out = Vec::new();
        let code = say_with(
            &fake,
            &mut keys,
            &mut out,
            Look::test(),
            "01JRUNBBBBBB",
            None,
        );
        let out = String::from_utf8_lossy(&out);
        assert_eq!(code, 0, "{out}");
        assert_eq!(fake.said.lock().unwrap()[0].1, "use it");
        assert!(out.contains("What should CoderHelm do?"));
        assert!(out.contains("reads it at its next step"));
        assert!(out.contains("coderhelm attach 01JRUNBBBBBB"));
    }

    #[test]
    fn say_with_words_and_the_plain_look() {
        let fake = Fake::default();
        let mut keys = Script::default();
        let mut out = Vec::new();
        let code = say_with(
            &fake,
            &mut keys,
            &mut out,
            Look::plain_test(),
            "r1",
            Some("keep the helper"),
        );
        assert_eq!(code, 0);
        assert_eq!(fake.said.lock().unwrap()[0].1, "keep the helper");
        let mut empty = Vec::new();
        assert_eq!(
            say_with(
                &fake,
                &mut keys,
                &mut empty,
                Look::plain_test(),
                "r1",
                Some("  ")
            ),
            2
        );
    }

    #[test]
    fn a_program_gets_the_same_files_for_some_seconds() {
        let p = std::env::temp_dir().join(format!("chr-files-{:08x}", rand::random::<u32>()));
        std::fs::write(&p, r#"[1000,"4\t2\tsrc/cart.ts"]"#).unwrap();
        assert_eq!(lately(&p, 1009).as_deref(), Some("4\t2\tsrc/cart.ts"));
        for now in [1010, 999] {
            assert!(lately(&p, now).is_none(), "{now}");
        }
        let _ = std::fs::remove_file(&p);
        assert!(lately(&p, 1001).is_none());
    }

    #[test]
    fn without_a_terminal_attach_is_a_plain_stream() {
        let fake = Fake::default();
        fake.said
            .lock()
            .unwrap()
            .push(("r".into(), "use the helper".into()));
        let mut out = Vec::new();
        stream_plain(&fake, &mut out, "01JRUNBBBBBB", Duration::ZERO, 2);
        let out = String::from_utf8_lossy(&out);
        assert!(
            out.starts_with("SHOP-412 Keep the postcode · working\n"),
            "{out}"
        );
        assert_eq!(
            out.matches("Editing src/address/Form.tsx").count(),
            1,
            "each line once: {out}"
        );
        assert!(!out.contains('\u{1b}'), "no escapes: {out}");
    }

    #[test]
    fn a_ticket_key_or_an_id_start_names_a_run() {
        let rows = Fake::default().runs().unwrap();
        assert_eq!(resolve(&rows, "shop-411"), "01JRUNAAAAAA");
        assert_eq!(resolve(&rows, "01JRUNB"), "01JRUNBBBBBB");
        assert_eq!(resolve(&rows, "01JRUNBBBBBB"), "01JRUNBBBBBB");
        assert!(rows_text(&rows).contains("SHOP-412  working"));
    }

    /// Terminal captures for the pull request:
    /// `CODERHELM_SHOTS=<dir> cargo test -p coderhelm-runner --lib steer_cli::tests::shots -- --ignored`.
    #[test]
    #[ignore]
    fn shots() {
        let Ok(dir) = std::env::var("CODERHELM_SHOTS") else {
            return;
        };
        let dir = std::path::PathBuf::from(dir);
        std::fs::create_dir_all(&dir).unwrap();
        let look = Look {
            plain: false,
            color: false,
            unicode: true,
            width: 96,
        };
        let fake = Fake::default();
        let mut keys = Script::keys(&[Key::Down, Key::Enter]);
        keys.lines = ["Don't touch the migration; use the existing helper\n"]
            .iter()
            .map(|s| s.to_string())
            .collect();
        let mut out = Vec::new();
        attach_with(&fake, &mut keys, &mut out, look, None, Live::Between);
        // The picker redraws in place: keep the settled screen.
        let text = String::from_utf8_lossy(&out)
            .replace("\u{1b}[?25l", "")
            .replace("\u{1b}[?25h", "");
        let text: String = text
            .split("\u{1b}[")
            .enumerate()
            .map(|(i, p)| {
                if i == 0 {
                    p.to_string()
                } else {
                    p.split_once(|c: char| c.is_ascii_alphabetic())
                        .map(|x| x.1.to_string())
                        .unwrap_or_default()
                }
            })
            .collect();
        std::fs::write(
            dir.join("attach.txt"),
            format!("$ coderhelm attach\n{text}"),
        )
        .unwrap();
        let mut out = Vec::new();
        say_with(
            &fake,
            &mut Script::default(),
            &mut out,
            Look::plain_test(),
            "SHOP-412",
            Some("Keep the old label text"),
        );
        std::fs::write(
            dir.join("say.txt"),
            format!(
                "$ coderhelm say SHOP-412 \"Keep the old label text\"\n{}",
                String::from_utf8_lossy(&out)
            ),
        )
        .unwrap();
        let mut out = Vec::new();
        stream_plain(&fake, &mut out, "01JRUNBBBBBB", Duration::ZERO, 1);
        std::fs::write(
            dir.join("attach-plain.txt"),
            format!(
                "$ coderhelm attach SHOP-412 | cat\n{}",
                String::from_utf8_lossy(&out)
            ),
        )
        .unwrap();
        std::fs::write(
            dir.join("runs.txt"),
            format!(
                "$ coderhelm runs\nYour team's runs\n{}",
                rows_text(&fake.runs().unwrap())
            ),
        )
        .unwrap();
    }

    #[test]
    fn a_script_sees_why_the_teams_runs_are_missing() {
        let none: Vec<String> = vec![];
        let v = runs_json(
            &none,
            Some(Err("Try again in a minute.".into())),
            None,
            vec![],
        );
        assert!(v["team"].is_null());
        assert_eq!(v["team_error"], "Try again in a minute.");
        // The team's list stays as it was: what runs do now is in `all`.
        let row = RunRow {
            live: Some(Box::default()),
            ..Default::default()
        };
        let v = runs_json(
            &none,
            Some(Ok(vec![row])),
            None,
            vec![serde_json::json!({})],
        );
        assert!(v.get("team_error").is_none() && v["team"][0].get("live").is_none());
        assert_eq!(v["all"].as_array().unwrap().len(), 1);
    }

    #[test]
    fn a_followed_run_tells_its_cloud_steps_in_words() {
        let note = |s: u32, t: &str| Note {
            at: format!("2026-12-18T15:00:{s:02}.000Z"),
            text: t.into(),
        };
        let c = Conversation {
            notes: vec![
                note(1, "Tool: read_file — path: src/cart.ts"),
                note(2, "Tool: bash — command: cd shop && git status"),
                note(3, "Plan check: 3 of 3 planned tasks done"),
            ],
            ..Default::default()
        };
        let got: Vec<String> = Follow::default()
            .lines(&c)
            .iter()
            .map(|l| l.split_once("  ").unwrap().1.to_string())
            .collect();
        let status = crate::plain::command("git status").unwrap().does;
        assert_eq!(got[0], "Read src/cart.ts");
        assert_eq!(got[1], status);
        assert_eq!(got[2], "Plan check: 3 of 3 planned tasks done");
    }
}
