//! Give the sprint to CoderHelm: one queue per sprint per team that gives a
//! person's tickets to CoderHelm to run one after the other, in Navigator's
//! order.
//!
//! There is no second engine. Every ticket is given the one way a ticket is
//! ever given (For you's give: the person stays the owner, the team's Jira
//! app adds the trigger label, `ticket_lock` keeps one run per ticket), and
//! "one after the other" is the order rule a person can write by hand:
//! each ticket starts after the one before it merges ([`chain`]). The
//! worker holds and releases them the way it holds every order rule
//! (`order_gate`, `change_wait`). What the queue adds sits in that same
//! hold:
//!
//! - [`gate`]: a paused queue holds its tickets; a team token limit, or a
//!   starter who may no longer give tickets, pauses it and says so, and the
//!   pause lifts itself when that is gone.
//! - [`moves_on`]: a ticket whose run ended without merging (failed,
//!   stopped, given back) or that left the sprint doesn't hold the rest:
//!   the queue's rule on it is removed, the next one starts, and the
//!   ticket is flagged ([`flag`]).
//! - [`preview`]: what the person sees before anything is given: the order
//!   (the order rules' waves, then priority), what is skipped and why, and
//!   what CoderHelm recommends with a one-line reason ([`recommend`],
//!   deterministic: no model call).
//! - [`view`]: "4 of 9 done, running ACME-412, next ACME-415".
//! - [`QueueStore`]: the one record per sprint (`GIVEQ#<sprint>`), written
//!   with a version; a second start of an open sprint is refused.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::foryou::{Band, Fit};

/// The record's sort key prefix, in the team's settings partition.
pub const SK_PREFIX: &str = "GIVEQ#";
/// At most this many tickets run at once from one queue.
pub const MAX_PARALLEL: u8 = 2;
/// At most this many tickets in one queue.
pub const MAX_TICKETS: usize = 60;

// ── The record ──────────────────────────────────────────────────────────────

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum QueueState {
    #[default]
    Running,
    Paused,
    Stopped,
    Finished,
}

impl QueueState {
    pub fn is_open(self) -> bool {
        matches!(self, QueueState::Running | QueueState::Paused)
    }
}

/// Who paused it: a person's pause waits for a person; the others lift
/// themselves when what caused them is gone.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PauseBy {
    Person,
    /// The team reached a token limit.
    Limit,
    /// The person who started it may no longer give tickets.
    Role,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Pause {
    pub by: PauseBy,
    pub why: String,
    pub at: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EntryState {
    /// Given to CoderHelm with its place in the order: where it is now is
    /// read from Navigator ([`view`]).
    #[default]
    Given,
    /// Kept for records that said it: its turn hadn't come.
    Waiting,
    Done,
    /// The give was refused, or the queue moved on past it: why.
    Failed,
    Skipped,
    /// The queue was stopped before its turn: it was given back.
    NotGiven,
}

#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct Entry {
    pub key: String,
    #[serde(default)]
    pub title: String,
    #[serde(default)]
    pub state: EntryState,
    /// Why it failed or was skipped.
    #[serde(default)]
    pub why: String,
    #[serde(default)]
    pub given_at: i64,
    #[serde(default)]
    pub ended_at: i64,
}

#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct Queue {
    pub sprint: String,
    #[serde(default)]
    pub sprint_name: String,
    #[serde(default)]
    pub board: String,
    pub parallel: u8,
    #[serde(default)]
    pub state: QueueState,
    #[serde(default)]
    pub pause: Option<Pause>,
    pub started_by: String,
    #[serde(default)]
    pub started_by_name: String,
    pub started_at: i64,
    #[serde(default)]
    pub ended_by: String,
    pub entries: Vec<Entry>,
    /// Bumped on every write; a write names the version it read.
    #[serde(default)]
    pub version: u64,
    #[serde(default)]
    pub updated_at: i64,
}

impl Queue {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        sprint: &str,
        sprint_name: &str,
        board: &str,
        parallel: u8,
        by: &str,
        by_name: &str,
        tickets: &[(String, String)],
        now: i64,
    ) -> Queue {
        Queue {
            sprint: sprint.to_string(),
            sprint_name: sprint_name.to_string(),
            board: board.to_string(),
            parallel: parallel.clamp(1, MAX_PARALLEL),
            state: QueueState::Running,
            pause: None,
            started_by: by.to_string(),
            started_by_name: by_name.to_string(),
            started_at: now,
            ended_by: String::new(),
            entries: tickets
                .iter()
                .map(|(key, title)| Entry {
                    key: key.clone(),
                    title: title.clone(),
                    state: EntryState::Given,
                    given_at: now,
                    ..Entry::default()
                })
                .collect(),
            version: 0,
            updated_at: now,
        }
    }

    /// Its place in the queue (1-based).
    pub fn place_of(&self, key: &str) -> Option<usize> {
        self.entries
            .iter()
            .position(|e| e.key == key)
            .map(|n| n + 1)
    }

    /// The `created_by` of the order rules this queue wrote.
    pub fn rule_by(&self) -> String {
        format!("{RULE_BY}{}", self.sprint)
    }
}

/// The order rules a queue writes are marked as its own by `created_by`.
pub const RULE_BY: &str = "give-all:";

/// One after the other: each ticket starts after the one `parallel` places
/// before it merges (`(ticket, waits for)`). The first `parallel` tickets
/// wait for nothing of the queue's.
pub fn chain(keys: &[String], parallel: u8) -> Vec<(String, String)> {
    let p = usize::from(parallel.clamp(1, MAX_PARALLEL));
    keys.iter()
        .enumerate()
        .skip(p)
        .map(|(n, k)| (k.clone(), keys[n - p].clone()))
        .collect()
}

/// A give that the Jira app refused, while the rest of the queue was given:
/// who waited on it waits on what it waited on instead (`(ticket, old,
/// new)`; `new` is `None` when it waited on nothing of the queue's).
pub fn rechain(keys: &[String], parallel: u8, failed: &str) -> Option<(String, Option<String>)> {
    let pairs = chain(keys, parallel);
    let after = pairs.iter().find(|(_, o)| o == failed)?.0.clone();
    let before = pairs
        .iter()
        .find(|(s, _)| s == failed)
        .map(|(_, o)| o.clone());
    Some((after, before))
}

// ── What is true now ────────────────────────────────────────────────────────

/// A ticket's place now, as Navigator and its runs read it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Live {
    /// Not read this time.
    Unknown,
    /// No longer in the sprint.
    Gone,
    /// Merged, deployed or done in Jira: what "start after" waits for.
    Done,
    /// CoderHelm's run is at work on it, or its pull request is open.
    Working,
    /// CoderHelm has it and its run waits for the order (its turn).
    Held,
    /// CoderHelm's newest run on it ended without the ticket being done:
    /// why ("Its run failed", "Its run was stopped").
    Ended(String),
    /// Given, and no run yet.
    Open,
}

/// Why a queue rule that waits on `object` no longer should: it ended
/// without merging, or it left the sprint. The queue moves on past it.
pub fn moves_on(object: &Live) -> Option<String> {
    match object {
        Live::Ended(why) => Some(why.clone()),
        Live::Gone => Some("It left the sprint".into()),
        _ => None,
    }
}

/// Whether the queue lets its tickets start now.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Gate {
    Go,
    /// Held: the run page's line, and what it waits for.
    Hold {
        line: String,
        waits_for: String,
    },
}

/// The queue read at a ticket's start: a person's pause holds it; a team
/// token limit, or a starter who may no longer give tickets, pauses the
/// queue and holds it, and lifts itself when that is gone. Returns whether
/// the queue changed (the caller writes it).
pub fn gate(q: &mut Queue, limit: Option<&str>, giver: Result<(), &str>, at: i64) -> (Gate, bool) {
    if !q.state.is_open() {
        return (Gate::Go, false);
    }
    let before = (q.state, q.pause.clone());
    match (giver, limit, q.pause.as_ref().map(|p| p.by)) {
        (_, _, Some(PauseBy::Person)) => {}
        (Err(why), _, _) => pause(q, PauseBy::Role, why, at),
        (Ok(()), Some(why), _) => pause(q, PauseBy::Limit, why, at),
        (Ok(()), None, Some(_)) => {
            q.pause = None;
            q.state = QueueState::Running;
        }
        (Ok(()), None, None) => {}
    }
    let changed = (q.state, q.pause.clone()) != before;
    if changed {
        q.updated_at = at;
    }
    match (&q.state, &q.pause) {
        (QueueState::Paused, Some(p)) => (
            Gate::Hold {
                line: format!(
                    "The queue for {} is paused: {}",
                    if q.sprint_name.is_empty() {
                        "this sprint"
                    } else {
                        q.sprint_name.as_str()
                    },
                    p.why.trim_end_matches('.')
                ),
                waits_for: "the queue to go on".into(),
            },
            changed,
        ),
        _ => (Gate::Go, changed),
    }
}

fn pause(q: &mut Queue, by: PauseBy, why: &str, at: i64) {
    if q.pause.as_ref().is_some_and(|p| p.by == by && p.why == why) {
        return;
    }
    q.pause = Some(Pause {
        by,
        why: why.to_string(),
        at,
    });
    q.state = QueueState::Paused;
}

/// A ticket the queue moved on past, or whose give was refused: flagged.
pub fn flag(q: &mut Queue, key: &str, why: &str, at: i64) {
    if let Some(e) = q
        .entries
        .iter_mut()
        .find(|e| e.key == key && e.state == EntryState::Given)
    {
        e.state = EntryState::Failed;
        e.why = why.to_string();
        e.ended_at = at;
        q.updated_at = at;
    }
}

/// A person paused it: nothing new starts; what runs keeps running.
pub fn pause_by_person(q: &mut Queue, by: &str, at: i64) -> Result<(), String> {
    if !q.state.is_open() {
        return Err("This queue has ended.".into());
    }
    q.pause = Some(Pause {
        by: PauseBy::Person,
        why: format!("Paused by {by}"),
        at,
    });
    q.state = QueueState::Paused;
    q.updated_at = at;
    Ok(())
}

/// A person resumed it. A limit or a role still in force pauses it again
/// at the next start.
pub fn resume(q: &mut Queue, at: i64) -> Result<(), String> {
    if !q.state.is_open() {
        return Err("This queue has ended.".into());
    }
    q.pause = None;
    q.state = QueueState::Running;
    q.updated_at = at;
    Ok(())
}

/// Stopped: the tickets that hadn't started were given back (`given_back`).
/// What runs already keeps going (give it back from its card to stop it).
pub fn stop(q: &mut Queue, by: &str, given_back: &[String], at: i64) -> Result<(), String> {
    if !q.state.is_open() {
        return Err("This queue has ended.".into());
    }
    for e in q.entries.iter_mut() {
        if e.state == EntryState::Given && given_back.contains(&e.key) {
            e.state = EntryState::NotGiven;
            e.why = "The queue was stopped before its turn".into();
            e.ended_at = at;
        }
    }
    q.state = QueueState::Stopped;
    q.pause = None;
    q.ended_by = by.to_string();
    q.updated_at = at;
    Ok(())
}

/// Where a ticket of the queue is, for the page.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Shown {
    Done,
    Running,
    /// Its turn hasn't come.
    Waiting,
    Failed,
    Skipped,
    NotGiven,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct EntryView {
    pub key: String,
    pub title: String,
    pub place: usize,
    pub state: Shown,
    pub why: String,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct View {
    pub entries: Vec<EntryView>,
    pub done: usize,
    pub total: usize,
    pub running: Vec<String>,
    pub next: Option<String>,
    pub failed: usize,
    /// Nothing runs or waits any more.
    pub finished: bool,
    /// "4 of 9 done, running ACME-412, next ACME-415".
    pub words: String,
}

/// The queue as it stands, from each ticket's place now.
pub fn view(q: &Queue, live: &dyn Fn(&str) -> Live) -> View {
    let entries: Vec<EntryView> = q
        .entries
        .iter()
        .enumerate()
        .map(|(n, e)| {
            let (state, why) = match e.state {
                EntryState::Failed => (Shown::Failed, e.why.clone()),
                EntryState::NotGiven => (Shown::NotGiven, e.why.clone()),
                EntryState::Skipped => (Shown::Skipped, e.why.clone()),
                EntryState::Done => (Shown::Done, String::new()),
                EntryState::Given | EntryState::Waiting => match live(&e.key) {
                    Live::Done => (Shown::Done, String::new()),
                    Live::Working => (Shown::Running, String::new()),
                    Live::Ended(why) => (Shown::Failed, why),
                    Live::Gone => (Shown::Skipped, "It left the sprint".into()),
                    Live::Held | Live::Open | Live::Unknown => (Shown::Waiting, String::new()),
                },
            };
            EntryView {
                key: e.key.clone(),
                title: e.title.clone(),
                place: n + 1,
                state,
                why,
            }
        })
        .collect();
    let count = |s: Shown| entries.iter().filter(|e| e.state == s).count();
    let total = entries
        .iter()
        .filter(|e| !matches!(e.state, Shown::Skipped | Shown::NotGiven))
        .count();
    let done = count(Shown::Done);
    let running: Vec<String> = entries
        .iter()
        .filter(|e| e.state == Shown::Running)
        .map(|e| e.key.clone())
        .collect();
    let next = entries
        .iter()
        .find(|e| e.state == Shown::Waiting)
        .map(|e| e.key.clone());
    let mut words = format!("{done} of {total} done");
    if !running.is_empty() {
        words.push_str(&format!(", running {}", running.join(" and ")));
    }
    if let Some(k) = &next {
        words.push_str(&format!(", next {k}"));
    }
    View {
        done,
        total,
        failed: count(Shown::Failed),
        finished: running.is_empty() && next.is_none(),
        running,
        next,
        words,
        entries,
    }
}

// ── The preview ─────────────────────────────────────────────────────────────

/// One sprint ticket, with everything the preview reads about it.
#[derive(Debug, Clone, Default)]
pub struct Candidate {
    pub key: String,
    pub title: String,
    /// Navigator's stage (`to_plan`, `ready`, `building`, ... `done`).
    pub stage: String,
    /// The ticket is assigned to the person (only its assignee can give it).
    pub mine: bool,
    /// Who has it when it isn't theirs: a name, or empty for nobody.
    pub assignee_name: String,
    /// CoderHelm has it already (assigned, given or a run at work).
    pub coderhelm_has: bool,
    /// What a person must decide first (a run's question, a plan to approve).
    pub decision: Option<String>,
    pub repos: Vec<String>,
    pub priority: String,
    /// Its wave in Navigator's order (0 starts first); `None` when it is in
    /// none.
    pub wave: Option<usize>,
    /// Its place in Navigator's answer.
    pub pos: usize,
    /// Where it would run: "Your laptop", "CoderHelm cloud".
    pub runs_where: String,
    // What the recommendation reads.
    pub fit: Option<Fit>,
    /// Acceptance criteria lines.
    pub criteria: usize,
    pub description_len: usize,
    /// Why a person should do it (Navigator's for-a-person hand-off).
    pub for_person: Option<String>,
    /// What it touches on the app map.
    pub touches: Vec<String>,
    /// Whether its single repository has tests CoderHelm can run.
    pub tests: Option<bool>,
    /// CoderHelm's past runs in the same repository: merged, and failed.
    pub similar_merged: u32,
    pub similar_failed: u32,
    /// Its plan is written (Navigator read its facts).
    pub plan_written: bool,
    /// Words that name the area (title, labels, components).
    pub words: String,
    /// Navigator's own readiness verdict for the ticket, when it has one:
    /// whether it is ready for CoderHelm, and its reason. It decides the
    /// recommendation; the signals above are read only without it.
    pub readiness: Option<(bool, String)>,
}

/// One row of the preview.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Row {
    pub key: String,
    pub title: String,
    /// Its place among the tickets that can be given (1-based); 0 when
    /// skipped.
    pub place: usize,
    pub priority: String,
    /// Why it can't be given, when it can't.
    pub skip: Option<String>,
    pub recommended: bool,
    /// One line: why it is, or isn't, recommended.
    pub reason: String,
    /// Ticked when the preview opens: what is recommended.
    pub ticked: bool,
    #[serde(rename = "where")]
    pub runs_where: String,
}

/// Jira's priority as a rank, first first. Unknown counts as Medium.
pub fn priority_rank(p: &str) -> u8 {
    match p.trim().to_ascii_lowercase().as_str() {
        "highest" | "blocker" | "urgent" => 0,
        "high" | "critical" | "major" => 1,
        "low" | "minor" => 3,
        "lowest" | "trivial" => 4,
        _ => 2,
    }
}

/// Why a ticket can't be given, when it can't.
pub fn skip_reason(c: &Candidate) -> Option<String> {
    if matches!(c.stage.as_str(), "merged" | "deployed" | "done") {
        return Some("Already done".into());
    }
    if c.coderhelm_has {
        return Some("CoderHelm already has it".into());
    }
    if !c.mine {
        return Some(if c.assignee_name.trim().is_empty() {
            "Nobody is assigned. Assign it to yourself in Jira to give it".into()
        } else {
            format!(
                "{} has it. Only its assignee can give it",
                c.assignee_name.trim()
            )
        });
    }
    if let Some(d) = &c.decision {
        return Some(format!("Needs a decision first: {d}"));
    }
    if c.repos.is_empty() {
        return Some(
            "No repository: add a repository label so CoderHelm knows where it goes".into(),
        );
    }
    None
}

/// Areas where a change without tests is a person's call.
const SENSITIVE: &[&str] = &[
    "payment", "billing", "checkout", "invoice", "refund", "stripe", "payout",
];

fn sensitive(c: &Candidate) -> Option<&'static str> {
    let text = format!("{} {}", c.words, c.touches.join(" ")).to_ascii_lowercase();
    SENSITIVE.iter().copied().find(|w| text.contains(w))
}

fn plural(n: u32, one: &str, many: &str) -> String {
    format!("{n} {}", if n == 1 { one } else { many })
}

/// Whether CoderHelm recommends giving it, and the one line why. The same
/// inputs always give the same answer.
///
/// The one place the preview asks "should CoderHelm take this?": a
/// readiness verdict Navigator already made wins, so there is never a
/// second opinion on the same ticket.
pub fn recommend(c: &Candidate) -> (bool, String) {
    if let Some((ready, why)) = &c.readiness {
        return (*ready, sentence(why));
    }
    // What makes it a person's work.
    if let Some(why) = &c.for_person {
        return (false, format!("Better for a person: {}", sentence(why)));
    }
    if let Some(f) = c.fit.as_ref().filter(|f| f.band == Band::Not) {
        let why = f
            .missing
            .first()
            .cloned()
            .unwrap_or_else(|| f.label.to_string());
        return (false, sentence(&why));
    }
    if let Some(area) = sensitive(c) {
        if c.tests != Some(true) {
            return (
                false,
                format!("Touches {area} code and its repository has no tests CoderHelm can run"),
            );
        }
    }
    if c.criteria == 0 && c.description_len < 120 && !c.plan_written {
        return (
            false,
            "Too vague: no acceptance criteria and a short description".into(),
        );
    }
    if c.similar_failed >= 2 && c.similar_failed > c.similar_merged {
        return (
            false,
            format!(
                "Similar tickets didn't go well before: {} of {} in {} failed",
                c.similar_failed,
                c.similar_failed + c.similar_merged,
                c.repos
                    .first()
                    .map(String::as_str)
                    .unwrap_or("its repository")
            ),
        );
    }
    if c.touches.len() >= 4 {
        return (
            false,
            format!(
                "Reaches {} parts of the app ({}): split it first",
                c.touches.len(),
                c.touches
                    .iter()
                    .take(3)
                    .cloned()
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
        );
    }
    // What makes it CoderHelm's.
    let band = c.fit.as_ref().map(|f| f.band);
    let history = c.similar_merged >= 2;
    let history_words = || {
        format!(
            "{} in {} merged cleanly before",
            plural(c.similar_merged, "similar ticket", "similar tickets"),
            c.repos
                .first()
                .map(String::as_str)
                .unwrap_or("its repository")
        )
    };
    match band {
        Some(Band::Good) => {
            let why: Vec<String> = c
                .fit
                .as_ref()
                .map(|f| f.why.iter().take(2).cloned().collect())
                .unwrap_or_default();
            let mut line = if c.plan_written {
                "Clear plan and small scope".to_string()
            } else if why.is_empty() {
                "Clear and small".to_string()
            } else {
                why.join("; ")
            };
            if history {
                line = format!("{line}; {}", history_words());
            }
            (true, line)
        }
        _ if c.plan_written && history => (
            true,
            format!("Its plan is written, and {}", history_words()),
        ),
        _ if history => (true, sentence(&history_words())),
        _ if c.plan_written && c.criteria > 0 => (
            true,
            "Its plan is written and its acceptance criteria are clear".into(),
        ),
        _ => {
            let why = c
                .fit
                .as_ref()
                .and_then(|f| f.missing.first().cloned())
                .unwrap_or_else(|| "Not enough is known about it yet".into());
            (false, sentence(&why))
        }
    }
}

fn sentence(s: &str) -> String {
    let t = s.trim().trim_end_matches('.');
    let mut c = t.chars();
    match c.next() {
        Some(f) => f.to_uppercase().collect::<String>() + c.as_str(),
        None => String::new(),
    }
}

/// Where a ticket that can be given stands in the order: its wave, its
/// priority, its place in Navigator's answer.
type Rank = (usize, u8, usize);

/// The preview's rows: what can be given first, in Navigator's order (its
/// waves from the order rules, then priority, then its place), then what is
/// skipped.
pub fn preview(cands: &[Candidate]) -> Vec<Row> {
    let mut rows: Vec<(Option<Rank>, Row)> = cands
        .iter()
        .map(|c| {
            let skip = skip_reason(c);
            let (recommended, reason) = if skip.is_some() {
                (false, String::new())
            } else {
                recommend(c)
            };
            let order = skip.is_none().then(|| {
                (
                    c.wave.unwrap_or(usize::MAX),
                    priority_rank(&c.priority),
                    c.pos,
                )
            });
            (
                order,
                Row {
                    key: c.key.clone(),
                    title: c.title.clone(),
                    place: 0,
                    priority: c.priority.clone(),
                    ticked: recommended,
                    skip,
                    recommended,
                    reason,
                    runs_where: c.runs_where.clone(),
                },
            )
        })
        .collect();
    rows.sort_by(|(a, ra), (b, rb)| match (a, b) {
        (Some(x), Some(y)) => x.cmp(y),
        (Some(_), None) => std::cmp::Ordering::Less,
        (None, Some(_)) => std::cmp::Ordering::Greater,
        (None, None) => ra.key.cmp(&rb.key),
    });
    let mut place = 0;
    rows.into_iter()
        .map(|(o, mut r)| {
            if o.is_some() {
                place += 1;
                r.place = place;
            }
            r
        })
        .collect()
}

/// The keys a confirm may give: those the preview can give, in its order,
/// from the ones the person left ticked. Anything else is refused by name.
pub fn chosen(rows: &[Row], ticked: &[String]) -> Result<Vec<(String, String)>, String> {
    let by_key: BTreeMap<&str, &Row> = rows.iter().map(|r| (r.key.as_str(), r)).collect();
    for k in ticked {
        match by_key.get(k.as_str()) {
            None => return Err(format!("{k} isn't in this sprint.")),
            Some(r) if r.skip.is_some() => {
                return Err(format!(
                    "{k} can't be given: {}.",
                    r.skip.as_deref().unwrap_or_default()
                ))
            }
            _ => {}
        }
    }
    let out: Vec<(String, String)> = rows
        .iter()
        .filter(|r| r.skip.is_none() && ticked.contains(&r.key))
        .map(|r| (r.key.clone(), r.title.clone()))
        .collect();
    if out.is_empty() {
        return Err("Tick at least one ticket to give.".into());
    }
    if out.len() > MAX_TICKETS {
        return Err(format!(
            "One queue takes at most {MAX_TICKETS} tickets. Untick some."
        ));
    }
    Ok(out)
}

// ── The store ───────────────────────────────────────────────────────────────

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StoreError {
    /// Someone else wrote it first (a version, or an open queue already).
    Conflict,
    Failed(String),
}

#[async_trait::async_trait]
pub trait QueueStore: Send + Sync {
    async fn get(&self, team: &str, sprint: &str) -> Result<Option<Queue>, StoreError>;
    /// Writes `q` with `q.version + 1` when the stored version is still
    /// `q.version` (0: there is none, or the one there has ended).
    async fn put(&self, team: &str, q: &Queue) -> Result<Queue, StoreError>;
    /// Every queue of the team that is still open.
    async fn open(&self, team: &str) -> Result<Vec<Queue>, StoreError>;
}

/// Kept in memory, with the same contract as the table.
#[derive(Default)]
pub struct MemoryQueues {
    pub rows: std::sync::Mutex<BTreeMap<(String, String), Queue>>,
}

#[async_trait::async_trait]
impl QueueStore for MemoryQueues {
    async fn get(&self, team: &str, sprint: &str) -> Result<Option<Queue>, StoreError> {
        Ok(self
            .rows
            .lock()
            .unwrap()
            .get(&(team.to_string(), sprint.to_string()))
            .cloned())
    }
    async fn put(&self, team: &str, q: &Queue) -> Result<Queue, StoreError> {
        let mut rows = self.rows.lock().unwrap();
        let k = (team.to_string(), q.sprint.clone());
        let ok = match rows.get(&k) {
            None => q.version == 0,
            Some(old) if q.version == 0 => !old.state.is_open(),
            Some(old) => old.version == q.version,
        };
        if !ok {
            return Err(StoreError::Conflict);
        }
        let mut next = q.clone();
        next.version = rows.get(&k).map_or(0, |o| o.version) + 1;
        rows.insert(k, next.clone());
        Ok(next)
    }
    async fn open(&self, team: &str) -> Result<Vec<Queue>, StoreError> {
        Ok(self
            .rows
            .lock()
            .unwrap()
            .iter()
            .filter(|((t, _), q)| t == team && q.state.is_open())
            .map(|(_, q)| q.clone())
            .collect())
    }
}

/// The team's settings table: `pk` the team, `sk` `GIVEQ#<sprint>`, the
/// queue as JSON in `doc`, `version` and `state` beside it for the writes'
/// conditions.
pub struct DynamoQueues {
    pub dynamo: aws_sdk_dynamodb::Client,
    pub table: String,
}

#[async_trait::async_trait]
impl QueueStore for DynamoQueues {
    async fn get(&self, team: &str, sprint: &str) -> Result<Option<Queue>, StoreError> {
        use aws_sdk_dynamodb::types::AttributeValue as A;
        let r = self
            .dynamo
            .get_item()
            .table_name(&self.table)
            .key("pk", A::S(team.to_string()))
            .key("sk", A::S(format!("{SK_PREFIX}{sprint}")))
            .consistent_read(true)
            .send()
            .await
            .map_err(|e| StoreError::Failed(crate::aws_error::detail(&e)))?;
        Ok(r.item().and_then(from_item))
    }

    async fn put(&self, team: &str, q: &Queue) -> Result<Queue, StoreError> {
        use aws_sdk_dynamodb::types::AttributeValue as A;
        let mut next = q.clone();
        next.version = q.version + 1;
        let doc = serde_json::to_string(&next).map_err(|e| StoreError::Failed(e.to_string()))?;
        let mut put = self
            .dynamo
            .put_item()
            .table_name(&self.table)
            .item("pk", A::S(team.to_string()))
            .item("sk", A::S(format!("{SK_PREFIX}{}", q.sprint)))
            .item("doc", A::S(doc))
            .item("version", A::N(next.version.to_string()))
            .item("qstate", A::S(state_word(next.state).into()))
            .item("updated_at", A::N(next.updated_at.to_string()));
        put = if q.version == 0 {
            // A new queue: none there, or only one that has ended.
            put.condition_expression(
                "attribute_not_exists(pk) OR (qstate <> :run AND qstate <> :paused)",
            )
            .expression_attribute_values(":run", A::S("running".into()))
            .expression_attribute_values(":paused", A::S("paused".into()))
        } else {
            put.condition_expression("version = :v")
                .expression_attribute_values(":v", A::N(q.version.to_string()))
        };
        match put.send().await {
            Ok(_) => Ok(next),
            Err(e) => {
                let conflict = e
                    .as_service_error()
                    .is_some_and(|s| s.is_conditional_check_failed_exception());
                if conflict {
                    Err(StoreError::Conflict)
                } else {
                    Err(StoreError::Failed(crate::aws_error::detail(&e)))
                }
            }
        }
    }

    async fn open(&self, team: &str) -> Result<Vec<Queue>, StoreError> {
        use aws_sdk_dynamodb::types::AttributeValue as A;
        let r = self
            .dynamo
            .query()
            .table_name(&self.table)
            .key_condition_expression("pk = :pk AND begins_with(sk, :p)")
            .expression_attribute_values(":pk", A::S(team.to_string()))
            .expression_attribute_values(":p", A::S(SK_PREFIX.into()))
            .send()
            .await
            .map_err(|e| StoreError::Failed(crate::aws_error::detail(&e)))?;
        Ok(r.items()
            .iter()
            .filter_map(from_item)
            .filter(|q| q.state.is_open())
            .collect())
    }
}

fn state_word(s: QueueState) -> &'static str {
    match s {
        QueueState::Running => "running",
        QueueState::Paused => "paused",
        QueueState::Stopped => "stopped",
        QueueState::Finished => "finished",
    }
}

fn from_item(
    i: &std::collections::HashMap<String, aws_sdk_dynamodb::types::AttributeValue>,
) -> Option<Queue> {
    let doc = i.get("doc")?.as_s().ok()?;
    serde_json::from_str(doc).ok()
}

#[cfg(test)]
mod tests;
