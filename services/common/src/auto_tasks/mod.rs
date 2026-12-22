//! Tasks that start by themselves: work a member wrote down once, that
//! CoderHelm starts on a schedule, when something happens on GitHub or an
//! alert fires, or when the team's own system calls a signed webhook.
//!
//! Every start is `start_work::start` as the member who set the task up, so
//! it has their permissions as they are now, the team's limits, and one run
//! per trigger. What an event or a webhook carried goes in as background
//! (data), never as the task.
//!
//! Automatic starts spend tokens with nobody watching, so:
//! - the team's switch is off until an admin turns it on, and a new task is
//!   off until its owner turns it on;
//! - each task has a number of starts a day;
//! - a scheduled task whose last run is still going is skipped;
//! - a task turns itself off when its owner left or lost access, or after
//!   [`MAX_FAILURES`] failures in a row, and its owner is told once;
//! - an event on GitHub starts one only when the person who caused it can
//!   write to that repository ([`By`]): anyone can open an issue in a public
//!   one, and nobody else decides what CoderHelm works on;
//! - work a task's own run made (a pull request, an issue) fires no task.
//!
//! Records live in the settings table under the team: `AUTOTASKS` (the
//! switch), `AUTOTASK#<id>` and `AUTOTASKRUN#<id>#<entry>` (its history).
//! A webhook's address is `AUTOTASKHOOK#<hook>` / `META`, which names the
//! team and the task. A skill on a schedule is `skill_runs`; the page lists
//! both.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::plugins::kv::{self, Expect, Kv, KvError};
use crate::plugins::schedule::Scheduler;
use crate::skill_runs::cron;
use crate::start_work::{self, Ask, Context, Origin, Outcome, Place, Refusal, World};

pub const SWITCH_SK: &str = "AUTOTASKS";
pub const TASK_PREFIX: &str = "AUTOTASK#";
pub const RUN_PREFIX: &str = "AUTOTASKRUN#";
pub const HOOK_PREFIX: &str = "AUTOTASKHOOK#";
const HOOK_SK: &str = "META";
const HOOK_RATE_SK: &str = "RATE";
/// Tasks one team keeps at most.
pub const MAX_TASKS: usize = 50;
pub const MAX_NAME: usize = 80;
/// Starts a day a task may have, and what a new one gets.
pub const MAX_PER_DAY: u32 = 50;
pub const DEFAULT_PER_DAY: u32 = 3;
/// Failures in a row that turn a task off.
pub const MAX_FAILURES: usize = 3;
/// History entries kept and shown.
pub const HISTORY: usize = 50;
/// The largest webhook body, and how many calls one webhook takes a minute.
pub const MAX_BODY: usize = 64 * 1024;
pub const MAX_CALLS_PER_MINUTE: u32 = 30;

fn default_per_day() -> u32 {
    DEFAULT_PER_DAY
}

/// The team's switch, off until an admin turns it on.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Switch {
    pub on: bool,
    pub by: String,
    pub at: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EventKind {
    /// A label was put on a GitHub issue.
    IssueLabeled,
    /// A pull request was merged.
    PrMerged,
    /// One of the team's alerts fired.
    Alert,
}

/// What starts a task.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Trigger {
    /// A five field cron line, read in the time zone.
    Schedule { cron: String, timezone: String },
    Event {
        event: EventKind,
        /// The repository it happens in; empty is the task's own. Alerts
        /// aren't in one.
        #[serde(default)]
        repo: String,
        /// The issue's label (needed), a label the pull request must have,
        /// or words the alert's title must have.
        #[serde(default)]
        filter: String,
    },
    /// A signed call from the team's own system.
    Webhook,
}

impl Trigger {
    pub fn source(&self) -> &'static str {
        match self {
            Trigger::Schedule { .. } => "schedule",
            Trigger::Event { .. } => "event",
            Trigger::Webhook => "webhook",
        }
    }
}

/// One task, as kept.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AutoTask {
    #[serde(default)]
    pub id: String,
    pub name: String,
    /// What CoderHelm is asked each time.
    pub text: String,
    pub repo: String,
    #[serde(default)]
    pub plan_first: bool,
    /// Always the cloud; else the owner's machine when it is ready.
    #[serde(default)]
    pub cloud: bool,
    pub trigger: Trigger,
    #[serde(default = "default_per_day")]
    pub per_day: u32,
    #[serde(default)]
    pub on: bool,
    /// The member whose task it is (`USER#...`): each run has their
    /// permissions.
    #[serde(default)]
    pub owner: String,
    #[serde(default)]
    pub owner_name: String,
    #[serde(default)]
    pub created_at: String,
    #[serde(default)]
    pub updated_at: String,
    /// When it was last turned on: failures before it don't count.
    #[serde(default)]
    pub on_at: String,
    /// Why CoderHelm turned it off, when it did.
    #[serde(default)]
    pub off_why: String,
    /// Starts counted on `day` (UTC).
    #[serde(default)]
    pub day: String,
    #[serde(default)]
    pub day_starts: u32,
    /// The webhook's address and its sealed signing secret, with the hint
    /// that tells secrets apart. The secret itself is shown once.
    #[serde(default)]
    pub hook: String,
    #[serde(default)]
    pub secret_sealed: String,
    #[serde(default)]
    pub secret_hint: String,
}

/// What one trigger did.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Did {
    #[default]
    Started,
    /// The day's starts were used, or the last run was still going.
    Skipped,
    /// It couldn't start.
    Refused,
}

/// One line of a task's history.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Entry {
    pub id: String,
    pub at: String,
    pub did: Did,
    /// The trigger in words ("Label needs-docs on fernway/storefront#12").
    pub label: String,
    pub link: String,
    /// Why nothing started.
    pub why: String,
    pub run_id: String,
    pub ticket_id: String,
    /// Counts towards turning the task off.
    pub failure: bool,
    /// The trigger's key, so one that arrives twice is one line.
    pub key: String,
}

/// Who caused an event, and in which repository.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct By {
    pub login: String,
    /// `owner/name`.
    pub repo: String,
}

/// One trigger for one task, as the worker gets it.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Fire {
    pub team_id: String,
    pub task_id: String,
    /// The same trigger, delivered twice, has the same key.
    pub key: String,
    pub label: String,
    pub link: String,
    pub context: Vec<Context>,
    /// Who caused it, for an event on GitHub.
    pub by: Option<By>,
}

/// Something that happened, for the tasks that wait for it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Event {
    pub kind: EventKind,
    /// `owner/name`; empty for an alert.
    pub repo: String,
    pub labels: Vec<String>,
    pub title: String,
    pub body: String,
    /// Who wrote the title and the body.
    pub author: String,
    /// Who caused the event: put the label on, or merged. Never the author
    /// for being the author. Empty for an alert.
    pub by: String,
    pub link: String,
    /// The event in words.
    pub label: String,
    pub key: String,
}

// ── Records ─────────────────────────────────────────────────────────────────

pub fn task_sk(id: &str) -> String {
    format!("{TASK_PREFIX}{id}")
}

pub async fn switch(kv: &dyn Kv, team: &str) -> Result<Switch, String> {
    Ok(kv::get_as::<Switch>(kv, team, SWITCH_SK)
        .await?
        .map(|(s, _)| s)
        .unwrap_or_default())
}

pub async fn set_switch(kv: &dyn Kv, team: &str, s: &Switch) -> Result<(), String> {
    kv::put_as(kv, team, SWITCH_SK, s, Expect::Any)
        .await
        .map(|_| ())
        .map_err(|e| e.to_string())
}

pub async fn get(kv: &dyn Kv, team: &str, id: &str) -> Result<Option<(AutoTask, u64)>, String> {
    kv::get_as(kv, team, &task_sk(id)).await
}

/// The team's tasks, oldest first.
pub async fn list(kv: &dyn Kv, team: &str) -> Result<Vec<AutoTask>, String> {
    Ok(kv
        .query(team, TASK_PREFIX, false, Some(MAX_TASKS + 10), None)
        .await?
        .into_iter()
        .filter_map(|r| serde_json::from_value(r.data).ok())
        .collect())
}

pub async fn put(kv: &dyn Kv, team: &str, t: &AutoTask, expect: Expect) -> Result<u64, KvError> {
    kv::put_as(kv, team, &task_sk(&t.id), t, expect).await
}

/// Changes a task under the revision it was read at, until it takes.
/// `None` when it is gone or `change` says there is nothing to do.
async fn change(
    kv: &dyn Kv,
    team: &str,
    id: &str,
    f: impl Fn(&mut AutoTask) -> bool,
) -> Result<Option<AutoTask>, String> {
    for _ in 0..10 {
        let Some((mut t, rev)) = get(kv, team, id).await? else {
            return Ok(None);
        };
        if !f(&mut t) {
            return Ok(None);
        }
        match put(kv, team, &t, Expect::Rev(rev)).await {
            Ok(_) => return Ok(Some(t)),
            Err(KvError::Conflict) => continue,
            Err(e) => return Err(e.to_string()),
        }
    }
    Err("the task kept changing".into())
}

/// The task, its history and its webhook's address.
pub async fn delete(kv: &dyn Kv, team: &str, t: &AutoTask) -> Result<(), String> {
    kv.delete(team, &task_sk(&t.id)).await?;
    if !t.hook.is_empty() {
        let pk = format!("{HOOK_PREFIX}{}", t.hook);
        kv.delete(&pk, HOOK_SK).await?;
        kv.delete(&pk, HOOK_RATE_SK).await?;
    }
    let prefix = format!("{RUN_PREFIX}{}#", t.id);
    for r in kv.query(team, &prefix, false, None, None).await? {
        kv.delete(team, &r.sk).await?;
    }
    Ok(())
}

/// A task's history, newest first.
pub async fn history(kv: &dyn Kv, team: &str, id: &str) -> Result<Vec<Entry>, String> {
    Ok(kv
        .query(
            team,
            &format!("{RUN_PREFIX}{id}#"),
            true,
            Some(HISTORY),
            None,
        )
        .await?
        .into_iter()
        .filter_map(|r| serde_json::from_value(r.data).ok())
        .collect())
}

async fn note(kv: &dyn Kv, team: &str, id: &str, e: &Entry) -> Result<(), String> {
    let prefix = format!("{RUN_PREFIX}{id}#");
    kv::put_as(kv, team, &format!("{prefix}{}", e.id), e, Expect::Any)
        .await
        .map_err(|e| e.to_string())?;
    // Only the newest are kept.
    let all = kv.query(team, &prefix, true, None, None).await?;
    for old in all.into_iter().skip(HISTORY) {
        kv.delete(team, &old.sk).await?;
    }
    Ok(())
}

// ── Webhook addresses ───────────────────────────────────────────────────────

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct Hook {
    team: String,
    task: String,
}

/// A new webhook address: long and random, though the signature is what
/// lets a call in.
pub fn new_hook() -> String {
    use rand::RngCore;
    let mut b = [0u8; 16];
    rand::rng().fill_bytes(&mut b);
    hex::encode(b)
}

pub async fn put_hook(kv: &dyn Kv, hook: &str, team: &str, task: &str) -> Result<(), String> {
    let h = Hook {
        team: team.into(),
        task: task.into(),
    };
    kv::put_as(
        kv,
        &format!("{HOOK_PREFIX}{hook}"),
        HOOK_SK,
        &h,
        Expect::Any,
    )
    .await
    .map(|_| ())
    .map_err(|e| e.to_string())
}

/// `(team, task)` of a webhook's address.
pub async fn hook_task(kv: &dyn Kv, hook: &str) -> Result<Option<(String, AutoTask)>, String> {
    if hook.len() != 32 || !hook.chars().all(|c| c.is_ascii_hexdigit()) {
        return Ok(None);
    }
    let pk = format!("{HOOK_PREFIX}{hook}");
    let Some((h, _)) = kv::get_as::<Hook>(kv, &pk, HOOK_SK).await? else {
        return Ok(None);
    };
    Ok(get(kv, &h.team, &h.task)
        .await?
        .map(|(t, _)| t)
        // An address the task no longer has is no address.
        .filter(|t| t.hook == hook && t.trigger == Trigger::Webhook)
        .map(|t| (h.team, t)))
}

/// The verified calls of the last minutes, on the webhook's own row.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
struct Calls {
    minute: i64,
    n: u32,
    /// `(when, hash of the call's id)`, for as long as a timestamp stays
    /// good, both sides of now.
    seen: Vec<(i64, String)>,
}

/// What a verified call is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Call {
    New,
    /// Its id came before: the same call again, or a copy of it.
    Repeat,
    /// Past [`MAX_CALLS_PER_MINUTE`].
    TooMany,
}

/// Counts one verified call and remembers its id until its timestamp is too
/// old to be accepted, so a copied call starts nothing.
pub async fn take_call(
    kv: &dyn Kv,
    hook: &str,
    id: &str,
    now: DateTime<Utc>,
) -> Result<Call, String> {
    let pk = format!("{HOOK_PREFIX}{hook}");
    let at = now.timestamp();
    let id = key_hash(id);
    for _ in 0..10 {
        let (mut c, expect) = match kv::get_as::<Calls>(kv, &pk, HOOK_RATE_SK).await? {
            Some((c, rev)) => (c, Expect::Rev(rev)),
            None => (Calls::default(), Expect::Absent),
        };
        c.seen
            .retain(|(t, _)| at - t <= 2 * crate::webhooks::sign::TOLERANCE_SECS);
        if c.seen.iter().any(|(_, s)| *s == id) {
            return Ok(Call::Repeat);
        }
        if c.minute != at.div_euclid(60) {
            (c.minute, c.n) = (at.div_euclid(60), 0);
        }
        if c.n >= MAX_CALLS_PER_MINUTE {
            return Ok(Call::TooMany);
        }
        c.n += 1;
        c.seen.push((at, id.clone()));
        match kv::put_as(kv, &pk, HOOK_RATE_SK, &c, expect).await {
            Ok(_) => return Ok(Call::New),
            Err(KvError::Conflict) => continue,
            Err(e) => return Err(e.to_string()),
        }
    }
    Ok(Call::TooMany)
}

/// Forgets a call that never reached the queue, so its sender's next try
/// isn't taken for a copy.
pub async fn forget_call(kv: &dyn Kv, hook: &str, id: &str) -> Result<(), String> {
    let pk = format!("{HOOK_PREFIX}{hook}");
    let id = key_hash(id);
    for _ in 0..10 {
        let Some((mut c, rev)) = kv::get_as::<Calls>(kv, &pk, HOOK_RATE_SK).await? else {
            return Ok(());
        };
        c.seen.retain(|(_, s)| *s != id);
        match kv::put_as(kv, &pk, HOOK_RATE_SK, &c, Expect::Rev(rev)).await {
            Ok(_) => return Ok(()),
            Err(KvError::Conflict) => continue,
            Err(e) => return Err(e.to_string()),
        }
    }
    Err("the calls kept changing".into())
}

/// The fire of one verified call. `id` is the caller's own id for it.
pub fn webhook_fire(team: &str, t: &AutoTask, id: &str, body: &str) -> Fire {
    Fire {
        team_id: team.into(),
        task_id: t.id.clone(),
        key: format!("hook:{id}"),
        label: "Webhook call".into(),
        link: String::new(),
        context: vec![Context {
            author: "The webhook's body".into(),
            text: crate::truncate_str(body.trim(), start_work::MAX_CONTEXT).to_string(),
        }],
        by: None,
    }
}

// ── Checking what a person saved ────────────────────────────────────────────

fn squeeze(s: &str) -> String {
    s.split_whitespace().collect::<Vec<_>>().join(" ")
}

/// Puts a task in its stored form, or says what to change.
pub fn validate(t: &mut AutoTask) -> Result<(), String> {
    t.name = squeeze(&t.name);
    t.text = t.text.trim().to_string();
    t.repo = t.repo.trim().to_string();
    if t.name.is_empty() {
        return Err("Give the task a name.".into());
    }
    if t.name.chars().count() > MAX_NAME {
        return Err(format!("Keep the name under {MAX_NAME} characters."));
    }
    if t.text.is_empty() {
        return Err("Say what CoderHelm should do.".into());
    }
    if t.text.chars().count() > start_work::MAX_TEXT {
        return Err(format!(
            "Keep the task under {} characters.",
            start_work::MAX_TEXT
        ));
    }
    if !t.repo.contains('/') {
        return Err("Pick the repository.".into());
    }
    if t.per_day == 0 || t.per_day > MAX_PER_DAY {
        return Err(format!("The starts a day are 1 to {MAX_PER_DAY}."));
    }
    match &mut t.trigger {
        Trigger::Schedule {
            cron: line,
            timezone,
        } => {
            cron::parse(line)?;
            *line = squeeze(line);
            if timezone.trim().is_empty() {
                *timezone = "UTC".into();
            }
            *timezone = timezone.trim().to_string();
            cron::time_zone(timezone)?;
        }
        Trigger::Event {
            event,
            repo,
            filter,
        } => {
            *repo = repo.trim().to_string();
            *filter = squeeze(filter);
            if *event == EventKind::Alert {
                repo.clear();
            }
            if *event == EventKind::IssueLabeled && filter.is_empty() {
                return Err("Name the label that starts it.".into());
            }
            if *event == EventKind::IssueLabeled && filter.eq_ignore_ascii_case("coderhelm") {
                return Err(
                    "The coderhelm label already starts a run on its issue. Pick another label."
                        .into(),
                );
            }
            if filter.chars().count() > 100 {
                return Err("Keep the filter under 100 characters.".into());
            }
        }
        Trigger::Webhook => {}
    }
    Ok(())
}

/// When a scheduled task starts next, while it is on.
pub fn next_start(t: &AutoTask, now: DateTime<Utc>) -> Option<(DateTime<Utc>, String)> {
    match &t.trigger {
        Trigger::Schedule {
            cron: line,
            timezone,
        } if t.on => {
            let tz = cron::time_zone(timezone).ok()?;
            let at = cron::parse(line).ok()?.next_after(tz, now)?;
            Some((at, cron::local_label(at, tz)))
        }
        _ => None,
    }
}

/// The task's EventBridge schedule, in line with it: there while it is on
/// and starts on a schedule, gone otherwise.
pub async fn sync_schedule(sched: &dyn Scheduler, team: &str, t: &AutoTask) -> Result<(), String> {
    let name = crate::plugins::schedule::name("task", team, &t.id);
    match &t.trigger {
        Trigger::Schedule {
            cron: line,
            timezone,
        } if t.on => {
            let expr = cron::parse(line)?.eventbridge();
            let body = json!({
                "type": "auto_task",
                "team_id": team,
                "task_id": t.id,
                // EventBridge writes the time it fires for here, so one it
                // delivers twice is one start.
                "key": "schedule:<aws.scheduler.scheduled-time>",
                "label": "Schedule",
            });
            sched.cron_in(&name, &expr, timezone, &body).await
        }
        _ => sched.delete(&name).await.map(|_| ()),
    }
}

/// What the dashboard and the API show of a task: never its secret.
pub fn view(t: &AutoTask, now: DateTime<Utc>) -> Value {
    let mut v = serde_json::to_value(t).unwrap_or_default();
    if let Some(o) = v.as_object_mut() {
        for k in ["secret_sealed", "day", "day_starts"] {
            o.remove(k);
        }
        let today = now.format("%Y-%m-%d").to_string();
        o.insert(
            "starts_today".into(),
            json!(if t.day == today { t.day_starts } else { 0 }),
        );
        o.insert(
            "next".into(),
            next_start(t, now).map_or(
                Value::Null,
                |(at, label)| json!({ "at": at.to_rfc3339(), "label": label }),
            ),
        );
    }
    v
}

// ── Events ──────────────────────────────────────────────────────────────────

/// Whether a task waits for this event.
pub fn waits_for(t: &AutoTask, e: &Event) -> bool {
    let Trigger::Event {
        event,
        repo,
        filter,
    } = &t.trigger
    else {
        return false;
    };
    if !t.on || *event != e.kind {
        return false;
    }
    let repo = if repo.is_empty() { &t.repo } else { repo };
    let here = repo.eq_ignore_ascii_case(&e.repo);
    let has = || e.labels.iter().any(|l| l.eq_ignore_ascii_case(filter));
    match e.kind {
        EventKind::IssueLabeled => here && has(),
        EventKind::PrMerged => here && (filter.is_empty() || has()),
        EventKind::Alert => {
            filter.is_empty() || e.title.to_lowercase().contains(&filter.to_lowercase())
        }
    }
}

/// The fires an event is for the team's tasks. Nothing while the switch is
/// off.
pub async fn on_event(kv: &dyn Kv, team: &str, e: &Event) -> Result<Vec<Fire>, String> {
    let waiting: Vec<AutoTask> = list(kv, team)
        .await?
        .into_iter()
        .filter(|t| waits_for(t, e))
        .collect();
    if waiting.is_empty() || !switch(kv, team).await?.on {
        return Ok(Vec::new());
    }
    let text = format!("{}\n\n{}", e.title.trim(), e.body.trim());
    Ok(waiting
        .into_iter()
        .map(|t| Fire {
            team_id: team.into(),
            task_id: t.id,
            key: e.key.clone(),
            label: e.label.clone(),
            link: e.link.clone(),
            context: vec![Context {
                author: if e.author.is_empty() {
                    e.label.clone()
                } else {
                    format!("{} ({})", e.label, e.author)
                },
                text: crate::truncate_str(text.trim(), start_work::MAX_CONTEXT).to_string(),
            }],
            by: (e.kind != EventKind::Alert).then(|| By {
                login: e.by.clone(),
                repo: e.repo.clone(),
            }),
        })
        .collect())
}

// ── A fire ──────────────────────────────────────────────────────────────────

/// Where a run a task started is now.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RunState {
    Going,
    Failed,
    /// It ended another way, or it is gone.
    Ended,
}

/// What a fire needs besides [`World`].
#[async_trait::async_trait]
pub trait Around: Send + Sync {
    async fn run_state(&self, team: &str, run_id: &str) -> Result<RunState, String>;
    fn scheduler(&self) -> &dyn Scheduler;
    /// CoderHelm turned the task off: the audit log and its owner hear why.
    async fn turned_off(&self, team: &str, t: &AutoTask);
}

/// What came of a fire.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Fired {
    /// The switch or the task is off, the task is gone, or this trigger was
    /// handled before.
    Nothing,
    Noted(Entry),
}

/// How many failures in a row the task has since it was last turned on.
async fn streak(
    around: &dyn Around,
    team: &str,
    t: &AutoTask,
    past: &[Entry],
) -> Result<usize, String> {
    let mut n = 0;
    for e in past.iter().filter(|e| e.at >= t.on_at) {
        let failed = match e.did {
            Did::Refused if e.failure => true,
            Did::Started => match around.run_state(team, &e.run_id).await? {
                RunState::Failed => true,
                RunState::Going => continue,
                RunState::Ended => return Ok(n),
            },
            _ => continue,
        };
        if failed {
            n += 1;
        }
        if n >= MAX_FAILURES {
            break;
        }
    }
    Ok(n)
}

/// Turns the task off with the reason its owner reads.
async fn turn_off(
    w: &dyn World,
    around: &dyn Around,
    team: &str,
    id: &str,
    why: &str,
) -> Result<(), String> {
    let t = change(w.kv(), team, id, |t| {
        if !t.on {
            return false;
        }
        t.on = false;
        t.off_why = why.to_string();
        true
    })
    .await?;
    // Another fire turned it off first: its owner was told then.
    let Some(t) = t else { return Ok(()) };
    if let Err(e) = sync_schedule(around.scheduler(), team, &t).await {
        tracing::warn!(team, task = id, error = %e, "A task turned off keeps its schedule; its fires do nothing");
    }
    around.turned_off(team, &t).await;
    Ok(())
}

/// Turns off every task of a member who left, for the removal itself. The
/// tasks it turned off come back.
pub async fn end_for_member(
    kv: &dyn Kv,
    sched: &dyn Scheduler,
    team: &str,
    member: &str,
) -> Result<Vec<AutoTask>, String> {
    let mut out = Vec::new();
    for t in list(kv, team).await? {
        if t.owner != member || !t.on {
            continue;
        }
        let off = change(kv, team, &t.id, |t| {
            t.on = false;
            t.off_why = "Its owner was removed from the team.".into();
            true
        })
        .await?;
        if let Some(t) = off {
            sync_schedule(sched, team, &t).await?;
            out.push(t);
        }
    }
    Ok(out)
}

/// Why the person behind an event may not start the task with it; `None`
/// when they may. The task runs with its owner's permissions, so the one who
/// sets it off must be trusted with the repository too.
async fn outsider(
    w: &dyn World,
    team: &str,
    t: &AutoTask,
    f: &Fire,
) -> Result<Option<String>, String> {
    let Trigger::Event { event, .. } = &t.trigger else {
        return Ok(None);
    };
    if *event == EventKind::Alert {
        return Ok(None);
    }
    let by = f.by.clone().unwrap_or_default();
    // GitHub lets only an app with write access merge. A label needs less,
    // so an app's label (often put on by what an issue says) starts nothing.
    if *event == EventKind::PrMerged && by.login.ends_with("[bot]") {
        return Ok(None);
    }
    let ok = match w.installation(team).await? {
        Some(i) if !by.login.is_empty() && !by.repo.is_empty() => {
            w.can_write(i, &by.login, &by.repo).await?
        }
        _ => false,
    };
    let who = if by.login.is_empty() {
        "Whoever did this"
    } else {
        by.login.as_str()
    };
    Ok((!ok).then(|| {
        format!(
            "{who} can't write to {} on GitHub, so it started nothing.",
            by.repo
        )
    }))
}

/// The request a fire makes.
pub fn ask_of(team: &str, t: &AutoTask, f: &Fire) -> Ask {
    Ask {
        team: team.into(),
        member: t.owner.clone(),
        text: t.text.clone(),
        title: t.name.clone(),
        context: f.context.clone(),
        repo: Some(t.repo.clone()),
        repo_hint: None,
        plan_first: t.plan_first,
        place: if t.cloud { Place::Cloud } else { Place::Usual },
        origin: Origin {
            source: t.trigger.source().into(),
            label: t.name.clone(),
            link: f.link.clone(),
            auto_task: t.id.clone(),
        },
        key: format!("auto:{}:{}", t.id, key_hash(&f.key)),
        // The task names its one repository.
        ..Default::default()
    }
}

fn key_hash(k: &str) -> String {
    crate::content_hash(k).chars().take(32).collect()
}

/// Whether the refusal means the task can never start as it is.
fn lost(r: &Refusal) -> bool {
    matches!(
        r,
        Refusal::NotMember
            | Refusal::RoleCantStart
            | Refusal::NoRepoAccess(_)
            | Refusal::RepoOff(_)
            | Refusal::RepoUnknown(_)
    )
}

/// Why, to the task's owner.
fn lost_words(r: &Refusal) -> String {
    match r {
        Refusal::NotMember => "Its owner is no longer on the team.".into(),
        Refusal::RoleCantStart => "Its owner's role no longer allows starting runs.".into(),
        Refusal::NoRepoAccess(r) => format!("Its owner can no longer write to {r} on GitHub."),
        r => r.message(),
    }
}

/// One trigger of one task: everything is checked now, and one line of
/// history says what came of it. `Err` is a read or write that failed.
pub async fn fire(
    w: &dyn World,
    around: &dyn Around,
    f: &Fire,
    now: DateTime<Utc>,
) -> Result<Fired, String> {
    let (kv, team) = (w.kv(), f.team_id.as_str());
    if !switch(kv, team).await?.on {
        return Ok(Fired::Nothing);
    }
    let Some((t, _)) = get(kv, team, &f.task_id).await? else {
        return Ok(Fired::Nothing);
    };
    if !t.on {
        return Ok(Fired::Nothing);
    }
    let key = key_hash(&f.key);
    let past = history(kv, team, &t.id).await?;
    if past.iter().any(|e| e.key == key) {
        return Ok(Fired::Nothing);
    }
    if streak(around, team, &t, &past).await? >= MAX_FAILURES {
        turn_off(w, around, team, &t.id, &failing_words()).await?;
        return Ok(Fired::Nothing);
    }
    let mut e = Entry {
        id: ulid::Ulid::new().to_string(),
        at: now.to_rfc3339(),
        label: f.label.clone(),
        link: f.link.clone(),
        key,
        ..Default::default()
    };
    if let Some(why) = outsider(w, team, &t, f).await? {
        e.did = Did::Skipped;
        e.why = why;
        note(kv, team, &t.id, &e).await?;
        return Ok(Fired::Noted(e));
    }
    // A schedule comes round again: two runs of the same task at once would
    // do the same work twice. An event is about its own thing.
    if let (Trigger::Schedule { .. }, Some(last)) =
        (&t.trigger, past.iter().find(|e| e.did == Did::Started))
    {
        if around.run_state(team, &last.run_id).await? == RunState::Going {
            e.did = Did::Skipped;
            e.why = "The last run was still going.".into();
            note(kv, team, &t.id, &e).await?;
            return Ok(Fired::Noted(e));
        }
    }
    let today = now.format("%Y-%m-%d").to_string();
    let counted = change(kv, team, &t.id, |t| {
        if t.day != today {
            t.day = today.clone();
            t.day_starts = 0;
        }
        if !t.on || t.day_starts >= t.per_day {
            return false;
        }
        t.day_starts += 1;
        true
    })
    .await?;
    if counted.is_none() {
        e.did = Did::Skipped;
        e.why = format!("It had already started {} times that day.", t.per_day);
        note(kv, team, &t.id, &e).await?;
        return Ok(Fired::Noted(e));
    }
    let mut off = None;
    match start_work::start(w, ask_of(team, &t, f), now).await {
        Ok(Outcome::Started(s)) => {
            e.run_id = s.run_id;
            e.ticket_id = s.ticket_id;
        }
        Ok(Outcome::ChooseRepo(c)) => {
            e.did = Did::Refused;
            e.why = c.why;
        }
        Err(r) => {
            e.did = Did::Refused;
            e.why = r.message();
            // The team's limit and a slip on our side say nothing about the
            // task.
            e.failure = lost(&r) || matches!(r, Refusal::Invalid(_) | Refusal::NoRepos);
            off = lost(&r).then(|| lost_words(&r));
        }
    }
    note(kv, team, &t.id, &e).await?;
    if off.is_none() && e.failure {
        let mut all = past;
        all.insert(0, e.clone());
        if streak(around, team, &t, &all).await? >= MAX_FAILURES {
            off = Some(failing_words());
        }
    }
    if let Some(why) = off {
        turn_off(w, around, team, &t.id, &why).await?;
    }
    Ok(Fired::Noted(e))
}

fn failing_words() -> String {
    format!("Its last {MAX_FAILURES} runs failed.")
}

// ── A test ──────────────────────────────────────────────────────────────────

/// One thing a test looked at.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Check {
    pub ok: bool,
    pub what: String,
}

/// Every check a start makes, with nothing started, counted or kept.
pub async fn test(
    w: &dyn World,
    team: &str,
    t: &AutoTask,
    now: DateTime<Utc>,
) -> Result<Vec<Check>, String> {
    let ok = |what: String| Check { ok: true, what };
    let no = |what: String| Check { ok: false, what };
    let mut out = Vec::new();
    out.push(if switch(w.kv(), team).await?.on {
        ok("Automatic tasks are on for the team.".into())
    } else {
        no("Automatic tasks are off for the team. An admin turns them on.".into())
    });
    out.push(
        match start_work::may_start(w, team, &t.owner, &t.repo).await {
            Ok(m) => {
                let who = if m.name.is_empty() { m.email } else { m.name };
                ok(format!("{who} may start runs in {}.", t.repo))
            }
            Err(r) if lost(&r) => no(lost_words(&r)),
            Err(r) => no(r.message()),
        },
    );
    out.push(match start_work::limits(w, team).await {
        Ok(()) => ok("The team is within its limits.".into()),
        Err(r) => no(r.message()),
    });
    let on = AutoTask {
        on: true,
        ..t.clone()
    };
    out.push(match &t.trigger {
        Trigger::Schedule { .. } => match next_start(&on, now) {
            Some((_, label)) => ok(format!("The next start is {label}.")),
            None => no("The schedule has no next start.".into()),
        },
        Trigger::Event { .. } => ok("It waits for its event.".into()),
        Trigger::Webhook if t.secret_sealed.is_empty() => {
            no("The webhook has no signing secret yet.".into())
        }
        Trigger::Webhook => ok("Its webhook takes signed calls.".into()),
    });
    Ok(out)
}

#[cfg(test)]
mod tests;
