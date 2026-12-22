//! A person holding a cloud run: they took it over, work in a machine that
//! starts at the run's branch, and give it back.
//!
//! One record on the run ([`FIELD`]), changed only by versioned writes, so
//! two people never both hold it and a late write never undoes a newer one:
//!
//! 1. [`Stage::Stopping`]: asked. The agent stops before its next step;
//!    everything it wrote is on the branch already.
//! 2. [`Stage::Starting`]: the agent stopped, a machine starts.
//! 3. [`Stage::Held`]: the person's. Only they type; everyone sees who.
//! 4. [`Stage::Saving`]: given back, or its time ended. What changed in the
//!    machine becomes a commit on the branch.
//! 5. [`Stage::Back`]: the machine is gone and the run went on.
//!
//! A save that fails goes back to [`Stage::Held`] with why, and the machine
//! stays: nothing a person did is dropped to end on time. The machine's own
//! life ([`Limits::life_secs`]) leaves room for that.

use aws_sdk_dynamodb::types::AttributeValue;
use serde::{Deserialize, Serialize};

pub const FIELD: &str = "hold";
pub const FIELD_VERSION: &str = "hold_v";

/// The error a cloud step stops with when a person took the run over: read
/// like a person's cancel (tokens kept, never a failure).
pub const TAKEN: &str = "Run taken over by a person";

/// Whether an error is the stop for a takeover ([`TAKEN`]).
pub fn is_taken(err: &str) -> bool {
    err.contains(TAKEN)
}

/// Minutes kept past the longest hold for a save to work, and be tried again.
const SAVE_ROOM_MIN: u32 = 30;
/// A machine asked for that hasn't come up by then isn't coming.
pub const START_WITHIN_SECS: i64 = 5 * 60;
/// How long the agent has to stop: its current step may be a long check.
pub const STOP_WITHIN_SECS: i64 = 20 * 60;
/// The longest note given back.
pub const MAX_NOTE: usize = 4_000;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Stage {
    #[default]
    Stopping,
    Starting,
    Held,
    Saving,
    Back,
}

/// Why a hold ends.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Ending {
    /// The person gave it back.
    GivenBack,
    /// Nothing was typed or opened for [`Limits::stop_min`].
    Idle,
    /// It was held for [`Limits::max_min`].
    TooLong,
    /// An admin turned takeover off, or ended this one.
    Admin,
    /// The person left the team, or their role no longer lets them.
    NotAllowed,
    /// The machine couldn't start or stopped by itself.
    NoMachine,
}

/// How long a person may hold a run, in minutes. An admin may shorten each,
/// never lengthen it past the default.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Limits {
    pub warn_min: u32,
    pub stop_min: u32,
    pub max_min: u32,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            warn_min: 10,
            stop_min: 15,
            max_min: 120,
        }
    }
}

impl Limits {
    /// What an admin set, within the defaults and in order.
    pub fn within(self) -> Self {
        let d = Self::default();
        let stop_min = self.stop_min.clamp(2, d.stop_min);
        Self {
            stop_min,
            warn_min: self.warn_min.clamp(1, d.warn_min).min(stop_min - 1),
            max_min: self.max_min.clamp(stop_min, d.max_min),
        }
    }

    /// How long the machine may live: the hold, then room to save.
    pub fn life_secs(self) -> u32 {
        (self.max_min + SAVE_ROOM_MIN) * 60
    }
}

/// Settings, Agents: whether people can take over cloud runs, and for how
/// long. Off until an admin turns it on.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Policy {
    pub on: bool,
    pub limits: Limits,
}

/// The policy's settings row.
pub const POLICY_SK: &str = "SETTINGS#CLOUD_TAKEOVER";

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Hold {
    /// This hold, not the run's one before it.
    pub id: String,
    pub stage: Stage,
    /// The member's id, and the name people read.
    pub by: String,
    pub by_name: String,
    /// Unix seconds, all of them; 0 for not yet.
    pub asked_at: i64,
    pub stage_at: i64,
    pub held_at: i64,
    /// The person last typed, or used the app.
    pub used_at: i64,
    pub ends_at: i64,
    pub branch: String,
    /// The commit the machine starts at.
    pub base: String,
    /// The branch's own commit then. Not `base` when a round on the pull
    /// request was stopped: its work so far was on a branch of its own.
    pub tip: String,
    pub machine: String,
    pub endpoint: String,
    /// The run's agent was working when it was taken: it goes on after.
    pub was_working: bool,
    /// That agent said it stopped.
    pub agent_stopped: bool,
    /// It was working on a round on the pull request.
    pub in_round: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ending: Option<Ending>,
    /// The person's words to the agent when they gave it back.
    pub note: String,
    /// What the last save couldn't do, in words.
    pub save_problem: String,
    /// The commit with their changes; empty when nothing changed.
    pub commit: String,
    pub files: u32,
    /// How much of its terminal is kept with the run.
    pub kept: crate::terminal::Kept,
}

/// What a hold needs done now.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Due {
    Nothing,
    /// Say that it is saved and stopped in this many seconds.
    Warn(i64),
    End(Ending),
}

impl Hold {
    pub fn active(&self) -> bool {
        self.stage != Stage::Back && !self.id.is_empty()
    }

    /// Whether `person` types and gives back: the holder, while it is held.
    pub fn is_held_by(&self, person: &str) -> bool {
        self.stage == Stage::Held && !person.is_empty() && self.by == person
    }

    fn to(&mut self, stage: Stage, now: i64) {
        self.stage = stage;
        self.stage_at = now;
    }

    /// The agent stopped with everything on the branch at `base`.
    pub fn stopped(&mut self, branch: &str, tip: &str, base: &str, now: i64) -> bool {
        if self.stage != Stage::Stopping {
            return false;
        }
        self.branch = branch.into();
        self.tip = tip.into();
        self.base = base.into();
        self.to(Stage::Starting, now);
        true
    }

    /// The machine answers: it is the person's.
    pub fn started(&mut self, machine: &str, endpoint: &str, limits: Limits, now: i64) -> bool {
        if self.stage != Stage::Starting {
            return false;
        }
        self.machine = machine.into();
        self.endpoint = endpoint.into();
        self.held_at = now;
        self.used_at = now;
        self.ends_at = now + i64::from(limits.max_min) * 60;
        self.to(Stage::Held, now);
        true
    }

    /// Starts the save. One that ends before the machine was theirs goes the
    /// same way: a machine may be starting, and the run has to go on.
    pub fn end(&mut self, why: Ending, note: &str, now: i64) -> bool {
        match self.stage {
            Stage::Stopping | Stage::Starting | Stage::Held => {
                self.ending = Some(why);
                // The agent, the commit and the page all get the note: a
                // secret pasted into it goes no further than here.
                self.note = crate::terminal::hide(note.trim())
                    .chars()
                    .take(MAX_NOTE)
                    .collect();
                self.save_problem.clear();
                self.to(Stage::Saving, now);
                true
            }
            Stage::Saving | Stage::Back => false,
        }
    }

    pub fn saved(&mut self, commit: &str, files: u32, now: i64) -> bool {
        if self.stage != Stage::Saving {
            return false;
        }
        self.commit = commit.into();
        self.files = files;
        self.to(Stage::Back, now);
        true
    }

    /// The save didn't work: theirs again, with why, and a while to fix it.
    pub fn save_failed(&mut self, why: &str, now: i64) -> bool {
        if self.stage != Stage::Saving {
            return false;
        }
        self.save_problem = why.into();
        self.used_at = now;
        self.to(Stage::Held, now);
        true
    }

    /// What is due at `now`.
    pub fn due(&self, limits: Limits, now: i64) -> Due {
        match self.stage {
            Stage::Stopping if now - self.stage_at >= STOP_WITHIN_SECS => {
                Due::End(Ending::NoMachine)
            }
            Stage::Starting if now - self.stage_at >= START_WITHIN_SECS => {
                Due::End(Ending::NoMachine)
            }
            Stage::Held => {
                let idle = now - self.used_at;
                let stop = i64::from(limits.stop_min) * 60;
                let long = i64::from(limits.stop_min - limits.warn_min) * 60;
                if now >= self.ends_at {
                    Due::End(Ending::TooLong)
                } else if idle >= stop {
                    Due::End(Ending::Idle)
                } else {
                    let left = (stop - idle).min(self.ends_at - now);
                    if left <= long {
                        Due::Warn(left)
                    } else {
                        Due::Nothing
                    }
                }
            }
            _ => Due::Nothing,
        }
    }

    /// The minutes the machine was held, each started one counted.
    pub fn minutes(&self, now: i64) -> i64 {
        if self.held_at == 0 {
            return 0;
        }
        let end = if self.stage == Stage::Back {
            self.stage_at
        } else {
            now
        };
        ((end - self.held_at).max(0) + 59) / 60
    }

    /// The line in the run's Activity when it is over.
    pub fn for_the_page(&self) -> String {
        let how = match self.ending {
            Some(Ending::Idle) => {
                "The run went back to CoderHelm after nobody used it for a while."
            }
            Some(Ending::TooLong) => "The run went back to CoderHelm at its time limit.",
            Some(Ending::NotAllowed) => {
                "The run went back to CoderHelm: the person who had it can't hold runs any more."
            }
            Some(Ending::Admin) => "An admin gave the run back to CoderHelm.",
            Some(Ending::NoMachine) => {
                return "The takeover didn't start: no machine came up. The run goes on.".into()
            }
            _ => "",
        };
        let how = if how.is_empty() {
            format!("{} gave the run back.", self.by_name)
        } else {
            how.to_string()
        };
        let what = if !self.save_problem.is_empty() {
            format!(
                "{}'s changes aren't on the branch. {}",
                self.by_name, self.save_problem
            )
        } else if self.commit.is_empty() {
            "No files were changed.".to_string()
        } else {
            format!(
                "{}'s changes are on the branch in commit {}.",
                self.by_name,
                self.commit.chars().take(8).collect::<String>()
            )
        };
        format!("{how} {what}")
    }

    /// What the agent reads when it goes on: the change is on its branch,
    /// and the person's words are data in a fence of their own.
    pub fn for_the_agent(&self) -> String {
        let mut out = format!("{} took this run over and gave it back.", self.by_name);
        if self.commit.is_empty() {
            out.push_str(" They changed no files.");
        } else {
            out.push_str(&format!(
                " Their changes ({} file{}) are commit {} on this branch. Read that commit \
                 first and go on from it. Don't undo what they did.",
                self.files,
                if self.files == 1 { "" } else { "s" },
                self.commit,
            ));
        }
        out
    }
}

/// Where a hold's changes are kept when they couldn't be committed.
pub fn patch_key(team: &str, run: &str, hold: &str) -> String {
    crate::local_runs::store::Tables::blob_key(team, run, 0, &format!("hold-{hold}"))
}

/// The audit log's words.
pub const AUDIT_TAKEN: &str = "cloud_run_taken_over";
pub const AUDIT_BACK: &str = "cloud_run_given_back";
pub const AUDIT_POLICY: &str = "cloud_takeover_settings";

/// The team's policy; the default (off) when none was saved.
pub async fn policy(
    dynamo: &aws_sdk_dynamodb::Client,
    settings_table: &str,
    team: &str,
) -> Result<Policy, String> {
    let out = dynamo
        .get_item()
        .table_name(settings_table)
        .key("pk", s(team))
        .key("sk", s(POLICY_SK))
        .send()
        .await
        .map_err(|e| aws_sdk_dynamodb::error::DisplayErrorContext(e).to_string())?;
    Ok(out
        .item()
        .and_then(|i| i.get("policy"))
        .and_then(|v| v.as_s().ok())
        .and_then(|v| serde_json::from_str(v).ok())
        .unwrap_or_default())
}

static MACHINES: std::sync::OnceLock<Box<dyn crate::machine::Machines>> =
    std::sync::OnceLock::new();

/// Said once at start: what starts machines on this install, if it can.
pub fn set_machines(aws: Option<crate::machine::aws::Aws>) {
    if let Some(aws) = aws {
        let _ = MACHINES.set(Box::new(aws));
    }
}

/// The cloud machines this install can start. None turns takeover off:
/// nobody is offered one, and one already asked for is given back.
pub fn machines() -> Option<&'static dyn crate::machine::Machines> {
    MACHINES.get().map(|m| m.as_ref())
}

/// A request to `port` of a held machine. The token goes in a header and
/// never into the address, which errors and logs carry.
pub fn request(
    http: &reqwest::Client,
    method: reqwest::Method,
    endpoint: &str,
    port: u16,
    token: &crate::machine::Token,
    path: &str,
) -> reqwest::RequestBuilder {
    // A stand-in on this computer has no certificate.
    let local = endpoint.starts_with("127.0.0.1:");
    let scheme = if local { "http" } else { "https" };
    http.request(method, format!("{scheme}://{endpoint}{path}"))
        .header("x-aws-proxy-auth", &token.value)
        .header("x-aws-proxy-port", port.to_string())
}

/// Why a change to a hold wasn't made.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Refused {
    NoRun,
    /// Somebody holds it, or it isn't at the stage this needs.
    Not(Box<Hold>),
    Store(String),
}

/// The runs table, for holds.
#[derive(Clone)]
pub struct Store {
    pub dynamo: aws_sdk_dynamodb::Client,
    pub runs_table: String,
}

fn s(v: &str) -> AttributeValue {
    AttributeValue::S(v.to_string())
}

/// The hold in a run record, the last one's when none is active.
pub fn of_item(item: &std::collections::HashMap<String, AttributeValue>) -> Hold {
    item.get(FIELD)
        .and_then(|v| v.as_s().ok())
        .and_then(|v| serde_json::from_str(v).ok())
        .unwrap_or_default()
}

impl Store {
    /// The run's hold and its version; none when there is no such run.
    pub async fn read(&self, team: &str, run: &str) -> Result<Option<(Hold, i64)>, String> {
        let out = self
            .dynamo
            .get_item()
            .table_name(&self.runs_table)
            .key("team_id", s(team))
            .key("run_id", s(run))
            .projection_expression("run_id, #h, #v")
            .expression_attribute_names("#h", FIELD)
            .expression_attribute_names("#v", FIELD_VERSION)
            .consistent_read(true)
            .send()
            .await
            .map_err(|e| aws_sdk_dynamodb::error::DisplayErrorContext(e).to_string())?;
        Ok(out.item().map(|i| {
            let v = i
                .get(FIELD_VERSION)
                .and_then(|v| v.as_n().ok())
                .and_then(|v| v.parse().ok())
                .unwrap_or(0);
            (of_item(i), v)
        }))
    }

    /// Changes the hold with `f`, which says whether it applies. Tried again
    /// on what is there when somebody else wrote first.
    pub async fn change(
        &self,
        team: &str,
        run: &str,
        mut f: impl FnMut(&mut Hold) -> bool,
    ) -> Result<Hold, Refused> {
        for _ in 0..8 {
            let Some((mut hold, version)) = self.read(team, run).await.map_err(Refused::Store)?
            else {
                return Err(Refused::NoRun);
            };
            let was = hold.clone();
            if !f(&mut hold) {
                return Err(Refused::Not(Box::new(was)));
            }
            if hold == was {
                return Ok(hold);
            }
            let json = serde_json::to_string(&hold).map_err(|e| Refused::Store(e.to_string()))?;
            let sent = self
                .dynamo
                .update_item()
                .table_name(&self.runs_table)
                .key("team_id", s(team))
                .key("run_id", s(run))
                .update_expression("SET #h = :h, #v = :n")
                .condition_expression(if version == 0 {
                    "attribute_exists(run_id) AND attribute_not_exists(#v)"
                } else {
                    "#v = :was"
                })
                .expression_attribute_names("#h", FIELD)
                .expression_attribute_names("#v", FIELD_VERSION)
                .expression_attribute_values(":h", s(&json))
                .expression_attribute_values(":n", AttributeValue::N((version + 1).to_string()));
            let sent = if version == 0 {
                sent
            } else {
                sent.expression_attribute_values(":was", AttributeValue::N(version.to_string()))
            };
            match sent.send().await {
                Ok(_) => return Ok(hold),
                Err(e)
                    if e.as_service_error()
                        .is_some_and(|x| x.is_conditional_check_failed_exception()) => {}
                Err(e) => {
                    return Err(Refused::Store(
                        aws_sdk_dynamodb::error::DisplayErrorContext(e).to_string(),
                    ))
                }
            }
        }
        Err(Refused::Store("the run kept changing".into()))
    }

    /// Asks for the run. Refused while somebody holds it, themselves included.
    pub async fn ask(
        &self,
        team: &str,
        run: &str,
        by: &str,
        by_name: &str,
        was_working: bool,
        now: i64,
    ) -> Result<Hold, Refused> {
        let id = ulid::Ulid::new().to_string();
        self.change(team, run, |h| {
            if h.active() {
                return false;
            }
            *h = Hold {
                id: id.clone(),
                by: by.into(),
                by_name: by_name.into(),
                asked_at: now,
                stage_at: now,
                was_working,
                ..Hold::default()
            };
            true
        })
        .await
    }
}

/// How often a working loop looks whether a person took the run over.
pub const LOOK_EVERY: std::time::Duration = std::time::Duration::from_secs(5);

/// A cloud step's look at its run's hold, once before each model turn.
pub struct Watch {
    pub store: Store,
    pub team: String,
    looked: std::sync::Mutex<Option<std::time::Instant>>,
}

impl Watch {
    pub fn new(store: Store, team: &str) -> Self {
        Self {
            store,
            team: team.into(),
            looked: std::sync::Mutex::new(None),
        }
    }

    fn due(&self, now: std::time::Instant) -> bool {
        let mut l = self.looked.lock().unwrap_or_else(|e| e.into_inner());
        if l.is_some_and(|t| now.duration_since(t) < LOOK_EVERY) {
            return false;
        }
        *l = Some(now);
        true
    }
}

tokio::task_local! {
    static WATCH: std::sync::Arc<Watch>;
}

pub async fn with_watch<F: std::future::Future>(w: std::sync::Arc<Watch>, fut: F) -> F::Output {
    WATCH.scope(w, fut).await
}

/// Whether a person took over the run this task works on. A record that
/// can't be read never stops the work: it is read again at the next turn.
pub async fn taken() -> bool {
    let Ok(w) = WATCH.try_with(std::sync::Arc::clone) else {
        return false;
    };
    let run = crate::usage::current_run();
    if run.is_empty() || !w.due(std::time::Instant::now()) {
        return false;
    }
    match w.store.read(&w.team, &run).await {
        Ok(Some((hold, _))) => hold.active(),
        Ok(None) => false,
        Err(e) => {
            tracing::warn!(run_id = %run, error = %e, "Takeover not read");
            false
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const T: i64 = 1_800_000_000;

    fn held() -> Hold {
        let mut h = Hold {
            id: "h1".into(),
            by: "USER#dana".into(),
            by_name: "Dana Ortiz".into(),
            stage_at: T,
            ..Hold::default()
        };
        assert!(h.stopped("coderhelm/fern-42", "abc123", "abc123", T));
        assert!(h.started("m1", "m1.example", Limits::default(), T));
        h
    }

    #[test]
    fn an_admin_shortens_the_times_and_never_lengthens_them() {
        let d = Limits::default();
        assert_eq!((d.warn_min, d.stop_min, d.max_min), (10, 15, 120));
        let long = Limits {
            warn_min: 60,
            stop_min: 600,
            max_min: 9000,
        };
        assert_eq!(long.within(), d);
        let short = Limits {
            warn_min: 9,
            stop_min: 5,
            max_min: 3,
        }
        .within();
        assert_eq!((short.warn_min, short.stop_min, short.max_min), (4, 5, 5));
        let none = Limits {
            warn_min: 0,
            stop_min: 0,
            max_min: 0,
        }
        .within();
        assert!(none.warn_min < none.stop_min && none.stop_min <= none.max_min);
        assert!(d.life_secs() <= crate::machine::MAX_LIFE_SECS);
        assert!(!Policy::default().on, "off until an admin turns it on");
    }

    #[test]
    fn a_person_is_warned_then_their_work_is_saved() {
        let (h, l) = (held(), Limits::default());
        assert_eq!(h.due(l, T + 9 * 60), Due::Nothing);
        assert_eq!(h.due(l, T + 10 * 60), Due::Warn(300));
        assert_eq!(h.due(l, T + 15 * 60), Due::End(Ending::Idle));
        // Typing starts the wait again, up to the longest hold.
        let mut busy = h.clone();
        busy.used_at = T + 119 * 60;
        assert_eq!(busy.due(l, T + 119 * 60), Due::Warn(60));
        assert_eq!(busy.due(l, T + 120 * 60), Due::End(Ending::TooLong));
    }

    #[test]
    fn a_secret_in_the_note_goes_no_further() {
        let secret = format!("gh{}_{}", "p", "a1B2c3D4e5".repeat(4));
        let mut h = held();
        let note = format!("The key is {secret} for now.");
        assert!(h.end(Ending::GivenBack, &note, T + 60));
        assert_eq!(h.note, "The key is [redacted] for now.");
        let kept = serde_json::to_string(&h).unwrap();
        assert!(!kept.contains(&secret[4..]), "{kept}");
    }

    #[test]
    fn a_failed_save_keeps_the_machine_and_the_person() {
        let mut h = held();
        assert!(h.end(Ending::Idle, "", T + 900));
        assert!(!h.end(Ending::GivenBack, "", T + 901), "one save at a time");
        assert!(!h.is_held_by("USER#dana"), "nothing is typed into a save");
        assert!(h.save_failed("GitHub couldn't be reached.", T + 905));
        assert!(h.is_held_by("USER#dana"));
        assert_eq!(h.due(Limits::default(), T + 906), Due::Nothing);
        assert!(h.end(Ending::GivenBack, " Use the helper. ", T + 950));
        assert!(h.saved("def456", 2, T + 960));
        assert_eq!(h.note, "Use the helper.");
        assert_eq!(h.minutes(T + 9999), 16);
        assert!(!h.active());
    }

    #[test]
    fn only_the_holder_holds_it() {
        let h = held();
        assert!(h.is_held_by("USER#dana"));
        assert!(!h.is_held_by("USER#lee") && !h.is_held_by(""));
    }

    #[test]
    fn a_machine_that_never_comes_ends_the_hold() {
        let mut h = Hold {
            id: "h1".into(),
            stage_at: T,
            ..Hold::default()
        };
        h.stopped("b", "c", "c", T);
        let l = Limits::default();
        assert_eq!(h.due(l, T + 60), Due::Nothing);
        assert_eq!(h.due(l, T + START_WITHIN_SECS), Due::End(Ending::NoMachine));
        assert!(h.end(Ending::NoMachine, "", T + 400));
        // The worker ends a machine that may still come, and goes on.
        assert_eq!(h.stage, Stage::Saving);
        assert!(h.active() && h.saved("", 0, T + 401));
        assert_eq!((h.stage, h.minutes(T + 500)), (Stage::Back, 0));
    }

    #[test]
    fn the_agent_is_told_what_changed() {
        let mut h = held();
        assert!(h.for_the_agent().contains("changed no files"));
        h.commit = "def456".into();
        h.files = 1;
        let said = h.for_the_agent();
        assert!(said.contains("(1 file) are commit def456"), "{said}");
    }
}
