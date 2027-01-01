//! Fix rounds on a run's open pull request, each with its own time budget.
//!
//! After a run opens its pull request, more work can come to it: CI fails
//! and CoderHelm fixes it (a CI fix round), CoderHelm's own reviewer asks for
//! changes (a review fix round), or a person comments (a feedback round).
//! Each round used to run inside whatever was left of one worker invocation
//! (a 15 minute limit), with no deadline of its own: a review fix that
//! started after the review had used most of the invocation was killed half
//! way, the stuck-run sweep then marked the whole run `failed` although its
//! pull request was open and green, and nothing said what the round had
//! pushed.
//!
//! The rules here:
//!
//! - A round gets its own budget ([`BUDGET_SECS`]), measured from the
//!   invocation it runs in, never from when the run started. A round that
//!   would start with less than [`MIN_START_SECS`] left is parked
//!   ([`State::Pending`]) and runs first thing in a fresh invocation.
//! - A round that uses its budget with work left continues in a fresh
//!   invocation by itself, from its checkpoint, for as long as its steps
//!   make progress: each step's checkpoints move its WIP branch
//!   ([`Round::stepped`]). It stops at a dead end ([`MAX_IDLE_STEPS`] steps
//!   in a row that saved nothing new) or at the ceiling ([`MAX_STEPS`] steps
//!   in all), never at a fixed count of steps that ran out of time. A
//!   review fix round once stopped after its third such step with the fix
//!   and its test written on the WIP branch, and the run waited for a
//!   person to press Resume.
//! - The round being worked is on the run record ([`FIELD`]) with its
//!   deadline, so the stuck-run sweep waits for that deadline (plus
//!   [`SWEEP_GRACE_SECS`]) before it calls the worker gone.
//! - A round works on its own branch, [`wip_branch`] (`coderhelm-wip/<pr
//!   branch>`), never the pull request's: every write is a checkpoint
//!   commit there. When the round finishes, its changes land on the pull
//!   request as ONE commit in the repository's commit style, so a round is
//!   one push (one CI run; a repository that dismisses stale approvals
//!   dismisses them once). A round that stops lands the work it finished on
//!   the pull request the same way (one commit), and says what it couldn't
//!   do; only work the landing checks refuse stays on its WIP branch.
//! - A round that doesn't finish while the pull request is open never fails
//!   the run. The run is `completed` with [`INCOMPLETE_FIELD`] saying which
//!   round, why, and the commits it pushed; [`status_line`] is how a person
//!   reads it. Nobody has to press Resume ([`may_resume`]): a round ended by
//!   GitHub's limit, or by an older reader's fixed count of steps, is run
//!   again by the pull request watch ([`runs_again`]).
//!
//! The sweep is Python (`lambda/stuck-run-cleanup/handler.py`) and mirrors
//! the field names and numbers; a test below reads it.

use std::collections::HashMap;

use aws_sdk_dynamodb::types::AttributeValue;

/// The run record field that holds the round being worked (or parked).
pub const FIELD: &str = "round";
/// The run record field that says the last round didn't finish.
pub const INCOMPLETE_FIELD: &str = "round_incomplete";

/// One worker invocation's hard limit, in seconds.
pub const WORKER_LIMIT_SECS: u64 = 900;
/// A round's own time budget, in seconds: one invocation less the time to
/// record what it did, push the status and hand over.
pub const BUDGET_SECS: u64 = WORKER_LIMIT_SECS - 150;
/// A round doesn't start in an invocation with less than this left; it is
/// parked and runs first in a fresh one.
pub const MIN_START_SECS: u64 = 420;
/// The most invocations one round may use, all told: the bound on a round
/// that keeps making progress (about two hours of work).
pub const MAX_STEPS: u32 = 12;
/// The most invocations a review fix round may use. Its findings are the
/// ones that hold the merge, each named with its file and line: a fix that
/// needs more steps than this is not converging, and every fresh step reads
/// the round's whole context again at full price. A review fix round once
/// ran step after step, each re-running a browser suite the sandbox can't
/// finish, before it stopped at a dead end.
pub const REVIEW_FIX_MAX_STEPS: u32 = 3;
/// The most invocations a CI fix round may use: the failing check names
/// what to fix, and a step that doesn't move it is read as no progress
/// ([`crate::round_step`]). A CI fix round once took four steps on one
/// unchanged failing assertion, each rebuilding the sandbox and reading
/// its whole context again.
pub const CI_FIX_MAX_STEPS: u32 = 3;
/// Steps in a row that saved nothing new on the round's WIP branch: a
/// round with this many is at a dead end and stops.
pub const MAX_IDLE_STEPS: u32 = 2;
/// Whether the CI fix loop takes another cycle, by the same rule as a
/// round's steps: it goes on while its fixes make progress. Under `usual`
/// cycles it always may; past them while the last cycle made progress
/// (`idle` 0: the failure changed), up to twice `usual`. After
/// [`MAX_IDLE_STEPS`] cycles in a row without progress it stops: a dead
/// end, said as CoderHelm's own.
pub fn ci_cycle_goes_on(cycle: u32, usual: u32, idle: u32) -> bool {
    idle < MAX_IDLE_STEPS && (cycle < usual || (idle == 0 && cycle < usual.saturating_mul(2)))
}

/// The pushes the CI fix loop may claim now: the usual number, or twice it
/// while the last cycle made progress ([`ci_cycle_goes_on`]).
pub fn ci_push_cap(usual: u32, idle: u32) -> u32 {
    if idle == 0 {
        usual.saturating_mul(2)
    } else {
        usual
    }
}

/// Whether one test still red after its pushed fixes stops the loop: only
/// when the last cycle made no progress anywhere (`idle` above 0). While
/// other failures change, the loop takes its next route instead of ending
/// on one test's count.
pub fn test_cap_stops(idle: u32) -> bool {
    idle > 0
}

/// How long past a round's deadline the stuck-run sweep waits before it
/// decides the worker is gone.
pub const SWEEP_GRACE_SECS: u64 = 300;
/// The most of a round's instructions kept on the record for a parked round
/// (CI logs can be long; the record has a 400 KB limit).
pub const MAX_FEEDBACK_CHARS: usize = 60_000;
/// The most commits an unfinished round lists.
pub const MAX_PUSHED: usize = 20;

/// What a round is for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    /// CI failed on the pull request; CoderHelm fixes it.
    CiFix,
    /// CoderHelm's own reviewer asked for changes.
    ReviewFix,
    /// A person's review or comments.
    Feedback,
    /// The security check found issues before the pull request opened, with
    /// too little of that invocation left to fix them: the fix runs on the
    /// pull request in a fresh invocation, and the pull request stays a
    /// draft until the issues are gone.
    SecurityFix,
    /// The pull request conflicts with its base and auto-merge stopped on
    /// it: CoderHelm merges the base into its own pull request's branch,
    /// once (`await_merge`).
    Conflict,
    /// Planned work the check before the pull request still found not done
    /// after its fix round: the pull request opened as a draft with it
    /// listed under "Not finished", and CoderHelm keeps working it in
    /// rounds of its own while each round makes progress.
    PlannedWork,
}

impl Kind {
    /// The most invocations a round of this kind may use.
    pub fn max_steps(self) -> u32 {
        match self {
            Kind::ReviewFix => REVIEW_FIX_MAX_STEPS,
            Kind::CiFix => CI_FIX_MAX_STEPS,
            _ => MAX_STEPS,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Kind::CiFix => "ci_fix",
            Kind::ReviewFix => "review_fix",
            Kind::Feedback => "feedback",
            Kind::SecurityFix => "security_fix",
            Kind::Conflict => "conflict_fix",
            Kind::PlannedWork => "planned_work",
        }
    }

    pub fn parse(s: &str) -> Option<Kind> {
        match s.trim() {
            "ci_fix" => Some(Kind::CiFix),
            "review_fix" => Some(Kind::ReviewFix),
            "feedback" => Some(Kind::Feedback),
            "security_fix" => Some(Kind::SecurityFix),
            "conflict_fix" => Some(Kind::Conflict),
            "planned_work" => Some(Kind::PlannedWork),
            _ => None,
        }
    }

    /// The kind a pass name points to, for a round the record doesn't name
    /// (the sweep, an older run).
    pub fn of_pass(pass: &str) -> Kind {
        match pass.split(':').next().unwrap_or("").trim() {
            "ci_fix" | "test" => Kind::CiFix,
            "feedback" => Kind::Feedback,
            "security_fix" => Kind::SecurityFix,
            "conflict_fix" => Kind::Conflict,
            "planned_work" => Kind::PlannedWork,
            _ => Kind::ReviewFix,
        }
    }

    /// The round's name in a sentence.
    pub fn label(self) -> &'static str {
        match self {
            Kind::CiFix => "CI fix round",
            Kind::ReviewFix => "review fix round",
            Kind::Feedback => "feedback round",
            Kind::SecurityFix => "security fix round",
            Kind::Conflict => "conflict round",
            Kind::PlannedWork => "planned-work round",
        }
    }
}

/// How far the rounds for planned work came: the last one's number, and how
/// many in a row before it made no progress.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, serde::Serialize, serde::Deserialize)]
pub struct Tried {
    pub number: u32,
    pub stalled: u32,
}

/// What the earlier rounds were for that a comment's round took up, where the
/// kind asks for something once the round is done.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, serde::Serialize, serde::Deserialize)]
#[serde(default)]
pub struct TookUp {
    /// A security fix: the security check runs again.
    pub security: bool,
    /// Planned work: its round is owed again when nothing was pushed.
    pub planned: Option<Tried>,
}

impl TookUp {
    /// This and a round of `kind`.
    fn with(mut self, kind: Option<Kind>, tried: Tried) -> TookUp {
        match kind {
            Some(Kind::SecurityFix) => self.security = true,
            Some(Kind::PlannedWork) => self.planned = Some(tried),
            _ => {}
        }
        self
    }

    fn to_attr(self) -> AttributeValue {
        s(&serde_json::to_string(&self).unwrap_or_default())
    }

    fn from_map(m: &HashMap<String, AttributeValue>) -> TookUp {
        serde_json::from_str(&get_s(m, "took_up")).unwrap_or_default()
    }
}

/// Whether the round is being worked or waits for a fresh invocation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum State {
    #[default]
    Running,
    Pending,
}

impl State {
    pub fn as_str(self) -> &'static str {
        match self {
            State::Running => "running",
            State::Pending => "pending",
        }
    }
}

/// The round being worked, as the run record holds it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Round {
    pub kind: Kind,
    /// Which fix of the run this is (1 for the first).
    pub number: u32,
    /// Which invocation of the round this is (1 for the first).
    pub attempt: u32,
    pub state: State,
    /// When this attempt started (RFC 3339).
    pub started_at: String,
    /// When this attempt's budget ends (RFC 3339).
    pub deadline_at: String,
    /// The branch head when the round first started: what it pushed is
    /// everything after it.
    pub base_sha: String,
    /// What the round was asked to do, kept so a parked round can run.
    pub feedback: String,
    /// Whether CoderHelm started the round by itself (a bot-driven fix): the
    /// files it may edit are then bounded by what the round is for (the
    /// worker's `write_guard`). False when a person's ask rides along.
    pub scoped: bool,
    /// The branch the round writes its checkpoints to (empty until it
    /// starts working).
    pub wip_branch: String,
    /// Planned-work rounds in a row, before this one, that made no progress
    /// (no task finished and nothing pushed). Two stop the work.
    pub stalled: u32,
    /// The WIP branch's head when the last step of this round ended (or
    /// when the round opened it): a step that leaves it where it was saved
    /// nothing new.
    pub last_head: String,
    /// Steps in a row, up to now, that saved nothing new.
    pub idle: u32,
    /// The failing set as the last step left it (or as CI reported it when
    /// the round started): its assertions, one line each
    /// ([`crate::round_step::failing_of`]). A CI fix step makes progress
    /// only when this changes.
    pub failing: String,
    /// The findings still open, by file (`path:line`), for a round fixing
    /// findings: a step makes progress when it closes one.
    pub open: Vec<String>,
    /// Why the sandbox can't run the failing check, when it can't
    /// ([`crate::round_step::sandbox_reach`]): the round takes one step.
    pub ci_only: String,
    /// The compact account of the steps so far that seeds the next one
    /// ([`crate::round_step::Checkpoint`]), instead of it reading the
    /// branch, its history and the round's whole context again.
    pub checkpoint: String,
    /// What the last step changed, for the round's one status line.
    pub last_progress: String,
    /// The requests on the run (`crate::steer`) the round is to answer: a round
    /// that takes its work up answers them too.
    pub asked: Vec<String>,
    /// The review comments its last coder had. `None` when it isn't known.
    pub comments: Option<Vec<String>>,
    /// What a comment's round took up from earlier rounds.
    pub took_up: TookUp,
}

/// The branch a round on `pr_branch` keeps its checkpoints on: a branch of
/// its own, never the pull request's head.
pub fn wip_branch(pr_branch: &str) -> String {
    format!("{WIP_PREFIX}{pr_branch}")
}

const WIP_PREFIX: &str = "coderhelm-wip/";
/// Between the prefix and the pull request's branch, on the branch a merge of
/// the base is finished on: never the one a round's unlanded work is kept on.
const MERGE_PART: &str = "base-merge/";

/// The branch a coding step finishes a merge of the base on, for the pull
/// request on `pr_branch`.
pub fn merge_branch(pr_branch: &str) -> String {
    format!("{WIP_PREFIX}{MERGE_PART}{pr_branch}")
}

/// The pull request's branch a round's WIP branch belongs to. `None` for a
/// branch that is no round's.
pub fn pr_branch_of(wip: &str) -> Option<&str> {
    let branch = wip.strip_prefix(WIP_PREFIX)?;
    let branch = branch.strip_prefix(MERGE_PART).unwrap_or(branch);
    Some(branch).filter(|b| !b.is_empty())
}

fn s(v: &str) -> AttributeValue {
    AttributeValue::S(v.to_string())
}

fn n(v: u32) -> AttributeValue {
    AttributeValue::N(v.to_string())
}

fn get_s(m: &HashMap<String, AttributeValue>, k: &str) -> String {
    m.get(k)
        .and_then(|v| v.as_s().ok())
        .cloned()
        .unwrap_or_default()
}

fn get_n(m: &HashMap<String, AttributeValue>, k: &str) -> u32 {
    m.get(k)
        .and_then(|v| v.as_n().ok())
        .and_then(|v| v.parse().ok())
        .unwrap_or(0)
}

fn list_of(l: &[String]) -> AttributeValue {
    AttributeValue::L(l.iter().map(|v| s(v)).collect())
}

fn get_list(m: &HashMap<String, AttributeValue>, k: &str) -> Vec<String> {
    let list = m.get(k).and_then(|v| v.as_l().ok());
    let texts = list.into_iter().flatten().filter_map(|v| v.as_s().ok());
    texts.cloned().collect()
}

/// Starts the CI logs inside a round's instructions.
const LOGS_START: &str = "\n\nFull logs:\n";
/// Ends them: what stands after it is instructions again.
const LOGS_END: &str = "\n(End of the full logs.)";

/// CI's `logs` as a part of a round's instructions, with its own end: a later
/// step leaves out the logs, never what is said after them.
pub fn logs_part(logs: &str) -> String {
    format!("{LOGS_START}{}{LOGS_END}", logs.replace(LOGS_END, ""))
}

/// A round's instructions as (before the logs, the logs, after them). Logs
/// with no end of their own (an earlier version wrote none) go up to the
/// first section CoderHelm keeps in place.
fn around_logs(text: &str) -> Option<(&str, &str, &str)> {
    let (before, rest) = text.split_once(LOGS_START)?;
    Some(match rest.split_once(LOGS_END) {
        Some((logs, after)) => (before, logs, after),
        None => {
            let (logs, after) = rest.split_at(sections_at(rest));
            (before, logs, after)
        }
    })
}

/// A round's instructions without CI's logs, in two parts: what stands before
/// them, and what was said after them. Without logs the second part is the
/// sections CoderHelm keeps in place.
pub fn without_logs(text: &str) -> (&str, &str) {
    match around_logs(text) {
        Some((before, _, after)) => (before, after),
        None => text.split_at(sections_at(text)),
    }
}

/// A round's instructions as the record keeps them (at most
/// [`MAX_FEEDBACK_CHARS`]): what is too much comes off the end of the logs,
/// never off what is said after them.
pub fn cut_feedback(text: &str) -> String {
    if text.len() <= MAX_FEEDBACK_CHARS {
        return text.to_string();
    }
    if let Some((before, logs, after)) = around_logs(text) {
        let rest = before.len() + LOGS_START.len() + LOGS_END.len() + after.len();
        if rest < MAX_FEEDBACK_CHARS {
            let logs = crate::truncate_str(logs, MAX_FEEDBACK_CHARS - rest);
            return format!("{before}{LOGS_START}{logs}{LOGS_END}{after}");
        }
    }
    cut(text, MAX_FEEDBACK_CHARS)
}

/// `text` cut to at most `max` bytes at a character boundary.
fn cut(text: &str, max: usize) -> String {
    crate::truncate_str(text, max).to_string()
}

impl Round {
    /// A new round that starts now, with its budget from `now`.
    pub fn start(
        kind: Kind,
        number: u32,
        base_sha: &str,
        feedback: &str,
        scoped: bool,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Round {
        Round {
            kind,
            number,
            attempt: 1,
            state: State::Running,
            started_at: now.to_rfc3339(),
            deadline_at: (now + chrono::Duration::seconds(BUDGET_SECS as i64)).to_rfc3339(),
            base_sha: base_sha.to_string(),
            feedback: cut_feedback(feedback),
            scoped,
            wip_branch: String::new(),
            stalled: 0,
            last_head: String::new(),
            idle: 0,
            failing: String::new(),
            open: Vec::new(),
            ci_only: String::new(),
            checkpoint: String::new(),
            last_progress: String::new(),
            asked: Vec::new(),
            comments: None,
            took_up: TookUp::default(),
        }
    }

    /// What a round has to see to that takes this one up.
    pub fn hands_on(&self) -> TookUp {
        let (number, stalled) = (self.number, self.stalled);
        self.took_up
            .with(Some(self.kind), Tried { number, stalled })
    }

    /// This round, picked up by a fresh invocation now.
    pub fn resumed(&self, now: chrono::DateTime<chrono::Utc>) -> Round {
        Round {
            state: State::Running,
            started_at: now.to_rfc3339(),
            deadline_at: (now + chrono::Duration::seconds(BUDGET_SECS as i64)).to_rfc3339(),
            ..self.clone()
        }
    }

    /// This round, parked for a fresh invocation. `next_attempt` when the
    /// attempt that just ended used its budget.
    pub fn parked(&self, next_attempt: bool) -> Round {
        Round {
            state: State::Pending,
            attempt: self.attempt + u32::from(next_attempt),
            ..self.clone()
        }
    }

    /// Whether another invocation may continue this round: under its
    /// ceiling while its steps still save work. A CI fix round goes by the
    /// same rule as the CI fix loop's cycles ([`ci_cycle_goes_on`]): past
    /// its usual count (up to twice) while the last step saved work, so a
    /// step's time running out never ends one that is getting somewhere.
    /// Two steps in a row that saved nothing end any round.
    pub fn may_continue(&self) -> bool {
        if self.kind == Kind::CiFix {
            return ci_cycle_goes_on(self.attempt, self.max_steps(), self.idle);
        }
        self.attempt < self.max_steps() && self.idle < MAX_IDLE_STEPS
    }

    /// The usual count of invocations for this round: its kind's. A check
    /// the sandbox can't run (a preview, a browser, a visual comparison, a
    /// content service's data) is judged by CI on a pushed fix, not by a
    /// smaller count of steps: before, it had one step and went to a person.
    pub fn max_steps(&self) -> u32 {
        self.kind.max_steps()
    }

    /// This round after a step that ended with its WIP branch at `head`: a
    /// head that moved is progress, one that didn't (or that couldn't be
    /// read) is a step that saved nothing new.
    pub fn stepped(&self, head: &str) -> Round {
        let moved = !head.is_empty() && head != self.last_head;
        Round {
            last_head: if moved {
                head.to_string()
            } else {
                self.last_head.clone()
            },
            idle: if moved { 0 } else { self.idle + 1 },
            ..self.clone()
        }
    }

    pub fn to_attr(&self) -> AttributeValue {
        let mut m = HashMap::from([
            ("kind".to_string(), s(self.kind.as_str())),
            ("number".to_string(), n(self.number)),
            ("attempt".to_string(), n(self.attempt)),
            ("state".to_string(), s(self.state.as_str())),
            ("started_at".to_string(), s(&self.started_at)),
            ("deadline_at".to_string(), s(&self.deadline_at)),
            ("base_sha".to_string(), s(&self.base_sha)),
            ("feedback".to_string(), s(&self.feedback)),
            ("scoped".to_string(), AttributeValue::Bool(self.scoped)),
            ("wip_branch".to_string(), s(&self.wip_branch)),
            ("stalled".to_string(), n(self.stalled)),
            ("last_head".to_string(), s(&self.last_head)),
            ("idle".to_string(), n(self.idle)),
            ("failing".to_string(), s(&cut(&self.failing, 4_000))),
            (
                "open".to_string(),
                AttributeValue::L(self.open.iter().take(50).map(|f| s(f)).collect()),
            ),
            ("ci_only".to_string(), s(&cut(&self.ci_only, 500))),
            (
                "checkpoint".to_string(),
                s(&cut(&self.checkpoint, crate::round_step::CHECKPOINT_CHARS)),
            ),
            (
                "last_progress".to_string(),
                s(&cut(&self.last_progress, 300)),
            ),
            ("asked".to_string(), list_of(&self.asked)),
            ("took_up".to_string(), self.took_up.to_attr()),
        ]);
        if let Some(ids) = &self.comments {
            m.insert("comments".to_string(), list_of(ids));
        }
        AttributeValue::M(m)
    }

    pub fn from_attr(v: &AttributeValue) -> Option<Round> {
        let m = v.as_m().ok()?;
        Some(Round {
            kind: Kind::parse(&get_s(m, "kind"))?,
            number: get_n(m, "number"),
            attempt: get_n(m, "attempt").max(1),
            state: if get_s(m, "state") == "pending" {
                State::Pending
            } else {
                State::Running
            },
            started_at: get_s(m, "started_at"),
            deadline_at: get_s(m, "deadline_at"),
            base_sha: get_s(m, "base_sha"),
            feedback: get_s(m, "feedback"),
            scoped: m
                .get("scoped")
                .and_then(|v| v.as_bool().ok())
                .copied()
                .unwrap_or(true),
            wip_branch: get_s(m, "wip_branch"),
            stalled: get_n(m, "stalled"),
            last_head: get_s(m, "last_head"),
            idle: get_n(m, "idle"),
            failing: get_s(m, "failing"),
            open: get_list(m, "open"),
            ci_only: get_s(m, "ci_only"),
            checkpoint: get_s(m, "checkpoint"),
            last_progress: get_s(m, "last_progress"),
            asked: get_list(m, "asked"),
            comments: m.contains_key("comments").then(|| get_list(m, "comments")),
            took_up: TookUp::from_map(m),
        })
    }

    /// The round on a run record, if any.
    pub fn from_item(item: &HashMap<String, AttributeValue>) -> Option<Round> {
        item.get(FIELD).and_then(Round::from_attr)
    }
}

/// A commit an unfinished round pushed.
#[derive(Debug, Clone, PartialEq, Eq, Default, serde::Serialize, serde::Deserialize)]
pub struct Pushed {
    pub sha: String,
    /// The commit's subject line.
    pub message: String,
}

/// Why the last round didn't finish, and what it left on the branch.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Incomplete {
    pub kind: Option<Kind>,
    pub number: u32,
    /// Why it stopped, in a person's words.
    pub reason: String,
    /// The commits it pushed before it stopped (newest last).
    pub pushed: Vec<Pushed>,
    /// The files those commits changed.
    pub files: Vec<String>,
    /// When it stopped (RFC 3339).
    pub at: String,
    /// What the round was asked to do, so Resume can run it again.
    pub feedback: String,
    /// Whether the round was a bot-driven fix scoped to the PR's files.
    pub scoped: bool,
    /// The branch holding the round's work so far (not the pull request's).
    pub wip_branch: String,
    /// The pull request's head when the round started.
    pub base_sha: String,
    /// The round finished its work but CoderHelm's checks held it from
    /// landing; the work waits on `wip_branch`, whole.
    pub held: bool,
    /// The requests the round was to answer ([`Round::asked`]).
    pub asked: Vec<String>,
    /// [`Round::stalled`].
    pub stalled: u32,
    /// [`Round::took_up`].
    pub took_up: TookUp,
}

impl Incomplete {
    /// The round, stopped for `reason`.
    pub fn of(round: &Round, reason: &str, now: &str) -> Incomplete {
        Incomplete {
            kind: Some(round.kind),
            number: round.number,
            reason: reason.trim().to_string(),
            pushed: Vec::new(),
            files: Vec::new(),
            at: now.to_string(),
            feedback: round.feedback.clone(),
            scoped: round.scoped,
            wip_branch: round.wip_branch.clone(),
            base_sha: round.base_sha.clone(),
            held: false,
            asked: round.asked.clone(),
            stalled: round.stalled,
            took_up: round.took_up,
        }
    }

    /// What a round has to see to that takes this one up.
    pub fn hands_on(&self) -> TookUp {
        let (number, stalled) = (self.number, self.stalled);
        self.took_up.with(self.kind, Tried { number, stalled })
    }

    /// The round, finished but held from landing for `reason`.
    pub fn held(round: &Round, reason: &str, now: &str) -> Incomplete {
        Incomplete {
            held: true,
            ..Incomplete::of(round, reason, now)
        }
    }

    /// The sentence a person reads.
    pub fn status_line(&self) -> String {
        if self.held {
            held_status_line(&self.reason)
        } else {
            status_line(&self.reason)
        }
    }

    pub fn to_attr(&self) -> AttributeValue {
        let pushed = self
            .pushed
            .iter()
            .take(MAX_PUSHED)
            .map(|p| {
                AttributeValue::M(HashMap::from([
                    ("sha".to_string(), s(&p.sha)),
                    ("message".to_string(), s(&cut(&p.message, 200))),
                ]))
            })
            .collect();
        let files = self.files.iter().take(100).map(|f| s(f)).collect();
        AttributeValue::M(HashMap::from([
            (
                "kind".to_string(),
                s(self.kind.map(Kind::as_str).unwrap_or("")),
            ),
            ("number".to_string(), n(self.number)),
            ("reason".to_string(), s(&cut(&self.reason, 500))),
            ("pushed".to_string(), AttributeValue::L(pushed)),
            ("files".to_string(), AttributeValue::L(files)),
            ("at".to_string(), s(&self.at)),
            ("feedback".to_string(), s(&cut_feedback(&self.feedback))),
            ("scoped".to_string(), AttributeValue::Bool(self.scoped)),
            ("wip_branch".to_string(), s(&self.wip_branch)),
            ("base_sha".to_string(), s(&self.base_sha)),
            ("held".to_string(), AttributeValue::Bool(self.held)),
            ("asked".to_string(), list_of(&self.asked)),
            ("stalled".to_string(), n(self.stalled)),
            ("took_up".to_string(), self.took_up.to_attr()),
        ]))
    }

    pub fn from_attr(v: &AttributeValue) -> Option<Incomplete> {
        let m = v.as_m().ok()?;
        let list = |k: &str| {
            m.get(k)
                .and_then(|v| v.as_l().ok())
                .cloned()
                .unwrap_or_default()
        };
        Some(Incomplete {
            kind: Kind::parse(&get_s(m, "kind")),
            number: get_n(m, "number"),
            reason: get_s(m, "reason"),
            pushed: list("pushed")
                .iter()
                .filter_map(|p| p.as_m().ok())
                .map(|p| Pushed {
                    sha: get_s(p, "sha"),
                    message: get_s(p, "message"),
                })
                .collect(),
            files: list("files")
                .iter()
                .filter_map(|f| f.as_s().ok().cloned())
                .collect(),
            at: get_s(m, "at"),
            feedback: get_s(m, "feedback"),
            scoped: m
                .get("scoped")
                .and_then(|v| v.as_bool().ok())
                .copied()
                .unwrap_or(true),
            wip_branch: get_s(m, "wip_branch"),
            base_sha: get_s(m, "base_sha"),
            held: m
                .get("held")
                .and_then(|v| v.as_bool().ok())
                .copied()
                .unwrap_or(false),
            asked: get_list(m, "asked"),
            stalled: get_n(m, "stalled"),
            took_up: TookUp::from_map(m),
        })
    }

    /// The round to run again (the pull request watch, or Resume): parked,
    /// continuing from its WIP branch and its starting point, with a fresh
    /// budget and a fresh count of steps.
    pub fn resume_round(&self, now: chrono::DateTime<chrono::Utc>) -> Option<Round> {
        let kind = self.kind?;
        let mut r = Round::start(
            kind,
            self.number,
            &self.base_sha,
            &self.feedback,
            self.scoped,
            now,
        );
        r.wip_branch = self.wip_branch.clone();
        r.asked = self.asked.clone();
        r.took_up = self.took_up;
        Some(r.parked(false))
    }

    /// The unfinished round on a run record, if any.
    pub fn from_item(item: &HashMap<String, AttributeValue>) -> Option<Incomplete> {
        item.get(INCOMPLETE_FIELD).and_then(Incomplete::from_attr)
    }
}

/// How a run whose pull request is open reads when its last round didn't
/// finish. Never "failed": the pull request is there and can be resumed.
pub fn status_line(reason: &str) -> String {
    let reason = reason.trim().trim_end_matches('.');
    if reason.is_empty() {
        "Pull request open; the last fix round didn't finish.".to_string()
    } else {
        format!("Pull request open; the last fix round didn't finish: {reason}.")
    }
}

/// How a run reads when its last round's changes are done but held from
/// landing by CoderHelm's checks.
pub fn held_status_line(reason: &str) -> String {
    let reason = reason.trim().trim_end_matches('.');
    if reason.is_empty() {
        "Pull request open; the last fix round's changes are held, not landed.".to_string()
    } else {
        format!("Pull request open; the last fix round's changes are held, not landed: {reason}.")
    }
}

/// Why a round whose steps kept running out of time stopped: its last
/// steps saved nothing new (a dead end), or it used every step it may take.
/// `owed` is what it was still to do, in a person's words ("" when the
/// round didn't say).
pub fn out_of_time(round: &Round, owed: &str) -> String {
    // A round judged by its failing check or its findings ends with the
    // one line that names what is still failing, for a person.
    if let Some(line) = crate::round_step::hand_off_line(round) {
        return match owed.trim() {
            "" => line,
            owed => format!("{line}; not done: {owed}"),
        };
    }
    let why = if round.idle >= MAX_IDLE_STEPS {
        format!(
            "the {} stopped at a dead end: its last {} steps saved no new work ({} steps in all)",
            round.kind.label(),
            round.idle,
            round.attempt
        )
    } else {
        format!(
            "the {} used all {} steps a round may take",
            round.kind.label(),
            round.attempt.max(round.max_steps())
        )
    };
    match owed.trim() {
        "" => why,
        owed => format!("{why}; not done: {owed}"),
    }
}

/// Whether a round's "didn't finish" reason is one an older reader wrote
/// when a round had a fixed count of steps (three that ran out of time):
/// the round never reached a dead end, so the pull request watch runs it
/// again from its WIP branch, under today's continuation.
pub fn ended_on_step_count(reason: &str) -> bool {
    reason.contains("ran out of its time budget")
}

/// Why a round failed with an error.
pub fn errored(kind: Kind, error: &str) -> String {
    let error = error.lines().next().unwrap_or("").trim();
    format!("the {} hit an error ({})", kind.label(), cut(error, 300))
}

/// Whether Resume may run the last round again: the run finished with its
/// pull request open and says its last round didn't finish.
pub fn may_resume(status: &str, pr_number: u64, incomplete: bool) -> bool {
    incomplete && pr_number > 0 && matches!(status, "completed" | "success")
}

/// Whether Retry goes on from the round `inc` instead of starting the
/// ticket over: [`may_resume`], or a fix the round made and kept on its WIP
/// branch (`inc.held`) on a run that ended waiting on a person or failed.
/// Starting over threw that fix away.
pub fn may_resume_kept(status: &str, pr_number: u64, inc: &Incomplete) -> bool {
    may_resume(status, pr_number, true)
        || (inc.held
            && !inc.wip_branch.is_empty()
            && pr_number > 0
            && matches!(status, "needs_input" | "failed"))
}

/// Set on a run when a person's Retry sends it back to its red check, or to
/// the CI fix round that ended with its fix held: the worker gives the fix
/// loop a fresh count of cycles and stalls once, and removes it. What the
/// earlier fixes learned (`held_fix`) stays.
pub const RETRY_RED_CI_FIELD: &str = "ci_retry_fresh";

/// What a person's Retry of a red CI stop removes from the run record, so
/// its fix loop counts afresh, as Retry promises: the run's CI ending, the
/// signature of the last failure the stall rule compares with (kept, the
/// first cycle after Retry counted as a repeat and one push with the same
/// error ended it), the fixes pushed per failing test (the test ledger,
/// which stops a test after its count of pushes), and the rounds run again
/// after a fault. What the earlier
/// fixes learned (`held_fix`) stays: Retry goes on from it.
pub const RETRY_RED_CI_REMOVES: [&str; 4] = [
    "ci_end",
    "last_error_sig",
    "ci_test_fixes",
    "round_redrives",
];

/// What a person's Retry of a CI fix writes on the run record: the fields it
/// sets and those it removes.
#[derive(Debug, Clone, PartialEq)]
pub struct RetryUpdate {
    pub set: Vec<(&'static str, AttributeValue)>,
    pub remove: Vec<&'static str>,
}

/// A run that stopped on red CI, or on a CI fix it held, waits on CI again:
/// the push, stall and cycle counts afresh ([`RETRY_RED_CI_FIELD`]) and
/// [`RETRY_RED_CI_REMOVES`] gone. `round`: the held round, which goes on
/// first in place of its ending.
pub fn retry_ci_fix(run_id: &str, now: &str, round: Option<&Round>) -> RetryUpdate {
    let mut set = vec![
        ("status", s("awaiting_ci")),
        (
            "status_run_id",
            crate::run_ending::working(crate::run_ending::Working::AwaitingCi, run_id).sri_attr(),
        ),
        ("current_pass", s("awaiting_ci")),
        ("updated_at", s(now)),
        (RETRY_RED_CI_FIELD, s(now)),
        ("auto_fix_pushes", n(0)),
        ("stall_count", n(0)),
        ("last_fix_noop", AttributeValue::Bool(false)),
    ];
    let mut remove = RETRY_RED_CI_REMOVES.to_vec();
    if let Some(r) = round {
        set.push((FIELD, r.to_attr()));
        remove.push(INCOMPLETE_FIELD);
    }
    RetryUpdate { set, remove }
}

impl RetryUpdate {
    /// The update expression, over [`RetryUpdate::names`] and
    /// [`RetryUpdate::values`].
    pub fn expression(&self) -> String {
        let set: Vec<String> = (0..self.set.len())
            .map(|i| format!("#set{i} = :set{i}"))
            .collect();
        let gone: Vec<String> = (0..self.remove.len())
            .map(|i| format!("#gone{i}"))
            .collect();
        format!("SET {} REMOVE {}", set.join(", "), gone.join(", "))
    }

    pub fn names(&self) -> Vec<(String, String)> {
        let set = self.set.iter().enumerate();
        let gone = self.remove.iter().enumerate();
        set.map(|(i, (k, _))| (format!("#set{i}"), k.to_string()))
            .chain(gone.map(|(i, k)| (format!("#gone{i}"), k.to_string())))
            .collect()
    }

    pub fn values(&self) -> Vec<(String, AttributeValue)> {
        let set = self.set.iter().enumerate();
        set.map(|(i, (_, v))| (format!(":set{i}"), v.clone()))
            .collect()
    }
}

/// Whether Retry goes straight back to the red check on the run's own pull
/// request, instead of starting the ticket over: the run stopped on red CI
/// (`run_ending::Stop::RedCi`, code `red_ci`) with its pull request open.
/// The checks already run on the head are read, not run again, and nothing
/// is planned, built or reviewed again: only what was red is fixed.
pub fn may_retry_red_ci(status: &str, pr_number: u64, ending_reason: &str) -> bool {
    pr_number > 0 && status == "failed" && ending_reason.trim() == "red_ci"
}

/// The commits a round pushed and the files they changed, from a GitHub
/// compare (`base...head`) response.
pub fn pushed_from_compare(compare: &serde_json::Value) -> (Vec<Pushed>, Vec<String>) {
    let pushed = compare["commits"]
        .as_array()
        .map(|a| {
            a.iter()
                .map(|c| Pushed {
                    sha: c["sha"].as_str().unwrap_or("").to_string(),
                    message: c["commit"]["message"]
                        .as_str()
                        .unwrap_or("")
                        .lines()
                        .next()
                        .unwrap_or("")
                        .to_string(),
                })
                .filter(|p| !p.sha.is_empty())
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    let files = compare["files"]
        .as_array()
        .map(|a| {
            a.iter()
                .filter_map(|f| f["filename"].as_str().map(String::from))
                .collect()
        })
        .unwrap_or_default();
    // The newest commits matter most when the list is cut.
    let skip = pushed.len().saturating_sub(MAX_PUSHED);
    (pushed.into_iter().skip(skip).collect(), files)
}

/// One line for a progress note: what an unfinished round left, and
/// where. Work that landed is on the pull request; work the landing checks
/// refused is on its WIP branch with why. Never an ask to press Resume.
pub fn pushed_note(pushed: &[Pushed], files: &[String], wip: &str) -> String {
    if pushed.is_empty() {
        return "It saved no work before it stopped; the pull request is unchanged.".to_string();
    }
    let shas: Vec<String> = pushed
        .iter()
        .map(|p| p.sha.chars().take(7).collect())
        .collect();
    format!(
        "Its work so far ({} checkpoint commit(s): {}, {} file(s)) is kept on branch `{wip}`; \
         CoderHelm lands it with the round's next step.",
        pushed.len(),
        shas.join(", "),
        files.len()
    )
}

/// One line for a progress note: the work a stopped round finished landed
/// on the pull request as one commit.
pub fn landed_note(files: usize) -> String {
    format!(
        "The work it finished ({files} file(s)) is on the pull request as one commit; \
         what it couldn't do is named above."
    )
}

// ── What a step that ran out of time settled ────────────────────────────────

const SETTLED_START: &str = "\n\n## Settled by the steps before\n";
/// The heading of the section a step too short to run its checks leaves
/// (`implement::owed_first`).
pub const OWED_HEADING: &str = "\n\n## Owed from the step before\n";
/// The heading of what holds a round's fix (`held_fix::held_first`).
pub const HELD_HEADING: &str = "\n\n## What held this fix\n";
/// The heading of the fixes pushed before (`held_fix::tried_first`).
pub const TRIED_HEADING: &str = "\n\n## Fixes already pushed on this pull request\n";

/// The sections CoderHelm keeps in place in a round's instructions, each
/// written anew by the step that knows better. They stand after the rest.
const SECTIONS: [&str; 4] = [SETTLED_START, OWED_HEADING, HELD_HEADING, TRIED_HEADING];

/// Where the first of [`SECTIONS`] begins in `text`, its end when none does.
fn sections_at(text: &str) -> usize {
    let at = SECTIONS.iter().filter_map(|h| text.find(h));
    at.min().unwrap_or(text.len())
}

/// `text` around its section `heading`: before it, the section's own text,
/// and what follows it.
fn around_section<'a>(text: &'a str, heading: &str) -> Option<(&'a str, &'a str, &'a str)> {
    let (before, rest) = text.split_once(heading)?;
    let (own, after) = rest.split_at(sections_at(rest));
    Some((before, own, after))
}

/// `feedback` with `section` (its `heading` and text, or "" for none) in
/// place of the one it had. The other sections stay as they are.
pub fn with_section(feedback: &str, heading: &str, section: &str) -> String {
    match around_section(feedback, heading) {
        Some((before, _, after)) => format!("{before}{section}{after}"),
        None => format!("{feedback}{section}"),
    }
}

/// `feedback` with `note` among its instructions: ahead of the sections, so
/// none of them takes the note with it when it is written anew.
pub fn with_note(feedback: &str, note: &str) -> String {
    let from = feedback.len() - without_logs(feedback).1.len();
    let (_, after) = feedback.split_at(from);
    let (head, sections) = feedback.split_at(from + sections_at(after));
    format!("{head}\n\n{note}{sections}")
}

/// The files a step's tool calls wrote and put back (`log`: its
/// conversation), newest decision per file.
pub fn step_trail(log: &[serde_json::Value]) -> (Vec<String>, Vec<String>) {
    let mut written: Vec<String> = Vec::new();
    let mut restored: Vec<String> = Vec::new();
    let mut put = |path: &str, back: bool| {
        let path = path.trim().to_string();
        if path.is_empty() {
            return;
        }
        written.retain(|p| *p != path);
        restored.retain(|p| *p != path);
        if back {
            restored.push(path);
        } else {
            written.push(path);
        }
    };
    for entry in log {
        let Some(blocks) = entry["content"].as_array() else {
            continue;
        };
        for b in blocks.iter().filter(|b| b["type"] == "tool_use") {
            let input = &b["input"];
            match b["name"].as_str().unwrap_or("") {
                "restore_file" => put(input["path"].as_str().unwrap_or(""), true),
                "write_file" | "edit_file" => put(input["path"].as_str().unwrap_or(""), false),
                "batch_write" => {
                    // A deleted file is part of the step's work too.
                    for f in input["files"].as_array().into_iter().flatten() {
                        put(f["path"].as_str().unwrap_or(""), false);
                    }
                }
                _ => {}
            }
        }
    }
    (written, restored)
}

/// A continuing round's instructions with what its steps so far settled,
/// so the next step goes on from them instead of deciding them again: a
/// review fix round ran out of time three steps in a row on one finding,
/// each step reading the same files again and editing a file the step
/// before had put back on purpose, then putting it back again. Replaces an
/// earlier such section, keeping what it said.
pub fn settled_first(feedback: &str, log: &[serde_json::Value]) -> String {
    // The section sits before the "owed" one (`implement::owed_first`): what
    // is to run first is read last.
    let (head, owed) = match feedback.find(OWED_HEADING) {
        Some(i) => feedback.split_at(i),
        None => (feedback, ""),
    };
    let (base, mut written, mut restored, after) = match around_section(head, SETTLED_START) {
        Some((before, own, after)) => {
            let (w, r) = settled_of(own);
            (before, w, r, after)
        }
        None => (head, Vec::new(), Vec::new(), ""),
    };
    let (w, r) = step_trail(log);
    for p in w {
        restored.retain(|x| *x != p);
        if !written.contains(&p) {
            written.push(p);
        }
    }
    for p in r {
        written.retain(|x| *x != p);
        if !restored.contains(&p) {
            restored.push(p);
        }
    }
    if written.is_empty() && restored.is_empty() {
        return format!("{base}{after}{owed}");
    }
    let list = |v: &[String]| {
        v.iter()
            .map(|p| format!("`{p}`"))
            .collect::<Vec<_>>()
            .join(", ")
    };
    let mut out = format!(
        "{base}{SETTLED_START}The steps before this one ran out of time; their work is \
         committed on this branch. Go on from it: don't read again what you need only to \
         re-decide these, and don't undo them unless the task names the file."
    );
    if !written.is_empty() {
        out.push_str(&format!("\n- Written: {}", list(&written)));
    }
    if !restored.is_empty() {
        out.push_str(&format!(
            "\n- Put back to the base branch on purpose (leave them as they are): {}",
            list(&restored)
        ));
    }
    out.push_str(after);
    out.push_str(owed);
    out
}

/// The files an earlier section listed.
fn settled_of(section: &str) -> (Vec<String>, Vec<String>) {
    let files = |line: &str| -> Vec<String> {
        line.split('`')
            .enumerate()
            .filter(|(i, p)| i % 2 == 1 && !p.trim().is_empty())
            .map(|(_, p)| p.trim().to_string())
            .collect()
    };
    let mut w = Vec::new();
    let mut r = Vec::new();
    for l in section.lines() {
        if l.starts_with("- Written:") {
            w = files(l);
        } else if l.starts_with("- Put back") {
            r = files(l);
        }
    }
    (w, r)
}

#[cfg(test)]
mod tests {

    /// Retry of a run that stopped on red CI goes back to that check on the
    /// same run; any other stop starts the ticket over as before.
    #[test]
    fn a_retry_counts_the_fix_loop_afresh_and_keeps_what_was_learned() {
        let round = Round::start(Kind::CiFix, 1, "abc", "Fix CI.", true, now());
        for held in [None, Some(&round)] {
            let u = retry_ci_fix("r1", "t", held);
            for field in RETRY_RED_CI_REMOVES {
                assert!(u.remove.contains(&field), "{field}: {u:?}");
            }
            for (field, starts) in [
                ("auto_fix_pushes", n(0)),
                ("stall_count", n(0)),
                ("last_fix_noop", AttributeValue::Bool(false)),
                (RETRY_RED_CI_FIELD, s("t")),
            ] {
                assert!(u.set.contains(&(field, starts)), "{field}: {u:?}");
            }
            assert_eq!(u.remove.contains(&INCOMPLETE_FIELD), held.is_some());
            assert_eq!(u.set.iter().any(|(k, _)| *k == FIELD), held.is_some());
            // What the earlier fixes learned is never touched.
            let names = u.names();
            assert!(!names.iter().any(|(_, field)| field == "ci_held_fix"));
            // The table refuses a name or a value the expression doesn't use.
            let said = format!("{} ", u.expression().replace(',', " "));
            let values = u.values();
            for used in names
                .iter()
                .map(|(k, _)| k)
                .chain(values.iter().map(|(k, _)| k))
            {
                assert!(said.contains(&format!("{used} ")), "{used}: {said}");
            }
        }
    }

    #[test]
    fn retry_of_a_red_ci_stop_goes_back_to_the_red_check() {
        assert!(may_retry_red_ci("failed", 12, "red_ci"));
        assert!(!may_retry_red_ci("failed", 0, "red_ci"), "no pull request");
        assert!(!may_retry_red_ci("failed", 12, "error:timeout"));
        assert!(!may_retry_red_ci("cancelled", 12, "red_ci"));
    }

    /// A fix a round made and kept on its WIP branch is gone on from by
    /// Retry, whether the run ended waiting on a person or failed; a run
    /// with nothing kept starts over as before.
    #[test]
    fn retry_goes_on_from_a_kept_fix() {
        let now = chrono::Utc::now();
        let mut round = Round::start(Kind::CiFix, 1, "abc", "Fix CI.", true, now);
        round.wip_branch = wip_branch("feat/cart");
        let kept = Incomplete::held(&round, "its checks hadn't run on its last edit", "t");
        assert!(may_resume_kept("needs_input", 7, &kept));
        assert!(may_resume_kept("failed", 7, &kept));
        assert!(!may_resume_kept("needs_input", 0, &kept));
        let left = Incomplete::of(&round, "out of time", "t");
        assert!(!may_resume_kept("needs_input", 7, &left));
        assert!(may_resume_kept("completed", 7, &left));
        let resumed = kept.resume_round(now).expect("a round");
        assert_eq!(resumed.wip_branch, "coderhelm-wip/feat/cart");
    }

    /// Whoever takes up a round's work answers what the round was asked.
    #[test]
    fn a_round_keeps_which_requests_it_answers() {
        let mut round = Round::start(Kind::Feedback, 1, "abc", "Say it shorter.", false, now());
        round.wip_branch = wip_branch("feat/cart");
        round.asked = vec!["review-comment-31".into(), "said-t-0".into()];
        let back = Round::from_attr(&round.parked(true).to_attr()).unwrap();
        assert_eq!(back.asked, round.asked);
        assert_eq!(back.comments, None);
        round.comments = Some(Vec::new());
        let back = Round::from_attr(&round.to_attr()).unwrap();
        assert_eq!(back.comments, round.comments);
        let left = Incomplete::of(&back, "out of time", "t");
        let left = Incomplete::from_attr(&left.to_attr()).unwrap();
        assert_eq!(left.asked, round.asked);
        assert_eq!(left.resume_round(now()).unwrap().asked, round.asked);
        let work = crate::held_work::Outstanding::from_incomplete(&left).unwrap();
        assert_eq!(work.asked, round.asked);
    }

    use super::*;
    use chrono::TimeZone;

    fn now() -> chrono::DateTime<chrono::Utc> {
        chrono::Utc
            .with_ymd_and_hms(2026, 10, 26, 14, 0, 0)
            .single()
            .unwrap()
    }

    #[test]
    fn a_round_has_its_own_budget_from_when_it_starts() {
        let r = Round::start(Kind::ReviewFix, 2, "abc", "fix it", true, now());
        assert_eq!(r.attempt, 1);
        assert_eq!(r.state, State::Running);
        let deadline = chrono::DateTime::parse_from_rfc3339(&r.deadline_at).unwrap();
        assert_eq!(
            (deadline.with_timezone(&chrono::Utc) - now()).num_seconds(),
            BUDGET_SECS as i64
        );
        // Picked up later, the budget starts again from then: the run's own
        // age never counts.
        let later = now() + chrono::Duration::hours(5);
        let again = r.parked(true).resumed(later);
        assert_eq!(again.attempt, 2);
        assert_eq!(again.state, State::Running);
        let d = chrono::DateTime::parse_from_rfc3339(&again.deadline_at).unwrap();
        assert_eq!(
            (d.with_timezone(&chrono::Utc) - later).num_seconds(),
            BUDGET_SECS as i64
        );
        assert_eq!(again.base_sha, "abc");
    }

    /// What a comment's round took up is known to whoever takes that one up.
    #[test]
    fn a_round_hands_on_what_it_took_up() {
        let mut planned = Round::start(Kind::PlannedWork, 2, "", "Build it.", false, now());
        planned.stalled = 1;
        let tried = Tried {
            number: 2,
            stalled: 1,
        };
        let left = Incomplete::of(&planned, "out of time", "t");
        let left = Incomplete::from_attr(&left.to_attr()).unwrap();
        assert_eq!(left.hands_on(), planned.hands_on());
        assert_eq!(left.hands_on().planned, Some(tried));

        let mut round = Round::start(Kind::Feedback, 0, "", "Say it shorter.", false, now());
        assert_eq!(round.hands_on(), TookUp::default());
        round.took_up = left.hands_on();
        let back = Round::from_attr(&round.parked(true).to_attr()).unwrap();
        assert_eq!(back.hands_on(), round.took_up);
        let mut left = Incomplete::of(&back, "out of time", "t");
        left.kind = Some(Kind::SecurityFix);
        let left = Incomplete::from_attr(&left.to_attr()).unwrap();
        let both = TookUp {
            security: true,
            planned: Some(tried),
        };
        assert_eq!(left.hands_on(), both);
        // A record from before this was kept.
        let old = HashMap::from([("kind".to_string(), s("feedback"))]);
        let old = Round::from_attr(&AttributeValue::M(old)).unwrap();
        assert_eq!(old.took_up, TookUp::default());
    }

    #[test]
    fn a_round_continues_while_its_steps_make_progress() {
        // Every step saves new checkpoints: it goes on past three steps,
        // up to the ceiling.
        let mut r = Round::start(Kind::Feedback, 1, "", "", true, now());
        r.last_head = "h0".into();
        let mut continued = 0;
        while r.may_continue() {
            r = r.stepped(&format!("h{}", continued + 1));
            assert!(r.idle == 0);
            if !r.may_continue() {
                break;
            }
            r = r.parked(true).resumed(now());
            continued += 1;
        }
        assert!(continued > 3, "{continued}");
        assert_eq!(r.attempt, MAX_STEPS);
        assert!(out_of_time(&r, "").contains(&format!("used all {MAX_STEPS} steps")));
        // Parking without using the budget (deferred before it started)
        // doesn't spend a step.
        let fresh = Round::start(Kind::ReviewFix, 1, "", "", true, now());
        assert_eq!(fresh.parked(false).attempt, 1);
    }

    #[test]
    fn a_ci_fix_round_goes_past_its_usual_steps_while_they_save_work() {
        let mut r = Round::start(Kind::CiFix, 1, "", "", true, now());
        r.ci_only = "on the preview in a browser".into();
        r.last_head = "h0".into();
        let mut steps = 1;
        while r.may_continue() {
            r = r.stepped(&format!("h{steps}")).parked(true).resumed(now());
            steps += 1;
            if steps > 20 {
                break;
            }
        }
        // Every step saved work: twice the usual count, never one step.
        assert_eq!(r.attempt, CI_FIX_MAX_STEPS * 2);
        let mut idle = Round::start(Kind::CiFix, 1, "", "", true, now());
        idle.last_head = "h0".into();
        idle = idle.stepped("h0").parked(true).resumed(now()).stepped("h0");
        assert!(!idle.may_continue(), "two steps that saved nothing");
    }

    #[test]
    fn a_round_stops_only_at_a_dead_end() {
        let mut r = Round::start(Kind::ReviewFix, 1, "", "", true, now());
        r.last_head = "open".into();
        // One step that saved nothing is not a dead end.
        r = r.stepped("open");
        assert_eq!(r.idle, 1);
        assert!(r.may_continue());
        // A step that saves work again resets it.
        r = r.parked(true).resumed(now()).stepped("next");
        assert_eq!(r.idle, 0);
        assert!(r.may_continue());
        // A head that couldn't be read saved nothing as far as is known.
        r = r.parked(true).resumed(now()).stepped("");
        r = r.parked(true).resumed(now()).stepped("next");
        assert_eq!(r.idle, MAX_IDLE_STEPS);
        assert!(!r.may_continue());
        let why = out_of_time(&r, "the unit test for the cart total");
        assert!(why.contains("dead end"), "{why}");
        assert!(
            why.ends_with("not done: the unit test for the cart total"),
            "{why}"
        );
        assert!(!why.contains("Resume"));
        assert!(!ended_on_step_count(&why));
        // The fixed count an older reader wrote is run again by itself.
        assert!(ended_on_step_count(
            "the review fix round ran out of its time budget 3 times in a row"
        ));
    }

    #[test]
    fn rounds_round_trip_through_the_record() {
        let r = Round::start(Kind::Feedback, 3, "sha1", "comments", false, now()).parked(false);
        let back = Round::from_attr(&r.to_attr()).unwrap();
        assert_eq!(back, r);
        let item = HashMap::from([(FIELD.to_string(), r.to_attr())]);
        assert_eq!(Round::from_item(&item), Some(r.clone()));

        let mut inc = Incomplete::of(&r, "the review fix round ran out of its time budget", "t");
        inc.pushed = vec![Pushed {
            sha: "0123456789".into(),
            message: "Add the block".into(),
        }];
        inc.files = vec!["src/a.ts".into()];
        let back = Incomplete::from_attr(&inc.to_attr()).unwrap();
        assert_eq!(back, inc);
    }

    #[test]
    fn a_round_writes_to_its_own_branch_and_resume_continues_from_it() {
        assert_eq!(wip_branch("feature/abc-7"), "coderhelm-wip/feature/abc-7");
        assert_ne!(wip_branch("x"), "x");
        let mut r = Round::start(Kind::ReviewFix, 2, "base1", "Add the tabs", true, now());
        r.wip_branch = wip_branch("feature/abc-7");
        let inc = Incomplete::of(&r, "out of time", "t");
        assert_eq!(inc.wip_branch, "coderhelm-wip/feature/abc-7");
        assert_eq!(inc.base_sha, "base1");
        let back = Incomplete::from_attr(&inc.to_attr()).unwrap();
        let again = back.resume_round(now()).unwrap();
        assert_eq!(again.state, State::Pending);
        assert_eq!(again.wip_branch, "coderhelm-wip/feature/abc-7");
        assert_eq!(again.base_sha, "base1");
        assert_eq!(again.feedback, "Add the tabs");
        assert!(Incomplete::default().resume_round(now()).is_none());
    }

    #[test]
    fn the_long_feedback_of_a_parked_round_is_cut() {
        let big = "x".repeat(MAX_FEEDBACK_CHARS * 2);
        let r = Round::start(Kind::CiFix, 1, "", &big, true, now());
        assert!(r.feedback.len() <= MAX_FEEDBACK_CHARS);
    }

    #[test]
    fn the_status_says_the_pr_is_open_never_failed() {
        let mut r = Round::start(Kind::ReviewFix, 1, "", "", true, now());
        r.attempt = 5;
        r.idle = MAX_IDLE_STEPS;
        let line = status_line(&out_of_time(&r, ""));
        assert_eq!(
            line,
            "Pull request open; the last fix round didn't finish: the review fix round stopped at a dead end: its last 2 steps saved no new work (5 steps in all)."
        );
        assert!(!line.to_lowercase().contains("failed"));
        assert_eq!(
            status_line(""),
            "Pull request open; the last fix round didn't finish."
        );
        assert_eq!(
            errored(Kind::Feedback, "model call failed\nstack"),
            "the feedback round hit an error (model call failed)"
        );
    }

    #[test]
    fn resume_is_offered_only_for_an_open_pr_whose_round_stopped() {
        assert!(may_resume("completed", 12, true));
        assert!(!may_resume("completed", 12, false));
        assert!(!may_resume("completed", 0, true));
        assert!(!may_resume("merged", 12, true));
        assert!(!may_resume("running", 12, true));
    }

    #[test]
    fn what_a_round_pushed_comes_from_the_compare() {
        let compare = serde_json::json!({
            "commits": [
                {"sha": "aaaaaaa111", "commit": {"message": "Add the tabs\n\nbody"}},
                {"sha": "bbbbbbb222", "commit": {"message": "Add the tests"}}
            ],
            "files": [{"filename": "src/tabs.ts"}, {"filename": "src/tabs.test.ts"}]
        });
        let (pushed, files) = pushed_from_compare(&compare);
        assert_eq!(pushed.len(), 2);
        assert_eq!(pushed[0].message, "Add the tabs");
        assert_eq!(files, vec!["src/tabs.ts", "src/tabs.test.ts"]);
        let note = pushed_note(&pushed, &files, "coderhelm-wip/feature/x");
        assert!(note.contains("2 checkpoint commit(s): aaaaaaa, bbbbbbb, 2 file(s)"));
        assert!(note.contains("`coderhelm-wip/feature/x`"));
        assert!(!note.contains("Resume"), "{note}");
        assert!(landed_note(2).contains("on the pull request"));
        assert!(pushed_note(&[], &[], "w").contains("the pull request is unchanged"));
    }

    #[test]
    fn a_pass_name_points_to_its_round() {
        assert_eq!(Kind::of_pass("ci_fix:2"), Kind::CiFix);
        assert_eq!(Kind::of_pass("feedback"), Kind::Feedback);
        assert_eq!(Kind::of_pass("implement"), Kind::ReviewFix);
        assert_eq!(Kind::of_pass("security_fix:1"), Kind::SecurityFix);
        assert_eq!(Kind::of_pass("planned_work:2"), Kind::PlannedWork);
        for k in [
            Kind::CiFix,
            Kind::ReviewFix,
            Kind::Feedback,
            Kind::SecurityFix,
            Kind::Conflict,
            Kind::PlannedWork,
        ] {
            assert_eq!(Kind::parse(k.as_str()), Some(k));
        }
        for k in [Kind::CiFix, Kind::ReviewFix, Kind::Feedback] {
            assert_eq!(Kind::parse(k.as_str()), Some(k));
        }
    }

    /// The sweep is Python: it must use the same fields and numbers.
    #[test]
    fn the_stuck_run_sweep_knows_rounds() {
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
        let sweep =
            std::fs::read_to_string(root.join("lambda/stuck-run-cleanup/handler.py")).unwrap();
        assert!(sweep.contains(&format!("ROUND_FIELD = \"{FIELD}\"")));
        assert!(sweep.contains(&format!("INCOMPLETE_FIELD = \"{INCOMPLETE_FIELD}\"")));
        assert!(sweep.contains(&format!("ROUND_SWEEP_GRACE_SECONDS = {SWEEP_GRACE_SECS}")));
        assert!(sweep.contains(&format!("ROUND_BUDGET_SECONDS = {BUDGET_SECS}")));
        assert!(sweep.contains("Pull request open; the last fix round didn't finish"));
        for k in [
            Kind::CiFix,
            Kind::ReviewFix,
            Kind::Feedback,
            Kind::SecurityFix,
            Kind::Conflict,
            Kind::PlannedWork,
        ] {
            assert!(
                sweep.contains(&format!("\"{}\": \"{}\"", k.as_str(), k.label())),
                "the sweep names the {}",
                k.label()
            );
        }
    }

    #[test]
    fn what_stands_after_the_logs_is_never_cut_with_them() {
        let logs = "log line\n".repeat(MAX_FEEDBACK_CHARS);
        let said = "\n\nPR review comments:\nKeep the total's name.";
        let fb = format!("Fix CI.{}{said}", logs_part(&logs));
        let fb = with_section(
            &fb,
            HELD_HEADING,
            &format!("{HELD_HEADING}`npm test` failed"),
        );
        let kept = cut_feedback(&fb);
        assert!(kept.len() <= MAX_FEEDBACK_CHARS, "{}", kept.len());
        assert!(kept.contains("log line"));
        assert!(kept.ends_with("name.\n\n## What held this fix\n`npm test` failed"));
        assert_eq!(cut_feedback(&kept), kept);
        let (before, after) = without_logs(&kept);
        assert_eq!(before, "Fix CI.");
        assert!(after.starts_with(said) && !after.contains("log line"));
        // A round parked by an earlier version has no end after its logs.
        let old = format!("Fix CI.{LOGS_START}{logs}{TRIED_HEADING}- Push 1: a guess");
        assert_eq!(
            without_logs(&old),
            ("Fix CI.", &*format!("{TRIED_HEADING}- Push 1: a guess"))
        );
        // Logs that say they end there end only at their own end.
        let sly = logs_part(&format!("a{LOGS_END}b"));
        assert_eq!(without_logs(&sly), ("", ""));
    }

    #[test]
    fn a_section_written_anew_leaves_the_others() {
        let section = |h: &str, text: &str| format!("{h}{text}");
        let mut fb = "Fix CI.".to_string();
        for (h, text) in [(HELD_HEADING, "red"), (TRIED_HEADING, "push 1")] {
            fb = with_section(&fb, h, &section(h, text));
        }
        let fb = with_note(&fb, "Only CI runs this check.");
        let fb = with_section(&fb, OWED_HEADING, &section(OWED_HEADING, "npm test"));
        let anew = with_section(&fb, HELD_HEADING, &section(HELD_HEADING, "still red"));
        for kept in ["Only CI runs", "push 1", "npm test", "still red"] {
            assert!(anew.contains(kept), "{kept}: {anew}");
        }
        assert_eq!(anew.matches("What held this fix").count(), 1);
        let step = vec![serde_json::json!({"role": "assistant", "content": [
            {"type": "tool_use", "name": "write_file", "input": {"path": "src/a.ts"}}]})];
        let twice = settled_first(&settled_first(&anew, &step), &step);
        for kept in ["push 1", "npm test", "still red", "`src/a.ts`"] {
            assert_eq!(twice.matches(kept).count(), 1, "{kept}: {twice}");
        }
        assert!(!with_section(&anew, HELD_HEADING, "").contains("still red"));
    }

    #[test]
    fn a_continuing_step_is_told_what_the_steps_before_settled() {
        use serde_json::json;
        let call = |name: &str, path: &str| json!({"role": "assistant", "content": [{"type": "tool_use", "name": name, "input": {"path": path}}]});
        let step1 = vec![
            call("write_file", "e2e/tests/a.spec.ts"),
            call("edit_file", "e2e/data/bookshelves.ts"),
            call("restore_file", "e2e/data/bookshelves.ts"),
        ];
        let fb = settled_first("Fix the finding.", &step1);
        assert!(
            fb.starts_with("Fix the finding.\n\n## Settled by the steps before"),
            "{fb}"
        );
        assert!(fb.contains("- Written: `e2e/tests/a.spec.ts`"), "{fb}");
        assert!(
            fb.contains("on purpose (leave them as they are): `e2e/data/bookshelves.ts`"),
            "{fb}"
        );
        // The next step's own decisions replace the section, keeping the rest.
        let step2 = vec![call("edit_file", "apps/web/x.tsx")];
        let fb2 = settled_first(&fb, &step2);
        assert_eq!(fb2.matches("## Settled by the steps before").count(), 1);
        assert!(
            fb2.contains("- Written: `e2e/tests/a.spec.ts`, `apps/web/x.tsx`"),
            "{fb2}"
        );
        assert!(fb2.contains("`e2e/data/bookshelves.ts`"));
        assert_eq!(settled_first("x", &[]), "x");
        // The owed checks stay last, whole.
        let owed = format!("Fix it.{OWED_HEADING}Run these first.");
        let fb3 = settled_first(&owed, &step2);
        assert!(
            fb3.ends_with(&format!("{OWED_HEADING}Run these first.")),
            "{fb3}"
        );
        assert!(fb3.contains("## Settled by the steps before"));
    }
}
