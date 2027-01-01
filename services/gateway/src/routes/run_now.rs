//! What a run does now ([`runner_api::run_now`]), from what its record says.
//!
//! One place makes it, for the terminal's list (`local_runs::steer`), one run
//! in full (`GET /api/runner/runs/{run_id}/now`) and the API's run
//! (`GET /api/runs/{run_id}`), so they never say different things. Nothing
//! here writes, starts or asks a model, and what the record doesn't say is
//! left out.

use aws_sdk_dynamodb::types::AttributeValue;
use chrono::{DateTime, SecondsFormat, Utc};
use common::local_runs::store::{person_of, RunRecord};
use common::plan_repos::PlanRepos;
use common::run_state::{list_key, AgentNow, TaskMarks, AGENT_FIELD, TASKS_FIELD};
use common::run_status as rs;
use common::steer::Route;
use runner_api::machines::{Executor, LocalState};
use runner_api::progress::{Event, StepStatus, Summary};
use runner_api::run::RoundKind;
use runner_api::run_now::{
    model_name, note_words, ContextUse, PullChecks, RunNow, RunPull, RunSpec, RunStep, RunTask,
    ANSWER, CANCEL, DONE, NEXT, NOW, RETRY, SAY, STUCK,
};
use runner_api::steer::RunRow;

use super::run_search::Item;

/// What [`live`] reads beside a [`RunRow`]'s own fields.
pub(crate) const FIELDS: [&str; 27] = [
    AGENT_FIELD,
    TASKS_FIELD,
    "pass_history",
    "last_note",
    "last_note_at",
    "github_wait",
    "planned_with",
    "coded_with",
    "run_guard",
    common::plan_repos::FIELD,
    "runner_person_name",
    "local_taken_over_by",
    common::local_runs::store::INTERRUPTED_AT,
    common::local_runs::store::WAIT_ENDED,
    common::local_runs::landing::FIELD,
    common::run_round::INCOMPLETE_FIELD,
    common::run_ending::FIELD_ENDING,
    "pr_outcome",
    "ci_last",
    common::merge_standing::FIELD,
    common::draft_hold::FIELD,
    common::preview::FIELD,
    common::steer::FIELD,
    "origin_executor",
    // What the ticket's other runs are judged by.
    "ticket_source",
    "retried_as",
    "local_fallback_at",
];

/// Who asks, for what they may do.
pub(crate) struct Who<'a> {
    pub person: &'a str,
    /// Their role may start and stop work.
    pub member: bool,
    /// The team's token limits leave room for more work.
    pub room: bool,
}

fn text(i: &Item, k: &str) -> String {
    i.get(k)
        .and_then(|v| v.as_s().ok())
        .cloned()
        .unwrap_or_default()
}

fn time(s: &str) -> Option<DateTime<Utc>> {
    DateTime::parse_from_rfc3339(s)
        .ok()
        .map(|t| t.with_timezone(&Utc))
}

fn said(t: DateTime<Utc>) -> String {
    t.to_rfc3339_opts(SecondsFormat::Secs, true)
}

/// A time as it is said here; empty for one that can't be read.
fn at(s: &str) -> String {
    time(s).map(said).unwrap_or_default()
}

fn at_secs(n: i64) -> Option<DateTime<Utc>> {
    (n > 0).then(|| DateTime::from_timestamp(n, 0)).flatten()
}

/// The step a run's record names, as a sentence.
fn step_title(pass: &str) -> String {
    // `ci_fix:2` is the second one of its kind.
    let base = pass.split(':').next().unwrap_or(pass);
    match base {
        "triage" => "Reading the ticket".into(),
        "plan" => "Writing the plan".into(),
        "implement" => "Writing the code".into(),
        "test" => "Running the tests".into(),
        "security" => "Checking the change for security problems".into(),
        "review" => "Reviewing the change".into(),
        "pr" => "Opening the pull request".into(),
        "feedback" => "Answering the review".into(),
        "ci_fix" => "Fixing the failing check".into(),
        "conflict" => "Settling a merge conflict".into(),
        "awaiting_ci" => "Waiting for the checks".into(),
        SENT => "Checking the changes the machine sent".into(),
        other => {
            let words = other.replace('_', " ");
            let mut c = words.trim().chars();
            c.next()
                .map(|f| f.to_uppercase().collect::<String>() + c.as_str())
                .unwrap_or_default()
        }
    }
}

/// The step of a round whose work left the machine and is looked at here.
const SENT: &str = "sent";

/// The step of the run's round on a machine: from what the round is for, as
/// `common::local_runs::place::facts` takes it. The record's own step stays
/// what it was before the round (the plan, or the wait for the checks).
/// `None` when no machine works on the run.
fn machine_step(rec: &RunRecord) -> Option<&'static str> {
    use LocalState as L;
    if rec.executor != Executor::Local || rs::OVER.contains(&rec.status.as_str()) {
        return None;
    }
    if rec.status == rs::CLOSED {
        return None;
    }
    let goes_on = [rs::RUNNING, rs::AWAITING_CI].contains(&rec.status.as_str());
    match (rec.state, rec.kind) {
        (Some(L::Uploading | L::Checking), RoundKind::Plan) if goes_on => Some("plan"),
        (Some(L::Uploading | L::Checking), _) if goes_on => Some(SENT),
        (Some(L::Running), kind) if leased(rec) || rec.status == rs::RUNNING => Some(match kind {
            RoundKind::Plan => "plan",
            RoundKind::Initial | RoundKind::Answer | RoundKind::Continue => "implement",
            RoundKind::ReviewFix | RoundKind::HumanReview => "feedback",
            RoundKind::CiFix => "ci_fix",
            RoundKind::Conflict => "conflict",
        }),
        _ => None,
    }
}

/// A machine holds the run now.
fn leased(rec: &RunRecord) -> bool {
    !rec.lease.holder.is_empty() && rec.lease.until > Utc::now().timestamp()
}

/// The step the run is in.
fn step_of(rec: &RunRecord, row: &RunRow) -> String {
    machine_step(rec).map_or_else(|| row.step.clone(), str::to_string)
}

/// The steps the record lists, each with when it started. The same one twice
/// in a row is one step that went on.
fn passes(i: &Item) -> Vec<(String, String)> {
    let mut out: Vec<(String, String)> = Vec::new();
    let list = i.get("pass_history").and_then(|v| v.as_l().ok());
    for m in list.into_iter().flatten().filter_map(|v| v.as_m().ok()) {
        let get = |k: &str| {
            m.get(k)
                .and_then(|v: &AttributeValue| v.as_s().ok())
                .cloned()
                .unwrap_or_default()
        };
        let (pass, started) = (get("pass"), get("started_at"));
        if !pass.is_empty() && out.last().is_none_or(|(p, _)| *p != pass) {
            out.push((pass, started));
        }
    }
    out
}

/// When the step the run is in started, when the record says it.
fn step_since(i: &Item, step: &str) -> Option<DateTime<Utc>> {
    passes(i)
        .last()
        .filter(|(p, _)| p == step)
        .and_then(|(_, t)| time(t))
}

/// The count of the plan's tasks that the last look at the branch found done.
/// `None` before the first look.
fn counted(i: &Item) -> Option<u32> {
    let v: serde_json::Value = serde_json::from_str(&text(i, "run_guard")).ok()?;
    v["tasks_last"].as_u64().and_then(|n| u32::try_from(n).ok())
}

/// The plan's repositories, when it has several.
pub(crate) fn across(i: &Item) -> Option<PlanRepos> {
    PlanRepos::from_json(&text(i, common::plan_repos::FIELD)).filter(|p| p.parts.len() > 1)
}

/// Whether the coding began, or may have: a run from before the steps were
/// kept doesn't say it.
fn coded(i: &Item) -> bool {
    let before = |p: &str| matches!(p, "" | "triage" | "plan");
    let steps = passes(i);
    let pull = i.get("pr_number").and_then(|v| v.as_n().ok());
    let waits = [
        rs::PENDING,
        rs::QUEUED,
        rs::RUNNING,
        rs::NEEDS_INPUT,
        rs::AWAITING_SETUP,
    ];
    !text(i, "coded_with").is_empty()
        || text(i, "origin_executor") == "local"
        || pull.is_some_and(|n| n != "0")
        || steps.iter().any(|(p, _)| !before(p))
        || (steps.is_empty()
            && (!before(&text(i, "current_pass")) || !waits.contains(&text(i, "status").as_str())))
}

/// The plan's repositories still to be built: before the pull request, or
/// before the last one of a plan across several.
fn to_build(i: &Item) -> bool {
    match across(i) {
        Some(p) => p.parts.iter().any(|a| a.pr == 0),
        None => {
            let pull = i.get("pr_number").and_then(|v| v.as_n().ok());
            pull.is_none_or(|n| n == "0")
        }
    }
}

/// The cloud's coder may work on the plan now. The same step is claimed for
/// a fix too: what the marks say of the coding tells them apart.
fn coding(i: &Item) -> bool {
    text(i, "status") == rs::RUNNING
        && text(i, "current_pass") == "implement"
        && to_build(i)
        && text(i, "executor") != "local"
        && text(i, "github_wait").trim().is_empty()
        && person_of(i).is_none()
}

/// Which plan's tasks are asked for.
enum Of<'a> {
    /// The saved list's.
    List(&'a str),
    /// Those of a plan with this many.
    Many(u32),
    /// The run's, whichever they are.
    Any,
}

/// What the record says of the plan's tasks, when it is of these.
fn marks(i: &Item, of: Of) -> Option<TaskMarks> {
    TaskMarks::of_item(i).filter(|m| {
        m.total > 0
            && match of {
                Of::List(l) => m.plan == list_key(l),
                Of::Many(n) => m.total == n,
                Of::Any => true,
            }
    })
}

/// The marks are of the work that goes on now: the cloud's coder's, or the
/// machine's round's.
fn is_now(i: &Item, m: &TaskMarks) -> bool {
    let rec = RunRecord::from_item(i);
    match m.round {
        0 => m.coding && coding(i),
        n => rec.executor == Executor::Local && rec.round == n && goes_on(&rec.status),
    }
}

/// How many of the plan's tasks are done, and how many there are, from its
/// saved `list` (empty when it wasn't read). A list without every
/// repository's part, because one was linked in later, isn't the whole plan:
/// the plan's repositories have the counts then.
pub(crate) fn counts(i: &Item, list: &str) -> (Option<u32>, Option<u32>) {
    let plan = across(i);
    let has = |repo: &str| {
        list.lines()
            .filter_map(|l| l.strip_prefix("## "))
            .any(|h| h.trim().eq_ignore_ascii_case(repo))
    };
    let whole = plan
        .as_ref()
        .is_none_or(|p| p.parts.iter().all(|a| has(&a.repo)));
    let (done, total) = match &plan {
        Some(p) if !whole => p.counts(),
        _ => common::plan_repos::count_tasks(list),
    };
    // The last look's count is one repository's.
    let looked = counted(i).filter(|_| plan.is_none());
    let done = match done {
        // Nothing ticked is only sure to be nothing done before the coding.
        0 if coded(i) => looked,
        0 if total == 0 => looked,
        n => Some(n),
    };
    // While it codes, the one it is at is ticked and not done.
    let told = marks(
        i,
        match total {
            0 => Of::Any,
            _ if whole && !list.is_empty() => Of::List(list),
            n => Of::Many(n),
        },
    );
    if let Some(m) = told.as_ref().filter(|m| is_now(i, m)) {
        return (Some(m.done), Some(m.total));
    }
    // Nothing newer than the end of the coding says how many are done.
    let done = done.or(told.as_ref().filter(|m| m.round == 0).map(|m| m.done));
    let total = told.map_or(total, |m| m.total);
    let fits = |n: &u32| total == 0 || *n <= total;
    (done.filter(fits), (total > 0).then_some(total))
}

/// Something works on it: not a person, and nothing it waits for.
fn works(i: &Item, rec: &RunRecord, row: &RunRow) -> bool {
    use LocalState as L;
    let holds = rec.executor == Executor::Local
        && matches!(
            rec.state,
            Some(
                L::AwaitingStart
                    | L::NeedsAnswer
                    | L::Limit
                    | L::StoppedReporting
                    | L::HeldFiles
                    | L::Refused
            )
        );
    // A round that fixes something works while the run waits for its checks.
    let machine = machine_step(rec).is_some() && person_of(i).is_none();
    let status = rec.status == rs::RUNNING || machine;
    status
        && person_of(i).is_none()
        && !row.queued
        && !row.interrupted
        && !holds
        && text(i, "github_wait").trim().is_empty()
}

/// The run isn't over: it works, or it waits for its checks and a round for
/// its pull request may be there.
pub(crate) fn goes_on(status: &str) -> bool {
    [rs::RUNNING, rs::AWAITING_CI].contains(&status)
}

/// Its person interrupted it on the machine and it isn't over: a run that
/// ended leaves the word on its record.
fn waits_there(rec: &RunRecord, row: &RunRow) -> bool {
    row.interrupted && goes_on(&rec.status)
}

/// The first sentence of the pull request's line, which says what it waits on.
fn waits_on(i: &Item) -> Option<String> {
    let line = super::api::waiting_line_of(i)?;
    let cut = [" Ready for review", " Not ready for review"]
        .iter()
        .filter_map(|w| line.find(w))
        .min()
        .unwrap_or(line.len());
    let first = line[..cut].trim();
    (!first.is_empty()).then(|| first.to_string())
}

fn with_reason(what: &str, why: &str) -> String {
    let why = why.trim();
    match why.trim_end_matches('.') {
        "" => format!("{what}."),
        // It was cut there, or ends as a sentence.
        _ if why.ends_with(['.', '!', '?']) => format!("{what}: {why}"),
        _ => format!("{what}: {why}."),
    }
}

/// What a round on a machine that stands still waits for, and since when it
/// waits for a person. `None` for a run without one.
fn round_waits(
    rec: &RunRecord,
    machine: &str,
    asked: Option<DateTime<Utc>>,
) -> Option<(String, Option<DateTime<Utc>>)> {
    use LocalState as L;
    if rec.executor != Executor::Local || !goes_on(&rec.status) {
        return None;
    }
    Some(match rec.state? {
        L::AwaitingStart => ("Waits for its person to start it.".into(), None),
        L::Limit => ("Waits for its person's Claude plan to reset.".into(), None),
        L::HeldFiles => ("Waits for its person to keep or drop files.".into(), None),
        L::NeedsAnswer => ("Waits for an answer.".into(), asked),
        L::StoppedReporting => (format!("{machine} stopped reporting."), None),
        L::Refused => ("Its last changes weren't taken.".into(), None),
        _ => return None,
    })
}

/// What it does, waits for or came to, and since when.
fn sentence(
    i: &Item,
    rec: &RunRecord,
    row: &RunRow,
    working: bool,
) -> (String, Option<DateTime<Utc>>) {
    if let Some(who) = person_of(i) {
        return (format!("{who} took it over and works on it."), None);
    }
    let machine = match row.machine.as_str() {
        "" => "a machine",
        m => m,
    };
    if waits_there(rec, row) {
        let since = at_secs(rec.interrupted_at);
        return (
            format!("Interrupted on {machine}. Its work is kept and it waits there."),
            since,
        );
    }
    if row.queued {
        let words = match row.machine.is_empty() {
            true => "Waits for its turn.".to_string(),
            false => format!("Waits for {machine} to take it."),
        };
        return (words, time(&row.waits_since));
    }
    let pull = match row.pr_number {
        0 => "its pull request".to_string(),
        n => format!("pull request #{n}"),
    };
    let since = common::run_wait::WaitingOn::of_item(i).and_then(|w| time(&w.since));
    if working {
        let step = step_of(rec, row);
        let began = step_since(i, &step).filter(|_| machine_step(rec).is_none());
        let noted = time(&text(i, "last_note_at"));
        // A note from before this step is about the one before it, and one
        // may be when the step doesn't say since when.
        if began.is_some() && noted > began {
            if let Some(words) = note_words(&text(i, "last_note")) {
                return (common::conversation::cut_words(&words, 200), noted);
            }
        }
        return (step_title(&step), began);
    }
    let github = text(i, "github_wait");
    if rec.status == rs::RUNNING && !github.trim().is_empty() {
        return (github, None);
    }
    if let Some(said) = round_waits(rec, machine, since) {
        return said;
    }
    match rec.status.as_str() {
        rs::RUNNING => (String::new(), None),
        rs::AWAITING_CI => (
            waits_on(i).unwrap_or_else(|| format!("Waits for the checks of {pull}.")),
            None,
        ),
        rs::AWAITING_SETUP => ("Waits for access to be set up.".into(), None),
        rs::AWAITING_CHANGE => ("Waits for another change to merge.".into(), None),
        rs::NEEDS_INPUT | rs::NEEDS_OUTSIDE_CHANGE => match row.reason.trim() {
            "" => ("Waits for a person.".into(), since),
            why => (why.to_string(), since),
        },
        rs::FAILED => (with_reason("Failed", &row.reason), None),
        rs::NO_CHANGE => (with_reason("No change was needed", &row.reason), None),
        rs::COVERED_BY_PR => ("Another pull request already does it.".into(), None),
        rs::CANCELLED => ("Cancelled.".into(), None),
        rs::CLOSED => ("Closed.".into(), None),
        rs::ARCHIVED => ("Archived.".into(), None),
        rs::RETRIED => ("Another run went on with it.".into(), None),
        rs::MERGED => (first_up(&format!("{pull} is merged.")), None),
        rs::COMPLETED | rs::SUCCESS => {
            let words = match (text(i, "pr_outcome").as_str(), row.pr_number) {
                ("merged", _) => first_up(&format!("{pull} is merged.")),
                ("closed", _) => first_up(&format!("{pull} was closed.")),
                (_, 0) => "Done.".into(),
                _ => waits_on(i).unwrap_or_else(|| first_up(&format!("{pull} is open."))),
            };
            (words, None)
        }
        _ => (String::new(), None),
    }
}

fn first_up(s: &str) -> String {
    let mut c = s.chars();
    c.next()
        .map(|f| f.to_uppercase().collect::<String>() + c.as_str())
        .unwrap_or_default()
}

/// What the run would take from this person now. The checks are the
/// commands' own.
fn can(i: &Item, rec: &RunRecord, row: &RunRow, who: &Who) -> Vec<String> {
    if !who.member {
        return Vec::new();
    }
    let has = person_of(i).is_some();
    let told = common::steer::of_item(i);
    let full = told.iter().filter(|m| !m.is_quiet()).count() >= common::steer::MAX_MESSAGES;
    let say = match common::steer::route_for(&rec.status, row.pr_number) {
        Ok(Route::Live) => true,
        Ok(_) => who.room && !has,
        Err(_) => false,
    };
    let theirs = has && text(i, "local_taken_over_by") == who.person;
    let paused = row.status == "paused";
    let each = [
        (SAY, say && !full),
        (ANSWER, who.room && !row.questions.is_empty()),
        (
            RETRY,
            who.room && !has && !paused && super::api::may_retry(i),
        ),
        (CANCEL, theirs || (!has && rec.status == rs::RUNNING)),
    ];
    each.iter()
        .filter(|(_, ok)| *ok)
        .map(|(what, _)| what.to_string())
        .collect()
}

/// What the run `i` does now, beside its `row` in the terminal's list.
pub(crate) fn live(i: &Item, row: &RunRow, who: &Who) -> RunNow {
    let rec = RunRecord::from_item(i);
    let working = works(i, &rec, row);
    let (now, since) = sentence(i, &rec, row, working);
    let local = rec.executor == Executor::Local;
    let held = local
        && matches!(
            rec.state,
            Some(LocalState::AwaitingStart | LocalState::HeldFiles | LocalState::NeedsAnswer)
        );
    // While a machine holds the run, each of its beats moves the lease on.
    let beat = (local && !rec.lease.holder.is_empty())
        .then(|| at_secs(rec.lease.until - runner_api::LEASE_SECS))
        .flatten();
    let heard = [
        time(&row.updated_at),
        time(&text(i, "last_note_at")),
        beat.filter(|t| *t <= Utc::now()),
    ];
    let on_machine = machine_step(&rec).is_some();
    let step = step_of(&rec, row);
    // What the step's agent worked with last. One from before the step says
    // nothing of it.
    let agent = AgentNow::of_item(i).filter(|a| {
        let since = step_since(i, &step).map(|t| t.timestamp_millis());
        working && !on_machine && since.is_some_and(|t| a.at >= t)
    });
    // Which model a machine's round runs on, only the round says.
    let model = match step.as_str() {
        _ if on_machine => String::new(),
        _ if agent.is_some() => agent.as_ref().map(|a| a.model.clone()).unwrap_or_default(),
        "plan" if working => text(i, "planned_with"),
        "implement" if working => text(i, "coded_with"),
        _ => String::new(),
    };
    let phase = if working {
        step_since(i, &step).filter(|_| !on_machine)
    } else {
        since
    };
    let (tasks_done, tasks_total) = counts(i, "");
    RunNow {
        working,
        needs_you: row.mine
            && person_of(i).is_none()
            && (row.status == rs::NEEDS_INPUT
                || waits_there(&rec, row)
                || (goes_on(&rec.status) && held)),
        now,
        now_since: since.map(said).unwrap_or_default(),
        last_sign_of_life: heard
            .into_iter()
            .flatten()
            .max()
            .map(said)
            .unwrap_or_default(),
        started_at: at(&row.started_at),
        phase_since: phase.map(said).unwrap_or_default(),
        model: model_name(&model),
        effort: agent.as_ref().map(|a| a.effort.clone()).unwrap_or_default(),
        context: agent.filter(|a| a.used > 0).map(|a| ContextUse {
            used: a.used,
            limit: common::model_caps::caps(&a.model)
                .context
                .filter(|l| *l >= a.used),
        }),
        tasks_done,
        tasks_total,
        can: can(i, &rec, row, who),
    }
}

/// Takes Retry from the `rows` that would be refused because of another run
/// of their ticket among `read`, every run this look read. `rows` are the
/// first of them, in the same order.
pub(crate) fn no_retry_beside(rows: &mut [RunRow], read: &[Item]) {
    for (r, i) in rows.iter_mut().zip(read) {
        let Some(l) = r.live.as_mut() else { continue };
        if l.can.iter().any(|c| c == RETRY)
            && super::trigger_gate::other_run_among(read, i).is_some()
        {
            l.can.retain(|c| c != RETRY);
        }
    }
}

/// The most steps that are said: the newest.
const STEPS: usize = 40;

/// What the run did, does and does next. `live`: what it does now.
pub(crate) fn steps(i: &Item, row: &RunRow, live: &RunNow) -> Vec<RunStep> {
    let working = live.working;
    let step = step_of(&RunRecord::from_item(i), row);
    let did = passes(i);
    let n = did.len();
    let listed = did.last().is_some_and(|(p, _)| *p == step);
    let mut out: Vec<RunStep> = did
        .iter()
        .enumerate()
        .skip(n.saturating_sub(STEPS))
        .map(|(k, (pass, started))| RunStep {
            title: step_title(pass),
            state: if working && listed && k + 1 == n {
                NOW
            } else {
                DONE
            }
            .into(),
            at: at(started),
            ..Default::default()
        })
        .collect();
    // The list doesn't have every round.
    if working && !listed && !step.is_empty() {
        out.push(RunStep {
            title: step_title(&step),
            state: NOW.into(),
            at: live.phase_since.clone(),
            ..Default::default()
        });
    }
    // Only what is certain to come: the way to the first pull request.
    if working && row.pr_number == 0 {
        let coming: &[&str] = match step.as_str() {
            "" | "triage" => &["plan", "implement", "pr"],
            "plan" => &["implement", "pr"],
            "implement" | "test" | "security" | "review" | SENT => &["pr"],
            _ => &[],
        };
        out.extend(coming.iter().map(|p| RunStep {
            title: step_title(p),
            state: NEXT.into(),
            ..Default::default()
        }));
    }
    out
}

/// The tasks of a plan's checklist, numbered as a machine's brief numbers
/// them (`local_run::hand_off::plan_tasks` in the worker).
fn checklist(tasks: &str) -> Vec<RunTask> {
    let line = |l: &str| {
        let l = l.trim();
        ["- [ ]", "- [x]", "- [X]"]
            .iter()
            .find_map(|m| l.strip_prefix(m))
            .map(|t| (t.trim().to_string(), !l.starts_with("- [ ]")))
            .filter(|(t, _)| !t.is_empty())
    };
    tasks
        .lines()
        .filter_map(line)
        .enumerate()
        .map(|(n, (title, ticked))| RunTask {
            id: format!("t{}", n + 1),
            title: common::truncate_str(&title, 400).to_string(),
            state: if ticked { DONE } else { "" }.into(),
            ..Default::default()
        })
        .collect()
}

/// The tasks of the plan's saved list. One is done once the coder ticked it,
/// except the one it is at. What the others are is only known before the
/// coding starts, while the record says which one it is at, and once the
/// count says all of them.
pub(crate) fn cloud_tasks(i: &Item, plan: &str) -> Vec<RunTask> {
    let mut all = checklist(plan);
    let state = if !coded(i) {
        NEXT
    } else if matches!(counts(i, plan), (Some(d), Some(t)) if d >= t) {
        DONE
    } else {
        ""
    };
    for t in all.iter_mut().filter(|t| t.state.is_empty()) {
        t.state = state.into();
    }
    let Some(m) = marks(i, Of::List(plan)) else {
        return all;
    };
    let now = m.round == 0 && is_now(i, &m);
    // A repository's tasks may be ticked in the plan's list only after its
    // coding. Until then the marks know which ended, and one they have no
    // time for is only told as next when none is missing.
    let times = |n: usize| m.at.get(&(n as u32 + 1)).copied();
    let told = all.iter().enumerate();
    let told = told.filter(|(n, t)| t.state == DONE || times(*n).is_some());
    let sure = told.count() as u32 >= m.done + u32::from(m.now.is_some());
    for (n, t) in (1u32..).zip(all.iter_mut()) {
        let (began, ended) = m.at.get(&n).copied().unwrap_or_default();
        if now && m.now == Some(n) {
            t.state = NOW.into();
        } else if t.state.is_empty() && m.stuck.contains(&n) {
            t.state = STUCK.into();
        } else if now && t.state.is_empty() && ended > 0 {
            t.state = DONE.into();
        } else if now && t.state.is_empty() && began == 0 && sure {
            t.state = NEXT.into();
        }
        t.started_at = at_secs(began).map(said).unwrap_or_default();
        if t.state == DONE {
            t.done_at = at_secs(ended).map(said).unwrap_or_default();
        }
    }
    all
}

/// The tasks of a round on a machine, from its brief and what it reported.
/// A task it never reported on has no state once the round is over. When its
/// task numbers repeat, only what the plan itself has ticked is known.
pub(crate) fn local_tasks(
    plan: &[runner_api::run::PlanTask],
    events: &[Event],
    working: bool,
) -> Vec<RunTask> {
    let mut all: Vec<RunTask> = plan
        .iter()
        .map(|t| RunTask {
            id: t.id.clone(),
            title: t.title.clone(),
            state: if t.done { DONE } else { "" }.into(),
            ..Default::default()
        })
        .collect();
    if unclear(&all) {
        return all;
    }
    let mut on: Option<String> = None;
    for e in events {
        let Summary::PlanTask {
            task_id, status, ..
        } = &e.summary
        else {
            continue;
        };
        let Some(t) = all.iter_mut().find(|t| t.id == *task_id) else {
            continue;
        };
        match status {
            StepStatus::Started => {
                (t.state, t.started_at) = (String::new(), at(&e.at));
                on = Some(task_id.clone());
            }
            StepStatus::Done | StepStatus::Skipped => {
                (t.state, t.done_at) = (DONE.into(), at(&e.at));
            }
            StepStatus::Blocked => t.state = STUCK.into(),
        }
    }
    if working {
        for t in all.iter_mut().filter(|t| t.state.is_empty()) {
            t.state = match (on.as_ref() == Some(&t.id), t.started_at.is_empty()) {
                (true, _) => NOW.into(),
                (_, true) => NEXT.into(),
                // Begun, and left for another one without a word.
                _ => String::new(),
            };
        }
    }
    all
}

fn unclear(tasks: &[RunTask]) -> bool {
    runner_api::run::numbers_repeat(tasks.iter().map(|t| t.id.as_str()))
}

/// How many tasks are done, once the round reported on any. A round that
/// reports on none (it can end with the work done) says nothing of them.
pub(crate) fn reported(tasks: &[RunTask], events: &[Event]) -> Option<u32> {
    if unclear(tasks) {
        return None;
    }
    let any = |e: &Event| matches!(e.summary, Summary::PlanTask { .. });
    let done = tasks.iter().filter(|t| t.state == DONE).count();
    (done > 0 || events.iter().any(any)).then(|| u32::try_from(done).unwrap_or(u32::MAX))
}

/// The model the round on a machine runs on, as Claude Code said it.
pub(crate) fn model_said(events: &[Event]) -> String {
    let model = |e: &Event| match &e.summary {
        Summary::Started { model, .. } => Some(model_name(model)),
        _ => None,
    };
    events.iter().rev().find_map(model).unwrap_or_default()
}

/// When the round on a machine began to work, as it said.
pub(crate) fn began(events: &[Event]) -> String {
    let times = events.iter().filter_map(|e| time(&e.at));
    times.min().map(said).unwrap_or_default()
}

/// The plan's parts as one text, and what it is called.
pub(crate) fn spec(
    files: &serde_json::Map<String, serde_json::Value>,
    title: &str,
    link: String,
) -> Option<RunSpec> {
    let part = |k: &str| files.get(k).and_then(|v| v.as_str()).unwrap_or("").trim();
    let text = ["proposal", "design", "tasks", "spec"]
        .iter()
        .map(|k| part(k))
        .filter(|t| !t.is_empty())
        .collect::<Vec<_>>()
        .join("\n\n");
    if text.is_empty() {
        return None;
    }
    let named = part("proposal")
        .lines()
        .find_map(|l| l.strip_prefix("# "))
        .map(|t| t.trim().trim_start_matches("Proposal:").trim())
        .filter(|t| !t.is_empty());
    Some(RunSpec {
        title: named.unwrap_or(title).to_string(),
        link,
        text,
    })
}

/// The run's pull requests, its own repository's first. `read` is what
/// GitHub said of the open one's checks just now. While the run is `working`
/// the record's word on the checks may be about an earlier commit.
pub(crate) fn pulls(i: &Item, repo: &str, read: Option<PullChecks>, working: bool) -> Vec<RunPull> {
    let facts = common::plan_sync::run_facts(i);
    let prs = common::run_prs::from_item(i);
    let first = common::run_prs::primary(&prs, repo).map(|p| (p.repo.clone(), p.pr_number));
    let known = |s: String| match s.as_str() {
        "unknown" | "none" => String::new(),
        _ => s,
    };
    let mut out: Vec<RunPull> = facts
        .prs
        .iter()
        .filter(|p| p.number > 0)
        .map(|p| {
            let chip = common::plan_state::chip(&facts, p);
            let main = first.as_ref() == Some(&(p.repo.clone(), p.number));
            let counts = read.filter(|_| main && matches!(chip.state.as_str(), "open" | "draft"));
            // The record's check and review are its own pull request's.
            let only = |s: String| if main { known(s) } else { String::new() };
            RunPull {
                url: chip.url,
                number: chip.number,
                repo: chip.repo,
                state: chip.state,
                checks: match counts {
                    Some(c) => together(&c).into(),
                    None if working => String::new(),
                    None => only(chip.checks),
                },
                check_counts: counts,
                review: only(chip.review),
            }
        })
        .collect();
    out.sort_by_key(|p| first.as_ref() != Some(&(p.repo.clone(), p.number)));
    out
}

/// The checks as one word; empty when none has said anything.
fn together(c: &PullChecks) -> &'static str {
    match c {
        c if c.failed > 0 => "failed",
        c if c.running + c.queued + c.waiting > 0 => "running",
        c if c.passed > 0 => "passed",
        _ => "",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use aws_sdk_dynamodb::types::AttributeValue as A;
    use serde_json::json;

    fn item(status: &str, more: &[(&str, &str)]) -> Item {
        let mut i: Item = [
            ("run_id", "RUN1"),
            ("ticket_id", "FERN-12"),
            ("repo_owner", "fernway"),
            ("repo_name", "shop"),
            ("status", status),
            ("assignee_id", "u-priya"),
            ("created_at", "2026-12-18T14:00:00.123Z"),
            ("updated_at", "2026-12-18T14:20:00Z"),
        ]
        .iter()
        .chain(more)
        .map(|(k, v)| (k.to_string(), A::S(v.to_string())))
        .collect();
        if let Some(n) = i.remove("pr_number").and_then(|v| v.as_s().ok().cloned()) {
            i.insert("pr_number".into(), A::N(n));
        }
        i
    }

    fn went(i: &mut Item, passes: &[(&str, &str)]) {
        let one = |(p, t): &(&str, &str)| {
            let at = format!("2026-12-18T{t}:00Z");
            A::M(
                [("pass", p.to_string()), ("started_at", at)]
                    .map(|(k, v)| (k.into(), A::S(v)))
                    .into(),
            )
        };
        i.insert(
            "pass_history".into(),
            A::L(passes.iter().map(one).collect()),
        );
        let last = passes.last().unwrap().0;
        i.insert("current_pass".into(), A::S(last.into()));
    }

    const PRIYA: Who = Who {
        person: "u-priya",
        member: true,
        room: true,
    };

    fn said_of(i: &Item, who: &Who) -> RunNow {
        live(
            i,
            &super::super::local_runs::steer::row_of(i, who.person),
            who,
        )
    }

    #[test]
    fn a_working_run_says_what_it_does_since_when_and_with_what() {
        let mut i = item(
            "running",
            &[
                ("planned_with", "claude-sonnet-5-6"),
                ("coded_with", "claude-opus-5-6"),
                ("last_note", "Tool: edit_file — path: src/cart.ts"),
                ("last_note_at", "2026-12-18T14:21:30.500Z"),
                ("run_guard", r#"{"tasks_last":2}"#),
            ],
        );
        went(&mut i, &[("plan", "14:01"), ("implement", "14:10")]);
        let n = said_of(&i, &PRIYA);
        assert_eq!(
            serde_json::to_value(&n).unwrap(),
            json!({
                "working": true,
                "needs_you": false,
                "now": "Editing src/cart.ts",
                "now_since": "2026-12-18T14:21:30Z",
                "last_sign_of_life": "2026-12-18T14:21:30Z",
                "started_at": "2026-12-18T14:00:00Z",
                "phase_since": "2026-12-18T14:10:00Z",
                "model": "Opus 5.6",
                "tasks_done": 2,
                "can": ["say", "cancel"],
            })
        );
        // A note of the step before says nothing of this one, and the model
        // of a step that isn't recorded is left out.
        went(&mut i, &[("implement", "14:10"), ("review", "14:30")]);
        let n = said_of(&i, &PRIYA);
        assert_eq!(n.now, "Reviewing the change");
        assert_eq!(n.now_since, "2026-12-18T14:30:00Z");
        assert_eq!(n.model, "");
    }

    /// What waits isn't working, whatever it waits for, and says so.
    #[test]
    fn a_run_that_waits_does_not_work() {
        let there = |state: &'static str| {
            vec![
                ("executor", "local"),
                ("runner_machine", "Priya's MacBook"),
                ("local_state", state),
            ]
        };
        let asks =
            json!({"action": "Answer CoderHelm's question", "since": "2026-12-18T14:15:00Z"})
                .to_string();
        let cases = [
            (item("pending", &[]), "Waits for its turn.", false),
            (
                item("running", &there("queued")),
                "Waits for Priya's MacBook to take it.",
                false,
            ),
            (
                item("running", &there("interrupted")),
                "Interrupted on Priya's MacBook. Its work is kept and it waits there.",
                true,
            ),
            (
                item("running", &there("held_files")),
                "Waits for its person to keep or drop files.",
                true,
            ),
            (
                item(
                    "running",
                    &[("github_wait", "GitHub asks to wait until 14:40.")],
                ),
                "GitHub asks to wait until 14:40.",
                false,
            ),
            (
                item("awaiting_ci", &[("pr_number", "31")]),
                "Waits for the checks of pull request #31.",
                false,
            ),
            (
                item("needs_input", &[("waiting_on", &asks)]),
                "Answer CoderHelm's question",
                true,
            ),
            (
                item("completed", &[("pr_number", "31")]),
                "Pull request #31 is open.",
                false,
            ),
            (
                item("merged", &[("pr_number", "31")]),
                "Pull request #31 is merged.",
                false,
            ),
        ];
        for (i, now, needs) in cases {
            let n = said_of(&i, &PRIYA);
            assert_eq!(
                (n.working, n.now.as_str(), n.needs_you),
                (false, now, needs)
            );
        }
        let mut taken = there("taken_over");
        taken.push(("runner_person_name", "Priya"));
        taken.push(("local_taken_over_by", "u-priya"));
        let i = item("running", &taken);
        let n = said_of(&i, &PRIYA);
        assert_eq!(
            (n.working, n.now.as_str()),
            (false, "Priya took it over and works on it.")
        );
        assert_eq!(n.can, ["say", "cancel"]);
        // Somebody else's: nobody lets it go for them.
        let sam = Who {
            person: "u-sam",
            ..PRIYA
        };
        assert_eq!(said_of(&i, &sam).can, ["say"]);
    }

    #[test]
    fn only_what_would_be_taken_is_offered() {
        let of = |i: &Item, who: &Who| said_of(i, who).can;
        let failed = item("failed", &[]);
        assert_eq!(of(&failed, &PRIYA), ["say", "retry"]);
        // Without room for more tokens no new work starts.
        assert!(of(
            &failed,
            &Who {
                room: false,
                ..PRIYA
            }
        )
        .is_empty());
        let runs = item("running", &[]);
        assert_eq!(
            of(
                &runs,
                &Who {
                    room: false,
                    ..PRIYA
                }
            ),
            ["say", "cancel"]
        );
        // A role that only looks.
        assert!(of(
            &runs,
            &Who {
                member: false,
                ..PRIYA
            }
        )
        .is_empty());
        assert!(of(&item("retried", &[]), &PRIYA).is_empty());
        let asked = json!({"questions": [{"id": "q1", "question": "Which stores?"}]}).to_string();
        let asks = item(
            "needs_input",
            &[(common::run_questions::FIELD_QUESTIONS, &asked)],
        );
        assert_eq!(of(&asks, &PRIYA), ["say", "answer", "retry"]);
        // Done with an open pull request: a message starts a round on it.
        assert_eq!(
            of(&item("completed", &[("pr_number", "31")]), &PRIYA),
            ["say"]
        );
    }

    /// A retry beside another run of the ticket is refused.
    #[test]
    fn a_retry_is_not_offered_beside_a_run_that_works_or_a_newer_one_that_asks() {
        let now = said(Utc::now());
        let run = |id: &str, status: &str, ticket: &str| {
            let more = [
                ("run_id", id),
                ("ticket_id", ticket),
                ("updated_at", now.as_str()),
            ];
            item(status, &more)
        };
        let read = [
            run("RUN1", "failed", "FERN-12"),
            run("RUN0", "failed", "FERN-9"),
            run("RUN3", "failed", "FERN-15"),
            run("RUN5", "failed", "FERN-16"),
            // Read, and not one of the rows.
            run("RUN2", "running", "FERN-12"),
            run("RUN4", "needs_input", "FERN-15"),
            run("RUN3B", "needs_input", "FERN-16"),
        ];
        let mut rows: Vec<RunRow> = read[..4]
            .iter()
            .map(|i| {
                let mut r = super::super::local_runs::steer::row_of(i, PRIYA.person);
                r.live = Some(Box::new(live(i, &r, &PRIYA)));
                r
            })
            .collect();
        no_retry_beside(&mut rows, &read);
        let can = |n: usize| rows[n].live.as_ref().unwrap().can.join(" ");
        assert_eq!((can(0), can(1)), ("say".into(), "say retry".into()));
        // The question of a newer run comes first, an older one's doesn't.
        assert_eq!((can(2), can(3)), ("say".into(), "say retry".into()));
    }

    /// A machine's round is what the run does, whatever its record's step
    /// and status were before it.
    #[test]
    fn a_round_on_a_machine_is_its_own_step() {
        let until = (Utc::now().timestamp() + 60).to_string();
        let on = |status: &str, kind: &str, state: &str, more: &[(&str, &str)]| {
            let mut all = vec![
                ("executor", "local"),
                ("local_state", state),
                ("local_round_kind", kind),
                ("origin_executor", "local"),
                ("lease_holder", "m1"),
                ("planned_with", "claude-sonnet-5-6"),
                ("last_note", "Tool: edit_file — path: src/old.ts"),
                ("last_note_at", "2026-12-18T14:12:00Z"),
            ];
            all.extend(more);
            let mut i = item(status, &all);
            i.insert("lease_until".into(), A::N(until.clone()));
            i
        };
        let told = |i: &Item| {
            let row = super::super::local_runs::steer::row_of(i, "");
            let n = said_of(i, &PRIYA);
            let s = steps(i, &row, &n);
            let now: Vec<String> = s
                .iter()
                .filter(|s| s.state == NOW)
                .map(|s| s.title.clone())
                .collect();
            (n, now)
        };
        let mut i = on("running", "initial", "running", &[]);
        went(&mut i, &[("plan", "14:01")]);
        let (n, now) = told(&i);
        assert!(n.working && n.model.is_empty() && n.phase_since.is_empty());
        assert_eq!(n.now, "Writing the code");
        assert_eq!(now, ["Writing the code"]);
        assert_eq!(n.tasks_done, None, "it codes: nothing done isn't sure");
        for (kind, words) in [
            ("ci_fix", "Fixing the failing check"),
            ("human_review", "Answering the review"),
            ("conflict", "Settling a merge conflict"),
        ] {
            let mut i = on("awaiting_ci", kind, "running", &[("pr_number", "31")]);
            went(&mut i, &[("implement", "14:01"), ("awaiting_ci", "14:20")]);
            let (n, now) = told(&i);
            assert_eq!((n.working, n.now.as_str()), (true, words));
            assert_eq!(now, [words]);
            // The machine went quiet: the run waits for its checks.
            i.insert("lease_until".into(), A::N("1000".into()));
            let (n, now) = told(&i);
            assert!(!n.working && now.is_empty(), "{n:?}");
        }
        let (n, _) = told(&on("running", "initial", "checking", &[]));
        assert_eq!(n.now, "Checking the changes the machine sent");
        let (n, _) = told(&on("cancelled", "initial", "running", &[]));
        assert_eq!((n.working, n.now.as_str()), (false, "Cancelled."));
    }

    /// A round for the pull request that stands still on a machine is what
    /// the run waits for, not the checks.
    #[test]
    fn a_fix_round_that_stands_still_says_what_it_waits_for() {
        for (state, now, needs) in [
            ("needs_answer", "Waits for an answer.", true),
            (
                "held_files",
                "Waits for its person to keep or drop files.",
                true,
            ),
            ("awaiting_start", "Waits for its person to start it.", true),
            (
                "limit",
                "Waits for its person's Claude plan to reset.",
                false,
            ),
            (
                "stopped_reporting",
                "Priya's MacBook stopped reporting.",
                false,
            ),
            ("refused", "Its last changes weren't taken.", false),
            // No machine has taken it yet.
            ("queued", "Waits for Priya's MacBook to take it.", false),
            ("pushed", "Waits for the checks of pull request #31.", false),
        ] {
            let there = [
                ("executor", "local"),
                ("runner_machine", "Priya's MacBook"),
                ("local_round_kind", "ci_fix"),
                ("pr_number", "31"),
                ("local_state", state),
            ];
            let n = said_of(&item("awaiting_ci", &there), &PRIYA);
            assert_eq!(
                (n.working, n.now.as_str(), n.needs_you),
                (false, now, needs),
                "{state}"
            );
        }
    }

    #[test]
    fn a_run_that_ended_while_it_was_interrupted_says_how_it_ended() {
        let there = [("executor", "local"), ("local_state", "interrupted")];
        let n = said_of(&item("failed", &there), &PRIYA);
        assert_eq!((n.now.as_str(), n.needs_you), ("Failed.", false));
    }

    #[test]
    fn a_long_reason_ends_at_a_sentence_or_says_it_goes_on() {
        let now = |why: &str| {
            let i = item("failed", &[("error_message", why)]);
            said_of(&i, &PRIYA).now
        };
        let one = "The checks of the shop need a database that CoderHelm can't start here. ";
        // A sentence that fits is the end.
        let whole = now(&one.repeat(4));
        assert_eq!(whole, format!("Failed: {}", one.repeat(2).trim()));
        // Without one, the cut shows.
        let cut = now(&"word and ".repeat(40));
        assert!(cut.ends_with("word...") || cut.ends_with("and..."), "{cut}");
        assert_eq!(now("No machine was free"), "Failed: No machine was free.");
        assert_eq!(now("No machine was free."), "Failed: No machine was free.");
    }

    #[test]
    fn a_run_that_holds_all_it_can_be_told_takes_no_more() {
        let m = common::steer::Message::new(
            "u-priya",
            "Priya",
            common::steer::Source::Page,
            "Use the Total component",
            Route::Live,
        );
        let all = vec![m; common::steer::MAX_MESSAGES];
        let told = serde_json::to_string(&all).unwrap();
        let i = item("running", &[(common::steer::FIELD, &told)]);
        assert_eq!(said_of(&i, &PRIYA).can, ["cancel"]);
        // The list reads what that takes.
        assert!(FIELDS.contains(&common::steer::FIELD));
    }

    /// A step the list doesn't have is said by itself, not by the last one
    /// in the list, and an old note isn't what it does.
    #[test]
    fn a_step_that_is_not_listed_is_still_the_one_it_is_in() {
        let mut i = item(
            "running",
            &[
                ("last_note", "Tool: edit_file — path: src/old.ts"),
                ("last_note_at", "2026-12-18T14:12:00Z"),
            ],
        );
        went(&mut i, &[("implement", "14:01"), ("pr", "14:20")]);
        i.insert("current_pass".into(), A::S("feedback".into()));
        let row = super::super::local_runs::steer::row_of(&i, "");
        let n = said_of(&i, &PRIYA);
        assert_eq!(
            (n.now.as_str(), n.now_since.as_str()),
            ("Answering the review", "")
        );
        let s = steps(&i, &row, &n);
        let states: Vec<&str> = s.iter().map(|s| s.state.as_str()).collect();
        assert_eq!(states[..3], ["done", "done", "now"]);
        assert_eq!(
            (s[2].title.as_str(), s[2].at.as_str()),
            ("Answering the review", "")
        );
    }

    /// A run from before the steps were kept: what its tasks came to isn't
    /// known.
    #[test]
    fn an_old_run_says_nothing_of_its_tasks() {
        let i = item("merged", &[]);
        let plan = "- [ ] a\n- [ ] b\n";
        assert!(cloud_tasks(&i, plan).iter().all(|t| t.state.is_empty()));
        assert_eq!(counts(&i, plan), (None, Some(2)));
    }

    #[test]
    fn steps_join_what_went_on_and_say_only_what_surely_comes() {
        let mut i = item("running", &[]);
        went(
            &mut i,
            &[
                ("plan", "14:01"),
                ("implement", "14:10"),
                ("implement", "14:20"),
            ],
        );
        let row = super::super::local_runs::steer::row_of(&i, "");
        let told = |working: bool| -> Vec<(String, String, String)> {
            let live = RunNow {
                working,
                ..Default::default()
            };
            steps(&i, &row, &live)
                .into_iter()
                .map(|s| (s.title, s.state, s.at))
                .collect()
        };
        let s = |t: &str, st: &str, at: &str| (t.to_string(), st.to_string(), at.to_string());
        assert_eq!(
            told(true),
            [
                s("Writing the plan", "done", "2026-12-18T14:01:00Z"),
                s("Writing the code", "now", "2026-12-18T14:10:00Z"),
                s("Opening the pull request", "next", ""),
            ]
        );
        assert_eq!(told(false).len(), 2);
        assert_eq!(told(false)[1].1, "done");
    }

    #[test]
    fn a_cloud_task_has_a_state_only_when_it_is_certain() {
        let plan = "# Tasks\n- [ ] src/a.ts: add it\nNotes\n- [ ] src/b.ts: test it\n";
        let states = |i: &Item| -> Vec<String> {
            cloud_tasks(i, plan).into_iter().map(|t| t.state).collect()
        };
        let mut i = item("running", &[]);
        went(&mut i, &[("plan", "14:01")]);
        let t = cloud_tasks(&i, plan);
        assert_eq!(
            (t[1].id.as_str(), t[1].title.as_str()),
            ("t2", "src/b.ts: test it")
        );
        assert_eq!(states(&i), ["next", "next"]);
        went(&mut i, &[("plan", "14:01"), ("implement", "14:10")]);
        assert_eq!(states(&i), ["", ""]);
        i.insert("run_guard".into(), A::S(r#"{"tasks_last":1}"#.into()));
        assert_eq!(states(&i), ["", ""]);
        i.insert("run_guard".into(), A::S(r#"{"tasks_last":2}"#.into()));
        assert_eq!(states(&i), ["done", "done"]);
        // One the coder ticked is done, whatever the others are.
        let ticked = plan.replacen("[ ]", "[x]", 1);
        i.remove("run_guard");
        let t = cloud_tasks(&i, &ticked);
        assert_eq!((t[0].state.as_str(), t[1].state.as_str()), ("done", ""));
        assert_eq!(counts(&i, &ticked), (Some(1), Some(2)));
        // Nothing ticked while it codes: how many are done isn't known.
        assert_eq!(counts(&i, plan), (None, Some(2)));
    }

    /// The task the coder is at is ticked and not done; the ones before it
    /// have their times, and the last one ends with the coding.
    #[test]
    fn a_coder_in_the_cloud_says_which_task_it_is_at() {
        let secs = |t: &str| time(&format!("2026-12-18T{t}:00Z")).unwrap().timestamp();
        let plan = "- [ ] src/a.ts: add\n- [ ] src/b.ts: use\n- [ ] src/c.ts: test\n";
        let one = plan.replacen("[ ]", "[x]", 1);
        let two = one.replacen("[ ]", "[x]", 1);
        let mut m = TaskMarks::coding(None, plan, "fernway/shop");
        m.began(plan, &one, secs("14:11"));
        m.began(&one, &two, secs("14:15"));
        let mut i = item("running", &[(TASKS_FIELD, &m.to_json())]);
        went(&mut i, &[("plan", "14:01"), ("implement", "14:10")]);
        let told = |i: &Item| -> Vec<(String, String, String)> {
            let all = cloud_tasks(i, &two).into_iter();
            all.map(|t| (t.state, t.started_at, t.done_at)).collect()
        };
        let t = |s: &str, from: &str, to: &str| {
            let at = |m: &str| match m {
                "" => String::new(),
                m => format!("2026-12-18T14:{m}:00Z"),
            };
            (s.to_string(), at(from), at(to))
        };
        let next = t("next", "", "");
        assert_eq!(told(&i), [t("done", "11", "15"), t("now", "15", ""), next]);
        assert_eq!(counts(&i, &two), (Some(1), Some(3)));
        // The list, which reads no plan, says the same.
        let n = said_of(&i, &PRIYA);
        assert_eq!((n.tasks_done, n.tasks_total), (Some(1), Some(3)));
        // The same while the saved list has no tick yet: another
        // repository's coder wrote it.
        let untold = cloud_tasks(&i, plan).into_iter().map(|t| t.state);
        assert_eq!(untold.collect::<Vec<_>>(), ["done", "now", "next"]);
        // The coding is over.
        m.ended(&two, secs("14:30"));
        i.insert(TASKS_FIELD.into(), A::S(m.to_json()));
        let after = [t("done", "11", "15"), t("done", "15", "30"), t("", "", "")];
        let over = |i: &Item| {
            assert_eq!(told(i), after);
            assert_eq!(counts(i, &two), (Some(2), Some(3)));
            let n = said_of(i, &PRIYA);
            assert_eq!((n.tasks_done, n.tasks_total), (Some(2), Some(3)));
        };
        // A fix claims the same step again: before the pull request (what the
        // security check found) and after it.
        let steps = [("implement", "14:10"), ("security", "14:30")];
        went(&mut i, &[steps[0], steps[1], ("implement", "14:32")]);
        over(&i);
        went(&mut i, &[steps[0], ("pr", "14:40"), ("implement", "14:50")]);
        i.insert("pr_number".into(), A::N("31".into()));
        over(&i);
        // Even when the end of the coding wasn't kept.
        m.coding = true;
        i.insert(TASKS_FIELD.into(), A::S(m.to_json()));
        over(&i);
        // The marks of another plan say nothing of this one, though it has
        // as many tasks.
        let other = two.replace("src/c.ts", "src/z.ts");
        assert_eq!(cloud_tasks(&i, &other)[0].started_at, "");
    }

    /// The model, the effort and the context are those of the step's agent.
    #[test]
    fn a_run_in_the_cloud_says_what_its_agent_works_with() {
        let agent = |t: &str, used: u64| {
            let at = time(&format!("2026-12-18T{t}:00Z")).unwrap();
            AgentNow {
                model: "claude-opus-5-6".into(),
                effort: "high".into(),
                used,
                at: at.timestamp_millis(),
            }
            .to_json()
        };
        let of = |agent: &str| {
            let mut i = item(
                "running",
                &[(AGENT_FIELD, agent), ("coded_with", "claude-sonnet-5-6")],
            );
            went(&mut i, &[("plan", "14:01"), ("implement", "14:10")]);
            said_of(&i, &PRIYA)
        };
        let n = of(&agent("14:12", 84_200));
        assert_eq!((n.model.as_str(), n.effort.as_str()), ("Opus 5.6", "high"));
        let context = ContextUse {
            used: 84_200,
            limit: Some(1_000_000),
        };
        assert_eq!(n.context, Some(context));
        // The planner's last call isn't the coder's.
        let n = of(&agent("14:05", 84_200));
        assert_eq!((n.model.as_str(), n.effort.as_str()), ("Sonnet 5.6", ""));
        assert!(n.context.is_none());
        assert!(FIELDS.contains(&AGENT_FIELD) && FIELDS.contains(&TASKS_FIELD));
    }

    /// A plan across repositories has one list with a part for each. One
    /// linked in later isn't in it: the plan's repositories count then.
    #[test]
    fn a_plan_across_repositories_counts_all_of_them() {
        let part =
            |repo: &str, tasks: u32, done: u32| json!({"repo": repo, "tasks": tasks, "done": done});
        let repos = json!({"plan_repo": "fernway/shop",
            "parts": [part("fernway/shop", 2, 2), part("fernway/mail", 3, 1)]})
        .to_string();
        let mut i = item(
            "running",
            &[
                (common::plan_repos::FIELD, &repos),
                ("run_guard", r#"{"tasks_last":1}"#),
            ],
        );
        went(&mut i, &[("plan", "14:01"), ("implement", "14:10")]);
        let all = "## fernway/shop\n- [x] a\n- [x] b\n## fernway/mail\n- [ ] c\n- [ ] d\n- [ ] e\n";
        assert_eq!(counts(&i, all), (Some(2), Some(5)));
        let own = "- [x] a\n- [x] b\n";
        assert_eq!(counts(&i, own), (Some(3), Some(5)));
        let n = said_of(&i, &PRIYA);
        assert_eq!((n.tasks_done, n.tasks_total), (Some(3), Some(5)));
    }

    #[test]
    fn a_machines_tasks_come_from_what_it_reported() {
        let plan: Vec<runner_api::run::PlanTask> = serde_json::from_value(json!([
            {"id": "t1", "title": "One"}, {"id": "t2", "title": "Two"},
            {"id": "t3", "title": "Three"}, {"id": "t4", "title": "Four"},
        ]))
        .unwrap();
        let moved = |m: u32, id: &str, status: &str| -> Event {
            serde_json::from_value(json!({"seq": m, "at": format!("2026-12-18T14:{m}:00.000Z"),
                "kind": "plan_task", "task_id": id, "status": status}))
            .unwrap()
        };
        let events = [
            moved(10, "t1", "started"),
            moved(12, "t1", "done"),
            moved(13, "t2", "started"),
            moved(14, "t2", "blocked"),
            moved(15, "t3", "started"),
        ];
        let states = |working: bool| -> Vec<String> {
            let t = local_tasks(&plan, &events, working);
            t.into_iter().map(|t| t.state).collect()
        };
        assert_eq!(states(true), ["done", "stuck", "now", "next"]);
        // Over: what it never finished telling isn't made up.
        assert_eq!(states(false), ["done", "stuck", "", ""]);
        let t = local_tasks(&plan, &events, true);
        assert_eq!(
            (t[0].started_at.as_str(), t[0].done_at.as_str()),
            ("2026-12-18T14:10:00Z", "2026-12-18T14:12:00Z")
        );
        assert_eq!(reported(&t, &events), Some(1));
        assert_eq!(reported(&local_tasks(&plan, &[], false), &[]), None);
    }

    /// Two repositories whose tasks both start at 1: a report on number 1
    /// says nothing of which one it is.
    #[test]
    fn a_task_number_that_repeats_gives_no_task_a_state() {
        let plan: Vec<runner_api::run::PlanTask> = serde_json::from_value(json!([
            {"id": "t1", "title": "Shop one"}, {"id": "t2", "title": "Shop two", "done": true},
            {"id": "t1", "title": "Mail one"},
        ]))
        .unwrap();
        let said = |m: u32, id: &str, status: &str| -> Event {
            serde_json::from_value(json!({"seq": m, "at": format!("2026-12-18T14:{m}:00.000Z"),
                "kind": "plan_task", "task_id": id, "status": status}))
            .unwrap()
        };
        let events = [
            said(10, "t1", "started"),
            said(11, "t1", "done"),
            said(12, "t2", "started"),
        ];
        let t = local_tasks(&plan, &events, true);
        let told: Vec<_> = t.iter().map(|t| (&*t.state, &*t.started_at)).collect();
        assert_eq!(told, [("", ""), ("done", ""), ("", "")]);
        assert_eq!(reported(&t, &events), None);
    }

    #[test]
    fn a_plan_has_its_own_title_and_all_its_parts() {
        let files = json!({"proposal": "# Proposal: Save a cart\n\nKeep it.\n",
            "tasks": "- [ ] src/a.ts: add it\n"});
        let s = spec(
            files.as_object().unwrap(),
            "The ticket",
            "https://x.test/r".into(),
        )
        .unwrap();
        assert_eq!(s.title, "Save a cart");
        assert_eq!(
            s.text,
            "# Proposal: Save a cart\n\nKeep it.\n\n- [ ] src/a.ts: add it"
        );
        assert!(spec(&serde_json::Map::new(), "The ticket", String::new()).is_none());
    }

    #[test]
    fn a_pull_request_comes_with_its_checks_and_review() {
        let i = item(
            "completed",
            &[
                ("pr_number", "31"),
                ("pr_url", "https://github.com/fernway/shop/pull/31"),
                ("repo", "fernway/shop"),
                ("ci_last", "passed"),
                ("pr_review", "approved"),
            ],
        );
        let p = pulls(&i, "fernway/shop", None, false);
        assert_eq!((p.len(), p[0].number), (1, 31), "{p:?}");
        assert_eq!(
            (
                p[0].state.as_str(),
                p[0].checks.as_str(),
                p[0].review.as_str()
            ),
            ("open", "passed", "approved")
        );
        // Its next commit isn't checked yet.
        assert_eq!(pulls(&i, "fernway/shop", None, true)[0].checks, "");
        // What GitHub says now is newer than what the record says.
        let read = PullChecks {
            passed: 4,
            running: 1,
            ..Default::default()
        };
        let p = pulls(&i, "fernway/shop", Some(read), true);
        assert_eq!(
            (p[0].checks.as_str(), p[0].check_counts),
            ("running", Some(read))
        );
    }
}
