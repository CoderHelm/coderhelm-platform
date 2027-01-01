//! What runs do now, for a program that follows them: `coderhelm runs
//! --json` (its `all`) and `coderhelm show <run> --json`.
//!
//! CoderHelm says it of every run (`runner_api::run_now`). Of a run that
//! works on this machine this machine knows more and sooner, so its own word
//! goes first. What neither knows is left out: never a guess, never a zero.
//!
//! Nothing here is sent anywhere, and nothing here changes a run.

use std::collections::HashMap;

use runner_api::run_now::{
    model_name, ContextUse, RunNow, RunStep, RunTask, RunView, ALLOW, ANSWER, CANCEL, CONTINUE,
    DONE, INTERRUPT, NEXT, NOW, RETRY, STUCK,
};
use runner_api::steer::RunRow;
use serde_json::{json, Value};

use crate::home;
use crate::runs::{self, Entry, Group, Row, Stage};
use crate::work::{What, Work};

fn time(unix: i64) -> String {
    chrono::DateTime::from_timestamp(unix, 0)
        .filter(|_| unix > 0)
        .map(|t| t.to_rfc3339_opts(chrono::SecondsFormat::Secs, true))
        .unwrap_or_default()
}

/// A line of the screen as a sentence of its own.
fn sentence(words: &str) -> String {
    let mut c = words.trim().chars();
    c.next()
        .map(|f| f.to_uppercase().collect::<String>() + c.as_str())
        .unwrap_or_default()
}

/// Whether this machine's own word on the run is the newest: it holds it,
/// waits for the person's yes to start it, or the person has it here.
pub(crate) fn is_here(row: &Row) -> bool {
    row.since > 0
        || row.group == Group::WithYou
        || (row.state == "awaiting_start" && row.group != Group::Recent)
}

/// How many tasks are done and how many there are, as far as the run
/// reported on them. One that reports on none can still end with its work
/// done, so nothing is said of it.
fn counts(e: &Entry) -> (Option<u32>, Option<u32>) {
    let total = u32::try_from(e.plan.len()).unwrap_or(u32::MAX);
    if unclear(e) {
        return (None, Some(total));
    }
    let done = e.plan.iter().filter(|t| over(e, t)).count() as u32;
    let told = done > 0 || !e.moved.is_empty();
    (
        (total > 0 && told).then_some(done),
        (total > 0).then_some(total),
    )
}

/// Its task numbers repeat: what it reported of one isn't sure to be of the
/// task it stands beside.
fn unclear(e: &Entry) -> bool {
    runner_api::run::numbers_repeat(e.plan.iter().map(|t| t.id.as_str()))
}

/// The task is done, or the run skipped it.
fn over(e: &Entry, t: &runs::Task) -> bool {
    let at = |m: &runs::Moved| m.id == t.id && !m.done_at.is_empty() && !m.stuck;
    t.done || e.moved.iter().any(at)
}

/// Claude's own session of the round is there: what it did last, on which
/// model and with how much in its context is so now.
fn in_session(row: &Row) -> bool {
    row.since > 0 && runs::in_session(&row.state)
}

/// What this machine says of a run that is here.
fn here(row: &Row, e: Option<&Entry>) -> RunNow {
    let nothing = Entry::default();
    let e = e.unwrap_or(&nothing);
    let (held, session) = (row.since > 0, in_session(row));
    let ending = row.said.words == "Cancelling";
    let works = held && !matches!(row.state.as_str(), "asking" | "interrupted");
    let doing =
        matches!(row.state.as_str(), "running" | "setting up") && !e.action.is_empty() && !ending;
    let (now, since) = if row.group == Group::WithYou {
        (
            format!("You took it over: {}", row.said.words),
            String::new(),
        )
    } else if doing || row.state == "asking" {
        let words = if doing { &e.action } else { &row.said.words };
        (sentence(words), e.action_at.clone())
    } else if held && !session && !ending {
        (sentence(&row.said.words), e.state_at.clone())
    } else {
        (sentence(&row.said.words), String::new())
    };
    let known = |n: u64| (n > 0).then_some(n);
    let (tasks_done, tasks_total) = counts(e);
    RunNow {
        working: works,
        needs_you: row.group == Group::NeedsYou,
        now,
        now_since: since,
        last_sign_of_life: time(row.heard),
        // When the run began is CoderHelm's to say: the round is a part.
        started_at: String::new(),
        phase_since: match (held, e.state_at.is_empty()) {
            (true, false) => e.state_at.clone(),
            // It has been in this part since the round began.
            (true, true) if session => e.started_at.clone(),
            _ => String::new(),
        },
        model: if session {
            model_name(&e.model)
        } else {
            String::new()
        },
        // Claude Code doesn't say it.
        effort: String::new(),
        context: known(e.context_used)
            .filter(|_| session)
            .map(|used| ContextUse {
                used,
                // One it is past isn't this session's.
                limit: known(e.context_limit).filter(|l| *l >= used),
            }),
        tasks_done,
        tasks_total,
        can: Vec::new(),
    }
}

/// What the rows say of a run elsewhere when CoderHelm doesn't say more (an
/// older one, or none that answers).
fn told(row: &Row) -> RunNow {
    let can = [
        (ANSWER, !row.questions.is_empty()),
        (RETRY, row.can_retry),
        (CANCEL, row.status == "running"),
    ];
    RunNow {
        working: row.stage == Stage::Working,
        needs_you: row.group == Group::NeedsYou,
        now: sentence(if row.waits.is_empty() {
            &row.said.words
        } else {
            &row.waits
        }),
        last_sign_of_life: time(row.heard),
        can: can
            .iter()
            .filter(|(_, ok)| *ok)
            .map(|(what, _)| what.to_string())
            .collect(),
        ..Default::default()
    }
}

/// What the run does now, from both. `x`: CoderHelm's answer about it just
/// now; `server`: what it says in it that the run does.
fn both(row: &Row, e: Option<&Entry>, x: Option<&RunRow>, server: Option<&RunNow>) -> RunNow {
    let server = server.or(x.and_then(|x| x.live.as_deref()));
    let theirs = || server.cloned().unwrap_or_else(|| told(row));
    if !is_here(row) {
        let mut n = theirs();
        if let Some(e) = e.filter(|_| n.tasks_total.is_none()) {
            let (done, total) = counts(e);
            n.tasks_done = n.tasks_done.or(done);
            n.tasks_total = total.filter(|t| n.tasks_done.is_none_or(|d| d <= *t));
        }
        return n;
    }
    let (mut n, theirs) = (here(row, e), theirs());
    let or = |mine: &mut String, other: String| {
        if mine.is_empty() {
            *mine = other;
        }
    };
    or(&mut n.last_sign_of_life, theirs.last_sign_of_life);
    or(&mut n.started_at, theirs.started_at);
    // What only CoderHelm can do needs its answer.
    n.can = match x.is_some() || server.is_some() {
        true => theirs.can,
        false => Vec::new(),
    };
    let session = e.is_some_and(|e| !e.model.is_empty());
    let more = match row.state.as_str() {
        "running"
            if row.since > 0
                && session
                && row.said.words != "Cancelling"
                && row.action != crate::view::INTERRUPTING =>
        {
            Some(INTERRUPT)
        }
        "interrupted" | "awaiting_start" if row.group == Group::NeedsYou => Some(CONTINUE),
        // CoderHelm takes the answer.
        "asking" if row.group == Group::NeedsYou && (x.is_some() || server.is_some()) => {
            Some(ALLOW)
        }
        _ => None,
    };
    n.can.extend(more.map(str::to_string));
    n
}

/// Where it works, or did last: `here`, `cloud` or a machine's name.
fn place(row: &Row) -> &str {
    if is_here(row) || row.status.is_empty() || row.works_at.is_empty() {
        &row.place
    } else {
        &row.works_at
    }
}

/// Every run once: the person's own and this machine's (`own`, on top of
/// what this machine keeps), then the team's `newest`.
pub(crate) fn all(own: Vec<RunRow>, newest: Vec<RunRow>) -> Vec<Value> {
    let mut answers = own;
    for r in newest {
        if !answers.iter().any(|x| x.run_id == r.run_id) {
            answers.push(r);
        }
    }
    let known = match answers.is_empty() {
        true => runs::known(),
        false => runs::learn(&answers, false),
    };
    let status = crate::daemon::read_status();
    let (server, now) = (
        home::Config::load().server(),
        chrono::Utc::now().timestamp(),
    );
    let mut rows = runs::rows_with(&known);
    for x in &answers {
        if !rows.iter().any(|r| r.run_id == x.run_id) {
            let mut r = runs::elsewhere(x, &server, now);
            runs::stand(&mut r, Some(x), status.as_ref(), now);
            rows.push(r);
        }
    }
    let history = runs::list();
    listed(&rows, &history, &answers, &runs::answered_at())
}

/// `times`: when CoderHelm last answered about a run.
fn listed(
    rows: &[Row],
    history: &[Entry],
    answers: &[RunRow],
    times: &HashMap<String, String>,
) -> Vec<Value> {
    let said: HashMap<&str, &RunRow> = answers.iter().map(|r| (r.run_id.as_str(), r)).collect();
    rows.iter()
        .map(|row| {
            let e = history.iter().find(|e| e.run_id == row.run_id);
            let x = said.get(row.run_id.as_str());
            let n = both(row, e, x.copied(), None);
            let mut v = json!({ "run_id": row.run_id, "place": place(row) });
            put(&mut v, &n);
            if x.is_none() && !is_here(row) {
                unanswered(&mut v, times.get(&row.run_id));
            }
            let updated = x.map(|x| x.updated_at.clone()).unwrap_or_default();
            // This machine hears of its own run before CoderHelm does.
            let updated = match runs::unix(&updated) {
                Some(t) if t >= row.heard => updated,
                _ => time(row.heard),
            };
            for (k, s) in [
                ("ticket", &row.ticket),
                ("title", &row.title),
                ("repo", &row.repo),
                ("link", &row.link),
                ("status", &row.status),
                ("updated_at", &updated),
                ("pr_url", &row.pr_url),
            ] {
                if !s.is_empty() {
                    v[k] = s.as_str().into();
                }
            }
            v
        })
        .collect()
}

/// Puts `n`'s fields into `v`; one that isn't known goes from it.
fn put(v: &mut Value, n: &RunNow) {
    let Some(o) = v.as_object_mut() else { return };
    for k in ["tasks_done", "tasks_total"] {
        o.remove(k);
    }
    if let Ok(Value::Object(new)) = serde_json::to_value(n) {
        o.extend(new);
    }
}

/// CoderHelm didn't answer about a run that isn't here: what it does now
/// isn't known, and the rest is from its last answer, `at`.
fn unanswered(v: &mut Value, at: Option<&String>) {
    let Some(o) = v.as_object_mut() else { return };
    for k in ["working", "needs_you", "now", "now_since", "can"] {
        o.remove(k);
    }
    if let Some(at) = at {
        o.insert("as_of".into(), at.as_str().into());
    }
}

/// The tasks as this machine knows them, in the plan's order.
fn tasks(e: &Entry, working: bool) -> Vec<RunTask> {
    if unclear(e) {
        // One the plan had ticked is done: the round reported nothing of it.
        let ticked = |t: &runs::Task| t.done && !e.moved.iter().any(|m| m.id == t.id);
        let of = |t: &runs::Task| RunTask {
            id: t.id.clone(),
            title: t.title.clone(),
            state: if ticked(t) { DONE } else { "" }.into(),
            ..Default::default()
        };
        return e.plan.iter().map(of).collect();
    }
    let of = |t: &runs::Task| {
        let m = e.moved.iter().find(|m| m.id == t.id);
        let m = m.cloned().unwrap_or_default();
        let state = if over(e, t) {
            DONE
        } else if m.stuck {
            STUCK
        } else if working && e.task == t.id {
            NOW
        } else if working && m.started_at.is_empty() && m.done_at.is_empty() {
            NEXT
        } else {
            ""
        };
        RunTask {
            id: t.id.clone(),
            title: t.title.clone(),
            state: state.into(),
            started_at: m.started_at,
            done_at: m.done_at,
        }
    };
    e.plan.iter().map(of).collect()
}

/// The most steps that are said: the newest.
const STEPS: usize = 40;

/// How much of the end of the run's stream those are looked for in.
const STREAM_END: u64 = 1024 * 1024;

/// What Claude did and does on this machine, from the run's own record.
/// `session`: Claude is there; without it nothing it began goes on.
fn steps(w: &Work, session: bool) -> Vec<RunStep> {
    let all = w.items.iter().filter_map(|i| step_of(i, session));
    let mut out: Vec<RunStep> = all.collect();
    out.split_off(out.len().saturating_sub(STEPS))
}

/// The step `i` is, if it is one.
pub(crate) fn step_of(i: &crate::work::Item, session: bool) -> Option<RunStep> {
    use crate::work::{State, READS_OUTPUT, STOPS_COMMAND};
    let What::Tool {
        verb,
        on,
        state,
        full,
        ..
    } = &i.what
    else {
        return None;
    };
    let ran = verb == "Run";
    let title = if ran {
        sentence(on)
    } else {
        format!("{verb} {on}").trim().to_string()
    };
    let on_going = *state == State::Running && session;
    let went = match state {
        State::Failed => " (failed)",
        State::Running | State::Stopped if !on_going => " (stopped)",
        _ => "",
    };
    let command = ran && ![READS_OUTPUT, STOPS_COMMAND].contains(&on.as_str());
    let page = on.starts_with("https://") || on.starts_with("http://");
    Some(RunStep {
        title: format!("{title}{went}"),
        state: if on_going { NOW } else { DONE }.into(),
        at: i.at.clone(),
        command: match (command, full.is_empty()) {
            (true, true) => on.clone(),
            _ => full.clone(),
        },
        files: match verb.as_str() {
            "Read" | "Edit" | "Write" if !on.is_empty() && !page => vec![on.clone()],
            _ => Vec::new(),
        },
    })
}

/// Puts what the run does now, its steps, tasks, plan and pull request into
/// `v`, what `coderhelm show --json` says of it. `x` and `view`: what
/// CoderHelm answered about it just now.
pub(crate) fn add_to(v: &mut Value, row: &Row, x: Option<&RunRow>, view: Option<RunView>) {
    let e = runs::list().into_iter().find(|e| e.run_id == row.run_id);
    let mut w = Work::default();
    let theirs = view.as_ref().is_some_and(|v| !v.steps.is_empty());
    if e.is_some() && (is_here(row) || !theirs) {
        w.read_end(&row.run_id, STREAM_END);
    }
    full(v, row, e.as_ref(), x, view, &w);
    if x.is_none() && !is_here(row) {
        unanswered(v, runs::answered_at().get(&row.run_id));
    }
}

fn full(
    v: &mut Value,
    row: &Row,
    e: Option<&Entry>,
    x: Option<&RunRow>,
    view: Option<RunView>,
    w: &Work,
) {
    let n = both(row, e, x, view.as_ref().map(|x| &x.live));
    put(v, &n);
    v["place"] = place(row).into();
    let asked = view.is_some();
    let view = view.unwrap_or_default();
    let here = is_here(row);
    let own = |theirs: usize| e.filter(|_| here || theirs == 0);
    let tasks = match own(view.tasks.len()) {
        // Which one it is at, and which wait, is only known from an answer.
        Some(e) if !e.plan.is_empty() => tasks(e, n.working && (here || x.is_some())),
        _ => view.tasks,
    };
    let steps = match own(view.steps.len()) {
        Some(_) if !w.items.is_empty() => steps(w, in_session(row)),
        _ => view.steps,
    };
    // None at all is only known from an answer.
    if asked || !tasks.is_empty() {
        v["tasks"] = json!(tasks);
    }
    if asked || !steps.is_empty() {
        v["steps"] = json!(steps);
    }
    if let Some(s) = view.spec {
        v["spec"] = json!(s);
    }
    let mut pulls: Vec<Value> = view.pull_requests.iter().map(|p| json!(p)).collect();
    if pulls.is_empty() && !row.pr_url.is_empty() {
        pulls.push(json!({ "url": row.pr_url }));
    }
    if let Some(p) = pulls.first() {
        v["pull_request"] = p.clone();
    }
    if pulls.len() > 1 {
        v["pull_requests"] = pulls.into();
    }
    // Empty while nothing says when it ends: these two are always there.
    v["expected_end"] = view.expected_end.into();
    v["expected_from"] = view.expected_from.into();
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runs::tests::{at, entry, held, status, NOW as T, SERVER};
    use crate::runs::{Known, Moved, Task};

    fn row(e: &Entry, working: bool, says: Option<RunRow>) -> Row {
        let s = status(if working {
            vec![held(&e.run_id, &e.ticket)]
        } else {
            vec![]
        });
        let known: Known = says.into_iter().map(|r| (r.run_id.clone(), r)).collect();
        runs::rows(std::slice::from_ref(e), Some(&s), &known, SERVER, T)
            .into_iter()
            .next()
            .unwrap()
    }

    fn says(status: &str) -> RunRow {
        RunRow {
            run_id: "r1".into(),
            ticket: "FERN-12".into(),
            status: status.into(),
            ..Default::default()
        }
    }

    fn coding() -> Entry {
        let task = |id: &str, done: bool| Task {
            id: id.into(),
            title: format!("Task {id}"),
            done,
        };
        let moved = |id: &str, from: i64, to: Option<i64>, stuck: bool| Moved {
            id: id.into(),
            started_at: at(from),
            done_at: to.map(at).unwrap_or_default(),
            stuck,
        };
        Entry {
            plan: vec![
                task("t1", true),
                task("t2", false),
                task("t3", false),
                task("t4", false),
            ],
            moved: vec![
                moved("t1", 11, Some(8), false),
                moved("t2", 8, None, true),
                moved("t3", 5, None, false),
            ],
            task: "t3".into(),
            action: "editing src/cart.ts".into(),
            action_at: at(1),
            model: "claude-opus-5-6[1m]".into(),
            context_used: 84_200,
            context_limit: 1_000_000,
            ..entry("r1", "FERN-12", "running")
        }
    }

    #[test]
    fn a_run_here_says_more_than_the_server_does() {
        let e = coding();
        let r = row(&e, true, None);
        let theirs = RunNow {
            now: "Writing the code".into(),
            started_at: at(40),
            can: vec!["say".into(), "cancel".into()],
            ..Default::default()
        };
        let n = both(&r, Some(&e), None, Some(&theirs));
        assert!(n.working && !n.needs_you);
        assert_eq!(
            (n.now.as_str(), n.now_since),
            ("Editing src/cart.ts", at(1))
        );
        assert_eq!((n.started_at, n.phase_since), (at(40), at(12)));
        assert_eq!(n.model, "Opus 5.6");
        let context = ContextUse {
            used: 84_200,
            limit: Some(1_000_000),
        };
        assert_eq!(n.context, Some(context));
        assert_eq!((n.tasks_done, n.tasks_total), (Some(1), Some(4)));
        assert_eq!(n.can, ["say", "cancel", "interrupt"]);
        let t = tasks(&e, true);
        let states: Vec<&str> = t.iter().map(|t| t.state.as_str()).collect();
        assert_eq!(states, ["done", "stuck", "now", "next"]);
        assert_eq!((&t[0].started_at, &t[0].done_at), (&at(11), &at(8)));
    }

    #[test]
    fn a_run_that_asks_or_was_interrupted_does_not_work() {
        for (state, can) in [("asking", "allow"), ("interrupted", "continue")] {
            let e = Entry {
                state: state.into(),
                ..coding()
            };
            let r = row(&e, true, None);
            let n = both(&r, Some(&e), None, Some(&RunNow::default()));
            assert_eq!((n.working, n.needs_you), (false, true), "{state}");
            assert_eq!(n.can, [can]);
            // Without CoderHelm nothing takes the answer.
            let alone = both(&r, Some(&e), None, None);
            assert!(!alone.can.contains(&"allow".to_string()), "{state}");
        }
    }

    /// The person said yes to it: nothing is left to allow.
    #[test]
    fn a_setup_that_runs_works_and_asks_nothing() {
        let e = Entry {
            state: "setting up".into(),
            action: "Setup is running: npm ci".into(),
            ..coding()
        };
        let r = row(&e, true, None);
        let n = both(&r, Some(&e), None, Some(&RunNow::default()));
        assert_eq!((n.working, n.needs_you), (true, false));
        assert_eq!(n.now, "Setup is running: npm ci");
        assert!(n.can.is_empty(), "{:?}", n.can);
    }

    /// The round here is over: CoderHelm knows how the run goes on.
    #[test]
    fn a_run_that_went_on_elsewhere_says_what_it_does_there() {
        let e = Entry {
            ended_at: at(3),
            plan: vec![Task::default(); 7],
            ..entry("r1", "FERN-12", "done")
        };
        let theirs = RunNow {
            working: true,
            now: "Reviewing the change".into(),
            ..Default::default()
        };
        let r = row(&e, false, Some(says("running")));
        let n = both(&r, Some(&e), None, Some(&theirs));
        assert_eq!((n.working, n.now.as_str()), (true, "Reviewing the change"));
        assert_eq!(place(&r), "cloud");
        // It reported on no task: how many are done isn't known.
        assert_eq!((n.tasks_done, n.tasks_total), (None, Some(7)));
        assert!(n.context.is_none() && n.model.is_empty());
    }

    /// Without an answer about a run elsewhere, which task it is at and which
    /// ones wait isn't known either.
    #[test]
    fn without_an_answer_no_task_is_said_to_wait() {
        let e = Entry {
            ended_at: at(3),
            ..coding()
        };
        let r = row(&e, false, Some(says("running")));
        let states = |x: Option<&RunRow>| {
            let mut v = json!({});
            full(&mut v, &r, Some(&e), x, None, &Work::default());
            let all = v["tasks"].as_array().unwrap().clone();
            let state = |t: Value| t["state"].as_str().unwrap_or("").to_string();
            all.into_iter().map(state).collect::<Vec<_>>()
        };
        assert_eq!(states(Some(&says("running")))[3], "next");
        assert_eq!(states(None), ["done", "stuck", "", ""]);
    }

    /// Two repositories whose tasks both start at 1: what the round said of
    /// a number isn't put on either task.
    #[test]
    fn a_task_number_that_repeats_gives_no_task_a_state() {
        let mut e = coding();
        e.plan[3].id = "t1".into();
        e.plan.push(Task {
            id: "t9".into(),
            done: true,
            ..Default::default()
        });
        let t = tasks(&e, true);
        let states: Vec<&str> = t.iter().map(|t| t.state.as_str()).collect();
        assert_eq!(states, ["", "", "", "", "done"]);
        assert!(t
            .iter()
            .all(|t| t.started_at.is_empty() && t.done_at.is_empty()));
        assert_eq!(counts(&e), (None, Some(5)));
    }

    /// An interrupt that is under way isn't asked for again.
    #[test]
    fn a_run_that_is_being_interrupted_offers_no_interrupt() {
        let e = Entry {
            action: crate::view::INTERRUPTING.into(),
            ..coding()
        };
        let r = row(&e, true, None);
        let n = both(&r, Some(&e), None, Some(&RunNow::default()));
        assert!(n.can.is_empty(), "{:?}", n.can);
    }

    /// A server from before this says less, and nothing is made up.
    #[test]
    fn without_the_servers_word_the_row_says_what_it_knows() {
        let mut x = says("needs_input");
        x.reason = "answer CoderHelm's question".into();
        let mut r = runs::elsewhere(&x, SERVER, T);
        runs::stand(&mut r, Some(&x), None, T);
        let mut v = json!({"tasks_done": 0, "tasks_total": 0});
        full(&mut v, &r, None, Some(&x), None, &Work::default());
        assert_eq!(v["now"], "Answer CoderHelm's question");
        assert_eq!(
            (&v["working"], &v["place"]),
            (&json!(false), &json!("cloud"))
        );
        for k in [
            "tasks_done",
            "tasks_total",
            "model",
            "effort",
            "context",
            "spec",
            "pull_request",
            "tasks",
            "steps",
        ] {
            assert!(v.get(k).is_none(), "{k}");
        }
        assert_eq!(v["expected_end"], "");
    }

    #[test]
    fn steps_here_have_their_command_and_files() {
        let mut w = Work::default();
        for (id, name, input) in [
            ("a", "Read", json!({"file_path": "src/cart.ts"})),
            (
                "b",
                "Bash",
                json!({"command": "npm test", "description": "run the tests"}),
            ),
        ] {
            w.feed(
                &json!({"type": "assistant", "timestamp": "2026-12-18T14:10:00Z",
                    "message": {"id": id, "content": [
                        {"type": "tool_use", "id": id, "name": name, "input": input}]}})
                .to_string(),
            );
        }
        let s = steps(&w, true);
        assert_eq!(
            json!(s),
            json!([
                {"title": "Read src/cart.ts", "state": "done", "at": "2026-12-18T14:10:00Z",
                    "files": ["src/cart.ts"]},
                {"title": "Run the tests", "state": "now", "at": "2026-12-18T14:10:00Z",
                    "command": "npm test"},
            ])
        );
        // Claude is gone: the command it began doesn't go on.
        let s = steps(&w, false);
        assert_eq!(
            (s[1].title.as_str(), s[1].state.as_str()),
            ("Run the tests (stopped)", "done")
        );
    }

    #[test]
    fn a_step_says_that_it_failed_and_only_real_commands_and_files() {
        let mut w = Work::default();
        for (id, name, input) in [
            ("a", "Bash", json!({"command": "npm test"})),
            ("b", "BashOutput", json!({"bash_id": "1"})),
            ("c", "WebFetch", json!({"url": "https://fernway.test/docs"})),
        ] {
            w.feed(
                &json!({"type": "assistant", "message": {"id": id, "content": [
                    {"type": "tool_use", "id": id, "name": name, "input": input}]}})
                .to_string(),
            );
            w.feed(
                &json!({"type": "user", "message": {"content": [
                    {"type": "tool_result", "tool_use_id": id, "is_error": id == "a",
                        "content": "x"}]}})
                .to_string(),
            );
        }
        let s = steps(&w, true);
        assert!(s[0].title.ends_with(" (failed)"), "{s:?}");
        assert_eq!(s[0].command, "npm test");
        assert!(s[1].command.is_empty() && s[2].files.is_empty(), "{s:?}");
    }

    /// Once Claude is done the round is reviewed and checked: what the
    /// session did last, its model and its context aren't so any more.
    #[test]
    fn a_round_that_is_reviewed_or_checked_says_that_and_nothing_older() {
        for (state, words) in [
            ("reviewing", "Reviewing the change"),
            ("checking", "Running the checks"),
        ] {
            let e = Entry {
                state: state.into(),
                state_at: at(2),
                ..coding()
            };
            let r = row(&e, true, None);
            let n = both(&r, Some(&e), None, Some(&RunNow::default()));
            assert!(n.working, "{state}");
            assert_eq!((n.now.as_str(), n.now_since), (words, at(2)));
            assert_eq!(n.phase_since, at(2));
            assert!(n.model.is_empty() && n.context.is_none(), "{state}");
            assert!(n.can.is_empty(), "only the session takes an interrupt");
        }
        // Claude hasn't started yet: nothing to interrupt either.
        let e = Entry {
            model: String::new(),
            ..coding()
        };
        assert!(both(&row(&e, true, None), Some(&e), None, None)
            .can
            .is_empty());
    }

    #[test]
    fn a_context_past_its_limit_has_none_and_a_skipped_task_is_done() {
        let mut e = coding();
        e.context_limit = 80_000;
        e.moved[1].stuck = false;
        e.moved[1].done_at = at(6);
        let n = both(&row(&e, true, None), Some(&e), None, None);
        assert_eq!(n.context.map(|c| c.limit), Some(None));
        assert_eq!(n.tasks_done, Some(2));
        assert_eq!(tasks(&e, true)[1].state, "done");
    }

    /// CoderHelm didn't answer: a run elsewhere doesn't "still work".
    #[test]
    fn without_an_answer_a_run_elsewhere_says_from_when_it_is() {
        let x = RunRow {
            mine: true,
            ..says("running")
        };
        let mut there = runs::elsewhere(&x, SERVER, T);
        runs::stand(&mut there, Some(&x), None, T);
        let times = HashMap::from([("r1".to_string(), at(30))]);
        let v = listed(std::slice::from_ref(&there), &[], &[], &times);
        for k in ["working", "now", "can"] {
            assert!(v[0].get(k).is_none(), "{k}: {}", v[0]);
        }
        assert_eq!(
            (&v[0]["as_of"], &v[0]["status"]),
            (&json!(at(30)), &json!("running"))
        );
        let v = listed(&[there], &[], &[x], &times);
        assert_eq!(v[0]["working"], true);
        assert!(v[0].get("as_of").is_none());
    }

    #[test]
    fn the_list_has_every_run_once_with_its_place() {
        let e = coding();
        let here = row(&e, true, None);
        let x = RunRow {
            run_id: "r2".into(),
            updated_at: at(2),
            live: Some(Box::new(RunNow {
                working: true,
                now: "Writing the code".into(),
                ..Default::default()
            })),
            ..says("running")
        };
        let mut there = runs::elsewhere(&x, SERVER, T);
        runs::stand(&mut there, Some(&x), None, T);
        let v = listed(&[here, there], &[e], &[x], &HashMap::new());
        assert_eq!(
            (&v[0]["place"], &v[1]["place"]),
            (&json!("here"), &json!("cloud"))
        );
        assert_eq!(
            (&v[1]["now"], &v[1]["updated_at"]),
            (&json!("Writing the code"), &json!(at(2)))
        );
        assert_eq!(v[0]["tasks_done"], 1);
        assert!(v[1].get("tasks_done").is_none());
    }
}
