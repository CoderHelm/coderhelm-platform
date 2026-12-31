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
    model_name, ContextUse, RunNow, RunStep, RunTask, RunView, ANSWER, CANCEL, CONTINUE, DONE,
    INTERRUPT, NEXT, NOW, RETRY, STUCK,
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
fn is_here(row: &Row) -> bool {
    row.since > 0
        || row.group == Group::WithYou
        || (row.state == "awaiting_start" && row.group != Group::Recent)
}

/// How many tasks are done and how many there are, as far as the run
/// reported on them. One that reports on none can still end with its work
/// done, so nothing is said of it.
fn counts(e: &Entry) -> (Option<u32>, Option<u32>) {
    let total = u32::try_from(e.plan.len()).unwrap_or(u32::MAX);
    let done = e.plan.iter().filter(|t| t.done).count() as u32;
    let told = done > 0 || !e.moved.is_empty();
    (
        (total > 0 && told).then_some(done),
        (total > 0).then_some(total),
    )
}

/// What this machine says of a run that is here.
fn here(row: &Row, e: Option<&Entry>) -> RunNow {
    let nothing = Entry::default();
    let e = e.unwrap_or(&nothing);
    let held = row.since > 0;
    let works = held && !matches!(row.state.as_str(), "asking" | "interrupted");
    let doing = row.state == "running" && !e.action.is_empty() && row.said.words != "Cancelling";
    let (now, since) = if row.group == Group::WithYou {
        (
            format!("You took it over: {}", row.said.words),
            String::new(),
        )
    } else if doing || row.state == "asking" {
        let words = if doing { &e.action } else { &row.said.words };
        (sentence(words), e.action_at.clone())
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
        phase_since: if held {
            e.started_at.clone()
        } else {
            String::new()
        },
        model: if held {
            model_name(&e.model)
        } else {
            String::new()
        },
        // Claude Code doesn't say it.
        effort: String::new(),
        context: known(e.context_used)
            .filter(|_| held)
            .map(|used| ContextUse {
                used,
                limit: known(e.context_limit),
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

/// What the run does now, from both.
fn both(row: &Row, e: Option<&Entry>, server: Option<&RunNow>) -> RunNow {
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
    n.can = theirs.can;
    let more = match row.state.as_str() {
        "running" if row.since > 0 => Some(INTERRUPT),
        "interrupted" | "awaiting_start" if row.group == Group::NeedsYou => Some(CONTINUE),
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
    listed(&rows, &history, &answers)
}

fn listed(rows: &[Row], history: &[Entry], answers: &[RunRow]) -> Vec<Value> {
    let said: HashMap<&str, &RunRow> = answers.iter().map(|r| (r.run_id.as_str(), r)).collect();
    rows.iter()
        .map(|row| {
            let e = history.iter().find(|e| e.run_id == row.run_id);
            let x = said.get(row.run_id.as_str());
            let n = both(row, e, x.and_then(|x| x.live.as_deref()));
            let mut v = json!({
                "run_id": row.run_id,
                "ticket": row.ticket,
                "title": row.title,
                "repo": row.repo,
                "place": place(row),
                "link": row.link,
            });
            put(&mut v, &n);
            let updated = x.map(|x| x.updated_at.clone()).unwrap_or_default();
            // This machine hears of its own run before CoderHelm does.
            let updated = match runs::unix(&updated) {
                Some(t) if t >= row.heard => updated,
                _ => time(row.heard),
            };
            for (k, s) in [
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

/// The tasks as this machine knows them, in the plan's order.
fn tasks(e: &Entry, working: bool) -> Vec<RunTask> {
    let of = |t: &runs::Task| {
        let m = e.moved.iter().find(|m| m.id == t.id);
        let m = m.cloned().unwrap_or_default();
        let state = if t.done {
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

/// What Claude did and does on this machine, from the run's own record.
fn steps(w: &Work) -> Vec<RunStep> {
    let mut out: Vec<RunStep> = w
        .items
        .iter()
        .filter_map(|i| {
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
            Some(RunStep {
                title: if ran {
                    sentence(on)
                } else {
                    format!("{verb} {on}").trim().to_string()
                },
                state: match state {
                    crate::work::State::Running => NOW,
                    _ => DONE,
                }
                .into(),
                at: i.at.clone(),
                command: match (ran, full.is_empty()) {
                    (true, true) => on.clone(),
                    _ => full.clone(),
                },
                files: match verb.as_str() {
                    "Read" | "Edit" | "Write" if !on.is_empty() => vec![on.clone()],
                    _ => Vec::new(),
                },
            })
        })
        .collect();
    out.split_off(out.len().saturating_sub(STEPS))
}

/// Puts what the run does now, its steps, tasks, plan and pull request into
/// `v`, what `coderhelm show --json` says of it.
pub(crate) fn add_to(v: &mut Value, row: &Row, view: Option<RunView>) {
    let e = runs::list().into_iter().find(|e| e.run_id == row.run_id);
    let mut w = Work::default();
    if e.is_some() {
        w.read(&row.run_id);
    }
    full(v, row, e.as_ref(), view, &w);
}

fn full(v: &mut Value, row: &Row, e: Option<&Entry>, view: Option<RunView>, w: &Work) {
    let n = both(row, e, view.as_ref().map(|x| &x.live));
    put(v, &n);
    v["place"] = place(row).into();
    let view = view.unwrap_or_default();
    let here = is_here(row);
    let own = |theirs: usize| e.filter(|_| here || theirs == 0);
    let tasks = match own(view.tasks.len()) {
        Some(e) if !e.plan.is_empty() => tasks(e, n.working),
        _ => view.tasks,
    };
    let steps = match own(view.steps.len()) {
        Some(_) if !w.items.is_empty() => steps(w),
        _ => view.steps,
    };
    v["tasks"] = json!(tasks);
    v["steps"] = json!(steps);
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
        let n = both(&r, Some(&e), Some(&theirs));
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
        for (state, can) in [("asking", None), ("interrupted", Some("continue"))] {
            let e = Entry {
                state: state.into(),
                ..coding()
            };
            let n = both(&row(&e, true, None), Some(&e), Some(&RunNow::default()));
            assert_eq!((n.working, n.needs_you), (false, true), "{state}");
            assert_eq!(n.can.first().map(String::as_str), can);
        }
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
        let n = both(&r, Some(&e), Some(&theirs));
        assert_eq!((n.working, n.now.as_str()), (true, "Reviewing the change"));
        assert_eq!(place(&r), "cloud");
        // It reported on no task: how many are done isn't known.
        assert_eq!((n.tasks_done, n.tasks_total), (None, Some(7)));
        assert!(n.context.is_none() && n.model.is_empty());
    }

    /// A server from before this says less, and nothing is made up.
    #[test]
    fn without_the_servers_word_the_row_says_what_it_knows() {
        let mut x = says("needs_input");
        x.reason = "answer CoderHelm's question".into();
        let mut r = runs::elsewhere(&x, SERVER, T);
        runs::stand(&mut r, Some(&x), None, T);
        let mut v = json!({"tasks_done": 0, "tasks_total": 0});
        full(&mut v, &r, None, None, &Work::default());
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
        ] {
            assert!(v.get(k).is_none(), "{k}");
        }
        assert_eq!((&v["expected_end"], &v["steps"]), (&json!(""), &json!([])));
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
        let s = steps(&w);
        assert_eq!(
            json!(s),
            json!([
                {"title": "Read src/cart.ts", "state": "done", "at": "2026-12-18T14:10:00Z",
                    "files": ["src/cart.ts"]},
                {"title": "Run the tests", "state": "now", "at": "2026-12-18T14:10:00Z",
                    "command": "npm test"},
            ])
        );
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
        let v = listed(&[here, there], &[e], &[x]);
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
