//! `coderhelm asks --json` and `coderhelm allow <id> once|always|deny
//! --json`: what the person's runs wait for them with, and a yes or no to a
//! permission, for a program.
//!
//! An answer goes where the keys of `coderhelm watch` send it, and only when
//! those would: to a permission Claude waits with on this machine now. The
//! id names that one for good, so an answer that comes late is refused and
//! never lands on the next one.

use runner_api::asks::{Ask, AskAnswer, AskAnswerBody, AskKind, AskList};
use runner_api::steer::RunRow;
use serde_json::{json, Value};

use crate::runs::{self, Row};
use crate::steer_cli::{self, clean, q, refusal, words, Remote};
use crate::talk::{failed, put, remote, text, Failed};

fn choice(a: AskAnswer) -> &'static str {
    match a {
        AskAnswer::Once => "once",
        AskAnswer::Always => "always",
        _ => "deny",
    }
}

/// Of `asks`, whether a run waits with this one: its newest. An older one
/// that nobody answered was asked again, or its round was stopped.
fn stands(a: &Ask, asks: &[Ask]) -> bool {
    let newer = |b: &Ask| {
        let of = |x: &Ask| (x.asked_at.clone(), x.ask_id.clone());
        b.run_id == a.run_id && !b.learned && of(b) > of(a)
    };
    !asks.iter().any(newer)
}

/// Why the permission can't be answered from here now. `asks`: the ones
/// CoderHelm told of; `rows`: the runs this machine knows; `device`: this
/// machine.
fn closed(a: &Ask, asks: &[Ask], rows: &[Row], device: &str, now: &str) -> Option<String> {
    let over = match a.answer_at(now) {
        AskAnswer::Pending => None,
        AskAnswer::Expired => Some("That question ran out of time, so it was denied."),
        AskAnswer::Deny => Some("That question was answered already: denied."),
        AskAnswer::Once => Some("That question was answered already: allowed once."),
        AskAnswer::Always => Some("That question was answered already: always allowed."),
    };
    if let Some(over) = over {
        return Some(over.into());
    }
    if a.learned {
        return Some("The run went on without it, so nothing waits for this answer.".into());
    }
    if !stands(a, asks) {
        return Some(
            "The run doesn't wait for this answer any more: it asked something later.".into(),
        );
    }
    if a.device_id != device {
        let there = match a.machine_name.trim() {
            "" => "another machine",
            name => name,
        };
        return Some(format!("Claude asks this on {there}. Answer it there."));
    }
    let waits = |r: &Row| r.run_id == a.run_id && r.state == "asking" && r.since > 0;
    (!rows.iter().any(waits)).then(|| "The run doesn't wait for this answer any more.".into())
}

/// What the person may answer, as the keys of `coderhelm watch` have it.
fn choices(a: &Ask) -> &'static [&'static str] {
    match a.may_always() {
        true => &["once", "always", "deny"],
        false => &["once", "deny"],
    }
}

fn permission(a: &Ask, asks: &[Ask], rows: &[Row], device: &str, now: &str) -> Value {
    let open = closed(a, asks, rows, device, now).is_none();
    let subject = a.shown();
    let mut v = json!({
        "run_id": a.run_id,
        "id": a.ask_id,
        "kind": "permission",
        "text": text(&a.line()),
        "what": match a.kind {
            AskKind::Command => "command",
            AskKind::Domain => "host",
            AskKind::Tool => "tool",
            AskKind::Setup => "setup",
        },
        "subject": text(&subject),
        "choices": if open { choices(a) } else { &[] },
    });
    if runner_api::asks::is_cut(&subject) {
        v["cut"] = true.into();
    }
    let place = if a.device_id == device {
        "here"
    } else {
        &a.machine_name
    };
    put(&mut v, "place", &text(place));
    put(&mut v, "ticket", &text(&a.ticket_key));
    put(&mut v, "repo", &text(&a.repo));
    put(&mut v, "since", &a.asked_at);
    put(&mut v, "until", &a.deadline);
    v
}

/// The questions of a run that waits for their answers.
fn questions(r: &RunRow) -> Vec<Value> {
    // Since when, as far as CoderHelm says that it waits for the person.
    let live = r.live.as_deref().filter(|l| l.needs_you);
    let since = live.map(|l| l.now_since.as_str()).unwrap_or_default();
    let each = r.questions.iter().map(|q| {
        let mut v = json!({
            "run_id": r.run_id,
            "id": q.id,
            "kind": "question",
            "text": text(&q.question),
            "choices": q.suggestions.iter().map(|s| text(s)).collect::<Vec<_>>(),
        });
        put(&mut v, "why", &text(&q.why));
        put(&mut v, "ticket", &text(&r.ticket));
        put(&mut v, "repo", &text(&r.repo));
        put(&mut v, "since", since);
        v
    });
    each.collect()
}

/// All of it, what waits longest first; what doesn't say since when is last.
fn all(asks: &[Ask], runs: &[RunRow], rows: &[Row], device: &str, now: &str) -> Vec<Value> {
    // One asked here that Claude doesn't wait with any more isn't there.
    let open = |a: &&Ask| match a.device_id == device {
        true => closed(a, asks, rows, device, now).is_none(),
        false => !a.learned && !a.answer_at(now).settled() && stands(a, asks),
    };
    let one = |a: &Ask| permission(a, asks, rows, device, now);
    let mut v: Vec<Value> = asks.iter().filter(open).map(one).collect();
    v.extend(runs.iter().filter(|r| r.mine).flat_map(questions));
    v.sort_by_key(|v| {
        let at = v["since"].as_str().unwrap_or_default();
        let at = chrono::DateTime::parse_from_rfc3339(at).ok();
        at.map_or(i64::MAX, |t| t.timestamp_millis())
    });
    v
}

/// The person's permissions that wait, and the one with `id` when it is
/// over too (an older server leaves that one out).
fn asked(r: &Remote, id: &str) -> Result<Vec<Ask>, Failed> {
    let path = match id {
        "" => "/api/runner/asks".to_string(),
        id => format!("/api/runner/asks?id={}", q(id)),
    };
    let list = r.api.call::<_, AskList>(&r.dev, &path, &json!({}));
    list.map(|l| l.asks).map_err(|e| (words(e), 3))
}

fn now() -> String {
    chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
}

fn listed() -> Result<Value, Failed> {
    let r = remote()?;
    let asks = asked(&r, "")?;
    let runs = r.runs_of(&[]).map_err(|why| (why, 3))?;
    let rows = runs::rows_with(&runs::known());
    let all = all(&asks, &runs, &rows, &r.dev, &now());
    Ok(json!({ "version": 1, "asks": all }))
}

fn print(done: Result<Value, Failed>) -> i32 {
    match done {
        Ok(v) => {
            println!("{v}");
            0
        }
        Err(e) => failed(e),
    }
}

/// `coderhelm asks --json`.
pub(crate) fn cmd_asks() -> i32 {
    steer_cli::for_a_program();
    print(listed())
}

/// `coderhelm allow <id> once|always|deny --json`.
pub(crate) fn cmd_allow(args: &[String]) -> i32 {
    print(allowed(args))
}

fn allowed(args: &[String]) -> Result<Value, Failed> {
    let given = args.iter().map(String::as_str);
    let given: Vec<&str> = given.filter(|a| *a != "--json").collect();
    let (id, answer) = match given[..] {
        [id, "once"] => (id, AskAnswer::Once),
        [id, "always"] => (id, AskAnswer::Always),
        [id, "deny" | "no"] => (id, AskAnswer::Deny),
        _ => {
            let how =
                "Use: coderhelm allow <id> once|always|deny --json (coderhelm asks lists them)";
            return Err((how.into(), 2));
        }
    };
    let r = remote()?;
    let asks = asked(&r, id)?;
    let Some(a) = asks.iter().find(|a| a.ask_id == id) else {
        let why = "No permission with this id waits for you. coderhelm asks lists them.";
        return Err((why.into(), 4));
    };
    let rows = runs::rows_with(&runs::known());
    if let Some(why) = closed(a, &asks, &rows, &r.dev, &now()) {
        return Err((why, 5));
    }
    if !choices(a).contains(&choice(answer)) {
        let why = "This can't be allowed for good. Allow it once, or deny it.";
        return Err((why.into(), 5));
    }
    let (run, ask) = (clean(&a.run_id), clean(&a.ask_id));
    let path = format!("/api/runner/runs/{run}/asks/{ask}/answer");
    let body = AskAnswerBody { answer };
    let done = r.api.call::<_, Ask>(&r.dev, &path, &body);
    let done = done.map_err(|e| refusal(e, "take the answer", "coderhelm asks"))?;
    let mut said = crate::asks::answered(done.answer).to_string();
    if !done.note.is_empty() {
        said = format!("{said} {}", done.note);
    }
    Ok(json!({
        "version": 1,
        "status": choice(done.answer),
        "run_id": a.run_id,
        "id": a.ask_id,
        "said": text(&said),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runs::tests::{entry, held, status, NOW, SERVER};

    const HERE: &str = "dev_maple";
    const AT: &str = "2026-12-18T15:00:00Z";

    fn ask(more: Value) -> Ask {
        let mut v = json!({"ask_id": "01JASK1", "run_id": "r1", "ticket_key": "FERN-12",
            "repo": "fernway/shop", "device_id": HERE, "machine_name": "Priya's MacBook",
            "round": 1, "kind": "command", "subject": "pnpm test:e2e", "can_always": true,
            "asked_at": "2026-12-18T14:58:00Z", "deadline": "2026-12-18T15:08:00Z"});
        for (k, x) in more.as_object().unwrap() {
            v[k] = x.clone();
        }
        serde_json::from_value(v).unwrap()
    }

    fn rows(state: &str) -> Vec<Row> {
        let live = status(vec![held("r1", "FERN-12"), held("r2", "FERN-14")]);
        let live = (state != "done").then_some(&live);
        let known = runs::Known::new();
        let both = [entry("r1", "FERN-12", state), entry("r2", "FERN-14", state)];
        runs::rows(&both, live, &known, SERVER, NOW)
    }

    /// Asked again after its answer got lost, or left by a round that was
    /// stopped: only what Claude waits with is there.
    #[test]
    fn a_permission_the_run_left_behind_is_neither_listed_nor_answered() {
        let old = ask(json!({"asked_at": "2026-12-18T14:57:00Z"}));
        let new = ask(json!({"ask_id": "01JASK2"}));
        let learned = ask(json!({"ask_id": "01JASK9", "learned": true,
            "asked_at": "2026-12-18T14:59:00Z"}));
        let asks = [learned, new, old];
        let ids = |asks: &[Ask], state: &str| -> Vec<String> {
            let v = all(asks, &[], &rows(state), HERE, AT);
            v.iter().map(|a| a["id"].as_str().unwrap().into()).collect()
        };
        assert_eq!(ids(&asks, "asking"), ["01JASK2"]);
        let why = |a: &Ask, state: &str| closed(a, &asks, &rows(state), HERE, AT);
        assert_eq!(why(&asks[1], "asking"), None);
        assert!(why(&asks[2], "asking").unwrap().contains("something later"));
        // The round was stopped and the next one codes.
        assert!(ids(&asks[1..2], "running").is_empty());
        assert!(why(&asks[1], "running").unwrap().contains("any more"));
        // The same goes for one asked on another machine.
        let there: Vec<Ask> = asks[1..]
            .iter()
            .cloned()
            .map(|a| Ask {
                device_id: "dev_oak".into(),
                ..a
            })
            .collect();
        assert_eq!(ids(&there, "running"), ["01JASK2"]);
    }

    #[test]
    fn only_a_permission_claude_waits_with_here_is_answered() {
        let why = |more: Value, state: &str| {
            let a = ask(more);
            closed(&a, std::slice::from_ref(&a), &rows(state), HERE, AT)
        };
        assert_eq!(why(json!({}), "asking"), None);
        let elsewhere = json!({"device_id": "dev_oak", "machine_name": "Studio"});
        let late = json!({"deadline": "2026-12-18T14:59:00Z"});
        for (more, state, words) in [
            (late, "asking", "ran out of time"),
            (json!({"answer": "deny"}), "asking", "already: denied"),
            (json!({"answer": "once"}), "asking", "already: allowed once"),
            (elsewhere, "asking", "on Studio"),
            (json!({"learned": true}), "asking", "went on without it"),
            (json!({"run_id": "r5"}), "asking", "any more"),
            (json!({}), "running", "any more"),
            (json!({}), "done", "any more"),
        ] {
            let got = why(more, state).unwrap_or_default();
            assert!(got.contains(words), "{state} {words}: {got}");
        }
    }

    /// A program reads what the person would: every line of it, and whether
    /// something isn't there.
    #[test]
    fn a_command_is_told_as_it_runs_and_only_a_whole_one_for_good() {
        let of = |command: &str| {
            let a = ask(json!({"subject": command}));
            permission(&a, std::slice::from_ref(&a), &rows("asking"), HERE, AT)
        };
        let two = of("pnpm test # quick check\nnode clean.js --all");
        let shown = "pnpm test # quick check [new line] node clean.js --all";
        assert_eq!(two["subject"], shown);
        assert!(two["text"].as_str().unwrap().contains(shown), "{two}");
        assert_eq!(two["choices"], json!(["once", "deny"]));
        assert!(two.get("cut").is_none());
        let long = of(&format!("pnpm test {}", "word ".repeat(200)));
        assert_eq!(long["cut"], true);
        assert_eq!(long["choices"], json!(["once", "deny"]));
        let marks = of("pnpm \u{202e}test");
        assert_eq!(marks["subject"], "pnpm test (1 character left out)");
        assert_eq!(marks["choices"], json!(["once", "deny"]));
    }

    #[test]
    fn what_waits_is_listed_with_its_choices_the_oldest_first() {
        let asks = [
            ask(json!({})),
            ask(
                json!({"ask_id": "01JASK2", "run_id": "r2", "kind": "domain", "can_always": false,
                "subject": "live.fernway.example", "asked_at": "2026-12-18T14:57:00Z"}),
            ),
            ask(
                json!({"ask_id": "01JASK3", "run_id": "r3", "device_id": "dev_oak", "machine_name": "Studio",
                "asked_at": "2026-12-18T14:59:00Z"}),
            ),
            ask(
                json!({"ask_id": "01JOVER", "run_id": "r2", "answer": "once",
                "asked_at": "2026-12-18T14:50:00Z"}),
            ),
            ask(json!({"ask_id": "01JLEARNED", "learned": true})),
        ];
        let run = |id: &str, mine: bool, live: Value| -> RunRow {
            let v = json!({"run_id": id, "status": "needs_input", "ticket": "FERN-9",
                "repo": "fernway/shop", "mine": mine, "live": live,
                "questions": [{"id": "q1", "question": "Which stores?\u{1b}[2J",
                    "why": "Each has its own page.", "suggestions": ["Every store"]}]});
            serde_json::from_value(v).unwrap()
        };
        let live = json!({"working": false, "needs_you": true, "now": "Asks you",
            "now_since": "2026-12-18T09:00:00Z", "can": ["answer"]});
        let runs = [
            run("r9", true, live),
            run("r8", false, Value::Null),
            run("r7", true, Value::Null),
        ];
        let v = all(&asks, &runs, &rows("asking"), HERE, AT);
        let ids: Vec<&str> = v.iter().map(|x| x["run_id"].as_str().unwrap()).collect();
        assert_eq!(ids, ["r9", "r2", "r1", "r3", "r7"]);
        assert_eq!(
            v[0],
            json!({"run_id": "r9", "id": "q1", "kind": "question", "text": "Which stores?",
                "why": "Each has its own page.", "choices": ["Every store"], "ticket": "FERN-9",
                "repo": "fernway/shop", "since": "2026-12-18T09:00:00Z"})
        );
        // Since when isn't known: it isn't there.
        assert!(v[4].get("since").is_none());
        assert_eq!(v[1]["what"], "host");
        assert_eq!(v[1]["choices"], json!(["once", "deny"]));
        assert_eq!(
            v[2],
            json!({"run_id": "r1", "id": "01JASK1", "kind": "permission", "what": "command",
                "text": "Claude wants to run `pnpm test:e2e`", "subject": "pnpm test:e2e",
                "place": "here", "choices": ["once", "always", "deny"], "ticket": "FERN-12",
                "repo": "fernway/shop", "since": "2026-12-18T14:58:00Z",
                "until": "2026-12-18T15:08:00Z"})
        );
        // Asked on another machine: it is answered there.
        assert_eq!(v[3]["place"], "Studio");
        assert_eq!(v[3]["choices"], json!([]));
    }
}
