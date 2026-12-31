//! What a program asks of a run, with `--json`: each goes the way the key
//! goes, and says what came of it.

use super::*;

struct Ran {
    code: Option<i32>,
    v: Value,
    err: String,
}

fn program(m: &Machine, args: &[&str]) -> Ran {
    let mut c = m.command(args, &[]);
    let o = c.stdin(Stdio::null()).output().unwrap();
    Ran {
        code: o.status.code(),
        v: serde_json::from_slice(&o.stdout).unwrap_or(Value::Null),
        err: String::from_utf8_lossy(&o.stderr).into_owned(),
    }
}

fn sent(seen: &Seen, end: &str) -> Vec<String> {
    let s = seen.lock().unwrap();
    let to = s.iter().filter(|(p, _)| p.ends_with(end));
    to.map(|(_, b)| b.clone()).collect()
}

/// `m` talks to a CoderHelm with these `answers` from now on.
fn moves_to(m: &Machine, answers: Vec<(&'static str, Value)>) -> Seen {
    let (url, seen) = serve(answers);
    let p = m.home.join(".coderhelm/config.json");
    let mut c: Value = serde_json::from_slice(&std::fs::read(&p).unwrap()).unwrap();
    c["server"] = url.into();
    std::fs::write(&p, c.to_string()).unwrap();
    seen
}

#[test]
fn a_program_lists_what_waits_and_answers_a_permission() {
    let (m, seen) = afternoon("j-allow");
    let r = program(&m, &["asks", "--json"]);
    assert_eq!(r.code, Some(0), "{}", r.err);
    let mut waits = r.v["asks"].as_array().unwrap().iter();
    let a = waits.find(|a| a["id"] == "a1").unwrap();
    assert_eq!(
        (&a["kind"], &a["run_id"]),
        (&json!("permission"), &json!("r2"))
    );
    assert_eq!(a["choices"], json!(["once", "always", "deny"]));
    let r = program(&m, &["allow", "a1", "once", "--json"]);
    assert_eq!(r.code, Some(0), "{}", r.err);
    assert_eq!(r.v["status"], "once");
    assert_eq!((&r.v["run_id"], &r.v["id"]), (&json!("r2"), &json!("a1")));
    assert_eq!(sent(&seen, "/r2/asks/a1/answer"), [r#"{"answer":"once"}"#]);
    for (args, code) in [
        (vec!["allow", "a2", "once", "--json"], 4),
        (vec!["allow", "a1", "maybe", "--json"], 2),
        (vec!["allow", "--json"], 2),
        (vec!["asks", "--jsn"], 2),
    ] {
        let r = program(&m, &args);
        assert_eq!(r.code, Some(code), "{args:?} {}", r.err);
        assert!(r.v.is_null() && !r.err.is_empty(), "{args:?}");
    }
    assert_eq!(sent(&seen, "/answer").len(), 1);
}

/// It was answered while the program thought about it, and the run asks
/// something else now: the late yes goes nowhere.
#[test]
fn a_late_yes_says_what_became_of_the_question() {
    let one = asks()["asks"][0].clone();
    let old = with(one.clone(), json!({"answer": "deny"}));
    let new = with(one, json!({"ask_id": "a2"}));
    let (m, _) = afternoon("j-late");
    let seen = moves_to(&m, vec![("/api/runner/asks", json!({"asks": [new, old]}))]);
    let r = program(&m, &["allow", "a1", "once", "--json"]);
    assert_eq!(r.code, Some(5), "{}", r.err);
    assert!(r.err.contains("answered already: denied"), "{}", r.err);
    assert!(sent(&seen, "/answer").is_empty());
    assert_eq!(sent(&seen, "/api/runner/asks?id=a1").len(), 1);
}

#[test]
fn a_program_interrupts_goes_on_retries_and_cancels() {
    let (m, seen) = afternoon("j-acts");
    let asks = |args: &[&str], code: i32| {
        let r = program(&m, args);
        assert_eq!(r.code, Some(code), "{args:?} {}", r.err);
        assert_eq!(r.err.is_empty(), code == 0, "{args:?} {}", r.err);
        r.v
    };
    let went = |v: &Value, status: &str, run: &str| {
        assert_eq!(
            (&v["status"], &v["run_id"]),
            (&json!(status), &json!(run)),
            "{v}"
        );
    };
    // The round of r1 hears it a moment later.
    std::thread::scope(|s| {
        s.spawn(|| {
            let orders = m.state().join("orders/r1");
            let there = || std::fs::read_dir(&orders).is_ok_and(|mut d| d.next().is_some());
            let from = Instant::now();
            while !there() && from.elapsed() < Duration::from_secs(20) {
                std::thread::sleep(Duration::from_millis(20));
            }
            interrupted(&m);
        });
        went(
            &asks(&["interrupt", "r1", "--json"], 0),
            "interrupted",
            "r1",
        );
    });
    // Nothing is stopped twice.
    let v = asks(&["interrupt", "r1", "--json"], 5);
    assert!(v.get("status").is_none() && v["done"] == false, "{v}");
    went(&asks(&["continue", "r1", "--json"], 0), "continuing", "r1");
    // One that asks a permission doesn't go on past it.
    asks(&["continue", "r2", "--json"], 5);
    went(&asks(&["continue", "r3", "--json"], 0), "starting", "r3");
    went(&asks(&["retry", "r8", "--json"], 0), "retrying", "r8");
    asks(&["cancel", "r1", "--json"], 2);
    assert!(sent(&seen, "/cancel").is_empty());
    let v = asks(&["cancel", "r1", "--yes", "--json"], 0);
    went(&v, "cancelled", "r1");
    asks(&["cancel", "FERN-999", "--yes", "--json"], 4);
    asks(&["retry", "FERN-999", "--json"], 4);
    assert_eq!(sent(&seen, "/cancel").len(), 1);
}

/// Nothing is picked for the person, and nothing goes out for a run that
/// isn't there or is over.
#[test]
fn a_program_names_the_run_when_a_ticket_has_several() {
    let (m, _) = afternoon("j-which");
    let of = |id: &str, ticket: &str, status: &str| {
        json!({"run_id": id, "status": status, "mine": true, "ticket": ticket, "repo": "fernway/shop",
            "can_retry": status == "failed"})
    };
    let runs = json!({"runs": [
        of("c1", "FERN-150", "running"), of("c2", "FERN-150", "running"),
        of("c3", "FERN-151", "failed"), of("c4", "FERN-151", "failed"),
        of("c5", "FERN-152", "failed"), of("c6", "FERN-152", "completed"),
        of("c7", "FERN-153", "running"), of("c8", "FERN-153", "completed"),
        of("r3", "FERN-133", "cancelled"),
    ]});
    let seen = moves_to(
        &m,
        vec![
            ("/api/runner/team-runs", runs),
            ("/api/runner/runs/c7/cancel", json!({"status": "cancelled"})),
            ("/api/runner/runs/c6/retry", json!({"status": "retrying"})),
        ],
    );
    let old = "01JAAAAAAAAAAAAAAAAAAAAAAA";
    for (args, code, words) in [
        (vec!["cancel", "FERN-150", "--yes", "--json"], 2, "c1"),
        (vec!["retry", "fern-151", "--json"], 2, "c3"),
        (vec!["cancel", old, "--yes", "--json"], 4, "No run"),
        (vec!["retry", old, "--json"], 4, "No run"),
    ] {
        let r = program(&m, &args);
        assert_eq!(r.code, Some(code), "{args:?} {}", r.err);
        assert!(r.v.is_null() && r.err.contains(words), "{args:?} {}", r.err);
    }
    assert!(sent(&seen, "/cancel").is_empty() && sent(&seen, "/retry").is_empty());
    // One of them works, so the ticket means that one.
    let r = program(&m, &["cancel", "FERN-153", "--yes", "--json"]);
    assert_eq!(
        (r.code, &r.v["run_id"]),
        (Some(0), &json!("c7")),
        "{}",
        r.err
    );
    // The newest one is over in a good way: an older one isn't tried instead.
    let r = program(&m, &["retry", "FERN-152", "--json"]);
    assert_eq!(
        (r.code, &r.v["run_id"]),
        (Some(0), &json!("c6")),
        "{}",
        r.err
    );
    // This machine learns that the run it kept a yes for is over.
    let r = program(&m, &["runs", "--json"]);
    assert_eq!(r.code, Some(0), "{}", r.err);
    for args in [vec!["continue", "r3", "--json"], vec!["continue", "r3"]] {
        let r = program(&m, &args);
        assert_eq!(r.code, Some(5), "{args:?} {}", r.err);
        assert!(r.err.contains("any more"), "{args:?} {}", r.err);
    }
}
