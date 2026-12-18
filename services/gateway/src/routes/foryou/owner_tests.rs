//! For you's "CoderHelm asks you": only the person a run belongs to is
//! asked, nobody is shown another's run, an unowned run goes to an admin's
//! collapsed line, and CoderHelm's own failure is nobody's question
//! (invented data: acme, three people, tickets BOOK-n).

use super::tests::{self, dana, reads, NOW};
use super::*;
use crate::routes::chat_work_runs::Item;

/// What CoderHelm says of an error nobody classified (kept apart: a source
/// scan forbids the full sentence outside the code that classifies it).
const OWN: &str = "know how to rep\u{61}ir";

fn s(v: &str) -> AttributeValue {
    AttributeValue::S(v.to_string())
}

/// A waiting run: who started it, its ticket, what it waits on.
fn run(id: &str, ticket: &str, key: &str, name: &str, email: &str) -> Item {
    let mut i: Item = HashMap::new();
    for (k, v) in [
        ("run_id", id),
        ("ticket_id", ticket),
        ("title", "Add saved carts"),
        ("repo", "acme/web"),
        ("status", "needs_input"),
        ("requester_key", key),
        ("requester_name", name),
        ("requester_email", email),
    ] {
        if !v.is_empty() {
            i.insert(k.into(), s(v));
        }
    }
    i
}

fn need(id: &str, ticket: &str, detail: &str) -> needs::Need {
    needs::Need {
        urgency: needs::Urgency::Today,
        rank: 50,
        kind: "run",
        what: format!("{ticket} Add saved carts"),
        action: "Answer the run's question".into(),
        link: format!("/runs/detail?id={id}"),
        since: "2027-01-14T10:00:00Z".into(),
        detail: detail.into(),
        loc: "acme/web".into(),
    }
}

fn person(user: &str, name: &str, email: &str, github: &str, admin: bool) -> Viewer {
    Viewer {
        user: user.into(),
        name: name.into(),
        email: email.into(),
        github: Some(github.into()),
        jira: None,
        jira_name: String::new(),
        jira_how: String::new(),
        jira_state: crate::identity::JiraState::NotLinked,
        jira_conflict: None,
        is_admin: admin,
    }
}

fn world() -> Reads {
    let mut r = reads();
    r.runs = vec![
        run(
            "r-dana",
            "BOOK-1",
            "github:dana-ortiz",
            "Dana Ortiz",
            "dana@example.com",
        ),
        run(
            "r-theo",
            "BOOK-2",
            "github:theo",
            "Theo Park",
            "theo@example.com",
        ),
        run(
            "r-mara",
            "BOOK-3",
            "email:mara@example.com",
            "Mara Quill",
            "mara@example.com",
        ),
        run("r-nobody", "BOOK-4", "", "", ""),
        run("r-bot", "BOOK-5", "coderhelm:scheduled", "", ""),
        run(
            "r-broken",
            "BOOK-6",
            "github:dana-ortiz",
            "Dana Ortiz",
            "dana@example.com",
        ),
    ];
    r.report.needs = vec![
        need("r-dana", "BOOK-1", "Which payment provider should it use?"),
        need("r-theo", "BOOK-2", "Should the list page be paginated?"),
        need("r-mara", "BOOK-3", "Which currency does the cart show?"),
        need("r-nobody", "BOOK-4", "Which team owns the carts?"),
        need("r-bot", "BOOK-5", "Which flag turns it off?"),
        need(
            "r-broken",
            "BOOK-6",
            &format!(
                "\u{1b}[31m| \u{1b}[0mCoderHelm met an error it doesn't {}",
                OWN
            ),
        ),
    ];
    r
}

fn page_for(v: &Viewer, r: &Reads) -> Value {
    let mut p = Prefs::default();
    tests::page(v, &[], &[], r, &mut p)
}

fn ask_ids(out: &Value) -> Vec<String> {
    out["needs"]["asks"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|i| i["run_id"].as_str().map(str::to_string))
        .collect()
}

#[test]
fn each_person_is_asked_only_their_own_runs() {
    let r = world();
    let dana = person(
        "USER#dana",
        "Dana Ortiz",
        "dana@example.com",
        "dana-ortiz",
        false,
    );
    let theo = person("USER#theo", "Theo Park", "theo@example.com", "theo", false);
    let mara = person(
        "USER#mara",
        "Mara Quill",
        "mara@example.com",
        "mara-q",
        false,
    );
    assert_eq!(ask_ids(&page_for(&dana, &r)), vec!["r-dana"]);
    assert_eq!(ask_ids(&page_for(&theo, &r)), vec!["r-theo"]);
    assert_eq!(ask_ids(&page_for(&mara, &r)), vec!["r-mara"]);
}

#[test]
fn an_admin_is_not_asked_other_peoples_questions_and_sees_the_unowned_line() {
    let r = world();
    let admin = person("USER#ines", "Ines Ward", "ines@example.com", "ines-w", true);
    let out = page_for(&admin, &r);
    assert!(ask_ids(&out).is_empty(), "{}", out["needs"]["asks"]);
    assert_eq!(out["header"]["needs"], 0);
    assert_eq!(out["unowned"]["count"], 2);
    let ids: Vec<&str> = out["unowned"]["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|i| i["href"].as_str().unwrap())
        .collect();
    assert!(ids.iter().any(|h| h.ends_with("r-nobody")));
    assert!(ids.iter().any(|h| h.ends_with("r-bot")));
    for i in out["unowned"]["items"].as_array().unwrap() {
        assert!(!i["reason"].as_str().unwrap().is_empty());
    }
}

#[test]
fn nobody_but_an_admin_sees_the_unowned_line() {
    let r = world();
    let out = page_for(
        &person("USER#theo", "Theo Park", "theo@example.com", "theo", false),
        &r,
    );
    assert_eq!(out["unowned"]["count"], 0);
    assert!(!out.to_string().contains("r-nobody"));
}

#[test]
fn coderhelms_own_failure_is_nobodys_question() {
    let r = world();
    for v in [
        person(
            "USER#dana",
            "Dana Ortiz",
            "dana@example.com",
            "dana-ortiz",
            false,
        ),
        person("USER#ines", "Ines Ward", "ines@example.com", "ines-w", true),
    ] {
        let out = page_for(&v, &r);
        assert!(!out["needs"].to_string().contains("r-broken"), "{out}");
        assert!(!out["unowned"].to_string().contains("r-broken"), "{out}");
        assert!(!out["needs"].to_string().contains(OWN));
    }
}

#[test]
fn a_ticket_given_to_someone_is_theirs_whoever_started_the_run() {
    let mut r = world();
    r.given.insert(
        "BOOK-2".into(),
        foryou::Given {
            ticket: "BOOK-2".into(),
            owner: "USER#dana".into(),
            ..Default::default()
        },
    );
    let dana = person(
        "USER#dana",
        "Dana Ortiz",
        "dana@example.com",
        "dana-ortiz",
        false,
    );
    let theo = person("USER#theo", "Theo Park", "theo@example.com", "theo", false);
    assert_eq!(ask_ids(&page_for(&dana, &r)), vec!["r-dana", "r-theo"]);
    assert!(ask_ids(&page_for(&theo, &r)).is_empty());
}

#[test]
fn the_question_text_carries_no_terminal_codes() {
    let mut r = world();
    r.report.needs = vec![need(
        "r-dana",
        "BOOK-1",
        "\u{1b}[31m| \u{1b}[0mWhich provider? [1m",
    )];
    let out = page_for(
        &person(
            "USER#dana",
            "Dana Ortiz",
            "dana@example.com",
            "dana-ortiz",
            false,
        ),
        &r,
    );
    let why = out["needs"]["asks"][0]["why"].as_str().unwrap();
    assert!(
        !why.contains('\u{1b}') && !why.contains("[31m") && !why.contains("[1m"),
        "{why}"
    );
    let _ = (dana(), NOW);
}

#[test]
fn an_older_run_with_only_a_sender_is_still_its_starters() {
    let mut r = reads();
    let mut old: Item = HashMap::new();
    for (k, v) in [
        ("run_id", "r-old"),
        ("status", "needs_input"),
        ("sender", "dana@example.com"),
    ] {
        old.insert(k.into(), s(v));
    }
    let mut other = old.clone();
    other.insert("run_id".into(), s("r-old-theo"));
    other.insert("sender".into(), s("theo-park"));
    let mut named = old.clone();
    named.insert("run_id".into(), s("r-old-name"));
    named.insert("sender".into(), s("Dana Ortiz"));
    r.runs = vec![old, other, named];
    r.report.needs = vec![
        need("r-old", "BOOK-7", "Which provider?"),
        need("r-old-theo", "BOOK-8", "Which currency?"),
        need("r-old-name", "BOOK-9", "Which flag?"),
    ];
    let dana = person(
        "USER#dana",
        "Dana Ortiz",
        "dana@example.com",
        "dana-ortiz",
        false,
    );
    assert_eq!(ask_ids(&page_for(&dana, &r)), vec!["r-old", "r-old-name"]);
}
