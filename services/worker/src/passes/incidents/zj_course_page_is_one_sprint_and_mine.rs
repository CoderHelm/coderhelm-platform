//! zj. Navigator's page opened on about ninety tickets for a team whose sprint
//! holds a couple of dozen: the Jira read was every open sprint of the shared
//! projects, so other teams' sprints, the next sprint's planning and tickets
//! carried over for years came with it. A "Not known yet" box then listed
//! every key, and work that was finished (a merged pull request, a ticket
//! Done in Jira, a run that ended normally) was shown as stuck.
//!
//! Guarantee: the page is about one active sprint, the one that holds the
//! team's own work, and a project with no sprints is its in-progress columns;
//! when no ticket says which sprint it is in, that is said instead of
//! showing everything. The viewer's own tickets (assigned by a link or a
//! match, given to CoderHelm by them, with their pull request, or waiting on
//! their review) are one narrowing away. Work that is finished is never
//! stuck, and a stuck row states the fact that makes it stuck.

use std::collections::BTreeSet;

use common::course_facts::{
    Assignee, AssigneeKind, Board, ItemFacts, PrFacts, RunFacts, Stage, Viewer,
};
use common::course_scope::choose;
use common::course_stuck::detect;
use serde_json::{json, Value};

/// A Thursday, 12:00 UTC.
const NOW: i64 = 1_796_904_000;
const DAY: i64 = 86_400;

fn ticket(key: &str, sprint: Option<(u32, &str)>) -> Value {
    json!({"key": key, "sprint": sprint.map(|(id, st)| json!({"id": id, "name": format!("Sprint {id}"), "state": st}))})
}

fn set(keys: &[&str]) -> BTreeSet<String> {
    keys.iter().map(|k| k.to_string()).collect()
}

#[test]
fn a_shared_project_gives_the_page_one_sprint_not_every_open_one() {
    let mut read = Vec::new();
    for n in 0..24 {
        read.push(ticket(&format!("ACME-{n}"), Some((40, "active"))));
    }
    for n in 100..140 {
        read.push(ticket(&format!("ACME-{n}"), Some((41, "active"))));
    }
    for n in 200..226 {
        read.push(ticket(&format!("ACME-{n}"), Some((42, "future"))));
    }
    let s = choose(&read, &set(&["ACME-3", "ACME-9"]), &set(&[]), None);
    assert_eq!(s.chosen.as_deref(), Some("40"));
    assert_eq!(s.keep.len(), 24);
    assert_eq!(s.left_out, 66);
}

#[test]
fn a_read_that_cannot_tell_the_sprint_says_so_instead_of_showing_everything() {
    let read = vec![ticket("ACME-1", None), ticket("ACME-2", None)];
    let s = choose(&read, &set(&[]), &set(&[]), None);
    assert!(s.sprint_unreadable);
    assert!(s.keep.is_empty());
}

fn item(key: &str) -> ItemFacts {
    ItemFacts {
        key: key.into(),
        title: format!("{key} title"),
        stage: Stage::Building,
        jira_category: "indeterminate".into(),
        jira_status: "In progress".into(),
        assignee: Assignee {
            kind: AssigneeKind::Coderhelm,
            name: "CoderHelm".into(),
            ..Default::default()
        },
        ..Default::default()
    }
}

fn world(items: Vec<ItemFacts>) -> Board {
    Board {
        team: "t".into(),
        viewer: Some(Viewer {
            login: "sam".into(),
            jira_account: Some("acct-sam".into()),
        }),
        items,
        ..Default::default()
    }
}

#[test]
fn finished_work_is_not_stuck_and_a_stuck_row_says_the_fact() {
    // Done in Jira with a run that still says it waits for an answer.
    let mut done = item("ACME-1");
    done.jira_category = "done".into();
    done.run = Some(RunFacts {
        id: "r1".into(),
        state: "needs_input".into(),
        started_at: NOW - 4 * DAY,
        last_event_at: NOW - 4 * DAY,
        waiting_since: NOW - 4 * DAY,
        ..Default::default()
    });
    // A failed run whose pull request merged.
    let mut merged = item("ACME-2");
    merged.run = Some(RunFacts {
        id: "r2".into(),
        state: "failed".into(),
        started_at: NOW - 3 * DAY,
        last_event_at: NOW - 3 * DAY,
        ..Default::default()
    });
    merged.prs = vec![PrFacts {
        repo: "acme/api".into(),
        number: 7,
        state: "merged".into(),
        ..Default::default()
    }];
    // A pull request a reviewer already commented on.
    let mut reviewed = item("ACME-3");
    reviewed.stage = Stage::InReview;
    reviewed.prs = vec![PrFacts {
        repo: "acme/api".into(),
        number: 8,
        state: "open".into(),
        ready_at: NOW - 3 * DAY,
        reviewed_at: NOW - DAY,
        checks: "green".into(),
        ..Default::default()
    }];
    // One that really waits.
    let mut waiting = item("ACME-4");
    waiting.stage = Stage::InReview;
    waiting.prs = vec![PrFacts {
        repo: "acme/api".into(),
        number: 9,
        state: "open".into(),
        ready_at: NOW - 3 * DAY,
        checks: "green".into(),
        ..Default::default()
    }];
    let s = detect(&world(vec![done, merged, reviewed, waiting]), NOW);
    let keys: Vec<&str> = s.iter().map(|s| s.key.as_str()).collect();
    assert_eq!(keys, vec!["ACME-4"]);
    assert!(
        s[0].reason.contains("acme/api#9 has waited")
            && s[0].reason.contains("for a review since it was opened"),
        "{}",
        s[0].reason
    );
}
