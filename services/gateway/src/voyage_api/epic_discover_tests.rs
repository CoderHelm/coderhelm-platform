//! The team's Jira epics in Voyages, through the gateway: the setting and
//! the last read off the team's Jira record, when the worker is asked,
//! the list's line for a voyage synced with an epic, Jira's "created"
//! event against the stand-in Jira app, and Start on a voyage brought in.

use std::collections::HashMap;
use std::sync::Arc;

use aws_sdk_dynamodb::types::AttributeValue;
use common::voyage::{ItemState, Voyage, VoyageState};
use common::voyage_sync::epic_discover::{EpicDiscovery, Setup};
use common::voyage_sync::jira::fake::{client, FakeJira};
use common::voyage_sync::store::MemStore;
use serde_json::json;

use super::*;
use crate::voyage_api::tickets::Ctx;

const TEAM: &str = "TEAM#acme";

fn item(pairs: &[(&str, AttributeValue)]) -> HashMap<String, AttributeValue> {
    pairs
        .iter()
        .map(|(k, v)| (k.to_string(), v.clone()))
        .collect()
}

fn s(v: &str) -> AttributeValue {
    AttributeValue::S(v.into())
}

#[test]
fn the_setting_is_on_unless_turned_off_and_the_last_read_is_kept() {
    let i = item(&[
        ("create_ticket_url", s("https://x.example/create")),
        ("forge_secret", s("s3cret")),
        ("default_project", s("ACME")),
        ("epics_state", s("ready")),
        ("epics_read_at", s("2026-12-16T14:05:00Z")),
        ("epics_found", AttributeValue::N("4".into())),
    ]);
    let t = team_epics(Some(&i));
    assert!(t.on && t.app);
    assert_eq!(t.default_project, "ACME");
    assert_eq!((t.last.state.as_str(), t.last.found), ("ready", 4), "{t:?}");
    let mut off = i.clone();
    off.insert("epics_to_voyages".into(), AttributeValue::Bool(false));
    assert!(!team_epics(Some(&off)).on);
    let mut no_app = i.clone();
    no_app.remove("forge_secret");
    assert!(!team_epics(Some(&no_app)).app);
    assert_eq!(team_epics(None), TeamEpics::default(), "Jira not connected");
}

#[test]
fn the_worker_is_asked_while_the_page_says_reading_and_not_twice_at_once() {
    let now = chrono::DateTime::parse_from_rfc3339("2026-12-16T14:05:00Z")
        .unwrap()
        .with_timezone(&chrono::Utc);
    let reading = EpicDiscovery {
        state: "reading".into(),
        ..EpicDiscovery::default()
    };
    assert!(should_ask(&reading, "", now), "never asked");
    assert!(
        !should_ask(&reading, "2026-12-16T14:04:30Z", now),
        "asked a moment ago"
    );
    assert!(should_ask(&reading, "2026-12-16T14:02:00Z", now));
    let ready = EpicDiscovery {
        state: "ready".into(),
        ..EpicDiscovery::default()
    };
    assert!(!should_ask(&ready, "", now));
}

fn fake() -> Arc<FakeJira> {
    let f = Arc::new(FakeJira::acme());
    {
        let mut s = f.0.lock().unwrap();
        s.put(
            json!({ "key": "ACME-511", "summary": "Saved addresses at checkout", "status": "To Do",
            "category": "new", "issue_type": "Epic", "hierarchy": 1 }),
        );
        for (n, title) in ["Saved addresses API", "Preselect the default address"]
            .iter()
            .enumerate()
        {
            s.put(json!({ "key": format!("ACME-{}", 512 + n), "summary": title, "description": format!("{title}."),
                "status": "To Do", "category": "new", "issue_type": "Story", "hierarchy": 0, "parent": "ACME-511",
                "rank": format!("0|i{n:04}:"), "assignee": null, "points": null, "blocked_by": [] }));
        }
    }
    f
}

fn ctx(mem: Arc<MemStore>, jira: Arc<FakeJira>) -> Ctx {
    Ctx {
        team: TEAM.into(),
        user: "coderhelm".into(),
        user_name: "CoderHelm".into(),
        rows: mem.clone(),
        sync: mem,
        jira: Some(client(jira)),
        jira_off: String::new(),
        jira_account: None,
        github: None,
        github_off: String::new(),
        github_login: None,
        trigger_label: "coderhelm".into(),
        now: chrono::Utc::now(),
    }
}

fn created(key: &str) -> serde_json::Value {
    json!({ "webhookEvent": "avi:jira:created:issue", "issue": { "key": key, "fields": {
        "summary": "Saved addresses at checkout", "issuetype": { "name": "Epic", "hierarchyLevel": 1, "subtask": false },
        "status": { "name": "To Do", "statusCategory": { "key": "new" } }, "project": { "key": "ACME" } } },
        "user": { "displayName": "Sam Lee" } })
}

#[tokio::test]
async fn a_created_epic_becomes_a_voyage_that_lists_with_its_epic_and_starts_on_a_press() {
    let mem = Arc::new(MemStore::default());
    let c = ctx(mem.clone(), fake());
    let setup = Setup {
        on: true,
        projects: vec!["ACME".into()],
        ..Setup::default()
    };
    let id = on_created_with(&c, &setup, &created("ACME-511"))
        .await
        .expect("a voyage");
    let v = mem.voyage(TEAM, &id).unwrap();
    assert_eq!(v.state, VoyageState::Breakdown);
    assert_eq!(v.items.len(), 2);

    // The list: the epic's key, status, children and "Synced with Jira".
    let line = super::super::summary(&v).epic.unwrap();
    assert_eq!(line.key, "ACME-511");
    assert_eq!(line.url, "https://acme.atlassian.net/browse/ACME-511");
    assert_eq!(line.status, "To Do");
    assert_eq!(line.children, 2);
    assert_eq!(line.sync, "in_sync");
    assert!(line.from_jira);
    assert!(!line.last_synced_at.is_empty());
    assert_eq!(super::super::tab_of(v.state), "planning");
    assert_eq!(super::super::summary(&v).forecast_text, "No forecast yet");

    // Nothing ran; Start makes it run.
    assert!(v.items.iter().all(|i| i.state == ItemState::Waiting));
    let mut started = v.clone();
    let a = common::voyage_run::replan::start(&mut started, "", "2026-12-16T15:00:00Z").unwrap();
    assert_eq!(started.state, VoyageState::Running);
    assert_eq!(started.started_at, "2026-12-16T15:00:00Z");
    assert_eq!(a.effects, vec![common::voyage_run::replan::Effect::Advance]);
    assert_eq!(a.event.unwrap().2, "2 items run in order.");
    // Starting again is a no-op; a finished voyage can't be started.
    assert_eq!(
        common::voyage_run::replan::start(&mut started, "", "x").unwrap(),
        Default::default()
    );
    let mut done = v.clone();
    done.state = VoyageState::Done;
    assert!(common::voyage_run::replan::start(&mut done, "", "x").is_err());
    let mut empty = v.clone();
    empty.items.clear();
    assert!(common::voyage_run::replan::start(&mut empty, "", "x").is_err());

    // The same event again makes nothing; the setting off makes nothing.
    assert_eq!(
        on_created_with(&c, &setup, &created("ACME-511")).await,
        None
    );
    let off = Setup { on: false, ..setup };
    assert_eq!(on_created_with(&c, &off, &created("ACME-600")).await, None);
    assert_eq!(mem.voyages.lock().unwrap().len(), 1);
}

#[test]
fn a_voyage_a_person_synced_lists_its_epic_without_the_brought_in_mark() {
    let mut v: Voyage = serde_json::from_value(json!({
        "id": "v1", "title": "Saved addresses", "state": "running", "owner": "USER#dana", "owner_name": "Dana Ortiz",
        "settings": {}, "created_at": "2026-12-07T14:02:11Z",
    }))
    .unwrap();
    assert!(super::super::summary(&v).epic.is_none());
    v.settings.tracker.jira = true;
    v.settings.tracker.jira_epic = Some("ACME-511".into());
    v.sync.status = "failing".into();
    let line = super::super::epic_line(&v).unwrap();
    assert!(!line.from_jira);
    assert_eq!(line.sync, "failing");
}
