//! Bringing Jira epics into Voyages: the decisions (pure), then whole
//! rounds against the in-memory stores and the stand-in Jira app.

use std::sync::Arc;

use serde_json::json;

use super::*;
use crate::voyage::{ItemState, Tracker};
use crate::voyage_sync::epic_run::Ports;
use crate::voyage_sync::jira::fake::{client, FakeJira};
use crate::voyage_sync::jira::ForgeJira;
use crate::voyage_sync::store::{MemStore, SyncRows};

const TEAM: &str = "TEAM#acme";

fn at(t: &str) -> chrono::DateTime<chrono::Utc> {
    chrono::DateTime::parse_from_rfc3339(t)
        .unwrap()
        .with_timezone(&chrono::Utc)
}

fn epic(key: &str, summary: &str) -> OpenEpic {
    OpenEpic {
        key: key.into(),
        summary: summary.into(),
        status: "To Do".into(),
        category: "new".into(),
        project: key.split('-').next().unwrap().into(),
    }
}

fn voyage(id: &str) -> Voyage {
    let mut v = crate::voyage_sync::plan::tests::voyage(vec![], Tracker::default());
    v.id = id.into();
    v
}

// ── Decisions ───────────────────────────────────────────────────────────────

#[test]
fn the_apps_answer_and_a_created_event_are_read() {
    let e = open_epic_of(
        &json!({ "key": "acme-12", "summary": " Saved addresses ", "status": "In Progress",
        "category": "indeterminate", "project": "acme" }),
    )
    .unwrap();
    assert_eq!(e.key, "ACME-12");
    assert_eq!(e.summary, "Saved addresses");
    assert_eq!(e.project, "ACME");
    assert!(open_epic_of(&json!({ "key": "not a key" })).is_none());

    let created = |level: Value, cat: &str, event: &str| {
        json!({ "webhookEvent": event, "issue": { "key": "OPS-7", "fields": {
            "summary": "Billing exports", "issuetype": { "name": "Epic", "hierarchyLevel": level },
            "status": { "name": "To Do", "statusCategory": { "key": cat } }, "project": { "key": "OPS" } } } })
    };
    let e = created_epic(&created(json!(1), "new", "avi:jira:created:issue")).unwrap();
    assert_eq!(
        (e.key.as_str(), e.project.as_str(), e.summary.as_str()),
        ("OPS-7", "OPS", "Billing exports")
    );
    assert!(
        created_epic(&created(json!(0), "new", "avi:jira:created:issue")).is_none(),
        "a story"
    );
    assert!(
        created_epic(&created(json!(1), "done", "avi:jira:created:issue")).is_none(),
        "made closed"
    );
    assert!(
        created_epic(&created(json!(1), "new", "avi:jira:updated:issue")).is_none(),
        "an update"
    );
    assert!(
        created_epic(&created(json!(1), "new", "jira:comment_created")).is_none(),
        "a comment"
    );
    // An older app sends the type's name only.
    let mut old = created(json!(null), "new", "avi:jira:created:issue");
    old["issue"]["fields"]["issuetype"] = json!({ "name": "Epic" });
    assert!(created_epic(&old).is_some());
}

#[test]
fn the_projects_in_use_are_the_turned_on_ones_the_default_and_the_voyages() {
    let mut linked = voyage("v1");
    linked.settings.tracker.jira = true;
    linked.settings.tracker.jira_epic = Some("WEB-3".into());
    let mut made = voyage("v2");
    made.settings.tracker.jira = true;
    made.settings.tracker.jira_project = Some("api".into());
    let mut not_jira = voyage("v3");
    not_jira.settings.tracker.jira_project = Some("OLD".into());
    let rows = vec![("ACME".to_string(), true), ("OFF".to_string(), false)];
    assert_eq!(
        projects_in_use(&rows, "acme", &[linked, made, not_jira]),
        vec!["ACME".to_string(), "API".into(), "WEB".into()]
    );
    assert!(projects_in_use(&[], "", &[]).is_empty());
    assert!(projects_in_use(&[("bad key".into(), true)], "", &[]).is_empty());
}

#[test]
fn an_epic_gets_one_voyage_ever() {
    let mut synced = voyage("v1");
    synced.settings.tracker.jira_epic = Some("ACME-1".into());
    let mut unlinked = voyage("v2");
    unlinked.from_jira_epic = "ACME-2".into();
    let mut archived = voyage("v3");
    archived.state = VoyageState::Archived;
    archived.settings.tracker.jira_epic = Some("ACME-3".into());
    let all = vec![synced, unlinked, archived];
    assert!(has_voyage(&all, "acme-1"));
    assert!(
        has_voyage(&all, "ACME-2"),
        "unlinked by a person: not brought back"
    );
    assert!(has_voyage(&all, "ACME-3"), "archived: not brought back");
    assert!(!has_voyage(&all, "ACME-4"));

    let mut done = epic("ACME-6", "Closed already");
    done.category = "done".into();
    let open = vec![
        epic("ACME-1", "Has one"),
        epic("ACME-4", "New"),
        epic("ACME-4", "Listed twice"),
        epic("ACME-5", "Also new"),
        done,
        epic("ACME-7", "Third new"),
    ];
    let (now, more) = to_make(&open, &all, 2);
    assert_eq!(
        now.iter().map(|e| e.key.as_str()).collect::<Vec<_>>(),
        vec!["ACME-4", "ACME-5"]
    );
    assert_eq!(more, 1, "ACME-7 waits for the next round");
    assert_eq!(claim_key("acme-4"), "_epics#ACME-4#jira");
}

#[test]
fn the_voyage_of_an_epic_waits_for_a_person_and_is_synced_from_birth() {
    let v = new_voyage(
        &epic("ACME-4", "Saved addresses at checkout"),
        "v9",
        "https://acme.atlassian.net/",
        "2026-12-16T14:05:00Z",
    );
    assert_eq!(v.state, VoyageState::Breakdown);
    assert_eq!(v.title, "Saved addresses at checkout");
    assert_eq!(v.from_jira_epic, "ACME-4");
    assert!(v.settings.tracker.jira);
    assert_eq!(v.settings.tracker.jira_epic.as_deref(), Some("ACME-4"));
    assert_eq!(v.settings.tracker.jira_project.as_deref(), Some("ACME"));
    assert_eq!(
        v.sync.parent_url,
        "https://acme.atlassian.net/browse/ACME-4"
    );
    assert_eq!(v.sync.mode, "two_way");
    assert_eq!(v.milestones.len(), 1);
    assert!(v.owner.is_empty(), "nobody's until someone starts it");
    assert!(new_voyage(&epic("ACME-5", "  "), "v8", "", "").title == "ACME-5");
}

#[test]
fn the_page_says_reading_ready_failing_off_or_nothing() {
    let p = vec!["ACME".to_string()];
    let never = Stored::default();
    assert_eq!(discovery(true, false, &p, &never).state, "none");
    assert_eq!(discovery(false, true, &p, &never).state, "off");
    let d = discovery(true, true, &[], &never);
    assert_eq!(
        (d.state.as_str(), d.text.as_str()),
        ("no_projects", NO_PROJECTS)
    );
    let d = discovery(true, true, &p, &never);
    assert_eq!((d.state.as_str(), d.text.as_str()), ("reading", READING));
    let ready = Stored {
        state: "ready".into(),
        read_at: "2026-12-16T14:05:00Z".into(),
        found: 4,
        ..Stored::default()
    };
    let d = discovery(true, true, &p, &ready);
    assert_eq!(
        (d.state.as_str(), d.found, d.projects.clone()),
        ("ready", 4, p.clone())
    );
    let failing = Stored {
        state: "failing".into(),
        text: "Jira said: no".into(),
        ..ready.clone()
    };
    assert_eq!(discovery(true, true, &p, &failing).text, "Jira said: no");

    let now = at("2026-12-16T14:20:00Z");
    assert!(due(&never, now));
    assert!(!due(&ready, at("2026-12-16T14:10:00Z")));
    assert!(due(&ready, now));
    let more = Stored {
        state: "reading".into(),
        ..ready
    };
    assert!(due(&more, at("2026-12-16T14:06:00Z")), "more to bring in");
}

#[test]
fn a_failed_read_is_said_plainly() {
    let now = at("2026-12-16T14:05:00Z");
    let e = super::super::TrackerError::new(429, "rate limit, try again in 30 s.");
    assert_eq!(
        failed_words(&e, at("2026-12-16T14:05:40Z")),
        "Jira asked CoderHelm to slow down. Nothing was changed; the next read is after 14:06 UTC."
    );
    assert!(failed_words(
        &super::super::TrackerError::new(400, "unknown operation"),
        now
    )
    .contains("older version"));
}

// ── Rounds against the stand-in Jira app ───────────────────────────────────

fn jira_with_epics(n: usize) -> Arc<FakeJira> {
    let f = Arc::new(FakeJira::acme());
    {
        let mut s = f.0.lock().unwrap();
        for k in 1..=n {
            s.put(json!({ "key": format!("ACME-{k}"), "summary": format!("Epic number {k}"), "status": "To Do",
                "category": "new", "issue_type": "Epic", "hierarchy": 1 }));
        }
    }
    f
}

struct W {
    mem: Arc<MemStore>,
    fake: Arc<FakeJira>,
    jira: ForgeJira,
}

fn world(epics: usize) -> W {
    let mem = Arc::new(MemStore::default());
    let fake = jira_with_epics(epics);
    let jira = client(fake.clone());
    W { mem, fake, jira }
}

fn ports(w: &W) -> Ports<'_> {
    Ports {
        team: TEAM,
        rows: w.mem.as_ref(),
        sync: w.mem.as_ref(),
        jira: Some(&w.jira),
        jira_off: "No app.",
        by: "coderhelm",
        by_name: "CoderHelm",
        now: at("2026-12-16T14:05:00Z"),
    }
}

fn voyages(w: &W) -> Vec<Voyage> {
    w.mem.voyages.lock().unwrap().values().cloned().collect()
}

fn ops(w: &W, name: &str) -> usize {
    w.fake
        .0
        .lock()
        .unwrap()
        .ops
        .iter()
        .filter(|o| *o == name)
        .count()
}

fn on(projects: &[&str]) -> Setup {
    Setup {
        on: true,
        projects: projects.iter().map(|p| p.to_string()).collect(),
        ..Setup::default()
    }
}

#[tokio::test]
async fn every_page_is_read_and_voyages_are_made_a_round_at_a_time() {
    let w = world(60);
    w.fake.0.lock().unwrap().page_size = 25;
    let r = discover(&ports(&w), &["ACME".into()]).await.unwrap();
    assert_eq!(r.found, 60);
    assert_eq!(ops(&w, "epics"), 3, "every page, 25 at a time");
    assert_eq!(r.made.len(), PER_ROUND);
    assert_eq!(r.more, 60 - PER_ROUND);
    assert_eq!(r.stored("now").state, "reading");
    // Oldest first: ACME-1 is in the first round.
    assert!(r.made.iter().any(|(k, _)| k == "ACME-1"));
    // The sweep runs rounds until every epic is in.
    let s = sweep(&ports(&w), &on(&["ACME"]), 10).await.unwrap();
    assert_eq!((s.state.as_str(), s.found), ("ready", 60));
    let all = voyages(&w);
    assert_eq!(all.len(), 60);
    assert!(all.iter().all(|v| v.state == VoyageState::Breakdown));
    let mut keys: Vec<String> = all.iter().map(|v| v.from_jira_epic.clone()).collect();
    keys.sort();
    keys.dedup();
    assert_eq!(keys.len(), 60, "one voyage per epic");
}

#[tokio::test]
async fn the_voyage_shows_the_epics_issues_and_runs_nothing() {
    let w = world(1);
    {
        let mut s = w.fake.0.lock().unwrap();
        for n in 0..3 {
            s.put(json!({ "key": format!("ACME-{}", 600 + n), "summary": format!("Step {n}"),
                "description": "For signed-in shoppers.", "status": if n == 2 { "Done" } else { "To Do" },
                "category": if n == 2 { "done" } else { "new" }, "issue_type": "Story", "hierarchy": 0,
                "parent": "ACME-1", "rank": format!("0|i{n:05}:"), "blocked_by": [] }));
        }
    }
    let r = discover(&ports(&w), &["ACME".into()]).await.unwrap();
    let id = r.made[0].1.clone();
    let v = w.mem.voyage(TEAM, &id).unwrap();
    assert_eq!(v.state, VoyageState::Breakdown);
    assert_eq!(v.items.len(), 3);
    assert_eq!(
        v.items
            .iter()
            .filter(|i| i.state == ItemState::Waiting)
            .count(),
        2
    );
    assert_eq!(
        v.items
            .iter()
            .filter(|i| i.state == ItemState::Merged)
            .count(),
        1,
        "done in Jira: done here"
    );
    assert!(v.items.iter().all(|i| i.run_id.is_empty()), "nothing runs");
    assert_eq!(v.sync.children, 3);
    assert_eq!(v.sync.last_synced_at, "2026-12-16T14:05:00Z");
    let d = w.mem.decisions();
    assert!(d[0]
        .text
        .starts_with("CoderHelm brought in the Jira epic ACME-1"));
    assert!(
        d.iter().all(|x| !x.text.contains("proposed")),
        "children join directly"
    );
    // No write to Jira: bringing an epic in only reads.
    let s = w.fake.0.lock().unwrap();
    assert!(
        s.edits.is_empty() && s.comments.is_empty() && s.moves.is_empty() && s.links.is_empty()
    );
}

#[tokio::test]
async fn reading_again_makes_nothing_twice() {
    let w = world(3);
    let first = discover(&ports(&w), &["ACME".into()]).await.unwrap();
    assert_eq!(first.made.len(), 3);
    let again = discover(&ports(&w), &["ACME".into()]).await.unwrap();
    assert!(again.made.is_empty());
    assert_eq!(again.more, 0);
    assert_eq!(voyages(&w).len(), 3);
    // The event racing the sweep: the claim says it was made.
    let e = epic("ACME-2", "Epic number 2");
    assert_eq!(bring_in(&ports(&w), &e).await.unwrap(), None);
    assert_eq!(voyages(&w).len(), 3);
}

#[tokio::test]
async fn an_epic_a_person_synced_or_unlinked_or_archived_is_left_alone() {
    let w = world(4);
    let mut hand = voyage("hand");
    hand.settings.tracker.jira = true;
    hand.settings.tracker.jira_epic = Some("ACME-1".into());
    let mut unlinked = voyage("unlinked");
    unlinked.from_jira_epic = "ACME-2".into();
    let mut archived = voyage("archived");
    archived.state = VoyageState::Archived;
    archived.settings.tracker.jira = true;
    archived.settings.tracker.jira_epic = Some("ACME-3".into());
    {
        let mut m = w.mem.voyages.lock().unwrap();
        for v in [hand, unlinked, archived] {
            m.insert((TEAM.into(), v.id.clone()), v);
        }
    }
    let r = discover(&ports(&w), &["ACME".into()]).await.unwrap();
    assert_eq!(
        r.made.iter().map(|m| m.0.as_str()).collect::<Vec<_>>(),
        vec!["ACME-4"]
    );
    assert_eq!(voyages(&w).len(), 4);
}

#[tokio::test]
async fn another_attempt_in_flight_is_waited_for_and_a_stopped_one_settled() {
    let w = world(1);
    let p = ports(&w);
    let ck = claim_key("ACME-1");
    // Another attempt took the claim a moment ago: this one leaves it.
    assert_eq!(
        w.mem.claim(TEAM, &ck, p.now.timestamp() - 5).await.unwrap(),
        Claim::New
    );
    assert_eq!(
        bring_in(&p, &epic("ACME-1", "Epic number 1"))
            .await
            .unwrap(),
        None
    );
    assert!(voyages(&w).is_empty());
    // It stopped long ago without a voyage: this one takes over.
    w.mem.claims.lock().unwrap().insert(
        (TEAM.into(), ck.clone()),
        Claim::InFlight {
            since: p.now.timestamp() - 600,
        },
    );
    assert!(bring_in(&p, &epic("ACME-1", "Epic number 1"))
        .await
        .unwrap()
        .is_some());
    assert_eq!(voyages(&w).len(), 1);
    assert!(matches!(
        w.mem.claims.lock().unwrap().get(&(TEAM.to_string(), ck)),
        Some(Claim::Made { .. })
    ));
}

#[tokio::test]
async fn closed_epics_are_not_brought_in_and_one_closed_later_follows_the_sync() {
    let w = world(2);
    {
        let mut s = w.fake.0.lock().unwrap();
        s.get_mut("ACME-2").unwrap()["category"] = json!("done");
        s.get_mut("ACME-2").unwrap()["status"] = json!("Done");
    }
    let r = discover(&ports(&w), &["ACME".into()]).await.unwrap();
    assert_eq!(r.found, 1);
    assert_eq!(r.made.len(), 1);
    let id = r.made[0].1.clone();
    // ACME-1 closes in Jira: the next read of its voyage says so; the
    // voyage stays (nothing is deleted) and no second one is made.
    {
        let mut s = w.fake.0.lock().unwrap();
        s.get_mut("ACME-1").unwrap()["category"] = json!("done");
        s.get_mut("ACME-1").unwrap()["status"] = json!("Done");
    }
    let src = crate::voyage_sync::epic::Source {
        trigger: "periodic".into(),
        ..Default::default()
    };
    crate::voyage_sync::epic_run::reconcile(&ports(&w), &id, &src, false)
        .await
        .unwrap();
    let v = w.mem.voyage(TEAM, &id).unwrap();
    assert_eq!(v.sync.epic_status, "Done");
    assert_eq!(v.state, VoyageState::Breakdown);
    assert!(w
        .mem
        .decisions()
        .iter()
        .any(|d| d.text.contains("closed the epic ACME-1")));
    let again = discover(&ports(&w), &["ACME".into()]).await.unwrap();
    assert_eq!((again.found, again.made.len()), (0, 0));
    assert_eq!(voyages(&w).len(), 1);
}

#[tokio::test]
async fn a_read_that_fails_part_way_changes_nothing() {
    let w = world(30);
    {
        let mut s = w.fake.0.lock().unwrap();
        s.page_size = 10;
        s.epics_refused_from = Some(20);
    }
    let e = discover(&ports(&w), &["ACME".into()]).await.unwrap_err();
    assert!(
        e.starts_with("Jira asked CoderHelm to slow down. Nothing was changed"),
        "{e}"
    );
    assert_eq!(ops(&w, "epics"), 3, "it got to the third page");
    assert!(voyages(&w).is_empty(), "nothing from the first two pages");
    // The sweep keeps the last good read and says why.
    let last = Stored {
        state: "ready".into(),
        read_at: "2026-12-16T13:00:00Z".into(),
        found: 7,
        ..Stored::default()
    };
    let s = sweep(
        &ports(&w),
        &Setup {
            last: last.clone(),
            ..on(&["ACME"])
        },
        3,
    )
    .await
    .unwrap();
    assert_eq!(s.state, "failing");
    assert_eq!((s.read_at.as_str(), s.found), (last.read_at.as_str(), 7));
    assert!(voyages(&w).is_empty());
    // An app from before this read says it needs its update.
    let w = world(1);
    w.fake.0.lock().unwrap().no_epic_ops = true;
    let e = discover(&ports(&w), &["ACME".into()]).await.unwrap_err();
    assert!(e.contains("older version"), "{e}");
}

#[tokio::test]
async fn turned_off_nothing_is_read_or_made() {
    let w = world(3);
    let off = Setup {
        on: false,
        ..on(&["ACME"])
    };
    assert_eq!(sweep(&ports(&w), &off, 3).await, None);
    let payload = json!({ "webhookEvent": "avi:jira:created:issue", "issue": { "key": "ACME-9", "fields": {
        "summary": "New one", "issuetype": { "name": "Epic", "hierarchyLevel": 1 },
        "status": { "name": "To Do", "statusCategory": { "key": "new" } }, "project": { "key": "ACME" } } } });
    assert_eq!(on_created(&ports(&w), &off, &payload).await, None);
    assert!(w.fake.0.lock().unwrap().ops.is_empty(), "Jira wasn't asked");
    assert!(voyages(&w).is_empty());
    // No project in use: the page says how to pick one, Jira isn't asked.
    let s = sweep(&ports(&w), &on(&[]), 3).await.unwrap();
    assert_eq!(s.state, "no_projects");
    assert!(w.fake.0.lock().unwrap().ops.is_empty());
    // Not due: nothing read.
    let fresh = Setup {
        last: Stored {
            state: "ready".into(),
            read_at: "2026-12-16T14:00:00Z".into(),
            ..Stored::default()
        },
        ..on(&["ACME"])
    };
    assert_eq!(sweep(&ports(&w), &fresh, 3).await, None);
    assert!(sweep(
        &ports(&w),
        &Setup {
            force: true,
            ..fresh
        },
        3
    )
    .await
    .is_some());
}

#[tokio::test]
async fn a_new_epic_arrives_with_its_created_event() {
    let w = world(0);
    w.fake.0.lock().unwrap().put(
        json!({ "key": "ACME-9", "summary": "New one", "status": "To Do",
        "category": "new", "issue_type": "Epic", "hierarchy": 1 }),
    );
    let payload = |key: &str, project: &str| {
        json!({ "webhookEvent": "avi:jira:created:issue", "issue": { "key": key, "fields": {
            "summary": "New one", "issuetype": { "name": "Epic", "hierarchyLevel": 1 },
            "status": { "name": "To Do", "statusCategory": { "key": "new" } }, "project": { "key": project } } } })
    };
    let setup = on(&["ACME"]);
    let id = on_created(&ports(&w), &setup, &payload("ACME-9", "ACME"))
        .await
        .unwrap();
    let v = w.mem.voyage(TEAM, &id).unwrap();
    assert_eq!(v.from_jira_epic, "ACME-9");
    assert_eq!(v.sync.parent_key, "ACME-9");
    // The same event again, and an epic in a project the team doesn't use.
    assert_eq!(
        on_created(&ports(&w), &setup, &payload("ACME-9", "ACME")).await,
        None
    );
    assert_eq!(
        on_created(&ports(&w), &setup, &payload("HR-1", "HR")).await,
        None
    );
    assert_eq!(voyages(&w).len(), 1);
}
