//! The epic sync against the in-memory stores and a stand-in of the Jira
//! app's operations.

use std::sync::Arc;

use serde_json::json;

use super::*;
use crate::voyage::{Tracker, VoyageState};
use crate::voyage_sync::jira::fake::{client, FakeJira};
use crate::voyage_sync::store::MemStore;

const TEAM: &str = "TEAM#acme";

fn voyage(id: &str) -> Voyage {
    let mut v = crate::voyage_sync::plan::tests::voyage(vec![], Tracker::default());
    v.id = id.into();
    v.state = VoyageState::Running;
    v.repos = vec!["acme/web".into()];
    v.milestones =
        vec![
            serde_json::from_value(json!({ "id": "m1", "n": 1, "title": "Saved addresses" }))
                .unwrap(),
        ];
    v
}

fn jira_with(children: usize) -> Arc<FakeJira> {
    let f = Arc::new(FakeJira::acme());
    {
        let mut s = f.0.lock().unwrap();
        s.put(json!({ "key": "ACME-511", "summary": "Saved addresses at checkout", "status": "In Progress",
            "category": "indeterminate", "issue_type": "Epic", "hierarchy": 1 }));
        for n in 0..children {
            s.put(json!({ "key": format!("ACME-{}", 600 + n), "summary": format!("Step {n} of saved addresses"),
                "description": format!("Step {n}, for signed-in shoppers."), "status": "To Do", "category": "new",
                "issue_type": "Story", "hierarchy": 0, "parent": "ACME-511", "rank": format!("0|i{n:05}:"),
                "assignee": null, "points": null, "blocked_by": [] }));
        }
    }
    f
}

struct W {
    mem: Arc<MemStore>,
    fake: Arc<FakeJira>,
    jira: ForgeJira,
}

fn world(children: usize) -> W {
    let mem = Arc::new(MemStore::with(TEAM, voyage("v1")));
    let fake = jira_with(children);
    let jira = client(fake.clone());
    W { mem, fake, jira }
}

fn ports(w: &W) -> Ports<'_> {
    Ports {
        team: TEAM,
        rows: w.mem.as_ref(),
        sync: w.mem.as_ref(),
        jira: Some(&w.jira),
        jira_off: "",
        by: "USER#dana",
        by_name: "Dana Ortiz",
        now: chrono::DateTime::parse_from_rfc3339("2026-12-16T14:05:00Z")
            .unwrap()
            .with_timezone(&chrono::Utc),
    }
}

fn v(w: &W) -> Voyage {
    w.mem.voyage(TEAM, "v1").unwrap()
}

#[tokio::test]
async fn linking_reads_every_page_of_a_large_epic() {
    let w = world(250);
    w.fake.0.lock().unwrap().page_size = 100;
    let r = link(&ports(&w), "v1", "acme-511").await.unwrap();
    assert_eq!(r.added, 250);
    let v = v(&w);
    assert_eq!(v.items.len(), 250);
    assert_eq!(v.settings.tracker.jira_epic.as_deref(), Some("ACME-511"));
    assert_eq!(v.settings.tracker.jira_project.as_deref(), Some("ACME"));
    assert_eq!(v.sync.children, 250);
    assert_eq!(v.sync.status, "in_sync");
    let pages = w
        .fake
        .0
        .lock()
        .unwrap()
        .ops
        .iter()
        .filter(|o| *o == "children")
        .count();
    assert_eq!(pages, 3);
    // Rank order: ACME-600 first.
    let first = v.items.iter().find(|i| i.order == 1).unwrap();
    assert_eq!(first.key, "ACME-600");
    // Audit: who linked, from where.
    let d = w.mem.decisions();
    assert!(d[0]
        .text
        .starts_with("Dana Ortiz synced the voyage with the Jira epic ACME-511"));
    assert_eq!(d[0].by, "USER#dana");
}

#[tokio::test]
async fn an_epic_syncs_with_one_voyage() {
    let w = world(2);
    link(&ports(&w), "v1", "ACME-511").await.unwrap();
    {
        let mut m = w.mem.voyages.lock().unwrap();
        m.insert((TEAM.into(), "v2".into()), voyage("v2"));
    }
    let e = link(&ports(&w), "v2", "ACME-511").await.unwrap_err();
    assert!(
        matches!(&e, Refused::Taken(t) if t.contains("synced with the voyage \"Saved addresses at checkout\"")),
        "{e:?}"
    );
    // Linking the same voyage again is a fresh read, not a refusal.
    assert!(link(&ports(&w), "v1", "ACME-511").await.is_ok());
    assert!(matches!(
        link(&ports(&w), "v1", "not a key").await,
        Err(Refused::Bad(_))
    ));
}

#[tokio::test]
async fn a_read_that_fails_part_way_changes_nothing() {
    let w = world(150);
    w.fake.0.lock().unwrap().page_size = 100;
    link(&ports(&w), "v1", "ACME-511").await.unwrap();
    // A child leaves and another is deleted; the read then hits a rate limit.
    w.fake.0.lock().unwrap().get_mut("ACME-700").unwrap()["parent"] = json!("");
    w.fake
        .0
        .lock()
        .unwrap()
        .issues
        .retain(|i| i["key"] != "ACME-600");
    let before = v(&w).items.clone();
    w.fake
        .0
        .lock()
        .unwrap()
        .refuse_op
        .insert("children".into(), (429, "Too many".into()));
    let e = reconcile(&ports(&w), "v1", &Source::default(), false)
        .await
        .unwrap_err();
    assert!(e.contains("slow down"), "{e}");
    let after = v(&w);
    assert_eq!(after.items, before, "nothing inferred from a failed read");
    assert_eq!(after.sync.status, "failing");
    // The next read goes through and sees both changes.
    let r = reconcile(&ports(&w), "v1", &Source::default(), false)
        .await
        .unwrap();
    assert_eq!(r.sync.status, "in_sync");
    let dropped = v(&w)
        .items
        .iter()
        .filter(|i| i.state == ItemState::Dropped)
        .count();
    assert_eq!(dropped, 2, "one taken out, one deleted");
}

#[tokio::test]
async fn an_older_app_makes_the_sync_one_way_and_says_why() {
    let w = world(1);
    link(&ports(&w), "v1", "ACME-511").await.unwrap();
    w.fake.0.lock().unwrap().no_epic_ops = true;
    let e = reconcile(&ports(&w), "v1", &Source::default(), false)
        .await
        .unwrap_err();
    assert_eq!(e, OLD_EPIC_APP);
    let s = v(&w).sync;
    assert_eq!(s.mode, "one_way");
    assert_eq!(s.status, "in_sync");
    // And linking says so before anything changes.
    let w2 = world(1);
    w2.fake.0.lock().unwrap().no_epic_ops = true;
    assert_eq!(
        link(&ports(&w2), "v1", "ACME-511").await.unwrap_err(),
        Refused::Bad(OLD_EPIC_APP.into())
    );
}

#[tokio::test]
async fn an_archived_or_hidden_epic_is_failing_not_unlinked() {
    let w = world(1);
    link(&ports(&w), "v1", "ACME-511").await.unwrap();
    w.fake.0.lock().unwrap().archived = true;
    let e = reconcile(&ports(&w), "v1", &Source::default(), false)
        .await
        .unwrap_err();
    assert!(e.contains("archived"));
    w.fake.0.lock().unwrap().archived = false;
    w.fake.0.lock().unwrap().hidden.push("ACME-511".into());
    let e = reconcile(&ports(&w), "v1", &Source::default(), false)
        .await
        .unwrap_err();
    assert!(e.contains("can't see ACME-511"));
    assert_eq!(
        v(&w).settings.tracker.jira_epic.as_deref(),
        Some("ACME-511")
    );
}

#[tokio::test]
async fn keeping_coderhelms_summary_writes_it_to_jira_and_clears_the_card() {
    let w = world(1);
    link(&ports(&w), "v1", "ACME-511").await.unwrap();
    let id = v(&w).items[0].id.clone();
    // A story CoderHelm made, renamed on both sides.
    {
        let mut m = w.mem.voyages.lock().unwrap();
        let vv = m.get_mut(&(TEAM.to_string(), "v1".to_string())).unwrap();
        let it = vv.items.iter_mut().find(|i| i.id == id).unwrap();
        it.title = "Ours".into();
        it.origin = "breakdown".into();
        it.ticket.as_mut().unwrap().linked = false;
    }
    w.fake.0.lock().unwrap().get_mut("ACME-600").unwrap()["summary"] = json!("Theirs");
    let r = reconcile(&ports(&w), "v1", &Source::default(), false)
        .await
        .unwrap();
    assert_eq!(r.conflicts, 1);
    assert_eq!(v(&w).items[0].title, "Theirs", "Jira's stands at once");
    let cid = v(&w).sync.conflicts[0].id.clone();
    keep(&ports(&w), "v1", &cid, "coderhelm").await.unwrap();
    let after = v(&w);
    assert_eq!(after.items[0].title, "Ours");
    assert!(after.sync.conflicts.is_empty());
    let edits = w.fake.0.lock().unwrap().edits.clone();
    assert_eq!(edits.last().unwrap().1["summary"], "Ours");
    assert_eq!(
        w.fake
            .0
            .lock()
            .unwrap()
            .issues
            .iter()
            .find(|i| i["key"] == "ACME-600")
            .unwrap()["summary"],
        "Ours"
    );
    // The next read sees no clash again.
    let r = reconcile(&ports(&w), "v1", &Source::default(), false)
        .await
        .unwrap();
    assert_eq!(r.conflicts, 0);
    assert!(w
        .mem
        .decisions()
        .iter()
        .any(|d| d.text.contains("CoderHelm's summary kept") && d.by == "USER#dana"));
    assert!(
        keep(&ports(&w), "v1", &cid, "jira").await.is_err(),
        "settled already"
    );
}

#[tokio::test]
async fn keeping_jiras_status_stops_the_run_and_closes_the_item() {
    let w = world(1);
    link(&ports(&w), "v1", "ACME-511").await.unwrap();
    {
        let mut m = w.mem.voyages.lock().unwrap();
        let vv = m.get_mut(&(TEAM.to_string(), "v1".to_string())).unwrap();
        vv.items[0].state = ItemState::Running;
        vv.items[0].run_id = "run-1".into();
    }
    {
        let mut s = w.fake.0.lock().unwrap();
        let i = s.get_mut("ACME-600").unwrap();
        i["category"] = json!("done");
        i["status"] = json!("Done");
    }
    reconcile(&ports(&w), "v1", &Source::default(), false)
        .await
        .unwrap();
    assert_eq!(v(&w).items[0].state, ItemState::Running, "the run goes on");
    let k = keep(
        &ports(&w),
        "v1",
        &format!("item:{}", v(&w).items[0].id),
        "jira",
    )
    .await
    .unwrap();
    assert_eq!(k.stop_run.as_deref(), Some("run-1"));
    assert_eq!(v(&w).items[0].state, ItemState::Merged);
}

#[tokio::test]
async fn run_state_moves_reach_jira_once_and_a_missing_done_move_is_said() {
    let w = world(1);
    link(&ports(&w), "v1", "ACME-511").await.unwrap();
    let set = |s: ItemState, pr: &str| {
        let mut m = w.mem.voyages.lock().unwrap();
        let vv = m.get_mut(&(TEAM.to_string(), "v1".to_string())).unwrap();
        vv.items[0].state = s;
        vv.items[0].pr_url = pr.into();
    };
    set(ItemState::Running, "");
    push_moves(&ports(&w), "v1").await.unwrap();
    push_moves(&ports(&w), "v1").await.unwrap();
    assert_eq!(
        w.fake.0.lock().unwrap().moves,
        vec![("ACME-600".to_string(), "11".to_string())]
    );
    // The workflow's done move asks for a field CoderHelm can't fill.
    w.fake.0.lock().unwrap().transitions = Some(json!([
        { "id": "41", "name": "Close", "to": { "name": "Done", "statusCategory": { "key": "done" } },
          "fields": { "customfield_10200": { "required": true, "hasDefaultValue": false } } }
    ]));
    set(ItemState::Merged, "https://github.com/acme/web/pull/846");
    push_moves(&ports(&w), "v1").await.unwrap();
    assert_eq!(w.fake.0.lock().unwrap().moves.len(), 1, "no move taken");
    let c = w.fake.0.lock().unwrap().comments.clone();
    assert!(c[0]
        .1
        .contains("CoderHelm merged https://github.com/acme/web/pull/846"));
    assert!(v(&w).sync.reason.contains("ACME-600 stays open in Jira"));
    // A done move that asks only for a resolution is taken with one.
    w.fake.0.lock().unwrap().transitions = Some(json!([
        { "id": "31", "name": "Done", "to": { "name": "Done", "statusCategory": { "key": "done" } },
          "fields": { "resolution": { "required": true, "allowedValues": [{ "name": "Won't Do" }, { "name": "Done" }] } } }
    ]));
    let w2 = world(1);
    link(&ports(&w2), "v1", "ACME-511").await.unwrap();
    w2.fake.0.lock().unwrap().transitions = w.fake.0.lock().unwrap().transitions.clone();
    {
        let mut m = w2.mem.voyages.lock().unwrap();
        let vv = m.get_mut(&(TEAM.to_string(), "v1".to_string())).unwrap();
        vv.items[0].state = ItemState::Merged;
        vv.items[0].pr_url = "https://github.com/acme/web/pull/847".into();
    }
    push_moves(&ports(&w2), "v1").await.unwrap();
    assert_eq!(
        w2.fake.0.lock().unwrap().moves,
        vec![("ACME-600".to_string(), "31".to_string())]
    );
}

#[tokio::test]
async fn events_echoes_and_the_epic_deleted() {
    let w = world(2);
    link(&ports(&w), "v1", "ACME-511").await.unwrap();
    let ops_before = w.fake.0.lock().unwrap().ops.len();
    // CoderHelm's own write coming back: nothing read, nothing changed.
    let echo = json!({ "webhookEvent": "avi:jira:updated:issue", "self_generated": true,
        "issue": { "key": "ACME-600", "fields": { "summary": "Something else" } } });
    on_event(&ports(&w), "v1", &echo).await.unwrap();
    assert_eq!(w.fake.0.lock().unwrap().ops.len(), ops_before);
    assert_ne!(v(&w).items[0].title, "Something else");
    // A person's rename: applied from the event alone.
    let rename = json!({ "webhookEvent": "avi:jira:updated:issue", "user": { "displayName": "Sam Lee" },
        "issue": { "key": "ACME-600", "fields": { "summary": "Step 0, renamed",
            "description": "Step 0, for signed-in shoppers.",
            "status": { "name": "To Do", "statusCategory": { "key": "new" } }, "issuetype": { "name": "Story", "hierarchyLevel": 0 } } },
        "changelog": { "items": [{ "field": "summary", "toString": "Step 0, renamed" }] } });
    on_event(&ports(&w), "v1", &rename).await.unwrap();
    assert_eq!(
        w.fake.0.lock().unwrap().ops.len(),
        ops_before,
        "no read for a field edit"
    );
    let it = v(&w)
        .items
        .into_iter()
        .find(|i| i.key == "ACME-600")
        .unwrap();
    assert_eq!(it.title, "Step 0, renamed");
    let d = w.mem.decisions();
    let last = d.last().unwrap();
    assert_eq!(last.by_name, "Sam Lee (Jira)");
    // The epic deleted: the voyage stops syncing, keeps everything.
    let gone = json!({ "webhookEvent": "jira:issue_deleted", "issue": { "key": "ACME-511", "fields": {} } });
    on_event(&ports(&w), "v1", &gone).await.unwrap();
    let after = v(&w);
    assert_eq!(after.settings.tracker.jira_epic, None);
    assert_eq!(after.sync.status, "off");
    assert_eq!(after.items.len(), 2);
    assert!(after.items.iter().all(|i| i.ticket.is_some()));
}

#[test]
fn the_sweep_reads_an_epic_every_fifteen_minutes() {
    let now = chrono::DateTime::parse_from_rfc3339("2026-12-16T14:05:00Z")
        .unwrap()
        .with_timezone(&chrono::Utc);
    let mut v = voyage("v1");
    assert!(!due(&v, now), "not synced");
    v.settings.tracker.jira = true;
    v.settings.tracker.jira_epic = Some("ACME-511".into());
    assert!(due(&v, now), "never read");
    v.sync.last_synced_at = "2026-12-16T14:00:00Z".into();
    assert!(!due(&v, now));
    v.sync.last_synced_at = "2026-12-16T13:51:00Z".into();
    assert!(due(&v, now));
    v.state = VoyageState::Breakdown;
    assert!(
        due(&v, now),
        "a voyage not started yet follows its epic too"
    );
    v.state = VoyageState::Describing;
    assert!(!due(&v, now), "a voyage still being described isn't read");
    v.state = VoyageState::Archived;
    assert!(!due(&v, now), "an archived voyage isn't read");
}

#[tokio::test]
async fn a_read_never_overwrites_a_run_that_started_while_it_read() {
    let w = world(2);
    link(&ports(&w), "v1", "ACME-511").await.unwrap();
    // The read sees the voyage as it was...
    let before = v(&w);
    let snaps = snapshots(&ports(&w), &before).await;
    w.fake.0.lock().unwrap().get_mut("ACME-600").unwrap()["summary"] =
        json!("Step 0, renamed in Jira");
    let mut view = EpicView {
        epic: epic::EpicInfo {
            key: "ACME-511".into(),
            ..Default::default()
        },
        partial: true,
        ..EpicView::default()
    };
    view.children = vec![epic::Child {
        key: "ACME-600".into(),
        summary: "Step 0, renamed in Jira".into(),
        description: "Step 0, for signed-in shoppers.".into(),
        status: "To Do".into(),
        category: "new".into(),
        issue_type: "Story".into(),
        parent: "ACME-511".into(),
        ..epic::Child::default()
    }];
    let o = epic::decide(
        &before,
        &view,
        &snaps,
        &Source::default(),
        false,
        "https://acme.atlassian.net",
        "2026-12-16T14:05:00Z",
    );
    assert!(!o.items.is_empty(), "the rename changes the item");
    // ...a run starts on that item before the read writes...
    {
        let mut m = w.mem.voyages.lock().unwrap();
        let vv = m.get_mut(&(TEAM.to_string(), "v1".to_string())).unwrap();
        let it = vv.items.iter_mut().find(|i| i.key == "ACME-600").unwrap();
        it.state = ItemState::Running;
        it.run_id = "run-7".into();
        it.status_line = "Planning".into();
    }
    apply(&ports(&w), &before, o, &snaps, &Source::default())
        .await
        .unwrap();
    // ...and the write keeps the run, with Jira's new summary.
    let it = v(&w)
        .items
        .into_iter()
        .find(|i| i.key == "ACME-600")
        .unwrap();
    assert_eq!(it.state, ItemState::Running);
    assert_eq!(it.run_id, "run-7");
    assert_eq!(it.status_line, "Planning");
    assert_eq!(it.title, "Step 0, renamed in Jira");
}

#[tokio::test]
async fn two_reads_that_both_see_a_new_issue_add_it_once() {
    let w = world(1);
    link(&ports(&w), "v1", "ACME-511").await.unwrap();
    {
        let mut s = w.fake.0.lock().unwrap();
        s.put(json!({ "key": "ACME-650", "summary": "A new step", "description": "", "status": "To Do", "category": "new",
            "issue_type": "Story", "hierarchy": 0, "parent": "ACME-511", "rank": "0|i09999:", "assignee": null, "points": null, "blocked_by": [] }));
    }
    // Two reads from the same stale voyage (a webhook and the sweep at once).
    let stale = v(&w);
    for _ in 0..2 {
        let snaps = snapshots(&ports(&w), &stale).await;
        let mut kid = epic::Child {
            key: "ACME-650".into(),
            summary: "A new step".into(),
            status: "To Do".into(),
            category: "new".into(),
            parent: "ACME-511".into(),
            ..epic::Child::default()
        };
        kid.issue_type = "Story".into();
        let view = EpicView {
            epic: epic::EpicInfo {
                key: "ACME-511".into(),
                ..Default::default()
            },
            children: vec![kid],
            partial: true,
            ..EpicView::default()
        };
        let o = epic::decide(
            &stale,
            &view,
            &snaps,
            &Source::default(),
            false,
            "https://acme.atlassian.net",
            "2026-12-16T14:05:00Z",
        );
        apply(&ports(&w), &stale, o, &snaps, &Source::default())
            .await
            .unwrap();
    }
    assert_eq!(
        v(&w).items.iter().filter(|i| i.key == "ACME-650").count(),
        1
    );
}

#[test]
fn a_clash_settled_while_a_read_ran_does_not_come_back() {
    let c = |id: &str, kept: &str| crate::voyage::SyncConflict {
        id: id.into(),
        kept: kept.into(),
        ..Default::default()
    };
    let base = SyncState {
        status: "conflict".into(),
        conflicts: vec![c("c1", ""), c("c2", "jira")],
        ..Default::default()
    };
    // A person kept a side for c1 while the read ran; another read raised c3.
    let current = SyncState {
        conflicts: vec![c("c2", "jira"), c("c3", "")],
        ..base.clone()
    };
    let ours = SyncState {
        last_synced_at: "2026-12-16T14:05:00Z".into(),
        ..base.clone()
    };
    let out = merge_sync(&base, &ours, &current);
    let ids: Vec<&str> = out.conflicts.iter().map(|c| c.id.as_str()).collect();
    assert_eq!(ids, ["c2", "c3"]);
    assert_eq!(out.status, "conflict");
    assert_eq!(out.last_synced_at, "2026-12-16T14:05:00Z");
}
