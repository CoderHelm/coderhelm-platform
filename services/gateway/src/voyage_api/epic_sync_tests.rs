//! A voyage synced with an epic, end to end through the gateway's hooks:
//! Jira events are replayed in the shape the CoderHelm Jira app forwards
//! them (`coderhelm-jira/src/index.js`), against a stand-in of the app's
//! operations and the voyage's rows in memory.

use std::sync::Arc;

use common::voyage::{ItemState, Tracker, Voyage, VoyageState};
use common::voyage_sync::jira::fake::{client, FakeJira};
use common::voyage_sync::store::MemStore;
use serde_json::{json, Value};

use super::*;
use crate::voyage_api::tickets::Hook;

const TEAM: &str = "TEAM#acme";

fn voyage() -> Voyage {
    let mut v: Voyage = serde_json::from_value(json!({
        "id": "v1", "title": "Saved addresses at checkout", "state": "running",
        "owner": "USER#dana", "owner_name": "Dana Ortiz", "settings": {}, "created_at": "2026-12-07T14:02:11Z",
        "repos": ["acme/web"], "milestones": [{ "id": "m1", "n": 1, "title": "Saved addresses" }],
    }))
    .unwrap();
    v.settings.tracker = Tracker::default();
    v
}

fn fake() -> Arc<FakeJira> {
    let f = Arc::new(FakeJira::acme());
    {
        let mut s = f.0.lock().unwrap();
        s.put(json!({ "key": "ACME-511", "summary": "Saved addresses at checkout", "status": "In Progress",
            "category": "indeterminate", "issue_type": "Epic", "hierarchy": 1 }));
        for (n, title) in [
            "Saved addresses API",
            "Preselect the default address",
            "Remember the last pick",
        ]
        .iter()
        .enumerate()
        {
            s.put(json!({ "key": format!("ACME-{}", 512 + n), "summary": title, "description": format!("{title}, for signed-in shoppers."),
                "status": "To Do", "category": "new", "issue_type": "Story", "hierarchy": 0, "parent": "ACME-511",
                "rank": format!("0|i{n:04}:"), "assignee": null, "points": null, "blocked_by": [] }));
        }
        s.person_missing = Some(vec![]);
    }
    f
}

struct W {
    mem: Arc<MemStore>,
    jira: Arc<FakeJira>,
    ctx: Ctx,
}

fn world() -> W {
    let mem = Arc::new(MemStore::with(TEAM, voyage()));
    let jira = fake();
    let ctx = Ctx {
        team: TEAM.into(),
        user: "USER#dana".into(),
        user_name: "Dana Ortiz".into(),
        rows: mem.clone(),
        sync: mem.clone(),
        jira: Some(client(jira.clone())),
        jira_off: String::new(),
        jira_account: Some("acct-dana-0001".into()),
        github: None,
        github_off: "GitHub isn't connected to this team.".into(),
        github_login: None,
        trigger_label: "coderhelm".into(),
        now: chrono::Utc::now(),
    };
    W { mem, jira, ctx }
}

fn v(w: &W) -> Voyage {
    w.mem.voyage(TEAM, "v1").unwrap()
}

fn by_key<'a>(v: &'a Voyage, key: &str) -> &'a common::voyage::Item {
    v.items
        .iter()
        .find(|i| i.ticket.as_ref().is_some_and(|t| t.key == key))
        .unwrap_or_else(|| panic!("no item for {key}"))
}

fn body(action: &str) -> EpicSync {
    EpicSync {
        action: action.into(),
        epic: None,
        conflict: None,
        keep: None,
    }
}

/// An event as the app forwards it: the issue's fields read after the
/// change, the changelog, who did it, and whether the app itself did.
fn event(kind: &str, key: &str, fields: Value, changelog: Value, by: &str) -> Value {
    json!({
        "webhookEvent": kind,
        "issue": { "key": key, "id": "10900", "fields": fields },
        "changelog": changelog,
        "user": { "displayName": by, "accountId": "acct-sam-0001" },
        "coderhelm": { "team_id": TEAM, "app_version": "7.24.0" },
    })
}

fn story(summary: &str, status: &str, cat: &str, parent: &str) -> Value {
    json!({
        "summary": summary,
        "description": { "type": "doc", "version": 1, "content": [{ "type": "paragraph", "content": [{ "type": "text", "text": format!("{summary}, for signed-in shoppers.") }] }] },
        "status": { "name": status, "statusCategory": { "key": cat } },
        "issuetype": { "name": "Story", "hierarchyLevel": 0, "subtask": false },
        "parent": { "key": parent },
        "assignee": null, "labels": [],
    })
}

#[tokio::test]
async fn a_replayed_day_of_jira_events() {
    let w = world();
    // Link: the three children join in rank order.
    let mut link = body("link");
    link.epic = Some("ACME-511".into());
    act_with(&w.ctx, "v1", &link).await.unwrap();
    assert_eq!(v(&w).items.len(), 3);
    assert_eq!(v(&w).sync.parent_key, "ACME-511");

    // 1. Sam renames ACME-514 in Jira.
    w.jira.0.lock().unwrap().get_mut("ACME-514").unwrap()["summary"] =
        json!("Remember the shopper's last pick");
    let e = event(
        "avi:jira:updated:issue",
        "ACME-514",
        story(
            "Remember the shopper's last pick",
            "To Do",
            "new",
            "ACME-511",
        ),
        json!({ "items": [{ "field": "summary", "fromString": "Remember the last pick", "toString": "Remember the shopper's last pick" }] }),
        "Sam Lee",
    );
    // The description in the event is the same text as the read's.
    let mut e = e;
    e["issue"]["fields"]["description"]["content"][0]["content"][0]["text"] =
        json!("Remember the last pick, for signed-in shoppers.");
    assert_eq!(on_jira_payload_for_test(&w, &e).await, Hook::Stop);
    assert_eq!(
        by_key(&v(&w), "ACME-514").title,
        "Remember the shopper's last pick"
    );
    let last = w.mem.decisions().last().cloned().unwrap();
    assert_eq!(last.by_name, "Sam Lee (Jira)");
    assert!(last.text.contains("renamed ACME-514"));

    // 2. The same change coming back as the app's own write: nothing.
    let n = w.mem.decisions().len();
    let mut echo = e.clone();
    echo["self_generated"] = json!(true);
    on_jira_payload_for_test(&w, &echo).await;
    assert_eq!(w.mem.decisions().len(), n);

    // 3. Priya adds ACME-530 to the epic: proposed, not run.
    w.jira.0.lock().unwrap().put(json!({ "key": "ACME-530", "summary": "Addresses on the receipt", "description": "Show it.",
        "status": "To Do", "category": "new", "issue_type": "Story", "hierarchy": 0, "parent": "ACME-511", "rank": "0|i0009:", "blocked_by": [] }));
    let created = event(
        "avi:jira:created:issue",
        "ACME-530",
        story("Addresses on the receipt", "To Do", "new", "ACME-511"),
        Value::Null,
        "Priya Shah",
    );
    on_jira_payload_for_test(&w, &created).await;
    let added = by_key(&v(&w), "ACME-530").clone();
    assert_eq!(added.state, ItemState::Draft);
    assert!(w
        .mem
        .needs
        .lock()
        .unwrap()
        .iter()
        .any(|n| n.2.kind == "scope_proposal" && n.2.item_id == added.id));

    // 4. ACME-513 moves to another epic (a team-managed project's changelog).
    w.jira.0.lock().unwrap().get_mut("ACME-513").unwrap()["parent"] = json!("ACME-600");
    let moved = event(
        "avi:jira:updated:issue",
        "ACME-513",
        story("Preselect the default address", "To Do", "new", "ACME-600"),
        json!({ "items": [{ "field": "IssueParentAssociation", "fieldId": "parent", "fromString": "ACME-511", "toString": "ACME-600" }] }),
        "Sam Lee",
    );
    on_jira_payload_for_test(&w, &moved).await;
    let now = v(&w);
    let gone = by_key(&now, "ACME-513");
    assert_eq!(gone.state, ItemState::Dropped);
    assert!(gone.status_line.contains("moved to the epic ACME-600"));

    // 5. ACME-512 closed by hand: done without a CoderHelm pull request.
    {
        let mut s = w.jira.0.lock().unwrap();
        let i = s.get_mut("ACME-512").unwrap();
        i["category"] = json!("done");
        i["status"] = json!("Done");
    }
    let mut done = event(
        "avi:jira:updated:issue",
        "ACME-512",
        story("Saved addresses API", "Done", "done", "ACME-511"),
        json!({ "items": [{ "field": "status", "fromString": "To Do", "toString": "Done" }] }),
        "Sam Lee",
    );
    done["issue"]["fields"]["description"]["content"][0]["content"][0]["text"] =
        json!("Saved addresses API, for signed-in shoppers.");
    done["issue"]["fields"]["resolution"] = json!({ "name": "Done" });
    on_jira_payload_for_test(&w, &done).await;
    assert_eq!(by_key(&v(&w), "ACME-512").state, ItemState::Merged);

    // 6. An issue nobody synced: not the voyage's.
    let other = event(
        "avi:jira:updated:issue",
        "OPS-77",
        story("Rotate keys", "To Do", "new", "OPS-1"),
        Value::Null,
        "Sam Lee",
    );
    assert_eq!(on_jira_payload_for_test(&w, &other).await, Hook::NotVoyage);

    // 7. The epic deleted: the voyage stops syncing and keeps its items.
    let deleted = json!({ "webhookEvent": "jira:issue_deleted", "issue": { "key": "ACME-511", "fields": {} } });
    on_jira_payload_for_test(&w, &deleted).await;
    let after = v(&w);
    assert_eq!(after.settings.tracker.jira_epic, None);
    assert_eq!(after.sync.status, "off");
    assert_eq!(after.items.len(), 4);
}

/// The hook the webhook calls, on the test's context.
async fn on_jira_payload_for_test(w: &W, payload: &Value) -> Hook {
    crate::voyage_api::tickets::on_jira_payload(&w.ctx, payload).await
}

#[tokio::test]
async fn an_epic_syncs_with_one_voyage_and_sync_now_says_why_it_failed() {
    let w = world();
    let mut link = body("link");
    link.epic = Some("ACME-511".into());
    act_with(&w.ctx, "v1", &link).await.unwrap();
    {
        let mut m = w.mem.voyages.lock().unwrap();
        let mut other = voyage();
        other.id = "v2".into();
        other.title = "Address book".into();
        m.insert((TEAM.into(), "v2".into()), other);
    }
    let (status, why) = act_with(&w.ctx, "v2", &link).await.unwrap_err();
    assert_eq!(status, axum::http::StatusCode::CONFLICT);
    assert!(why.contains("synced with the voyage \"Saved addresses at checkout\""));
    // Jira asks to slow down: "Sync now" answers with the voyage, which says why.
    w.jira
        .0
        .lock()
        .unwrap()
        .refuse_op
        .insert("epic".into(), (429, "Too many".into()));
    act_with(&w.ctx, "v1", &body("sync_now")).await.unwrap();
    let s = v(&w).sync;
    assert_eq!(s.status, "failing");
    assert!(s.reason.contains("slow down"));
    // Unlink: nothing deleted on either side.
    act_with(&w.ctx, "v1", &body("unlink")).await.unwrap();
    assert_eq!(v(&w).items.len(), 3);
    assert_eq!(v(&w).sync.status, "off");
    assert!(w
        .jira
        .0
        .lock()
        .unwrap()
        .issues
        .iter()
        .any(|i| i["key"] == "ACME-512"));
    let (status, _) = act_with(&w.ctx, "v1", &body("explode")).await.unwrap_err();
    assert_eq!(status, axum::http::StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn an_item_added_in_coderhelm_gets_its_story_under_the_epic() {
    let w = world();
    let mut link = body("link");
    link.epic = Some("ACME-511".into());
    act_with(&w.ctx, "v1", &link).await.unwrap();
    // A person adds an item by hand (a split's half looks the same).
    {
        let mut m = w.mem.voyages.lock().unwrap();
        let vv = m.get_mut(&(TEAM.to_string(), "v1".to_string())).unwrap();
        let mut it = vv.items[0].clone();
        it.id = "by-hand".into();
        it.key = "HELM-9".into();
        it.title = "Addresses in the order email".into();
        it.ticket = None;
        it.origin = "by_hand".into();
        it.state = ItemState::Waiting;
        vv.items.push(it);
    }
    // ACME's create screen asks for Team and Component, which nobody gave:
    // the voyage says so instead of failing quietly.
    act_with(&w.ctx, "v1", &body("sync_now")).await.unwrap();
    assert!(
        v(&w)
            .sync
            .reason
            .contains("Stories for the items added in CoderHelm weren't made"),
        "{}",
        v(&w).sync.reason
    );
    // Without required fields the story is made under the epic.
    w.jira.0.lock().unwrap().fields = json!([
        { "fieldId": "summary", "name": "Summary", "required": true, "schema": { "type": "string" } },
        { "fieldId": "parent", "name": "Parent", "required": false, "schema": { "type": "issuelink" } },
    ]);
    act_with(&w.ctx, "v1", &body("sync_now")).await.unwrap();
    let made = w
        .jira
        .0
        .lock()
        .unwrap()
        .issues
        .iter()
        .find(|i| i["summary"] == "Addresses in the order email")
        .cloned()
        .expect("a story was made");
    assert_eq!(made["parent"], "ACME-511");
    let it = v(&w).items.into_iter().find(|i| i.id == "by-hand").unwrap();
    assert_eq!(it.ticket.unwrap().key, made["key"].as_str().unwrap());
}

#[tokio::test]
async fn keeping_a_side_through_the_route_applies_it() {
    let w = world();
    let mut link = body("link");
    link.epic = Some("ACME-511".into());
    act_with(&w.ctx, "v1", &link).await.unwrap();
    {
        let mut m = w.mem.voyages.lock().unwrap();
        let vv = m.get_mut(&(TEAM.to_string(), "v1".to_string())).unwrap();
        let i = vv.items.iter_mut().find(|i| i.key == "ACME-514").unwrap();
        i.assignee = "Dana Ortiz".into();
    }
    // Both sides set the assignee: Jira's stands, the clash is shown.
    w.jira.0.lock().unwrap().get_mut("ACME-514").unwrap()["assignee"] =
        json!({ "displayName": "Priya Shah", "accountId": "acct-priya-0001" });
    // The snapshot remembers an older assignee, so both changed.
    {
        use common::voyage_sync::store::SyncRows;
        let id = by_key(&v(&w), "ACME-514").id.clone();
        let mut s = w.mem.snapshot(TEAM, "v1", &id).await.unwrap().unwrap();
        s.assignee = "Sam Lee".into();
        w.mem.put_snapshot(TEAM, "v1", &id, &s).await.unwrap();
    }
    act_with(&w.ctx, "v1", &body("sync_now")).await.unwrap();
    assert_eq!(by_key(&v(&w), "ACME-514").assignee, "Priya Shah");
    let c = v(&w).sync.conflicts[0].clone();
    assert_eq!((c.field.as_str(), c.kept.as_str()), ("assignee", "jira"));
    let mut keep = body("keep");
    keep.conflict = Some(c.id.clone());
    keep.keep = Some("coderhelm".into());
    act_with(&w.ctx, "v1", &keep).await.unwrap();
    assert_eq!(by_key(&v(&w), "ACME-514").assignee, "Dana Ortiz");
    assert!(v(&w).sync.conflicts.is_empty());
    assert!(w
        .mem
        .decisions()
        .iter()
        .any(|d| d.by_name == "Dana Ortiz" && d.text.contains("CoderHelm's assignee kept")));
    let _ = VoyageState::Running;
}
