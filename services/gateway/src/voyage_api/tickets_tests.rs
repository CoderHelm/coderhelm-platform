//! Create, switching trackers and the sync hooks, end to end: the claims on
//! the AWS stand-in's plans table, Jira through a stand-in of the app's
//! `voyage` operations, GitHub through a stand-in of its REST API, and the
//! voyage's rows in memory (the model's store takes their place).

use std::sync::Arc;

use common::voyage::{Item, ItemState, Settings, Tracker, Voyage};
use common::voyage_sync::github::fake::FakeGithub;
use common::voyage_sync::jira::fake::FakeJira;
use common::voyage_sync::store::MemStore;
use serde_json::json;

use super::*;
use crate::fake_aws;

const TEAM: &str = "TEAM#acme";

fn item(id: &str, n: &str, title: &str, deps: &[&str]) -> Item {
    let mut i: Item = serde_json::from_value(json!({
        "id": id, "n": n, "key": format!("HELM-{}", n.replace('.', "")), "milestone_id": "m1",
        "title": title, "repo": "acme/web", "brief": format!("{title}, for signed-in shoppers."),
        "done_when": [{ "text": format!("{title} works") }],
    }))
    .unwrap();
    i.depends_on = deps
        .iter()
        .map(|d| serde_json::from_value(json!({ "item": d })).unwrap())
        .collect();
    i
}

fn voyage(n: usize, tracker: Tracker) -> Voyage {
    let mut v: Voyage = serde_json::from_value(json!({
        "id": "v1", "title": "Saved addresses at checkout", "goal": "Signed-in shoppers pick an address they used before.",
        "state": "breakdown", "owner": "USER#dana", "owner_name": "Dana Ortiz", "settings": {},
        "created_at": "2026-12-07T14:02:11Z",
    }))
    .unwrap();
    v.settings = Settings {
        tracker,
        ..Settings::default()
    };
    v.items = (1..=n)
        .map(|k| {
            let deps: Vec<String> = if k > 1 {
                vec![format!("i{}", k - 1)]
            } else {
                vec![]
            };
            let d: Vec<&str> = deps.iter().map(String::as_str).collect();
            item(
                &format!("i{k}"),
                &format!("1.{k}"),
                &format!("Step {k} of saved addresses"),
                &d,
            )
        })
        .collect();
    v
}

fn jira_tracker() -> Tracker {
    Tracker {
        jira: true,
        jira_project: Some("ACME".into()),
        ..Tracker::default()
    }
}

struct World {
    _aws: fake_aws::Fake,
    mem: Arc<MemStore>,
    jira: Arc<FakeJira>,
    github: Arc<FakeGithub>,
    ctx: Ctx,
}

async fn world(v: Voyage) -> World {
    let aws = fake_aws::start().await;
    let state = fake_aws::state_all_tables(&aws.url);
    let mem = Arc::new(MemStore::with(TEAM, v));
    let jira = Arc::new(FakeJira::acme());
    jira.0.lock().unwrap().person_missing = Some(vec![]);
    let github = Arc::new(FakeGithub::default());
    {
        let mut g = github.0.lock().unwrap();
        g.private.insert("acme/web".into(), false);
        g.permission.insert("dana-ortiz".into(), "write".into());
    }
    let ctx = Ctx {
        team: TEAM.into(),
        user: "USER#dana".into(),
        user_name: "dana@acme.test".into(),
        rows: mem.clone(),
        sync: Arc::new(plans_sync(&state)),
        jira: Some(common::voyage_sync::jira::fake::client(jira.clone())),
        jira_off: String::new(),
        jira_account: Some("acct-dana-0001".into()),
        github: Some(Github::new(github.clone(), "tok")),
        github_off: String::new(),
        github_login: Some("dana-ortiz".into()),
        trigger_label: "coderhelm".into(),
        now: chrono::Utc::now(),
    };
    World {
        _aws: aws,
        mem,
        jira,
        github,
        ctx,
    }
}

fn fields() -> std::collections::BTreeMap<String, String> {
    [
        ("Team".to_string(), "Checkout".to_string()),
        ("components".to_string(), "Web".to_string()),
    ]
    .into()
}

#[tokio::test]
async fn a_dry_run_checks_everything_and_makes_nothing() {
    let w = world(voyage(3, jira_tracker())).await;
    let r = create_with(
        &w.ctx,
        "v1",
        CreateRequest {
            dry_run: true,
            ..CreateRequest::default()
        },
    )
    .await
    .unwrap();
    assert!(r.dry_run);
    assert_eq!(
        r.summary,
        "3 items become an epic and 3 stories in ACME, with 2 \"blocks\" links for the order."
    );
    let names: Vec<&str> = r.fields.iter().map(|f| f.name.as_str()).collect();
    assert_eq!(names, vec!["Team", "Component"]);
    let req = r
        .checks
        .iter()
        .find(|c| c.text == "ACME's required fields have values")
        .unwrap();
    assert!(!req.ok);
    assert_eq!(req.why, "Team needs a value. Component needs a value.");
    assert!(r
        .checks
        .iter()
        .any(|c| c.text == "CoderHelm can create issues and links in ACME" && c.ok));
    assert!(r
        .checks
        .iter()
        .any(|c| c.text == "Dana can create issues in ACME" && c.ok));
    assert!(r
        .warnings
        .iter()
        .any(|w| w.starts_with("Story points can't be set")));
    assert!(w.jira.0.lock().unwrap().issues.is_empty());
    assert!(r.made.is_empty() && r.not_made.is_empty());
}

#[tokio::test]
async fn a_missing_field_refuses_create_with_the_reason() {
    let w = world(voyage(2, jira_tracker())).await;
    let r = create_with(&w.ctx, "v1", CreateRequest::default())
        .await
        .unwrap();
    assert!(r.made.is_empty());
    assert_eq!(r.not_made.len(), 2);
    assert_eq!(
        r.not_made[0].reason,
        "Team needs a value. Component needs a value."
    );
    assert!(w.jira.0.lock().unwrap().issues.is_empty());
}

#[tokio::test]
async fn create_makes_the_epic_stories_and_links_and_rekeys() {
    let w = world(voyage(3, jira_tracker())).await;
    let r = create_with(
        &w.ctx,
        "v1",
        CreateRequest {
            fields: fields(),
            ..CreateRequest::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(r.made.len(), 3, "{:?}", r.not_made);
    assert_eq!(r.links_made, 2);
    {
        let j = w.jira.0.lock().unwrap();
        assert_eq!(j.issues.len(), 4, "an epic and three stories");
        assert_eq!(j.issues[0]["issue_type_id"], "10000");
        assert_eq!(j.issues[1]["parent"], "ACME-511");
        assert_eq!(
            j.issues[1]["fields"]["customfield_10001"],
            json!({ "value": "Checkout" })
        );
        assert_eq!(
            j.issues[1]["fields"]["components"],
            json!([{ "name": "Web" }])
        );
        assert!(!j.issues[1]["description"]
            .as_str()
            .unwrap()
            .to_lowercase()
            .contains("voyage"));
        assert_eq!(
            j.links,
            vec![
                ("ACME-512".into(), "ACME-513".into()),
                ("ACME-513".into(), "ACME-514".into())
            ]
        );
    }
    let v = w.mem.voyage(TEAM, "v1").unwrap();
    assert_eq!(v.items[0].key, "ACME-512");
    assert_eq!(v.items[0].aliases, vec!["HELM-11".to_string()]);
    assert_eq!(v.items[0].state, ItemState::Waiting);
    assert_eq!(v.settings.tracker.jira_epic.as_deref(), Some("ACME-511"));
    assert_eq!(v.sync.status, "in_sync");
    assert!(w
        .mem
        .decisions()
        .iter()
        .any(|d| d.text.starts_with("Made 3 tickets.")));
    // Pressing Create again makes nothing twice.
    let again = create_with(
        &w.ctx,
        "v1",
        CreateRequest {
            fields: fields(),
            ..CreateRequest::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(again.made.len(), 3);
    assert_eq!(w.jira.0.lock().unwrap().issues.len(), 4);
}

#[tokio::test]
async fn nine_of_twelve_then_the_three_again() {
    let w = world(voyage(12, jira_tracker())).await;
    {
        let mut j = w.jira.0.lock().unwrap();
        j.refuse.insert(
            "Step 10 of saved addresses".into(),
            (400, "Component \"Jobs\" doesn't exist in ACME.".into()),
        );
        j.refuse.insert(
            "Step 11 of saved addresses".into(),
            (429, "Too many".into()),
        );
        j.refuse.insert(
            "Step 12 of saved addresses".into(),
            (403, "You can't create issues in DOCS.".into()),
        );
    }
    let r = create_with(
        &w.ctx,
        "v1",
        CreateRequest {
            fields: fields(),
            ..CreateRequest::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(r.made.len(), 9);
    assert_eq!(r.not_made.len(), 3);
    assert_eq!(r.summary, "9 of 12 tickets were made. 3 weren't.");
    let reasons: Vec<&str> = r.not_made.iter().map(|n| n.reason.as_str()).collect();
    assert_eq!(
        reasons,
        vec![
            "Jira said: Component \"Jobs\" doesn't exist in ACME.",
            "Jira said: rate limit, try again in 40 s.",
            "Jira said: You can't create issues in DOCS.",
        ]
    );
    assert_eq!(r.voyage.sync.status, "failing");
    let failed: Vec<String> = r.not_made.iter().map(|n| n.item_id.clone()).collect();
    let again = create_with(
        &w.ctx,
        "v1",
        CreateRequest {
            items: failed,
            fields: fields(),
            ..CreateRequest::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(again.made.len(), 3, "{:?}", again.not_made);
    assert!(again.not_made.is_empty());
    // An epic and twelve stories, each once.
    {
        let j = w.jira.0.lock().unwrap();
        assert_eq!(j.issues.len(), 13);
        let mut summaries: Vec<&str> = j
            .issues
            .iter()
            .map(|i| i["summary"].as_str().unwrap())
            .collect();
        summaries.sort();
        summaries.dedup();
        assert_eq!(summaries.len(), 13);
        // The order links of the three are made on the retry.
        assert_eq!(j.links.len(), 11);
    }
}

#[tokio::test]
async fn the_failed_ones_can_stay_in_coderhelm() {
    let w = world(voyage(3, jira_tracker())).await;
    w.jira
        .0
        .lock()
        .unwrap()
        .refuse
        .insert("Step 3 of saved addresses".into(), (400, "No.".into()));
    let r = create_with(
        &w.ctx,
        "v1",
        CreateRequest {
            fields: fields(),
            ..CreateRequest::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(r.not_made.len(), 1);
    let keep = CreateRequest {
        items: vec!["i3".into()],
        keep_failed_in_coderhelm: true,
        ..CreateRequest::default()
    };
    let r = create_with(&w.ctx, "v1", keep).await.unwrap();
    assert_eq!(r.summary, "1 item is kept in CoderHelm only.");
    let v = w.mem.voyage(TEAM, "v1").unwrap();
    assert!(v.items[2].tracker.as_ref().unwrap().is_coderhelm_only());
    assert_eq!(v.items[2].key, "HELM-13");
    assert_eq!(v.items[2].state, ItemState::Waiting);
    assert!(w
        .mem
        .decisions()
        .iter()
        .any(|d| d.text.starts_with("Kept in CoderHelm only")));
    // A later Create leaves it out.
    let n = w.jira.0.lock().unwrap().issues.len();
    create_with(
        &w.ctx,
        "v1",
        CreateRequest {
            fields: fields(),
            ..CreateRequest::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(w.jira.0.lock().unwrap().issues.len(), n);
}

#[tokio::test]
async fn a_claim_left_in_flight_is_settled_by_the_marker() {
    let w = world(voyage(1, jira_tracker())).await;
    // A first try made the story and stopped before recording it.
    let ck = common::voyage_sync::claim_key("v1", "i1", "jira");
    let old = w.ctx.now.timestamp() - 600;
    assert_eq!(w.ctx.sync.claim(TEAM, &ck, old).await.unwrap(), Claim::New);
    w.jira.0.lock().unwrap().issues.push(json!({
        "key": "ACME-700", "summary": "Step 1 of saved addresses",
        "labels": [common::voyage_sync::marker("v1", "i1", "jira")],
    }));
    let r = create_with(
        &w.ctx,
        "v1",
        CreateRequest {
            fields: fields(),
            ..CreateRequest::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(
        r.made.iter().map(|m| m.key.as_str()).collect::<Vec<_>>(),
        vec!["ACME-700"]
    );
    let stories = w
        .jira
        .0
        .lock()
        .unwrap()
        .issues
        .iter()
        .filter(|i| i["summary"] == "Step 1 of saved addresses")
        .count();
    assert_eq!(stories, 1);
}

#[tokio::test]
async fn github_issues_get_a_parent_sub_issues_blocked_by_and_a_public_warning() {
    let gh = Tracker {
        github: true,
        github_repo: Some("acme/web".into()),
        github_milestone: Some("Checkout Q1".into()),
        ..Tracker::default()
    };
    let w = world(voyage(3, gh)).await;
    let dry = create_with(
        &w.ctx,
        "v1",
        CreateRequest {
            dry_run: true,
            ..CreateRequest::default()
        },
    )
    .await
    .unwrap();
    assert!(dry
        .warnings
        .contains(&"These 3 issues will be public in acme/web.".to_string()));
    let r = create_with(&w.ctx, "v1", CreateRequest::default())
        .await
        .unwrap();
    assert_eq!(r.made.len(), 3, "{:?}", r.not_made);
    assert_eq!(r.links_made, 2);
    {
        let g = w.github.0.lock().unwrap();
        assert_eq!(g.issues.len(), 4);
        assert_eq!(g.sub_issues.len(), 3);
        assert_eq!(
            g.blocked_by,
            vec![("acme/web".into(), 3, 1002), ("acme/web".into(), 4, 1003)]
        );
        // Made without the trigger label: the voyage releases each in order.
        assert!(g
            .issues
            .values()
            .all(|i| i["labels"].as_array().unwrap().is_empty()));
        assert!(g.issues.values().skip(1).all(|i| i["milestone"] == 1));
    }
    let v = w.mem.voyage(TEAM, "v1").unwrap();
    assert_eq!(v.items[0].key, "acme/web#2");
    assert_eq!(v.settings.tracker.github_parent, Some(1));
}

#[tokio::test]
async fn linking_existing_tickets_makes_none() {
    let w = world(voyage(2, jira_tracker())).await;
    w.jira
        .0
        .lock()
        .unwrap()
        .issues
        .push(json!({ "key": "ACME-498", "summary": "Older story" }));
    let link = vec![LinkTicket {
        item: "i1".into(),
        key: "ACME-498".into(),
    }];
    let r = create_with(
        &w.ctx,
        "v1",
        CreateRequest {
            link,
            fields: fields(),
            ..CreateRequest::default()
        },
    )
    .await
    .unwrap();
    assert!(r.made.iter().any(|m| m.key == "ACME-498" && m.linked));
    let v = w.mem.voyage(TEAM, "v1").unwrap();
    assert!(v.items[0].ticket.as_ref().unwrap().linked);
    // The epic and the second story only.
    assert_eq!(w.jira.0.lock().unwrap().issues.len(), 3);
}

#[tokio::test]
async fn switching_from_jira_to_github_deletes_nothing_and_is_logged() {
    let w = world(voyage(3, jira_tracker())).await;
    create_with(
        &w.ctx,
        "v1",
        CreateRequest {
            fields: fields(),
            ..CreateRequest::default()
        },
    )
    .await
    .unwrap();
    {
        let mut v = w.mem.voyage(TEAM, "v1").unwrap();
        v.items[0].state = ItemState::Merged;
        w.mem
            .voyages
            .lock()
            .unwrap()
            .insert((TEAM.into(), "v1".into()), v);
    }
    let jira_before = w.jira.0.lock().unwrap().issues.len();
    let to = Tracker {
        github: true,
        github_repo: Some("acme/web".into()),
        ..Tracker::default()
    };
    let v = switch_with(
        &w.ctx,
        "v1",
        SwitchTracker {
            tracker: to.clone(),
            include_merged: false,
        },
    )
    .await
    .unwrap();
    assert_eq!(
        w.jira.0.lock().unwrap().issues.len(),
        jira_before,
        "nothing in Jira is touched"
    );
    {
        let g = w.github.0.lock().unwrap();
        assert_eq!(g.issues.len(), 3, "a parent and the two open items");
        assert!(g
            .issues
            .values()
            .skip(1)
            .all(|i| i["body"].as_str().unwrap().contains("Jira: [ACME-")));
    }
    assert_eq!(v.items[1].key, "acme/web#2");
    assert!(v.items[1].aliases.contains(&"ACME-513".to_string()));
    let d = w.mem.decisions();
    assert!(d.last().unwrap().text.starts_with("Tickets moved from Jira (ACME) to GitHub Issues (acme/web). Nothing was deleted. 2 tickets made"), "{}", d.last().unwrap().text);
    // Again, with merged items closed for the record.
    let v = switch_with(
        &w.ctx,
        "v1",
        SwitchTracker {
            tracker: to,
            include_merged: true,
        },
    )
    .await
    .unwrap();
    {
        let g = w.github.0.lock().unwrap();
        assert_eq!(g.issues.len(), 4);
        assert_eq!(
            g.issues.values().filter(|i| i["state"] == "closed").count(),
            1
        );
    }
    assert_eq!(v.items[0].key, "acme/web#4");
}

#[tokio::test]
async fn switching_to_coderhelm_only_stops_syncing() {
    let w = world(voyage(2, jira_tracker())).await;
    create_with(
        &w.ctx,
        "v1",
        CreateRequest {
            fields: fields(),
            ..CreateRequest::default()
        },
    )
    .await
    .unwrap();
    let v = switch_with(
        &w.ctx,
        "v1",
        SwitchTracker {
            tracker: Tracker::default(),
            include_merged: false,
        },
    )
    .await
    .unwrap();
    assert_eq!(v.sync.status, "off");
    assert_eq!(v.items[0].key, "ACME-512", "the ticket stays");
    assert!(w
        .mem
        .decisions()
        .last()
        .unwrap()
        .text
        .contains("Nothing was deleted"));
}

// ── Webhooks ────────────────────────────────────────────────────────────────

#[test]
fn jira_events_are_read_into_changes() {
    let p = json!({
        "webhookEvent": "jira:issue_updated",
        "issue": { "key": "ACME-512", "fields": {
            "summary": "Step 1", "description": { "type": "doc", "version": 1, "content": [{ "type": "paragraph", "content": [{ "type": "text", "text": "Also handle PO boxes." }] }] },
            "status": { "name": "In Review" }, "assignee": { "displayName": "Sam Lee" }, "labels": ["coderhelm"],
        } },
        "changelog": { "items": [
            { "field": "description" }, { "field": "Sprint", "toString": "Sprint 49" },
            { "field": "labels", "fromString": "x", "toString": "x coderhelm" },
        ] },
        "user": { "displayName": "Sam Lee" },
    });
    let c = jira_change(&p).unwrap();
    assert_eq!(c.key, "ACME-512");
    assert_eq!(c.title, None, "the summary didn't change");
    assert_eq!(
        c.text.as_deref().map(str::trim),
        Some("Also handle PO boxes.")
    );
    assert_eq!(c.sprint.as_deref(), Some("Sprint 49"));
    assert_eq!(c.label_added.as_deref(), Some("coderhelm"));
    assert!(!c.deleted && !c.by_coderhelm);
    let d = jira_change(&json!({ "webhookEvent": "jira:issue_deleted", "issue": { "key": "ACME-512", "fields": {} } })).unwrap();
    assert!(d.deleted);
}

#[test]
fn github_events_are_read_into_changes() {
    let p = json!({
        "action": "labeled", "label": { "name": "coderhelm" },
        "issue": { "number": 3, "title": "Step 2", "body": "x", "state": "open" },
        "repository": { "full_name": "Acme/Web" }, "sender": { "login": "dana-ortiz", "type": "User" },
    });
    let c = github_change(&p).unwrap();
    assert_eq!(c.key, "acme/web#3");
    assert_eq!(c.label_added.as_deref(), Some("coderhelm"));
    assert!(!c.by_coderhelm);
    let bot = json!({ "action": "labeled", "label": { "name": "coderhelm" }, "issue": { "number": 3 },
            "repository": { "full_name": "acme/web" }, "sender": { "login": "coderhelm[bot]", "type": "Bot" } });
    assert!(github_change(&bot).unwrap().by_coderhelm);
}

async fn made_github_world() -> World {
    let gh = Tracker {
        github: true,
        github_repo: Some("acme/web".into()),
        ..Tracker::default()
    };
    let w = world(voyage(2, gh)).await;
    create_with(&w.ctx, "v1", CreateRequest::default())
        .await
        .unwrap();
    w
}

#[tokio::test]
async fn an_early_label_is_taken_off_with_a_comment() {
    let w = made_github_world().await;
    // Item 2 waits on item 1: a person labels it early.
    Github::new(w.github.clone(), "tok")
        .add_labels("acme/web", 3, &["coderhelm".into()])
        .await
        .unwrap();
    let c = Change {
        tracker: "github".into(),
        key: "acme/web#3".into(),
        label_added: Some("coderhelm".into()),
        by: "dana-ortiz".into(),
        ..Change::default()
    };
    assert_eq!(on_change(&w.ctx, &c).await, Hook::Stop);
    {
        let g = w.github.0.lock().unwrap();
        assert!(g.issues[&("acme/web".to_string(), 3)]["labels"]
            .as_array()
            .unwrap()
            .is_empty());
        assert!(g
            .comments
            .iter()
            .any(|c| c.1 == 3 && c.3.contains("waits on other items")));
    }
    // Released by CoderHelm: the run starts the usual way.
    let mine = Change {
        by_coderhelm: true,
        ..c
    };
    assert_eq!(on_change(&w.ctx, &mine).await, Hook::Continue);
    // Not a voyage's issue.
    let other = Change {
        key: "acme/web#99".into(),
        ..Change::default()
    };
    assert_eq!(on_change(&w.ctx, &other).await, Hook::NotVoyage);
}

#[tokio::test]
async fn edits_update_the_item_and_scope_is_proposed() {
    let w = made_github_world().await;
    let v = w.mem.voyage(TEAM, "v1").unwrap();
    let text = sync::item_text(&v.items[0]);
    let edited = text.replace(
        "Step 1 of saved addresses, for signed-in shoppers.",
        "Step 1 of saved addresses, for every signed-in shopper.",
    );
    let c = Change {
        tracker: "github".into(),
        key: "acme/web#2".into(),
        text: Some(edited),
        title: Some("Step one of saved addresses".into()),
        by: "dana-ortiz".into(),
        ..Change::default()
    };
    assert_eq!(on_change(&w.ctx, &c).await, Hook::Stop);
    let v = w.mem.voyage(TEAM, "v1").unwrap();
    assert_eq!(v.items[0].title, "Step one of saved addresses");
    assert_eq!(
        v.items[0].brief,
        "Step 1 of saved addresses, for every signed-in shopper."
    );
    // Next, a new requirement: proposed, the item unchanged.
    let text = sync::item_text(&v.items[0]);
    let scope = text.replace(
        "every signed-in shopper.",
        "every signed-in shopper. Also handle PO boxes.",
    );
    let c = Change {
        text: Some(scope),
        title: None,
        ..c
    };
    on_change(&w.ctx, &c).await;
    let needs = w.ctx.sync.needs(TEAM, "v1").await.unwrap();
    assert_eq!(needs.len(), 1);
    assert_eq!(needs[0].kind, "scope_proposal");
    assert_eq!(
        w.mem.voyage(TEAM, "v1").unwrap().items[0].brief,
        "Step 1 of saved addresses, for every signed-in shopper."
    );
}

#[tokio::test]
async fn both_sides_edited_becomes_a_conflict() {
    let w = made_github_world().await;
    let mut v = w.mem.voyage(TEAM, "v1").unwrap();
    let theirs = sync::item_text(&v.items[0]).replace("for signed-in", "for all signed-in");
    v.items[0].brief = "Changed in CoderHelm.".into();
    w.mem
        .voyages
        .lock()
        .unwrap()
        .insert((TEAM.into(), "v1".into()), v);
    let c = Change {
        tracker: "github".into(),
        key: "acme/web#2".into(),
        text: Some(theirs),
        ..Change::default()
    };
    on_change(&w.ctx, &c).await;
    let needs = w.ctx.sync.needs(TEAM, "v1").await.unwrap();
    assert_eq!(needs[0].kind, "conflict");
    assert_eq!(
        needs[0].title,
        "acme/web#2 was edited in GitHub and in CoderHelm. Keep which?"
    );
}

#[tokio::test]
async fn a_deleted_ticket_removes_the_item_and_tells() {
    let w = made_github_world().await;
    let c = Change {
        tracker: "github".into(),
        key: "acme/web#3".into(),
        deleted: true,
        ..Change::default()
    };
    assert_eq!(on_change(&w.ctx, &c).await, Hook::Stop);
    let v = w.mem.voyage(TEAM, "v1").unwrap();
    assert_eq!(v.items[1].state, ItemState::Dropped);
    assert!(w
        .mem
        .decisions()
        .last()
        .unwrap()
        .text
        .starts_with("acme/web#3 was deleted in GitHub"));
    assert_eq!(
        w.ctx.sync.needs(TEAM, "v1").await.unwrap()[0].kind,
        "ticket_deleted"
    );
}

#[tokio::test]
async fn a_deleted_ticket_is_made_again_when_the_voyage_says_so() {
    let gh = Tracker {
        github: true,
        github_repo: Some("acme/web".into()),
        ..Tracker::default()
    };
    let mut v = voyage(1, gh);
    v.settings.on_deleted = common::voyage::DeletedTicket::Recreate;
    let w = world(v).await;
    create_with(&w.ctx, "v1", CreateRequest::default())
        .await
        .unwrap();
    let c = Change {
        tracker: "github".into(),
        key: "acme/web#2".into(),
        deleted: true,
        ..Change::default()
    };
    on_change(&w.ctx, &c).await;
    assert_eq!(w.github.0.lock().unwrap().issues.len(), 3);
    assert_eq!(w.mem.voyage(TEAM, "v1").unwrap().items[0].key, "acme/web#3");
}

#[tokio::test]
async fn status_and_assignee_follow_the_tracker() {
    let w = made_github_world().await;
    let c = Change {
        tracker: "github".into(),
        key: "acme/web#2".into(),
        status: Some("closed".into()),
        assignee: Some("sam-lee".into()),
        by: "sam-lee".into(),
        ..Change::default()
    };
    on_change(&w.ctx, &c).await;
    let v = w.mem.voyage(TEAM, "v1").unwrap();
    assert_eq!(v.items[0].assignee, "sam-lee");
    assert_eq!(
        v.items[0].state,
        ItemState::Waiting,
        "the merge decides done, not the tracker"
    );
    assert_eq!(
        v.sync.last_change,
        "Last change from GitHub: sam-lee moved acme/web#2 to closed in GitHub."
    );
}

// ── Old and new, both ways ──────────────────────────────────────────────────

#[tokio::test]
async fn an_old_jira_app_makes_nothing_and_says_it_needs_its_update() {
    let w = world(voyage(2, jira_tracker())).await;
    w.jira.0.lock().unwrap().old = true;
    let dry = create_with(
        &w.ctx,
        "v1",
        CreateRequest {
            dry_run: true,
            ..CreateRequest::default()
        },
    )
    .await
    .unwrap();
    let c = dry
        .checks
        .iter()
        .find(|c| c.text == "CoderHelm can read ACME")
        .unwrap();
    assert!(!c.ok);
    assert_eq!(c.why, common::voyage_sync::jira::OLD_APP);
    let r = create_with(
        &w.ctx,
        "v1",
        CreateRequest {
            fields: fields(),
            ..CreateRequest::default()
        },
    )
    .await
    .unwrap();
    assert!(r.made.is_empty());
    assert!(r
        .not_made
        .iter()
        .all(|n| n.reason == common::voyage_sync::jira::OLD_APP));
    assert!(w.jira.0.lock().unwrap().issues.is_empty());
    // The items keep their CoderHelm keys until the app is updated.
    let v = w.mem.voyage(TEAM, "v1").unwrap();
    assert_eq!(v.items[0].key, "HELM-11");
}

#[tokio::test]
async fn an_old_jira_app_event_still_syncs_by_comparing_text() {
    // An app from before plan tickets forwards no changelog, status or
    // self_generated: every field it sends is compared with the last sync.
    let w = world(voyage(1, jira_tracker())).await;
    create_with(
        &w.ctx,
        "v1",
        CreateRequest {
            fields: fields(),
            ..CreateRequest::default()
        },
    )
    .await
    .unwrap();
    let p = json!({
        "webhookEvent": "avi:jira:updated:issue",
        "issue": { "key": "ACME-512", "fields": { "summary": "Step one of saved addresses", "labels": [] } },
    });
    let c = jira_change(&p).unwrap();
    assert_eq!(c.status, None);
    assert!(!c.by_coderhelm);
    assert_eq!(on_change(&w.ctx, &c).await, Hook::Stop);
    assert_eq!(
        w.mem.voyage(TEAM, "v1").unwrap().items[0].title,
        "Step one of saved addresses"
    );
}

fn with_ticket(mut i: Item, tracker: &str, key: &str) -> Item {
    i.ticket = Some(common::voyage::TicketLink {
        tracker: tracker.into(),
        key: key.into(),
        url: String::new(),
        linked: true,
    });
    i
}

#[tokio::test]
async fn a_reassign_writes_the_jira_and_github_assignee_and_unassigned_clears_it() {
    let w = world(voyage(1, jira_tracker())).await;
    w.github.0.lock().unwrap().issues.insert(
        ("acme/web".into(), 7),
        json!({ "number": 7, "state": "open", "assignees": [] }),
    );
    let mut sam = with_ticket(item("a", "1.1", "Table", &[]), "jira", "ACME-12");
    sam.assignee = "Sam Lee".into();
    sam.assignee_id = "USER#sam".into();
    let nobody = with_ticket(item("b", "1.2", "API", &[]), "jira", "ACME-13");
    let mut gh = with_ticket(item("c", "1.3", "Picker", &[]), "github", "acme/web#7");
    gh.assignee = "Sam Lee".into();
    gh.assignee_id = "USER#sam".into();
    let logins: std::collections::BTreeMap<String, String> =
        [("USER#sam".to_string(), "sam-lee".to_string())].into();
    let accounts: std::collections::BTreeMap<String, Option<String>> =
        [("USER#sam".to_string(), Some("acct-sam-0002".to_string()))].into();
    let notes = push_assignees_with(&w.ctx, &[&sam, &nobody, &gh], &logins, &accounts).await;
    assert!(notes.is_empty(), "{notes:?}");
    assert_eq!(
        w.jira.0.lock().unwrap().assigns,
        vec![
            ("ACME-12".to_string(), Some("acct-sam-0002".to_string())),
            ("ACME-13".to_string(), None),
        ]
    );
    assert_eq!(
        w.github.0.lock().unwrap().issues[&("acme/web".to_string(), 7)]["assignees"],
        json!([{ "login": "sam-lee" }])
    );
    // Given to no one: GitHub's assignees are cleared too.
    gh.assignee.clear();
    gh.assignee_id.clear();
    let notes = push_assignees_with(&w.ctx, &[&gh], &logins, &accounts).await;
    assert!(notes.is_empty(), "{notes:?}");
    assert_eq!(
        w.github.0.lock().unwrap().issues[&("acme/web".to_string(), 7)]["assignees"],
        json!([])
    );
}

#[tokio::test]
async fn starts_after_rules_write_and_take_away_jira_links_and_a_refusal_is_a_note() {
    use crate::voyage_api::edits::RuleLink;
    let w = world(voyage(1, jira_tracker())).await;
    let add = RuleLink {
        add: true,
        blocked: "ACME-5".into(),
        blocker: "ACME-3".into(),
    };
    assert!(write_rule_links(&w.ctx, std::slice::from_ref(&add))
        .await
        .is_empty());
    assert_eq!(
        w.jira.0.lock().unwrap().links,
        vec![("ACME-3".to_string(), "ACME-5".to_string())]
    );
    let remove = RuleLink {
        add: false,
        ..add.clone()
    };
    assert!(write_rule_links(&w.ctx, &[remove]).await.is_empty());
    assert!(w.jira.0.lock().unwrap().links.is_empty());
    w.jira.0.lock().unwrap().refuse_op.insert(
        "link".into(),
        (403, "You do not have permission to link issues.".into()),
    );
    let notes = write_rule_links(&w.ctx, &[add]).await;
    assert_eq!(
        notes,
        vec![
            "ACME-5 waits on ACME-3 here; Jira didn't take the link: You do not have permission to link issues."
                .to_string()
        ]
    );
}
