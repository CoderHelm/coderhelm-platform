//! The store in memory, keys, and the order rules a voyage writes.
//! Invented data only.

use super::*;
use crate::order_rules::{MemoryRules, RuleKind};
use crate::voyage::{Dep, Settings};

const T: &str = "TEAM#acme";

fn voyage(id: &str) -> Voyage {
    serde_json::from_value(serde_json::json!({
        "id": id,
        "title": "Saved addresses at checkout",
        "goal": "Signed-in shoppers check out without typing an address again.",
        "state": "breakdown",
        "owner": "USER#dana",
        "owner_name": "Dana Ortiz",
        "repos": ["acme/web", "acme/api"],
        "settings": Settings::default(),
        "created_at": "2026-12-07T14:02:11Z",
    }))
    .unwrap()
}

fn milestone(id: &str, n: u32) -> Milestone {
    serde_json::from_value(serde_json::json!({"id": id, "n": n, "title": format!("Milestone {n}")}))
        .unwrap()
}

fn item(id: &str, ms: &str, order: u32, key: &str, deps: &[(&str, Condition)]) -> Item {
    let mut i: Item = serde_json::from_value(serde_json::json!({
        "id": id, "n": format!("1.{order}"), "key": key, "milestone_id": ms,
        "title": format!("Item {id}"), "repo": "acme/web", "order": order,
    }))
    .unwrap();
    i.depends_on = deps
        .iter()
        .map(|(d, c)| Dep {
            item: d.to_string(),
            condition: *c,
            why: String::new(),
        })
        .collect();
    i
}

fn full() -> Voyage {
    let mut v = voyage("V1");
    v.milestones = vec![milestone("M2", 2), milestone("M1", 1)];
    v.items = vec![
        item("I3", "M2", 1, "HELM-3", &[("I1", Condition::Merged)]),
        item("I2", "M1", 2, "HELM-2", &[("I1", Condition::OnStaging)]),
        item("I1", "M1", 1, "HELM-1", &[]),
    ];
    v
}

#[tokio::test]
async fn a_voyage_round_trips_in_order() {
    let s = MemoryVoyages::default();
    save_new(&s, T, &full()).await.unwrap();
    let v = load(&s, T, "V1").await.unwrap().unwrap();
    assert_eq!(
        v.milestones
            .iter()
            .map(|m| m.id.as_str())
            .collect::<Vec<_>>(),
        ["M1", "M2"]
    );
    assert_eq!(
        v.items.iter().map(|i| i.id.as_str()).collect::<Vec<_>>(),
        ["I1", "I2", "I3"]
    );
    assert_eq!(v.title, "Saved addresses at checkout");
    // The same id again is refused, and a plain plan is not a voyage.
    assert!(matches!(
        save_new(&s, T, &full()).await,
        Err(StoreError::Refused(_))
    ));
    assert_eq!(load(&s, T, "P9").await.unwrap(), None);
    // The list reads voyage rows only.
    let all = list(&s, T).await.unwrap();
    assert_eq!(all.len(), 1);
    assert!(all[0].items.is_empty());
}

#[tokio::test]
async fn item_rows_read_as_plan_tasks() {
    let s = MemoryVoyages::default();
    let mut v = full();
    v.items[0].state = ItemState::Waiting;
    v.items[0].depends_on.push(Dep {
        item: "I2".into(),
        condition: Condition::InProduction,
        why: String::new(),
    });
    save_new(&s, T, &v).await.unwrap();
    let sk = item_sk("V1", "I3");
    assert_eq!(s.attr(T, &sk, "status"), Some(Attr::S("waiting".into())));
    assert_eq!(s.attr(T, &sk, "depends_on"), Some(Attr::S("I1".into())));
    assert_eq!(
        s.attr(T, &sk, "depends_on_all"),
        Some(Attr::L(vec!["I1".into(), "I2@in_production".into()]))
    );
    assert_eq!(
        s.attr(T, &plan_sk("V1"), "kind"),
        Some(Attr::S("voyage".into()))
    );
}

#[tokio::test]
async fn patches_retry_and_never_lose_a_write() {
    let s = MemoryVoyages::default();
    save_new(&s, T, &full()).await.unwrap();
    let (v, _) = patch(&s, T, "V1", |v| v.priority = 2).await.unwrap();
    assert_eq!(v.priority, 2);
    let (_, rev) = load_head(&s, T, "V1").await.unwrap().unwrap();
    // A stale write is refused by the store itself.
    let stale = head_row(&v, rev).unwrap();
    assert!(!s.put(T, &stale, Some(rev - 1)).await.unwrap());
    let (i, _) = patch_item(&s, T, "V1", "I1", |i| i.title = "Store addresses".into())
        .await
        .unwrap();
    assert_eq!(i.title, "Store addresses");
    assert!(matches!(
        patch_item(&s, T, "V1", "nope", |_| ()).await,
        Err(StoreError::NotFound)
    ));
}

#[tokio::test]
async fn children_save_patch_and_remove() {
    let s = MemoryVoyages::default();
    save_new(&s, T, &voyage("V1")).await.unwrap();
    let q: Question = serde_json::from_value(serde_json::json!({
        "id": "q1", "text": "Copy past addresses?", "asked_at": "2026-12-08T10:00:00Z"
    }))
    .unwrap();
    save_question(&s, T, "V1", &q).await.unwrap();
    patch_question(&s, T, "V1", "q1", |q| q.answer = Some("o1".into()))
        .await
        .unwrap();
    let src: Source = serde_json::from_value(serde_json::json!({
        "id": "s1", "kind": "markdown", "name": "spec.md", "status": "read",
        "added_by": "Dana Ortiz", "added_at": "2026-12-07T14:02:11Z"
    }))
    .unwrap();
    save_source(&s, T, "V1", &src).await.unwrap();
    save_milestone(&s, T, "V1", &milestone("M1", 1))
        .await
        .unwrap();
    let v = load(&s, T, "V1").await.unwrap().unwrap();
    assert_eq!(v.questions[0].answer.as_deref(), Some("o1"));
    assert_eq!(v.sources.len(), 1);
    assert_eq!(v.milestones.len(), 1);
    remove_source(&s, T, "V1", "s1").await.unwrap();
    remove_question(&s, T, "V1", "q1").await.unwrap();
    remove_milestone(&s, T, "V1", "M1").await.unwrap();
    let v = load(&s, T, "V1").await.unwrap().unwrap();
    assert!(v.sources.is_empty() && v.questions.is_empty() && v.milestones.is_empty());
}

fn decision(text: &str, at: &str) -> Decision {
    serde_json::from_value(serde_json::json!({
        "id": "", "kind": "answer", "text": text, "by": "USER#dana",
        "by_name": "Dana Ortiz", "at": at
    }))
    .unwrap()
}

#[tokio::test]
async fn decisions_newest_first_with_a_word_search() {
    let s = MemoryVoyages::default();
    for (t, at) in [
        (
            "Only the last 12 months of addresses",
            "2026-12-08T10:00:00Z",
        ),
        (
            "Split 2.3 into the form and the list",
            "2026-12-09T10:00:00Z",
        ),
        (
            "Household addresses are out of scope",
            "2026-12-10T10:00:00Z",
        ),
    ] {
        add_decision(&s, T, "V1", decision(t, at)).await.unwrap();
    }
    let all = decisions(&s, T, "V1", None, 50).await.unwrap();
    assert_eq!(all.len(), 3);
    assert!(all[0].text.starts_with("Household"));
    assert!(!all[0].id.is_empty());
    let hit = decisions(&s, T, "V1", Some("ADDRESSES months"), 50)
        .await
        .unwrap();
    assert_eq!(hit.len(), 1);
    assert!(hit[0].text.starts_with("Only"));
    assert_eq!(decisions(&s, T, "V1", None, 1).await.unwrap().len(), 1);
    assert_eq!(decision_count(&s, T, "V1").await.unwrap(), 3);
    // Another voyage's log is apart.
    assert!(decisions(&s, T, "V2", None, 50).await.unwrap().is_empty());
}

#[tokio::test]
async fn events_since_a_time() {
    let s = MemoryVoyages::default();
    for at in [
        "2026-12-12T09:00:00Z",
        "2026-12-13T09:00:00Z",
        "2026-12-14T09:00:00Z",
    ] {
        let e: Event = serde_json::from_value(serde_json::json!({
            "at": at, "kind": "merged", "title": "HELM-1 merged"
        }))
        .unwrap();
        add_event(&s, T, "V1", e).await.unwrap();
    }
    let got = events_since(&s, T, "V1", "2026-12-13T00:00:00Z")
        .await
        .unwrap();
    assert_eq!(got.len(), 2);
    assert_eq!(got[0].at, "2026-12-13T09:00:00Z");
    assert_eq!(events_since(&s, T, "V1", "").await.unwrap().len(), 3);
}

#[tokio::test]
async fn helm_keys_count_up_with_the_teams_prefix() {
    let s = MemoryVoyages::default();
    assert_eq!(next_helm_key(&s, T).await.unwrap(), "HELM-1");
    assert_eq!(next_helm_key(&s, T).await.unwrap(), "HELM-2");
    s.set_settings(
        T,
        TeamSettings {
            key_prefix: Some("ship".into()),
            ..TeamSettings::default()
        },
    );
    assert_eq!(next_helm_key(&s, T).await.unwrap(), "SHIP-3");
    // A prefix that is one of the team's Jira projects is never used.
    s.set_settings(
        T,
        TeamSettings {
            key_prefix: Some("ACME".into()),
            jira_projects: vec!["ACME".into(), "HELM".into()],
            ..TeamSettings::default()
        },
    );
    assert_eq!(next_helm_key(&s, T).await.unwrap(), "CHELM-4");
    // Another team counts on its own.
    assert_eq!(next_helm_key(&s, "TEAM#other").await.unwrap(), "HELM-1");
    let mut v = full();
    v.items[1].key.clear();
    s.set_settings(T, TeamSettings::default());
    let changed = ensure_keys(&s, T, &mut v).await.unwrap();
    assert_eq!(changed, vec!["I2".to_string()]);
    assert_eq!(v.items[1].key, "HELM-5");
}

#[test]
fn the_team_default_budget() {
    assert_eq!(
        TeamSettings::default().default_budget(),
        DEFAULT_TOKEN_BUDGET
    );
    let t = TeamSettings {
        token_budget: Some(9),
        ..TeamSettings::default()
    };
    assert_eq!(t.default_budget(), 9);
}

#[tokio::test]
async fn a_voyage_writes_one_rule_per_edge() {
    let rules = MemoryRules::default();
    let v = full();
    let refused = sync_rules(&rules, T, &v, &|_| None).await.unwrap();
    assert!(refused.is_empty());
    let mut all = rules.all(T);
    all.sort_by(|a, b| a.id.cmp(&b.id));
    assert_eq!(
        all.iter().map(|r| r.id.as_str()).collect::<Vec<_>>(),
        ["plan-V1-I2-I1", "plan-V1-I3-I1"]
    );
    let staging = &all[0];
    assert_eq!(staging.subject_key, "HELM-2");
    assert_eq!(staging.object_key.as_deref(), Some("HELM-1"));
    assert_eq!(staging.condition, Some(Condition::OnStaging));
    assert_eq!(staging.kind, RuleKind::StartAfter);
    assert_eq!(staging.source, RuleSource::Plan);
    // An edge removed in the voyage goes from the store.
    let mut v2 = v.clone();
    v2.items[1].depends_on.clear();
    sync_rules(&rules, T, &v2, &|_| None).await.unwrap();
    assert_eq!(rules.all(T).len(), 1);
    // Abandoning drops them all.
    assert_eq!(drop_rules(&rules, T, "V1").await.unwrap(), 1);
    assert!(rules.all(T).is_empty());
}

#[tokio::test]
async fn a_new_key_keeps_the_old_one_and_moves_its_rules() {
    let s = MemoryVoyages::default();
    let rules = MemoryRules::default();
    let v = full();
    save_new(&s, T, &v).await.unwrap();
    sync_rules(&rules, T, &v, &|_| None).await.unwrap();
    // A person's rule on the old key too.
    let mine = order_rules::draft_to_rule(
        &order_rules::Draft {
            subject_key: "ACME-40".into(),
            kind: Some(RuleKind::StartAfter),
            object_key: Some("HELM-1".into()),
            ..order_rules::Draft::default()
        },
        RuleSource::Person,
        true,
        "USER#sam",
        1,
    )
    .unwrap();
    order_rules::add(&rules, T, mine.clone(), &[])
        .await
        .unwrap();

    let got = rekey(&s, &rules, T, "V1", "I1", "acme/web#212")
        .await
        .unwrap();
    assert_eq!(got.key, "acme/web#212");
    assert_eq!(got.aliases, vec!["HELM-1".to_string()]);
    let all = rules.all(T);
    assert_eq!(all.len(), 3);
    assert!(all
        .iter()
        .all(|r| r.object_key.as_deref() == Some("acme/web#212")));
    // The plan's ids stay; the person's rule gets the id of its new keys.
    assert!(all.iter().any(|r| r.id == "plan-V1-I2-I1"));
    assert!(!all.iter().any(|r| r.id == mine.id));
    // A bad key is refused and changes nothing.
    assert!(matches!(
        rekey(&s, &rules, T, "V1", "I1", "not a key").await,
        Err(StoreError::Refused(_))
    ));
    // The same key again is nothing.
    let again = rekey(&s, &rules, T, "V1", "I1", "Acme/Web#212")
        .await
        .unwrap();
    assert_eq!(again.aliases.len(), 1);
}

#[tokio::test]
async fn requirements_live_in_their_own_rows() {
    let s = MemoryVoyages::default();
    let mut v = voyage("V9");
    v.requirements = (1..=12)
        .map(|n| crate::voyage::Requirement {
            id: format!("R{n}"),
            text: format!("Requirement {n}"),
            source_id: "S1".into(),
            anchor: "§1".into(),
            covered_by: vec![],
        })
        .collect();
    save_new(&s, T, &v).await.unwrap();
    // The voyage row holds none of them.
    let (head, _) = load_head(&s, T, "V9").await.unwrap().unwrap();
    assert!(head.requirements.is_empty());
    let got = load(&s, T, "V9").await.unwrap().unwrap();
    let ids: Vec<&str> = got.requirements.iter().map(|r| r.id.as_str()).collect();
    assert_eq!(ids[..3], ["R1", "R2", "R3"]);
    assert_eq!(ids.last(), Some(&"R12"));
    // Writing a shorter list removes the rows it no longer has.
    save_requirements(&s, T, "V9", &got.requirements[..2])
        .await
        .unwrap();
    let got = load(&s, T, "V9").await.unwrap().unwrap();
    assert_eq!(got.requirements.len(), 2);
    // A head written with requirements (older voyages) still reads them back.
    save_requirements(&s, T, "V9", &[]).await.unwrap();
    let mut old = got.clone();
    old.requirements = got.requirements.clone();
    let row = Row {
        doc: serde_json::to_string(&old).unwrap(),
        ..head_row(&old, 9).unwrap()
    };
    s.put(T, &row, None).await.unwrap();
    assert_eq!(
        load(&s, T, "V9").await.unwrap().unwrap().requirements.len(),
        2
    );
}

#[tokio::test]
async fn an_item_reopened_after_merging_no_longer_reads_as_merged() {
    let s = MemoryVoyages::default();
    save_new(&s, T, &full()).await.unwrap();
    let sk = item_sk("V1", "I1");
    patch_item(&s, T, "V1", "I1", |i| i.state = ItemState::Merged)
        .await
        .unwrap();
    assert_eq!(s.attr(T, &sk, "state"), Some(Attr::S("merged".into())));
    // Reopened in Jira: what waits on it must wait again.
    patch_item(&s, T, "V1", "I1", |i| i.state = ItemState::Waiting)
        .await
        .unwrap();
    assert_eq!(s.attr(T, &sk, "state"), Some(Attr::S(String::new())));
}
