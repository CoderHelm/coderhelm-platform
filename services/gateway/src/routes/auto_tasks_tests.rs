use super::*;
use crate::fake_aws;

const TEAM: &str = "TEAM#fernway";

fn issue(sender: Value) -> Value {
    json!({
        "action": "labeled",
        "sender": sender,
        "label": { "name": "needs-docs" },
        "repository": { "full_name": "fernway/storefront" },
        "issue": {
            "number": 12, "title": "Gift notes", "body": "Say where they print.",
            "user": { "login": "dana-r" },
            "labels": [{ "name": "bug" }, { "name": "needs-docs" }],
        },
    })
}

#[test]
fn a_persons_label_is_an_event_and_coderhelms_own_is_not() {
    let e = issue_labeled(&issue(json!({ "login": "dana-r", "type": "User" })), "d-1").unwrap();
    assert_eq!(e.kind, EventKind::IssueLabeled);
    assert_eq!(e.repo, "fernway/storefront");
    // Only the label put on now.
    assert_eq!(e.labels, ["needs-docs"]);
    assert_eq!(e.key, "label:d-1");
    assert_eq!(e.link, "https://github.com/fernway/storefront/issues/12");
    assert!(issue_labeled(
        &issue(json!({ "login": "coderhelm[bot]", "type": "Bot" })),
        "d-2"
    )
    .is_none());
    let mut other = issue(json!({ "login": "dana-r", "type": "User" }));
    other["action"] = json!("unlabeled");
    assert!(issue_labeled(&other, "d-3").is_none());
}

#[test]
fn only_a_merge_is_a_merge() {
    let pr = |action: &str, merged: bool| {
        json!({
            "action": action,
            "repository": { "full_name": "fernway/storefront" },
            "pull_request": {
                "number": 7, "merged": merged, "title": "Gift notes", "body": "",
                "user": { "login": "dana-r" }, "labels": [{ "name": "docs" }],
            },
        })
    };
    let e = pr_merged(&pr("closed", true)).unwrap();
    assert_eq!(e.labels, ["docs"]);
    // The same merge delivered twice is one event.
    assert_eq!(e.key, "merged:fernway/storefront#7");
    assert!(pr_merged(&pr("closed", false)).is_none());
    assert!(pr_merged(&pr("synchronize", true)).is_none());
}

fn task(trigger: Trigger) -> AutoTask {
    serde_json::from_value(json!({
        "id": "t1", "name": "Docs", "text": "Update the docs.",
        "repo": "fernway/storefront", "trigger": trigger, "on": true,
        "owner": "USER#dana", "owner_name": "Dana",
        "hook": "0123456789abcdef0123456789abcdef", "secret_sealed": "sealed",
        "secret_hint": "whsec_…abcd",
    }))
    .unwrap()
}

fn claims(sub: &str, role: &str) -> Claims {
    serde_json::from_value(json!({
        "sub": sub, "team_id": TEAM, "email": "x@fernway.example",
        "role": role, "exp": 0, "iat": 0,
    }))
    .unwrap()
}

#[test]
fn a_webhooks_address_is_its_owners_and_admins_to_see_and_its_secret_nobodys() {
    let t = task(Trigger::Webhook);
    let mine = view(&t, &claims("USER#dana", "member"));
    assert!(mine["hook_url"]
        .as_str()
        .unwrap()
        .ends_with("/webhooks/tasks/0123456789abcdef0123456789abcdef"));
    assert_eq!(mine["mine"], true);
    let theirs = view(&t, &claims("USER#sam", "member"));
    assert!(theirs.get("hook_url").is_none() && theirs.get("hook").is_none());
    assert_eq!(theirs["can_stop"], false);
    let admins = view(&t, &claims("USER#sam", "admin"));
    assert_eq!(admins["can_stop"], true);
    assert_eq!(admins["mine"], false);
    for v in [mine, theirs, admins] {
        assert!(!v.to_string().contains("sealed"), "{v}");
    }
}

#[test]
fn only_the_owner_changes_a_task() {
    let t = task(Trigger::Webhook);
    assert!(owner_only(&t, &claims("USER#dana", "member")).is_ok());
    assert_eq!(
        owner_only(&t, &claims("USER#sam", "owner")).unwrap_err().0,
        StatusCode::FORBIDDEN
    );
    assert!(owner_or_admin(&t, &claims("USER#sam", "admin")).is_ok());
    assert!(owner_or_admin(&t, &claims("USER#sam", "member")).is_err());
}

#[tokio::test]
async fn an_unsigned_call_or_a_wrong_address_starts_nothing() {
    let f = fake_aws::start().await;
    let s = fake_aws::state(&f.url);
    let hook = "0123456789abcdef0123456789abcdef".to_string();
    // No headers at all.
    let (code, _) = call(
        State(s.clone()),
        Path(hook.clone()),
        HeaderMap::new(),
        Bytes::from_static(b"{}"),
    )
    .await;
    assert_eq!(code, StatusCode::UNAUTHORIZED);
    // Headers, for an address no task has.
    let mut h = HeaderMap::new();
    h.insert(sign::ID_HEADER, "m1".parse().unwrap());
    h.insert(sign::TIMESTAMP_HEADER, "1".parse().unwrap());
    h.insert(sign::SIGNATURE_HEADER, "v1,AAAA".parse().unwrap());
    let (code, _) = call(State(s), Path(hook), h, Bytes::from_static(b"{}")).await;
    assert_eq!(code, StatusCode::UNAUTHORIZED);
    assert!(f.store.sent().is_empty());
}
