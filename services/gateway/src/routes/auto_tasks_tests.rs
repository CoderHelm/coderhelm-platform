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
    // Who put the label on decides, whoever wrote the issue.
    let mut strangers = issue(json!({ "login": "sam-w", "type": "User" }));
    strangers["issue"]["user"]["login"] = json!("passer-by");
    let e = issue_labeled(&strangers, "d-9").unwrap();
    assert_eq!((e.author.as_str(), e.by.as_str()), ("passer-by", "sam-w"));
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
    let mut by_sam = pr("closed", true);
    by_sam["pull_request"]["merged_by"] = json!({ "login": "sam-w" });
    assert_eq!(pr_merged(&by_sam).unwrap().by, "sam-w");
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

#[tokio::test]
async fn a_signed_call_starts_once_and_a_copy_or_a_changed_one_never() {
    let f = fake_aws::start().await;
    let s = fake_aws::state(&f.url);
    let kv = kv(&s);
    let mut t = task(Trigger::Webhook);
    let (secret, sealed) = endpoint::fresh_secret(&kms(&s), TEAM, &t.id).await.unwrap();
    t.secret_sealed = sealed;
    at::put(&kv, TEAM, &t, Expect::Any).await.unwrap();
    at::put_hook(&kv, &t.hook, TEAM, &t.id).await.unwrap();
    let on = at::Switch {
        on: true,
        ..Default::default()
    };
    at::set_switch(&kv, TEAM, &on).await.unwrap();
    let now = chrono::Utc::now().timestamp();
    let body = br#"{"order":7}"#;
    let send = |id: &str, stamp: i64, signed_at: i64, body: &'static [u8]| {
        let sig = sign::signature(&secret, id, signed_at, br#"{"order":7}"#).unwrap();
        let mut h = HeaderMap::new();
        h.insert(sign::ID_HEADER, id.parse().unwrap());
        h.insert(sign::TIMESTAMP_HEADER, stamp.to_string().parse().unwrap());
        h.insert(sign::SIGNATURE_HEADER, format!("v1,{sig}").parse().unwrap());
        call(
            State(s.clone()),
            Path(t.hook.clone()),
            h,
            Bytes::from_static(body),
        )
    };
    // A timestamp or a body that isn't the signed one, and one too old.
    for r in [
        send("m1", now, now - 1, body).await,
        send("m1", now, now, br#"{"order":8}"#).await,
        send("m1", now - 301, now - 301, body).await,
    ] {
        assert_eq!(r.0, StatusCode::UNAUTHORIZED);
    }
    assert!(f.store.sent().is_empty());
    assert_eq!(send("m1", now, now, body).await.0, StatusCode::ACCEPTED);
    // The same call again, as it was or signed anew.
    assert_eq!(send("m1", now, now, body).await.0, StatusCode::CONFLICT);
    assert_eq!(
        send("m1", now + 5, now + 5, body).await.0,
        StatusCode::CONFLICT
    );
    assert_eq!(f.store.sent().len(), 1);
}
