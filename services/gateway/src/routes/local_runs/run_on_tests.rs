//! "Run on" on the gateway, against the AWS stand-in: the menu an action
//! shows (who may pick which machine, and why one can't be picked), and
//! each source of work that isn't a ticket taking a machine choice only
//! from an admin or the machine's owner, and only with the owner's consent
//! for that kind. Invented data only.

use axum::extract::{Query, State};
use axum::http::StatusCode;
use axum::{Extension, Json};
use runner_api::machines::PersonSettings;
use runner_api::team_work::WorkKind;
use serde_json::Value;

use super::tests::{claims, enrol, read, setup, ADMIN, PRIYA, SAM, TEAM};
use super::{dash, tables};

async fn priya_settings(
    state: &std::sync::Arc<crate::AppState>,
    f: impl FnOnce(&mut PersonSettings),
) {
    let t = tables(state);
    let mut s = t.settings_of(TEAM, PRIYA).await.unwrap();
    let v = s.version;
    f(&mut s);
    assert_eq!(
        t.save_settings(TEAM, PRIYA, &s, v).await.unwrap(),
        common::local_runs::store::Write::Done
    );
}

async fn menu(
    state: &std::sync::Arc<crate::AppState>,
    who: crate::models::Claims,
    kind: &str,
) -> (StatusCode, Value) {
    read(
        dash::run_on(
            State(state.clone()),
            Extension(who),
            Query(dash::RunOnQuery {
                kind: kind.into(),
                repo: None,
            }),
        )
        .await,
    )
    .await
}

fn values(v: &Value) -> Vec<(String, bool)> {
    v["options"]
        .as_array()
        .unwrap()
        .iter()
        .map(|o| {
            (
                o["value"].as_str().unwrap().to_string(),
                o["disabled"].as_bool().unwrap(),
            )
        })
        .collect()
}

#[tokio::test]
async fn the_menu_shows_each_person_only_the_places_they_may_pick() {
    let (_f, state) = setup().await;
    let (_, _, device) = enrol(&state, "Priya's MacBook").await;
    let mac = format!("machine:{device}");
    priya_settings(&state, |s| {
        s.team_work.insert(device.clone(), vec![WorkKind::Security]);
    })
    .await;
    let admin = claims(ADMIN, "admin", Some("dana-k"));

    // An admin: the cloud (the team's default) and Priya's machine.
    let (s, v) = menu(&state, admin.clone(), "security").await;
    assert_eq!(s, StatusCode::OK, "{v}");
    assert_eq!(v["can_choose"], true);
    assert_eq!(v["default"], "cloud");
    assert_eq!(
        values(&v),
        vec![("cloud".to_string(), false), (mac.clone(), false)]
    );
    assert_eq!(v["options"][0]["default"], true);
    assert_eq!(v["options"][1]["group"], "team");

    // Alerts aren't allowed there: shown, with why, and can't be picked.
    let (_, v) = menu(&state, admin, "alert").await;
    assert_eq!(values(&v)[1], (mac.clone(), true));
    assert_eq!(
        v["options"][1]["why"],
        // The stand-in's member name is her login.
        "priya-raman hasn't allowed alerts on this Priya's MacBook"
    );

    // Priya: her own machine, under hers.
    let (_, v) = menu(
        &state,
        claims(PRIYA, "member", Some("priya-raman")),
        "security",
    )
    .await;
    assert_eq!(v["options"][1]["group"], "mine");
    assert_eq!(v["options"][1]["label"], "Priya's MacBook");

    // Sam, a member without a machine: the default only.
    let (_, v) = menu(&state, claims(SAM, "member", None), "security").await;
    assert_eq!(v["can_choose"], false);
    assert_eq!(values(&v), vec![("cloud".to_string(), false)]);

    // A kind the server doesn't know.
    let (s, _) = menu(&state, claims(SAM, "member", None), "everything").await;
    assert_eq!(s, StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn each_source_takes_a_machine_only_from_an_admin_or_its_owner_with_consent() {
    let (_f, state) = setup().await;
    let (_, _, device) = enrol(&state, "Priya's MacBook").await;
    let w = format!("machine:{device}");
    let admin = claims(ADMIN, "admin", Some("dana-k"));
    let sam = claims(SAM, "member", None);
    let sources = [
        WorkKind::Security,
        WorkKind::AwsVulnerability,
        WorkKind::Alert,
        WorkKind::FlakyTest,
        WorkKind::CiAndReview,
    ];
    // No consent yet: every source refuses the machine, saying why.
    for k in sources {
        let e = super::route_of_where(&state, &admin, Some(&w), k)
            .await
            .unwrap_err();
        assert!(e.contains("hasn't allowed"), "{k:?}: {e}");
        assert_eq!(
            crate::routes::security::refused_where(&e).0,
            StatusCode::BAD_REQUEST
        );
    }
    priya_settings(&state, |s| {
        s.team_work.insert(device.clone(), sources.to_vec());
    })
    .await;
    for k in sources {
        // The admin's choice becomes the run's one-off route, with its words.
        let c = super::route_of_where(&state, &admin, Some(&w), k)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            common::local_runs::team_route::machine_of(&c.route).map(|(d, _)| d.to_string()),
            Some(device.clone()),
            "{k:?}"
        );
        assert_eq!(c.label, "priya-raman's Priya's MacBook");
        // A member who isn't its owner: refused, as a permission.
        let e = super::route_of_where(&state, &sam, Some(&w), k)
            .await
            .unwrap_err();
        assert!(e.starts_with("Only an admin"), "{k:?}: {e}");
        assert_eq!(
            crate::routes::security::refused_where(&e).0,
            StatusCode::FORBIDDEN
        );
        // The cloud from anyone; nothing chosen leaves the team's row.
        assert_eq!(
            super::route_of_where(&state, &sam, Some("cloud"), k)
                .await
                .unwrap()
                .map(|c| c.route),
            Some("cloud".to_string())
        );
        assert_eq!(
            super::route_of_where(&state, &sam, None, k).await.unwrap(),
            None
        );
    }
    // Her own machine, from Priya herself.
    let c = super::route_of_where(
        &state,
        &claims(PRIYA, "member", Some("priya-raman")),
        Some(&w),
        WorkKind::Security,
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(c.label, "Priya's MacBook");
    // A `where` the server doesn't know.
    assert!(
        super::route_of_where(&state, &admin, Some("somewhere"), WorkKind::Alert)
            .await
            .is_err()
    );
}

#[tokio::test]
async fn a_security_fix_on_a_machine_without_consent_is_refused_before_anything_starts() {
    let (f, state) = setup().await;
    let (_, _, device) = enrol(&state, "Priya's MacBook").await;
    let body: crate::routes::security::FixBody = serde_json::from_value(serde_json::json!({
        "finding_ids": ["f1"],
        "where": format!("machine:{device}"),
    }))
    .unwrap();
    let r = crate::routes::security::fix(
        State(state.clone()),
        Extension(claims(ADMIN, "admin", Some("dana-k"))),
        Json(body),
    )
    .await;
    let (code, v) = r.unwrap_err();
    assert_eq!(code, StatusCode::BAD_REQUEST, "{}", v.0);
    assert!(v.0["error"].as_str().unwrap().contains("hasn't allowed"));
    assert!(f.store.sent().is_empty(), "nothing was queued");
}

#[test]
fn where_reads_cloud_a_machine_or_the_teams_default() {
    use super::{where_asked, WhereAsked};
    assert_eq!(where_asked(None), Ok(WhereAsked::Default));
    assert_eq!(where_asked(Some(" ")), Ok(WhereAsked::Default));
    assert_eq!(where_asked(Some("default")), Ok(WhereAsked::Default));
    assert_eq!(where_asked(Some("cloud")), Ok(WhereAsked::Cloud));
    assert_eq!(
        where_asked(Some("machine:dev-sam")),
        Ok(WhereAsked::Machine("dev-sam"))
    );
    assert!(where_asked(Some("machine:")).is_err());
    assert!(where_asked(Some("local")).is_err());
}

#[test]
fn the_mcp_fix_tool_calls_each_sources_own_route_with_where() {
    let f = |s, w| crate::mcp_server::fix_call(s, "abc1", w, None).unwrap();
    let (p, b) = f("security", Some("machine:dev-sam"));
    assert_eq!(p, "/api/security/fix");
    assert_eq!(
        b,
        serde_json::json!({ "finding_ids": ["abc1"], "where": "machine:dev-sam" })
    );
    assert_eq!(
        f("infrastructure", None).0,
        "/api/security/infrastructure/findings/abc1/fix"
    );
    assert_eq!(f("log", Some("cloud")).0, "/api/log-findings/abc1/fix");
    assert_eq!(f("test", None).0, "/api/tests/abc1/fix");
    assert_eq!(f("test_removal", None).0, "/api/tests/abc1/remove");
    let (p, b) = f("for_you", Some("cloud"));
    assert_eq!(p, "/api/foryou/act");
    assert_eq!(
        b,
        serde_json::json!({ "key": "abc1", "op": "fix", "where": "cloud" })
    );
    assert!(crate::mcp_server::fix_call("billing", "abc1", None, None).is_err());
}
