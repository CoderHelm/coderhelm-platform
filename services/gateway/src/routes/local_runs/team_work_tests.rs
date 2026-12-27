//! "Where work runs" on the gateway, against the AWS stand-in: team work is
//! offered to a machine only while its owner allows that kind there (with
//! their own tickets off too), a claim after the owner turned it off goes to
//! the cloud, the admin's table refuses a machine without consent and says
//! when an owner turns a kind off, and a person can only consent for their
//! own machines. Invented data only.

use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::{Extension, Json};
use common::local_runs::store::Work;
use common::messages::WorkerMessage;
use runner_api::machines::PersonSettings;
use runner_api::run::ClaimRequest;
use runner_api::team_work::{KindRoute, Place, WorkKind, WorkRoutesSave};
use serde_json::Value;

use super::tests::{
    bearer, beat, claims, enrol, poll, read, seed_run, setup, ADMIN, PRIYA, SAM, TEAM,
};
use super::{dash, runner, tables};

async fn as_team_work(
    state: &std::sync::Arc<crate::AppState>,
    run: &str,
    device: &str,
    kind: WorkKind,
) {
    let t = tables(state);
    let w = t.work(TEAM, PRIYA, run).await.unwrap().unwrap();
    t.put_work(&Work {
        team_kind: Some(kind),
        team_line: runner_api::team_work::line(kind, "Bump lodash", "Dana K"),
        target_device: device.into(),
        ..w
    })
    .await
    .unwrap();
}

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

fn offered(v: &Value) -> Vec<String> {
    v["offers"]
        .as_array()
        .map(|a| {
            a.iter()
                .filter_map(|o| o["run_id"].as_str().map(str::to_string))
                .collect()
        })
        .unwrap_or_default()
}

#[tokio::test]
async fn team_work_is_offered_only_for_the_kinds_its_owner_allows_on_that_machine() {
    let (f, state) = setup().await;
    let (tok, _, device) = enrol(&state, "Priya's MacBook").await;
    seed_run(&f, &state, "RUN_SEC", "SEC-3F2A9C01B7DE").await;
    as_team_work(&state, "RUN_SEC", &device, WorkKind::Security).await;
    // Her own tickets off.
    priya_settings(&state, |s| s.on = false).await;

    // No consent: nothing.
    let (_, v) = poll(&state, &tok, beat()).await;
    assert!(offered(&v).is_empty(), "{v}");
    // Consent for another kind, or on another machine: nothing.
    priya_settings(&state, |s| {
        s.team_work.insert(device.clone(), vec![WorkKind::Alert]);
        s.team_work
            .insert("dev-other".into(), vec![WorkKind::Security]);
    })
    .await;
    let (_, v) = poll(&state, &tok, beat()).await;
    assert!(offered(&v).is_empty(), "{v}");
    // Consent for security fixes here: offered, marked as team work.
    priya_settings(&state, |s| {
        s.team_work.insert(device.clone(), vec![WorkKind::Security]);
    })
    .await;
    let (_, v) = poll(&state, &tok, beat()).await;
    assert_eq!(offered(&v), vec!["RUN_SEC".to_string()], "{v}");
    assert_eq!(v["offers"][0]["team_kind"], "security");
    assert_eq!(v["person"]["team_work"], serde_json::json!(["security"]));
}

#[tokio::test]
async fn her_own_tickets_stay_off_while_team_work_is_on() {
    let (f, state) = setup().await;
    let (tok, _, device) = enrol(&state, "Priya's MacBook").await;
    seed_run(&f, &state, "RUN_OWN", "SHOP-412").await;
    priya_settings(&state, |s| {
        s.on = false;
        s.team_work.insert(device.clone(), WorkKind::ALL.to_vec());
    })
    .await;
    let (_, v) = poll(&state, &tok, beat()).await;
    assert!(
        offered(&v).is_empty(),
        "her own ticket isn't team work: {v}"
    );
}

#[tokio::test]
async fn team_work_goes_only_to_the_machine_it_was_routed_to() {
    let (f, state) = setup().await;
    let (tok_a, _, a) = enrol(&state, "Priya's MacBook").await;
    let (tok_b, _, b) = enrol(&state, "Priya's Mac Studio").await;
    seed_run(&f, &state, "RUN_SEC", "SEC-1").await;
    as_team_work(&state, "RUN_SEC", &b, WorkKind::Security).await;
    priya_settings(&state, |s| {
        s.team_work.insert(a.clone(), vec![WorkKind::Security]);
        s.team_work.insert(b.clone(), vec![WorkKind::Security]);
    })
    .await;
    let (_, v) = poll(&state, &tok_a, beat()).await;
    assert!(offered(&v).is_empty(), "{v}");
    let (_, v) = poll(&state, &tok_b, beat()).await;
    assert_eq!(offered(&v), vec!["RUN_SEC".to_string()], "{v}");
}

#[tokio::test]
async fn a_claim_after_the_owner_turned_the_kind_off_goes_to_the_cloud() {
    let (f, state) = setup().await;
    let (tok, _, device) = enrol(&state, "Priya's MacBook").await;
    seed_run(&f, &state, "RUN_SEC", "SEC-1").await;
    as_team_work(&state, "RUN_SEC", &device, WorkKind::Security).await;
    priya_settings(&state, |s| {
        s.team_work.insert(device.clone(), vec![WorkKind::Security]);
    })
    .await;
    let (_, v) = poll(&state, &tok, beat()).await;
    let offer = v["offers"][0]["offer_id"].as_str().unwrap().to_string();
    priya_settings(&state, |s| {
        s.team_work.remove(&device);
    })
    .await;
    let (s, v) = read(
        runner::claim(
            State(state.clone()),
            bearer(&tok),
            Path("RUN_SEC".into()),
            Json(ClaimRequest {
                offer_id: offer,
                begin_again: false,
            }),
        )
        .await,
    )
    .await;
    assert_eq!(s, StatusCode::FORBIDDEN, "{v}");
    let to_cloud = f.store.sent().iter().any(|b| {
        matches!(
            serde_json::from_str::<WorkerMessage>(b),
            Ok(WorkerMessage::LocalTick(m)) if m.run_id == "RUN_SEC"
                && matches!(&m.tick, common::local_runs::Tick::ToCloud { reason, .. } if reason == "team_machine_no_consent")
        )
    });
    assert!(to_cloud, "the run is sent to the cloud with its reason");
}

#[tokio::test]
async fn the_admins_table_needs_the_owners_consent_and_says_when_it_is_withdrawn() {
    let (_f, state) = setup().await;
    let (_, _, device) = enrol(&state, "Priya's MacBook").await;
    let admin = claims(ADMIN, "admin", Some("dana-k"));
    let row = |place, device: &str| WorkRoutesSave {
        rows: vec![KindRoute {
            kind: Some(WorkKind::Security),
            place,
            device_id: device.into(),
            ..Default::default()
        }],
    };
    // Members can't read or change it.
    let (s, _) = read(
        dash::work_routes_get(State(state.clone()), Extension(claims(SAM, "member", None))).await,
    )
    .await;
    assert_eq!(s, StatusCode::FORBIDDEN);
    // Without Priya's consent the machine is refused, with what to do.
    let (s, v) = read(
        dash::work_routes_save(
            State(state.clone()),
            Extension(admin.clone()),
            Json(row(Place::Machine, &device)),
        )
        .await,
    )
    .await;
    assert_eq!(s, StatusCode::BAD_REQUEST, "{v}");
    assert!(v.to_string().contains("Run team work here"), "{v}");
    // "The assignee's machine" for a kind with no assignee is refused.
    let (s, _) = read(
        dash::work_routes_save(
            State(state.clone()),
            Extension(admin.clone()),
            Json(row(Place::Assignee, "")),
        )
        .await,
    )
    .await;
    assert_eq!(s, StatusCode::BAD_REQUEST);

    // Priya allows security fixes on her machine from Your machine.
    let mut set = tables(&state).settings_of(TEAM, PRIYA).await.unwrap();
    set.team_work
        .insert(device.clone(), vec![WorkKind::Security]);
    let (s, saved) = read(
        dash::save_settings(
            State(state.clone()),
            Extension(claims(PRIYA, "member", Some("priya-raman"))),
            axum::http::HeaderMap::new(),
            Json(set),
        )
        .await,
    )
    .await;
    assert_eq!(s, StatusCode::OK, "{saved}");
    let (s, v) = read(
        dash::work_routes_save(
            State(state.clone()),
            Extension(admin.clone()),
            Json(row(Place::Machine, &device)),
        )
        .await,
    )
    .await;
    assert_eq!(s, StatusCode::OK, "{v}");
    let sec = v["rows"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["kind"] == "security")
        .unwrap()
        .clone();
    assert_eq!(sec["place"], "machine");
    assert_eq!(sec["machine_name"], "Priya's MacBook");
    assert!(
        sec["set_by"].as_str().is_some_and(|s| !s.is_empty()),
        "{sec}"
    );
    assert!(sec.get("problem").is_none(), "{sec}");
    let stored = super::team_policy(&state, TEAM).await.unwrap().local_runs;
    assert_eq!(stored.work_routes[0].person_id, PRIYA);

    // She turns it off: the row says so; runs of the kind go to the cloud.
    let mut set = tables(&state).settings_of(TEAM, PRIYA).await.unwrap();
    set.team_work.clear();
    let (s, _) = read(
        dash::save_settings(
            State(state.clone()),
            Extension(claims(PRIYA, "member", Some("priya-raman"))),
            axum::http::HeaderMap::new(),
            Json(set),
        )
        .await,
    )
    .await;
    assert_eq!(s, StatusCode::OK);
    let (_, v) = read(dash::work_routes_get(State(state.clone()), Extension(admin)).await).await;
    let sec = v["rows"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["kind"] == "security")
        .unwrap()
        .clone();
    assert!(
        sec["problem"]
            .as_str()
            .is_some_and(|p| p.contains("turned this kind off")),
        "{sec}"
    );
}

#[tokio::test]
async fn a_person_consents_only_for_their_own_machines() {
    let (_f, state) = setup().await;
    let (_, _, device) = enrol(&state, "Priya's MacBook").await;
    // Sam tries to allow team work on Priya's machine through his own record.
    let mut set = tables(&state).settings_of(TEAM, SAM).await.unwrap();
    set.team_work.insert(device.clone(), WorkKind::ALL.to_vec());
    let (s, v) = read(
        dash::save_settings(
            State(state.clone()),
            Extension(claims(SAM, "member", None)),
            axum::http::HeaderMap::new(),
            Json(set),
        )
        .await,
    )
    .await;
    assert_eq!(s, StatusCode::OK, "{v}");
    assert!(
        tables(&state)
            .settings_of(TEAM, SAM)
            .await
            .unwrap()
            .team_work
            .is_empty(),
        "a machine that isn't his is dropped"
    );
}

#[tokio::test]
async fn a_one_off_machine_on_give_needs_an_admin_or_the_owner_and_consent() {
    let (_f, state) = setup().await;
    let (_, _, device) = enrol(&state, "Priya's MacBook").await;
    let w = format!("machine:{device}");
    let admin = claims(ADMIN, "admin", Some("dana-k"));
    let sam = claims(SAM, "member", None);
    // No consent yet: refused for the admin.
    assert!(super::where_for(&state, &admin, &w, WorkKind::Assigned)
        .await
        .unwrap_err()
        .contains("hasn't allowed"));
    priya_settings(&state, |s| {
        s.team_work.insert(device.clone(), vec![WorkKind::Assigned]);
    })
    .await;
    let r = super::where_for(&state, &admin, &w, WorkKind::Assigned)
        .await
        .unwrap();
    assert_eq!(
        common::local_runs::team_route::machine_of(&r).map(|(d, _)| d.to_string()),
        Some(device.clone())
    );
    // A member who isn't the owner: refused.
    assert!(super::where_for(&state, &sam, &w, WorkKind::Assigned)
        .await
        .is_err());
    // The plain choices pass through as they were.
    assert_eq!(
        super::where_for(&state, &sam, "cloud", WorkKind::Assigned)
            .await
            .unwrap(),
        "cloud"
    );
}
