//! The choices `coderhelm setup` and `coderhelm settings` make, through
//! `POST /api/runner/settings`: the same record the dashboard saves, read
//! and changed by a patch, only within the team's repositories; and the
//! poll telling the runner which repositories to look for. Invented data
//! only.

use axum::extract::State;
use axum::http::StatusCode;
use axum::{Extension, Json};
use runner_api::choices::ChoicesPatch;
use serde_json::{json, Value};

use super::tests::{bearer, beat, claims, enrol, poll, read, setup, PRIYA, TEAM};
use super::{dash, runner, tables};

fn repo(f: &crate::fake_aws::Fake, name: &str, enabled: Option<bool>) {
    let mut item = vec![
        ("pk", json!(TEAM)),
        ("sk", json!(format!("REPO#{name}"))),
        ("repo_name", json!(name)),
    ];
    if let Some(e) = enabled {
        item.push(("enabled", json!(e)));
    }
    f.store.put("repos", &item);
}

async fn settings(
    state: &std::sync::Arc<crate::AppState>,
    tok: &str,
    patch: ChoicesPatch,
) -> (StatusCode, Value) {
    read(runner::settings(State(state.clone()), bearer(tok), Json(patch)).await).await
}

#[tokio::test]
async fn setup_reads_the_defaults_and_saves_the_picked_repos_on_the_dashboards_record() {
    let (f, state) = setup().await;
    repo(&f, "larkspur/checkout", Some(true));
    repo(&f, "larkspur/payments-ledger-reconciliation", None);
    repo(&f, "larkspur/archived-site", Some(false));
    let (tok, _refresh, device) = enrol(&state, "Priya's MacBook").await;

    // An empty patch reads: the record's defaults, the team's repos (the
    // turned-off one left out) and the machine's settings page.
    let (s, v) = settings(&state, &tok, ChoicesPatch::default()).await;
    assert_eq!(s, StatusCode::OK, "{v}");
    let c = &v["choices"];
    assert_eq!(
        (
            c["on"].as_bool(),
            c["slots"].as_u64(),
            c["keep_awake"].as_bool(),
            c["low_priority"].as_bool(),
            c["accept_voyage_items"].as_bool(),
            c["notifications"].as_bool()
        ),
        (
            Some(true),
            Some(1),
            Some(true),
            Some(false),
            Some(true),
            Some(true)
        )
    );
    assert_eq!(
        v["team_repos"],
        json!([
            "larkspur/checkout",
            "larkspur/payments-ledger-reconciliation"
        ])
    );
    assert!(v["link"]
        .as_str()
        .unwrap()
        .ends_with(&format!("/machine/settings?id={device}")));
    let before = v["version"].as_u64().unwrap();

    // Setup's screen: two repos ticked, two at once, keep awake off.
    let (s, v) = settings(
        &state,
        &tok,
        ChoicesPatch {
            add_repos: vec![
                "Larkspur/Checkout".into(),
                "larkspur/payments-ledger-reconciliation".into(),
            ],
            slots: Some(2),
            keep_awake: Some(false),
            ..Default::default()
        },
    )
    .await;
    assert_eq!(s, StatusCode::OK, "{v}");
    assert_eq!(v["version"].as_u64(), Some(before + 1));
    // Saved as the team writes the names, on the record the dashboard reads.
    let set = tables(&state).settings_of(TEAM, PRIYA).await.unwrap();
    assert_eq!(
        set.repos,
        vec![
            "larkspur/checkout",
            "larkspur/payments-ledger-reconciliation"
        ]
    );
    assert_eq!(set.slots, 2);
    assert!(!set.keep_awake);
    assert!(!set.low_priority, "what the patch doesn't name stays");
    let (s, me) = read(
        dash::me(
            State(state.clone()),
            Extension(claims(PRIYA, "member", Some("priya-raman"))),
        )
        .await,
    )
    .await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(me["settings"]["slots"].as_u64(), Some(2));
    assert_eq!(me["settings"]["keep_awake"].as_bool(), Some(false));

    // Running it again with the same choices changes nothing.
    let (_, v) = settings(&state, &tok, ChoicesPatch::default()).await;
    assert_eq!(v["version"].as_u64(), Some(before + 1));

    // `coderhelm remove`.
    let (_, v) = settings(
        &state,
        &tok,
        ChoicesPatch {
            remove_repos: vec!["larkspur/checkout".into()],
            ..Default::default()
        },
    )
    .await;
    assert_eq!(
        v["choices"]["repos"],
        json!(["larkspur/payments-ledger-reconciliation"])
    );
}

#[tokio::test]
async fn a_repo_outside_the_team_or_a_bad_value_is_refused_with_what_to_do() {
    let (f, state) = setup().await;
    repo(&f, "larkspur/checkout", Some(true));
    repo(&f, "larkspur/archived-site", Some(false));
    let (tok, _, _) = enrol(&state, "Priya's MacBook").await;
    for name in ["someone-else/private-tool", "larkspur/archived-site"] {
        let (s, v) = settings(
            &state,
            &tok,
            ChoicesPatch {
                add_repos: vec![name.into()],
                ..Default::default()
            },
        )
        .await;
        assert_eq!(s, StatusCode::BAD_REQUEST, "{v}");
        let m = v["message"].as_str().unwrap();
        assert!(m.contains("coderhelm repos"), "{m}");
    }
    let (s, _) = settings(
        &state,
        &tok,
        ChoicesPatch {
            slots: Some(7),
            ..Default::default()
        },
    )
    .await;
    assert_eq!(s, StatusCode::BAD_REQUEST);
    let (s, _) = settings(
        &state,
        &tok,
        ChoicesPatch {
            add_repos: vec!["../x".into()],
            ..Default::default()
        },
    )
    .await;
    assert_eq!(s, StatusCode::BAD_REQUEST);
    assert!(tables(&state)
        .settings_of(TEAM, PRIYA)
        .await
        .unwrap()
        .repos
        .is_empty());
    // Without the machine's token: refused.
    let (s, _) = settings(&state, "not-a-token", ChoicesPatch::default()).await;
    assert_eq!(s, StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn notifications_from_the_cli_are_the_desktop_column_of_the_persons_choices() {
    let (_f, state) = setup().await;
    let (tok, _, _) = enrol(&state, "Priya's MacBook").await;
    let (s, v) = settings(
        &state,
        &tok,
        ChoicesPatch {
            notifications: Some(false),
            ..Default::default()
        },
    )
    .await;
    assert_eq!(s, StatusCode::OK, "{v}");
    assert_eq!(v["choices"]["notifications"].as_bool(), Some(false));
    let n = dash::notify_of(&state, TEAM, PRIYA).await.unwrap();
    assert!(!runner::desktop_on(&n));
    // Email and the rest are left as they were.
    assert!(n.grid.values().any(|row| row
        .get(&runner_api::notify::Channel::Email)
        .copied()
        .unwrap_or(false)));
    let (_, v) = settings(
        &state,
        &tok,
        ChoicesPatch {
            notifications: Some(true),
            ..Default::default()
        },
    )
    .await;
    assert_eq!(v["choices"]["notifications"].as_bool(), Some(true));
    assert!(runner::desktop_on(
        &dash::notify_of(&state, TEAM, PRIYA).await.unwrap()
    ));
}

#[tokio::test]
async fn the_poll_names_the_teams_repos_for_the_runner_to_look_for() {
    let (f, state) = setup().await;
    repo(&f, "larkspur/checkout", Some(true));
    repo(&f, "larkspur/api", None);
    repo(&f, "larkspur/archived-site", Some(false));
    let (tok, _, _) = enrol(&state, "Priya's MacBook").await;
    let (s, v) = poll(&state, &tok, beat()).await;
    assert_eq!(s, StatusCode::OK, "{v}");
    assert_eq!(
        v["person"]["team_repos"],
        json!(["larkspur/api", "larkspur/checkout"])
    );
}
