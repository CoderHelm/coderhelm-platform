//! The person-grant routes the plugin calls (`session`), against the AWS
//! stand-in and the test process's GitHub stand-in: who may call each, the
//! takeover fencing the machine out at its next checkpoint, and evidence
//! refused while a round writes. Invented data only.

use std::sync::Arc;

use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::Response;
use axum::{Extension, Json};
use common::local_runs::store::{Tables, Work, Write};
use runner_api::machines::LocalState;
use runner_api::run::RoundKind;
use serde_json::{json, Value};

use super::session::{
    self, PrQuery, ReviewNoteBody, RunResult, SessionEvidence, SessionEvidencePost,
};
use super::tables;
use crate::fake_aws;
use crate::models::Claims;
use crate::AppState;

const TEAM: &str = "TEAM#larkspur";
const PRIYA: &str = "USER#priya";
const SAM: &str = "USER#sam";
const REPO: &str = "larkspur/checkout";
const DEVICE: &str = "local:priyas-macbook";

async fn read(r: Response) -> (StatusCode, Value) {
    let status = r.status();
    let b = axum::body::to_bytes(r.into_body(), 4 << 20).await.unwrap();
    (status, serde_json::from_slice(&b).unwrap_or(Value::Null))
}

fn claims(sub: &str, role: &str, login: Option<&str>) -> Claims {
    serde_json::from_value(json!({
        "sub": sub, "team_id": TEAM, "email": format!("{}@larkspur.example", &sub[5..]),
        "role": role, "github_login": login, "exp": 4_000_000_000u64, "iat": 1u64,
    }))
    .unwrap()
}

async fn setup() -> (fake_aws::Fake, Arc<AppState>) {
    let f = fake_aws::start().await;
    let state = fake_aws::state_all_tables(&f.url);
    // The test process's GitHub stand-in: priya-raman can write
    // larkspur/checkout; nobody else can read it.
    super::e2e::github();
    f.store.put(
        "main",
        &[
            ("pk", json!(TEAM)),
            ("sk", json!("META")),
            ("github_install_id", json!(7)),
        ],
    );
    (f, state)
}

/// A run on Priya's machine whose round 1 holds a live lease (epoch 1).
async fn seed_claimed(f: &fake_aws::Fake, state: &Arc<AppState>, run: &str) -> Tables {
    f.store.put(
        "runs",
        &[
            ("team_id", json!(TEAM)),
            ("run_id", json!(run)),
            ("repo_owner", json!("larkspur")),
            ("repo_name", json!("checkout")),
            ("ticket_id", json!("SHOP-412")),
            ("status", json!("running")),
            ("branch", json!("coderhelm/SHOP-412-order-total")),
            (
                "pr_url",
                json!("https://github.com/larkspur/checkout/pull/77"),
            ),
            ("assignee_id", json!(PRIYA)),
            ("executor", json!("local")),
            ("runner_person", json!(PRIYA)),
            ("runner_person_name", json!("Priya Raman")),
            ("runner_machine", json!("Priya's MacBook")),
            ("local_state", json!("running")),
        ],
    );
    let t = tables(state);
    t.put_work(&Work {
        team_id: TEAM.into(),
        person_id: PRIYA.into(),
        run_id: run.into(),
        round: 1,
        kind: Some(RoundKind::CiFix),
        repo: REPO.into(),
        ticket_key: "SHOP-412".into(),
        installation_id: 7,
        state: "claimed".into(),
        created_at: super::rfc(super::now()),
        ..Default::default()
    })
    .await
    .unwrap();
    let brief = runner_api::run::Brief {
        run_id: run.into(),
        round: 1,
        kind: RoundKind::CiFix,
        ticket_key: "SHOP-412".into(),
        ticket_title: "Show the order total".into(),
        ticket_body: String::new(),
        repo: REPO.into(),
        base_branch: "main".into(),
        base_sha: "1111111111111111111111111111111111111111".into(),
        plan_summary: String::new(),
        plan: vec![],
        fix: None,
        answers: vec![],
        team_rules: vec![],
        scope: vec![],
        limits: runner_api::run::Limits {
            max_turns: 50,
            wall_minutes: 30,
            stall_minutes: 10,
            model: String::new(),
            fallback_models: Vec::new(),
            commands: vec![],
        },
        brain: Default::default(),
        my_db: None,
        plan_prompt: None,
        parts: Vec::new(),
        recheck: None,
        check_only: None,
    };
    t.put_blob(&Tables::blob_key(TEAM, run, 1, "brief"), &brief)
        .await
        .unwrap();
    let lease = t
        .claim_lease(TEAM, run, DEVICE, 1, RoundKind::CiFix, super::now(), &[])
        .await
        .unwrap()
        .unwrap();
    assert_eq!(lease.epoch, 1);
    t
}

fn evidence(after_tail: &str) -> SessionEvidencePost {
    SessionEvidencePost {
        round: None,
        items: vec![SessionEvidence {
            kind: None,
            check: "test (node 22)".into(),
            command: "pnpm vitest run src/cart.test.ts".into(),
            before: Some(RunResult {
                exit: 1,
                failed: Some(1),
                passed: Some(23),
                tail: "1 failed".into(),
                ..Default::default()
            }),
            after: RunResult {
                exit: 0,
                passed: Some(24),
                failed: Some(0),
                tail: after_tail.into(),
                ..Default::default()
            },
        }],
    }
}

async fn post_evidence(
    state: &Arc<AppState>,
    who: Claims,
    run: &str,
    e: SessionEvidencePost,
) -> (StatusCode, Value) {
    read(
        session::send_evidence(
            State(state.clone()),
            Extension(who),
            Path(run.into()),
            Json(e),
        )
        .await,
    )
    .await
}

async fn take(state: &Arc<AppState>, who: Claims, run: &str) -> (StatusCode, Value) {
    read(session::takeover(State(state.clone()), Extension(who), Path(run.into())).await).await
}

#[tokio::test]
async fn a_takeover_fences_the_machine_out_and_the_run_waits_on_the_person() {
    let (f, state) = setup().await;
    let t = seed_claimed(&f, &state, "RUNT1").await;
    let priya = claims(PRIYA, "member", Some("priya-raman"));

    // Someone else's run, or a viewer: refused, and nothing moves.
    let (s, _) = take(&state, claims(SAM, "member", None), "RUNT1").await;
    assert_eq!(s, StatusCode::FORBIDDEN);
    let (s, _) = take(
        &state,
        claims(PRIYA, "viewer", Some("priya-raman")),
        "RUNT1",
    )
    .await;
    assert_eq!(s, StatusCode::FORBIDDEN);
    assert_eq!(
        t.run_local(TEAM, "RUNT1")
            .await
            .unwrap()
            .unwrap()
            .lease
            .epoch,
        1
    );

    // Priya takes it over while the round is writing.
    let (s, v) = take(&state, priya.clone(), "RUNT1").await;
    assert_eq!(s, StatusCode::OK, "{v}");
    assert_eq!(v["was_writing"], true);
    assert_eq!(v["branch"], "coderhelm/SHOP-412-order-total");
    assert_eq!(
        v["pull_request"],
        "https://github.com/larkspur/checkout/pull/77"
    );
    assert!(
        v["message"]
            .as_str()
            .unwrap()
            .starts_with("Priya Raman took over."),
        "{v}"
    );

    // The machine's next checkpoint is refused: its epoch moved on.
    let rec = t.run_local(TEAM, "RUNT1").await.unwrap().unwrap();
    assert_eq!(rec.lease.epoch, 2);
    assert_eq!(rec.state, Some(LocalState::TakenOver));
    assert_eq!(
        t.renew(TEAM, "RUNT1", DEVICE, 1, super::now())
            .await
            .unwrap(),
        Write::Refused
    );
    assert_eq!(
        t.fenced(
            TEAM,
            "RUNT1",
            DEVICE,
            1,
            &[(
                "local_seq",
                aws_sdk_dynamodb::types::AttributeValue::N("5".into())
            )],
            None
        )
        .await
        .unwrap(),
        Write::Refused
    );
    // Only Priya's session holds the run now, and its waiting round is gone.
    assert_eq!(rec.lease.holder, session::person_holder(PRIYA));
    assert!(t.work(TEAM, PRIYA, "RUNT1").await.unwrap().is_none());

    // The run waits on Priya, for a person's action.
    let item = state
        .dynamo
        .get_item()
        .table_name(&state.config.runs_table_name)
        .key(
            "team_id",
            aws_sdk_dynamodb::types::AttributeValue::S(TEAM.into()),
        )
        .key(
            "run_id",
            aws_sdk_dynamodb::types::AttributeValue::S("RUNT1".into()),
        )
        .send()
        .await
        .unwrap()
        .item()
        .cloned()
        .unwrap();
    assert_eq!(
        item.get("status")
            .and_then(|v| v.as_s().ok())
            .map(String::as_str),
        Some("needs_input")
    );
    let wait = common::run_wait::WaitingOn::of_item(&item).unwrap();
    assert_eq!(wait.handback, "person_action");
    assert_eq!(wait.action, "Priya Raman took over");

    // Asking again answers the same and moves nothing; for anybody else it
    // is refused.
    let before = row(&state, "RUNT1").await;
    let (s, again) = take(&state, priya, "RUNT1").await;
    assert_eq!(s, StatusCode::OK, "{again}");
    assert_eq!(again["branch"], v["branch"]);
    let (s, _) = take(&state, claims(SAM, "member", None), "RUNT1").await;
    assert_eq!(s, StatusCode::FORBIDDEN);
    assert_eq!(row(&state, "RUNT1").await, before);
    let audit = f
        .store
        .items("settings", TEAM)
        .iter()
        .any(|i| i.to_string().contains(session::TAKEN_OVER));
    assert!(audit);
}

/// The run's row as the stand-in holds it.
async fn row(state: &Arc<AppState>, run: &str) -> std::collections::HashMap<String, String> {
    use aws_sdk_dynamodb::types::AttributeValue;
    state
        .dynamo
        .get_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", AttributeValue::S(TEAM.into()))
        .key("run_id", AttributeValue::S(run.into()))
        .send()
        .await
        .unwrap()
        .item()
        .cloned()
        .unwrap()
        .into_iter()
        .filter_map(|(k, v)| Some((k, v.as_s().ok()?.clone())))
        .collect()
}

/// Work a machine finished is on its way to the branch: the run isn't taken
/// over until it is there. The machine that still has the copy can.
#[tokio::test]
async fn finished_work_lands_before_a_takeover() {
    use aws_sdk_dynamodb::types::AttributeValue;
    let (f, state) = setup().await;
    let t = seed_claimed(&f, &state, "RUNT8").await;
    let of = |v: &str| AttributeValue::S(v.into());
    for (st, holder) in [
        ("uploading", ""),
        ("checking", ""),
        ("checking", "cloud:land"),
    ] {
        t.set_run(
            TEAM,
            "RUNT8",
            &[("local_state", of(st)), ("lease_holder", of(holder))],
        )
        .await
        .unwrap();
        let priya = claims(PRIYA, "member", Some("priya-raman"));
        let (s, v) = take(&state, priya, "RUNT8").await;
        assert_eq!(s, StatusCode::CONFLICT, "{st} {holder:?}: {v}");
        let r = row(&state, "RUNT8").await;
        assert_eq!(
            (r["local_state"].as_str(), r["status"].as_str()),
            (st, "running")
        );
    }
    t.set_run(
        TEAM,
        "RUNT8",
        &[
            ("local_state", of("uploading")),
            ("lease_holder", of(DEVICE)),
        ],
    )
    .await
    .unwrap();
    let priya = claims(PRIYA, "member", Some("priya-raman"));
    let (s, v) = take(&state, priya, "RUNT8").await;
    assert_eq!(s, StatusCode::OK, "{v}");
}

#[tokio::test]
async fn a_cloud_or_ended_run_is_not_taken_over() {
    // One run per stand-in: the AWS stand-in keys a team's runs by team.
    let priya = claims(PRIYA, "member", Some("priya-raman"));
    let (f, state) = setup().await;
    f.store.put(
        "runs",
        &[
            ("team_id", json!(TEAM)),
            ("run_id", json!("RUNT3")),
            ("status", json!("running")),
            ("assignee_id", json!(PRIYA)),
            ("executor", json!("cloud")),
        ],
    );
    let (s, v) = take(&state, priya.clone(), "RUNT3").await;
    assert_eq!(s, StatusCode::CONFLICT);
    assert!(v["message"].as_str().unwrap().contains("CoderHelm's cloud"));
    let (f, state) = setup().await;
    f.store.put(
        "runs",
        &[
            ("team_id", json!(TEAM)),
            ("run_id", json!("RUNT4")),
            ("status", json!("merged")),
            ("assignee_id", json!(PRIYA)),
            ("executor", json!("local")),
        ],
    );
    let (s, _) = take(&state, priya.clone(), "RUNT4").await;
    assert_eq!(s, StatusCode::CONFLICT);
    let (_f, state) = setup().await;
    let (s, _) = take(&state, priya, "NOPE").await;
    assert_eq!(s, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn session_evidence_waits_for_the_round_and_is_claudes() {
    let (f, state) = setup().await;
    let t = seed_claimed(&f, &state, "RUNE1").await;
    let priya = claims(PRIYA, "member", Some("priya-raman"));

    // Not Sam's run.
    let (s, _) = post_evidence(
        &state,
        claims(SAM, "member", None),
        "RUNE1",
        evidence("24 passed"),
    )
    .await;
    assert_eq!(s, StatusCode::FORBIDDEN);
    // A round is writing: never two writers.
    let (s, v) = post_evidence(&state, priya.clone(), "RUNE1", evidence("24 passed")).await;
    assert_eq!(s, StatusCode::CONFLICT, "{v}");

    // After the takeover, Priya's proof is kept for the run's round.
    let (s, _) = take(&state, priya.clone(), "RUNE1").await;
    assert_eq!(s, StatusCode::OK);
    let (s, v) = post_evidence(&state, priya.clone(), "RUNE1", evidence("24 passed")).await;
    assert_eq!(s, StatusCode::OK, "{v}");
    let id = v["accepted"][0].as_str().unwrap().to_string();
    assert!(id.starts_with("ev_"));
    assert!(v["shown_as"]
        .as_str()
        .unwrap()
        .contains("Reported by Claude in Priya Raman's own session"));
    let kept: common::local_runs::evidence::Record = t
        .blob(&Tables::blob_key(
            TEAM,
            "RUNE1",
            1,
            common::local_runs::evidence::BLOB,
        ))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(kept.items.len(), 1);
    assert_eq!(kept.items[0].item.id, id);
    assert_eq!(
        kept.items[0].item.produced_by,
        runner_api::evidence::ProducedBy::Claude
    );
    assert_eq!(
        kept.items[0].trust,
        runner_api::evidence::Trust::ReportedByClaude
    );
    assert_eq!(kept.items[0].item.result.as_ref().unwrap().passed, 24);
    assert_eq!(kept.items[0].item.before.as_ref().unwrap().exit, 1);

    // A tail with a secret is refused by field, and nothing is kept.
    let (s, v) = post_evidence(&state, priya, "RUNE1", evidence("AKIAQWERTYUIOPASDFGH")).await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(v["accepted"], json!([]));
    assert_eq!(v["refused"][0]["field"], "result.tail");
    assert_eq!(v["refused"][0]["code"], "secret");
    assert!(!v.to_string().contains("AKIAQWERTYUIOPASDFGH"));
    let kept: common::local_runs::evidence::Record = t
        .blob(&Tables::blob_key(
            TEAM,
            "RUNE1",
            1,
            common::local_runs::evidence::BLOB,
        ))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(kept.items.len(), 1);
    // Only the run's current round.
    let mut old = evidence("24 passed");
    old.round = Some(0);
    let (s, _) = post_evidence(
        &state,
        claims(PRIYA, "member", Some("priya-raman")),
        "RUNE1",
        old,
    )
    .await;
    assert_eq!(s, StatusCode::CONFLICT);
}

fn pr_query(number: u64) -> Query<PrQuery> {
    Query(PrQuery {
        repo: REPO.into(),
        number,
        check: None,
    })
}

#[tokio::test]
async fn pull_request_tools_follow_the_persons_github_access() {
    let (_f, state) = setup().await;
    // No GitHub link: CoderHelm can't check what they read.
    let (s, v) = read(
        session::review_brief(
            State(state.clone()),
            Extension(claims(SAM, "member", None)),
            pr_query(77),
        )
        .await,
    )
    .await;
    assert_eq!(
        (s, v["code"].as_str()),
        (StatusCode::FORBIDDEN, Some("no_github_link")),
        "{v}"
    );
    // A login GitHub says can't read the repository.
    let sam = claims(SAM, "member", Some("sam-lee"));
    let (s, _) =
        read(session::ci_repro(State(state.clone()), Extension(sam.clone()), pr_query(77)).await)
            .await;
    assert_eq!(s, StatusCode::FORBIDDEN);
    let (s, _) = read(
        session::review_note(
            State(state.clone()),
            Extension(sam),
            Json(ReviewNoteBody {
                repo: REPO.into(),
                number: 77,
                head_sha: String::new(),
                findings: vec![common::pr_notes::Finding {
                    text: "The total skips tax".into(),
                    ..Default::default()
                }],
            }),
        )
        .await,
    )
    .await;
    assert_eq!(s, StatusCode::FORBIDDEN);
    // Priya can read it; the stand-in has no such pull request.
    let priya = claims(PRIYA, "member", Some("priya-raman"));
    let (s, _) = read(
        session::review_brief(State(state.clone()), Extension(priya.clone()), pr_query(77)).await,
    )
    .await;
    assert_eq!(s, StatusCode::NOT_FOUND);
    // A bad repository is refused before GitHub is asked.
    let (s, _) = read(
        session::ci_repro(
            State(state.clone()),
            Extension(priya.clone()),
            Query(PrQuery {
                repo: "not a repo".into(),
                number: 1,
                check: None,
            }),
        )
        .await,
    )
    .await;
    assert_eq!(s, StatusCode::BAD_REQUEST);
    // Notes need a finding with text; a viewer can't send them.
    let empty = ReviewNoteBody {
        repo: REPO.into(),
        number: 77,
        head_sha: String::new(),
        findings: vec![],
    };
    let (s, _) = read(
        session::review_note(State(state.clone()), Extension(priya), Json(empty.clone())).await,
    )
    .await;
    assert_eq!(s, StatusCode::BAD_REQUEST);
    let (s, _) = read(
        session::review_note(
            State(state.clone()),
            Extension(claims(PRIYA, "viewer", Some("priya-raman"))),
            Json(empty),
        )
        .await,
    )
    .await;
    assert_eq!(s, StatusCode::FORBIDDEN);
}

#[test]
fn the_tools_reach_only_their_routes_with_the_right_scope_and_role() {
    use crate::mcp_oauth::{READ_SCOPE, WRITE_SCOPE};
    use crate::mcp_server::{decide, find_tool, Refusal};
    use crate::permissions::Holder;
    use std::collections::BTreeSet;
    let read_only = BTreeSet::from([READ_SCOPE]);
    let both = BTreeSet::from([READ_SCOPE, WRITE_SCOPE]);
    let member = Holder::builtin("member");
    let viewer = Holder::builtin("viewer");
    for (tool, route, write) in [
        (
            "get_pr_review_brief",
            "local_runs::session::review_brief",
            false,
        ),
        ("ci_repro_brief", "local_runs::session::ci_repro", false),
        ("send_evidence", "local_runs::session::send_evidence", true),
        (
            "person_review_note",
            "local_runs::session::review_note",
            true,
        ),
        ("takeover", "local_runs::session::takeover", true),
    ] {
        let t = find_tool(tool).unwrap();
        assert_eq!(t.write, write, "{tool}");
        assert!(t.handlers.contains(&route), "{tool}");
        assert!(
            decide(&both, t.handlers, &member, Some(route)).is_ok(),
            "{tool}"
        );
        if write {
            assert_eq!(
                decide(&read_only, t.handlers, &member, Some(route)),
                Err(Refusal::Scope(WRITE_SCOPE))
            );
            assert!(
                matches!(
                    decide(&both, t.handlers, &viewer, Some(route)),
                    Err(Refusal::Role(_))
                ),
                "{tool}"
            );
        } else {
            assert!(
                decide(&read_only, t.handlers, &viewer, Some(route)).is_ok(),
                "{tool}"
            );
        }
        // A tool reaches no other tool's route.
        assert_eq!(
            decide(
                &both,
                t.handlers,
                &member,
                Some("local_runs::dash::save_policy")
            ),
            Err(Refusal::NotForApps)
        );
    }
}

/// A run whose own record names nobody yet (its round was offered before
/// the hand-off wrote an assignee) is still its Jira assignee's to take
/// over: the member their Jira account resolved to, through a confirmed
/// link, when the run started (`route_assignee`).
#[tokio::test]
async fn the_jira_assignee_takes_over_a_run_that_names_nobody_yet() {
    let (f, state) = setup().await;
    seed_claimed(&f, &state, "RUNT9").await;
    f.store.put(
        "runs",
        &[
            ("team_id", json!(TEAM)),
            ("run_id", json!("RUNT9")),
            ("repo_owner", json!("larkspur")),
            ("repo_name", json!("checkout")),
            ("ticket_id", json!("SHOP-412")),
            ("status", json!("running")),
            ("branch", json!("coderhelm/SHOP-412-order-total")),
            ("executor", json!("local")),
            ("local_state", json!("offered")),
            (common::local_runs::route::FIELD_ASSIGNEE, json!(PRIYA)),
        ],
    );
    let (s, _) = take(&state, claims(SAM, "member", None), "RUNT9").await;
    assert_eq!(s, StatusCode::FORBIDDEN, "nobody else");
    let (s, v) = take(
        &state,
        claims(PRIYA, "member", Some("priya-raman")),
        "RUNT9",
    )
    .await;
    assert_eq!(s, StatusCode::OK, "{v}");
}

/// A machine's finished work never reached its branch and the run ended:
/// Retry lands that work on the same run, once, and starts nothing over.
#[tokio::test]
async fn retry_lands_the_machines_finished_work() {
    use crate::routes::api::{retry_run, RetryWhere};
    let (f, state) = setup().await;
    let t = seed_claimed(&f, &state, "RUNL1").await;
    let landing = common::local_runs::LandMessage {
        team_id: TEAM.into(),
        run_id: "RUNL1".into(),
        round: 1,
        epoch: 1,
        upload_key: "local-runs/larkspur/RUNL1/1/upload-1.json".into(),
        regenerate: vec![],
        flags: vec![],
        cloud: String::new(),
        tries: 0,
    };
    let text = serde_json::to_string(&landing).unwrap();
    let s = |v: &str| aws_sdk_dynamodb::types::AttributeValue::S(v.into());
    let epoch = aws_sdk_dynamodb::types::AttributeValue::N("1".into());
    let sets = [
        ("status", s("failed")),
        ("local_landing", s(&text)),
        ("local_landing_epoch", epoch),
    ];
    t.set_run(TEAM, "RUNL1", &sets).await.unwrap();
    let press = || {
        retry_run(
            State(state.clone()),
            Extension(claims(PRIYA, "member", Some("priya-raman"))),
            Path("RUNL1".into()),
            Query(RetryWhere { run_where: None }),
        )
    };
    let before = f.store.sent().len();
    let first = press().await;
    assert!(first.is_ok(), "{:?}", first.err());
    let second = press().await;
    assert!(second.is_err(), "it lands already");
    let sent: Vec<Value> = f.store.sent()[before..]
        .iter()
        .filter_map(|m| serde_json::from_str(m).ok())
        .collect();
    assert_eq!(sent.len(), 1, "{sent:?}");
    assert_eq!(
        (sent[0]["type"].as_str(), sent[0]["upload_key"].as_str()),
        (Some("LocalLand"), Some(landing.upload_key.as_str())),
        "{sent:?}"
    );
    let rows = f.store.rows("runs");
    let run = rows.iter().find(|r| r["run_id"] == "RUNL1").unwrap();
    assert_eq!(run["status"], "running");
    assert_eq!(run["local_landing"], json!(text), "kept until it landed");

    // The run stopped on its way to the cloud with the same work.
    let sets = [("status", s("failed")), ("executor", s("cloud"))];
    t.set_run(TEAM, "RUNL1", &sets).await.unwrap();
    let before = f.store.sent().len();
    let moved = press().await;
    assert!(moved.is_ok(), "{:?}", moved.err());
    let sent: Vec<Value> = f.store.sent()[before..]
        .iter()
        .filter_map(|m| serde_json::from_str(m).ok())
        .collect();
    assert_eq!(sent.len(), 1, "{sent:?}");
    assert_eq!(sent[0]["type"], "LocalLand", "it starts over: {sent:?}");

    // A fix round of a run that is done otherwise, or that waits for a person.
    for status in ["completed", "needs_input"] {
        let sets = [("status", s(status)), ("executor", s("local"))];
        t.set_run(TEAM, "RUNL1", &sets).await.unwrap();
        let before = f.store.sent().len();
        let again = press().await;
        assert!(again.is_ok(), "{status}: {:?}", again.err());
        let sent = f.store.sent()[before..].to_vec();
        assert!(
            sent.len() == 1 && sent[0].contains("LocalLand"),
            "{status}: {sent:?}"
        );
    }

    // Never while a person has the run, or once it moved on without it.
    let sent = f.store.sent().len();
    let sets = [("status", s("failed")), ("local_state", s("taken_over"))];
    t.set_run(TEAM, "RUNL1", &sets).await.unwrap();
    let _ = press().await;
    let lands = |from: usize| {
        let sent = f.store.sent();
        sent[from..].iter().any(|m| m.contains("LocalLand"))
    };
    assert!(!lands(sent), "it lands over the person's work");
}

/// Taken over right after its machine sent the finished work: the landing
/// ends with it, and the work is kept as the round's own. An earlier round's
/// landing changes nothing about it, and neither does a settled conflict's:
/// that is no work to go on from, and the run says where it is.
#[tokio::test]
async fn a_takeover_keeps_the_work_its_machine_just_sent() {
    let (f, state) = setup().await;
    let text = |v: &str| aws_sdk_dynamodb::types::AttributeValue::S(v.into());
    for (run, epoch, kind, keeps) in [
        ("RUNK1", 1, "ci_fix", true),
        ("RUNK2", 0, "ci_fix", false),
        ("RUNK3", 1, "conflict", false),
    ] {
        let t = seed_claimed(&f, &state, run).await;
        let landing = common::local_runs::LandMessage {
            team_id: TEAM.into(),
            run_id: run.into(),
            round: 1,
            epoch,
            upload_key: format!("local-runs/larkspur/{run}/1/upload-1.json"),
            regenerate: vec![],
            flags: vec![],
            cloud: String::new(),
            tries: 0,
        };
        let mut sets = common::local_runs::landing::keep(&landing, super::now());
        sets.push(("local_checkpoint", text("earlier")));
        sets.push(("local_round_kind", text(kind)));
        t.set_run(TEAM, run, &sets).await.unwrap();
        let c = claims(PRIYA, "member", Some("priya-raman"));
        let (s, v) = take(&state, c, run).await;
        assert_eq!(s, StatusCode::OK, "{v}");
        let rows = f.store.rows("runs");
        let row = rows.iter().find(|r| r["run_id"] == run).unwrap();
        let want = if keeps {
            landing.upload_key.as_str()
        } else {
            "earlier"
        };
        assert_eq!(row["local_checkpoint"], want, "{run}");
        let rec = t.run_local(TEAM, run).await.unwrap().unwrap();
        let open = rec.kept.open().iter().any(|k| k == "earlier");
        assert_eq!(open, keeps, "{run}: nothing else names it now");
        let said = row["progress_notes"].to_string();
        let settled = said.contains("had settled the conflict");
        assert_eq!(settled, kind == "conflict", "{run}: {said}");
    }
}

/// The machine finished, and its work waits to land: the person's proof
/// never takes the run from it. Once it landed, the proof is kept and the
/// run is free again.
#[tokio::test]
async fn session_evidence_never_holds_up_a_landing() {
    use common::local_runs::landing::{self, Pickup};
    let (f, state) = setup().await;
    let t = seed_claimed(&f, &state, "RUNL2").await;
    let priya = claims(PRIYA, "member", Some("priya-raman"));
    let rec = t.run_local(TEAM, "RUNL2").await.unwrap().unwrap();
    let m = common::local_runs::LandMessage {
        team_id: TEAM.into(),
        run_id: "RUNL2".into(),
        round: 1,
        epoch: rec.lease.epoch,
        upload_key: "local-runs/larkspur/RUNL2/1/upload-1.json".into(),
        regenerate: vec![],
        flags: vec![],
        cloud: String::new(),
        tries: 0,
    };
    let kept = landing::keep(&m, super::now());
    t.release(TEAM, "RUNL2", &rec.lease.holder, rec.lease.epoch, &kept)
        .await
        .unwrap();
    let (code, v) = post_evidence(&state, priya.clone(), "RUNL2", evidence("24 passed")).await;
    assert_eq!(code, StatusCode::CONFLICT, "{v}");
    let rec = t.run_local(TEAM, "RUNL2").await.unwrap().unwrap();
    assert_eq!(landing::pickup(&rec, &m, super::now()), Pickup::First);

    t.set_run(TEAM, "RUNL2", &landing::done()).await.unwrap();
    let (code, v) = post_evidence(&state, priya, "RUNL2", evidence("24 passed")).await;
    assert_eq!(code, StatusCode::OK, "{v}");
    let rec = t.run_local(TEAM, "RUNL2").await.unwrap().unwrap();
    assert_eq!(rec.lease.holder, "", "the proof still holds the run");
}

/// A round of the run ended between the claim's read and its write: the
/// claim's list has that end as well. While somebody holds the run, nothing
/// is written.
#[tokio::test]
async fn a_claim_keeps_what_the_list_of_rounds_got_meanwhile() {
    use super::runner::claim_round;
    use common::local_runs::rounds::{began, done};
    let (f, state) = setup().await;
    let (run, holder) = ("RUNL3", DEVICE);
    let t = seed_claimed(&f, &state, run).await;
    let read = || async { t.run_local(TEAM, run).await.unwrap().unwrap() };
    let first = began(&read().await, 1, RoundKind::CiFix, false, 100);
    t.set_run(TEAM, run, &[first]).await.unwrap();
    let before = read().await;
    let w = Work {
        team_id: TEAM.into(),
        run_id: run.into(),
        round: 2,
        kind: Some(RoundKind::ReviewFix),
        ..Default::default()
    };
    let at = super::now();
    let held = claim_round(&t, &w, holder, at, &before, Vec::new()).await;
    assert!(held.unwrap().is_none(), "somebody has the run");
    assert_eq!(read().await.rounds_read, before.rounds_read);

    let ended = [done(&before, 1).unwrap()];
    let epoch = before.lease.epoch;
    let over = t.release(TEAM, run, &before.lease.holder, epoch, &ended);
    assert_eq!(over.await.unwrap(), Write::Done);
    let lease = claim_round(&t, &w, holder, at, &before, Vec::new()).await;
    assert!(lease.unwrap().is_some());
    let list = read().await.rounds;
    let told: Vec<_> = list.iter().map(|r| (r.round, r.state.as_str())).collect();
    assert_eq!(told, [(1, "done"), (2, "working")]);
}
