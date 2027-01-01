//! Local runs end to end against the AWS stand-in and a GitHub stand-in: a
//! runner connects, polls, claims, reports, uploads and finishes; a stale
//! epoch is refused everywhere; the kill switch stops every machine; a
//! removed machine or member is wiped. Invented data only.

use crate::behind::on_heap;
use std::sync::Arc;

use axum::extract::{Path, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::response::Response;
use axum::{Extension, Json};
use common::local_runs::store::{RunRecord, Tables, Work, Write};
use runner_api::enrol::{ConsentAnswer, EnrolStart, EnrolToken, Refresh};
use runner_api::poll::{ClaudeInfo, PollRequest, RepoReadiness};
use runner_api::progress::{Event, EventsPost, Summary};
use runner_api::run::{Brief, ClaimRequest, FinishRequest, Limits, Outcome, PlanTask, RoundKind};
use runner_api::upload::{diff_hash, encode, FileChange, UploadCommit, UploadKind, UploadRequest};
use serde_json::{json, Value};

use super::{dash, runner, tables};
use crate::fake_aws;
use crate::middleware::rate_limit::ClientIp;
use crate::models::Claims;
use crate::AppState;

pub(super) const TEAM: &str = "TEAM#larkspur";
pub(super) const PRIYA: &str = "USER#priya";
pub(super) const SAM: &str = "USER#sam";
pub(super) const ADMIN: &str = "USER#dana";
pub(super) const REPO: &str = "larkspur/checkout";
pub(super) const BASE: &str = "1111111111111111111111111111111111111111";

pub(super) async fn read(r: Response) -> (StatusCode, Value) {
    let status = r.status();
    let b = axum::body::to_bytes(r.into_body(), 4 << 20).await.unwrap();
    (status, serde_json::from_slice(&b).unwrap_or(Value::Null))
}

pub(super) fn claims(sub: &str, role: &str, login: Option<&str>) -> Claims {
    serde_json::from_value(json!({
        "sub": sub, "team_id": TEAM, "email": format!("{}@larkspur.example", &sub[5..]),
        "role": role, "github_login": login, "exp": 4_000_000_000u64, "iat": 1u64,
    }))
    .unwrap()
}

pub(super) fn member(f: &fake_aws::Fake, sub: &str, role: &str, login: Option<&str>, status: &str) {
    let mut item = vec![
        ("pk", json!(TEAM)),
        ("sk", json!(sub)),
        ("role", json!(role)),
        ("status", json!(status)),
        ("email", json!(format!("{}@larkspur.example", &sub[5..]))),
    ];
    if let Some(l) = login {
        item.push(("github_login", json!(l)));
    }
    f.store.put("users", &item);
}

pub(super) fn bearer(tok: &str) -> HeaderMap {
    let mut h = HeaderMap::new();
    h.insert(
        axum::http::header::AUTHORIZATION,
        HeaderValue::from_str(&format!("Bearer {tok}")).unwrap(),
    );
    h
}

pub(super) fn beat() -> PollRequest {
    PollRequest {
        protocol: runner_api::PROTOCOL,
        runner_version: "0.1.0".into(),
        claude: ClaudeInfo {
            version: "2.1.345".into(),
            auth: runner_api::AuthKind::OrgPlan,
        },
        repos: vec![RepoReadiness {
            repo: REPO.into(),
            ready: true,
            code: None,
            tool: String::new(),
        }],
        free_slots: 1,
        ..Default::default()
    }
}

pub(super) async fn seed_run(f: &fake_aws::Fake, state: &Arc<AppState>, run: &str, ticket: &str) {
    f.store.put(
        "runs",
        &[
            ("team_id", json!(TEAM)),
            ("run_id", json!(run)),
            ("repo_owner", json!("larkspur")),
            ("repo_name", json!("checkout")),
            ("ticket_id", json!(ticket)),
            ("installation_id", json!(7)),
            ("status", json!("running")),
            ("title", json!("Show the order total")),
            ("assignee_id", json!(PRIYA)),
        ],
    );
    let t = tables(state);
    t.put_work(&Work {
        team_id: TEAM.into(),
        person_id: PRIYA.into(),
        run_id: run.into(),
        round: 1,
        kind: Some(RoundKind::Initial),
        repo: REPO.into(),
        ticket_key: ticket.into(),
        installation_id: 7,
        state: "queued".into(),
        created_at: super::rfc(super::now()),
        ..Default::default()
    })
    .await
    .unwrap();
    let brief = Brief {
        run_id: run.into(),
        round: 1,
        kind: RoundKind::Initial,
        ticket_key: ticket.into(),
        ticket_title: "Show the order total".into(),
        ticket_body: String::new(),
        repo: REPO.into(),
        base_branch: "main".into(),
        base_sha: BASE.into(),
        plan_summary: "Add the total.".into(),
        plan: vec![PlanTask {
            id: "t1".into(),
            title: "Total in the cart".into(),
            detail: String::new(),
            files: vec!["src/cart.ts".into()],
            done: false,
        }],
        fix: None,
        answers: vec![],
        team_rules: vec![],
        scope: vec![],
        limits: Limits {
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
}

pub(super) fn commit(path: &str, body: &str) -> Vec<UploadCommit> {
    vec![UploadCommit {
        message: "Show the order total".into(),
        files: vec![FileChange {
            path: path.into(),
            mode: runner_api::upload::MODE_FILE.into(),
            content_b64: Some(encode(body.as_bytes())),
        }],
    }]
}

pub(super) fn diff_event(seq: u64, commits: &[UploadCommit]) -> Event {
    Event {
        seq,
        at: super::rfc(super::now()),
        summary: Summary::Diff {
            hash: diff_hash(commits),
            files: 1,
        },
    }
}

pub(super) async fn post_events(
    state: &Arc<AppState>,
    tok: &str,
    run: &str,
    epoch: u64,
    events: Vec<Event>,
) -> (StatusCode, Value) {
    read(
        runner::events(
            State(state.clone()),
            bearer(tok),
            Path(run.into()),
            Json(EventsPost {
                round: 1,
                epoch,
                events,
            }),
        )
        .await,
    )
    .await
}

pub(super) async fn upload(
    state: &Arc<AppState>,
    tok: &str,
    run: &str,
    epoch: u64,
    commits: Vec<UploadCommit>,
    hash: Option<String>,
) -> (StatusCode, Value) {
    upload_as(UploadKind::Final, state, tok, run, epoch, commits, hash).await
}

async fn upload_as(
    kind: UploadKind,
    state: &Arc<AppState>,
    tok: &str,
    run: &str,
    epoch: u64,
    commits: Vec<UploadCommit>,
    hash: Option<String>,
) -> (StatusCode, Value) {
    let req = UploadRequest {
        round: 1,
        epoch,
        kind,
        base_sha: BASE.into(),
        diff_hash: hash.unwrap_or_else(|| diff_hash(&commits)),
        commits,
        repo: String::new(),
        recheck: None,
    };
    read(
        runner::upload(
            State(state.clone()),
            bearer(tok),
            Path(run.into()),
            Json(req),
        )
        .await,
    )
    .await
}

pub(super) async fn poll(
    state: &Arc<AppState>,
    tok: &str,
    req: PollRequest,
) -> (StatusCode, Value) {
    read(on_heap(|| runner::poll(State(state.clone()), bearer(tok), Json(req))).await).await
}

/// Enrol a machine for Priya: start, consent, token. Answers (access,
/// refresh, device id).
pub(super) async fn enrol(state: &Arc<AppState>, name: &str) -> (String, String, String) {
    enrol_as(state, name, PRIYA, "priya-raman").await
}

/// The same for the member `who`, whose GitHub login is `login`.
pub(super) async fn enrol_as(
    state: &Arc<AppState>,
    name: &str,
    who: &str,
    login: &str,
) -> (String, String, String) {
    let start = EnrolStart {
        machine_name: name.into(),
        os_user: "priya".into(),
        os: runner_api::Os::Macos,
        arch: "arm64".into(),
        runner_version: "0.1.0".into(),
        server: String::new(),
    };
    let (s, started) = read(
        runner::enrol_start(
            State(state.clone()),
            ClientIp("10.0.0.1".into()),
            Json(start),
        )
        .await,
    )
    .await;
    assert_eq!(s, StatusCode::OK, "{started}");
    let code = started["device_code"].as_str().unwrap().to_string();
    let request = started["request_id"].as_str().unwrap().to_string();
    // Before the person says yes: pending.
    let (s, v) = read(
        runner::enrol_token(
            State(state.clone()),
            Json(EnrolToken {
                device_code: code.clone(),
            }),
        )
        .await,
    )
    .await;
    assert_eq!(
        (s, v["code"].as_str()),
        (StatusCode::BAD_REQUEST, Some("authorization_pending"))
    );
    let priya = claims(who, "member", Some(login));
    let (s, view) = read(
        dash::consent(
            State(state.clone()),
            Extension(priya.clone()),
            Path(request.clone()),
        )
        .await,
    )
    .await;
    assert_eq!(
        (s, view["state"].as_str(), view["github_linked"].as_bool()),
        (StatusCode::OK, Some("pending"), Some(true))
    );
    assert_eq!(view["match_code"], started["match_code"]);
    let (s, v) = read(
        dash::answer_consent(
            State(state.clone()),
            Extension(priya),
            Path(request),
            Json(ConsentAnswer { allow: true }),
        )
        .await,
    )
    .await;
    assert_eq!(
        (s, v["state"].as_str()),
        (StatusCode::OK, Some("allowed")),
        "{v}"
    );
    let (s, tokens) = read(
        runner::enrol_token(
            State(state.clone()),
            Json(EnrolToken {
                device_code: code.clone(),
            }),
        )
        .await,
    )
    .await;
    assert_eq!(s, StatusCode::OK, "{tokens}");
    // Handed out once.
    let (s, v) = read(
        runner::enrol_token(State(state.clone()), Json(EnrolToken { device_code: code })).await,
    )
    .await;
    assert_eq!(
        (s, v["code"].as_str()),
        (StatusCode::BAD_REQUEST, Some("expired_token"))
    );
    (
        tokens["access_token"].as_str().unwrap().into(),
        tokens["refresh_token"].as_str().unwrap().into(),
        tokens["device_id"].as_str().unwrap().into(),
    )
}

pub(super) async fn setup() -> (fake_aws::Fake, Arc<AppState>) {
    let f = fake_aws::start().await;
    let state = fake_aws::state_all_tables(&f.url);
    // The one GitHub stand-in of the test process (the end-to-end test's):
    // Priya can write larkspur/checkout; nobody else can read it.
    super::e2e::github();
    member(&f, PRIYA, "member", Some("priya-raman"), "active");
    member(&f, SAM, "member", None, "active");
    member(&f, ADMIN, "admin", Some("dana-k"), "active");
    let on = runner_api::machines::PersonSettings {
        on: true,
        ..Default::default()
    };
    assert_eq!(
        tables(&state)
            .save_settings(TEAM, PRIYA, &on, 0)
            .await
            .unwrap(),
        Write::Done
    );
    (f, state)
}

/// Work of an earlier round that nobody went on from stays the run's, in the
/// very write that takes newer work. What the round sent before is in its
/// finished work.
#[tokio::test]
async fn work_that_is_replaced_stays_open_until_newer_work_has_it() {
    use aws_sdk_dynamodb::types::AttributeValue;
    use common::local_runs::sent;
    let (f, state) = setup().await;
    let (tok, _) = super::handed_tests::claimed(&f, &state, "RUN9").await;
    let good = commit("src/cart.ts", "export const total = 2;\n");
    let earlier = Tables::blob_key(TEAM, "RUN9", 0, "checkpoint");
    let of = |claim| Tables::blob_key(TEAM, "RUN9", 1, &sent::checkpoint(claim));
    let so_far = of(1);
    let had = AttributeValue::S(earlier.clone());
    let t = tables(&state);
    t.set_run(TEAM, "RUN9", &[("local_checkpoint", had)])
        .await
        .unwrap();
    let open = || async {
        let rec = t.run_local(TEAM, "RUN9").await.unwrap().unwrap();
        (rec.checkpoint.clone(), rec.kept.open().to_vec())
    };
    let half = UploadKind::Checkpoint;
    // The run moves on while the work is on its way: neither is written, and
    // what the next claim sent stays as it is.
    t.put_blob(&of(9), &json!("newer")).await.unwrap();
    let epoch = |n: &str| [("lease_epoch", AttributeValue::N(n.into()))];
    post_events(&state, &tok, "RUN9", 1, vec![diff_event(5, &good)]).await;
    let held = f.store.stop_update(&so_far);
    let moves = async {
        held.came.notified().await;
        t.set_run(TEAM, "RUN9", &epoch("9")).await.unwrap();
        held.go.notify_one();
    };
    let late = upload_as(half, &state, &tok, "RUN9", 1, good.clone(), None);
    let ((s, v), ()) = tokio::join!(late, moves);
    assert_eq!(s, StatusCode::CONFLICT, "{v}");
    assert_eq!(open().await, (earlier.clone(), vec![]));
    let newer: Option<Value> = t.blob(&of(9)).await.unwrap();
    assert_eq!(newer, Some(json!("newer")));
    t.set_run(TEAM, "RUN9", &epoch("1")).await.unwrap();
    // However often a long round sends its work, it is one piece.
    for seq in 6..9 {
        post_events(&state, &tok, "RUN9", 1, vec![diff_event(seq, &good)]).await;
        let sent = upload_as(half, &state, &tok, "RUN9", 1, good.clone(), None);
        let (_, v) = sent.await;
        assert_eq!(v["verdict"], "accepted", "{v}");
        let (now, kept) = open().await;
        assert_eq!(now, so_far);
        assert_eq!(kept, [so_far.clone(), earlier.clone()]);
    }
    post_events(&state, &tok, "RUN9", 1, vec![diff_event(9, &good)]).await;
    let (_, v) = upload(&state, &tok, "RUN9", 1, good, None).await;
    assert_eq!(v["verdict"], "accepted", "{v}");
    let (_, kept) = open().await;
    let done = kept.iter().filter(|k| k.contains("/1/upload-")).count();
    assert_eq!((kept.len(), done), (2, 1), "{kept:?}");
    assert!(kept.contains(&earlier), "{kept:?}");
}

/// A round that only checks has the finished work it checks, and what that
/// was begun from: what its machine sends takes the place of both. A claim to
/// code ends that, also when the round has the same number.
#[tokio::test]
async fn what_a_round_that_only_checks_sends_has_the_work_it_checks() {
    use aws_sdk_dynamodb::types::AttributeValue;
    use common::local_runs::sent;
    let (f, state) = setup().await;
    let (tok, _) = super::handed_tests::claimed(&f, &state, "RUN9").await;
    let t = tables(&state);
    let of = |name: &str| Tables::blob_key(TEAM, "RUN9", 0, name);
    let (first, from) = (of("upload-1"), of("checkpoint-1"));
    let asked = RunRecord {
        goes_on_from: from.clone(),
        ..Default::default()
    };
    let mut sets = sent::checks(&asked, 1, &first);
    sets.push(("local_checkpoint", AttributeValue::S(from.clone())));
    sets.push(sent::opened(&[&first, &from]));
    t.set_run(TEAM, "RUN9", &sets).await.unwrap();
    let good = commit("src/cart.ts", "export const total = 2;\n");
    post_events(&state, &tok, "RUN9", 1, vec![diff_event(5, &good)]).await;
    let (_, v) = upload(&state, &tok, "RUN9", 1, good, None).await;
    assert_eq!(v["verdict"], "accepted", "{v}");
    let rec = t.run_local(TEAM, "RUN9").await.unwrap().unwrap();
    let [done] = rec.kept.open() else {
        panic!("{:?}", rec.kept.open());
    };
    assert!(done.contains("/1/upload-"), "{done}");
    let claims = |checks| Work {
        checks,
        ..Default::default()
    };
    for checks in [true, false] {
        let starts = super::goes_on::at_claim(&t, &claims(checks), &rec).await;
        let ends = starts.unwrap().contains(&sent::codes());
        assert_eq!(ends, !checks);
    }
}

#[tokio::test]
async fn a_runner_connects_claims_reports_uploads_and_finishes() {
    let (f, state) = setup().await;
    // No linked GitHub login: no machine.
    {
        let start = EnrolStart {
            machine_name: "Sam's Laptop".into(),
            os_user: "sam".into(),
            os: runner_api::Os::Linux,
            arch: "x86_64".into(),
            runner_version: "0.1.0".into(),
            server: String::new(),
        };
        let (_, started) = read(
            runner::enrol_start(
                State(state.clone()),
                ClientIp("10.0.0.2".into()),
                Json(start),
            )
            .await,
        )
        .await;
        let request = started["request_id"].as_str().unwrap().to_string();
        let (s, v) = read(
            dash::answer_consent(
                State(state.clone()),
                Extension(claims(SAM, "member", None)),
                Path(request),
                Json(ConsentAnswer { allow: true }),
            )
            .await,
        )
        .await;
        assert_eq!(
            (s, v["code"].as_str()),
            (StatusCode::BAD_REQUEST, Some("no_github_link"))
        );
    }
    let (tok, _refresh, device) = enrol(&state, "Priya's MacBook").await;
    seed_run(&f, &state, "RUN1", "SHOP-412").await;

    // The poll offers the round to the ready machine.
    let (s, v) = poll(&state, &tok, beat()).await;
    assert_eq!(s, StatusCode::OK, "{v}");
    let offer = v["offers"][0].clone();
    assert_eq!(
        (offer["run_id"].as_str(), offer["ticket_key"].as_str()),
        (Some("RUN1"), Some("SHOP-412"))
    );
    assert!(v["command"].is_null());

    // Claim: epoch 1, a run token, a read-only clone grant, the brief.
    let (s, claimed) = read(
        runner::claim(
            State(state.clone()),
            bearer(&tok),
            Path("RUN1".into()),
            Json(ClaimRequest {
                offer_id: offer["offer_id"].as_str().unwrap().into(),
            }),
        )
        .await,
    )
    .await;
    assert_eq!(s, StatusCode::OK, "{claimed}");
    assert_eq!(claimed["epoch"], 1);
    assert_eq!(claimed["clone"]["token"], super::e2e::CLONE_TOKEN);
    assert_eq!(claimed["brief"]["plan"][0]["id"], "t1");
    // The run's list says who has the round from here on.
    let rec = tables(&state).run_local(TEAM, "RUN1").await.unwrap();
    let list = rec.unwrap().rounds;
    assert_eq!(list.len(), 1, "{list:?}");
    assert_eq!(
        (list[0].round, list[0].executor, list[0].state.as_str()),
        (1, runner_api::machines::Executor::Local, "working")
    );
    let run_token = claimed["run_token"].as_str().unwrap();
    let rc =
        super::token::read_run(run_token, &state.secrets.jwt_secret, super::now() as u64).unwrap();
    assert_eq!(
        (
            rc.run.as_str(),
            rc.epoch,
            rc.device.as_str(),
            rc.repo.as_str()
        ),
        ("RUN1", 1, device.as_str(), REPO)
    );
    // Claimed once.
    let (s, _) = read(
        runner::claim(
            State(state.clone()),
            bearer(&tok),
            Path("RUN1".into()),
            Json(ClaimRequest {
                offer_id: offer["offer_id"].as_str().unwrap().into(),
            }),
        )
        .await,
    )
    .await;
    assert_eq!(s, StatusCode::CONFLICT);

    // Progress: each seq taken once; the wrong epoch is refused.
    let good = commit(
        "src/cart.ts",
        "export const total = (xs: number[]) => xs.reduce((a, b) => a + b, 0);\n",
    );
    let start = Event {
        seq: 1,
        at: super::rfc(super::now()),
        summary: Summary::Started {
            claude_version: "2.1.345".into(),
            model: "opus".into(),
            only_coderhelm_mcp: true,
            requested_model: String::new(),
            model_note: String::new(),
        },
    };
    let (s, ack) = post_events(&state, &tok, "RUN1", 1, vec![start, diff_event(2, &good)]).await;
    assert_eq!(
        (s, ack["acked_seq"].as_u64(), ack["taken"].as_u64()),
        (StatusCode::OK, Some(2), Some(2)),
        "{ack}"
    );
    let (_, ack) = post_events(&state, &tok, "RUN1", 1, vec![diff_event(2, &good)]).await;
    assert_eq!(ack["taken"], 0);
    let (s, v) = post_events(&state, &tok, "RUN1", 5, vec![diff_event(3, &good)]).await;
    assert_eq!(
        (s, v["code"].as_str()),
        (StatusCode::CONFLICT, Some("epoch_moved"))
    );

    // A path that is never uploaded, and a secret: refused, nothing queued.
    let bad = commit(".github/workflows/ci.yml", "on: push\n");
    post_events(&state, &tok, "RUN1", 1, vec![diff_event(3, &bad)]).await;
    let (s, v) = upload(&state, &tok, "RUN1", 1, bad, None).await;
    assert_eq!(
        (s, v["verdict"].as_str()),
        (StatusCode::OK, Some("refused")),
        "{v}"
    );
    assert!(
        v["notes"]
            .as_array()
            .unwrap()
            .iter()
            .any(|n| n["code"] == "refused_path"),
        "{v}"
    );
    let secret = commit("src/cart.ts", "const key = 'AKIAQWERTYUIOPASDFGH';\n");
    post_events(&state, &tok, "RUN1", 1, vec![diff_event(4, &secret)]).await;
    let (_, v) = upload(&state, &tok, "RUN1", 1, secret, None).await;
    assert_eq!(v["verdict"], "refused");
    assert!(
        v["notes"]
            .as_array()
            .unwrap()
            .iter()
            .any(|n| n["code"] == "secret"),
        "{v}"
    );
    assert!(
        !v.to_string().contains("AKIA"),
        "the value is never said back"
    );
    // Not what the run reported: refused.
    let (_, v) = upload(&state, &tok, "RUN1", 1, good.clone(), None).await;
    assert!(
        v["notes"]
            .as_array()
            .unwrap()
            .iter()
            .any(|n| n["code"] == "hash_mismatch"),
        "{v}"
    );
    assert!(
        !f.store.sent().iter().any(|m| m.contains("\"LocalLand\"")),
        "nothing landed yet"
    );

    // The reported work: accepted, and its landing is queued.
    post_events(&state, &tok, "RUN1", 1, vec![diff_event(5, &good)]).await;
    let (s, v) = upload(&state, &tok, "RUN1", 1, good, None).await;
    assert_eq!(
        (s, v["verdict"].as_str()),
        (StatusCode::OK, Some("accepted")),
        "{v}"
    );
    let landed: Vec<Value> = f
        .store
        .sent()
        .iter()
        .filter_map(|m| serde_json::from_str::<Value>(m).ok())
        .filter(|m| m["type"] == "LocalLand")
        .collect();
    assert_eq!(landed.len(), 1, "{:?}", f.store.sent());
    assert_eq!(landed[0]["epoch"], 1);
    let key = landed[0]["upload_key"].as_str().unwrap();
    assert!(f.store.object("bucket", key).is_some());
    // Kept on the run too: a lost message is no lost work.
    let rows = f.store.rows("runs");
    let run = rows.iter().find(|r| r["run_id"] == "RUN1").unwrap();
    let kept: Value =
        serde_json::from_str(run["local_landing"].as_str().unwrap_or("null")).unwrap();
    assert_eq!(kept["upload_key"], landed[0]["upload_key"]);
    assert_eq!(kept["epoch"], 1);

    // The run page shows it.
    let (s, view) = read(
        dash::run_local(
            State(state.clone()),
            Extension(claims(PRIYA, "member", Some("priya-raman"))),
            Path("RUN1".into()),
        )
        .await,
    )
    .await;
    assert_eq!(
        (s, view["executor"].as_str(), view["state"].as_str()),
        (StatusCode::OK, Some("local"), Some("uploading")),
        "{view}"
    );
    assert_eq!(view["machine_name"], "Priya's MacBook");
    assert_eq!(view["can_choose_local"], true);
    // A teammate sees the person, not the machine's own name.
    let (_, other) = read(
        dash::run_local(
            State(state.clone()),
            Extension(claims(SAM, "member", None)),
            Path("RUN1".into()),
        )
        .await,
    )
    .await;
    assert!(other.get("machine_name").is_none(), "{other}");

    // Older dashboards call any check word they don't know verified: `trust`
    // has only the words they know, and the new field has the exact one.
    use common::local_runs::trust::{FRESH_COPY, MACHINE_ONLY, NOT_TOGETHER, VERIFIED};
    for (stored, known) in [
        (VERIFIED, VERIFIED),
        (MACHINE_ONLY, MACHINE_ONLY),
        (FRESH_COPY, MACHINE_ONLY),
        (NOT_TOGETHER, MACHINE_ONLY),
        ("a_later_word", MACHINE_ONLY),
        ("", ""),
    ] {
        let word = aws_sdk_dynamodb::types::AttributeValue::S(stored.into());
        let t = tables(&state);
        t.set_run(TEAM, "RUN1", &[("local_trust", word)])
            .await
            .unwrap();
        let who = Extension(claims(SAM, "member", None));
        let shown = dash::run_local(State(state.clone()), who, Path("RUN1".into()));
        let (_, view) = read(shown.await).await;
        let word = |field: &str| view[field].as_str().unwrap_or("").to_string();
        assert_eq!(word("trust"), known, "{stored}: {view}");
        assert_eq!(word("trust_detail"), stored, "{view}");
    }

    // Finish: the server checks the work; the lease is given back.
    let (s, v) = read(
        runner::finish(
            State(state.clone()),
            bearer(&tok),
            Path("RUN1".into()),
            Json(FinishRequest {
                round: 1,
                epoch: 1,
                outcome: Outcome::Done,
                code: String::new(),
                resets_at: String::new(),
                readiness: None,
            }),
        )
        .await,
    )
    .await;
    assert_eq!(
        (s, v["next"].as_str()),
        (StatusCode::OK, Some("checking")),
        "{v}"
    );
    // The run token's lease is gone: it ends.
    let rec = tables(&state)
        .run_local(TEAM, "RUN1")
        .await
        .unwrap()
        .unwrap();
    assert!(super::mcp::gate(&rc, Some(&rec), None, None).is_err());

    // The person's card: their machine and the runs it did.
    let (s, me) = read(
        dash::me(
            State(state.clone()),
            Extension(claims(PRIYA, "member", Some("priya-raman"))),
        )
        .await,
    )
    .await;
    assert_eq!(s, StatusCode::OK, "{me}");
    assert_eq!(me["machines"][0]["device_id"], device.as_str());
    assert_eq!(me["machines"][0]["state"], "ready");
    assert_eq!(me["github_linked"], true);
    assert_eq!(me["install_command"], super::dash::install_command());
}

/// Tokens a person's machine uses on their own Claude plan are kept apart:
/// a report sent twice counts once, and none of it reaches the run's cost
/// or its own token counts, which limits, budgets and bills read.
#[tokio::test]
async fn a_machines_tokens_are_counted_once_and_never_as_the_clouds() {
    let (f, state) = setup().await;
    let (tok, _, _) = enrol(&state, "Priya's MacBook").await;
    seed_run(&f, &state, "RUN1", "SHOP-412").await;
    let row = || {
        f.store
            .rows("runs")
            .into_iter()
            .find(|r| r["run_id"] == "RUN1")
            .unwrap()
    };
    const CLOUDS: [&str; 7] = [
        "cost_usd",
        "tokens_in",
        "tokens_out",
        "cache_read_tokens",
        "cache_write_tokens",
        "total_tokens",
        "budget_used",
    ];
    let before = row();
    let (_, v) = poll(&state, &tok, beat()).await;
    let offer_id = v["offers"][0]["offer_id"].as_str().unwrap().to_string();
    let (s, v) = read(
        runner::claim(
            State(state.clone()),
            bearer(&tok),
            Path("RUN1".into()),
            Json(ClaimRequest { offer_id }),
        )
        .await,
    )
    .await;
    assert_eq!(s, StatusCode::OK, "{v}");
    let usage = |seq: u64, cache: Option<u64>| Event {
        seq,
        at: super::rfc(super::now()),
        summary: Summary::Usage {
            input_tokens: 1_000_000,
            output_tokens: 20_000,
            turns: 9,
            minutes: 4,
            cache_read_tokens: cache,
        },
    };
    for _ in 0..2 {
        let (s, v) = post_events(&state, &tok, "RUN1", 1, vec![usage(1, Some(900_000))]).await;
        assert_eq!(s, StatusCode::OK, "{v}");
    }
    let used = |rec: &Value| {
        ["input", "cache_read", "output"].map(|k| {
            rec[format!("machine_{k}_tokens")]
                .as_f64()
                .unwrap_or_default() as u64
        })
    };
    assert_eq!(used(&row()), [100_000, 900_000, 20_000]);
    // A runner that doesn't tell cache reads apart: all of it is input.
    post_events(&state, &tok, "RUN1", 1, vec![usage(2, None)]).await;
    assert_eq!(used(&row()), [1_100_000, 900_000, 40_000]);
    let after = row();
    for k in CLOUDS {
        assert_eq!(before[k], after[k], "{k} is the cloud's own");
    }
    let (_, view) = read(
        dash::run_local(
            State(state.clone()),
            Extension(claims(PRIYA, "member", Some("priya-raman"))),
            Path("RUN1".into()),
        )
        .await,
    )
    .await;
    assert_eq!(
        view["usage"]["claude_plan"]["output_tokens"], 40_000,
        "{view}"
    );
    assert_eq!(view["usage"]["cloud"]["total_tokens"], 0, "{view}");
}

/// A run whose ticket named no repository works in the one CoderHelm chose.
/// Its renewed token names that one and no other, as the first did.
#[tokio::test]
async fn a_renewed_token_keeps_the_one_repository_coderhelm_chose() {
    let (f, state) = setup().await;
    let (tok, _refresh, _device) = enrol(&state, "Priya's MacBook").await;
    seed_run(&f, &state, "RUN3", "SHOP-414").await;
    f.store.put(
        "runs",
        &[
            ("team_id", json!(TEAM)),
            ("run_id", json!("RUN3")),
            ("repo", json!(REPO)),
            ("repo_owner", json!("")),
            ("repo_name", json!("")),
            ("ticket_id", json!("SHOP-414")),
            ("installation_id", json!(7)),
            ("status", json!("running")),
            ("title", json!("Show the order total")),
            ("assignee_id", json!(PRIYA)),
        ],
    );
    let (_, v) = poll(&state, &tok, beat()).await;
    let offer = v["offers"][0]["offer_id"].as_str().unwrap().to_string();
    let (_, claimed) = read(
        runner::claim(
            State(state.clone()),
            bearer(&tok),
            Path("RUN3".into()),
            Json(ClaimRequest { offer_id: offer }),
        )
        .await,
    )
    .await;
    let mut b = beat();
    b.held = vec![runner_api::poll::HeldRun {
        run_id: "RUN3".into(),
        round: 1,
        epoch: 1,
        acked_seq: 0,
        alive: true,
        interrupted: false,
    }];
    let (_, v) = poll(&state, &tok, b).await;
    assert_eq!(v["leases"][0]["verdict"], "held", "{v}");
    for t in [&claimed["run_token"], &v["leases"][0]["run_token"]] {
        let c = super::token::read_run(
            t.as_str().unwrap(),
            &state.secrets.jwt_secret,
            super::now() as u64,
        )
        .unwrap();
        assert_eq!(c.repo, REPO);
        assert!(c.repos.is_empty(), "{:?}", c.repos);
        assert!(super::brain::scoped_repo(&c.repo, &c.repos, None).is_ok());
        let other = super::brain::scoped_repo(&c.repo, &c.repos, Some("larkspur/billing"));
        assert!(other.is_err());
    }
}

#[tokio::test]
async fn a_stale_epoch_is_refused_everywhere_after_a_take_over() {
    let (f, state) = setup().await;
    let (tok, _refresh, _device) = enrol(&state, "Priya's MacBook").await;
    seed_run(&f, &state, "RUN2", "SHOP-413").await;
    let (_, v) = poll(&state, &tok, beat()).await;
    let offer = v["offers"][0]["offer_id"].as_str().unwrap().to_string();
    let (_, claimed) = read(
        runner::claim(
            State(state.clone()),
            bearer(&tok),
            Path("RUN2".into()),
            Json(ClaimRequest { offer_id: offer }),
        )
        .await,
    )
    .await;
    assert_eq!(claimed["epoch"], 1);
    // The cloud takes it: the epoch moves on.
    let t = tables(&state);
    assert_eq!(
        t.take_over(TEAM, "RUN2", 1, "cloud:w", super::now(), &[])
            .await
            .unwrap(),
        Write::Done
    );
    let good = commit("src/cart.ts", "x\n");
    let (s, v) = post_events(&state, &tok, "RUN2", 1, vec![diff_event(1, &good)]).await;
    assert_eq!(
        (s, v["code"].as_str()),
        (StatusCode::CONFLICT, Some("epoch_moved"))
    );
    let (s, _) = upload(&state, &tok, "RUN2", 1, good, None).await;
    assert_eq!(s, StatusCode::CONFLICT);
    let (s, _) = read(
        runner::finish(
            State(state.clone()),
            bearer(&tok),
            Path("RUN2".into()),
            Json(FinishRequest {
                round: 1,
                epoch: 1,
                outcome: Outcome::Done,
                code: String::new(),
                resets_at: String::new(),
                readiness: None,
            }),
        )
        .await,
    )
    .await;
    assert_eq!(s, StatusCode::CONFLICT);
    // Its heartbeat is told the run moved on, with no fresh token.
    let mut b = beat();
    b.held = vec![runner_api::poll::HeldRun {
        run_id: "RUN2".into(),
        round: 1,
        epoch: 1,
        acked_seq: 0,
        alive: true,
        interrupted: false,
    }];
    let (_, v) = poll(&state, &tok, b).await;
    assert_eq!(v["leases"][0]["verdict"], "epoch_moved", "{v}");
    assert!(v["leases"][0].get("run_token").is_none());
    // And its run token is dead.
    let rec = t.run_local(TEAM, "RUN2").await.unwrap().unwrap();
    let rc = super::token::read_run(
        claimed["run_token"].as_str().unwrap(),
        &state.secrets.jwt_secret,
        super::now() as u64,
    )
    .unwrap();
    assert_eq!(
        super::mcp::gate(&rc, Some(&rec), None, None),
        Err(super::mcp::Gate::EpochMoved)
    );
}

#[tokio::test]
async fn the_kill_switch_stops_every_machine_and_refuses_uploads() {
    let (f, state) = setup().await;
    let (tok, _refresh, _device) = enrol(&state, "Priya's MacBook").await;
    seed_run(&f, &state, "RUN3", "SHOP-414").await;
    let (_, v) = poll(&state, &tok, beat()).await;
    let offer = v["offers"][0]["offer_id"].as_str().unwrap().to_string();
    read(
        runner::claim(
            State(state.clone()),
            bearer(&tok),
            Path("RUN3".into()),
            Json(ClaimRequest { offer_id: offer }),
        )
        .await,
    )
    .await;
    // A member can't pull it.
    let (s, _) = read(
        dash::kill(
            State(state.clone()),
            Extension(claims(PRIYA, "member", None)),
            Json(runner_api::machines::KillSwitch { paused: true }),
        )
        .await,
    )
    .await;
    assert_eq!(s, StatusCode::FORBIDDEN);
    let (s, v) = read(
        dash::kill(
            State(state.clone()),
            Extension(claims(ADMIN, "admin", Some("dana-k"))),
            Json(runner_api::machines::KillSwitch { paused: true }),
        )
        .await,
    )
    .await;
    assert_eq!(
        (s, v["paused"].as_bool()),
        (StatusCode::OK, Some(true)),
        "{v}"
    );
    let (_, v) = poll(&state, &tok, beat()).await;
    assert_eq!(v["command"]["do"], "stop_all", "{v}");
    assert!(v["offers"].as_array().unwrap().is_empty());
    let good = commit("src/cart.ts", "x\n");
    post_events(&state, &tok, "RUN3", 1, vec![diff_event(1, &good)]).await;
    let (s, v) = upload(&state, &tok, "RUN3", 1, good, None).await;
    assert_eq!(
        (s, v["code"].as_str()),
        (StatusCode::FORBIDDEN, Some("paused"))
    );
    let audit = f
        .store
        .items("settings", TEAM)
        .iter()
        .any(|i| i.to_string().contains("local_runs_paused"));
    assert!(audit, "the kill switch is in the audit log");
    // Lifted: offers again.
    read(
        dash::kill(
            State(state.clone()),
            Extension(claims(ADMIN, "admin", Some("dana-k"))),
            Json(runner_api::machines::KillSwitch { paused: false }),
        )
        .await,
    )
    .await;
    let (_, v) = poll(&state, &tok, beat()).await;
    assert!(v["command"].is_null(), "{v}");
}

#[tokio::test]
async fn a_fresh_team_reads_every_capability_on_and_an_admins_off_is_kept_with_who() {
    use runner_api::policy::Capability;
    let (_f, state) = setup().await;
    let admin = claims(ADMIN, "admin", Some("dana-k"));
    // GET for a team that never saved the block: every capability on, and
    // work waits for the machine.
    let (s, v) = read(dash::policy(State(state.clone()), Extension(admin.clone())).await).await;
    assert_eq!(s, StatusCode::OK, "{v}");
    for (path, want) in [
        ("/data/team_sources", true),
        ("/data/infra_tools", true),
        ("/data/team_tools", true),
        ("/data/own_databases", true),
        ("/services/on", true),
        ("/services/builds", true),
        ("/services/job_container", true),
        ("/own_setup/on", true),
        ("/own_mcp/on", true),
    ] {
        assert_eq!(
            v.pointer(path).and_then(Value::as_bool),
            Some(want),
            "{path}: {v}"
        );
    }
    assert_eq!(v["fallback"], "wait");
    assert!(v.get("turned_off").is_none(), "{v}");

    // The admin turns team data sources off: kept, with who.
    let mut off: runner_api::policy::LocalRunsPolicy = serde_json::from_value(v).unwrap();
    off.data.team_sources = false;
    let (s, v) =
        read(dash::save_policy(State(state.clone()), Extension(admin.clone()), Json(off)).await)
            .await;
    assert_eq!(s, StatusCode::OK, "{v}");
    let (_, v) = read(dash::policy(State(state.clone()), Extension(admin.clone())).await).await;
    assert_eq!(v["data"]["team_sources"], false, "{v}");
    assert_eq!(v["data"]["infra_tools"], true, "{v}");
    let p: runner_api::policy::LocalRunsPolicy = serde_json::from_value(v).unwrap();
    let t = p
        .turned_off_by(Capability::TeamSources)
        .expect("who turned it off");
    assert!(!t.by.is_empty() && !t.at.is_empty());
    assert_eq!(t.by_id, ADMIN);

    // The person's Your machine says it too.
    let (_, me) = read(
        dash::me(
            State(state.clone()),
            Extension(claims(PRIYA, "member", Some("priya-raman"))),
        )
        .await,
    )
    .await;
    assert_eq!(me["team"]["data"]["team_sources"], false, "{me}");
    assert_eq!(
        me["team"]["data"]["team_sources_off"]["by_id"], ADMIN,
        "{me}"
    );
}

#[tokio::test]
async fn policy_saves_are_checked_and_versioned() {
    use common::agent_policy::store::{PolicyStore, StoreError};
    let (_f, state) = setup().await;
    let admin = claims(ADMIN, "admin", Some("dana-k"));
    let bad = runner_api::policy::LocalRunsPolicy {
        fallback_minutes: 0,
        ..Default::default()
    };
    let (s, _) =
        read(dash::save_policy(State(state.clone()), Extension(admin.clone()), Json(bad)).await)
            .await;
    assert_eq!(s, StatusCode::BAD_REQUEST);
    let (s, _) = read(
        dash::save_policy(
            State(state.clone()),
            Extension(claims(PRIYA, "member", None)),
            Json(Default::default()),
        )
        .await,
    )
    .await;
    assert_eq!(s, StatusCode::FORBIDDEN);
    let good = runner_api::policy::LocalRunsPolicy {
        fallback_minutes: 20,
        repos: vec![REPO.into()],
        ..Default::default()
    };
    let (s, v) =
        read(dash::save_policy(State(state.clone()), Extension(admin), Json(good)).await).await;
    assert_eq!(
        (s, v["fallback_minutes"].as_u64()),
        (StatusCode::OK, Some(20)),
        "{v}"
    );
    // The stored policy moved on a version; a save over an older one is refused.
    let st = common::agent_policy::store::DynamoStore::new(
        state.dynamo.clone(),
        state.config.settings_table_name.clone(),
    );
    let p = st.load(TEAM).await.unwrap();
    assert!(p.version >= 1);
    assert!(matches!(
        st.save(TEAM, &p, p.version.saturating_sub(1)).await,
        Err(StoreError::Conflict)
    ));
}

async fn refreshed(state: &Arc<AppState>, device: &str, token: &str) -> (StatusCode, Value) {
    read(
        runner::refresh(
            State(state.clone()),
            Json(Refresh {
                device_id: device.into(),
                refresh_token: token.into(),
            }),
        )
        .await,
    )
    .await
}

/// Moves what the server noted about replaced tokens into the past.
async fn minutes_pass(state: &Arc<AppState>, device: &str, minutes: i64) {
    let d = tables(state).device(TEAM, device).await.unwrap().unwrap();
    let mut l = d.refresh_replaced;
    l.iter_mut().for_each(|r| r.at -= minutes * 60);
    let v = |t: String| aws_sdk_dynamodb::types::AttributeValue::S(t);
    state
        .dynamo
        .update_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", v(TEAM.into()))
        .key(
            "sk",
            v(format!(
                "{}{device}",
                common::local_runs::store::RUNNER_PREFIX
            )),
        )
        .update_expression("SET refresh_replaced = :l")
        .expression_attribute_values(":l", v(serde_json::to_string(&l).unwrap()))
        .send()
        .await
        .unwrap();
}

#[tokio::test]
async fn two_refreshes_at_once_keep_the_machine() {
    let (_f, state) = setup().await;
    let (_, mut token, device) = enrol(&state, "Priya's MacBook").await;
    for round in 0..20 {
        // As two commands send them: the same token, at the same moment.
        let (a, b) = tokio::join!(
            refreshed(&state, &device, &token),
            refreshed(&state, &device, &token)
        );
        let (won, lost) = if a.0 == StatusCode::OK {
            (a, b)
        } else {
            (b, a)
        };
        assert_eq!(won.0, StatusCode::OK, "round {round}: {} {}", won.1, lost.1);
        // Told to try again, with no token; an older runner tries again on
        // this code and never deletes anything on it.
        assert_eq!(
            (lost.0, lost.1["code"].as_str()),
            (StatusCode::SERVICE_UNAVAILABLE, Some("unavailable")),
            "round {round}"
        );
        assert!(lost.1.get("refresh_token").is_none() && lost.1.get("access_token").is_none());
        let access = won.1["access_token"].as_str().unwrap().to_string();
        let (s, v) = poll(&state, &access, beat()).await;
        assert_eq!(s, StatusCode::OK, "round {round}: {v}");
        // The same, a moment after the new one was used.
        let (s, _) = refreshed(&state, &device, &token).await;
        assert_eq!(s, StatusCode::SERVICE_UNAVAILABLE, "round {round}");
        token = won.1["refresh_token"].as_str().unwrap().to_string();
    }
    let d = tables(&state).device(TEAM, &device).await.unwrap().unwrap();
    assert!(d.active());
}

#[tokio::test]
async fn an_answer_that_never_arrived_leaves_the_machine_connected() {
    let (f, state) = setup().await;
    let (_, old, device) = enrol(&state, "Priya's MacBook").await;
    let (s, lost) = refreshed(&state, &device, &old).await;
    assert_eq!(s, StatusCode::OK);
    // The machine only has the old one: refused for a minute, then taken.
    let (s, _) = refreshed(&state, &device, &old).await;
    assert_eq!(s, StatusCode::SERVICE_UNAVAILABLE);
    minutes_pass(&state, &device, 1).await;
    let (s, next) = refreshed(&state, &device, &old).await;
    assert_eq!(s, StatusCode::OK, "{next}");
    // The lost tokens are dead, and the new ones work.
    let (s, v) = poll(&state, lost["access_token"].as_str().unwrap(), beat()).await;
    assert_eq!(
        (s, v["code"].as_str()),
        (StatusCode::UNAUTHORIZED, Some("unauthorized"))
    );
    let (s, _) = poll(&state, next["access_token"].as_str().unwrap(), beat()).await;
    assert_eq!(s, StatusCode::OK);
    // The audit log and the person are told, once.
    let kept = |what: &str| {
        f.store
            .items("settings", TEAM)
            .iter()
            .filter(|i| i.to_string().contains(what))
            .count()
    };
    assert_eq!(kept("runner_signin_renewed"), 1);
    assert_eq!(kept("LOCAL_INBOX#"), 1);
    // Somebody who did have the lost one is found out.
    minutes_pass(&state, &device, 2).await;
    let (s, v) = refreshed(&state, &device, lost["refresh_token"].as_str().unwrap()).await;
    assert_eq!(
        (s, v["code"].as_str()),
        (StatusCode::UNAUTHORIZED, Some("device_revoked"))
    );
    // Every token of the machine ends with it.
    let (s, _) = poll(&state, next["access_token"].as_str().unwrap(), beat()).await;
    assert_eq!(s, StatusCode::UNAUTHORIZED);
}

/// Only a token CoderHelm gave to the machine can remove it.
#[tokio::test]
async fn an_unknown_token_never_removes_a_machine() {
    let (_f, state) = setup().await;
    let (tok, token, device) = enrol(&state, "Priya's MacBook").await;
    let (_, others, other) = enrol(&state, "Priya's Linux box").await;
    for bad in ["chr_made-up", "", others.as_str()] {
        let (s, v) = refreshed(&state, &device, bad).await;
        assert_eq!(
            (s, v["code"].as_str()),
            (StatusCode::UNAUTHORIZED, Some("unauthorized")),
            "{bad}"
        );
    }
    // Many times: held back, and still nothing removed. (The hour can turn
    // over in between, so not every one past the limit.)
    let mut held_back = 0;
    for i in 0..60 {
        let (s, _) = refreshed(&state, &device, &format!("chr_guess-{i}")).await;
        assert!(s == StatusCode::UNAUTHORIZED || s == StatusCode::TOO_MANY_REQUESTS);
        held_back += usize::from(s == StatusCode::TOO_MANY_REQUESTS);
    }
    assert!(held_back >= 20, "{held_back}");
    for d in [&device, &other] {
        let d = tables(&state).device(TEAM, d).await.unwrap().unwrap();
        assert!(d.active());
    }
    // The machine's own refresh is never held up by them.
    assert_eq!(poll(&state, &tok, beat()).await.0, StatusCode::OK);
    let (s, next) = refreshed(&state, &device, &token).await;
    assert_eq!(s, StatusCode::OK, "{next}");
    // One it really had and replaced, long gone from the list: a copy.
    let (s, _) = poll(&state, next["access_token"].as_str().unwrap(), beat()).await;
    assert_eq!(s, StatusCode::OK);
    minutes_pass(&state, &device, 60).await;
    let (s, next) = refreshed(&state, &device, next["refresh_token"].as_str().unwrap()).await;
    assert_eq!(s, StatusCode::OK, "{next}");
    let d = tables(&state).device(TEAM, &device).await.unwrap().unwrap();
    assert!(d
        .refresh_replaced
        .iter()
        .all(|r| r.hash != super::token::hash(&token)));
    let (s, v) = refreshed(&state, &device, &token).await;
    assert_eq!(
        (s, v["reason"].as_str()),
        (StatusCode::UNAUTHORIZED, Some("refresh_reused"))
    );
    let d = tables(&state).device(TEAM, &device).await.unwrap().unwrap();
    assert!(!d.active());
}

/// A machine connected before tokens were signed goes on as it was.
#[tokio::test]
async fn an_unsigned_token_from_before_still_works() {
    let (_f, state) = setup().await;
    let (_, _, device) = enrol(&state, "Priya's MacBook").await;
    let d = tables(&state).device(TEAM, &device).await.unwrap().unwrap();
    let old = super::token::secret(super::token::REFRESH_PREFIX);
    let w = tables(&state)
        .rotate_refresh(
            TEAM,
            &device,
            &d.refresh_hash,
            &super::token::hash(&old),
            super::now() + 86_400,
            &[],
            false,
        )
        .await;
    assert_eq!(w, Ok(Write::Done));
    let (s, next) = refreshed(&state, &device, &old).await;
    assert_eq!(s, StatusCode::OK, "{next}");
    let (s, _) = poll(&state, next["access_token"].as_str().unwrap(), beat()).await;
    assert_eq!(s, StatusCode::OK);
    minutes_pass(&state, &device, 2).await;
    let (s, v) = refreshed(&state, &device, &old).await;
    assert_eq!(
        (s, v["reason"].as_str()),
        (StatusCode::UNAUTHORIZED, Some("refresh_reused"))
    );
}

/// A copy of a machine's refresh token: of the one it holds or of one it
/// already replaced, used before the machine or after it.
#[tokio::test]
async fn a_copied_sign_in_ends_with_the_machine() {
    let (_f, state) = setup().await;
    let access = |v: &Value| v["access_token"].as_str().unwrap().to_string();
    let next = |v: &Value| v["refresh_token"].as_str().unwrap().to_string();
    let gone = |r: (StatusCode, Value)| {
        assert_eq!(
            (r.0, r.1["reason"].as_str()),
            (StatusCode::UNAUTHORIZED, Some("refresh_reused")),
            "{}",
            r.1
        )
    };

    // The current one, the copy first and used: the machine's own refresh
    // is refused for a minute, then ends both.
    let (_, token, device) = enrol(&state, "Mac one").await;
    let (_, copy) = refreshed(&state, &device, &token).await;
    assert_eq!(poll(&state, &access(&copy), beat()).await.0, StatusCode::OK);
    let (s, _) = refreshed(&state, &device, &token).await;
    assert_eq!(s, StatusCode::SERVICE_UNAVAILABLE);
    minutes_pass(&state, &device, 2).await;
    gone(refreshed(&state, &device, &token).await);
    gone(poll(&state, &access(&copy), beat()).await);
    gone(refreshed(&state, &device, &next(&copy)).await);

    // The current one, the copy first and silent: the machine goes on, and
    // what the copy got is dead.
    let (_, token, device) = enrol(&state, "Mac two").await;
    let (_, copy) = refreshed(&state, &device, &token).await;
    minutes_pass(&state, &device, 2).await;
    let (s, own) = refreshed(&state, &device, &token).await;
    assert_eq!(s, StatusCode::OK, "{own}");
    let (s, _) = poll(&state, &access(&copy), beat()).await;
    assert_eq!(s, StatusCode::UNAUTHORIZED);
    assert_eq!(poll(&state, &access(&own), beat()).await.0, StatusCode::OK);

    // The one it held, the machine first: any call with the new access
    // token is enough to make the copy one.
    let (_, token, device) = enrol(&state, "Mac three").await;
    let (_, own) = refreshed(&state, &device, &token).await;
    assert_eq!(poll(&state, &access(&own), beat()).await.0, StatusCode::OK);
    let (s, v) = refreshed(&state, &device, &token).await;
    assert_eq!(s, StatusCode::SERVICE_UNAVAILABLE);
    assert!(v.get("access_token").is_none());
    minutes_pass(&state, &device, 2).await;
    gone(refreshed(&state, &device, &token).await);

    // A replaced one, before the machine used its new one: one token, once.
    // The machine's next call and refresh end it.
    let (_, token, device) = enrol(&state, "Mac four").await;
    let (_, own) = refreshed(&state, &device, &token).await;
    minutes_pass(&state, &device, 2).await;
    let (s, copy) = refreshed(&state, &device, &token).await;
    assert_eq!(s, StatusCode::OK);
    minutes_pass(&state, &device, 2).await;
    let (s, v) = refreshed(&state, &device, &token).await;
    assert_eq!(
        (s, v["code"].as_str()),
        (StatusCode::UNAUTHORIZED, Some("unauthorized")),
        "a second one: {v}"
    );
    assert_eq!(poll(&state, &access(&copy), beat()).await.0, StatusCode::OK);
    let (s, _) = poll(&state, &access(&own), beat()).await;
    assert_eq!(s, StatusCode::UNAUTHORIZED);
    gone(refreshed(&state, &device, &next(&own)).await);
    gone(poll(&state, &access(&copy), beat()).await);
}

#[tokio::test]
async fn removed_machines_and_members_are_wiped() {
    let (f, state) = setup().await;
    let (tok, refresh, device) = enrol(&state, "Priya's MacBook").await;
    // A refresh swaps both tokens; the replaced one, used again after the
    // new one was in use, removes the machine.
    let (s, next) = refreshed(&state, &device, &refresh).await;
    assert_eq!(s, StatusCode::OK, "{next}");
    let (s, _) = poll(&state, next["access_token"].as_str().unwrap(), beat()).await;
    assert_eq!(s, StatusCode::OK);
    minutes_pass(&state, &device, 2).await;
    let (s, v) = refreshed(&state, &device, &refresh).await;
    assert_eq!(
        (s, v["code"].as_str(), v["reason"].as_str()),
        (
            StatusCode::UNAUTHORIZED,
            Some("device_revoked"),
            Some("refresh_reused")
        )
    );
    let (s, v) = poll(&state, &tok, beat()).await;
    assert_eq!(
        (s, v["code"].as_str()),
        (StatusCode::UNAUTHORIZED, Some("device_revoked"))
    );
    let d = tables(&state).device(TEAM, &device).await.unwrap().unwrap();
    assert!(!d.active());

    // A second machine; its person leaves the team.
    let (tok2, _, device2) = enrol(&state, "Priya's Linux box").await;
    let (s, _) = poll(&state, &tok2, beat()).await;
    assert_eq!(s, StatusCode::OK);
    super::runner::remove_person_devices(&state, TEAM, PRIYA, "dana@larkspur.example").await;
    member(&f, PRIYA, "member", Some("priya-raman"), "invited");
    let (s, v) = poll(&state, &tok2, beat()).await;
    assert_eq!(
        (s, v["code"].as_str()),
        (StatusCode::UNAUTHORIZED, Some("device_revoked"))
    );
    assert!(!tables(&state)
        .device(TEAM, &device2)
        .await
        .unwrap()
        .unwrap()
        .active());
    let audit = f
        .store
        .items("settings", TEAM)
        .iter()
        .filter(|i| i.to_string().contains("runner_revoked"))
        .count();
    assert!(audit >= 2, "each removal is in the audit log");
}

#[tokio::test]
async fn a_member_gone_from_the_team_is_answered_member_removed() {
    let (f, state) = setup().await;
    let (tok, _, device) = enrol(&state, "Priya's MacBook").await;
    member(&f, PRIYA, "member", Some("priya-raman"), "invited");
    let (s, v) = poll(&state, &tok, beat()).await;
    assert_eq!(
        (s, v["code"].as_str()),
        (StatusCode::FORBIDDEN, Some("member_removed"))
    );
    assert!(!tables(&state)
        .device(TEAM, &device)
        .await
        .unwrap()
        .unwrap()
        .active());
}

#[tokio::test]
async fn a_held_round_starts_when_its_person_says_yes() {
    let (f, state) = setup().await;
    let t = tables(&state);
    let ask = runner_api::machines::PersonSettings {
        on: true,
        ask_before_start: true,
        ..Default::default()
    };
    assert_eq!(
        t.save_settings(TEAM, PRIYA, &ask, 1).await.unwrap(),
        Write::Done
    );
    let (tok, _, _) = enrol(&state, "Priya's MacBook").await;
    seed_run(&f, &state, "RUN4", "SHOP-415").await;
    let (_, v) = poll(&state, &tok, beat()).await;
    assert_eq!(v["offers"][0]["approved"], false, "{v}");
    assert_eq!(
        t.run_local(TEAM, "RUN4").await.unwrap().unwrap().state,
        Some(runner_api::machines::LocalState::AwaitingStart)
    );
    // Only the person's own round.
    let (s, _) = read(
        dash::run_start(
            State(state.clone()),
            Extension(claims(SAM, "member", None)),
            Path("RUN4".into()),
            Default::default(),
        )
        .await,
    )
    .await;
    assert_eq!(s, StatusCode::CONFLICT);
    let (s, v) = read(
        dash::run_start(
            State(state.clone()),
            Extension(claims(PRIYA, "member", Some("priya-raman"))),
            Path("RUN4".into()),
            Default::default(),
        )
        .await,
    )
    .await;
    assert_eq!(s, StatusCode::OK, "{v}");
    let (_, v) = poll(&state, &tok, beat()).await;
    assert_eq!(v["offers"][0]["approved"], true, "{v}");
    let audit = f
        .store
        .items("settings", TEAM)
        .iter()
        .any(|i| i.to_string().contains("local_run_start_approved"));
    assert!(audit);
}

#[tokio::test]
async fn people_rate_a_local_run_once_each() {
    let (f, state) = setup().await;
    let (tok, _, _) = enrol(&state, "Priya's MacBook").await;
    seed_run(&f, &state, "RUN5", "SHOP-416").await;
    let (_, v) = poll(&state, &tok, beat()).await;
    let offer = v["offers"][0]["offer_id"].as_str().unwrap().to_string();
    read(
        runner::claim(
            State(state.clone()),
            bearer(&tok),
            Path("RUN5".into()),
            Json(ClaimRequest { offer_id: offer }),
        )
        .await,
    )
    .await;
    let rate = |who: Claims, good: bool| {
        let state = state.clone();
        async move {
            read(
                dash::run_rating(
                    State(state),
                    Extension(who),
                    Path("RUN5".into()),
                    Json(dash::RatingBody {
                        good,
                        reasons: vec!["missed_part".into()],
                    }),
                )
                .await,
            )
            .await
        }
    };
    let (s, v) = rate(claims(SAM, "member", None), true).await;
    assert_eq!(
        (s, v["run_id"].as_str()),
        (StatusCode::OK, Some("RUN5")),
        "{v}"
    );
    rate(claims(SAM, "member", None), false).await;
    let (s, _) = rate(claims(PRIYA, "member", Some("priya-raman")), false).await;
    assert_eq!(s, StatusCode::OK);
    let (s, _) = rate(claims("USER#vik", "viewer", None), true).await;
    assert_eq!(s, StatusCode::FORBIDDEN);
    let items = f.store.items("settings", TEAM);
    let sam: Vec<&Value> = items
        .iter()
        .filter(|i| i["sk"] == "LOCAL_RATING#RUN5#USER#sam")
        .collect();
    assert_eq!(sam.len(), 1, "a repeat overwrites");
    assert_eq!(sam[0]["good"], false);
    let own = items
        .iter()
        .find(|i| i["sk"] == "LOCAL_RATING#RUN5#USER#priya")
        .unwrap();
    assert_eq!(own["self_rated"], true);
    assert!(items
        .iter()
        .any(|i| i.to_string().contains("local_run_rated")));
}

#[tokio::test]
async fn a_fresh_person_who_enrols_is_on_and_their_next_ticket_routes_to_the_machine() {
    let (_f, state) = setup().await;
    let t = super::tables(&state);
    let team = claims(PRIYA, "member", Some("priya-raman")).team_id;
    // A person with nothing saved (the fixture's settings removed).
    state
        .dynamo
        .delete_item()
        .table_name(&state.config.settings_table_name)
        .key(
            "pk",
            aws_sdk_dynamodb::types::AttributeValue::S(team.clone()),
        )
        .key(
            "sk",
            aws_sdk_dynamodb::types::AttributeValue::S(format!(
                "{}{PRIYA}",
                common::local_runs::store::PERSON_PREFIX
            )),
        )
        .send()
        .await
        .unwrap();
    assert_eq!(t.settings_of(&team, PRIYA).await.unwrap().version, 0);
    let (_tok, _refresh, device) = enrol(&state, "Priya's MacBook").await;
    // Allowing the machine saved "on" for her.
    let set = t.settings_of(&team, PRIYA).await.unwrap();
    assert!(set.on);
    assert_eq!(set.version, 1);
    // The next labelled ticket: the router reads exactly these settings and
    // this machine (as its heartbeat reports it).
    let policy = runner_api::policy::LocalRunsPolicy::default();
    let mut m = t
        .device(&team, &device)
        .await
        .unwrap()
        .unwrap()
        .for_route(0);
    m.last_seen = super::now();
    m.ready_repos = vec!["larkspur/checkout".into()];
    m.free_slots = 1;
    m.claude_version = "2.1.352".into();
    m.runner_version = "0.1.0".into();
    let d = common::local_runs::route::decide(&common::local_runs::route::Input {
        policy: Some(&policy),
        repo: "larkspur/checkout",
        assignee_name: "Priya Raman",
        assignee: Some(common::local_runs::route::Assignee {
            user_id: PRIYA.into(),
            role: "member".into(),
            github_linked: true,
            can_read: true,
        }),
        settings: Some(&set),
        machines: &[m],
        now: super::now(),
        ..Default::default()
    });
    assert_eq!(d.executor, runner_api::machines::Executor::Local);
    assert_eq!(d.device.as_deref(), Some(device.as_str()));
}

#[tokio::test]
async fn a_person_who_turned_it_off_stays_off_after_enrolling() {
    let (_f, state) = setup().await;
    let t = super::tables(&state);
    let team = claims(PRIYA, "member", Some("priya-raman")).team_id;
    let off = runner_api::machines::PersonSettings {
        on: false,
        ..Default::default()
    };
    // Priya saves "off" herself (over whatever the fixture saved).
    let before = t.settings_of(&team, PRIYA).await.unwrap().version;
    let w = t.save_settings(&team, PRIYA, &off, before).await.unwrap();
    assert_eq!(w, common::local_runs::store::Write::Done);
    enrol(&state, "Priya's MacBook").await;
    let set = t.settings_of(&team, PRIYA).await.unwrap();
    assert!(!set.on);
    assert_eq!(set.version, before + 1);
}

/// "Can my machine run tickets" is one answer: the poll hands the runner
/// the words Your machine and the person's summary show, ready or not.
#[tokio::test]
async fn the_terminal_and_your_machine_give_the_same_answer() {
    let (_f, state) = setup().await;
    let (tok, _, device) = enrol(&state, "Priya's MacBook").await;
    let mine = claims(PRIYA, "member", Some("priya-raman"));
    let page = |state: Arc<AppState>, mine: Claims| async move {
        let (s, me) = read(dash::me(State(state), Extension(mine)).await).await;
        assert_eq!(s, StatusCode::OK, "{me}");
        me
    };
    let (s, v) = poll(&state, &tok, beat()).await;
    assert_eq!(s, StatusCode::OK, "{v}");
    assert_eq!(v["verdict"]["state"], "ready", "{v}");
    assert_eq!(v["verdict"]["headline"], "Ready: tickets run on this Mac.");
    let me = page(state.clone(), mine.clone()).await;
    let m = me["machines"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["device_id"] == device.as_str())
        .unwrap()
        .clone();
    assert_eq!(m["verdict"], v["verdict"]);
    assert_eq!(me["verdict"], v["verdict"]);
    // The bell's answer carries it too, for the menu on every page.
    let (_, inbox) = read(
        dash::inbox(
            State(state.clone()),
            Extension(mine.clone()),
            Default::default(),
        )
        .await,
    )
    .await;
    assert_eq!(inbox["verdict"], v["verdict"]);

    // Signed out: the same reason and fix on both sides.
    let mut out = beat();
    out.readiness = vec![runner_api::Readiness::ClaudeSignedOut];
    let (_, v) = poll(&state, &tok, out).await;
    assert_eq!(v["verdict"]["state"], "not_ready");
    assert_eq!(
        v["verdict"]["headline"],
        "Not running tickets: Claude is signed out for CoderHelm runs."
    );
    assert_eq!(v["verdict"]["fix_command"], "coderhelm claude-login");
    let me = page(state.clone(), mine.clone()).await;
    assert_eq!(me["verdict"], v["verdict"]);

    // "Run my tickets here" off: the person's own switch, named.
    let t = tables(&state);
    let set = t.settings_of(TEAM, PRIYA).await.unwrap();
    let off = runner_api::machines::PersonSettings {
        on: false,
        ..set.clone()
    };
    t.save_settings(TEAM, PRIYA, &off, set.version)
        .await
        .unwrap();
    let (_, v) = poll(&state, &tok, beat()).await;
    assert_eq!(v["verdict"]["state"], "off");
    assert_eq!(
        v["verdict"]["fix_command"],
        "coderhelm settings set run-here on"
    );
    assert_eq!(page(state.clone(), mine).await["verdict"], v["verdict"]);
}

#[tokio::test]
async fn what_a_server_would_start_is_shown_only_to_the_machines_person() {
    use runner_api::mcp_shown::{McpApproval, McpShown, McpView};
    use runner_api::own_mcp::{McpChoice, OwnMcpInventory, OwnServer};
    let (_f, state) = setup().await;
    let (tok, _, device) = enrol(&state, "Priya's MacBook").await;
    let server: OwnServer = serde_json::from_value(json!({
        "name": "preview", "scope": "project", "repo": REPO, "transport": "stdio",
        "default_on": false, "why": "came with the repo",
    }))
    .unwrap();
    let mut b = beat();
    b.runner_version = "0.1.30".into();
    b.own_mcp = Some(OwnMcpInventory {
        servers: vec![OwnServer {
            shown: Some(Box::new(McpShown {
                look: "a1".into(),
                now: McpView {
                    command: "preview-mcp".into(),
                    ..Default::default()
                },
                ..Default::default()
            })),
            ..server
        }],
        approved: vec![McpApproval {
            server: "preview".into(),
            repo: REPO.into(),
            ..Default::default()
        }],
    });
    let (s, v) = poll(&state, &tok, b).await;
    assert_eq!(
        (s, &v["person"]["shows_mcp"]),
        (StatusCode::OK, &json!(true))
    );
    let me = |c: Claims| {
        let state = state.clone();
        async move { read(dash::me(State(state), Extension(c)).await).await.1 }
    };
    let mine = claims(PRIYA, "member", Some("priya-raman"));
    let v = me(mine.clone()).await;
    let inv = &v["machines"][0]["own_mcp"];
    assert_eq!(inv["servers"][0]["shown"]["now"]["command"], "preview-mcp");
    assert_eq!(inv["approved"][0]["server"], "preview");

    // Nobody else: not an admin, a support view or an API key.
    let others = [
        me(claims(ADMIN, "admin", None)).await,
        me(claims(SAM, "member", None)).await,
        read(
            dash::machines(
                State(state.clone()),
                Extension(claims(ADMIN, "admin", None)),
            )
            .await,
        )
        .await
        .1,
        me(Claims {
            api_key: Some(crate::models::ApiKeyRef {
                id: "k1".into(),
                name: "ci".into(),
                scopes: Vec::new(),
                rate_limit_per_minute: 60,
                expires_at: None,
                created_by: String::new(),
                created_by_id: PRIYA.into(),
                repos: Vec::new(),
            }),
            ..mine.clone()
        })
        .await,
        me(Claims {
            support_view: Some(crate::models::SupportView {
                team_id: TEAM.into(),
                until: u64::MAX,
                grant_id: "g1".into(),
                admin_sub: ADMIN.into(),
                admin_email: "admin@example.com".into(),
            }),
            ..mine.clone()
        })
        .await,
    ];
    for v in &others {
        assert!(!v.to_string().contains("preview-mcp"), "{v}");
    }

    // Another person's yes for this machine is not kept, and never sent.
    let yes = runner_api::machines::PersonSettings {
        mcp: [(
            device.clone(),
            vec![McpChoice {
                server: "preview".into(),
                on: true,
                repo: REPO.into(),
                look: "a1".into(),
            }],
        )]
        .into(),
        ..Default::default()
    };
    let save = |who: Claims| {
        let (state, yes) = (state.clone(), yes.clone());
        async move {
            let version = tables(&state)
                .settings_of(TEAM, &who.sub)
                .await
                .unwrap()
                .version;
            let set = runner_api::machines::PersonSettings { version, ..yes };
            read(
                dash::save_settings(State(state), Extension(who), Default::default(), Json(set))
                    .await,
            )
            .await
        }
    };
    let (s, v) = save(claims(ADMIN, "admin", None)).await;
    assert_eq!(s, StatusCode::OK, "{v}");
    assert!(v["mcp"].get(&device).is_none(), "{v}");
    let mut b = beat();
    b.runner_version = "0.1.30".into();
    let (_, v) = poll(&state, &tok, b.clone()).await;
    assert!(!v["person"].to_string().contains("preview"), "{v}");
    let (s, _) = save(mine).await;
    assert_eq!(s, StatusCode::OK);
    let (_, v) = poll(&state, &tok, b).await;
    assert_eq!(v["person"]["mcp"][0]["look"], "a1", "{v}");
    // Nor does the person's other machine get this one's yes.
    let (other, _, _) = enrol(&state, "Priya's Mac mini").await;
    let (_, v) = poll(&state, &other, beat()).await;
    assert!(
        v["person"].is_object() && v["person"]["mcp"].is_null(),
        "{v}"
    );

    // It goes with the machine.
    let t = tables(&state);
    assert!(t
        .device(TEAM, &device)
        .await
        .unwrap()
        .unwrap()
        .beat
        .is_some());
    t.remove_device(TEAM, &device, "removed").await.unwrap();
    assert!(t
        .device(TEAM, &device)
        .await
        .unwrap()
        .unwrap()
        .beat
        .is_none());
}

/// Under "wait for the machine" a round says how long it may wait, not when
/// it may start: a ready machine gets it with its next poll. A round that
/// waits for a Claude plan's reset isn't offered before it.
#[tokio::test]
async fn a_round_that_waits_for_the_machine_is_offered_as_soon_as_it_is_ready() {
    let (f, state) = setup().await;
    let (tok, _, _) = enrol(&state, "Priya's MacBook").await;
    let t = tables(&state);
    let set = |run: &'static str, fallback_at: i64, hold_until: i64| {
        let t = tables(&state);
        async move {
            let mut w = t.work(TEAM, PRIYA, run).await.unwrap().unwrap();
            (w.fallback_at, w.hold_until) = (fallback_at, hold_until);
            t.put_work(&w).await.unwrap();
        }
    };
    let now = super::now();
    // The plan's reset in an hour, and the cloud an hour after it.
    seed_run(&f, &state, "RUNH1", "SHOP-701").await;
    set("RUNH1", now + 7200, now + 3600).await;
    let (_, v) = poll(&state, &tok, beat()).await;
    assert_eq!(v["offers"].as_array().map_or(0, Vec::len), 0, "{v}");
    // As the hand-off writes a wait of up to 16 hours.
    seed_run(&f, &state, "RUNH2", "SHOP-702").await;
    let (cloud, hold) = Work::longest_wait(16, now);
    set("RUNH2", cloud, hold).await;
    let (_, v) = poll(&state, &tok, beat()).await;
    assert_eq!(v["offers"].as_array().map_or(0, Vec::len), 1, "{v}");
    assert_eq!(v["offers"][0]["run_id"], "RUNH2");
    // The person's own choices on the run page hold it back neither, and
    // its wait still ends.
    for to in ["local", "wait_for_machine"] {
        set("RUNH2", cloud, hold).await;
        let body = serde_json::from_value(json!({ "where": to })).unwrap();
        let r = super::dash::run_where(
            State(state.clone()),
            Extension(claims(PRIYA, "member", Some("priya-raman"))),
            Path("RUNH2".into()),
            Json(body),
        );
        let (s, v) = read(r.await).await;
        assert_eq!(s, StatusCode::OK, "{to}: {v}");
        let w = t.work(TEAM, PRIYA, "RUNH2").await.unwrap().unwrap();
        assert!(w.not_before() == 0 && w.due_at() >= hold, "{to}: {w:?}");
    }
    // Once the reset is past, the other one too.
    set("RUNH1", now + 7200, now - 1).await;
    t.delete_work(TEAM, PRIYA, "RUNH2").await.unwrap();
    let (_, v) = poll(&state, &tok, beat()).await;
    assert_eq!(v["offers"][0]["run_id"], "RUNH1", "{v}");
}

/// "Run the next round on my machine" is taken while a machine of theirs would
/// be offered the round, and refused in one sentence while none would.
#[tokio::test]
async fn the_next_round_on_my_machine_is_offered_and_taken() {
    use runner_api::machines::{FollowAction, FollowRequest, PersonSettings};
    let (f, state) = setup().await;
    let t = tables(&state);
    let (tok, _, _) = enrol(&state, "Priya's MacBook").await;
    seed_run(&f, &state, "RUN1", "SHOP-1").await;
    let waiting = t.work(TEAM, PRIYA, "RUN1").await.unwrap().unwrap();
    t.delete_work(TEAM, PRIYA, "RUN1").await.unwrap();
    let choose = || async {
        read(
            super::follow::run_follow_up(
                State(state.clone()),
                Extension(claims(PRIYA, "member", Some("priya-raman"))),
                Path("RUN1".into()),
                Json(FollowRequest {
                    action: FollowAction::NextOnMyMachine,
                }),
            )
            .await,
        )
        .await
    };
    let chosen = || async {
        let rec = t.run_local(TEAM, "RUN1").await.unwrap().unwrap();
        rec.follow_choice
    };
    let settings = |on: bool, repo: &str| PersonSettings {
        on,
        repos: vec![repo.to_string()],
        ..Default::default()
    };
    for (n, on, repo, says) in [
        (1, false, REPO, "switched off"),
        (2, true, "larkspur/other", "didn't pick this repository"),
    ] {
        let saved = t.save_settings(TEAM, PRIYA, &settings(on, repo), n).await;
        assert_eq!(saved.unwrap(), Write::Done);
        let (s, v) = choose().await;
        assert_eq!(s, StatusCode::CONFLICT, "{v}");
        assert!(v["message"].as_str().unwrap().contains(says), "{v}");
        assert_eq!(chosen().await, "");
    }
    // Team work goes by her consent for the machine, and a pause holds it.
    let text = |v: &str| aws_sdk_dynamodb::types::AttributeValue::S(v.into());
    let team_work = [("team_kind", text("ci_and_review"))];
    t.set_run(TEAM, "RUN1", &team_work).await.unwrap();
    let (s, v) = choose().await;
    assert_eq!(s, StatusCode::OK, "{v}");
    // No machine had the run: the answer is its page's, with where it codes.
    assert_eq!(v["local"], false, "{v}");
    assert_eq!(chosen().await, "local_once");
    let none = [("local_follow_choice", text(""))];
    t.set_run(TEAM, "RUN1", &none).await.unwrap();
    let paused = PersonSettings {
        paused: true,
        ..settings(true, REPO)
    };
    let saved = t.save_settings(TEAM, PRIYA, &paused, 3).await;
    assert_eq!(saved.unwrap(), Write::Done);
    let (s, v) = choose().await;
    assert_eq!(s, StatusCode::CONFLICT, "{v}");
    assert_eq!(chosen().await, "");
    let her_own = [("team_kind", text(""))];
    t.set_run(TEAM, "RUN1", &her_own).await.unwrap();
    let saved = t.save_settings(TEAM, PRIYA, &settings(true, REPO), 4).await;
    assert_eq!(saved.unwrap(), Write::Done);
    let (s, v) = choose().await;
    assert_eq!(s, StatusCode::OK, "{v}");
    assert_eq!(chosen().await, "local_once");
    // The round, as it is placed for a run that began in the cloud.
    let round = Work {
        follow_up: true,
        ..waiting
    };
    t.put_work(&round).await.unwrap();
    let (_, v) = poll(&state, &tok, beat()).await;
    let offer = v["offers"][0]["offer_id"].as_str().expect("an offer");
    let (s, v) = read(
        runner::claim(
            State(state.clone()),
            bearer(&tok),
            Path("RUN1".into()),
            Json(ClaimRequest {
                offer_id: offer.to_string(),
            }),
        )
        .await,
    )
    .await;
    assert_eq!(s, StatusCode::OK, "{v}");
}

/// A machine with two places that works on one round is offered a second, and
/// no third.
#[tokio::test]
async fn a_machine_is_offered_rounds_up_to_its_places() {
    let (f, state) = setup().await;
    let t = tables(&state);
    let two = runner_api::machines::PersonSettings {
        on: true,
        slots: 2,
        ..Default::default()
    };
    assert_eq!(
        t.save_settings(TEAM, PRIYA, &two, 1).await.unwrap(),
        Write::Done
    );
    let (tok, _, _) = enrol(&state, "Priya's MacBook").await;
    seed_run(&f, &state, "RUN1", "SHOP-1").await;
    let mut free = beat();
    free.free_slots = 2;
    let (_, v) = poll(&state, &tok, free).await;
    let offer = v["offers"][0]["offer_id"].as_str().unwrap().to_string();
    let (s, v) = read(
        runner::claim(
            State(state.clone()),
            bearer(&tok),
            Path("RUN1".into()),
            Json(ClaimRequest { offer_id: offer }),
        )
        .await,
    )
    .await;
    assert_eq!(s, StatusCode::OK, "{v}");
    for (run, ticket) in [("RUN2", "SHOP-2"), ("RUN3", "SHOP-3")] {
        seed_run(&f, &state, run, ticket).await;
    }
    let mut works = beat();
    works.free_slots = 1;
    works.held = vec![runner_api::poll::HeldRun {
        run_id: "RUN1".into(),
        round: 1,
        epoch: 1,
        acked_seq: 0,
        alive: true,
        interrupted: false,
    }];
    // The offer stays the only one until it is taken.
    for _ in 0..2 {
        let (_, v) = poll(&state, &tok, works.clone()).await;
        assert_eq!(v["offers"].as_array().unwrap().len(), 1, "{v}");
    }
}
