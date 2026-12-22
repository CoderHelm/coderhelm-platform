//! A run's terminal through the real router against the AWS stand-in: a
//! page of a finished run, the stream of one that works, and who is refused.
//! Invented data only.

use std::sync::Arc;
use std::time::Duration;

use axum::{
    body::Body,
    http::{header, Request, StatusCode},
    Router,
};
use common::terminal::Kind;
use futures::StreamExt;
use serde_json::{json, Value};
use tower::ServiceExt;

use crate::auth::jwt::{self, SignInProof};
use crate::fake_aws::{self, Fake};
use crate::middleware::auth::SESSION_TTL_SECS;
use crate::AppState;

const TEAM: &str = "TEAM#fernway";
const OTHER: &str = "TEAM#larkspur";
const RUN: &str = "01JTERMINALRUN0000000000AA";

struct World {
    f: Fake,
    state: Arc<AppState>,
    app: Router,
}

async fn world(status: &str) -> World {
    let f = fake_aws::start().await;
    let state = fake_aws::state_all_tables(&f.url);
    let app = crate::build_app(state.clone());
    let w = World { f, state, app };
    for (team, user) in [(TEAM, "USER#ann"), (OTHER, "USER#lee")] {
        w.member(team, user, "viewer");
    }
    w.status(status);
    w
}

impl World {
    fn member(&self, team: &str, user: &str, role: &str) {
        self.f.store.put(
            "users",
            &[
                ("pk", json!(team)),
                ("sk", json!(user)),
                ("email", json!("ann@fernway.example")),
                ("role", json!(role)),
                ("status", json!("active")),
            ],
        );
    }

    async fn remove(&self, team: &str, user: &str) {
        self.state
            .dynamo
            .delete_item()
            .table_name(&self.state.config.users_table_name)
            .key("pk", super::attr(team))
            .key("sk", super::attr(user))
            .send()
            .await
            .unwrap();
    }

    fn status(&self, status: &str) {
        self.f.store.put(
            "runs",
            &[
                ("team_id", json!(TEAM)),
                ("run_id", json!(RUN)),
                ("status", json!(status)),
            ],
        );
    }

    async fn print(&self, kind: Kind, text: &str, exit: Option<i32>) {
        super::store(&self.state, TEAM, RUN)
            .add("c1", kind, text, exit)
            .await
            .unwrap();
    }

    fn session(&self, team: &str, user: &str) -> String {
        jwt::create_session_token(
            user,
            team,
            "ann@fernway.example",
            "viewer",
            None,
            &SignInProof::new(false, "password"),
            &self.state.secrets.jwt_secret,
            SESSION_TTL_SECS,
        )
        .unwrap()
    }

    fn token(&self, team: &str, user: &str, audience: &str) -> String {
        let secret = &self.state.secrets.jwt_secret;
        let claims = jwt::validate_token(&self.session(team, user), secret).unwrap();
        let proof = SignInProof::new(false, "password");
        jwt::create_scoped_token(&claims, &proof, audience, secret, 300).unwrap()
    }

    async fn get(&self, team: &str, user: &str, path: &str) -> (StatusCode, Value) {
        let req = Request::builder()
            .uri(path)
            .header(
                header::COOKIE,
                format!("__Host-coderhelm_session={}", self.session(team, user)),
            )
            .body(Body::empty())
            .unwrap();
        let res = self.app.clone().oneshot(req).await.unwrap();
        let status = res.status();
        let b = axum::body::to_bytes(res.into_body(), 1 << 22)
            .await
            .unwrap();
        (status, serde_json::from_slice(&b).unwrap_or(Value::Null))
    }

    async fn watch(&self, token: &str, body: Value) -> axum::response::Response {
        let req = Request::builder()
            .method("POST")
            .uri("/api/runs/terminal/stream")
            .header(jwt::STREAM_TOKEN_HEADER, token)
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(body.to_string()))
            .unwrap();
        self.app.clone().oneshot(req).await.unwrap()
    }
}

fn texts(v: &Value) -> Vec<String> {
    v["pieces"]
        .as_array()
        .unwrap()
        .iter()
        .map(|p| p["text"].as_str().unwrap_or("").to_string())
        .collect()
}

#[tokio::test]
async fn a_finished_run_shows_the_same_terminal_and_only_to_its_team() {
    let w = world("completed").await;
    w.print(Kind::Start, "npm test", None).await;
    w.print(Kind::Out, "\u{1b}[32m3 passed\u{1b}[0m\n", None)
        .await;
    w.print(Kind::End, "", Some(0)).await;
    let path = format!("/api/runs/{RUN}/terminal");
    let (code, v) = w.get(TEAM, "USER#ann", &path).await;
    assert_eq!(code, StatusCode::OK, "{v}");
    assert_eq!(texts(&v), ["npm test", "\u{1b}[32m3 passed\u{1b}[0m\n", ""]);
    assert_eq!(v["pieces"][2]["exit"], 0);
    assert_eq!((&v["working"], &v["more"]), (&json!(false), &json!(false)));

    // From the last piece on: nothing with a later id.
    let at = v["cursor"].as_str().unwrap().to_string();
    let (_, again) = w.get(TEAM, "USER#ann", &format!("{path}?after={at}")).await;
    assert_eq!(again["cursor"], json!(at));

    // Another team's member is told there is no such run.
    let (code, v) = w.get(OTHER, "USER#lee", &path).await;
    assert_eq!(code, StatusCode::NOT_FOUND, "{v}");
    let (code, _) = w
        .get(TEAM, "USER#ann", &format!("{path}?after=RUN%23other"))
        .await;
    assert_eq!(code, StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn the_kept_terminal_is_refused_without_a_member_session() {
    let w = world("completed").await;
    w.print(Kind::Out, "3 passed\n", None).await;
    let path = format!("/api/runs/{RUN}/terminal");
    // Removed from the team, with a session still in date.
    let (code, v) = w.get(TEAM, "USER#gone", &path).await;
    assert!(code.is_client_error(), "{code} {v}");
    assert!(!v.to_string().contains("3 passed"), "{v}");
    // No session, and a stream's token, which opens only the stream.
    let token = w.token(TEAM, "USER#ann", jwt::TERMINAL_AUDIENCE);
    for cookie in [String::new(), format!("__Host-coderhelm_session={token}")] {
        let req = Request::builder()
            .uri(&path)
            .header(header::COOKIE, cookie)
            .body(Body::empty())
            .unwrap();
        let res = w.app.clone().oneshot(req).await.unwrap();
        assert_eq!(res.status(), StatusCode::UNAUTHORIZED);
    }
}

#[tokio::test]
async fn a_working_run_streams_what_it_prints_until_it_stops() {
    let w = world("running").await;
    w.print(Kind::Start, "npm test", None).await;
    let token = w.token(TEAM, "USER#ann", jwt::TERMINAL_AUDIENCE);
    let res = w.watch(&token, json!({ "run_id": RUN })).await;
    assert_eq!(res.status(), StatusCode::OK);
    let mut body = res.into_body().into_data_stream();
    let mut got = String::new();
    let mut late = false;
    let all = tokio::time::timeout(Duration::from_secs(30), async {
        while let Some(Ok(b)) = body.next().await {
            got.push_str(&String::from_utf8_lossy(&b));
            if got.contains("npm test") && !late {
                late = true;
                w.print(Kind::Out, "3 passed\n", None).await;
                w.status("completed");
            }
        }
    })
    .await;
    assert!(all.is_ok(), "the stream ends when the run does: {got}");
    assert!(got.contains("3 passed"), "{got}");
    assert!(got.trim_end().contains("event: end"), "{got}");
    // Read again with the overlap, never sent twice.
    assert_eq!(got.matches("npm test").count(), 1, "{got}");
}

#[tokio::test]
async fn a_stream_opens_only_for_a_member_who_may_see_the_run() {
    let w = world("running").await;
    let ask = json!({ "run_id": RUN });
    // Another team's member, with a good token of their own.
    let lee = w.token(OTHER, "USER#lee", jwt::TERMINAL_AUDIENCE);
    assert_eq!(
        w.watch(&lee, ask.clone()).await.status(),
        StatusCode::NOT_FOUND
    );
    // Another stream's token, a session, and nothing.
    for t in [
        w.token(TEAM, "USER#ann", jwt::BRAIN_AUDIENCE),
        w.session(TEAM, "USER#ann"),
        "nothing".to_string(),
    ] {
        assert_eq!(
            w.watch(&t, ask.clone()).await.status(),
            StatusCode::UNAUTHORIZED
        );
    }
    // A person removed from the team since the token was made.
    let gone = w.token(TEAM, "USER#gone", jwt::TERMINAL_AUDIENCE);
    assert_eq!(w.watch(&gone, ask).await.status(), StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn an_open_stream_is_checked_again() {
    // The check itself: the same person, removed while the stream is open.
    let w = world("running").await;
    let claims =
        jwt::validate_token(&w.session(TEAM, "USER#ann"), &w.state.secrets.jwt_secret).unwrap();
    let token = w.token(TEAM, "USER#ann", jwt::TERMINAL_AUDIENCE);
    let secret = &w.state.secrets.jwt_secret;
    let proof = jwt::read_scoped_proof(&token, jwt::TERMINAL_AUDIENCE, secret);
    assert!(super::allowed(&w.state, &claims, &proof).await.is_ok());
    w.remove(TEAM, "USER#ann").await;
    let gone = super::allowed(&w.state, &claims, &proof).await;
    assert!(gone.is_err_and(|(c, _)| c.is_client_error()));
}

#[tokio::test]
async fn a_person_removed_while_watching_is_cut_off_and_sees_nothing_later() {
    let w = world("running").await;
    w.print(Kind::Start, "npm test", None).await;
    let token = w.token(TEAM, "USER#ann", jwt::TERMINAL_AUDIENCE);
    let res = w.watch(&token, json!({ "run_id": RUN })).await;
    let mut body = res.into_body().into_data_stream();
    let mut got = String::new();
    let mut removed = false;
    let all = tokio::time::timeout(Duration::from_secs(30), async {
        while let Some(Ok(b)) = body.next().await {
            got.push_str(&String::from_utf8_lossy(&b));
            if got.contains("npm test") && !removed {
                removed = true;
                w.remove(TEAM, "USER#ann").await;
                tokio::time::sleep(super::RECHECK).await;
                w.print(Kind::Out, "printed later\n", None).await;
            }
        }
    })
    .await;
    assert!(all.is_ok(), "the stream ends: {got}");
    assert!(got.trim_end().contains("event: refused"), "{got}");
    assert!(!got.contains("printed later"), "{got}");
    // Their page connects again with what it has: a good token, not over yet.
    let again = w.watch(&token, json!({ "run_id": RUN })).await;
    assert_eq!(again.status(), StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn a_changed_role_ends_an_open_stream() {
    let w = world("running").await;
    w.print(Kind::Start, "npm test", None).await;
    let token = w.token(TEAM, "USER#ann", jwt::TERMINAL_AUDIENCE);
    let res = w.watch(&token, json!({ "run_id": RUN })).await;
    assert_eq!(res.status(), StatusCode::OK);
    // What changing a member's role writes: sessions from before it are over.
    w.f.store.put(
        "users",
        &[
            ("pk", json!(TEAM)),
            ("sk", json!("USER#ann")),
            ("email", json!("ann@fernway.example")),
            ("role", json!("reader")),
            ("status", json!("active")),
            (
                crate::routes::sign_in::VALID_AFTER,
                json!(chrono::Utc::now().timestamp() + 60),
            ),
        ],
    );
    let body = tokio::time::timeout(
        Duration::from_secs(30),
        axum::body::to_bytes(res.into_body(), 1 << 20),
    )
    .await
    .expect("the stream ends")
    .unwrap();
    let got = String::from_utf8_lossy(&body);
    assert!(got.trim_end().contains("event: refused"), "{got}");
    // The token they hold opens no new one.
    let again = w.watch(&token, json!({ "run_id": RUN })).await;
    assert_eq!(again.status(), StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn stop_ends_the_stream_with_everything_sent() {
    let w = world("running").await;
    w.print(Kind::Start, "npm test", None).await;
    let token = w.token(TEAM, "USER#ann", jwt::TERMINAL_AUDIENCE);
    let res = w.watch(&token, json!({ "run_id": RUN })).await;
    assert_eq!(res.status(), StatusCode::OK);
    w.print(Kind::Out, "half way\n", None).await;
    w.status(common::run_status::CANCELLED);
    let body = tokio::time::timeout(
        Duration::from_secs(30),
        axum::body::to_bytes(res.into_body(), 1 << 20),
    )
    .await
    .expect("the stream ends when a person stops the run")
    .unwrap();
    let got = String::from_utf8_lossy(&body);
    assert_eq!(got.matches("half way").count(), 1, "{got}");
    assert!(got.contains("event: end"), "{got}");
    // The kept terminal says the run no longer works, so the page won't ask again.
    let path = format!("/api/runs/{RUN}/terminal");
    let (_, v) = w.get(TEAM, "USER#ann", &path).await;
    assert_eq!(v["working"], json!(false));
}

#[tokio::test]
async fn nothing_goes_on_reading_once_the_page_is_closed() {
    let w = world("running").await;
    w.print(Kind::Start, "npm test", None).await;
    let token = w.token(TEAM, "USER#ann", jwt::TERMINAL_AUDIENCE);
    let res = w.watch(&token, json!({ "run_id": RUN })).await;
    let mut body = res.into_body().into_data_stream();
    assert!(body.next().await.is_some_and(|b| b.is_ok()));
    drop(body);
    let read = w.f.store.rows_read();
    tokio::time::sleep(super::LOOK * 2).await;
    assert_eq!(w.f.store.rows_read(), read);
}

#[tokio::test]
async fn connecting_again_goes_on_from_the_last_piece() {
    let w = world("completed").await;
    // The page's last piece and the one before it, from longer ago than the
    // overlap a reader is given.
    let now = chrono::Utc::now().timestamp_millis();
    let ids = [90_000, 60_000].map(|ago| format!("{:013}-000001-00aa", now - ago));
    for (id, text) in ids.iter().zip(["long seen\n", "last seen\n"]) {
        w.f.store.put(
            "traces",
            &[
                ("team_id", json!(TEAM)),
                ("sk", json!(common::terminal::sk(RUN, id))),
                ("kind", json!("out")),
                ("command", json!("c1")),
                ("text", json!(text)),
            ],
        );
    }
    w.print(Kind::Out, "after the drop\n", None).await;
    let token = w.token(TEAM, "USER#ann", jwt::TERMINAL_AUDIENCE);
    let ask = json!({ "run_id": RUN, "after": ids[1] });
    let res = w.watch(&token, ask).await;
    let body = axum::body::to_bytes(res.into_body(), 1 << 20)
        .await
        .unwrap();
    let got = String::from_utf8_lossy(&body);
    assert_eq!(got.matches("after the drop").count(), 1, "{got}");
    assert!(!got.contains("long seen"), "{got}");
    assert!(got.contains("event: end"), "{got}");
}

#[tokio::test]
async fn an_old_link_opens_nothing() {
    let w = world("completed").await;
    w.print(Kind::Out, "3 passed\n", None).await;
    let secret = &w.state.secrets.jwt_secret;
    let claims = jwt::validate_token(&w.session(TEAM, "USER#ann"), secret).unwrap();
    // A stream's token past its five minutes (and the minute clocks may be
    // apart), and one signed with another key.
    let old = jsonwebtoken::encode(
        &jsonwebtoken::Header::default(),
        &crate::models::Claims {
            aud: jwt::TERMINAL_AUDIENCE.to_string(),
            iat: claims.iat - 1_000,
            exp: claims.iat - 700,
            ..claims.clone()
        },
        &jsonwebtoken::EncodingKey::from_secret(secret.as_bytes()),
    )
    .unwrap();
    let proof = SignInProof::new(false, "password");
    let forged =
        jwt::create_scoped_token(&claims, &proof, jwt::TERMINAL_AUDIENCE, "another key", 300)
            .unwrap();
    for t in [old, forged] {
        let res = w.watch(&t, json!({ "run_id": RUN })).await;
        assert_eq!(res.status(), StatusCode::UNAUTHORIZED);
    }
    // A run that is gone, its output not yet.
    let good = w.token(TEAM, "USER#ann", jwt::TERMINAL_AUDIENCE);
    w.state
        .dynamo
        .delete_item()
        .table_name(&w.state.config.runs_table_name)
        .key("team_id", super::attr(TEAM))
        .key("run_id", super::attr(RUN))
        .send()
        .await
        .unwrap();
    let res = w.watch(&good, json!({ "run_id": RUN })).await;
    assert_eq!(res.status(), StatusCode::NOT_FOUND);
    let path = format!("/api/runs/{RUN}/terminal");
    let (code, v) = w.get(TEAM, "USER#ann", &path).await;
    assert_eq!(code, StatusCode::NOT_FOUND, "{v}");
}

#[tokio::test]
async fn two_teams_with_one_run_id_each_read_their_own() {
    let w = world("completed").await;
    w.f.store.put(
        "runs",
        &[
            ("team_id", json!(OTHER)),
            ("run_id", json!(RUN)),
            ("status", json!("completed")),
        ],
    );
    w.print(Kind::Out, "fernway output\n", None).await;
    super::store(&w.state, OTHER, RUN)
        .add("c1", Kind::Out, "larkspur output\n", None)
        .await
        .unwrap();
    let path = format!("/api/runs/{RUN}/terminal");
    for (team, user, own) in [
        (TEAM, "USER#ann", "fernway output\n"),
        (OTHER, "USER#lee", "larkspur output\n"),
    ] {
        let (code, v) = w.get(team, user, &path).await;
        assert_eq!(code, StatusCode::OK);
        assert_eq!(texts(&v), [own]);
    }
    // Nothing that reaches past the run's own key is taken as an id.
    for id in ["", "TEAM%23fernway", "a%23b", "..%2F", "%24"] {
        let (code, v) = w
            .get(TEAM, "USER#ann", &format!("/api/runs/{id}/terminal"))
            .await;
        assert!(code.is_client_error(), "{id}: {code} {v}");
    }
}
