//! Taking over a cloud run through the gateway's own handlers, against the
//! AWS stand-in and a stand-in for the program in the machine. Invented data
//! only.

use std::sync::{Arc, Mutex};

use axum::{extract::State, http::HeaderMap, routing::post, Router};
use common::machine::{InMemory, Machines, Purpose, Size, Start};
use serde_json::json;

use super::*;
use crate::auth::jwt::{self, SignInProof};
use crate::fake_aws::{self, Fake};

const TEAM: &str = "TEAM#fernway";
const OTHER: &str = "TEAM#larkspur";
const RUN: &str = "01JTAKEOVERRUN000000000AA";
const DANA: &str = "USER#dana";

type Got = Arc<Mutex<Vec<(HeaderMap, String)>>>;

struct World {
    f: Fake,
    state: Arc<AppState>,
    machines: InMemory,
    typed: Got,
}

fn secret() -> String {
    format!("gh{}_{}", "p", "a1B2c3D4e5".repeat(4))
}

/// All the machine's terminal printed.
fn printed() -> String {
    format!("$ env\r\nKEY={}\r\n$ ls\r\nbasket.ts\r\n$ ", secret())
}

/// The program in the machine: keeps what it is sent.
async fn machine() -> (String, Got) {
    let got: Got = Arc::default();
    let app = Router::new()
        .route(
            "/input",
            post(|State(g): State<Got>, h: HeaderMap, b: String| async move {
                let lines: Vec<String> = b.split_terminator('\r').map(Into::into).collect();
                g.lock().unwrap().push((h, b));
                axum::Json(lines)
            }),
        )
        .route(
            "/output",
            axum::routing::get(|| async {
                let all = printed();
                let places = [("x-from", "0".into()), ("x-to", all.len().to_string())];
                (places, all)
            }),
        )
        .with_state(got.clone());
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let at = l.local_addr().unwrap().to_string();
    tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
    (at, got)
}

fn claims(state: &AppState, team: &str, user: &str, role: &str) -> Claims {
    let secret = &state.secrets.jwt_secret;
    let proof = SignInProof::new(false, "password");
    let t = jwt::create_session_token(
        user,
        team,
        "dana@fernway.example",
        role,
        None,
        &proof,
        secret,
        3600,
    )
    .unwrap();
    jwt::validate_token(&t, secret).unwrap()
}

async fn world(on: bool) -> World {
    let f = fake_aws::start().await;
    let state = fake_aws::state_all_tables(&f.url);
    f.store.put(
        "runs",
        &[
            ("team_id", json!(TEAM)),
            ("run_id", json!(RUN)),
            ("status", json!("running")),
            ("branch", json!("coderhelm/fern-42")),
            ("repo", json!("fernway/shop")),
        ],
    );
    let (at, typed) = machine().await;
    let w = World {
        f,
        state,
        machines: InMemory::at(&at),
        typed,
    };
    w.policy(on);
    w
}

impl World {
    fn policy(&self, on: bool) {
        self.f.store.put(
            "settings",
            &[
                ("pk", json!(TEAM)),
                ("sk", json!(hold::POLICY_SK)),
                ("policy", json!(json!({ "on": on }).to_string())),
            ],
        );
    }

    fn who(&self, team: &str, user: &str, role: &str) -> Claims {
        claims(&self.state, team, user, role)
    }

    /// Dana holds the run, in a machine that answers.
    async fn held(&self) -> String {
        let s = store(&self.state);
        s.ask(TEAM, RUN, DANA, "Dana Ortiz", true, now())
            .await
            .unwrap();
        let ask = Start {
            repo: "fernway/shop".into(),
            commit: "abc".into(),
            source_key: "k".into(),
            purpose: Purpose::Held,
            size: Size::Medium,
            life_secs: 600,
            network: None,
        };
        let m = self.machines.start(TEAM, &ask).await.unwrap();
        s.change(TEAM, RUN, |h| {
            h.stopped("coderhelm/fern-42", "abc", "abc", now())
                && h.started(&m.id, &m.endpoint, Limits::default(), now())
        })
        .await
        .unwrap();
        m.endpoint
    }

    async fn type_as(&self, c: &Claims, text: &str) -> StatusCode {
        let body = Typed {
            id: format!("typed-{}", ulid::Ulid::new()),
            text: text.into(),
            size: None,
        };
        match input_with(&self.state, c, RUN, body, &self.machines).await {
            Ok(code) => code,
            Err((code, _)) => code,
        }
    }

    async fn take_as(&self, c: &Claims) -> StatusCode {
        match take_with(&self.state, c, RUN, true).await {
            Ok(_) => StatusCode::OK,
            Err((code, _)) => code,
        }
    }

    fn reached(&self) -> usize {
        self.typed.lock().unwrap().len()
    }
}

#[tokio::test]
async fn only_a_member_of_the_team_takes_it_and_only_while_it_is_on() {
    let w = world(true).await;
    let viewer = w.who(TEAM, "USER#vi", "viewer");
    assert_eq!(w.take_as(&viewer).await, StatusCode::FORBIDDEN);
    // Their own team has it on; the run is still not theirs to see.
    w.f.store.put(
        "settings",
        &[
            ("pk", json!(OTHER)),
            ("sk", json!(hold::POLICY_SK)),
            ("policy", json!(json!({ "on": true }).to_string())),
        ],
    );
    let lee = w.who(OTHER, "USER#lee", "owner");
    assert_eq!(w.take_as(&lee).await, StatusCode::NOT_FOUND);
    w.policy(false);
    let dana = w.who(TEAM, DANA, "member");
    assert_eq!(w.take_as(&dana).await, StatusCode::FORBIDDEN);
    assert!(!read(&w.state, TEAM, RUN).await.unwrap().active());
}

#[tokio::test]
async fn one_person_holds_it_at_a_time() {
    let w = world(true).await;
    w.held().await;
    let sam = w.who(TEAM, "USER#sam", "admin");
    assert_eq!(w.take_as(&sam).await, StatusCode::CONFLICT);
    assert_eq!(w.type_as(&sam, "ls\r").await, StatusCode::CONFLICT);
    let lee = w.who(OTHER, DANA, "owner");
    assert_eq!(w.type_as(&lee, "ls\r").await, StatusCode::NOT_FOUND);
    assert_eq!(w.reached(), 0, "nothing of theirs reached the machine");
}

#[tokio::test]
async fn what_the_holder_types_is_kept_as_theirs_and_reaches_the_machine() {
    let w = world(true).await;
    w.held().await;
    let dana = w.who(TEAM, DANA, "member");
    let secret = secret();
    let line = format!("export KEY={secret}\r");
    assert_eq!(w.type_as(&dana, &line).await, StatusCode::NO_CONTENT);
    {
        let got = w.typed.lock().unwrap();
        assert_eq!(got[0].1, line, "typed as it is");
        assert!(got[0].0.contains_key("x-id"));
        assert!(got[0].0.contains_key("x-aws-proxy-auth"));
    }
    let kept = common::terminal::Store {
        dynamo: w.state.dynamo.clone(),
        table: w.state.config.traces_table_name.clone(),
        team: TEAM.into(),
        run: RUN.into(),
    }
    .after("", 10)
    .await
    .unwrap();
    assert_eq!(kept.pieces[0].command, "Dana Ortiz");
    assert!(!kept.pieces[0].text.contains(&secret[4..]));
}

#[tokio::test]
async fn typing_stops_when_it_is_turned_off_given_back_or_the_role_goes() {
    let w = world(true).await;
    w.held().await;
    let dana = w.who(TEAM, DANA, "member");
    let now_viewer = w.who(TEAM, DANA, "viewer");
    assert_eq!(w.type_as(&now_viewer, "ls\r").await, StatusCode::FORBIDDEN);
    w.policy(false);
    assert_eq!(w.type_as(&dana, "ls\r").await, StatusCode::FORBIDDEN);
    w.policy(true);
    let end = |h: &mut Hold| h.end(Ending::GivenBack, "", now());
    store(&w.state).change(TEAM, RUN, end).await.unwrap();
    assert_eq!(w.type_as(&dana, "ls\r").await, StatusCode::CONFLICT);
    assert_eq!(w.reached(), 0);
}

#[tokio::test]
async fn the_page_never_gets_the_way_into_the_machine() {
    let w = world(true).await;
    let endpoint = w.held().await;
    let h = read(&w.state, TEAM, RUN).await.unwrap();
    let dana = w.who(TEAM, DANA, "member");
    let v = shown(&h, &dana, Policy::default(), true).to_string();
    assert!(v.contains("Dana Ortiz"), "{v}");
    assert!(!v.contains(&endpoint) && !v.contains(&h.machine), "{v}");
}

/// What a page gets of the screen that says it is at `place`.
async fn screen_from(w: &World, place: u64) -> String {
    let h = read(&w.state, TEAM, RUN).await.unwrap();
    let (tx, mut rx) = tokio::sync::mpsc::channel(64);
    let place = Arc::new(std::sync::atomic::AtomicU64::new(place));
    crate::routes::run_screen::relay(&w.state, &w.machines, TEAM, &h, &place, &tx)
        .await
        .unwrap();
    drop(tx);
    let mut all = String::new();
    while let Some(Ok(e)) = rx.recv().await {
        all.push_str(&format!("{e:?}"));
    }
    all
}

#[tokio::test]
async fn a_watcher_sees_the_screen_without_its_secrets_from_any_place() {
    let w = world(true).await;
    w.held().await;
    let all = screen_from(&w, 0).await;
    assert!(all.contains("basket.ts"), "{all}");
    let start = printed().find("KEY=").unwrap() as u64;
    for place in [0, start, start + 9, start + 24, start + 40, 1 << 40] {
        let got = screen_from(&w, place).await;
        assert!(got.contains("basket.ts"), "{place}: {got}");
        assert!(!got.contains("a1B2c3D4e5"), "{place}: {got}");
    }
}

#[tokio::test]
async fn another_teams_machine_answers_nobody_else() {
    let w = world(true).await;
    w.held().await;
    let h = read(&w.state, TEAM, RUN).await.unwrap();
    let (tx, _rx) = tokio::sync::mpsc::channel(8);
    let got =
        crate::routes::run_screen::relay(&w.state, &w.machines, OTHER, &h, &Arc::default(), &tx)
            .await;
    assert!(got.is_err());
}
