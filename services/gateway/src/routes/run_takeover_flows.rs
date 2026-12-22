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

#[tokio::test]
async fn who_took_it_and_gave_it_back_is_on_record_and_no_secret_is() {
    let w = world(true).await;
    let dana = w.who(TEAM, DANA, "member");
    assert_eq!(w.take_as(&dana).await, StatusCode::OK);
    let note = format!("The key is {}.", secret());
    let back = |c: Claims, note: String| {
        give_back(
            State(w.state.clone()),
            Extension(c),
            Path(RUN.to_string()),
            Json(GiveBack { note }),
        )
    };
    // Somebody else on the team can't give it back for them.
    let sam = w.who(TEAM, "USER#sam", "member");
    let refused = back(sam, String::new()).await.err().unwrap();
    assert_eq!(refused.0, StatusCode::FORBIDDEN);
    assert!(read(&w.state, TEAM, RUN).await.unwrap().active());
    assert!(back(dana, note).await.is_ok());

    let h = read(&w.state, TEAM, RUN).await.unwrap();
    assert_eq!(h.note, "The key is [redacted].");
    let settings = json!(w.f.store.rows("settings")).to_string();
    for action in [hold::AUDIT_TAKEN, hold::AUDIT_BACK] {
        assert!(settings.contains(action), "{action}: {settings}");
    }
    assert!(settings.contains("dana@fernway.example"), "{settings}");
    for table in ["settings", "runs", "traces"] {
        let all = json!(w.f.store.rows(table)).to_string();
        assert!(!all.contains("a1B2c3D4e5"), "{table}: {all}");
    }
}

#[tokio::test]
async fn changes_that_were_not_committed_are_read_by_who_made_them() {
    let w = world(true).await;
    w.held().await;
    store(&w.state)
        .change(TEAM, RUN, |h| {
            let ok = h.end(Ending::GivenBack, "", now()) && h.saved("", 0, now());
            h.save_problem = "One of the files holds a secret.".into();
            ok
        })
        .await
        .unwrap();
    let ask = |c: Claims| patch(State(w.state.clone()), Extension(c), Path(RUN.to_string()));
    let h = read(&w.state, TEAM, RUN).await.unwrap();
    for (user, role, may) in [
        (DANA, "member", true),
        ("USER#ada", "admin", true),
        ("USER#sam", "member", false),
        ("USER#vi", "viewer", false),
    ] {
        let c = w.who(TEAM, user, role);
        let v = shown(&h, &c, Policy::default(), true);
        assert_eq!(v["patch"], json!(may), "{user}");
        // None is kept in this test: let through, there is nothing to read.
        let got = ask(c).await.err().map(|e| e.0);
        assert_eq!(got == Some(StatusCode::FORBIDDEN), !may, "{user}: {got:?}");
    }
}

/// Through the real router: an open page or an old link is not enough.
#[tokio::test]
async fn every_call_asks_again_who_it_is() {
    use axum::body::Body;
    use axum::http::{header, Request};
    use tower::ServiceExt;
    let w = world(true).await;
    w.held().await;
    let member = |team: &str, user: &str| {
        w.f.store.put(
            "users",
            &[
                ("pk", json!(team)),
                ("sk", json!(user)),
                ("email", json!("dana@fernway.example")),
                ("role", json!("member")),
                ("status", json!("active")),
            ],
        );
    };
    member(TEAM, DANA);
    member(OTHER, "USER#lee");
    let app = crate::build_app(w.state.clone());
    let key = &w.state.secrets.jwt_secret;
    let proof = SignInProof::new(false, "password");
    let session = |team: &str, user: &str| {
        let mail = "dana@fernway.example";
        jwt::create_session_token(user, team, mail, "member", None, &proof, key, 3600).unwrap()
    };
    let call = |method: &'static str, path: &str, cookie: String| {
        let req = Request::builder()
            .method(method)
            .uri(format!("/api/runs/{RUN}/{path}"))
            .header(header::COOKIE, format!("__Host-coderhelm_session={cookie}"))
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                json!({ "id": "typed-00000001", "text": "ls\r" }).to_string(),
            ))
            .unwrap();
        let app = app.clone();
        async move { app.oneshot(req).await.unwrap().status() }
    };
    let dana = session(TEAM, DANA);
    assert_eq!(
        call("GET", "takeover", dana.clone()).await,
        StatusCode::OK,
        "the holder's own page works"
    );
    let stream = jwt::create_scoped_token(
        &jwt::validate_token(&dana, key).unwrap(),
        &proof,
        jwt::TERMINAL_AUDIENCE,
        key,
        300,
    )
    .unwrap();
    // Another team's member, somebody no longer on the team, a watcher's
    // token, and nobody.
    for who in [
        session(OTHER, "USER#lee"),
        session(TEAM, "USER#gone"),
        stream,
        String::new(),
    ] {
        for (method, path) in [
            ("GET", "takeover"),
            ("GET", "takeover/patch"),
            ("POST", "takeover"),
            ("POST", "giveback"),
            ("POST", "takeover/input"),
        ] {
            let code = call(method, path, who.clone()).await;
            assert!(code.is_client_error(), "{method} {path}: {code}");
        }
    }
    let h = read(&w.state, TEAM, RUN).await.unwrap();
    assert!(h.is_held_by(DANA), "still theirs");
    assert_eq!(w.reached(), 0);
}

/// What the server logs, at the level it runs at (`RUST_LOG=info`).
#[derive(Clone, Default)]
struct Lines(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for Lines {
    fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(b);
        Ok(b.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[tokio::test]
async fn what_is_typed_never_reaches_the_servers_logs() {
    let w = world(true).await;
    w.held().await;
    let dana = w.who(TEAM, DANA, "member");
    let sam = w.who(TEAM, "USER#sam", "member");
    let lines = Lines::default();
    let to = lines.clone();
    let _log = tracing::subscriber::set_default(
        tracing_subscriber::fmt()
            .with_max_level(tracing::Level::INFO)
            .with_writer(move || to.clone())
            .finish(),
    );
    // The log is really read here.
    tracing::info!("the log is on");
    let text = format!("echo fernbasketline {}\r", secret());
    // Typed and kept, refused, and too long.
    assert_eq!(w.type_as(&dana, &text).await, StatusCode::NO_CONTENT);
    assert_eq!(w.type_as(&sam, &text).await, StatusCode::CONFLICT);
    let long = text.repeat(1 + MAX_INPUT / text.len());
    assert_eq!(w.type_as(&dana, &long).await, StatusCode::BAD_REQUEST);
    // The machine doesn't answer: the one place that logs an error.
    store(&w.state)
        .change(TEAM, RUN, |h| {
            h.endpoint = "127.0.0.1:1".into();
            true
        })
        .await
        .unwrap();
    let code = w.type_as(&dana, &text).await;
    assert_eq!(code, StatusCode::INTERNAL_SERVER_ERROR);
    let note = GiveBack { note: text.clone() };
    let run = Path(RUN.to_string());
    let back = give_back(State(w.state.clone()), Extension(dana), run, Json(note)).await;
    assert!(back.is_ok());

    let out = String::from_utf8_lossy(&lines.0.lock().unwrap()).into_owned();
    assert!(out.contains("the log is on"), "{out}");
    assert!(out.contains("the machine didn't take the input"), "{out}");
    assert!(!out.contains("fernbasketline"), "{out}");
    assert!(!out.contains("a1B2c3D4e5"), "{out}");
}
