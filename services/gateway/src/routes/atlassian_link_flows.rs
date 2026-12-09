//! A person linking their own Jira account with Atlassian sign-in, through
//! the real handlers against the AWS stand-in (`crate::fake_aws`) and a
//! stand-in for Atlassian's own three endpoints.
//!
//! The rules: Atlassian's answer for the person (the account id from
//! `/me`) is recorded as a proven link, but only when the sign-in reaches the
//! Jira site the team is connected to; the page the person was on is a
//! validated path on the dashboard; a weaker link (a pick or a match) is
//! displaced and another person's own link never is; and nothing of the
//! team's moves: its Jira connection, its Atlassian sign-in and token rows,
//! its GitHub installation and every other person's link stay
//! byte-identical.

use std::sync::{Arc, Mutex};

use axum::{
    body::Body,
    extract::State,
    http::{header, HeaderMap, HeaderValue, Request, StatusCode},
    routing::{get, post},
    Json, Router,
};
use serde_json::{json, Value};
use tower::ServiceExt;

use super::atlassian_link::{self as al, Endpoints, Identity, Outcome};
use super::link_intent::{self, Purpose};
use crate::auth::jwt::{self, SignInProof};
use crate::fake_aws::{self, Fake};
use crate::middleware::auth::SESSION_TTL_SECS;
use crate::AppState;

const TEAM: &str = "TEAM#acme";
const OTHER_TEAM: &str = "TEAM#zeta";
const DANA: &str = "USER#dana";
const MARA: &str = "USER#mara";
const DANA_ACCOUNT: &str = "557058:dana0001";
const MARA_ACCOUNT: &str = "557058:mara0001";

struct World {
    f: Fake,
    state: Arc<AppState>,
    app: Router,
}

async fn world() -> World {
    let f = fake_aws::start().await;
    let mut state = fake_aws::state_all_tables(&f.url);
    {
        let st = Arc::get_mut(&mut state).expect("the only holder");
        st.secrets.atlassian_client_id = Some("client-1".into());
        st.secrets.atlassian_client_secret = Some("never-shown".into());
    }
    // The team's own connections, which a personal link must leave alone.
    f.store.put(
        "jira-config",
        &[
            ("pk", json!(TEAM)),
            ("sk", json!("JIRA#config")),
            ("forge_secret", json!("sealed-secret")),
            ("site_url", json!("https://acme.atlassian.net")),
        ],
    );
    f.store.put(
        "jira-tokens",
        &[
            ("pk", json!(TEAM)),
            ("sk", json!("JIRA#token")),
            ("refresh", json!("sealed-team-refresh")),
        ],
    );
    f.store.put(
        "mcp-configs",
        &[
            ("pk", json!(TEAM)),
            ("sk", json!("SERVER#ks-confluence")),
            ("sealed_access", json!("sealed-team-access")),
            ("catalog_id", json!("source:confluence")),
        ],
    );
    f.store.put(
        "teams",
        &[
            ("team_id", json!(TEAM)),
            ("sk", json!("META")),
            ("github_installation_id", json!(4242)),
        ],
    );
    for (id, email) in [
        (DANA, "dana-ortiz@acme.example"),
        (MARA, "mara-lin@acme.example"),
    ] {
        f.store.put(
            "users",
            &[
                ("pk", json!(TEAM)),
                ("sk", json!(id)),
                ("email", json!(email)),
                ("role", json!("member")),
                ("status", json!("active")),
            ],
        );
    }
    // Another team with a Jira site and a person linked, to stay as it is.
    f.store.put(
        "jira-config",
        &[
            ("pk", json!(OTHER_TEAM)),
            ("sk", json!("JIRA#config")),
            ("site_url", json!("https://zeta.atlassian.net")),
        ],
    );
    f.store.put(
        "settings",
        &[
            ("pk", json!(OTHER_TEAM)),
            ("sk", json!("FORYOU#JIRA#zed")),
            ("account_id", json!(DANA_ACCOUNT)),
            ("method", json!("code")),
        ],
    );
    let app = crate::build_app(state.clone());
    World { f, state, app }
}

impl World {
    fn session_for(&self, id: &str, email: &str) -> String {
        let t = jwt::create_session_token(
            id,
            TEAM,
            email,
            "member",
            None,
            &SignInProof::new(false, "password"),
            &self.state.secrets.jwt_secret,
            SESSION_TTL_SECS,
        )
        .unwrap();
        format!("__Host-coderhelm_session={t}")
    }

    fn dana(&self) -> HeaderMap {
        jar(&[&self.session_for(DANA, "dana-ortiz@acme.example")])
    }

    /// Everything that isn't a person's own link row, as bytes.
    fn team_records(&self) -> Value {
        let settings_other: Vec<Value> = self
            .f
            .store
            .items("settings", TEAM)
            .into_iter()
            .filter(|i| {
                let sk = i["sk"].as_str().unwrap_or("");
                !sk.starts_with("FORYOU#JIRA#") && !sk.starts_with("JIRAUSER#")
            })
            .collect();
        json!({
            "jira": self.f.store.items("jira-config", TEAM),
            "jira_tokens": self.f.store.items("jira-tokens", TEAM),
            "mcp": self.f.store.items("mcp-configs", TEAM),
            "teams": self.f.store.items("teams", TEAM),
            "users": self.f.store.items("users", TEAM),
            "settings_other": settings_other,
            "other_team_jira": self.f.store.items("jira-config", OTHER_TEAM),
            "other_team_links": self.f.store.items("settings", OTHER_TEAM),
        })
    }

    fn writes(&self) -> Vec<(String, String)> {
        self.f
            .store
            .dynamo_calls()
            .into_iter()
            .filter(|(a, _)| {
                ["Put", "Update", "Delete", "Transact", "Batch"]
                    .iter()
                    .any(|w| a.contains(w))
            })
            .collect()
    }

    fn link_row(&self, user: &str) -> Option<Value> {
        self.f
            .store
            .get("settings", TEAM, &format!("FORYOU#JIRA#{user}"))
    }

    fn account_row(&self, account: &str) -> Option<Value> {
        self.f
            .store
            .get("settings", TEAM, &format!("JIRAUSER#{account}"))
    }

    async fn get(&self, uri: &str, cookies: &str) -> axum::response::Response {
        let mut b = Request::builder().uri(uri);
        if !cookies.is_empty() {
            b = b.header(header::COOKIE, cookies);
        }
        self.app
            .clone()
            .oneshot(
                b.header("x-forwarded-for", "203.0.113.9")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap()
    }
}

fn jar(cookies: &[&str]) -> HeaderMap {
    let mut h = HeaderMap::new();
    h.insert(
        header::COOKIE,
        HeaderValue::from_str(&cookies.join("; ")).unwrap(),
    );
    h
}

fn location(res: &axum::response::Response) -> String {
    res.headers()
        .get(header::LOCATION)
        .map(|v| v.to_str().unwrap().to_string())
        .unwrap_or_default()
}

fn app_url(w: &World) -> String {
    common::public_urls::app_url(&w.state.config.stage)
        .trim_end_matches('/')
        .to_string()
}

fn who(account: &str, site: &str) -> Identity {
    Identity {
        account_id: account.into(),
        name: "Dana Ortiz".into(),
        sites: vec![site.into()],
    }
}

// ── Atlassian's stand-in ────────────────────────────────────────────────────

type Seen = Arc<Mutex<Vec<(String, String, String)>>>;

#[derive(Clone)]
struct Stand {
    seen: Seen,
    me: Value,
    sites: Value,
    token_ok: bool,
}

async fn stand_token(State(s): State<Stand>, body: String) -> (StatusCode, Json<Value>) {
    s.seen
        .lock()
        .unwrap()
        .push(("token".into(), String::new(), body));
    if s.token_ok {
        (StatusCode::OK, Json(json!({"access_token": "tok-1"})))
    } else {
        (
            StatusCode::BAD_REQUEST,
            Json(json!({"error": "invalid_grant"})),
        )
    }
}

async fn stand_me(State(s): State<Stand>, h: HeaderMap) -> Json<Value> {
    let auth = h
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_string();
    s.seen
        .lock()
        .unwrap()
        .push(("me".into(), auth, String::new()));
    Json(s.me.clone())
}

async fn stand_sites(State(s): State<Stand>, h: HeaderMap) -> Json<Value> {
    let auth = h
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_string();
    s.seen
        .lock()
        .unwrap()
        .push(("sites".into(), auth, String::new()));
    Json(s.sites.clone())
}

async fn atlassian(me: Value, sites: Value, token_ok: bool) -> (Endpoints, Seen) {
    let seen: Seen = Arc::default();
    let stand = Stand {
        seen: seen.clone(),
        me,
        sites,
        token_ok,
    };
    let router = Router::new()
        .route("/oauth/token", post(stand_token))
        .route("/me", get(stand_me))
        .route("/oauth/token/accessible-resources", get(stand_sites))
        .with_state(stand);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        axum::serve(listener, router).await.ok();
    });
    (
        Endpoints {
            token: format!("{base}/oauth/token"),
            api: base,
        },
        seen,
    )
}

fn acme_sites() -> Value {
    json!([{"id": "cloud-1", "url": "https://acme.atlassian.net", "name": "Acme"}])
}

fn dana_me() -> Value {
    json!({"account_id": DANA_ACCOUNT, "name": "Dana Ortiz", "email": "dana-ortiz@acme.example"})
}

// ── Tests ───────────────────────────────────────────────────────────────────

#[tokio::test]
async fn the_sign_in_asks_for_read_me_only_and_keeps_no_token() {
    let (ep, seen) = atlassian(dana_me(), acme_sites(), true).await;
    let w = world().await;
    let got = al::identity(
        &w.state.http,
        &ep,
        ("client-1", "never-shown"),
        "https://api.example/auth/atlassian-link/callback",
        "code-1",
    )
    .await
    .expect("identity");
    assert_eq!(got.account_id, DANA_ACCOUNT);
    assert_eq!(got.name, "Dana Ortiz");
    assert_eq!(got.sites, vec!["acme.atlassian.net".to_string()]);
    // Exchange, profile and sites, each with the one token; nothing else.
    let seen = seen.lock().unwrap().clone();
    let names: Vec<&str> = seen.iter().map(|(n, _, _)| n.as_str()).collect();
    assert!(names.contains(&"token") && names.contains(&"me") && names.contains(&"sites"));
    assert_eq!(seen.len(), 3);
    for (n, auth, _) in &seen {
        if n != "token" {
            assert_eq!(auth, "Bearer tok-1");
        }
    }
    // The token is nowhere in the install's storage.
    assert!(w.writes().is_empty(), "{:?}", w.writes());

    // The address Atlassian is sent to: one scope, no refresh token.
    let url = url::Url::parse(&al::authorize_url(
        "client-1",
        "https://api.example/cb",
        "n1",
    ))
    .unwrap();
    let q: std::collections::HashMap<_, _> = url.query_pairs().into_owned().collect();
    assert_eq!(url.host_str(), Some("auth.atlassian.com"));
    assert_eq!(q["scope"], "read:me");
    assert!(!url.as_str().contains("offline_access"));
    assert!(!url.as_str().contains("jira"));
    assert_eq!(q["state"], "n1");
}

#[tokio::test]
async fn a_refused_code_or_a_bad_profile_links_nobody() {
    let w = world().await;
    let (ep, _) = atlassian(dana_me(), acme_sites(), false).await;
    let r = al::identity(&w.state.http, &ep, ("c", "s"), "https://x/cb", "bad").await;
    assert_eq!(r.unwrap_err(), Outcome::Provider);
    let (ep, _) = atlassian(json!({"account_id": "x\" OR 1=1"}), acme_sites(), true).await;
    let r = al::identity(&w.state.http, &ep, ("c", "s"), "https://x/cb", "ok").await;
    assert_eq!(r.unwrap_err(), Outcome::Provider);
}

#[tokio::test]
async fn the_callback_records_a_proven_link_and_touches_nothing_of_the_team() {
    let w = world().await;
    // Mara has her own link, which stays as it is.
    super::foryou_link::link(
        &w.state,
        TEAM,
        "mara",
        MARA_ACCOUNT,
        common::foryou::LinkMethod::Code,
    )
    .await
    .unwrap();
    let before = w.team_records();
    let mara_before = (w.link_row("mara"), w.account_row(MARA_ACCOUNT));
    let out = al::finish(
        &w.state,
        &w.dana(),
        &who(DANA_ACCOUNT, "acme.atlassian.net"),
    )
    .await;
    assert_eq!(out, Outcome::Linked);
    let row = w.link_row("dana").expect("the person's own link row");
    assert_eq!(row["account_id"], DANA_ACCOUNT);
    assert_eq!(row["method"], "atlassian");
    let acct = w.account_row(DANA_ACCOUNT).unwrap();
    assert_eq!(acct["linked_user"], "dana");
    assert_eq!(acct["name"], "Dana Ortiz");
    // It is proof: it unlocks Jira actions the way the code does.
    assert_eq!(
        super::foryou_link::proven_jira(&w.state, TEAM, "dana")
            .await
            .as_deref(),
        Some(DANA_ACCOUNT)
    );
    // The team's Jira connection, its Atlassian token rows, its GitHub
    // installation, its people, another team and Mara's link: byte-identical.
    assert_eq!(w.team_records(), before, "the team's records");
    assert_eq!(
        (w.link_row("mara"), w.account_row(MARA_ACCOUNT)),
        mara_before,
        "another person's link"
    );
    // Only link rows on the settings table were written, and no token table.
    assert!(
        w.writes().iter().all(|(_, t)| t == "settings"),
        "{:?}",
        w.writes()
    );
}

#[tokio::test]
async fn an_account_on_another_jira_site_is_refused_and_nothing_is_written() {
    let w = world().await;
    let before = w.team_records();
    let out = al::finish(
        &w.state,
        &w.dana(),
        &who(DANA_ACCOUNT, "elsewhere.atlassian.net"),
    )
    .await;
    assert_eq!(out, Outcome::WrongSite);
    let none = Identity {
        sites: vec![],
        ..who(DANA_ACCOUNT, "")
    };
    assert_eq!(
        al::finish(&w.state, &w.dana(), &none).await,
        Outcome::WrongSite
    );
    // A site whose name only contains the team's is another site.
    let out = al::finish(
        &w.state,
        &w.dana(),
        &who(DANA_ACCOUNT, "xacme.atlassian.net"),
    )
    .await;
    assert_eq!(out, Outcome::WrongSite);
    assert!(w.link_row("dana").is_none());
    assert_eq!(w.team_records(), before);
    assert!(w.writes().is_empty(), "{:?}", w.writes());
}

#[tokio::test]
async fn a_team_with_no_jira_site_has_nothing_to_check_and_nothing_is_linked() {
    let w = world().await;
    w.f.store.put(
        "jira-config",
        &[("pk", json!(TEAM)), ("sk", json!("JIRA#config"))],
    );
    let out = al::finish(
        &w.state,
        &w.dana(),
        &who(DANA_ACCOUNT, "acme.atlassian.net"),
    )
    .await;
    assert_eq!(out, Outcome::NoSite);
    assert!(w.link_row("dana").is_none());
}

#[tokio::test]
async fn it_needs_the_session_of_the_person_and_never_signs_anyone_in() {
    let w = world().await;
    let out = al::finish(
        &w.state,
        &HeaderMap::new(),
        &who(DANA_ACCOUNT, "acme.atlassian.net"),
    )
    .await;
    assert_eq!(out, Outcome::Expired);
    assert!(w.writes().is_empty());
}

#[tokio::test]
async fn it_displaces_a_pick_and_a_match_but_never_another_persons_own_link() {
    let w = world().await;
    // Mara holds Dana's account by a pick; the account is Dana's by proof.
    super::foryou_link::link(
        &w.state,
        TEAM,
        "mara",
        DANA_ACCOUNT,
        common::foryou::LinkMethod::Manual,
    )
    .await
    .unwrap();
    let out = al::finish(
        &w.state,
        &w.dana(),
        &who(DANA_ACCOUNT, "acme.atlassian.net"),
    )
    .await;
    assert_eq!(out, Outcome::Linked);
    assert!(w.link_row("mara").is_none(), "the pick is replaced");
    assert_eq!(w.account_row(DANA_ACCOUNT).unwrap()["linked_user"], "dana");

    // The same with a match made by email.
    let w = world().await;
    super::foryou_link::link(
        &w.state,
        TEAM,
        "mara",
        DANA_ACCOUNT,
        common::foryou::LinkMethod::Email,
    )
    .await
    .unwrap();
    let out = al::finish(
        &w.state,
        &w.dana(),
        &who(DANA_ACCOUNT, "acme.atlassian.net"),
    )
    .await;
    assert_eq!(out, Outcome::Linked);
    assert!(w.link_row("mara").is_none(), "the match is replaced");

    // A person's own code link on that account is never displaced.
    let w = world().await;
    super::foryou_link::link(
        &w.state,
        TEAM,
        "mara",
        DANA_ACCOUNT,
        common::foryou::LinkMethod::Code,
    )
    .await
    .unwrap();
    let out = al::finish(
        &w.state,
        &w.dana(),
        &who(DANA_ACCOUNT, "acme.atlassian.net"),
    )
    .await;
    assert_eq!(out, Outcome::Taken);
    assert_eq!(w.link_row("mara").unwrap()["account_id"], DANA_ACCOUNT);
    assert!(w.link_row("dana").is_none());
}

#[tokio::test]
async fn it_never_turns_a_stronger_link_into_a_weaker_one_and_replaces_a_pick_of_the_person() {
    let w = world().await;
    super::foryou_link::link(
        &w.state,
        TEAM,
        "dana",
        "557058:old00001",
        common::foryou::LinkMethod::Manual,
    )
    .await
    .unwrap();
    let out = al::finish(
        &w.state,
        &w.dana(),
        &who(DANA_ACCOUNT, "acme.atlassian.net"),
    )
    .await;
    assert_eq!(out, Outcome::Linked);
    assert_eq!(w.link_row("dana").unwrap()["account_id"], DANA_ACCOUNT);
    assert!(
        w.account_row("557058:old00001")
            .and_then(|r| r.get("linked_user").cloned())
            .is_none(),
        "the account the pick named is released"
    );
}

#[tokio::test]
async fn the_start_binds_the_trip_and_the_page_and_drops_another_site() {
    let w = world().await;
    let cookies = w.session_for(DANA, "dana-ortiz@acme.example");
    let res = w
        .get(
            "/auth/atlassian-link?return_to=%2Fforyou%2F%3Ftab%3Dsprint",
            &cookies,
        )
        .await;
    let to = url::Url::parse(&location(&res)).unwrap();
    assert_eq!(to.host_str(), Some("auth.atlassian.com"));
    let q: std::collections::HashMap<_, _> = to.query_pairs().into_owned().collect();
    assert_eq!(q["scope"], "read:me");
    assert_eq!(q["client_id"], "client-1");
    assert!(q["redirect_uri"].ends_with("/auth/atlassian-link/callback"));
    let raw = res
        .headers()
        .get_all(header::SET_COOKIE)
        .iter()
        .map(|v| v.to_str().unwrap().to_string())
        .find(|c| c.starts_with(link_intent::COOKIE))
        .expect("intent cookie");
    let raw = raw
        .trim_start_matches(&format!("{}=", link_intent::COOKIE))
        .split(';')
        .next()
        .unwrap()
        .to_string();
    let i = link_intent::open(
        &w.state.secrets.jwt_secret,
        &raw,
        chrono::Utc::now().timestamp(),
    )
    .expect("sealed by this install");
    assert_eq!(i.purpose, Purpose::AtlassianLink);
    assert_eq!(i.bound_state, q["state"]);
    assert_eq!(i.return_to.as_deref(), Some("/foryou/?tab=sprint"));
    assert!(
        w.writes().iter().all(|(_, t)| t == "settings"),
        "{:?}",
        w.writes()
    );

    // Another site is never a page to come back to: dropped, not repaired.
    let res = w
        .get(
            "/auth/atlassian-link?return_to=https%3A%2F%2Fevil.example%2F",
            &cookies,
        )
        .await;
    let raw = res
        .headers()
        .get_all(header::SET_COOKIE)
        .iter()
        .map(|v| v.to_str().unwrap().to_string())
        .find(|c| c.starts_with(link_intent::COOKIE))
        .unwrap();
    let raw = raw
        .trim_start_matches(&format!("{}=", link_intent::COOKIE))
        .split(';')
        .next()
        .unwrap()
        .to_string();
    let i = link_intent::open(
        &w.state.secrets.jwt_secret,
        &raw,
        chrono::Utc::now().timestamp(),
    )
    .unwrap();
    assert_eq!(i.return_to, None);
}

#[tokio::test]
async fn a_trip_without_a_session_or_an_app_goes_back_with_the_reason() {
    let w = world().await;
    let res = w
        .get("/auth/atlassian-link?return_to=%2Fforyou%2F", "")
        .await;
    assert_eq!(
        location(&res),
        format!("{}/foryou/?atlassian_link=expired", app_url(&w))
    );
    // An install with no Atlassian app: the page says so, nothing starts.
    let f = fake_aws::start().await;
    let state = fake_aws::state_all_tables(&f.url);
    let app = crate::build_app(state.clone());
    let res = app
        .oneshot(
            Request::builder()
                .uri("/auth/atlassian-link?return_to=%2Fforyou%2F")
                .header("x-forwarded-for", "203.0.113.9")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert!(location(&res).ends_with("/foryou/?atlassian_link=not_set_up"));
    assert!(!state.secrets.atlassian_client_id.is_some());
}

#[tokio::test]
async fn a_cancelled_or_foreign_return_goes_to_the_page_and_changes_nothing() {
    let w = world().await;
    let before = w.team_records();
    let i = link_intent::start(
        "st9",
        Some("atlassian_link"),
        Some("/foryou/?tab=sprint"),
        chrono::Utc::now().timestamp(),
    )
    .unwrap();
    let seal = link_intent::seal(&w.state.secrets.jwt_secret, &i);
    let cookies = format!(
        "{}; {}={seal}",
        w.session_for(DANA, "dana-ortiz@acme.example"),
        link_intent::COOKIE
    );
    let res = w
        .get(
            "/auth/atlassian-link/callback?error=access_denied&state=st9",
            &cookies,
        )
        .await;
    assert_eq!(
        location(&res),
        format!(
            "{}/foryou/?tab=sprint&atlassian_link=cancelled",
            app_url(&w)
        )
    );
    // Another trip's state gets no say in where the person lands.
    let res = w
        .get(
            "/auth/atlassian-link/callback?error=access_denied&state=other",
            &cookies,
        )
        .await;
    assert_eq!(
        location(&res),
        format!("{}/foryou/?atlassian_link=expired", app_url(&w))
    );
    // A GitHub trip's cookie can't finish an Atlassian one.
    let gh = link_intent::start(
        "st9",
        Some("user_link"),
        Some("/foryou/"),
        chrono::Utc::now().timestamp(),
    )
    .unwrap();
    let cookies = format!(
        "{}; {}={}",
        w.session_for(DANA, "dana-ortiz@acme.example"),
        link_intent::COOKIE,
        link_intent::seal(&w.state.secrets.jwt_secret, &gh)
    );
    let res = w
        .get("/auth/atlassian-link/callback?code=c&state=st9", &cookies)
        .await;
    assert_eq!(
        location(&res),
        format!("{}/foryou/?atlassian_link=expired", app_url(&w))
    );
    assert_eq!(w.team_records(), before);
    assert!(w.link_row("dana").is_none());
}

#[tokio::test]
async fn the_dialog_is_told_when_the_button_is_offered() {
    let w = world().await;
    assert!(al::available(&w.state, TEAM).await);
    let f = fake_aws::start().await;
    let bare = fake_aws::state_all_tables(&f.url);
    assert!(!al::available(&bare, TEAM).await);
}
