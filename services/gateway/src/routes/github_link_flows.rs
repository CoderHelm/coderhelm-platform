//! A person linking their own GitHub account, through the real handlers
//! against the AWS stand-in (`crate::fake_aws`).
//!
//! The rule: a personal link stores the GitHub login on the person's own
//! user record and returns to the page they started from. It never reads or
//! changes the team's GitHub installation, repositories or Jira connection,
//! on success, on failure, or with an `installation_id` on the callback.

use std::sync::Arc;

use axum::{
    body::Body,
    http::{header, HeaderMap, HeaderValue, Request, StatusCode},
    Router,
};
use serde_json::{json, Value};
use tower::ServiceExt;

use super::link_intent::{self, Intent, Purpose};
use crate::auth::jwt::{self, SignInProof};
use crate::fake_aws::{self, Fake};
use crate::middleware::auth::SESSION_TTL_SECS;
use crate::AppState;

const TEAM: &str = "TEAM#acme";
const USER: &str = "USER#dana";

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
        st.secrets.github_client_id = "Iv1.test".into();
        st.secrets.github_client_secret = "never-shown".into();
    }
    // The team's own connections, which a personal link must leave alone.
    f.store.put(
        "teams",
        &[
            ("team_id", json!(TEAM)),
            ("sk", json!("META")),
            ("github_installation_id", json!(4242)),
            ("github_org", json!("acme")),
        ],
    );
    f.store.put(
        "main",
        &[
            ("pk", json!(TEAM)),
            ("sk", json!("META")),
            ("github_install_id", json!(4242)),
            ("github_org", json!("acme")),
        ],
    );
    f.store.put(
        "jira-config",
        &[
            ("pk", json!(TEAM)),
            ("sk", json!("JIRA#config")),
            ("forge_secret", json!("sealed-secret")),
            ("site", json!("acme.atlassian.net")),
        ],
    );
    f.store.put(
        "repos",
        &[
            ("pk", json!(TEAM)),
            ("sk", json!("REPO#acme/web")),
            ("enabled", json!(true)),
        ],
    );
    f.store.put(
        "users",
        &[
            ("pk", json!(TEAM)),
            ("sk", json!(USER)),
            ("email", json!("dana-ortiz@acme.example")),
            ("role", json!("member")),
            ("status", json!("active")),
        ],
    );
    let app = crate::build_app(state.clone());
    World { f, state, app }
}

impl World {
    fn session(&self) -> String {
        let t = jwt::create_session_token(
            USER,
            TEAM,
            "dana-ortiz@acme.example",
            "member",
            None,
            &SignInProof::new(false, "password"),
            &self.state.secrets.jwt_secret,
            SESSION_TTL_SECS,
        )
        .unwrap();
        format!("__Host-coderhelm_session={t}")
    }

    fn intent(&self, state_param: &str, back: Option<&str>) -> Intent {
        Intent {
            bound_state: state_param.into(),
            purpose: Purpose::UserLink,
            return_to: back.map(str::to_string),
            session: None,
            installation: None,
            another: false,
            exp: chrono::Utc::now().timestamp() + 600,
        }
    }

    fn team_records(&self) -> Value {
        json!({
            "teams": self.f.store.items("teams", TEAM),
            "main": self.f.store.items("main", TEAM),
            "jira": self.f.store.items("jira-config", TEAM),
            "repos": self.f.store.items("repos", TEAM),
        })
    }

    /// Every write the stand-in saw, as `(action, table)`.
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

fn app(w: &World) -> String {
    common::public_urls::app_url(&w.state.config.stage)
        .trim_end_matches('/')
        .to_string()
}

fn location(res: &axum::response::Response) -> String {
    res.headers()
        .get(header::LOCATION)
        .map(|v| v.to_str().unwrap().to_string())
        .unwrap_or_default()
}

fn jar(cookies: &[&str]) -> HeaderMap {
    let mut h = HeaderMap::new();
    h.insert(
        header::COOKIE,
        HeaderValue::from_str(&cookies.join("; ")).unwrap(),
    );
    h
}

fn set_cookie_named(res: &axum::response::Response, name: &str) -> Option<String> {
    res.headers()
        .get_all(header::SET_COOKIE)
        .iter()
        .map(|v| v.to_str().unwrap().to_string())
        .find(|c| c.starts_with(&format!("{name}=")))
}

#[tokio::test]
async fn a_personal_link_stores_the_login_returns_to_the_page_and_touches_no_team_record() {
    let w = world().await;
    let before = w.team_records();
    let i = w.intent("st1", Some("/foryou/?tab=sprint"));
    let seal = link_intent::seal(&w.state.secrets.jwt_secret, &i);
    let headers = jar(&[&w.session(), &format!("{}={seal}", link_intent::COOKIE)]);
    let res = super::auth::finish_user_link(&w.state, &headers, &i, 777, "dana-ortiz", "")
        .await
        .expect("finishes");
    assert_eq!(res.status(), StatusCode::FOUND);
    assert_eq!(
        location(&res),
        format!("{}/foryou/?tab=sprint&github_link=linked", app(&w))
    );
    // The login is on the person's own record, and the renewed session says so.
    let user = w.f.store.get("users", TEAM, USER).unwrap();
    assert_eq!(user["github_login"], "dana-ortiz");
    let session = set_cookie_named(&res, "__Host-coderhelm_session").expect("session renewed");
    let token = session
        .trim_start_matches("__Host-coderhelm_session=")
        .split(';')
        .next()
        .unwrap()
        .to_string();
    let claims = jwt::validate_token(&token, &w.state.secrets.jwt_secret).unwrap();
    assert_eq!(claims.sub, USER);
    assert_eq!(claims.github_login.as_deref(), Some("dana-ortiz"));
    // Nothing of the team's moved, and the only write is the person's record.
    assert_eq!(
        w.team_records(),
        before,
        "the team's records are byte-identical"
    );
    assert_eq!(
        w.writes(),
        vec![("dynamodb:UpdateItem".to_string(), "users".to_string())]
    );
}

#[tokio::test]
async fn a_personal_link_never_signs_anyone_in_without_a_session() {
    let w = world().await;
    let before = w.team_records();
    let i = w.intent("st1", Some("/foryou/"));
    let headers = HeaderMap::new();
    let res = super::auth::finish_user_link(&w.state, &headers, &i, 777, "dana-ortiz", "")
        .await
        .unwrap();
    assert_eq!(
        location(&res),
        format!("{}/foryou/?github_link=expired", app(&w))
    );
    assert!(set_cookie_named(&res, "__Host-coderhelm_session").is_none());
    assert_eq!(w.team_records(), before);
    assert!(w.writes().is_empty(), "{:?}", w.writes());
}

#[tokio::test]
async fn a_failed_personal_link_goes_back_to_the_page_with_the_reason_and_changes_nothing() {
    let w = world().await;
    let before = w.team_records();
    let i = w.intent("st9", Some("/foryou/?tab=sprint"));
    let seal = link_intent::seal(&w.state.secrets.jwt_secret, &i);
    // GitHub's return after Cancel, with a stray installation_id on it.
    let cookies = format!(
        "{}; __Host-oauth_state_gh=st9; {}={seal}",
        w.session(),
        link_intent::COOKIE
    );
    let res = w
        .get(
            "/auth/github/callback?error=access_denied&state=st9&installation_id=4242&setup_action=install",
            &cookies,
        )
        .await;
    assert_eq!(res.status(), StatusCode::FOUND);
    assert_eq!(
        location(&res),
        format!("{}/foryou/?tab=sprint&github_link=cancelled", app(&w))
    );
    // Not the sign-in screen, which a signed-in person is sent past, to Runs.
    assert!(!location(&res).contains("signin_error"));
    assert_eq!(w.team_records(), before);
    // The only write the route itself makes is its request-rate counter.
    assert!(
        w.writes().iter().all(|(_, t)| t == "settings"),
        "{:?}",
        w.writes()
    );
    // A state that isn't this trip's gets no say in where the person lands.
    let res = w
        .get(
            "/auth/github/callback?error=access_denied&state=other",
            &cookies,
        )
        .await;
    assert!(
        location(&res).contains("signin_error"),
        "{}",
        location(&res)
    );
}

#[tokio::test]
async fn the_start_carries_the_purpose_and_the_page_in_the_state_bound_cookie() {
    let w = world().await;
    // One session for the whole test: each call signs a new one, dated now.
    let session = w.session();
    let res = w
        .get(
            "/auth/github?purpose=user_link&return_to=%2Fforyou%2F%3Ftab%3Dsprint",
            &session,
        )
        .await;
    let to = url::Url::parse(&location(&res)).unwrap();
    assert_eq!(to.host_str(), Some("github.com"));
    let q: std::collections::HashMap<_, _> = to.query_pairs().into_owned().collect();
    let state = q["state"].clone();
    let cookie = set_cookie_named(&res, link_intent::COOKIE).expect("intent cookie");
    let raw = cookie
        .trim_start_matches(&format!("{}=", link_intent::COOKIE))
        .split(';')
        .next()
        .unwrap();
    let i = link_intent::open(
        &w.state.secrets.jwt_secret,
        raw,
        chrono::Utc::now().timestamp(),
    )
    .expect("sealed by this install");
    assert_eq!(i.bound_state, state);
    assert_eq!(i.purpose, Purpose::UserLink);
    assert_eq!(i.return_to.as_deref(), Some("/foryou/?tab=sprint"));
    // The session the person pressed Link with rides in the sealed intent.
    assert_eq!(
        i.session.as_deref(),
        Some(session.trim_start_matches("__Host-coderhelm_session="))
    );
    // Another site is never a return page: dropped.
    let res = w
        .get(
            "/auth/github?purpose=user_link&return_to=https%3A%2F%2Fevil.example%2F",
            &session,
        )
        .await;
    let cookie = set_cookie_named(&res, link_intent::COOKIE).expect("purpose still sealed");
    let raw = cookie
        .trim_start_matches(&format!("{}=", link_intent::COOKIE))
        .split(';')
        .next()
        .unwrap();
    let i = link_intent::open(
        &w.state.secrets.jwt_secret,
        raw,
        chrono::Utc::now().timestamp(),
    )
    .unwrap();
    assert_eq!(i.return_to, None);
}

/// The browser sends the `SameSite=Strict` session cookie on the click from
/// the dashboard but not on the navigation back from GitHub. The callback
/// below carries no session cookie at all, only the sealed intent.
#[tokio::test]
async fn a_personal_link_finishes_on_a_callback_that_carries_no_session_cookie() {
    let w = world().await;
    let before = w.team_records();
    // The start: the click from the dashboard carries the session.
    let res = w
        .get(
            "/auth/github?purpose=user_link&return_to=%2Fforyou%2F%3Ftab%3Dsprint",
            &w.session(),
        )
        .await;
    let to = url::Url::parse(&location(&res)).unwrap();
    let state = to
        .query_pairs()
        .find(|(k, _)| k == "state")
        .unwrap()
        .1
        .to_string();
    let intent_cookie = set_cookie_named(&res, link_intent::COOKIE).unwrap();
    let raw = intent_cookie
        .trim_start_matches(&format!("{}=", link_intent::COOKIE))
        .split(';')
        .next()
        .unwrap()
        .to_string();
    // The callback: only the state and intent cookies, no session cookie.
    let headers = jar(&[
        &format!("__Host-oauth_state_gh={state}"),
        &format!("{}={raw}", link_intent::COOKIE),
    ]);
    let i = link_intent::read(
        &w.state.secrets.jwt_secret,
        &headers,
        &state,
        chrono::Utc::now().timestamp(),
    )
    .expect("intent opens for this state");
    let res = super::auth::finish_user_link(&w.state, &headers, &i, 777, "dana-ortiz", "")
        .await
        .unwrap();
    assert_eq!(
        location(&res),
        format!("{}/foryou/?tab=sprint&github_link=linked", app(&w))
    );
    let user = w.f.store.get("users", TEAM, USER).unwrap();
    assert_eq!(user["github_login"], "dana-ortiz");
    assert!(set_cookie_named(&res, "__Host-coderhelm_session").is_some());
    // Strictly per person: the team's installation rows are untouched.
    assert_eq!(w.team_records(), before);
    // The only writes: the person's record (and the route's request counter).
    let writes: Vec<_> = w
        .writes()
        .into_iter()
        .filter(|(_, t)| t != "settings")
        .collect();
    assert_eq!(
        writes,
        vec![("dynamodb:UpdateItem".to_string(), "users".to_string())]
    );
}

#[tokio::test]
async fn a_link_pressed_without_a_session_goes_to_sign_in_not_to_github() {
    let w = world().await;
    let res = w
        .get(
            "/auth/github?purpose=user_link&return_to=%2Fforyou%2F%3Ftab%3Dsprint",
            "",
        )
        .await;
    assert_eq!(res.status(), StatusCode::FOUND);
    assert_eq!(
        location(&res),
        format!("{}/foryou/?tab=sprint&github_link=signin", app(&w))
    );
    assert!(set_cookie_named(&res, link_intent::COOKIE).is_none());
    assert!(w.writes().iter().all(|(_, t)| t == "settings"));
}

#[tokio::test]
async fn a_personal_link_fills_an_empty_profile_name_from_githubs_and_never_overwrites_one() {
    // No name on the record: GitHub's public name is written.
    let w = world().await;
    let i = w.intent("st1", Some("/foryou/"));
    let seal = link_intent::seal(&w.state.secrets.jwt_secret, &i);
    let headers = jar(&[&w.session(), &format!("{}={seal}", link_intent::COOKIE)]);
    super::auth::finish_user_link(&w.state, &headers, &i, 777, "dana-ortiz", "Dana Ortiz")
        .await
        .expect("finishes");
    assert_eq!(
        w.f.store.get("users", TEAM, USER).unwrap()["name"],
        "Dana Ortiz"
    );
    // A name the person set by hand stays, whatever GitHub says.
    let w = world().await;
    w.f.store.put(
        "users",
        &[
            ("pk", json!(TEAM)),
            ("sk", json!(USER)),
            ("email", json!("dana-ortiz@acme.example")),
            ("role", json!("member")),
            ("status", json!("active")),
            ("name", json!("Dana M. Ortiz")),
        ],
    );
    let i = w.intent("st2", Some("/foryou/"));
    let seal = link_intent::seal(&w.state.secrets.jwt_secret, &i);
    let headers = jar(&[&w.session(), &format!("{}={seal}", link_intent::COOKIE)]);
    super::auth::finish_user_link(&w.state, &headers, &i, 777, "dana-ortiz", "Dana Ortiz")
        .await
        .expect("finishes");
    assert_eq!(
        w.f.store.get("users", TEAM, USER).unwrap()["name"],
        "Dana M. Ortiz"
    );
}

#[test]
fn a_name_is_filled_only_when_there_is_none_and_github_has_one() {
    use super::auth::name_to_fill;
    assert_eq!(name_to_fill("", " Dana Ortiz "), Some("Dana Ortiz".into()));
    assert_eq!(name_to_fill("  ", "Dana Ortiz"), Some("Dana Ortiz".into()));
    assert_eq!(name_to_fill("Dana", "Dana Ortiz"), None);
    assert_eq!(name_to_fill("", ""), None);
    assert_eq!(name_to_fill("", "   "), None);
}
