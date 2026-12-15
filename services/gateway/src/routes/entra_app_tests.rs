//! The team's own Microsoft Entra app: the pure rules, and the handlers
//! through the real router and middleware against the AWS stand-in
//! (`crate::fake_aws`). Every value here is invented.

use super::*;
use axum::{body::Body, http::Request, Router};
use tower::ServiceExt;

use crate::auth::jwt::{self, SignInProof};
use crate::fake_aws::{self, Fake};
use crate::middleware::auth::SESSION_TTL_SECS;

const TEAM: &str = "TEAM#acme";
const TID: &str = "11111111-2222-3333-4444-555555555555";
const OTHER_TID: &str = "99999999-2222-3333-4444-555555555555";
const CLIENT: &str = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee";
const OTHER_CLIENT: &str = "aaaaaaaa-bbbb-cccc-dddd-ffffffffffff";
/// The secret an owner pastes in: it must never come back out.
const SECRET: &str = "Inv~ented.Secret-Value_0123456789";
const NEW_SECRET: &str = "Another~Invented.Secret_9876543210";

fn now() -> chrono::DateTime<chrono::Utc> {
    chrono::Utc::now()
}

fn owner_claims() -> Claims {
    Claims {
        sub: "USER#o".into(),
        team_id: TEAM.into(),
        email: "o@example.com".into(),
        role: "owner".into(),
        github_login: None,
        aud: "coderhelm-dashboard".into(),
        exp: 0,
        iat: 0,
        support_view: None,
        custom: None,
        api_key: None,
        held: false,
        via_okta: false,
        okta_sub: None,
        entra: None,
    }
}

fn tested_draft(by: &str, at: chrono::DateTime<chrono::Utc>) -> EntraApp {
    EntraApp {
        team_id: TEAM.into(),
        tenant: TID.into(),
        client_id: CLIENT.into(),
        secret_sealed: "c2VhbGVk".into(),
        tested_at: Some(at.to_rfc3339()),
        tested_by: Some(by.into()),
        tested_tid: Some(TID.into()),
        tested_oid: Some("oid-o".into()),
        tested_email: Some("o@example.com".into()),
        updated_at: Some("2026-11-01T00:00:00Z".into()),
        updated_by: Some("Owner".into()),
    }
}

fn token(tid: &str, extra: Value) -> Value {
    let mut c = json!({
        "iss": format!("https://login.microsoftonline.com/{tid}/v2.0"),
        "tid": tid, "oid": "oid-o", "sub": "pairwise",
        "email": "o@example.com", "xms_edov": true, "name": "Owner",
    });
    for (k, v) in extra.as_object().unwrap() {
        c[k] = v.clone();
    }
    c
}

// ── Pure rules ──────────────────────────────────────────────────────

#[test]
fn a_tenant_is_a_guid_or_on_self_hosted_organizations() {
    assert_eq!(clean_tenant(&TID.to_uppercase(), false).unwrap(), TID);
    assert_eq!(
        clean_tenant(" organizations ", true).unwrap(),
        ORGANIZATIONS
    );
    assert!(clean_tenant("organizations", false).is_err());
    for bad in [
        "common",
        "consumers",
        "",
        "acme.onmicrosoft.com",
        entra_sso::CONSUMER_TENANT,
    ] {
        assert!(clean_tenant(bad, true).is_err(), "{bad}");
    }
    assert_eq!(clean_client_id(&CLIENT.to_uppercase()).unwrap(), CLIENT);
    assert!(clean_client_id("not a guid").is_err());
}

#[test]
fn an_app_serves_its_own_tenant_or_any_when_multi_tenant() {
    assert!(serves_tenant(TID, TID));
    assert!(serves_tenant(ORGANIZATIONS, TID));
    assert!(!serves_tenant(OTHER_TID, TID));
}

#[test]
fn neither_the_public_view_nor_debug_ever_shows_the_secret() {
    let app = EntraApp {
        secret_sealed: format!("sealed-{SECRET}"),
        ..tested_draft("USER#o", now())
    };
    let shown = app.public().to_string();
    assert!(
        !shown.contains(SECRET) && !shown.contains("sealed-"),
        "{shown}"
    );
    assert_eq!(app.public()["has_secret"], true);
    assert!(!format!("{app:?}").contains(SECRET));
    let ms = MsApp {
        client_id: CLIENT.into(),
        secret: SECRET.into(),
        tenant: TID.into(),
        own: true,
    };
    assert!(!format!("{ms:?}").contains(SECRET));
}

#[test]
fn the_token_must_come_from_the_apps_tenant() {
    assert!(token_tenant_ok(&token(TID, json!({})), TID).is_ok());
    assert!(token_tenant_ok(&token(OTHER_TID, json!({})), TID).is_err());
    // A guest in the tenant, signed in by another directory.
    let guest = token(
        TID,
        json!({ "idp": "https://sts.windows.net/99999999-2222-3333-4444-555555555555/" }),
    );
    assert!(token_tenant_ok(&guest, TID).is_err());
    // A multi-tenant app takes any work tenant, never personal accounts.
    assert!(token_tenant_ok(&token(OTHER_TID, json!({})), ORGANIZATIONS).is_ok());
    assert!(token_tenant_ok(&token(entra_sso::CONSUMER_TENANT, json!({})), ORGANIZATIONS).is_err());
}

#[test]
fn saving_needs_the_owners_own_test_within_the_hour() {
    let o = owner_claims();
    assert!(may_save(&o, &tested_draft("USER#o", now()), None, now()).is_ok());
    assert!(may_save(&o, &tested_draft("USER#other", now()), None, now()).is_err());
    let stale = now() - chrono::Duration::minutes(61);
    assert!(may_save(&o, &tested_draft("USER#o", stale), None, now()).is_err());
    let untested = EntraApp {
        tested_at: None,
        tested_by: None,
        tested_oid: None,
        ..tested_draft("USER#o", now())
    };
    assert!(may_save(&o, &untested, None, now()).is_err());
    let admin = Claims {
        role: "admin".into(),
        ..owner_claims()
    };
    assert!(may_save(&admin, &tested_draft("USER#admin", now()), None, now()).is_err());
    // While Microsoft is required: only from the owner's own tenant
    // session, having tested as that same account.
    let d = tested_draft("USER#o", now());
    assert!(may_save(&o, &d, Some(TID), now()).is_err());
    let through_tenant = Claims {
        entra: Some(entra_sso::entra_id(TID, "oid-o")),
        ..owner_claims()
    };
    assert!(may_save(&through_tenant, &d, Some(TID), now()).is_ok());
    let someone_else = Claims {
        entra: Some(entra_sso::entra_id(TID, "oid-x")),
        ..owner_claims()
    };
    assert!(may_save(&someone_else, &d, Some(TID), now()).is_err());
}

#[test]
fn a_kept_secret_is_only_for_the_same_tenant_and_client() {
    let saved = [None, Some(tested_draft("USER#o", now()))];
    assert_eq!(
        kept_secret(&saved, TID, CLIENT).as_deref(),
        Some("c2VhbGVk")
    );
    assert!(kept_secret(&saved, TID, OTHER_CLIENT).is_none());
    assert!(kept_secret(&saved, OTHER_TID, CLIENT).is_none());
}

#[test]
fn a_test_lands_on_the_microsoft_page_with_its_outcome() {
    let ok = test_result_url("https://app.example.com/", Ok(()));
    assert_eq!(
        ok,
        "https://app.example.com/settings/sign-in/microsoft/?microsoft_app_test=passed#app"
    );
    assert!(
        test_result_url("https://app.example.com", Err("token_exchange"))
            .ends_with("?microsoft_app_test=failed&reason=token_exchange#app")
    );
}

// ── Through the router ──────────────────────────────────────────────

struct World {
    f: Fake,
    state: Arc<AppState>,
    app: Router,
}

struct Answer {
    status: StatusCode,
    body: Value,
    raw: String,
    location: String,
}

async fn world() -> World {
    let f = fake_aws::start().await;
    let state = fake_aws::state(&f.url);
    let app = crate::build_app(state.clone());
    World { f, state, app }
}

impl World {
    fn member(&self, user: &str, email: &str, role: &str) {
        self.f.store.put(
            "users",
            &[
                ("pk", json!(TEAM)),
                ("sk", json!(user)),
                ("email", json!(email)),
                ("role", json!(role)),
                ("status", json!("active")),
                ("gsi2pk", json!(format!("EMAIL#{email}"))),
                ("gsi2sk", json!(TEAM)),
            ],
        );
    }

    fn cookie(&self, user: &str, email: &str, role: &str, proof: &SignInProof) -> String {
        let t = jwt::create_session_token(
            user,
            TEAM,
            email,
            role,
            None,
            proof,
            &self.state.secrets.jwt_secret,
            SESSION_TTL_SECS,
        )
        .unwrap();
        format!("__Host-coderhelm_session={t}")
    }

    fn owner(&self) -> String {
        self.member("USER#o", "o@example.com", "owner");
        self.cookie(
            "USER#o",
            "o@example.com",
            "owner",
            &SignInProof::new(true, "password"),
        )
    }

    fn self_hosted_org(&self) {
        self.f.store.put(
            "settings",
            &[
                ("pk", json!("ORG")),
                ("sk", json!("META")),
                ("team_id", json!(TEAM)),
                ("created_at", json!("2026-01-01T00:00:00Z")),
            ],
        );
    }

    fn tenant(&self, enabled: bool) {
        self.f.store.put(
            "settings",
            &[
                ("pk", json!(TEAM)),
                ("sk", json!(entra_sso::SETUP_SK)),
                ("tid", json!(TID)),
                ("domains", json!(["example.com"])),
                ("enabled", json!(enabled)),
                ("updated_at", json!("2026-11-01T00:00:00Z")),
            ],
        );
    }

    /// Marks the stored draft as tested by `by` at `at`, as the callback does.
    fn mark_tested(&self, by: &str, at: chrono::DateTime<chrono::Utc>) {
        let mut d = self.f.store.get("settings", TEAM, APP_DRAFT_SK).unwrap();
        d["tested_by"] = json!(by);
        d["tested_at"] = json!(at.to_rfc3339());
        d["tested_tid"] = json!(TID);
        d["tested_oid"] = json!("oid-o");
        d["tested_email"] = json!("o@example.com");
        let item: Vec<(&str, Value)> = d
            .as_object()
            .unwrap()
            .iter()
            .map(|(k, v)| (k.as_str(), v.clone()))
            .collect();
        self.f.store.put("settings", &item);
    }

    async fn call(&self, method: &str, path: &str, cookie: &str, body: Option<Value>) -> Answer {
        let mut req = Request::builder()
            .method(method)
            .uri(path)
            .header("x-forwarded-for", "203.0.113.9");
        if !cookie.is_empty() {
            req = req.header(header::COOKIE, cookie);
        }
        let req = match body {
            Some(b) => req
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(b.to_string())),
            None => req.body(Body::empty()),
        }
        .unwrap();
        let res = self.app.clone().oneshot(req).await.unwrap();
        let status = res.status();
        let mut raw = String::new();
        for (k, v) in res.headers() {
            raw.push_str(&format!("{k}: {}\n", v.to_str().unwrap_or("")));
        }
        let location = res
            .headers()
            .get(header::LOCATION)
            .and_then(|v| v.to_str().ok())
            .unwrap_or_default()
            .to_string();
        let bytes = axum::body::to_bytes(res.into_body(), 1 << 20)
            .await
            .unwrap();
        raw.push_str(&String::from_utf8_lossy(&bytes));
        Answer {
            status,
            body: serde_json::from_slice(&bytes).unwrap_or(Value::Null),
            raw,
            location,
        }
    }

    async fn test(&self, c: &str, tenant: &str, client: &str, secret: Option<&str>) -> Answer {
        let mut body = json!({ "tenant": tenant, "client_id": client });
        if let Some(s) = secret {
            body["client_secret"] = json!(s);
        }
        self.call("POST", "/api/sign-in/microsoft/app/test", c, Some(body))
            .await
    }

    async fn save(&self, c: &str) -> Answer {
        let d = self.f.store.get("settings", TEAM, APP_DRAFT_SK);
        let body = d.map_or(json!({}), |d| {
            json!({ "tenant": d["tenant"], "client_id": d["client_id"], "updated_at": d["updated_at"] })
        });
        self.call("POST", "/api/sign-in/microsoft/app/save", c, Some(body))
            .await
    }

    fn audit(&self) -> Vec<String> {
        self.f
            .store
            .items("settings", TEAM)
            .into_iter()
            .filter(|i| i["action"] == "sign_in_rules")
            .map(|i| i["detail"].as_str().unwrap_or("").to_string())
            .collect()
    }
}

/// The secret is sealed with the deployment's key on the way in, and from
/// then on only `has_secret` says it exists.
#[tokio::test]
async fn the_secret_is_sealed_and_only_has_secret_comes_back() {
    let w = world().await;
    let c = w.owner();
    let a = w.test(&c, TID, CLIENT, Some(SECRET)).await;
    assert_eq!(a.status, StatusCode::OK, "{}", a.raw);
    assert_eq!(a.body["draft"]["has_secret"], true);
    assert!(a.body["test_url"]
        .as_str()
        .unwrap()
        .contains("/auth/microsoft/app/test?ticket="));
    let row = w.f.store.get("settings", TEAM, APP_DRAFT_SK).unwrap();
    let sealed = row["client_secret_sealed"].as_str().unwrap();
    assert!(!sealed.is_empty() && !sealed.contains(SECRET));
    // It opens again, for this team and purpose.
    let opened = oidc::unseal_for(&w.state, TEAM, SEAL_PURPOSE, sealed)
        .await
        .unwrap();
    assert_eq!(opened, SECRET);
    // Not a member's: only admins and owners.
    w.member("USER#m", "m@example.com", "member");
    let m = w.cookie(
        "USER#m",
        "m@example.com",
        "member",
        &SignInProof::new(true, "password"),
    );
    let a = w.test(&m, TID, CLIENT, Some(SECRET)).await;
    assert_eq!(a.status, StatusCode::FORBIDDEN, "{}", a.raw);
}

/// Incident check: after an owner enters a secret, no answer from any
/// Microsoft sign-in route carries it (or its sealed form), in a body or a
/// header, whatever happens next.
#[tokio::test]
async fn the_secret_never_appears_in_any_response() {
    let _self_hosted = crate::routes::setup_checks::test_self_hosted::set(true);
    let w = world().await;
    w.self_hosted_org();
    let c = w.owner();
    w.tenant(false);
    let mut seen = Vec::new();
    let a = w.test(&c, TID, CLIENT, Some(SECRET)).await;
    assert_eq!(a.status, StatusCode::OK, "{}", a.raw);
    let ticket_url = a.body["test_url"].as_str().unwrap().to_string();
    seen.push(a);
    let sealed = w.f.store.get("settings", TEAM, APP_DRAFT_SK).unwrap()["client_secret_sealed"]
        .as_str()
        .unwrap()
        .to_string();
    w.mark_tested("USER#o", now());
    seen.push(w.save(&c).await);
    // Rotate: a new secret is entered, the old one kept live meanwhile.
    seen.push(w.test(&c, TID, CLIENT, Some(NEW_SECRET)).await);
    seen.push(w.test(&c, TID, CLIENT, None).await);
    seen.push(w.test(&c, TID, CLIENT, Some(&"x".repeat(501))).await);
    let path = ticket_url
        .split_once("/auth/")
        .map(|(_, p)| format!("/auth/{p}"))
        .unwrap();
    for (m, p, body) in [
        ("GET", "/api/sign-in/microsoft/app", None),
        ("GET", "/api/sign-in/microsoft", None),
        ("POST", "/api/sign-in/microsoft/app/save", Some(json!({}))),
        ("GET", "/auth/microsoft", None),
        ("GET", path.as_str(), None),
        ("GET", "/auth/microsoft/callback?code=c&state=S1", None),
        ("DELETE", "/api/sign-in/microsoft/app/draft", None),
        ("DELETE", "/api/sign-in/microsoft/app", None),
        ("GET", "/api/sign-in/microsoft/app", None),
    ] {
        seen.push(w.call(m, p, &c, body).await);
    }
    for a in &seen {
        for s in [SECRET, NEW_SECRET, sealed.as_str()] {
            assert!(!a.raw.contains(s), "a response carried a secret: {}", a.raw);
        }
        assert!(!a.raw.contains("client_secret_sealed"), "{}", a.raw);
    }
    // And the audit log names the changes, never the secret.
    let log = w.audit().join("\n");
    assert!(log.contains("Microsoft Entra app saved"), "{log}");
    assert!(log.contains("new client secret"), "{log}");
    assert!(log.contains("Microsoft Entra app removed"), "{log}");
    assert!(!log.contains(SECRET) && !log.contains(NEW_SECRET), "{log}");
}

/// The team's own app wins over the deployment's; without one the
/// deployment's still works. Hosted, the plain button stays on the
/// deployment's app; self-hosted, the organization's app serves it.
#[tokio::test]
async fn the_teams_own_app_comes_first_and_the_install_app_is_the_fallback() {
    let w = world().await;
    let c = w.owner();
    let before = app_for(&w.state, TEAM).await.unwrap().unwrap();
    assert_eq!(
        (before.client_id.as_str(), before.own),
        ("ms-client", false)
    );
    assert_eq!(before.tenant, "common");
    w.test(&c, TID, CLIENT, Some(SECRET)).await;
    // A draft is never used.
    assert!(!app_for(&w.state, TEAM).await.unwrap().unwrap().own);
    w.mark_tested("USER#o", now());
    let a = w.save(&c).await;
    assert_eq!(a.status, StatusCode::OK, "{}", a.raw);
    let own = app_for(&w.state, TEAM).await.unwrap().unwrap();
    assert_eq!((own.client_id.as_str(), own.own), (CLIENT, true));
    assert_eq!((own.tenant.as_str(), own.secret()), (TID, SECRET));
    // Hosted: the plain button signs in people from every team.
    let a = w.call("GET", "/auth/microsoft", "", None).await;
    assert!(
        a.location.contains("/common/oauth2/v2.0/authorize"),
        "{}",
        a.location
    );
    assert!(
        a.location.contains("client_id=ms-client&"),
        "{}",
        a.location
    );
    // A trip through the team's tenant uses the team's app.
    w.tenant(true);
    let a = w
        .call(
            "GET",
            &format!("/auth/microsoft?team_id={}", urlencoding::encode(TEAM)),
            "",
            None,
        )
        .await;
    assert!(
        a.location
            .contains(&format!("/{TID}/oauth2/v2.0/authorize")),
        "{}",
        a.location
    );
    assert!(
        a.location.contains(&format!("client_id={CLIENT}")),
        "{}",
        a.location
    );
    // Removed: back to the deployment's app.
    let a = w
        .call("DELETE", "/api/sign-in/microsoft/app", &c, None)
        .await;
    assert_eq!(a.status, StatusCode::OK, "{}", a.raw);
    assert!(!app_for(&w.state, TEAM).await.unwrap().unwrap().own);
}

#[tokio::test]
async fn on_self_hosted_the_organizations_app_serves_the_sign_in_button() {
    let _self_hosted = crate::routes::setup_checks::test_self_hosted::set(true);
    let w = world().await;
    w.self_hosted_org();
    let c = w.owner();
    let a = w.test(&c, ORGANIZATIONS, CLIENT, Some(SECRET)).await;
    assert_eq!(a.status, StatusCode::OK, "{}", a.raw);
    w.mark_tested("USER#o", now());
    assert_eq!(w.save(&c).await.status, StatusCode::OK);
    let a = w.call("GET", "/auth/microsoft", "", None).await;
    assert!(
        a.location
            .starts_with("https://login.microsoftonline.com/organizations/oauth2/v2.0/authorize?"),
        "{}",
        a.location
    );
    assert!(
        a.location.contains(&format!("client_id={CLIENT}")),
        "{}",
        a.location
    );
    // An install without the deployment's app still offers Microsoft.
    assert!(plain_ready(&w.state).await);
}

/// Save needs the owner's own Test sign-in of exactly that draft within the
/// hour; an admin may test but never save; the draft saved is the one seen.
#[tokio::test]
async fn saving_is_gated_on_the_owners_own_fresh_test() {
    let w = world().await;
    let c = w.owner();
    w.member("USER#adm", "adm@example.com", "admin");
    let adm = w.cookie(
        "USER#adm",
        "adm@example.com",
        "admin",
        &SignInProof::new(true, "password"),
    );
    let a = w.save(&c).await;
    assert_eq!(a.status, StatusCode::NOT_FOUND, "{}", a.raw);
    assert_eq!(
        w.test(&adm, TID, CLIENT, Some(SECRET)).await.status,
        StatusCode::OK
    );
    // Untested.
    assert_eq!(w.save(&c).await.body["code"], "test_first");
    // Tested by the admin, not the owner.
    w.mark_tested("USER#adm", now());
    assert_eq!(w.save(&c).await.body["code"], "test_first");
    assert_eq!(w.save(&adm).await.body["code"], "owner_only");
    // The owner's, but over an hour old.
    w.mark_tested("USER#o", now() - chrono::Duration::minutes(61));
    assert_eq!(w.save(&c).await.body["code"], "test_first");
    // A draft other than the one seen.
    w.mark_tested("USER#o", now());
    let stale = json!({ "tenant": TID, "client_id": CLIENT, "updated_at": "2020-01-01T00:00:00Z" });
    let a = w
        .call("POST", "/api/sign-in/microsoft/app/save", &c, Some(stale))
        .await;
    assert_eq!(a.status, StatusCode::CONFLICT, "{}", a.raw);
    let a = w.save(&c).await;
    assert_eq!(a.status, StatusCode::OK, "{}", a.raw);
    assert_eq!(a.body["live"]["client_id"], CLIENT);
    assert!(a.body["draft"].is_null());
    assert!(w.f.store.get("settings", TEAM, APP_DRAFT_SK).is_none());
}

/// Rotating: a new secret is a new draft while the live app keeps working;
/// an empty secret keeps the saved one only for the same tenant and client.
#[tokio::test]
async fn rotating_keeps_the_live_app_until_the_new_one_is_tested_and_saved() {
    let w = world().await;
    let c = w.owner();
    w.test(&c, TID, CLIENT, Some(SECRET)).await;
    w.mark_tested("USER#o", now());
    assert_eq!(w.save(&c).await.status, StatusCode::OK);
    let live_sealed =
        w.f.store.get("settings", TEAM, APP_SK).unwrap()["client_secret_sealed"].clone();
    let a = w.test(&c, TID, CLIENT, Some(NEW_SECRET)).await;
    assert_eq!(a.status, StatusCode::OK, "{}", a.raw);
    assert_eq!(
        w.f.store.get("settings", TEAM, APP_SK).unwrap()["client_secret_sealed"],
        live_sealed
    );
    assert_eq!(
        app_for(&w.state, TEAM).await.unwrap().unwrap().secret(),
        SECRET
    );
    // Another client with no secret: refused, the old secret never goes to it.
    let a = w.test(&c, TID, OTHER_CLIENT, None).await;
    assert_eq!(a.status, StatusCode::BAD_REQUEST, "{}", a.raw);
    // The same app with the box left empty keeps the secret.
    assert_eq!(w.test(&c, TID, CLIENT, None).await.status, StatusCode::OK);
    w.test(&c, TID, CLIENT, Some(NEW_SECRET)).await;
    w.mark_tested("USER#o", now());
    assert_eq!(w.save(&c).await.status, StatusCode::OK);
    assert_eq!(
        app_for(&w.state, TEAM).await.unwrap().unwrap().secret(),
        NEW_SECRET
    );
    // Discarding a draft leaves the live app alone.
    w.test(&c, TID, CLIENT, Some(SECRET)).await;
    let a = w
        .call("DELETE", "/api/sign-in/microsoft/app/draft", &c, None)
        .await;
    assert_eq!(a.status, StatusCode::OK, "{}", a.raw);
    assert!(a.body["draft"].is_null() && !a.body["live"].is_null());
}

/// The app must serve the team's tenant, both ways round.
#[tokio::test]
async fn a_single_tenant_app_must_be_for_the_teams_tenant() {
    let w = world().await;
    let c = w.owner();
    w.tenant(false);
    let a = w.test(&c, OTHER_TID, CLIENT, Some(SECRET)).await;
    assert_eq!(a.body["code"], "tenant_mismatch", "{}", a.raw);
    w.test(&c, TID, CLIENT, Some(SECRET)).await;
    w.mark_tested("USER#o", now());
    assert_eq!(w.save(&c).await.status, StatusCode::OK);
    let a = w
        .call(
            "PUT",
            "/api/sign-in/microsoft",
            &c,
            Some(json!({ "tenant_id": OTHER_TID, "domains": ["example.com"] })),
        )
        .await;
    assert_eq!(a.body["code"], "tenant_mismatch", "{}", a.raw);
}

/// While the team requires single sign-on with Microsoft the app can't be
/// removed, and a new one needs the owner's tenant session.
#[tokio::test]
async fn the_app_is_locked_while_microsoft_is_required() {
    let w = world().await;
    let c = w.owner();
    w.tenant(true);
    w.test(&c, TID, CLIENT, Some(SECRET)).await;
    w.mark_tested("USER#o", now());
    assert_eq!(w.save(&c).await.status, StatusCode::OK);
    w.f.store.put(
        "settings",
        &[
            ("pk", json!(TEAM)),
            ("sk", json!(super::super::sign_in::TEAM_RULE_SK)),
            ("require_sso", json!("microsoft")),
            ("require_sso_since", json!(1_000)),
        ],
    );
    w.f.store.put(
        "users",
        &[
            ("pk", json!(TEAM)),
            ("sk", json!("USER#o")),
            ("email", json!("o@example.com")),
            ("role", json!("owner")),
            ("status", json!("active")),
            ("ms_tid", json!(TID)),
            ("ms_oid", json!("oid-o")),
        ],
    );
    let ms = w.cookie(
        "USER#o",
        "o@example.com",
        "owner",
        &SignInProof::new(false, "microsoft").with_entra(Some(entra_sso::entra_id(TID, "oid-o"))),
    );
    let a = w
        .call("DELETE", "/api/sign-in/microsoft/app", &ms, None)
        .await;
    assert_eq!(a.body["code"], "sso_required_on", "{}", a.raw);
    assert!(w.f.store.get("settings", TEAM, APP_SK).is_some());
    // Rotating from the tenant session, tested as the same account.
    w.test(&ms, TID, CLIENT, Some(NEW_SECRET)).await;
    w.mark_tested("USER#o", now());
    let a = w.save(&ms).await;
    assert_eq!(a.status, StatusCode::OK, "{}", a.raw);
}

/// A passed test is recorded only on exactly the draft tested, only for a
/// token from its tenant with an email Microsoft vouches for.
#[tokio::test]
async fn a_test_is_recorded_only_for_the_draft_and_tenant_it_tested() {
    let w = world().await;
    let c = w.owner();
    w.test(&c, TID, CLIENT, Some(SECRET)).await;
    let draft = load(&w.state, TEAM, APP_DRAFT_SK).await.unwrap().unwrap();
    assert_eq!(
        record_test(&w.state, &draft, &token(OTHER_TID, json!({})), "USER#o").await,
        Err("other_tenant")
    );
    assert_eq!(
        record_test(
            &w.state,
            &draft,
            &token(TID, json!({ "xms_edov": false })),
            "USER#o"
        )
        .await,
        Err("no_verified_email")
    );
    assert_eq!(
        record_test(&w.state, &draft, &token(TID, json!({})), "USER#o")
            .await
            .as_deref(),
        Ok("o@example.com")
    );
    let row = load(&w.state, TEAM, APP_DRAFT_SK).await.unwrap().unwrap();
    assert_eq!(row.tested_by.as_deref(), Some("USER#o"));
    assert_eq!(row.tested_tid.as_deref(), Some(TID));
    // A draft saved since (a new secret) needs its own test.
    w.test(&c, TID, CLIENT, Some(NEW_SECRET)).await;
    assert_eq!(
        record_test(&w.state, &draft, &token(TID, json!({})), "USER#o").await,
        Err("changed")
    );
}

/// The Test sign-in link works only in the browser of the member who asked,
/// and goes to the draft's tenant with the draft's client, asking for the
/// password again.
#[tokio::test]
async fn the_test_link_goes_to_the_drafts_tenant_and_only_for_its_maker() {
    let w = world().await;
    let c = w.owner();
    let a = w.test(&c, TID, CLIENT, Some(SECRET)).await;
    let url = a.body["test_url"].as_str().unwrap();
    let path = format!("/auth/{}", url.split_once("/auth/").unwrap().1);
    let a = w.call("GET", &path, "", None).await;
    assert!(
        a.location
            .ends_with("?microsoft_app_test=failed&reason=not_yours#app"),
        "{}",
        a.location
    );
    let a = w.call("GET", &path, &c, None).await;
    assert_eq!(a.status, StatusCode::SEE_OTHER, "{}", a.raw);
    assert!(
        a.location.starts_with(&format!(
            "https://login.microsoftonline.com/{TID}/oauth2/v2.0/authorize?"
        )),
        "{}",
        a.location
    );
    assert!(a.location.contains(&format!("client_id={CLIENT}")));
    assert!(a.location.contains("prompt=login"));
    let flow_cookie = a
        .raw
        .lines()
        .find_map(|l| l.strip_prefix("set-cookie: __Host-oauth_flow_ms="))
        .unwrap();
    let flow = oidc::read_flow(
        P,
        &format!(
            "__Host-oauth_flow_ms={}",
            flow_cookie.split(';').next().unwrap()
        ),
        &w.state.secrets.jwt_secret,
    )
    .unwrap();
    assert!(flow.app && flow.test);
    assert_eq!((flow.team.as_str(), flow.by.as_str()), (TEAM, "USER#o"));
}

#[test]
fn an_app_test_counts_for_the_tenant_only_at_that_tenant_and_its_domains() {
    let setup = entra_sso::EntraSetup {
        team_id: TEAM.into(),
        tid: TID.into(),
        domains: vec!["example.com".into()],
        ..Default::default()
    };
    assert!(tenant_counts_for(&setup, TID, "o@example.com", false));
    assert!(!tenant_counts_for(
        &setup,
        OTHER_TID,
        "o@example.com",
        false
    ));
    assert!(!tenant_counts_for(
        &setup,
        ORGANIZATIONS,
        "o@example.com",
        true
    ));
    // Hosted: only an email at one of the tenant's domains.
    assert!(!tenant_counts_for(
        &setup,
        TID,
        "o@elsewhere.example",
        false
    ));
    assert!(tenant_counts_for(&setup, TID, "o@elsewhere.example", true));
}

/// The page's one tenant field: a new tenant typed with the app moves the
/// team's tenant too (the owner's alone, off and untested, links dropped),
/// and one passed Test sign-in at that tenant tests both.
#[tokio::test]
async fn one_tenant_field_writes_both_and_one_test_covers_both() {
    let w = world().await;
    let c = w.owner();
    w.tenant(false);
    // Without asking to move it, a different tenant is still refused.
    let a = w.test(&c, OTHER_TID, CLIENT, Some(SECRET)).await;
    assert_eq!(a.body["code"], "tenant_mismatch", "{}", a.raw);
    // An admin can't move the tenant.
    w.member("USER#adm", "adm@example.com", "admin");
    let adm = w.cookie(
        "USER#adm",
        "adm@example.com",
        "admin",
        &SignInProof::new(true, "password"),
    );
    let body = json!({ "tenant": OTHER_TID, "client_id": CLIENT, "client_secret": SECRET, "with_tenant": true });
    let a = w
        .call(
            "POST",
            "/api/sign-in/microsoft/app/test",
            &adm,
            Some(body.clone()),
        )
        .await;
    assert_eq!(a.status, StatusCode::FORBIDDEN, "{}", a.raw);
    let a = w
        .call("POST", "/api/sign-in/microsoft/app/test", &c, Some(body))
        .await;
    assert_eq!(a.status, StatusCode::OK, "{}", a.raw);
    let setup = entra_sso::load(&w.state, TEAM).await.unwrap().unwrap();
    assert_eq!(setup.tid, OTHER_TID);
    assert!(!setup.enabled && setup.tested_at.is_none());
    assert_eq!(setup.domains, vec!["example.com".to_string()]);
    // The app's passed test at that tenant tests the team's tenant too.
    let draft = load(&w.state, TEAM, APP_DRAFT_SK).await.unwrap().unwrap();
    let claims = token(OTHER_TID, json!({ "email": "o@example.com" }));
    assert!(record_test(&w.state, &draft, &claims, "USER#o")
        .await
        .is_ok());
    assert!(tenant_tested_too(&w.state, &draft, &claims, "USER#o", "o@example.com").await);
    let setup = entra_sso::load(&w.state, TEAM).await.unwrap().unwrap();
    assert_eq!(setup.tested_by.as_deref(), Some("USER#o"));
    assert_eq!(setup.tested_oid.as_deref(), Some("oid-o"));
    let audit = w.audit().join("\n");
    assert!(
        audit.contains(&format!("Microsoft Entra tenant saved: {OTHER_TID}")),
        "{audit}"
    );
}
