//! A repository's preview access (Settings, Repositories, Preview access):
//! optional. The preview's address template, for a host that publishes it
//! nowhere CoderHelm reads, and how an automated browser gets through a
//! protected preview, with one secret the team stores. See
//! `common::preview_access` for the rules (the secret sealed, never
//! returned, sent only to the preview's own host).

use std::sync::Arc;

use aws_sdk_dynamodb::types::AttributeValue;
use axum::{
    extract::{Path, State},
    http::StatusCode,
    Extension, Json,
};
use common::preview_access::{self, Account, Kind, PreviewAccess, Proof, SignIn};
use serde_json::{json, Value};
use tracing::error;

use crate::models::Claims;
use crate::AppState;

type Reply = Result<Json<Value>, (StatusCode, Json<Value>)>;

fn fail(status: StatusCode, message: &str) -> (StatusCode, Json<Value>) {
    (
        status,
        Json(json!({ "error": message, "code": crate::openapi::default_code(status) })),
    )
}

fn internal(context: &str, e: String) -> (StatusCode, Json<Value>) {
    error!(error = %e, "{context}");
    fail(
        StatusCode::INTERNAL_SERVER_ERROR,
        "Something went wrong on our side. Try again.",
    )
}

pub(super) fn repo_of(owner: &str, name: &str) -> Result<String, (StatusCode, Json<Value>)> {
    let repo = format!("{owner}/{name}");
    let ok = repo.len() <= 200
        && !repo.contains("..")
        && repo
            .chars()
            .all(|c| c.is_alphanumeric() || c == '-' || c == '_' || c == '.' || c == '/');
    if ok {
        Ok(repo)
    } else {
        Err(fail(
            StatusCode::BAD_REQUEST,
            "That isn't a repository name.",
        ))
    }
}

fn forbidden() -> (StatusCode, Json<Value>) {
    fail(
        StatusCode::FORBIDDEN,
        "Only admins can change a repository's preview access.",
    )
}

/// What the request asks to keep, checked: the access, and the secret to
/// seal ("" keeps the one saved). `prior`: the access saved before and
/// whether a secret is saved. A setting the request leaves out keeps what is
/// saved, so a page that doesn't know it can't change it; only null, "off"
/// or false turns it off.
pub fn read_body(
    repo: &str,
    body: &Value,
    prior: Option<(&PreviewAccess, bool)>,
) -> Result<(PreviewAccess, String), String> {
    let saved = prior.map(|(a, _)| a.clone()).unwrap_or_default();
    let s = |v: &Value| v.as_str().unwrap_or("").trim().to_string();
    let kind = match (body.get("kind"), prior) {
        (None, Some(_)) => Some(saved.kind),
        (k, _) => k.and_then(|k| Kind::parse(&s(k))),
    }
    .ok_or("Pick how the preview is protected: none, a header, a query parameter or a password.")?;
    let a = PreviewAccess {
        repo: repo.to_string(),
        kind,
        address: body.get("address").map_or(saved.address, s),
        ui_proof_required: body
            .get("ui_proof_required")
            .map_or(saved.ui_proof_required, |v| v.as_bool().unwrap_or(false)),
        proof: body
            .get("ui_proof")
            .map_or(saved.proof, |v| Proof::parse(&s(v))),
        sign_in: match body.get("sign_in") {
            Some(v) => read_sign_in(v)?,
            None => saved.sign_in,
        },
    };
    a.validate()?;
    let secret = s(&body["secret"]);
    if kind == Kind::None {
        return Ok((a, String::new()));
    }
    if secret.is_empty() {
        // A saved secret is kept only for the same kind: another kind's
        // secret has another shape.
        return match prior {
            Some((p, true)) if p.kind == kind => Ok((a, String::new())),
            _ => Err("Enter the secret the preview takes.".into()),
        };
    }
    preview_access::check_secret(kind, &secret)?;
    Ok((a, secret))
}

/// The saved sign-in a request asks to keep; none when null.
fn read_sign_in(v: &Value) -> Result<Option<SignIn>, String> {
    if v.is_null() {
        return Ok(None);
    }
    let s = |k: &str| v[k].as_str().unwrap_or("").trim().to_string();
    let sign_in = SignIn {
        page: s("page"),
        user_field: s("user_field"),
        password_field: s("password_field"),
        button: s("button"),
        signed_in: s("signed_in"),
    };
    sign_in.validate()?;
    Ok(Some(sign_in))
}

/// The test account a request gives for the sign-in: `None` keeps the one
/// saved, which must be there. `people`: the team's own addresses.
fn read_account(body: &Value, saved: bool, people: &[String]) -> Result<Option<Account>, String> {
    let user = body["account"]["user"].as_str().unwrap_or("").trim();
    let password = body["account"]["password"].as_str().unwrap_or("");
    if user.is_empty() && password.is_empty() {
        return if saved {
            Ok(None)
        } else {
            Err("Enter the test account's user name and password.".into())
        };
    }
    let a = Account {
        user: user.into(),
        password: password.into(),
    };
    a.validate(people)?;
    Ok(Some(a))
}

/// The addresses of everyone on the team: none of them is a test account.
async fn team_emails(
    state: &AppState,
    team_id: &str,
) -> Result<Vec<String>, (StatusCode, Json<Value>)> {
    let mut out = Vec::new();
    let mut start = None;
    loop {
        let page = state
            .dynamo
            .query()
            .table_name(&state.config.users_table_name)
            .key_condition_expression("pk = :pk AND begins_with(sk, :p)")
            .expression_attribute_values(":pk", AttributeValue::S(team_id.into()))
            .expression_attribute_values(":p", AttributeValue::S("USER#".into()))
            .projection_expression("email")
            .set_exclusive_start_key(start)
            .send()
            .await
            .map_err(|e| internal("Failed to read the team's members", e.to_string()))?;
        out.extend(
            page.items()
                .iter()
                .filter_map(|i| i.get("email")?.as_s().ok().cloned()),
        );
        start = page.last_evaluated_key().cloned();
        if start.is_none() {
            return Ok(out);
        }
    }
}

async fn read_item(
    state: &AppState,
    team_id: &str,
    repo: &str,
) -> Result<Option<std::collections::HashMap<String, AttributeValue>>, (StatusCode, Json<Value>)> {
    state
        .dynamo
        .get_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", AttributeValue::S(team_id.to_string()))
        .key("sk", AttributeValue::S(preview_access::sk(repo)))
        .send()
        .await
        .map(|r| r.item)
        .map_err(|e| internal("Failed to read the preview access", e.to_string()))
}

fn sealed_of(item: &std::collections::HashMap<String, AttributeValue>) -> Option<String> {
    sealed_at(item, preview_access::SECRET_ATTR)
}

fn sealed_at(
    item: &std::collections::HashMap<String, AttributeValue>,
    attr: &str,
) -> Option<String> {
    item.get(attr)
        .and_then(|v| v.as_s().ok().cloned())
        .filter(|s| !s.is_empty())
}

/// Writes a person's change to the team's audit log.
pub(super) async fn audit(state: &AppState, claims: &Claims, action: &str, detail: String) {
    use common::plugins::audit::{record, ActorKind, Event};
    let kv = common::plugins::kv::Dynamo {
        client: state.dynamo.clone(),
        table: state.config.settings_table_name.clone(),
    };
    record(
        &kv,
        &claims.team_id,
        Event::new(&claims.email, ActorKind::Person, action, "ok").detail(detail),
    )
    .await;
}

/// GET /api/repos/:owner/:name/preview-access
pub async fn get(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path((owner, name)): Path<(String, String)>,
) -> Reply {
    claims.require_role(3).map_err(|_| forbidden())?;
    let repo = repo_of(&owner, &name)?;
    let item = read_item(&state, &claims.team_id, &repo).await?;
    let simulator = on_simulator(&state, &claims.team_id, &repo).await?;
    Ok(Json(with_simulator(
        match item.as_ref().and_then(PreviewAccess::from_item) {
            Some(a) => a.view(
                item.as_ref().and_then(sealed_of).is_some(),
                item.as_ref()
                    .and_then(|i| sealed_at(i, preview_access::ACCOUNT_ATTR))
                    .is_some(),
            ),
            None => json!({ "configured": false, "repo": repo }),
        },
        simulator,
    )))
}

/// Whether the repository's UI proofs run on a simulator: "required" is then
/// offered whatever its own browser setting is.
async fn on_simulator(
    state: &AppState,
    team_id: &str,
    repo: &str,
) -> Result<bool, (StatusCode, Json<Value>)> {
    Ok(super::expo_proof::label_of(state, team_id, repo)
        .await?
        .is_some())
}

fn with_simulator(mut answer: Value, simulator: bool) -> Value {
    answer["simulator"] = json!(simulator);
    answer
}

/// PUT /api/repos/:owner/:name/preview-access
/// Body: `{kind?, address?, secret?, ui_proof?, ui_proof_required?, sign_in?,
/// account?}`. What is left out keeps what is saved. The secret is required the first time for a protected kind
/// and kept when left out later; the sign-in's test account likewise.
pub async fn put(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path((owner, name)): Path<(String, String)>,
    Json(body): Json<Value>,
) -> Reply {
    claims.require_role(3).map_err(|_| forbidden())?;
    let repo = repo_of(&owner, &name)?;
    let prior = read_item(&state, &claims.team_id, &repo).await?;
    let prior_sealed = prior.as_ref().and_then(sealed_of);
    let before = prior.as_ref().and_then(PreviewAccess::from_item);
    let simulator = on_simulator(&state, &claims.team_id, &repo).await?;
    let (a, secret) = read_body(
        &repo,
        &body,
        before.as_ref().map(|a| (a, prior_sealed.is_some())),
    )
    .map_err(|m| fail(StatusCode::BAD_REQUEST, &m))?;
    let sealed = if a.kind == Kind::None {
        None
    } else if secret.is_empty() {
        prior_sealed
    } else {
        let cipher = super::alerts::cipher(&state);
        Some(
            preview_access::seal(&cipher, &claims.team_id, &repo, &secret)
                .await
                .map_err(|e| internal("Failed to seal the preview access secret", e))?,
        )
    };
    let mut account = None;
    if a.sign_in.is_some() {
        let saved = prior
            .as_ref()
            .and_then(|i| sealed_at(i, preview_access::ACCOUNT_ATTR));
        let people = team_emails(&state, &claims.team_id).await?;
        account = match read_account(&body, saved.is_some(), &people)
            .map_err(|m| fail(StatusCode::BAD_REQUEST, &m))?
        {
            None => saved,
            Some(new) => {
                let cipher = super::alerts::cipher(&state);
                Some(
                    preview_access::seal_account(&cipher, &claims.team_id, &repo, &new)
                        .await
                        .map_err(|e| internal("Failed to seal the test account", e))?,
                )
            }
        };
    }
    let mut item = a.item(&claims.team_id);
    let account_set = account.is_some();
    if let Some(s) = account {
        item.insert(preview_access::ACCOUNT_ATTR.into(), AttributeValue::S(s));
    }
    let secret_set = sealed.is_some();
    if let Some(s) = sealed {
        item.insert(preview_access::SECRET_ATTR.into(), AttributeValue::S(s));
    }
    item.insert("updated_by".into(), AttributeValue::S(claims.email.clone()));
    item.insert(
        "updated_at".into(),
        AttributeValue::S(chrono::Utc::now().to_rfc3339()),
    );
    state
        .dynamo
        .put_item()
        .table_name(&state.config.settings_table_name)
        .set_item(Some(item))
        .send()
        .await
        .map_err(|e| internal("Failed to save the preview access", e.to_string()))?;
    let before = before.unwrap_or_default();
    if before.proof != a.proof || before.ui_proof_required != a.ui_proof_required {
        audit(
            &state,
            &claims,
            "ui_proof.setting",
            format!(
                "UI proof on {repo}: {}{}",
                a.proof.as_str(),
                if a.ui_proof_required {
                    ", required"
                } else {
                    ""
                }
            ),
        )
        .await;
    }
    Ok(Json(with_simulator(
        a.view(secret_set, account_set),
        simulator,
    )))
}

/// DELETE /api/repos/:owner/:name/preview-access
pub async fn delete(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path((owner, name)): Path<(String, String)>,
) -> Reply {
    claims.require_role(3).map_err(|_| forbidden())?;
    let repo = repo_of(&owner, &name)?;
    state
        .dynamo
        .delete_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", AttributeValue::S(claims.team_id.clone()))
        .key("sk", AttributeValue::S(preview_access::sk(&repo)))
        .send()
        .await
        .map_err(|e| internal("Failed to remove the preview access", e.to_string()))?;
    Ok(Json(json!({ "configured": false, "repo": repo })))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn saved(kind: Kind) -> PreviewAccess {
        PreviewAccess {
            repo: "acme/web".into(),
            kind,
            ..Default::default()
        }
    }

    /// A page from before a setting existed can't turn it off by saving
    /// what it does know.
    #[test]
    fn what_a_request_leaves_out_keeps_what_is_saved() {
        let sign_in = SignIn {
            page: "/login".into(),
            user_field: "Email".into(),
            password_field: "Password".into(),
            button: "Sign in".into(),
            signed_in: "Your orders".into(),
        };
        let before = PreviewAccess {
            address: "https://pr-{pr}.preview.example.com".into(),
            ui_proof_required: true,
            proof: Proof::Video,
            sign_in: Some(sign_in),
            ..saved(Kind::None)
        };
        let read = |b: Value| read_body("acme/web", &b, Some((&before, false))).map(|(a, _)| a);
        assert_eq!(read(json!({})).unwrap(), before);
        let older = json!({"kind": "none", "address": "https://pr-{pr}.preview.example.com",
            "ui_proof_required": false});
        let got = read(older).unwrap();
        assert_eq!((got.proof, got.ui_proof_required), (Proof::Video, false));
        assert!(got.sign_in.is_some());
        // Said, each is removed.
        let got = read(json!({"ui_proof": "off", "sign_in": null, "address": null})).unwrap();
        assert!(!got.proof_on() && got.sign_in.is_none() && got.address.is_empty());
        assert!(got.ui_proof_required);
    }

    #[test]
    fn the_form_is_told_when_the_proofs_run_on_a_simulator() {
        let a = PreviewAccess {
            ui_proof_required: true,
            ..saved(Kind::None)
        };
        let v = with_simulator(a.view(false, false), true);
        assert_eq!(v["simulator"], true);
        assert_eq!(v["ui_proof_required"], true);
    }

    #[test]
    fn a_protected_kind_needs_its_secret_the_first_time_and_keeps_it_after() {
        let body = json!({"kind": "header", "secret": "X-Bypass: abc123"});
        let (a, secret) = read_body("acme/web", &body, None).unwrap();
        assert_eq!(a.kind, Kind::Header);
        assert_eq!(secret, "X-Bypass: abc123");
        let keep = json!({"kind": "header"});
        assert!(read_body("acme/web", &keep, None).is_err());
        assert_eq!(
            read_body("acme/web", &keep, Some((&saved(Kind::Header), true)))
                .unwrap()
                .1,
            ""
        );
        // Another kind's secret has another shape: a new one is asked for.
        let other = json!({"kind": "basic"});
        assert!(read_body("acme/web", &other, Some((&saved(Kind::Header), true))).is_err());
    }

    #[test]
    fn the_address_alone_is_enough_and_is_checked() {
        let ok = json!({"kind": "none", "address": "https://pr-{pr}.preview.example.com"});
        let (a, secret) = read_body("acme/web", &ok, None).unwrap();
        assert_eq!(a.address, "https://pr-{pr}.preview.example.com");
        assert!(secret.is_empty());
        let fixed = json!({"kind": "none", "address": "https://staging.example.com"});
        assert!(read_body("acme/web", &fixed, None).is_err());
        let bad = json!({"kind": "header", "secret": "nocolon"});
        assert!(read_body("acme/web", &bad, None).is_err());
        assert!(read_body("acme/web", &json!({"kind": "magic"}), None).is_err());
    }

    #[test]
    fn ui_proof_required_is_kept_and_is_enough_on_its_own() {
        let body = json!({"kind": "none", "ui_proof_required": true});
        let (a, _) = read_body("acme/web", &body, None).unwrap();
        assert!(
            a.ui_proof_required && !a.proof_on(),
            "required alone runs nothing"
        );
        let off = json!({"kind": "header", "secret": "X-Bypass: abc123"});
        assert!(
            !read_body("acme/web", &off, None)
                .unwrap()
                .0
                .ui_proof_required
        );
    }

    #[test]
    fn ui_proof_is_off_until_asked_for_and_its_test_account_is_never_a_persons() {
        let a = |b: Value| read_body("acme/web", &b, None);
        assert!(
            !a(json!({"kind": "none", "address": "https://pr-{pr}.preview.example.com"}))
                .unwrap()
                .0
                .proof_on()
        );
        let level = |v: &str| a(json!({"kind": "none", "ui_proof": v})).map(|x| x.0.proof);
        assert_eq!(level("screenshots"), Ok(Proof::Screenshots));
        assert_eq!(level("video"), Ok(Proof::Video));
        let sign_in = json!({"page": "/login", "user_field": "Email", "password_field": "Password",
            "button": "Sign in", "signed_in": "Your orders"});
        let (got, _) = a(json!({"kind": "none", "ui_proof": "video", "sign_in": sign_in})).unwrap();
        assert_eq!(got.sign_in.unwrap().button, "Sign in");
        assert!(
            a(json!({"kind": "none", "ui_proof": "video", "sign_in": {"page": "/login"}})).is_err()
        );
        let people = ["dana@example.com".to_string()];
        assert!(read_account(&json!({}), false, &people).is_err());
        assert_eq!(read_account(&json!({}), true, &people), Ok(None));
        let own = json!({"account": {"user": "Dana@example.com", "password": "made-up-1"}});
        assert!(read_account(&own, true, &people).is_err());
        let test = json!({"account": {"user": "ui-tests@example.com", "password": "made-up-1"}});
        assert!(read_account(&test, false, &people).unwrap().is_some());
    }

    #[test]
    fn repository_names_are_checked() {
        assert_eq!(repo_of("acme", "web").unwrap(), "acme/web");
        assert!(repo_of("acme", "..").is_err());
    }
}
