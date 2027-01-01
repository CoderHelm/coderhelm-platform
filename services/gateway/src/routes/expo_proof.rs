//! A repository's UI proof on a simulator (Settings, Repositories): the Expo
//! project it opens updates of, when it runs, and the Expo access token and
//! test account it uses. See `common::ui_proof::expo` for the rules (the
//! secrets sealed together, never returned).
//!
//! [`on_pull_request`] is the webhook's side: the label being added to a pull
//! request, or a push to one a person opened that carries it, queues its
//! proof at once.

use std::collections::HashMap;
use std::sync::Arc;

use aws_sdk_dynamodb::types::AttributeValue;
use axum::{
    extract::{Path, State},
    http::StatusCode,
    Extension, Json,
};
use common::messages::{ExpoProofMessage, PersonPr, WorkerMessage};
use common::ui_proof::expo::{self, ExpoProof, Secrets};
use serde_json::{json, Value};
use tracing::{error, warn};

use crate::models::Claims;
use crate::AppState;

type Fail = (StatusCode, Json<Value>);
type Reply = Result<Json<Value>, Fail>;
type Item = HashMap<String, AttributeValue>;

fn fail(status: StatusCode, message: &str) -> Fail {
    (
        status,
        Json(json!({ "error": message, "code": crate::openapi::default_code(status) })),
    )
}

fn internal(context: &str, e: String) -> Fail {
    error!(error = %e, "{context}");
    fail(
        StatusCode::INTERNAL_SERVER_ERROR,
        "Something went wrong on our side. Try again.",
    )
}

fn admin(claims: &Claims) -> Result<(), Fail> {
    claims.require_role(3).map_err(|_| {
        fail(
            StatusCode::FORBIDDEN,
            "Only admins can change a repository's simulator proof.",
        )
    })
}

/// What the request asks to keep, checked. A secret left out, or empty,
/// keeps the one saved; `null` removes the test account's.
pub fn read_body(
    repo: &str,
    body: &Value,
    saved: &Secrets,
) -> Result<(ExpoProof, Secrets), String> {
    let mut fields = body.clone();
    let Some(o) = fields.as_object_mut() else {
        return Err("Send the settings as an object.".into());
    };
    for k in ["token", "email", "password"] {
        o.remove(k);
    }
    if let Some(w) = o.get("when") {
        if w.as_str().and_then(expo::When::parse).is_none() {
            return Err("Pick when it runs: off, label or always.".into());
        }
    }
    o.insert("repo".into(), json!(repo));
    let e: ExpoProof = serde_json::from_value(fields)
        .map_err(|e| format!("The settings couldn't be read: {e}."))?;
    e.validate()?;
    let pick = |k: &str, old: &str| match &body[k] {
        Value::String(s) if !s.trim().is_empty() => s.trim().to_string(),
        Value::Null if body.get(k).is_some() => String::new(),
        _ => old.to_string(),
    };
    let s = Secrets {
        token: pick("token", &saved.token),
        email: pick("email", &saved.email),
        password: pick("password", &saved.password),
    };
    s.check(&e)?;
    Ok((e, s))
}

async fn read_item(state: &AppState, team_id: &str, repo: &str) -> Result<Option<Item>, Fail> {
    state
        .dynamo
        .get_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", AttributeValue::S(team_id.to_string()))
        .key("sk", AttributeValue::S(expo::sk(repo)))
        .send()
        .await
        .map(|r| r.item)
        .map_err(|e| internal("Failed to read the simulator proof", e.to_string()))
}

/// The label that asks for a simulator's proof, when the repository's proofs
/// run on one.
pub(super) async fn label_of(
    state: &AppState,
    team_id: &str,
    repo: &str,
) -> Result<Option<String>, Fail> {
    let item = read_item(state, team_id, repo).await?;
    Ok(item
        .and_then(|i| ExpoProof::from_item(&i))
        .filter(|e| e.when != expo::When::Off)
        .map(|e| e.label.trim().to_string()))
}

async fn secrets_of(
    state: &AppState,
    team_id: &str,
    repo: &str,
    item: &Item,
) -> Result<Secrets, Fail> {
    let Some(sealed) = item.get(expo::SECRET_ATTR).and_then(|v| v.as_s().ok()) else {
        return Ok(Secrets::default());
    };
    let cipher = super::alerts::cipher(state);
    expo::open(&cipher, team_id, repo, sealed)
        .await
        .map_err(|e| internal("Failed to open the simulator proof's secrets", e))
}

/// GET /api/repos/:owner/:name/expo-proof
pub async fn get(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path((owner, name)): Path<(String, String)>,
) -> Reply {
    admin(&claims)?;
    let repo = super::preview_access::repo_of(&owner, &name)?;
    let Some(item) = read_item(&state, &claims.team_id, &repo).await? else {
        return Ok(Json(json!({ "configured": false, "repo": repo })));
    };
    let Some(e) = ExpoProof::from_item(&item) else {
        return Ok(Json(json!({ "configured": false, "repo": repo })));
    };
    let s = secrets_of(&state, &claims.team_id, &repo, &item).await?;
    Ok(Json(e.view(&s)))
}

/// PUT /api/repos/:owner/:name/expo-proof
/// Body: `ExpoProof`'s fields, with `token`, `email` and `password`. The token
/// is required the first time; a secret left out later is kept.
pub async fn put(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path((owner, name)): Path<(String, String)>,
    Json(body): Json<Value>,
) -> Reply {
    admin(&claims)?;
    let repo = super::preview_access::repo_of(&owner, &name)?;
    let saved = match read_item(&state, &claims.team_id, &repo).await? {
        Some(item) => secrets_of(&state, &claims.team_id, &repo, &item).await?,
        None => Secrets::default(),
    };
    let (e, s) = read_body(&repo, &body, &saved).map_err(|m| fail(StatusCode::BAD_REQUEST, &m))?;
    let cipher = super::alerts::cipher(&state);
    let sealed = expo::seal(&cipher, &claims.team_id, &repo, &s)
        .await
        .map_err(|e| internal("Failed to seal the simulator proof's secrets", e))?;
    let mut item = e.item(&claims.team_id);
    item.insert(expo::SECRET_ATTR.into(), AttributeValue::S(sealed));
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
        .map_err(|e| internal("Failed to save the simulator proof", e.to_string()))?;
    Ok(Json(e.view(&s)))
}

/// DELETE /api/repos/:owner/:name/expo-proof
pub async fn delete(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path((owner, name)): Path<(String, String)>,
) -> Reply {
    admin(&claims)?;
    let repo = super::preview_access::repo_of(&owner, &name)?;
    state
        .dynamo
        .delete_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", AttributeValue::S(claims.team_id.clone()))
        .key("sk", AttributeValue::S(expo::sk(&repo)))
        .send()
        .await
        .map_err(|e| internal("Failed to remove the simulator proof", e.to_string()))?;
    Ok(Json(json!({ "configured": false, "repo": repo })))
}

/// The pull request an event is about, and the label that asks on it: the
/// one just added, or on a push any of those it carries.
fn asks(payload: &Value) -> Option<(PersonPr, Vec<String>)> {
    let (r, pr) = (&payload["repository"], &payload["pull_request"]);
    let labels = match payload["action"].as_str()? {
        "labeled" => vec![payload["label"]["name"].as_str()?.to_string()],
        "synchronize" => pr["labels"]
            .as_array()?
            .iter()
            .filter_map(|l| l["name"].as_str().map(str::to_string))
            .collect(),
        _ => return None,
    };
    let p = PersonPr {
        installation_id: 0,
        repo: format!("{}/{}", r["owner"]["login"].as_str()?, r["name"].as_str()?),
        pr: pr["number"].as_u64()?,
        head: pr["head"]["sha"].as_str()?.to_string(),
    };
    (!labels.is_empty()).then_some((p, labels))
}

/// The proof an event asks for. A run's pull request: only its label being
/// added (the watch sees its pushes). A person's: the label, or a push while
/// it carries it.
fn message(
    team_id: &str,
    run_id: String,
    person: PersonPr,
    labeled: bool,
) -> Option<ExpoProofMessage> {
    let own = run_id.is_empty();
    (labeled || own).then(|| ExpoProofMessage {
        team_id: team_id.to_string(),
        run_id,
        asked: labeled,
        waited: 0,
        missed: 0,
        person: own.then_some(person),
    })
}

/// The proof label was added to a pull request, or one that carries it was
/// pushed to: its proof is queued. Best effort: adding the label again asks
/// again.
pub(super) async fn on_pull_request(
    state: &AppState,
    payload: &Value,
    installation_id: u64,
    team_id: &str,
) {
    let Some((mut person, labels)) = asks(payload) else {
        return;
    };
    person.installation_id = installation_id;
    let wanted = match read_item(state, team_id, &person.repo).await {
        Ok(Some(item)) => {
            ExpoProof::from_item(&item).is_some_and(|e| e.wants_from_person(&labels).is_some())
        }
        _ => false,
    };
    if !wanted {
        return;
    }
    let pr = person.pr;
    let (owner, name) = person.repo.split_once('/').unwrap_or_default();
    let run_id = super::github_webhook::lookup_run_by_pr(state, team_id, owner, name, pr).await;
    let labeled = payload["action"] == "labeled";
    let Some(msg) = message(team_id, run_id, person, labeled) else {
        return;
    };
    let msg = WorkerMessage::ExpoProof(msg);
    if super::github_webhook::send_to_queue(state, &state.config.ticket_queue_url, &msg)
        .await
        .is_err()
    {
        warn!(
            pr,
            "Could not queue the simulator proof its label asked for"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn body() -> Value {
        json!({"project_id": "00000000-1111", "slug": "acme-shop",
            "build_profile": "dev-sim", "token": "expo-token-1"})
    }

    #[test]
    fn the_token_is_needed_once_and_kept_after() {
        let (e, s) = read_body("acme/shop-app", &body(), &Secrets::default()).unwrap();
        assert_eq!(
            (e.when, e.repo.as_str()),
            (expo::When::Label, "acme/shop-app")
        );
        let mut again = body();
        again.as_object_mut().unwrap().remove("token");
        again["when"] = json!("always");
        assert!(read_body("acme/shop-app", &again, &Secrets::default()).is_err());
        let (e, kept) = read_body("acme/shop-app", &again, &s).unwrap();
        assert_eq!((e.when, kept), (expo::When::Always, s));
    }

    #[test]
    fn a_body_never_names_another_repository_or_an_unknown_trigger() {
        let mut b = body();
        b["repo"] = json!("other/repo");
        let (e, _) = read_body("acme/shop-app", &b, &Secrets::default()).unwrap();
        assert_eq!(e.repo, "acme/shop-app");
        b["when"] = json!("sometimes");
        assert!(read_body("acme/shop-app", &b, &Secrets::default()).is_err());
    }

    #[test]
    fn the_test_account_is_removed_only_when_asked() {
        let saved = Secrets {
            token: "expo-token-1".into(),
            email: "tester@example.com".into(),
            password: "made-up-pass".into(),
        };
        assert!(read_body("acme/shop-app", &body(), &saved)
            .unwrap()
            .1
            .has_account());
        let mut b = body();
        b["email"] = Value::Null;
        b["password"] = Value::Null;
        assert!(!read_body("acme/shop-app", &b, &saved)
            .unwrap()
            .1
            .has_account());
    }

    #[test]
    fn a_label_or_a_push_under_it_asks_and_nothing_else_does() {
        let mut p = json!({"action": "labeled", "label": {"name": "ui-proof"},
            "repository": {"name": "shop-app", "owner": {"login": "acme"}},
            "pull_request": {"number": 7, "head": {"sha": "abc"},
                "labels": [{"name": "bug"}, {"name": "ui-proof"}]}});
        let (pr, labels) = asks(&p).unwrap();
        assert_eq!((pr.repo.as_str(), pr.pr), ("acme/shop-app", 7));
        assert_eq!(labels, ["ui-proof"]);
        p["action"] = json!("synchronize");
        assert_eq!(asks(&p).unwrap().1, ["bug", "ui-proof"]);
        p["pull_request"]["labels"] = json!([]);
        assert_eq!(asks(&p), None);
        p["action"] = json!("edited");
        assert_eq!(asks(&p), None);
    }

    #[test]
    fn a_push_asks_only_on_a_persons_pull_request() {
        let pr = || PersonPr {
            pr: 7,
            ..Default::default()
        };
        let label = message("t", "run-1".into(), pr(), true).unwrap();
        assert!(label.asked && label.person.is_none());
        assert_eq!(message("t", "run-1".into(), pr(), false), None);
        let push = message("t", String::new(), pr(), false).unwrap();
        assert!(!push.asked && push.person.is_some());
        assert!(message("t", String::new(), pr(), true).unwrap().asked);
    }
}
