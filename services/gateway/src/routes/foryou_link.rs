//! Linking a person's Jira account to their CoderHelm user, by them only.
//!
//! - `POST /api/foryou/link/jira` ([`make_code`]): the signed-in person gets
//!   a one-time code, signed for their team (`common::foryou::issue_code`),
//!   good for fifteen minutes.
//! - `POST /webhooks/jira-link` ([`forge_link`]): the Jira app's "Link my
//!   CoderHelm account" action sends the code with the account id Forge
//!   gives for the person who opened it, proven by the site's Forge secret.
//!   The code is used up in the same write that reads it.
//! - `DELETE /api/foryou/link/jira` ([`unlink`]): the person removes the
//!   link; both rows go.
//! - `POST /api/foryou/link/jira/not-me` ([`not_me`]): "No" to the "Is this
//!   you?" suggestion.
//!
//! The link is kept twice under the team's partition: `FORYOU#JIRA#<user>`
//! holds the account id, and the account's own `JIRAUSER#<accountId>` row
//! holds `linked_user`. An account is linked to one person at a time. An
//! email never makes a link: it can only make the suggestion.

use std::sync::Arc;

use aws_sdk_dynamodb::types::AttributeValue;
use axum::extract::rejection::JsonRejection;
use axum::{extract::State, http::StatusCode, Extension, Json};
use common::foryou;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tracing::{info, warn};

use crate::models::Claims;
use crate::AppState;

fn s(v: &str) -> AttributeValue {
    AttributeValue::S(v.to_string())
}

fn get_s(item: &std::collections::HashMap<String, AttributeValue>, k: &str) -> String {
    item.get(k)
        .and_then(|v| v.as_s().ok())
        .cloned()
        .unwrap_or_default()
}

/// The user part of the session's id (`USER#abc` is `abc`).
pub fn user_of(claims: &Claims) -> String {
    claims
        .sub
        .strip_prefix("USER#")
        .unwrap_or(&claims.sub)
        .to_string()
}

fn now() -> i64 {
    chrono::Utc::now().timestamp()
}

/// The Jira account this user linked themselves, if any.
pub async fn linked_jira(state: &AppState, team: &str, user: &str) -> Option<String> {
    let user = user.strip_prefix("USER#").unwrap_or(user);
    let item = state
        .dynamo
        .get_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", s(team))
        .key("sk", s(&foryou::jira_link_sk(user)))
        .consistent_read(true)
        .send()
        .await
        .ok()?
        .item?;
    Some(get_s(&item, "account_id")).filter(|a| foryou::valid_account_id(a))
}

/// POST /api/foryou/link/jira — a one-time code for the Jira app's "Link my
/// CoderHelm account" action.
pub async fn make_code(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
) -> Result<Json<Value>, StatusCode> {
    let user = user_of(&claims);
    let random: [u8; 5] = rand::random();
    let (code, sk) =
        foryou::issue_code(state.secrets.jwt_secret.as_bytes(), &claims.team_id, random);
    let expires = now() + foryou::CODE_TTL_SECS;
    state
        .dynamo
        .put_item()
        .table_name(&state.config.settings_table_name)
        .item("pk", s(&claims.team_id))
        .item("sk", s(&sk))
        .item("user", s(&user))
        .item("expires_at", AttributeValue::N(expires.to_string()))
        // The table's TTL removes it a while after; the expiry above is
        // what counts.
        .item("ttl", AttributeValue::N((expires + 3600).to_string()))
        .send()
        .await
        .map_err(|e| {
            warn!(error = %e, "For you: link code not stored");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;
    Ok(Json(json!({
        "code": code,
        "expires_at": common::pr_view::rfc3339(expires),
        "steps": [
            "Open any issue in Jira.",
            "Open the issue's \u{2022}\u{2022}\u{2022} menu and choose Link my CoderHelm account.",
            "Paste this code and choose Link my account.",
        ],
    })))
}

/// DELETE /api/foryou/link/jira — the person removes their Jira link.
pub async fn unlink(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
) -> Result<Json<Value>, StatusCode> {
    let user = user_of(&claims);
    let account = linked_jira(&state, &claims.team_id, &user).await;
    let table = &state.config.settings_table_name;
    state
        .dynamo
        .delete_item()
        .table_name(table)
        .key("pk", s(&claims.team_id))
        .key("sk", s(&foryou::jira_link_sk(&user)))
        .send()
        .await
        .map_err(|e| {
            warn!(error = %e, "For you: unlink failed");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;
    if let Some(a) = &account {
        release_account(&state, &claims.team_id, a, &user).await;
    }
    info!(team_id = %claims.team_id, "For you: a person unlinked their Jira account");
    Ok(Json(json!({ "unlinked": account.is_some() })))
}

/// Takes `linked_user` off an account's row, only when it is this user's.
async fn release_account(state: &AppState, team: &str, account: &str, user: &str) {
    let r = state
        .dynamo
        .update_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", s(team))
        .key("sk", s(&common::requester::jira_user_sk(account)))
        .update_expression("REMOVE #l, linked_at")
        .condition_expression("#l = :u")
        .expression_attribute_names("#l", foryou::FIELD_LINKED_USER)
        .expression_attribute_values(":u", s(user))
        .send()
        .await;
    if let Err(e) = r {
        if !e
            .as_service_error()
            .is_some_and(|x| x.is_conditional_check_failed_exception())
        {
            warn!(error = %e, "For you: account row not released");
        }
    }
}

/// POST /api/foryou/link/jira/not-me — "No" to "Is this you?".
pub async fn not_me(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Json(body): Json<Value>,
) -> Result<Json<Value>, StatusCode> {
    let account = body["account_id"].as_str().unwrap_or("").trim().to_string();
    if !foryou::valid_account_id(&account) {
        return Err(StatusCode::BAD_REQUEST);
    }
    super::foryou::update_prefs(&state, &claims, |p| {
        p.identity_no.insert(account.clone());
        Ok(())
    })
    .await?;
    Ok(Json(json!({ "ok": true })))
}

/// The largest link request taken. The real one is a few hundred bytes.
pub const MAX_LINK_BODY: usize = 2048;

/// The team's proof, as the Jira app sends it (`linkBody` in
/// `coderhelm-jira/src/link.js`). Nothing else is accepted.
#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct LinkProof {
    pub(crate) team_id: String,
    pub(crate) forge_secret: String,
    #[serde(default)]
    pub(crate) app_version: Option<String>,
    #[serde(default)]
    pub(crate) app_id: Option<String>,
}

/// A link request: plain strings only, every field known, nothing dynamic.
#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct LinkRequest {
    pub(crate) coderhelm: LinkProof,
    #[serde(default)]
    pub(crate) account_id: String,
    #[serde(default)]
    pub(crate) code: String,
}

impl LinkRequest {
    /// The request as the install receives it relayed: read field by field
    /// from the event the relay checked, unknown fields dropped.
    pub(crate) fn from_relayed(v: &Value, team: &str) -> LinkRequest {
        let s = |p: &str| {
            v.pointer(p)
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string()
        };
        let o = |p: &str| v.pointer(p).and_then(Value::as_str).map(str::to_string);
        LinkRequest {
            coderhelm: LinkProof {
                team_id: team.to_string(),
                forge_secret: s("/coderhelm/forge_secret"),
                app_version: o("/coderhelm/app_version"),
                app_id: o("/coderhelm/app_id"),
            },
            account_id: s("/account_id"),
            code: s("/code"),
        }
    }
}

/// What the Jira app sent, checked: the team, its proof, the account and
/// the code. The body was read by axum into [`LinkRequest`] (no field it
/// doesn't know, at most [`MAX_LINK_BODY`] bytes); each string is bounded
/// here before anything is read.
fn read_link(req: &LinkRequest) -> Result<(String, String, String, String), StatusCode> {
    let short = |v: &Option<String>| v.as_deref().is_none_or(|x| x.len() <= 128);
    if !short(&req.coderhelm.app_version) || !short(&req.coderhelm.app_id) {
        return Err(StatusCode::BAD_REQUEST);
    }
    let team = req.coderhelm.team_id.trim();
    let secret = req.coderhelm.forge_secret.as_str();
    let account = req.account_id.trim();
    let code = req.code.trim();
    if team.is_empty() || secret.is_empty() {
        return Err(StatusCode::UNAUTHORIZED);
    }
    if team.len() > 128 || secret.len() > 256 {
        return Err(StatusCode::BAD_REQUEST);
    }
    if !foryou::valid_account_id(account) || code.is_empty() || code.len() > 40 {
        return Err(StatusCode::BAD_REQUEST);
    }
    let team = if team.starts_with("TEAM#") {
        team.to_string()
    } else {
        format!("TEAM#{team}")
    };
    Ok((
        team,
        secret.to_string(),
        account.to_string(),
        code.to_string(),
    ))
}

fn answer(code: StatusCode, message: &str) -> (StatusCode, Json<Value>) {
    (code, Json(json!({ "message": message })))
}

/// POST /webhooks/jira-link — the Jira app's "Link my CoderHelm account".
///
/// The team is proven by its own Forge secret (as every Forge event is);
/// the person by the account id Forge gives for whoever opened the action;
/// the dashboard user by the one-time code they made, signed for this team
/// and used up here.
pub async fn forge_link(
    State(state): State<Arc<AppState>>,
    body: Result<Json<LinkRequest>, JsonRejection>,
) -> (StatusCode, Json<Value>) {
    let Ok(Json(body)) = body else {
        return answer(StatusCode::BAD_REQUEST, "That request couldn't be read.");
    };
    let (team, secret, account, code) = match read_link(&body) {
        Ok(x) => x,
        Err(c) => return answer(c, "That request is missing what CoderHelm needs."),
    };
    // A Forge app set up with a self-hosted install's id: the install holds
    // the code and the people, and checks the Forge secret itself.
    let bare = team.trim_start_matches("TEAM#");
    if common::hybrid::sign::is_install_id(bare) {
        let raw = serde_json::to_vec(&body).unwrap_or_default();
        let (c, m) = super::hybrid::relay_now(&state, bare, "link", &raw).await;
        return answer(c, &relayed_words(c, &m));
    }
    let config = state
        .dynamo
        .get_item()
        .table_name(&state.config.jira_config_table_name)
        .key("pk", s(&team))
        .key("sk", s("JIRA#config"))
        .send()
        .await
        .ok()
        .and_then(|r| r.item);
    let stored = config
        .as_ref()
        .map(|c| get_s(c, "forge_secret"))
        .unwrap_or_default();
    if !super::jira_webhook::forge_secret_matches(&stored, &secret) {
        warn!(team_id = %team, "Jira link: invalid or missing forge_secret");
        return answer(StatusCode::FORBIDDEN, "");
    }
    // A hosted team's site linked to a self-hosted install: the code was
    // made there, so the install checks it and keeps the link. The secret
    // stays here.
    if let Some(install) = super::hybrid_jira::standing_route(&state, &team).await {
        let fwd =
            super::hybrid_jira::without_secret(&serde_json::to_vec(&body).unwrap_or_default());
        let (c, m) = super::hybrid::relay_now(&state, &install, "site_link", &fwd).await;
        return answer(c, &relayed_words(c, &m));
    }
    let (c, m) = link_with_code(&state, &team, &account, &code).await;
    answer(c, &m)
}

/// The words for an install's answer to a relayed link.
fn relayed_words(c: StatusCode, words: &str) -> String {
    if c.is_success() {
        "Linked. Your sprint now shows on your CoderHelm's For you page.".into()
    } else if words.trim().is_empty() {
        "Your self-hosted CoderHelm didn't take the link. Try again in a minute.".into()
    } else {
        words.trim().to_string()
    }
}

/// Links the account to the dashboard user the code was made for, on this
/// deployment: the code's signature for the team, then the code used up,
/// then both rows. Hosted calls it for its own teams; a self-hosted install
/// for the links CoderHelm relays to it.
pub(crate) async fn link_with_code(
    state: &AppState,
    team: &str,
    account: &str,
    code: &str,
) -> (StatusCode, String) {
    let answer = |c: StatusCode, m: &str| (c, m.to_string());
    let team = team.to_string();
    let account = account.to_string();
    let code = code.to_string();
    // The signature first: a guessed code, or another team's, costs no read.
    if !foryou::verify_code(state.secrets.jwt_secret.as_bytes(), &team, &code) {
        return answer(
            StatusCode::BAD_REQUEST,
            "That isn't a CoderHelm code for this team. Copy it again from the For you page.",
        );
    }
    // Used up in the read: a second use finds nothing.
    let taken = state
        .dynamo
        .delete_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", s(&team))
        .key("sk", s(&foryou::code_sk(&team, &code)))
        .condition_expression("attribute_exists(sk) AND expires_at > :now")
        .expression_attribute_values(
            ":now",
            aws_sdk_dynamodb::types::AttributeValue::N(now().to_string()),
        )
        .return_values(aws_sdk_dynamodb::types::ReturnValue::AllOld)
        .send()
        .await;
    let row = match taken {
        Ok(o) => o.attributes.unwrap_or_default(),
        Err(e) => {
            if e.as_service_error()
                .is_some_and(|x| x.is_conditional_check_failed_exception())
            {
                return answer(
                    StatusCode::GONE,
                    "That code has expired or was already used. Make a new one on the For you page.",
                );
            }
            warn!(error = %e, "Jira link: code not read");
            return answer(StatusCode::INTERNAL_SERVER_ERROR, "");
        }
    };
    let expires: i64 = row
        .get("expires_at")
        .and_then(|v| v.as_n().ok())
        .and_then(|n| n.parse().ok())
        .unwrap_or(0);
    let user = get_s(&row, "user");
    if user.is_empty() || expires <= now() {
        return answer(
            StatusCode::GONE,
            "That code has expired or was already used. Make a new one on the For you page.",
        );
    }
    match link(state, &team, &user, &account).await {
        Ok(()) => {
            info!(team_id = %team, "For you: a person linked their Jira account");
            let name = user_name(state, &team, &user).await;
            answer(
                StatusCode::OK,
                &match name {
                    Some(n) => format!("Linked to {n} in CoderHelm. Your sprint now shows on the For you page."),
                    None => "Linked. Your sprint now shows on CoderHelm's For you page.".into(),
                },
            )
        }
        Err(LinkError::Taken) => answer(
            StatusCode::CONFLICT,
            "This Jira account is already linked to another CoderHelm user. They unlink it on their For you page first.",
        ),
        Err(LinkError::Store) => answer(StatusCode::INTERNAL_SERVER_ERROR, ""),
    }
}

#[derive(Debug)]
enum LinkError {
    Taken,
    Store,
}

/// Writes both rows. The account row first, claimed only when it is
/// nobody's or already this user's; then the user's row (a link to another
/// account is replaced and that account released).
async fn link(state: &AppState, team: &str, user: &str, account: &str) -> Result<(), LinkError> {
    let at = chrono::Utc::now().to_rfc3339();
    let claimed = state
        .dynamo
        .update_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", s(team))
        .key("sk", s(&common::requester::jira_user_sk(account)))
        .update_expression("SET #l = :u, linked_at = :t")
        .condition_expression("attribute_not_exists(#l) OR #l = :u")
        .expression_attribute_names("#l", foryou::FIELD_LINKED_USER)
        .expression_attribute_values(":u", s(user))
        .expression_attribute_values(":t", s(&at))
        .send()
        .await;
    if let Err(e) = claimed {
        if e.as_service_error()
            .is_some_and(|x| x.is_conditional_check_failed_exception())
        {
            return Err(LinkError::Taken);
        }
        warn!(error = %e, "Jira link: account row not written");
        return Err(LinkError::Store);
    }
    let before = linked_jira(state, team, user).await;
    state
        .dynamo
        .put_item()
        .table_name(&state.config.settings_table_name)
        .item("pk", s(team))
        .item("sk", s(&foryou::jira_link_sk(user)))
        .item("account_id", s(account))
        .item("linked_at", s(&at))
        .send()
        .await
        .map_err(|e| {
            warn!(error = %e, "Jira link: user row not written");
            LinkError::Store
        })?;
    if let Some(old) = before.filter(|o| o != account) {
        release_account(state, team, &old, user).await;
    }
    Ok(())
}

async fn user_name(state: &AppState, team: &str, user: &str) -> Option<String> {
    state
        .dynamo
        .get_item()
        .table_name(&state.config.users_table_name)
        .key("pk", s(team))
        .key("sk", s(&format!("USER#{user}")))
        .send()
        .await
        .ok()?
        .item
        .map(|i| get_s(&i, "name"))
        .filter(|n| !n.trim().is_empty())
}

/// The team's Jira users CoderHelm has seen, for the "Is this you?"
/// suggestion only (bounded read).
pub async fn seen_jira_users(state: &AppState, team: &str) -> Vec<foryou::SeenJiraUser> {
    let prefix = common::requester::JIRA_USER_PREFIX;
    let mut out = Vec::new();
    let mut start = None;
    for _ in 0..5 {
        let Ok(r) = state
            .dynamo
            .query()
            .table_name(&state.config.settings_table_name)
            .key_condition_expression("pk = :p AND begins_with(sk, :s)")
            .expression_attribute_values(":p", s(team))
            .expression_attribute_values(":s", s(prefix))
            .set_exclusive_start_key(start.take())
            .send()
            .await
        else {
            break;
        };
        for i in r.items() {
            if get_s(i, "pk") != team {
                continue;
            }
            out.push(foryou::SeenJiraUser {
                account_id: get_s(i, "sk").trim_start_matches(prefix).to_string(),
                name: get_s(i, "name"),
                email: get_s(i, "email"),
                linked: !get_s(i, foryou::FIELD_LINKED_USER).is_empty(),
                seen_on: i
                    .get("seen_on")
                    .and_then(|v| v.as_ss().ok())
                    .cloned()
                    .unwrap_or_default(),
            });
        }
        match r.last_evaluated_key() {
            Some(k) if !k.is_empty() => start = Some(k.clone()),
            _ => break,
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn req(v: Value) -> Result<LinkRequest, serde_json::Error> {
        serde_json::from_value(v)
    }

    #[test]
    fn a_link_request_needs_the_team_its_proof_an_account_and_a_code() {
        let ok = req(json!({"coderhelm": {"team_id": "acme1", "forge_secret": "x", "app_version": "7.1.0"}, "account_id": "557058:a1b2c3d4", "code": "ABCD-EFGH-JKMN-PQRS"})).unwrap();
        let (team, _, account, _) = read_link(&ok).unwrap();
        assert_eq!(team, "TEAM#acme1");
        assert_eq!(account, "557058:a1b2c3d4");
        let no_secret = req(json!({"coderhelm": {"team_id": "acme1", "forge_secret": ""}, "account_id": "557058:a1b2c3d4", "code": "x"})).unwrap();
        assert_eq!(read_link(&no_secret).unwrap_err(), StatusCode::UNAUTHORIZED);
        let bad_id = req(json!({"coderhelm": {"team_id": "acme1", "forge_secret": "x"}, "account_id": "x\" OR 1=1", "code": "c"})).unwrap();
        assert_eq!(read_link(&bad_id).unwrap_err(), StatusCode::BAD_REQUEST);
        let no_code = req(json!({"coderhelm": {"team_id": "acme1", "forge_secret": "x"}, "account_id": "557058:a1b2c3d4"})).unwrap();
        assert_eq!(read_link(&no_code).unwrap_err(), StatusCode::BAD_REQUEST);
    }

    #[test]
    fn a_link_request_is_plain_and_has_no_field_it_doesnt_know() {
        assert!(req(json!({"coderhelm": {"team_id": "acme1", "forge_secret": "x"}, "account_id": "557058:a1b2c3d4", "code": "c", "user": "u_other"})).is_err());
        assert!(req(json!({"coderhelm": {"team_id": {"$ne": ""}, "forge_secret": "x"}, "account_id": "557058:a1b2c3d4", "code": "c"})).is_err());
        let long_version = req(json!({"coderhelm": {"team_id": "acme1", "forge_secret": "x", "app_version": "9".repeat(200)}, "account_id": "557058:a1b2c3d4", "code": "c"})).unwrap();
        assert_eq!(
            read_link(&long_version).unwrap_err(),
            StatusCode::BAD_REQUEST
        );
    }
}
