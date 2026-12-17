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
//! - `GET /api/foryou/link/jira/search` ([`search`]) and
//!   `POST /api/foryou/link/jira/pick` ([`pick`]): "Change", a search of the
//!   site's Jira users (those CoderHelm has seen) and the person's own pick.
//!
//! A link has a method (`code`, `manual`, `email`, `name`). With no link, the
//! page matches the person automatically ([`linked_or_matched`],
//! `common::foryou::auto_match`): by their sign-in email, else by a display
//! name only one Jira user has. A match is stored with its method, shown as
//! "Matched as <name> by email" with Change and Not me, and counts as linked
//! for the sprint list, which is all it opens: the Jira account's name and
//! tickets assigned to it, for the person who matched it. A wrong match is
//! corrected by the person; a pick or a code always wins over a match; "Not me"
//! is remembered so the account is never matched to that person again; one
//! account is never matched to two people (both are asked "Is this you?").
//! None of this reads or writes the team's Jira connection.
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

/// The longest the person's own record may take to read; past it the
/// session's copy of their GitHub login is used.
const RECORD_BUDGET: std::time::Duration = std::time::Duration::from_millis(1500);

/// The GitHub login a person's record holds now: `Some(None)` when it holds
/// none (not linked), `None` when there is no record to go by.
pub fn github_of_record(
    item: Option<&std::collections::HashMap<String, AttributeValue>>,
) -> Option<Option<String>> {
    let item = item?;
    let login = get_s(item, "github_login");
    let login = login.trim();
    Some((!login.is_empty()).then(|| login.to_string()))
}

/// The session's claims with the person's GitHub login as their record holds
/// it now. A session keeps the login it signed in with until it ends (a
/// refresh copies it), so a person who linked or changed their GitHub
/// account since has sessions that disagree about who they are, and pages
/// built from them disagree about which pull requests are theirs. Everything
/// For you builds for a person goes by the record, the same one a connected
/// app's request is made from, and so does a session's sliding refresh
/// (`middleware::auth`), so the session itself catches up. When the record
/// can't be read, the session's login is used.
pub async fn with_current_github(state: &AppState, claims: &Claims) -> Claims {
    if claims.support_view.is_some() || claims.api_key.is_some() {
        return claims.clone();
    }
    let read = state
        .dynamo
        .get_item()
        .table_name(&state.config.users_table_name)
        .key("pk", s(&claims.team_id))
        .key("sk", s(&claims.sub))
        .projection_expression("github_login")
        .send();
    let current = match tokio::time::timeout(RECORD_BUDGET, read).await {
        Ok(Ok(r)) => github_of_record(r.item()),
        Ok(Err(e)) => {
            warn!(error = %aws_sdk_dynamodb::error::DisplayErrorContext(&e), "The person's record wasn't read; the session's GitHub login is used");
            None
        }
        Err(_) => None,
    };
    with_github(claims, current)
}

/// Pure: `claims` with the record's GitHub login, when there is a record.
pub fn with_github(claims: &Claims, current: Option<Option<String>>) -> Claims {
    let mut out = claims.clone();
    if let Some(login) = current {
        out.github_login = login;
    }
    out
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

/// The Jira account this user is linked to, if any, by any method: enough to
/// show their sprint, never to act (see [`proven_jira`]).
pub async fn linked_jira(state: &AppState, team: &str, user: &str) -> Option<String> {
    link_of(state, team, user).await.map(|(a, _)| a)
}

/// The Jira account this user proved is theirs with the signed code or
/// Atlassian sign-in. Only this one opens actions (starting runs, the needs
/// list); a match or a pick is enough to show a sprint and nothing more.
/// Goes through [`jira_proof`], so a proof that lost its account row, or one
/// the same person made under another sign-in, is repaired on the way.
pub async fn proven_jira(state: &AppState, team: &str, user: &str) -> Option<String> {
    jira_proof(state, team, user)
        .await
        .proven()
        .map(str::to_string)
}

/// Where a person stands for acting on Jira tickets as themselves.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Proof {
    /// Proven with a code from Jira or Atlassian sign-in.
    Proven(String),
    /// Linked by a pick or a match: shows their sprint, opens no action.
    Unproven {
        account: String,
        method: foryou::LinkMethod,
    },
    /// Their proven account is now held by another person (a stale link).
    Held(String),
    /// No link at all.
    None,
}

impl Proof {
    pub fn proven(&self) -> Option<&str> {
        match self {
            Proof::Proven(a) => Some(a),
            _ => None,
        }
    }

    /// The word the dashboard reads (`jira.state` of a needs-proof answer).
    pub fn state(&self) -> &'static str {
        match self {
            Proof::Proven(_) => "proven",
            Proof::Unproven { .. } => "unproven",
            Proof::Held(_) => "held",
            Proof::None => "not_linked",
        }
    }

    pub fn account(&self) -> Option<&str> {
        match self {
            Proof::Proven(a) | Proof::Held(a) => Some(a),
            Proof::Unproven { account, .. } => Some(account),
            Proof::None => None,
        }
    }
}

/// What to do with a person's own link, given who the account's row names.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum OwnLink {
    /// The account row names this person: proven.
    Proven,
    /// The account row names nobody: claim it back for this person.
    Reclaim,
    /// The account row names someone else: the link is stale.
    Held,
}

/// Pure: a proven link row checked against its account row's holder.
pub(crate) fn check_own(user: &str, holder: &str) -> OwnLink {
    let holder = holder.trim().trim_start_matches("USER#");
    if holder.is_empty() {
        OwnLink::Reclaim
    } else if holder == user.trim_start_matches("USER#") {
        OwnLink::Proven
    } else {
        OwnLink::Held
    }
}

/// Pure: whether another CoderHelm user of the team is this same person by
/// their sign-in email: both active members, the same address exactly
/// (ignoring case), never an empty one or an invitation.
pub(crate) fn same_person(me_email: &str, other_email: &str, other_status: &str) -> bool {
    let (a, b) = (me_email.trim(), other_email.trim());
    !a.is_empty() && a.contains('@') && a.eq_ignore_ascii_case(b) && other_status != "invited"
}

/// The person's standing for acting on Jira tickets, with repairs:
///
/// - a proven link whose account row names nobody is claimed back (the row
///   was released by a write that failed half way);
/// - a proven link whose account row names another person is stale: it
///   proves nothing ([`Proof::Held`]);
/// - with no proven link, a proven link the same person made under another
///   sign-in to this team (the same email, another user id) is moved to this
///   one. The proof was made by that person, so it stays theirs.
pub async fn jira_proof(state: &AppState, team: &str, user: &str) -> Proof {
    let user = user.strip_prefix("USER#").unwrap_or(user);
    let own = link_of(state, team, user).await;
    if let Some((account, method)) = &own {
        if method.is_proof() {
            let holder = account_holder(state, team, account).await;
            return match holder.as_deref().map(|h| check_own(user, h)) {
                // Unreadable: the user row alone decides, as before.
                None | Some(OwnLink::Proven) => Proof::Proven(account.clone()),
                Some(OwnLink::Reclaim) => {
                    if reclaim(state, team, account, user, *method).await {
                        info!(team_id = %team, "Jira link: a proven link's account row was claimed back");
                        Proof::Proven(account.clone())
                    } else {
                        Proof::Held(account.clone())
                    }
                }
                Some(OwnLink::Held) => {
                    info!(team_id = %team, "Jira link: a proven link is stale, its account is another person's");
                    Proof::Held(account.clone())
                }
            };
        }
    }
    if let Some(account) = adopt_other_sign_in(state, team, user, own.as_ref()).await {
        return Proof::Proven(account);
    }
    match own {
        Some((account, method)) => Proof::Unproven { account, method },
        None => Proof::None,
    }
}

/// Who the account's row names (`Some("")` for nobody), `None` unread.
async fn account_holder(state: &AppState, team: &str, account: &str) -> Option<String> {
    let r = state
        .dynamo
        .get_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", s(team))
        .key("sk", s(&common::requester::jira_user_sk(account)))
        .consistent_read(true)
        .send()
        .await
        .ok()?;
    Some(
        r.item()
            .map(|i| get_s(i, foryou::FIELD_LINKED_USER))
            .unwrap_or_default(),
    )
}

/// Claims an account row that names nobody for this user.
async fn reclaim(
    state: &AppState,
    team: &str,
    account: &str,
    user: &str,
    method: foryou::LinkMethod,
) -> bool {
    state
        .dynamo
        .update_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", s(team))
        .key("sk", s(&common::requester::jira_user_sk(account)))
        .update_expression("SET #l = :u, linked_at = :t, link_method = :m")
        .condition_expression("attribute_not_exists(#l) OR #l = :u OR #l = :e")
        .expression_attribute_names("#l", foryou::FIELD_LINKED_USER)
        .expression_attribute_values(":u", s(user))
        .expression_attribute_values(":e", s(""))
        .expression_attribute_values(":t", s(&chrono::Utc::now().to_rfc3339()))
        .expression_attribute_values(":m", s(method.as_str()))
        .send()
        .await
        .is_ok()
}

/// Moves a proven link the same person made under another sign-in to this
/// user id. Answers the account when it moved.
async fn adopt_other_sign_in(
    state: &AppState,
    team: &str,
    user: &str,
    own: Option<&(String, foryou::LinkMethod)>,
) -> Option<String> {
    let users = &state.config.users_table_name;
    let me = state
        .dynamo
        .get_item()
        .table_name(users)
        .key("pk", s(team))
        .key("sk", s(&format!("USER#{user}")))
        .projection_expression("email")
        .send()
        .await
        .ok()?
        .item?;
    let email = get_s(&me, "email");
    if email.trim().is_empty() {
        return None;
    }
    let mut start = None;
    let mut others = Vec::new();
    for _ in 0..5 {
        let r = state
            .dynamo
            .query()
            .table_name(users)
            .key_condition_expression("pk = :p AND begins_with(sk, :u)")
            .expression_attribute_values(":p", s(team))
            .expression_attribute_values(":u", s("USER#"))
            .set_exclusive_start_key(start.take())
            .send()
            .await
            .ok()?;
        for i in r.items() {
            let id = get_s(i, "sk");
            let id = id.trim_start_matches("USER#");
            if id != user && same_person(&email, &get_s(i, "email"), &get_s(i, "status")) {
                others.push(id.to_string());
            }
        }
        match r.last_evaluated_key() {
            Some(k) if !k.is_empty() => start = Some(k.clone()),
            _ => break,
        }
    }
    for old in others {
        let Some((account, method)) = link_of(state, team, &old).await else {
            continue;
        };
        if !method.is_proof() {
            continue;
        }
        if account_holder(state, team, &account).await.as_deref() != Some(old.as_str()) {
            continue;
        }
        let at = chrono::Utc::now().to_rfc3339();
        let moved = state
            .dynamo
            .update_item()
            .table_name(&state.config.settings_table_name)
            .key("pk", s(team))
            .key("sk", s(&common::requester::jira_user_sk(&account)))
            .update_expression("SET #l = :u, linked_at = :t, link_method = :m")
            .condition_expression("#l = :old")
            .expression_attribute_names("#l", foryou::FIELD_LINKED_USER)
            .expression_attribute_values(":u", s(user))
            .expression_attribute_values(":old", s(&old))
            .expression_attribute_values(":t", s(&at))
            .expression_attribute_values(":m", s(method.as_str()))
            .send()
            .await;
        if moved.is_err() {
            continue;
        }
        let put = state
            .dynamo
            .put_item()
            .table_name(&state.config.settings_table_name)
            .item("pk", s(team))
            .item("sk", s(&foryou::jira_link_sk(user)))
            .item("account_id", s(&account))
            .item("linked_at", s(&at))
            .item("method", s(method.as_str()))
            .send()
            .await;
        if put.is_err() {
            warn!(team_id = %team, "Jira link: a moved link's user row wasn't written");
            return None;
        }
        let _ = state
            .dynamo
            .delete_item()
            .table_name(&state.config.settings_table_name)
            .key("pk", s(team))
            .key("sk", s(&foryou::jira_link_sk(&old)))
            .condition_expression("account_id = :a")
            .expression_attribute_values(":a", s(&account))
            .send()
            .await;
        if let Some((prev, _)) = own.filter(|(a, _)| a != &account) {
            release_account(state, team, prev, user).await;
        }
        info!(team_id = %team, "Jira link: a proven link moved to the same person's other sign-in");
        return Some(account);
    }
    None
}

/// The answer to a give that needs the person's proven Jira link: what the
/// dashboard shows inline, with the one action that fixes it there.
pub fn needs_proof(proof: &Proof, name: Option<&str>, atlassian: bool) -> Value {
    let name = name.map(str::trim).filter(|n| !n.is_empty());
    let error = match (proof, name) {
        (Proof::Unproven { .. }, Some(n)) => format!(
            "CoderHelm has you as {n} in Jira, but Jira hasn't confirmed it's you yet. Confirm it once and the ticket is given."
        ),
        (Proof::Unproven { .. }, None) => "Jira hasn't confirmed your account yet. Confirm it once and the ticket is given.".to_string(),
        (Proof::Held(_), _) => "Your Jira account is now linked to another CoderHelm user. Link yours again and the ticket is given.".to_string(),
        _ => "CoderHelm doesn't know which Jira account is yours yet. Link it once and the ticket is given.".to_string(),
    };
    json!({
        "error": error,
        "needs": "jira_proof",
        "jira": {
            "state": proof.state(),
            "name": name,
            "method": match proof { Proof::Unproven { method, .. } => Some(method.as_str()), _ => None },
        },
        // One click when this install has Atlassian sign-in; else the code.
        "atlassian": atlassian,
    })
}

/// [`needs_proof`] for this person, read from the store.
pub async fn needs_proof_for(state: &AppState, team: &str, proof: &Proof) -> Value {
    let name = match proof.account() {
        Some(a) => seen_jira_users(state, team)
            .await
            .into_iter()
            .find(|u| u.account_id == a)
            .map(|u| u.name),
        None => None,
    };
    let atlassian = super::atlassian_link::available(state, team).await;
    needs_proof(proof, name.as_deref(), atlassian)
}

/// The Jira account this user is linked to and how it was linked.
pub async fn link_of(
    state: &AppState,
    team: &str,
    user: &str,
) -> Option<(String, foryou::LinkMethod)> {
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
    let account = Some(get_s(&item, "account_id")).filter(|a| foryou::valid_account_id(a))?;
    Some((account, foryou::LinkMethod::parse(&get_s(&item, "method"))))
}

/// The person's link, made automatically when they have none and exactly one
/// Jira user fits. Answers the account, how it was linked, and a Jira user
/// that fits them and someone else (nobody is linked then).
pub async fn linked_or_matched(
    state: &AppState,
    claims: &Claims,
    user: &str,
) -> (Option<String>, String, Option<(String, String)>) {
    if let Some((a, m)) = link_of(state, &claims.team_id, user).await {
        return (Some(a), m.as_str().to_string(), None);
    }
    let seen = seen_jira_users(state, &claims.team_id).await;
    if seen.is_empty() {
        return (None, String::new(), None);
    }
    let (prefs, _) = super::foryou::read_prefs(state, &claims.team_id, user).await;
    let name = super::run_close::profile_name(state, claims)
        .await
        .unwrap_or_default();
    let others = other_people(state, &claims.team_id, user).await;
    let others_ref: Vec<foryou::Person<'_>> = others
        .iter()
        .map(|(e, n)| foryou::Person { email: e, name: n })
        .collect();
    let me = foryou::Person {
        email: &claims.email,
        name: &name,
    };
    match foryou::auto_match(&seen, me, &prefs.identity_no, &others_ref) {
        foryou::AutoMatch::Matched(u, method) => {
            match link(state, &claims.team_id, user, &u.account_id, method).await {
                Ok(()) => {
                    info!(team_id = %claims.team_id, method = method.as_str(), "For you: Jira account matched automatically");
                    (
                        Some(u.account_id.clone()),
                        method.as_str().to_string(),
                        None,
                    )
                }
                // Taken between the read and the claim: nobody is linked twice.
                Err(_) => (None, String::new(), None),
            }
        }
        foryou::AutoMatch::Conflict(u) => {
            info!(team_id = %claims.team_id, "For you: more than one person fits a Jira account; none linked");
            (
                None,
                String::new(),
                Some((u.account_id.clone(), u.name.clone())),
            )
        }
        foryou::AutoMatch::Nothing => (None, String::new(), None),
    }
}

/// The team's other people (email and display name), for the conflict check.
async fn other_people(state: &AppState, team: &str, me: &str) -> Vec<(String, String)> {
    let mut out = Vec::new();
    let mut start = None;
    for _ in 0..5 {
        let Ok(r) = state
            .dynamo
            .query()
            .table_name(&state.config.users_table_name)
            .key_condition_expression("pk = :p AND begins_with(sk, :u)")
            .expression_attribute_values(":p", s(team))
            .expression_attribute_values(":u", s("USER#"))
            .set_exclusive_start_key(start.take())
            .send()
            .await
        else {
            break;
        };
        for i in r.items() {
            let id = get_s(i, "sk");
            if id.trim_start_matches("USER#") == me.trim_start_matches("USER#") {
                continue;
            }
            if get_s(i, "status") == "invited" {
                continue;
            }
            out.push((get_s(i, "email"), get_s(i, "name")));
        }
        match r.last_evaluated_key() {
            Some(k) if !k.is_empty() => start = Some(k.clone()),
            _ => break,
        }
    }
    out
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
    let atlassian = super::atlassian_link::available(&state, &claims.team_id).await;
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
        // Whether "Link with Atlassian" works here (routes::atlassian_link).
        "atlassian": atlassian,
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
    super::foryou::forget(&state, &claims).await;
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
        .update_expression("REMOVE #l, linked_at, link_method")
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
    // "Not me" to a match CoderHelm made removes it, and the account is never
    // matched to this person again (identity_no). A link the person made
    // themselves (a code or a pick) is removed with Unlink.
    let user = user_of(&claims);
    let mut removed = false;
    if let Some((linked, method)) = link_of(&state, &claims.team_id, &user).await {
        if linked == account && method.is_auto() {
            state
                .dynamo
                .delete_item()
                .table_name(&state.config.settings_table_name)
                .key("pk", s(&claims.team_id))
                .key("sk", s(&foryou::jira_link_sk(&user)))
                .send()
                .await
                .map_err(|e| {
                    warn!(error = %e, "For you: match not removed");
                    StatusCode::INTERNAL_SERVER_ERROR
                })?;
            release_account(&state, &claims.team_id, &account, &user).await;
            info!(team_id = %claims.team_id, "For you: a person said Not me to an automatic Jira match");
            removed = true;
        }
    }
    // The card they answered is in the kept answers: the next read is fresh.
    super::foryou::forget(&state, &claims).await;
    Ok(Json(json!({ "ok": true, "removed": removed })))
}

/// GET /api/foryou/link/jira/search?q= : the picker. With no words (or one
/// letter) it answers the best five guesses for this person, scored and each
/// with its reason, so nobody types to find themselves. With words it
/// narrows: the site's Jira users CoderHelm has seen whose name contains the
/// words or whose email is exactly the words (no partial probing of
/// addresses), at most [`SEARCH_MAX`], the best guesses first. Each shows its
/// email only as its first letter and domain, never another person's full
/// address. An account linked to another person is never listed; neither is
/// one this person said "Not me" to. Takes the person's words and nothing
/// about who is asking: the session decides that.
pub async fn search(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    axum::extract::Query(q): axum::extract::Query<SearchQuery>,
) -> Result<Json<Value>, StatusCode> {
    let words = q.q.trim().to_lowercase();
    if words.len() > 80 {
        return Ok(Json(json!({ "users": [] })));
    }
    let narrowed = words.chars().count() >= 2;
    let ranked = ranked_for(&state, &claims, &[], 500).await;
    let users: Vec<Value> = ranked
        .candidates
        .iter()
        .filter(|c| {
            !narrowed
                || c.name.to_lowercase().contains(&words)
                || ranked
                    .seen
                    .iter()
                    .any(|u| u.account_id == c.account_id && u.email.to_lowercase() == words)
        })
        .take(if narrowed { SEARCH_MAX } else { SEARCH_TOP })
        .map(|c| {
            let email = ranked
                .seen
                .iter()
                .find(|u| u.account_id == c.account_id)
                .map(|u| u.email.as_str())
                .unwrap_or("");
            json!({
                "account_id": c.account_id,
                "name": c.name,
                "email_hint": email_hint(email),
                "current": ranked.own.as_deref() == Some(c.account_id.as_str()),
                "reason": foryou::sentence(&c.reason),
                "score": c.score,
                "confident": c.score >= foryou::CONFIDENT,
            })
        })
        .collect();
    // Said plainly when it is why an email never matched: Jira's events carry
    // no email addresses unless the site shares them.
    let emails_seen = ranked.seen.iter().any(|u| !u.email.trim().is_empty());
    Ok(Json(json!({ "users": users, "emails_seen": emails_seen })))
}

/// The ranked guesses for a person: every signal CoderHelm has, scored.
pub struct Ranked {
    pub candidates: Vec<foryou::Candidate>,
    pub seen: Vec<foryou::SeenJiraUser>,
    pub own: Option<String>,
}

/// Ranks the site's Jira users for this person. `tickets` is how many of the
/// tickets their pull requests name are assigned to each account (Navigator
/// knows it; the picker alone does not).
pub async fn ranked_for(
    state: &AppState,
    claims: &Claims,
    tickets: &[(String, usize)],
    limit: usize,
) -> Ranked {
    let user = user_of(claims);
    let own = linked_jira(state, &claims.team_id, &user).await;
    let seen = seen_jira_users(state, &claims.team_id).await;
    let (prefs, _) = super::foryou::read_prefs(state, &claims.team_id, &user).await;
    let name = super::run_close::profile_name(state, claims)
        .await
        .unwrap_or_default();
    let signals = foryou::Signals {
        email: &claims.email,
        name: &name,
        github_login: claims.github_login.as_deref().unwrap_or(""),
        github_name: "",
    };
    let candidates = foryou::rank_candidates(
        &seen,
        &signals,
        &prefs.identity_no,
        tickets,
        own.as_deref(),
        limit,
    );
    Ranked {
        candidates,
        seen,
        own,
    }
}

/// How many are listed with nothing typed.
pub const SEARCH_TOP: usize = 5;
pub const SEARCH_MAX: usize = 20;

#[derive(Deserialize)]
pub struct SearchQuery {
    #[serde(default)]
    pub q: String,
}

/// `d****@acme.example`: enough to tell two people apart.
fn email_hint(email: &str) -> String {
    match email.split_once('@') {
        Some((l, d)) if !l.is_empty() => {
            format!("{}***@{d}", l.chars().next().unwrap_or('*'))
        }
        _ => String::new(),
    }
}

/// POST /api/foryou/link/jira/pick {account_id}: the person says which Jira
/// user is them. Wins over an automatic match; never takes an account another
/// person linked themselves, and the signed code wins over it. A pick has no
/// proof, so it shows that person's sprint and opens no action.
pub async fn pick(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Json(body): Json<Value>,
) -> (StatusCode, Json<Value>) {
    let account = body["account_id"].as_str().unwrap_or("").trim().to_string();
    if !foryou::valid_account_id(&account) {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({"message": "Pick a Jira user from the list."})),
        );
    }
    // Only a Jira user this site has: a person can't link an id made up.
    let seen = seen_jira_users(&state, &claims.team_id).await;
    if !seen.iter().any(|u| u.account_id == account) {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({"message": "That Jira user isn't on this site's list."})),
        );
    }
    let user = user_of(&claims);
    match link(
        &state,
        &claims.team_id,
        &user,
        &account,
        foryou::LinkMethod::Manual,
    )
    .await
    {
        Ok(()) => {
            super::foryou::forget(&state, &claims).await;
            let name = seen
                .iter()
                .find(|u| u.account_id == account)
                .map(|u| u.name.clone())
                .unwrap_or_default();
            (
                StatusCode::OK,
                Json(
                    json!({"linked": true, "account_id": account, "name": name, "method": "manual"}),
                ),
            )
        }
        Err(LinkError::Taken) => (
            StatusCode::CONFLICT,
            Json(
                json!({"message": "That Jira user is already linked to another person, who linked it themselves. Ask them to unlink, or use the code from Jira."}),
            ),
        ),
        Err(LinkError::Store) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({"message": "That couldn't be saved. Try again."})),
        ),
    }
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
    match link(state, &team, &user, &account, foryou::LinkMethod::Code).await {
        Ok(()) => {
            info!(team_id = %team, "For you: a person linked their Jira account");
            super::foryou::forget_user(state, &team, &user).await;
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
pub(crate) enum LinkError {
    Taken,
    Store,
}

/// Writes both rows. The account row first, claimed only when it is
/// nobody's or already this user's (a match made automatically for someone
/// else is displaced by a person's own link, never by another match); then
/// the user's row (a link to another account is replaced and that account
/// released). The method is kept on both rows and logged.
pub(crate) async fn link(
    state: &AppState,
    team: &str,
    user: &str,
    account: &str,
    method: foryou::LinkMethod,
) -> Result<(), LinkError> {
    // A weaker method never overwrites the person's own stronger one on the
    // same account (a pick of the account a code linked keeps the code).
    if let Some((held, kept)) = link_of(state, team, user).await {
        if held == account && kept.rank() > method.rank() {
            return Ok(());
        }
    }
    displace_weaker(state, team, account, user, method).await;
    let at = chrono::Utc::now().to_rfc3339();
    let claimed = state
        .dynamo
        .update_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", s(team))
        .key("sk", s(&common::requester::jira_user_sk(account)))
        .update_expression("SET #l = :u, linked_at = :t, link_method = :m")
        .condition_expression("attribute_not_exists(#l) OR #l = :u")
        .expression_attribute_names("#l", foryou::FIELD_LINKED_USER)
        .expression_attribute_values(":u", s(user))
        .expression_attribute_values(":t", s(&at))
        .expression_attribute_values(":m", s(method.as_str()))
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
        .item("method", s(method.as_str()))
        .send()
        .await
        .map_err(|e| {
            warn!(error = %e, "Jira link: user row not written");
            LinkError::Store
        })?;
    if let Some(old) = before.filter(|o| o != account) {
        release_account(state, team, &old, user).await;
    }
    info!(team_id = %team, method = method.as_str(), "Jira link made");
    Ok(())
}

/// Gives the account's own row the name Atlassian gave, when it has none.
/// The name only shows the person which account is theirs.
pub(crate) async fn name_account(state: &AppState, team: &str, account: &str, name: &str) {
    if name.trim().is_empty() {
        return;
    }
    let _ = state
        .dynamo
        .update_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", s(team))
        .key("sk", s(&common::requester::jira_user_sk(account)))
        .update_expression("SET #n = :n")
        .condition_expression("attribute_not_exists(#n)")
        .expression_attribute_names("#n", "name")
        .expression_attribute_values(":n", s(name.trim()))
        .send()
        .await;
}

/// A stronger link takes an account a weaker one holds: a code over a pick
/// over a match. The holder's rows go, so they see "Not linked" and an "Is
/// this you?" again. An equal or stronger link is left alone.
async fn displace_weaker(
    state: &AppState,
    team: &str,
    account: &str,
    user: &str,
    method: foryou::LinkMethod,
) {
    let Some(row) = state
        .dynamo
        .get_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", s(team))
        .key("sk", s(&common::requester::jira_user_sk(account)))
        .consistent_read(true)
        .send()
        .await
        .ok()
        .and_then(|r| r.item)
    else {
        return;
    };
    let holder = get_s(&row, foryou::FIELD_LINKED_USER);
    if holder.is_empty()
        || holder == user
        || foryou::LinkMethod::parse(&get_s(&row, "link_method")).rank() >= method.rank()
    {
        return;
    }
    // Only the holder's row that still names this account: a pick made in
    // between is kept.
    let _ = state
        .dynamo
        .delete_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", s(team))
        .key("sk", s(&foryou::jira_link_sk(&holder)))
        .condition_expression("account_id = :a")
        .expression_attribute_values(":a", s(account))
        .send()
        .await;
    release_account(state, team, account, &holder).await;
    info!(team_id = %team, "Jira link: a weaker link was replaced by a stronger one");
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
                linked_method: if get_s(i, foryou::FIELD_LINKED_USER).is_empty() {
                    String::new()
                } else {
                    foryou::LinkMethod::parse(&get_s(i, "link_method"))
                        .as_str()
                        .to_string()
                },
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
