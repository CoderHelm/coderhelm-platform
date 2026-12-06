//! Nudge: a polite reminder to the one person a pull request of yours waits
//! on, sent as a GitHub comment that @mentions them (the channel CoderHelm
//! reaches a person by; team Slack channels are webhooks that can neither
//! mention nor take a message back). At most one a day per pull request,
//! it says who asked, and the person who asked can take it back.
//!
//! - `POST /api/foryou/nudge {repo, number}`: send it.
//! - `DELETE /api/foryou/nudge {repo, number}`: undo it (deletes the
//!   comment and frees the day).
//!
//! The pull request, whose turn it is and who it waits on are read again
//! here from the team's records, never taken from the request.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use aws_sdk_dynamodb::types::AttributeValue;
use axum::{extract::State, http::StatusCode, Extension, Json};
use common::claim::{claim, Claim};
use common::foryou::{self, Nudged};
use serde::Deserialize;
use serde_json::{json, Value};
use tracing::warn;

use super::foryou_link::user_of;
use crate::models::Claims;
use crate::AppState;

#[derive(Deserialize)]
pub struct NudgeBody {
    pub repo: String,
    pub number: u64,
}

type Refusal = (StatusCode, Json<Value>);

fn refuse(c: StatusCode, m: &str) -> Refusal {
    (c, Json(json!({"error": m})))
}

fn s(v: &str) -> AttributeValue {
    AttributeValue::S(v.to_string())
}

fn n(v: impl ToString) -> AttributeValue {
    AttributeValue::N(v.to_string())
}

fn get_s(i: &HashMap<String, AttributeValue>, k: &str) -> String {
    i.get(k)
        .and_then(|v| v.as_s().ok())
        .cloned()
        .unwrap_or_default()
}

fn get_n(i: &HashMap<String, AttributeValue>, k: &str) -> i64 {
    i.get(k)
        .and_then(|v| v.as_n().ok())
        .and_then(|v| v.parse().ok())
        .unwrap_or(0)
}

fn nudged_of(i: &HashMap<String, AttributeValue>) -> Nudged {
    Nudged {
        by_user: get_s(i, "by_user"),
        by_login: get_s(i, "by_login"),
        to: get_s(i, "to"),
        at: get_n(i, "at"),
        comment_id: get_n(i, "comment_id").max(0) as u64,
        comment_url: get_s(i, "comment_url"),
    }
}

/// The live nudges of a team, by `repo#number` (lower case).
pub async fn live(state: &AppState, team: &str) -> BTreeMap<String, Nudged> {
    let now = chrono::Utc::now().timestamp();
    let mut out = BTreeMap::new();
    let mut start = None;
    for _ in 0..3 {
        let Ok(r) = state
            .dynamo
            .query()
            .table_name(&state.config.settings_table_name)
            .key_condition_expression("pk = :p AND begins_with(sk, :s)")
            .expression_attribute_values(":p", s(team))
            .expression_attribute_values(":s", s(foryou::NUDGE_PREFIX))
            .set_exclusive_start_key(start.take())
            .send()
            .await
        else {
            break;
        };
        for i in r.items() {
            if get_s(i, "pk") != team || get_n(i, "ttl") <= now || get_n(i, "comment_id") == 0 {
                continue;
            }
            let key = get_s(i, "sk")
                .trim_start_matches(foryou::NUDGE_PREFIX)
                .to_string();
            out.insert(key, nudged_of(i));
        }
        match r.last_evaluated_key() {
            Some(k) if !k.is_empty() => start = Some(k.clone()),
            _ => break,
        }
    }
    out
}

/// The pull request, if it is the caller's own and waits on one other
/// person: who that is, and what it waits for.
async fn target(
    state: &AppState,
    claims: &Claims,
    login: &str,
    repo: &str,
    number: u64,
) -> Result<(String, String, String, u64), Refusal> {
    let (data, _) = super::prs::read_all(state, &claims.team_id)
        .await
        .map_err(|c| refuse(c, "Pull requests couldn't be read."))?;
    let rows = common::pr_view::rows(
        &claims.team_id,
        &data.0,
        &data.1,
        Some(login),
        chrono::Utc::now().timestamp(),
    );
    let row = rows
        .iter()
        .find(|r| r.repo.eq_ignore_ascii_case(repo) && r.number == number)
        .ok_or_else(|| {
            refuse(
                StatusCode::NOT_FOUND,
                "That pull request isn't open in your team's repositories.",
            )
        })?;
    if foryou::pr_group(row, login) != Some(foryou::PrGroup::Waiting) {
        return Err(refuse(
            StatusCode::CONFLICT,
            "Only your own pull requests waiting on someone else can be nudged.",
        ));
    }
    let to = foryou::nudge_target(&row.turn, &row.next.from, login).ok_or_else(|| {
        refuse(
            StatusCode::CONFLICT,
            "It isn't waiting on one person right now, so there's no one to nudge.",
        )
    })?;
    // The address GitHub is asked at is the record's, never the request's.
    Ok((to, row.next.text.clone(), row.repo.clone(), row.number))
}

/// `POST /api/foryou/nudge`
pub async fn nudge(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Json(body): Json<NudgeBody>,
) -> Result<Json<Value>, Refusal> {
    let allowed = claims.require_role(1);
    allowed.map_err(|c| refuse(c, "Your role can't send nudges."))?;
    let Some(login) = claims.github_login.clone().filter(|l| !l.trim().is_empty()) else {
        return Err(refuse(StatusCode::CONFLICT, "Connect GitHub first."));
    };
    let repo = body.repo.trim();
    super::reviewer::validate_repo(repo).map_err(|c| refuse(c, "No such pull request."))?;
    let (to, waiting, known_repo, known_number) =
        target(&state, &claims, &login, repo, body.number).await?;

    let team = claims.team_id.as_str();
    let table = &state.config.settings_table_name;
    let sk = foryou::nudge_sk(repo, body.number);
    match claim(&state.dynamo, table, team, &sk, foryou::NUDGE_SECS).await {
        Claim::Won => {}
        Claim::Held => {
            return Err(refuse(
                StatusCode::TOO_MANY_REQUESTS,
                "It was nudged in the last day. One reminder a day is enough.",
            ))
        }
        Claim::Failed(e) => {
            warn!(team, error = %e, "nudge: claim failed");
            return Err(refuse(
                StatusCode::SERVICE_UNAVAILABLE,
                "The nudge couldn't be sent. Try again.",
            ));
        }
    }
    let free = || async {
        let _ = state
            .dynamo
            .delete_item()
            .table_name(table)
            .key("pk", s(team))
            .key("sk", s(&sk))
            .send()
            .await;
    };
    let Some(token) = super::brain::github_token(&state, team).await else {
        free().await;
        return Err(refuse(
            StatusCode::SERVICE_UNAVAILABLE,
            "CoderHelm can't reach GitHub for this team right now.",
        ));
    };
    let text = foryou::nudge_text(&to, &login, &waiting);
    let sent = state
        .http
        .post(format!(
            "https://api.github.com/repos/{known_repo}/issues/{known_number}/comments"
        ))
        .bearer_auth(&token)
        .header("Accept", "application/vnd.github+json")
        .header("User-Agent", "coderhelm")
        .json(&common::outbound_text::scrub_payload(
            &json!({"body": text}),
        ))
        .send()
        .await;
    let comment = match sent {
        Ok(r) if r.status().is_success() => r.json::<Value>().await.unwrap_or_default(),
        Ok(r) => {
            free().await;
            return Err(refuse(
                StatusCode::BAD_GATEWAY,
                &format!("GitHub didn't take the comment ({}).", r.status().as_u16()),
            ));
        }
        Err(_) => {
            free().await;
            return Err(refuse(
                StatusCode::BAD_GATEWAY,
                "GitHub couldn't be reached.",
            ));
        }
    };
    let id = comment["id"].as_u64().unwrap_or(0);
    let url = comment["html_url"].as_str().unwrap_or_default().to_string();
    let at = chrono::Utc::now().timestamp();
    let kept = state
        .dynamo
        .update_item()
        .table_name(table)
        .key("pk", s(team))
        .key("sk", s(&sk))
        .update_expression(
            "SET by_user = :u, by_login = :l, #to = :t, #at = :a, comment_id = :c, comment_url = :w, repo = :r",
        )
        .expression_attribute_names("#to", "to")
        .expression_attribute_names("#at", "at")
        .expression_attribute_values(":u", s(&user_of(&claims)))
        .expression_attribute_values(":l", s(&login))
        .expression_attribute_values(":t", s(&to))
        .expression_attribute_values(":a", n(at))
        .expression_attribute_values(":c", n(id))
        .expression_attribute_values(":w", s(&url))
        .expression_attribute_values(":r", s(&known_repo))
        .send()
        .await;
    if let Err(e) = kept {
        warn!(team, error = %e, "nudge: sent, but its record wasn't kept");
    }
    super::foryou::forget(&state, &claims).await;
    Ok(Json(json!({
        "nudged": true,
        "to": to,
        "comment_url": url,
        "until": at + foryou::NUDGE_SECS as i64,
        "effect": format!("Reminded @{to} on GitHub. Undo takes the comment back."),
    })))
}

/// `DELETE /api/foryou/nudge`: takes the reminder back.
pub async fn undo(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Json(body): Json<NudgeBody>,
) -> Result<Json<Value>, Refusal> {
    let allowed = claims.require_role(1);
    allowed.map_err(|c| refuse(c, "Your role can't send nudges."))?;
    let repo = body.repo.trim();
    super::reviewer::validate_repo(repo).map_err(|c| refuse(c, "No such pull request."))?;
    let team = claims.team_id.as_str();
    let table = &state.config.settings_table_name;
    let sk = foryou::nudge_sk(repo, body.number);
    let item = state
        .dynamo
        .get_item()
        .table_name(table)
        .key("pk", s(team))
        .key("sk", s(&sk))
        .consistent_read(true)
        .send()
        .await
        .map_err(|_| refuse(StatusCode::SERVICE_UNAVAILABLE, "Try again."))?
        .item
        .ok_or_else(|| refuse(StatusCode::NOT_FOUND, "There's no nudge to undo."))?;
    let was = nudged_of(&item);
    if was.by_user != user_of(&claims) {
        return Err(refuse(
            StatusCode::FORBIDDEN,
            "Only the person who sent a nudge can undo it.",
        ));
    }
    let sent_in = get_s(&item, "repo");
    if was.comment_id > 0 && super::reviewer::validate_repo(&sent_in).is_ok() {
        let Some(token) = super::brain::github_token(&state, team).await else {
            return Err(refuse(
                StatusCode::SERVICE_UNAVAILABLE,
                "CoderHelm can't reach GitHub for this team right now.",
            ));
        };
        // The repository the comment was made in, as kept when it was sent.
        let r = state
            .http
            .delete(format!(
                "https://api.github.com/repos/{sent_in}/issues/comments/{}",
                was.comment_id
            ))
            .bearer_auth(&token)
            .header("Accept", "application/vnd.github+json")
            .header("User-Agent", "coderhelm")
            .send()
            .await
            .map_err(|_| refuse(StatusCode::BAD_GATEWAY, "GitHub couldn't be reached."))?;
        // Gone already (someone deleted it) is as good as deleted.
        if !r.status().is_success() && r.status() != reqwest::StatusCode::NOT_FOUND {
            return Err(refuse(
                StatusCode::BAD_GATEWAY,
                &format!("GitHub kept the comment ({}).", r.status().as_u16()),
            ));
        }
    }
    let _ = state
        .dynamo
        .delete_item()
        .table_name(table)
        .key("pk", s(team))
        .key("sk", s(&sk))
        .condition_expression("by_user = :u")
        .expression_attribute_values(":u", s(&was.by_user))
        .send()
        .await;
    super::foryou::forget(&state, &claims).await;
    Ok(Json(
        json!({"undone": true, "effect": "The reminder is taken back."}),
    ))
}
