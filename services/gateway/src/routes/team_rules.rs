//! The rules people stated for CoderHelm (`common::team_rules`): listed on
//! Settings > Instructions and Learning, kept from Chat with one confirm,
//! added and removed from an app through MCP, and kept (or not) from a
//! review comment's proposal. Reading is open to every member, like the
//! instructions; adding, editing and removing need "Edit agent settings",
//! the capability of the Instructions page (`permissions`).

use std::sync::Arc;

use axum::{
    extract::{Path, State},
    http::StatusCode,
    Extension, Json,
};
use serde::Deserialize;
use serde_json::{json, Value};
use tracing::error;

use common::team_rules::{self as tr, TeamRule};

use crate::models::Claims;
use crate::AppState;

type Refused = (StatusCode, Json<Value>);

fn refused(code: StatusCode, msg: &str) -> Refused {
    (code, Json(json!({ "error": msg })))
}

fn internal(what: &str, e: impl std::fmt::Display) -> Refused {
    error!(error = %e, "{what}");
    refused(
        StatusCode::INTERNAL_SERVER_ERROR,
        "Couldn't reach the team's rules. Try again.",
    )
}

async fn load(state: &AppState, team_id: &str) -> Result<Vec<TeamRule>, Refused> {
    tr::load(&state.dynamo, &state.config.settings_table_name, team_id)
        .await
        .map_err(|e| internal("Team rules not read", e))
}

async fn save(state: &AppState, team_id: &str, r: &TeamRule) -> Result<(), Refused> {
    tr::put(
        &state.dynamo,
        &state.config.settings_table_name,
        team_id,
        r,
        false,
    )
    .await
    .map(|_| ())
    .map_err(|e| internal("Team rule not saved", e))
}

/// Changing rules needs an admin's level (custom roles reach it through
/// "Edit agent settings", `permissions`).
fn admin(claims: &Claims) -> Result<(), Refused> {
    claims
        .require_role(3)
        .map_err(|c| refused(c, "Your role can't change the team's rules."))
}

/// Who is saving, in words.
fn who(claims: &Claims) -> String {
    claims.email.clone()
}

/// The repositories a save names, checked against the team's own (case as
/// the team's list has it). An unknown one refuses the save.
async fn checked_repos(
    state: &AppState,
    team_id: &str,
    asked: &[String],
) -> Result<Vec<String>, Refused> {
    if asked.is_empty() {
        return Ok(Vec::new());
    }
    let known: Vec<String> = super::brain::load_repos(state, team_id)
        .await
        .into_iter()
        .map(|r| r.name)
        .collect();
    let mut out: Vec<String> = Vec::new();
    for a in asked {
        let a = a.trim();
        let Some(k) = known.iter().find(|k| k.eq_ignore_ascii_case(a)) else {
            return Err(refused(
                StatusCode::BAD_REQUEST,
                &format!("{a} isn't one of the team's repositories."),
            ));
        };
        if !out.contains(k) {
            out.push(k.clone());
        }
    }
    Ok(out)
}

/// GET /api/team-rules — every rule kept or proposed (dismissed ones are
/// left out), newest first.
pub async fn list(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
) -> Result<Json<Value>, Refused> {
    let mut rules: Vec<TeamRule> = load(&state, &claims.team_id)
        .await?
        .into_iter()
        .filter(|r| r.status != tr::DISMISSED)
        .collect();
    rules.reverse();
    Ok(Json(json!({ "rules": rules })))
}

#[derive(Debug, Deserialize)]
pub struct NewRule {
    pub text: String,
    #[serde(default)]
    pub repos: Vec<String>,
    /// When the rule applies, in words; left out, it is read from the
    /// rule's own words (`team_rules::scope_of`).
    #[serde(default)]
    pub applies_when: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
pub struct NewSource {
    #[serde(default)]
    pub kind: String,
    #[serde(default)]
    pub place: String,
    #[serde(default)]
    pub link: String,
}

#[derive(Debug, Deserialize)]
pub struct AddBody {
    pub rules: Vec<NewRule>,
    #[serde(default)]
    pub source: NewSource,
}

/// The rules a save keeps: cleaned, at most [`tr::MAX_PER_SAVE`], none that
/// says what a kept one already says for the same repositories.
pub fn planned(
    body: &[NewRule],
    scopes: Vec<Vec<String>>,
    kept: &[TeamRule],
    source: &tr::Source,
    by: &str,
    now: &str,
) -> (Vec<TeamRule>, Vec<TeamRule>) {
    let mut new: Vec<TeamRule> = Vec::new();
    let mut already: Vec<TeamRule> = Vec::new();
    for (r, repos) in body.iter().zip(scopes) {
        let text = tr::clean(&r.text);
        if text.is_empty() {
            continue;
        }
        if let Some(k) =
            tr::same_as(&text, &repos, kept).or_else(|| tr::same_as(&text, &repos, &new))
        {
            already.push(k.clone());
            continue;
        }
        let applies_when = match r.applies_when.as_deref().map(tr::clean) {
            Some(w) if !w.is_empty() => w,
            _ => tr::scope_of(&text),
        };
        new.push(TeamRule {
            id: tr::new_id(),
            applies_when,
            text,
            repos,
            status: tr::KEPT.into(),
            source: tr::Source {
                by: by.to_string(),
                ..source.clone()
            },
            created_at: now.to_string(),
            updated_at: now.to_string(),
            updated_by: by.to_string(),
        });
    }
    (new, already)
}

/// POST /api/team-rules — keeps rules people stated: `{rules: [{text,
/// repos}], source: {kind, place, link}}`. A rule the team already keeps for
/// the same repositories is not kept twice (it is answered under
/// `already`).
pub async fn add(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Json(body): Json<AddBody>,
) -> Result<Json<Value>, Refused> {
    admin(&claims)?;
    if body.rules.is_empty() {
        return Err(refused(StatusCode::BAD_REQUEST, "Give at least one rule."));
    }
    if body.rules.len() > tr::MAX_PER_SAVE {
        return Err(refused(
            StatusCode::BAD_REQUEST,
            &format!("Keep at most {} rules at a time.", tr::MAX_PER_SAVE),
        ));
    }
    let kind = if tr::kind::ALL.contains(&body.source.kind.as_str()) {
        body.source.kind.clone()
    } else {
        tr::kind::SETTINGS.to_string()
    };
    let mut scopes = Vec::new();
    for r in &body.rules {
        scopes.push(checked_repos(&state, &claims.team_id, &r.repos).await?);
    }
    let kept = load(&state, &claims.team_id).await?;
    let live = kept.iter().filter(|r| r.status != tr::DISMISSED).count();
    let source = tr::Source {
        kind,
        by: String::new(),
        place: common::truncate_str(body.source.place.trim(), 200).to_string(),
        link: common::truncate_str(body.source.link.trim(), 500).to_string(),
        run_id: String::new(),
    };
    let now = chrono::Utc::now().to_rfc3339();
    let (new, already) = planned(&body.rules, scopes, &kept, &source, &who(&claims), &now);
    if live + new.len() > tr::MAX_RULES {
        return Err(refused(
            StatusCode::BAD_REQUEST,
            &format!(
                "The team keeps at most {} rules. Remove some first.",
                tr::MAX_RULES
            ),
        ));
    }
    for r in &new {
        save(&state, &claims.team_id, r).await?;
    }
    Ok(Json(json!({ "added": new, "already": already })))
}

#[derive(Debug, Deserialize)]
pub struct UpdateBody {
    #[serde(default)]
    pub text: Option<String>,
    #[serde(default)]
    pub repos: Option<Vec<String>>,
    /// `kept` keeps a proposal.
    #[serde(default)]
    pub status: Option<String>,
}

/// PATCH /api/team-rules/:id — edits a rule's words or repositories, or
/// keeps a proposed one (`status: "kept"`).
pub async fn update(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(id): Path<String>,
    Json(body): Json<UpdateBody>,
) -> Result<Json<Value>, Refused> {
    admin(&claims)?;
    let rules = load(&state, &claims.team_id).await?;
    let Some(mut r) = rules
        .into_iter()
        .find(|r| r.id == id && r.status != tr::DISMISSED)
    else {
        return Err(refused(StatusCode::NOT_FOUND, "No such rule."));
    };
    if let Some(t) = body.text.as_deref() {
        let t = tr::clean(t);
        if t.is_empty() {
            return Err(refused(StatusCode::BAD_REQUEST, "A rule needs words."));
        }
        // New words, new scope: read again from them.
        r.applies_when = tr::scope_of(&t);
        r.text = t;
    }
    if let Some(repos) = body.repos.as_deref() {
        r.repos = checked_repos(&state, &claims.team_id, repos).await?;
    }
    match body.status.as_deref() {
        None => {}
        Some(tr::KEPT) => r.status = tr::KEPT.into(),
        Some(_) => return Err(refused(StatusCode::BAD_REQUEST, "status can only be kept.")),
    }
    r.updated_at = chrono::Utc::now().to_rfc3339();
    r.updated_by = who(&claims);
    save(&state, &claims.team_id, &r).await?;
    Ok(Json(json!({ "rule": r })))
}

/// DELETE /api/team-rules/:id — removes a kept rule; a proposal is marked
/// not a rule, so the same comment never proposes it again.
pub async fn remove(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(id): Path<String>,
) -> Result<Json<Value>, Refused> {
    admin(&claims)?;
    let rules = load(&state, &claims.team_id).await?;
    let Some(mut r) = rules.into_iter().find(|r| r.id == id) else {
        return Err(refused(StatusCode::NOT_FOUND, "No such rule."));
    };
    if r.status == tr::KEPT {
        state
            .dynamo
            .delete_item()
            .table_name(&state.config.settings_table_name)
            .key(
                "pk",
                aws_sdk_dynamodb::types::AttributeValue::S(claims.team_id.clone()),
            )
            .key(
                "sk",
                aws_sdk_dynamodb::types::AttributeValue::S(tr::sk(&r.id)),
            )
            .send()
            .await
            .map_err(|e| internal("Team rule not removed", e))?;
    } else {
        r.status = tr::DISMISSED.into();
        r.updated_at = chrono::Utc::now().to_rfc3339();
        r.updated_by = who(&claims);
        save(&state, &claims.team_id, &r).await?;
    }
    Ok(Json(json!({ "removed": r.id, "text": r.text })))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_save_keeps_new_rules_once_with_their_scope_and_source() {
        let kept = vec![TeamRule {
            id: "a".into(),
            text: "Keep descriptions short.".into(),
            status: tr::KEPT.into(),
            ..Default::default()
        }];
        let body = vec![
            NewRule {
                text: "- Exclude vendor records by program ID".into(),
                repos: vec![],
                applies_when: None,
            },
            NewRule {
                text: "keep descriptions SHORT".into(),
                repos: vec![],
                applies_when: None,
            },
            NewRule {
                text: "Exclude vendor records by program ID".into(),
                repos: vec![],
                applies_when: None,
            },
            NewRule {
                text: "Only filter in web for how it shows things".into(),
                repos: vec![],
                applies_when: None,
            },
            NewRule {
                text: "  ".into(),
                repos: vec![],
                applies_when: None,
            },
        ];
        let scopes = vec![
            vec!["acme/data-sync".to_string()],
            vec![],
            vec!["acme/data-sync".to_string()],
            vec!["acme/web".to_string()],
            vec![],
        ];
        let source = tr::Source {
            kind: tr::kind::CHAT.into(),
            place: "Chat".into(),
            link: "/brain?thread=t1".into(),
            ..Default::default()
        };
        let (new, already) = planned(&body, scopes, &kept, &source, "dana@example.com", "now");
        assert_eq!(new.len(), 2);
        assert_eq!(already.len(), 2);
        assert_eq!(new[0].text, "Exclude vendor records by program ID");
        assert_eq!(new[0].repos, vec!["acme/data-sync".to_string()]);
        assert_eq!(new[0].source.by, "dana@example.com");
        assert_eq!(new[0].source.kind, "chat");
        assert_eq!(new[0].status, tr::KEPT);
        assert_eq!(new[1].repos, vec!["acme/web".to_string()]);
    }

    #[test]
    fn a_saved_rule_keeps_when_it_applies() {
        let body = vec![
            NewRule {
                text: "When a ticket names a record to hide, hide it by its stable ID.".into(),
                repos: vec![],
                applies_when: None,
            },
            NewRule {
                text: "Hide records by their stable ID.".into(),
                repos: vec![],
                applies_when: Some("a change hides a record a ticket names".into()),
            },
        ];
        let (new, _) = planned(
            &body,
            vec![vec![], vec![]],
            &[],
            &tr::Source::default(),
            "dana@example.com",
            "now",
        );
        assert_eq!(new[0].applies_when, "a ticket names a record to hide");
        assert_eq!(
            new[1].applies_when,
            "a change hides a record a ticket names"
        );
    }
}
