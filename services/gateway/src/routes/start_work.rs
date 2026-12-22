//! `common::start_work` as this service runs it: GitHub through the team's
//! app, the team's own model for a repository nobody named, and the pages a
//! person chooses from before they start.

use std::sync::Arc;

use axum::{
    extract::{Query, State},
    http::StatusCode,
    Extension, Json,
};
use common::start_work::{self as sw, live, Refusal, World};
use serde::Deserialize;
use serde_json::{json, Value};

use super::log_findings::GatewayJudge;
use crate::models::Claims;
use crate::AppState;

pub type Refused = (StatusCode, Json<Value>);

/// GitHub, through the team's installation.
pub struct Hub<'a>(pub &'a AppState);

#[async_trait::async_trait]
impl live::GitHub for Hub<'_> {
    async fn can_read(&self, installation: u64, login: &str, repo: &str) -> Result<bool, String> {
        super::local_runs::github_permission(self.0, installation, repo, login)
            .await
            .map(|p| super::local_runs::can_read(&p))
    }

    async fn readable(
        &self,
        team: &str,
        _installation: u64,
        login: &str,
        repos: &[String],
    ) -> Result<Vec<String>, String> {
        let token = super::brain::github_token(self.0, team).await;
        let all = repos
            .iter()
            .map(|r| common::repo_read::RepoInfo::new(r, ""))
            .collect();
        let (keep, _) =
            crate::bases::visible_repos(self.0, team, "member", Some(login), token.as_deref(), all)
                .await;
        Ok(keep.into_iter().map(|r| r.name).collect())
    }
}

/// What a start needs besides the request, to build a [`live::Live`] from:
/// `let kit = start_work::kit(&state, team).await; let w = kit.world();`
pub struct Kit<'a> {
    state: &'a AppState,
    hub: Hub<'a>,
    judge: GatewayJudge,
}

pub async fn kit<'a>(state: &'a AppState, team: &str) -> Kit<'a> {
    Kit {
        state,
        hub: Hub(state),
        judge: GatewayJudge::for_team(state, team).await,
    }
}

impl Kit<'_> {
    pub fn world(&self) -> live::Live<'_> {
        let c = &self.state.config;
        live::Live::new(
            self.state.dynamo.clone(),
            self.state.sqs.clone(),
            live::Places {
                main: c.table_name.clone(),
                users: c.users_table_name.clone(),
                repos: c.repos_table_name.clone(),
                runs: c.runs_table_name.clone(),
                analytics: c.analytics_table_name.clone(),
                settings: c.settings_table_name.clone(),
                ticket_queue: c.ticket_queue_url.clone(),
            },
            &self.hub,
            Some(&self.judge),
        )
    }
}

/// The member a request acts as: the person, or the one who made the API
/// key it came with.
pub fn member_of(claims: &Claims) -> &str {
    match &claims.api_key {
        Some(k) => &k.created_by_id,
        None => &claims.sub,
    }
}

/// The repositories a request may start work in: an API key's own.
pub fn reach_of(claims: &Claims) -> sw::Reach {
    match &claims.api_key {
        Some(k) => sw::Reach::Key(k.repos.clone()),
        None => sw::Reach::Member,
    }
}

/// A refusal as a route answers it.
pub fn refused(r: Refusal) -> Refused {
    let status = StatusCode::from_u16(r.status()).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    (
        status,
        Json(json!({ "error": r.message(), "code": r.code() })),
    )
}

/// GET /api/runs/start/options — the repositories the person may start work
/// in, and what stops a start now, if anything does.
pub async fn options(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
) -> Result<Json<Value>, Refused> {
    let team = claims.team_id.as_str();
    let kit = kit(&state, team).await;
    let w = kit.world();
    let member = sw::member_who_may(&w, team, member_of(&claims))
        .await
        .map_err(refused)?;
    let (repos, limits) = tokio::join!(sw::repos_for(&w, team, &member), sw::limits(&w, team));
    let (repos, mut stopped) = match repos {
        Ok(r) => (r, None),
        Err(r @ Refusal::GitHubNotConnected) => (Vec::new(), Some(r.message())),
        Err(r) => return Err(refused(r)),
    };
    if stopped.is_none() && repos.is_empty() {
        stopped = Some(Refusal::NoRepos.message());
    }
    if let (None, Err(r)) = (&stopped, limits) {
        stopped = Some(r.message());
    }
    Ok(Json(json!({
        "repos": repos
            .iter()
            .map(|r| json!({ "repo": r.name, "about": r.about }))
            .collect::<Vec<_>>(),
        "stopped": stopped,
    })))
}

#[derive(Deserialize)]
pub struct WhereQuery {
    repo: String,
}

/// GET /api/runs/start/where?repo= — where a task of the person's own in
/// `repo` would run now, decided as the hand-off decides it.
pub async fn run_where(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Query(q): Query<WhereQuery>,
) -> Result<Json<Value>, Refused> {
    let team = claims.team_id.as_str();
    let kit = kit(&state, team).await;
    let w = kit.world();
    sw::may_start(&w, team, member_of(&claims), &q.repo)
        .await
        .map_err(refused)?;
    let installation = w
        .installation(team)
        .await
        .ok()
        .flatten()
        .ok_or_else(|| refused(Refusal::GitHubNotConnected))?;
    let placement =
        super::local_runs::placement::for_start(&state, &claims, installation, &q.repo).await;
    Ok(Json(json!({ "placement": placement })))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::permissions::{Holder, CAPABILITIES};

    /// `common` can't see the capability table, so its rule for who may
    /// start is held to the table here.
    #[test]
    fn the_shared_rule_for_who_may_start_is_the_capability_tables() {
        for r in crate::permissions::ROLES {
            assert_eq!(
                live::role_may_start(r.key, &[]),
                Holder::builtin(r.key).holds("start_runs"),
                "{}",
                r.key
            );
        }
        for c in CAPABILITIES {
            let caps = vec![c.key.to_string()];
            assert_eq!(
                live::role_may_start("custom:r1", &caps),
                Holder::custom("r1", Some(("One", &caps))).holds("start_runs"),
                "{}",
                c.key
            );
        }
        assert!(!live::role_may_start("custom:gone", &[]));
    }
}
