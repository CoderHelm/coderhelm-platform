//! Cloud environments (Settings, Repositories, a repository, Cloud
//! environment): what CoderHelm proposes from the repository, the list a
//! team saves, its history, its secrets and its builds. The rules and what
//! is kept are `common::cloud_env`'s; the builds are the worker's
//! (`passes::cloud_env`).
//!
//! Admins only, and always the caller's own team: the team comes from the
//! session, and a repository has to be one the team's GitHub App covers.
//! A secret's value goes in and never comes back out.

use std::collections::BTreeSet;
use std::sync::Arc;

use axum::{
    extract::{Query, State},
    http::StatusCode,
    Extension, Json,
};
use common::cloud_env::store::{Build, Saved, SecretName, Store, Unsaved};
use common::cloud_env::{self, propose, CloudEnv, TEAM};
use common::messages::CloudEnvBuildMessage;
use serde::Deserialize;
use serde_json::{json, Value};
use tracing::error;

use crate::models::Claims;
use crate::AppState;

type Refusal = (StatusCode, Json<Value>);
type Reply = Result<Json<Value>, Refusal>;

/// The most workflow files a proposal reads.
const WORKFLOWS_READ: usize = 20;
/// The most secrets one scope keeps.
const MAX_SECRETS: usize = 100;

fn fail(status: StatusCode, message: &str) -> Refusal {
    (
        status,
        Json(json!({ "error": message, "code": crate::openapi::default_code(status) })),
    )
}

fn bad(message: impl AsRef<str>) -> Refusal {
    fail(StatusCode::BAD_REQUEST, message.as_ref())
}

fn internal(context: &str, e: impl std::fmt::Display) -> Refusal {
    error!(error = %e, "{context}");
    fail(
        StatusCode::INTERNAL_SERVER_ERROR,
        "Something went wrong on our side. Try again.",
    )
}

fn unsaved(e: Unsaved) -> Refusal {
    match e {
        Unsaved::Changed => fail(
            StatusCode::CONFLICT,
            "Someone else changed this environment. Load it again to see what's there now.",
        ),
        Unsaved::Broken(e) => internal("A cloud environment wasn't saved", e),
    }
}

/// Which list a request is about: a repository's, or the team's default
/// when none is named.
#[derive(Deserialize, Default)]
pub struct Of {
    #[serde(default)]
    pub repo: String,
    #[serde(default)]
    pub id: String,
    #[serde(default)]
    pub name: String,
}

fn repo_name(repo: &str) -> Result<(), Refusal> {
    let part = |p: &str| {
        !p.is_empty()
            && p != "."
            && p != ".."
            && p.chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
    };
    match repo.split_once('/') {
        Some((o, n)) if repo.len() <= 200 && part(o) && part(n) => Ok(()),
        _ => Err(bad("That isn't a repository name.")),
    }
}

/// An admin of the team, and the scope the request may touch.
async fn scope(state: &AppState, claims: &Claims, repo: &str) -> Result<String, Refusal> {
    claims.require_role(3).map_err(|_| {
        fail(
            StatusCode::FORBIDDEN,
            "Only admins can see or change cloud environments.",
        )
    })?;
    if repo.is_empty() {
        return Ok(TEAM.to_string());
    }
    repo_name(repo)?;
    match super::skills::team_has_repo(state, &claims.team_id, repo).await {
        Ok(true) => Ok(repo.to_string()),
        Ok(false) => Err(fail(
            StatusCode::NOT_FOUND,
            "This team has no such repository.",
        )),
        Err(e) => Err(internal("Failed to look up a repository", e)),
    }
}

/// The same, for what only a repository has.
async fn repo_scope(state: &AppState, claims: &Claims, repo: &str) -> Result<String, Refusal> {
    let s = scope(state, claims, repo).await?;
    if s == TEAM {
        return Err(bad("Name the repository."));
    }
    Ok(s)
}

fn store<'a>(state: &'a AppState, claims: &'a Claims) -> Store<'a> {
    Store {
        db: &state.dynamo,
        table: &state.config.settings_table_name,
        team: &claims.team_id,
    }
}

async fn audit(state: &AppState, claims: &Claims, detail: String) {
    let r = super::roles::record(
        state,
        claims,
        super::roles::AuditEntry {
            action: "cloud_environment",
            role_id: "",
            role_name: "",
            detail,
        },
    )
    .await;
    if r.is_err() {
        error!(team_id = %claims.team_id, "A cloud environment change isn't in the audit log");
    }
}

fn called(scope: &str) -> String {
    if scope == TEAM {
        "the team's default cloud environment".into()
    } else {
        format!("{scope}'s cloud environment")
    }
}

fn build_view(b: &Build) -> Value {
    json!({
        "id": b.id,
        "trial": b.trial,
        "stage": b.stage,
        "over": b.stage.is_over(),
        "parts": b.parts,
        "why": b.why,
        "commit": b.commit,
        "by": b.by,
        "at": b.at,
        "ended_at": b.ended_at,
    })
}

/// The secrets a scope's steps can name: its own and the team's.
async fn secrets_of(st: &Store<'_>, scope: &str) -> Result<Vec<(String, SecretName)>, Refusal> {
    let read = |e| internal("Failed to read the saved secrets", e);
    let mut out: Vec<(String, SecretName)> = Vec::new();
    for s in if scope == TEAM {
        vec![TEAM]
    } else {
        vec![scope, TEAM]
    } {
        for n in st.secret_names(s).await.map_err(read)? {
            if !out.iter().any(|(_, x)| x.name == n.name) {
                out.push((s.to_string(), n));
            }
        }
    }
    Ok(out)
}

async fn view(st: &Store<'_>, scope: &str) -> Reply {
    let read = |e| internal("Failed to read a cloud environment", e);
    let saved = st.saved(scope).await.map_err(read)?;
    let version = saved.as_ref().map(|s| s.version).unwrap_or(0);
    let secrets: Vec<Value> = secrets_of(st, scope)
        .await?
        .into_iter()
        .map(|(s, n)| json!({ "name": n.name, "by": n.by, "at": n.at, "team": s == TEAM }))
        .collect();
    let mut out = json!({
        "repo": if scope == TEAM { "" } else { scope },
        "saved": saved.filter(|s| !s.off),
        "version": version,
        "secrets": secrets,
    });
    if scope != TEAM {
        let default = st.saved(TEAM).await.map_err(read)?.filter(|s| !s.off);
        let s = st.state(scope).await.map_err(read)?;
        let builds = st.builds(scope).await.map_err(read)?;
        out["default"] = json!(default.map(|d| d.env));
        out["in_use"] = json!(s.good.map(|g| json!({
            "env": g.env, "commit": g.commit, "at": g.at, "bytes": g.bytes,
        })));
        out["builds"] = json!(builds.iter().map(build_view).collect::<Vec<_>>());
    }
    Ok(Json(out))
}

/// GET /api/cloud-env?repo=owner/name (the team's default without one)
pub async fn get(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Query(of): Query<Of>,
) -> Reply {
    let scope = scope(&state, &claims, &of.repo).await?;
    view(&store(&state, &claims), &scope).await
}

#[derive(Deserialize)]
pub struct SaveBody {
    #[serde(default)]
    pub repo: String,
    #[serde(default)]
    pub env: CloudEnv,
    /// The version the person was looking at.
    #[serde(default)]
    pub version: u64,
    /// The version to go back to (`restore`).
    #[serde(default)]
    pub to: u64,
}

async fn checked(st: &Store<'_>, scope: &str, env: &CloudEnv) -> Result<(), Refusal> {
    let names: BTreeSet<String> = secrets_of(st, scope)
        .await?
        .into_iter()
        .map(|(_, n)| n.name)
        .collect();
    env.validate(&names).map_err(bad)
}

fn next(claims: &Claims, env: CloudEnv, note: String) -> Saved {
    Saved {
        env,
        by: claims.display_name(),
        at: chrono::Utc::now().to_rfc3339(),
        note,
        ..Default::default()
    }
}

/// PUT /api/cloud-env `{repo?, env, version}`: saves the list and, for a
/// repository, builds it. Runs go on with the last one that worked until
/// the new one does.
pub async fn put(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Json(body): Json<SaveBody>,
) -> Reply {
    let scope = scope(&state, &claims, body.repo.trim()).await?;
    let st = store(&state, &claims);
    checked(&st, &scope, &body.env).await?;
    let saved = st
        .save(&scope, next(&claims, body.env, String::new()), body.version)
        .await
        .map_err(unsaved)?;
    audit(
        &state,
        &claims,
        format!("Saved {} (version {})", called(&scope), saved.version),
    )
    .await;
    after_save(&state, &claims, &scope).await?;
    view(&st, &scope).await
}

/// DELETE /api/cloud-env?repo=&id=<version>: runs work as they do with
/// nothing saved. The history stays.
pub async fn delete(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Query(of): Query<Of>,
) -> Reply {
    let scope = scope(&state, &claims, &of.repo).await?;
    let st = store(&state, &claims);
    let was: u64 = of
        .id
        .parse()
        .map_err(|_| bad("Name the version you were looking at."))?;
    let gone = Saved {
        off: true,
        ..next(&claims, CloudEnv::default(), "Removed".into())
    };
    st.save(&scope, gone, was).await.map_err(unsaved)?;
    audit(&state, &claims, format!("Removed {}", called(&scope))).await;
    after_save(&state, &claims, &scope).await?;
    view(&st, &scope).await
}

/// GET /api/cloud-env/history?repo=
pub async fn history(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Query(of): Query<Of>,
) -> Reply {
    let scope = scope(&state, &claims, &of.repo).await?;
    let versions = store(&state, &claims)
        .history(&scope)
        .await
        .map_err(|e| internal("Failed to read a cloud environment's history", e))?;
    Ok(Json(json!({ "versions": versions })))
}

/// POST /api/cloud-env/restore `{repo?, to, version}`: saves an earlier
/// version again, as a new one.
pub async fn restore(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Json(body): Json<SaveBody>,
) -> Reply {
    let scope = scope(&state, &claims, body.repo.trim()).await?;
    let st = store(&state, &claims);
    let old = st
        .version(&scope, body.to)
        .await
        .map_err(|e| internal("Failed to read a cloud environment's version", e))?
        .ok_or_else(|| fail(StatusCode::NOT_FOUND, "There's no such version."))?;
    if !old.off {
        checked(&st, &scope, &old.env).await?;
    }
    let back = Saved {
        off: old.off,
        ..next(
            &claims,
            old.env,
            format!("Went back to version {}", body.to),
        )
    };
    st.save(&scope, back, body.version).await.map_err(unsaved)?;
    audit(
        &state,
        &claims,
        format!("Took {} back to version {}", called(&scope), body.to),
    )
    .await;
    after_save(&state, &claims, &scope).await?;
    view(&st, &scope).await
}

/// A repository's new list is built at once. The team's default reaches
/// each repository with its next run, which finds it changed.
async fn after_save(state: &AppState, claims: &Claims, scope: &str) -> Result<(), Refusal> {
    if scope == TEAM {
        return Ok(());
    }
    let env = store(state, claims)
        .effective(scope)
        .await
        .map_err(|e| internal("Failed to read a cloud environment", e))?;
    if let Some(env) = env.filter(CloudEnv::prepares) {
        queue(state, claims, scope, env, false).await?;
    }
    Ok(())
}

async fn queue(
    state: &AppState,
    claims: &Claims,
    repo: &str,
    env: CloudEnv,
    trial: bool,
) -> Result<Build, Refusal> {
    let b = Build {
        id: ulid::Ulid::new().to_string(),
        team: claims.team_id.clone(),
        repo: repo.to_string(),
        env,
        trial,
        by: claims.display_name(),
        at: chrono::Utc::now().to_rfc3339(),
        ..Default::default()
    };
    store(state, claims)
        .put_build(&b)
        .await
        .map_err(|e| internal("Failed to record a cloud environment build", e))?;
    let msg = crate::models::WorkerMessage::CloudEnvBuild(CloudEnvBuildMessage {
        team_id: claims.team_id.clone(),
        repo: repo.to_string(),
        build: b.id.clone(),
    });
    let body = serde_json::to_string(&msg)
        .map_err(|e| internal("A cloud environment build has no message", e))?;
    state
        .sqs
        .send_message()
        .queue_url(&state.config.ticket_queue_url)
        .message_body(body)
        .send()
        .await
        .map_err(|e| internal("Failed to queue a cloud environment build", e))?;
    Ok(b)
}

/// POST /api/cloud-env/try `{repo, env}`: builds a list without saving it.
pub async fn try_it(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Json(body): Json<SaveBody>,
) -> Reply {
    let repo = repo_scope(&state, &claims, body.repo.trim()).await?;
    let st = store(&state, &claims);
    checked(&st, &repo, &body.env).await?;
    let read = |e| internal("Failed to read a cloud environment", e);
    let now = chrono::Utc::now().timestamp();
    let waiting = st
        .builds(&repo)
        .await
        .map_err(read)?
        .iter()
        .any(|b| b.trial && !b.stage.is_over() && fresh(&b.at, now));
    if waiting || st.state(&repo).await.map_err(read)?.is_building(now) {
        return Err(fail(
            StatusCode::CONFLICT,
            "This repository's environment is being built now. Try again when it's done.",
        ));
    }
    let default = st
        .saved(TEAM)
        .await
        .map_err(read)?
        .filter(|s| !s.off)
        .map(|s| s.env)
        .unwrap_or_default();
    let env = body.env.over(&default);
    if !env.prepares() {
        return Err(bad(
            "There's nothing to try yet. Add a step, a service or a version.",
        ));
    }
    let b = queue(&state, &claims, &repo, env, true).await?;
    audit(&state, &claims, format!("Tried {}", called(&repo))).await;
    Ok(Json(json!({ "build": build_view(&b) })))
}

fn fresh(at: &str, now: i64) -> bool {
    chrono::DateTime::parse_from_rfc3339(at)
        .is_ok_and(|t| now - t.timestamp() < cloud_env::store::BUILD_LIMIT_SECS)
}

/// GET /api/cloud-env/build?repo=&id=
pub async fn build(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Query(of): Query<Of>,
) -> Reply {
    let repo = repo_scope(&state, &claims, &of.repo).await?;
    let b = store(&state, &claims)
        .build(&repo, &of.id)
        .await
        .map_err(|e| internal("Failed to read a cloud environment build", e))?
        .ok_or_else(|| fail(StatusCode::NOT_FOUND, "There's no such build."))?;
    Ok(Json(json!({ "build": build_view(&b) })))
}

#[derive(Deserialize)]
pub struct SecretBody {
    #[serde(default)]
    pub repo: String,
    pub name: String,
    pub value: String,
}

/// PUT /api/cloud-env/secrets `{repo?, name, value}`
pub async fn put_secret(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Json(body): Json<SecretBody>,
) -> Reply {
    let scope = scope(&state, &claims, body.repo.trim()).await?;
    let name = body.name.trim();
    cloud_env::check_name(name).map_err(bad)?;
    cloud_env::check_secret(&body.value).map_err(bad)?;
    let st = store(&state, &claims);
    let have = st
        .secret_names(&scope)
        .await
        .map_err(|e| internal("Failed to read the saved secrets", e))?;
    if have.len() >= MAX_SECRETS && !have.iter().any(|n| n.name == name) {
        return Err(bad(format!("At most {MAX_SECRETS} secrets.")));
    }
    st.put_secret(
        &super::alerts::cipher(&state),
        &scope,
        name,
        &body.value,
        &claims.display_name(),
    )
    .await
    .map_err(|e| internal("Failed to save a cloud environment secret", e))?;
    audit(
        &state,
        &claims,
        format!("Saved the secret {name} for {}", called(&scope)),
    )
    .await;
    view(&st, &scope).await
}

/// DELETE /api/cloud-env/secrets?repo=&name=
pub async fn delete_secret(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Query(of): Query<Of>,
) -> Reply {
    let scope = scope(&state, &claims, &of.repo).await?;
    cloud_env::check_name(&of.name).map_err(bad)?;
    let st = store(&state, &claims);
    let used = st
        .saved(&scope)
        .await
        .map_err(|e| internal("Failed to read a cloud environment", e))?
        .filter(|s| !s.off)
        .and_then(|s| {
            s.env
                .steps
                .into_iter()
                .find(|x| x.secrets.contains(&of.name))
        });
    if let Some(step) = used {
        return Err(fail(
            StatusCode::CONFLICT,
            &format!(
                "The step \"{}\" uses {}. Take it off the step first.",
                step.name, of.name
            ),
        ));
    }
    st.delete_secret(&scope, &of.name)
        .await
        .map_err(|e| internal("Failed to remove a cloud environment secret", e))?;
    audit(
        &state,
        &claims,
        format!("Removed the secret {} from {}", of.name, called(&scope)),
    )
    .await;
    view(&st, &scope).await
}

// ─── the proposal ───────────────────────────────────────────────────────────

async fn github(state: &AppState, token: &str, path: &str) -> Result<Option<Value>, String> {
    let r = state
        .http
        .get(format!("{}{path}", super::local_runs::github_api()))
        .bearer_auth(token)
        .header("Accept", "application/vnd.github+json")
        .header("User-Agent", "coderhelm")
        .timeout(std::time::Duration::from_secs(15))
        .send()
        .await
        .map_err(|e| e.without_url().to_string())?;
    if r.status() == StatusCode::NOT_FOUND {
        return Ok(None);
    }
    if !r.status().is_success() {
        return Err(format!("GitHub answered {}", r.status()));
    }
    r.json()
        .await
        .map(Some)
        .map_err(|e| e.without_url().to_string())
}

async fn text(state: &AppState, token: &str, repo: &str, p: &str, at: &str) -> Option<String> {
    use base64::Engine;
    let path = format!(
        "/repos/{repo}/contents/{}?ref={at}",
        common::repo_read::path_url(p)
    );
    let v = github(state, token, &path).await.ok()??;
    let b64: String = v["content"].as_str()?.split_whitespace().collect();
    let bytes = base64::engine::general_purpose::STANDARD.decode(b64).ok()?;
    String::from_utf8(bytes).ok()
}

async fn read_proposal(state: &AppState, team: &str, repo: &str) -> Result<Value, String> {
    let install = super::graph::installation_id(state, team)
        .await
        .ok_or("the team has no GitHub App installation")?;
    let token = super::local_runs::installation_token(state, install).await?;
    let gone = || "the repository can't be read".to_string();
    let meta = github(state, &token, &format!("/repos/{repo}"))
        .await?
        .ok_or_else(gone)?;
    let branch = meta["default_branch"].as_str().ok_or_else(gone)?;
    let tree = github(
        state,
        &token,
        &format!(
            "/repos/{repo}/git/trees/{}?recursive=1",
            urlencoding::encode(branch)
        ),
    )
    .await?
    .ok_or_else(gone)?;
    let at = urlencoding::encode(branch).to_string();
    let paths: Vec<String> = tree["tree"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|e| e["type"] == "blob")
        .filter_map(|e| e["path"].as_str().map(str::to_string))
        .collect();
    let mut workflows = Vec::new();
    for p in paths
        .iter()
        .filter(|p| {
            p.starts_with(".github/workflows/") && (p.ends_with(".yml") || p.ends_with(".yaml"))
        })
        .take(WORKFLOWS_READ)
    {
        if let Some(t) = text(state, &token, repo, p, &at).await {
            workflows.push((p.clone(), t));
        }
    }
    let dir = common::test_env::from_workflows_for(&workflows, &paths, &[])
        .map(|e| e.dir)
        .unwrap_or_default();
    let mut files = std::collections::HashMap::new();
    for p in propose::files_to_read(&paths, &dir) {
        if let Some(t) = text(state, &token, repo, &p, &at).await {
            files.insert(p, t);
        }
    }
    let proposal = propose::propose(&workflows, &paths, &[], &|p| files.get(p).cloned());
    Ok(json!({ "proposal": proposal, "branch": branch }))
}

/// GET /api/cloud-env/proposal?repo=: what CoderHelm reads from the
/// repository's own files. Nothing is saved or started.
pub async fn proposal(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Query(of): Query<Of>,
) -> Reply {
    let repo = repo_scope(&state, &claims, &of.repo).await?;
    read_proposal(&state, &claims.team_id, &repo)
        .await
        .map(Json)
        .map_err(|e| {
            error!(team_id = %claims.team_id, error = %e, "A cloud environment couldn't be proposed");
            fail(
                StatusCode::BAD_GATEWAY,
                "CoderHelm couldn't read the repository from GitHub. Try again in a minute.",
            )
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_repository_is_an_owner_and_a_name() {
        assert!(repo_name("fernway/shop.web").is_ok());
        for r in [
            "", "fernway", "*", "a/b/c", "../x", "a/..", "a b/c", "a/b#c", "a/b?x",
        ] {
            assert!(repo_name(r).is_err(), "{r}");
        }
    }

    #[test]
    fn a_build_is_shown_without_what_only_the_worker_needs() {
        let v = build_view(&Build {
            team: "TEAM#a".into(),
            sandbox: "project:1".into(),
            fingerprint: "f".into(),
            ..Default::default()
        });
        let s = v.to_string();
        assert!(!s.contains("TEAM#a") && !s.contains("project:1") && !s.contains("fingerprint"));
    }

    #[test]
    fn a_try_left_waiting_too_long_doesnt_block_the_next() {
        let now = chrono::Utc::now();
        let old = now - chrono::Duration::hours(2);
        assert!(fresh(&now.to_rfc3339(), now.timestamp()));
        assert!(!fresh(&old.to_rfc3339(), now.timestamp()));
        assert!(!fresh("", now.timestamp()));
    }
}
