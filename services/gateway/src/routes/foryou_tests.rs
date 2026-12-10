//! The "tests in repo" signal of For you's fit bands, read from the
//! repository itself: its file tree on the default branch (test files) and
//! its workflow files (the test command CI runs, `common::test_env`).
//! Through the team's GitHub app, kept ten minutes per installation and
//! repository ([`TESTS`]).

use std::collections::BTreeMap;
use std::sync::{Arc, LazyLock};
use std::time::{Duration, Instant};

use base64::Engine as _;
use common::foryou::RepoTests;
use serde_json::Value;

use super::run_checks::{read_key, TtlCache};
use crate::AppState;

const KEEP: Duration = Duration::from_secs(600);
/// A failed read is tried again sooner.
const KEEP_FAILED: Duration = Duration::from_secs(60);
/// Workflow files read per repository, at most.
const WORKFLOWS_READ: usize = 8;
/// Repositories read for one page, at most.
pub const REPOS_PER_PAGE: usize = 6;

/// `None`: the repository couldn't be read.
static TESTS: LazyLock<TtlCache<Arc<Option<RepoTests>>>> = LazyLock::new(TtlCache::new);

async fn get(state: &AppState, token: &str, url: &str) -> Option<Value> {
    let r = state
        .http
        .get(url)
        .bearer_auth(token)
        .header("Accept", "application/vnd.github+json")
        .header("User-Agent", "coderhelm")
        .send()
        .await
        .ok()?;
    if !r.status().is_success() {
        return None;
    }
    r.json().await.ok()
}

async fn read(state: &AppState, token: &str, repo: &str) -> Option<RepoTests> {
    let meta = get(
        state,
        token,
        &format!("https://api.github.com/repos/{repo}"),
    )
    .await?;
    let branch = meta["default_branch"].as_str()?.to_string();
    let tree = get(
        state,
        token,
        &format!(
            "https://api.github.com/repos/{repo}/git/trees/{}?recursive=1",
            urlencoding::encode(&branch)
        ),
    )
    .await?;
    let paths: Vec<String> = tree["tree"]
        .as_array()?
        .iter()
        .filter(|e| e["type"] == "blob")
        .filter_map(|e| e["path"].as_str().map(str::to_string))
        .collect();
    let mut workflows: Vec<(String, String)> = Vec::new();
    for p in paths
        .iter()
        .filter(|p| {
            p.starts_with(".github/workflows/") && (p.ends_with(".yml") || p.ends_with(".yaml"))
        })
        .take(WORKFLOWS_READ)
    {
        let Some(f) = get(
            state,
            token,
            &format!(
                "https://api.github.com/repos/{repo}/contents/{p}?ref={}",
                urlencoding::encode(&branch)
            ),
        )
        .await
        else {
            continue;
        };
        let b64: String = f["content"]
            .as_str()
            .unwrap_or_default()
            .chars()
            .filter(|c| !c.is_whitespace())
            .collect();
        if let Ok(bytes) = base64::engine::general_purpose::STANDARD.decode(b64) {
            if let Ok(text) = String::from_utf8(bytes) {
                workflows.push((p.clone(), text));
            }
        }
    }
    Some(common::foryou::repo_tests(&workflows, &paths))
}

/// What each repository holds for tests, for at most [`REPOS_PER_PAGE`] of
/// them; a repository that couldn't be read is left out.
pub async fn for_repos(
    state: &AppState,
    team: &str,
    repos: &[String],
) -> BTreeMap<String, RepoTests> {
    let mut out = BTreeMap::new();
    if repos.is_empty() {
        return out;
    }
    let installation = super::api::get_team_installation_id(state, team)
        .await
        .unwrap_or(0);
    if installation == 0 {
        return out;
    }
    let mut want: Vec<&String> = Vec::new();
    for r in repos.iter().take(REPOS_PER_PAGE) {
        let key = read_key(
            installation,
            &format!("foryou-tests#{}", r.to_ascii_lowercase()),
        );
        match TESTS.get(&key, Instant::now()) {
            Some(hit) => {
                if let Some(t) = hit.as_ref() {
                    out.insert(r.clone(), t.clone());
                }
            }
            None => want.push(r),
        }
    }
    if want.is_empty() {
        return out;
    }
    let Some(token) = super::brain::github_token(state, team).await else {
        return out;
    };
    let read_all = want.iter().map(|r| async {
        let got = read(state, &token, r).await;
        (r.to_string(), got)
    });
    for (repo, got) in futures::future::join_all(read_all).await {
        let key = read_key(
            installation,
            &format!("foryou-tests#{}", repo.to_ascii_lowercase()),
        );
        let keep = if got.is_some() { KEEP } else { KEEP_FAILED };
        TESTS.put(key, Arc::new(got.clone()), keep, Instant::now());
        if let Some(t) = got {
            out.insert(repo, t);
        }
    }
    out
}

// ── Kept per repository ─────────────────────────────────────────────────────

fn doc_of(t: &RepoTests) -> Value {
    serde_json::json!({"command": t.command, "ci": t.ci, "test_paths": t.test_paths})
}

fn tests_of(v: &Value) -> Option<RepoTests> {
    Some(RepoTests {
        command: v["command"].as_str().map(str::to_string),
        ci: v["ci"].as_str()?.to_string(),
        test_paths: v["test_paths"]
            .as_array()?
            .iter()
            .filter_map(|p| p.as_str().map(str::to_string))
            .collect(),
    })
}

/// What each repository holds for tests, from the kept reads only: no GitHub
/// call on the request's path. A repository never read, or read before a push
/// or a CI run touched it, is read again in the background and the team's
/// pages are marked when it lands. The second value says a read is running.
pub async fn kept_for_repos(
    state: &std::sync::Arc<AppState>,
    team: &str,
    repos: &[String],
) -> (BTreeMap<String, RepoTests>, bool) {
    use super::foryou_cache as store;
    let mut out = BTreeMap::new();
    let mut updating = false;
    let t = chrono::Utc::now().timestamp();
    let rows = futures::future::join_all(repos.iter().take(REPOS_PER_PAGE).map(|r| async move {
        let name = r.to_ascii_lowercase().replace('#', "_");
        (
            r,
            name.clone(),
            store::get(state, team, store::KIND_TESTS, &name).await,
        )
    }))
    .await;
    for (repo, name, kept) in rows {
        let held = kept.as_ref().and_then(|k| tests_of(&k.doc));
        if let Some(h) = &held {
            out.insert(repo.clone(), h.clone());
        }
        let current = kept
            .as_ref()
            .is_some_and(|k| !k.dirty && k.age(t) < KEEP.as_secs() as i64);
        if !current {
            updating = true;
            read_in_background(state, team, repo, &name);
        }
    }
    (out, updating)
}

fn read_in_background(state: &std::sync::Arc<AppState>, team: &str, repo: &str, name: &str) {
    use super::foryou_cache as store;
    let (state, team, repo, name) = (
        state.clone(),
        team.to_string(),
        repo.to_string(),
        name.to_string(),
    );
    store::spawn_once(format!("tests#{team}#{name}"), async move {
        let Some(token) = super::brain::github_token(&state, &team).await else {
            return;
        };
        // A repository that can't be read keeps what it had.
        if let Some(t) = read(&state, &token, &repo).await {
            store::put(&state, &team, store::KIND_TESTS, &name, &doc_of(&t)).await;
            store::touch(
                &state,
                &team,
                &[store::KIND_PAGE, store::KIND_NAV],
                None,
                false,
            )
            .await;
        }
    });
}
