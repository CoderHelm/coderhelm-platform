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
