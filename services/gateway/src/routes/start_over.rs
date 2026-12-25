//! Whether Start over may throw a run's branch away. GitHub says whose
//! commits are on it, and the ticket's runs say whether a person's changes
//! were put there for them: a branch that holds a person's work stays, with
//! its pull request, and the answer says whose it is and what works instead.

use common::branch_commits::{more_ahead, not_all_by, people, TOO_MANY};
use common::local_runs::given;
use serde_json::Value;
use tracing::warn;

use super::local_runs::session::gh_get;
use super::local_runs::{github_api, installation_token};
use super::trigger_gate::{field, Item};
use crate::AppState;

/// A run's branch and pull request, as its record names them.
pub(super) struct Work<'a> {
    pub installation_id: u64,
    pub repo: &'a str,
    pub branch: &'a str,
    pub pr: u64,
    /// Retry goes on from an open pull request's head.
    pub retry_works: bool,
}

/// The branch may go while it is still at this commit; `None` when there is
/// no branch.
pub(super) type MayGo = Option<String>;

/// Why it may not.
#[derive(Debug, PartialEq)]
pub(super) enum Stays {
    /// It holds a person's work: the sentence for whoever pressed.
    Theirs(String),
    /// GitHub couldn't be read.
    Unread(String),
}

impl Work<'_> {
    /// Asks GitHub whose work the branch holds. `runs`: the ticket's.
    pub(super) async fn may_go(&self, state: &AppState, runs: &[Item]) -> Result<MayGo, Stays> {
        if self.branch.is_empty() && self.pr == 0 {
            return Ok(None);
        }
        let token = installation_token(state, self.installation_id).await;
        let token = token.map_err(Stays::Unread)?;
        let ask = |path: String| {
            let token = token.clone();
            async move {
                match gh_get(state, &token, &path, false).await {
                    Ok((200, v)) => Ok(Some(v)),
                    Ok((404, _)) => Ok(None),
                    Ok((code, _)) => Err(Stays::Unread(format!("GitHub answered {code}"))),
                    Err(e) => Err(Stays::Unread(e)),
                }
            }
        };
        let repo = self.repo;
        let pr = match self.pr {
            0 => None,
            n => ask(format!("/repos/{repo}/pulls/{n}")).await?,
        };
        let text = |p: &str| {
            let v = pr.as_ref().and_then(|v| v.pointer(p));
            v.and_then(Value::as_str).unwrap_or("").to_string()
        };
        // A record without its branch still has its pull request's.
        let branch = match self.branch {
            "" => text("/head/ref"),
            b => b.to_string(),
        };
        if branch.is_empty() {
            return Ok(None);
        }
        let Some(at) = ask(format!("/repos/{repo}/git/ref/heads/{branch}")).await? else {
            return Ok(None);
        };
        let at = at["object"]["sha"].as_str().unwrap_or("").to_string();
        if at.is_empty() {
            return Err(Stays::Unread("GitHub named no commit".into()));
        }
        let open = text("/state") == "open" && text("/head/ref") == branch;
        if let Some(who) = taken_on(runs, &branch) {
            return Err(Stays::Theirs(self.kept(&branch, &[who], open)));
        }
        let mut ahead = None;
        let base = text("/base/ref");
        if !base.is_empty() {
            ahead = compare(&ask, repo, &base, &at).await?;
        }
        // No pull request, or what it was stacked on is gone.
        if ahead.is_none() {
            let r = ask(format!("/repos/{repo}")).await?.unwrap_or_default();
            let base = r["default_branch"].as_str().unwrap_or("");
            if base.is_empty() {
                return Err(Stays::Unread("GitHub named no default branch".into()));
            }
            ahead = compare(&ask, repo, base, &at).await?;
        }
        let Some(ahead) = ahead else {
            return Err(Stays::Unread("GitHub couldn't compare the branch".into()));
        };
        if ahead.is_empty() {
            return Ok(Some(at));
        }
        let app = app_login(state).await;
        let app = app.ok_or_else(|| Stays::Unread("GitHub didn't name the app".into()))?;
        match not_all_by(&ahead, &app) {
            None => Ok(Some(at)),
            Some(TOO_MANY) => Err(Stays::Theirs(self.kept(&branch, &[], open))),
            Some(_) => Err(Stays::Theirs(self.kept(
                &branch,
                &people(&ahead, &app),
                open,
            ))),
        }
    }

    /// What the page says of a branch that stays. No names: it has more
    /// commits than GitHub lists.
    fn kept(&self, branch: &str, who: &[String], open: bool) -> String {
        let holds = match who {
            [] => "has more commits than GitHub lists, so nobody can tell whose they are".into(),
            [who] => format!("holds work by {who}"),
            [first @ .., last] => format!("holds work by {} and {last}", first.join(", ")),
        };
        let instead = match (open, self.retry_works) {
            (true, true) => "Retry goes on from it.",
            (true, false) => "Comment on the pull request to go on from it.",
            (false, _) => "Open a pull request from it to go on there.",
        };
        format!(
            "`{branch}` {holds}, and Start over would delete it. {instead} To start over without \
             it, rename or delete the branch on GitHub first."
        )
    }

    /// Closes the pull request and deletes the branch, only while it is still
    /// at `at`: `false` when somebody pushed since, and nothing changed.
    pub(super) async fn drop_it(&self, state: &AppState, at: MayGo) -> bool {
        if self.branch.is_empty() && self.pr == 0 {
            return true;
        }
        let token = match installation_token(state, self.installation_id).await {
            Ok(t) => t,
            Err(e) => {
                warn!("reset: could not get installation token: {e}");
                return false;
            }
        };
        let (api, repo) = (github_api(), self.repo);
        if !self.branch.is_empty() {
            let path = format!("/repos/{repo}/git/ref/heads/{}", self.branch);
            let now = match gh_get(state, &token, &path, false).await {
                Ok((200, v)) => v["object"]["sha"].as_str().map(str::to_string),
                Ok((404, _)) => None,
                _ => return false,
            };
            if now.is_some() && now != at {
                return false;
            }
        }
        let gh = |r: reqwest::RequestBuilder| {
            r.bearer_auth(&token)
                .header("Accept", "application/vnd.github+json")
                .header("User-Agent", "Coderhelm-bot")
        };
        // Closed first, so the fresh run doesn't reuse it.
        if self.pr > 0 {
            let r = state
                .http
                .patch(format!("{api}/repos/{repo}/pulls/{}", self.pr));
            let closed = gh(r).json(&serde_json::json!({ "state": "closed" }));
            if let Err(e) = closed.send().await {
                warn!(pr = self.pr, error = %e.without_url(), "reset: the pull request wasn't closed");
            }
        }
        // Deleted, so the run starts from a clean base. Gone already is fine.
        if !self.branch.is_empty() {
            let url = format!("{api}/repos/{repo}/git/refs/heads/{}", self.branch);
            if let Err(e) = gh(state.http.delete(url)).send().await {
                warn!(branch = self.branch, error = %e.without_url(), "reset: the branch wasn't deleted");
            }
        }
        true
    }
}

/// The commits on `head` that `base` doesn't have; `None` when GitHub knows
/// no such base.
async fn compare<F, A>(
    ask: &F,
    repo: &str,
    base: &str,
    head: &str,
) -> Result<Option<Vec<Value>>, Stays>
where
    F: Fn(String) -> A,
    A: std::future::Future<Output = Result<Option<Value>, Stays>>,
{
    let mut ahead = Vec::new();
    for page in 1.. {
        let path = format!("/repos/{repo}/compare/{base}...{head}?per_page=100&page={page}");
        let Some(v) = ask(path).await? else {
            return Ok(None);
        };
        if !more_ahead(&mut ahead, &v).map_err(Stays::Unread)? {
            break;
        }
    }
    Ok(Some(ahead))
}

/// Who took over a run that worked on `branch`: their changes may have been
/// put there for them, so the commits alone don't say it.
fn taken_on(runs: &[Item], branch: &str) -> Option<String> {
    let on = |r: &&Item| {
        let taken = !field(r, "local_taken_over_by").is_empty();
        taken
            && ["branch", "kept_branch", given::BRANCH]
                .iter()
                .any(|k| field(r, k) == branch)
    };
    runs.iter()
        .find(on)
        .map(|r| match field(r, "runner_person_name") {
            "" => "somebody on the team".to_string(),
            name => name.to_string(),
        })
}

/// The app's name on its own commits.
async fn app_login(state: &AppState) -> Option<String> {
    if cfg!(test) {
        return Some("coderhelm[bot]".into());
    }
    if common::hybrid::client::github_via_broker(&state.secrets.github_private_key) {
        return common::hybrid::client::bot_login();
    }
    let slug = crate::auth::github_app::app_slug(state).await?;
    Some(format!("{slug}[bot]"))
}
