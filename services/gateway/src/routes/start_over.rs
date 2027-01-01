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
        let r = ask(format!("/repos/{repo}")).await?.unwrap_or_default();
        let default = r["default_branch"].as_str().unwrap_or("");
        if default.is_empty() {
            return Err(Stays::Unread("GitHub named no default branch".into()));
        }
        if branch == default {
            return Err(Stays::Theirs(format!(
                "`{branch}` is the repository's default branch, and Start over would delete it. \
                 Nothing changed."
            )));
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
            ahead = compare(&ask, repo, default, &at).await?;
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
    /// at `at`. When GitHub does either not, it stops there: the sentence for
    /// whoever pressed.
    pub(super) async fn drop_it(&self, state: &AppState, at: MayGo) -> Result<(), String> {
        const MOVED: &str = "The branch changed on GitHub just now, or couldn't be read, so \
                             nothing was deleted. Try again.";
        if self.branch.is_empty() && self.pr == 0 {
            return Ok(());
        }
        let token = match installation_token(state, self.installation_id).await {
            Ok(t) => t,
            Err(e) => {
                warn!("reset: could not get installation token: {e}");
                return Err(MOVED.into());
            }
        };
        let (api, repo) = (github_api(), self.repo);
        // Where the branch is, `None` when there is none.
        let look = || async {
            let path = format!("/repos/{repo}/git/ref/heads/{}", self.branch);
            match gh_get(state, &token, &path, false).await {
                Ok((200, v)) => Ok(v["object"]["sha"].as_str().map(str::to_string)),
                Ok((404, _)) => Ok(None),
                _ => Err(()),
            }
        };
        let mut there = None;
        if !self.branch.is_empty() {
            there = look().await.map_err(|()| MOVED)?;
            if there.is_some() && there != at {
                return Err(MOVED.into());
            }
        }
        // What GitHub says to a change.
        let gh = |r: reqwest::RequestBuilder| {
            let r = r
                .bearer_auth(&token)
                .header("Accept", "application/vnd.github+json")
                .header("User-Agent", "Coderhelm-bot");
            async move {
                match r.send().await {
                    Ok(r) => Ok(r.status()),
                    Err(e) => Err(e.without_url().to_string()),
                }
            }
        };
        // Closed first, so the fresh run doesn't reuse it; one somebody
        // closed or merged is left as it is.
        let mut open = self.pr > 0;
        if open {
            let path = format!("/repos/{repo}/pulls/{}", self.pr);
            open = match gh_get(state, &token, &path, false).await {
                Ok((200, v)) => v["state"] != "closed",
                Ok((404, _)) => false,
                _ => true,
            };
        }
        if open {
            let r = state
                .http
                .patch(format!("{api}/repos/{repo}/pulls/{}", self.pr));
            let closed = gh(r.json(&serde_json::json!({ "state": "closed" }))).await;
            // None there is as good as closed.
            if !matches!(closed, Ok(s) if s.is_success() || s.as_u16() == 404) {
                warn!(
                    pr = self.pr,
                    ?closed,
                    "reset: the pull request wasn't closed"
                );
                return Err(format!(
                    "GitHub didn't close pull request #{}, so nothing was deleted or started. \
                     Try again, or close it on GitHub first.",
                    self.pr
                ));
            }
        }
        // Deleted, so the run starts from a clean base. Gone already is fine.
        if there.is_some() {
            let url = format!("{api}/repos/{repo}/git/refs/heads/{}", self.branch);
            let gone = gh(state.http.delete(url)).await;
            if !matches!(gone, Ok(s) if s.is_success()) && look().await != Ok(None) {
                warn!(
                    branch = self.branch,
                    ?gone,
                    "reset: the branch wasn't deleted"
                );
                let closed = match self.pr {
                    0 => String::new(),
                    n => format!("Pull request #{n} is closed, but "),
                };
                return Err(format!(
                    "{closed}GitHub didn't delete `{}`, so no new run started. Try again, or \
                     delete the branch on GitHub first.",
                    self.branch
                ));
            }
        }
        Ok(())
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
