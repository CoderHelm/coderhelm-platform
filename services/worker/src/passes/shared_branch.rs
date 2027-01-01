//! Branches others work from: CoderHelm never brings a pull request's base
//! into one. A pull request may come from such a branch (`main` into
//! `feature`, `develop` into `main`). Updating it would put the base's
//! commits on a branch nobody approved them for, so a person does it.
//!
//! Every way that brings a base in asks here first. An answer that can't be
//! read is an error, and nothing is written.

use crate::clients::github::GitHubClient;
use crate::models::TicketMessage;
use crate::WorkerState;
use aws_sdk_dynamodb::types::AttributeValue;
use common::git_conventions::DEFAULT_BRANCH_PREFIX;
use common::shared_names;
use serde_json::Value;

type Error = Box<dyn std::error::Error + Send + Sync>;

/// Why a branch is shared.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Why {
    Default,
    /// The team's setting names it as the branch releases come from.
    Releases,
    /// Its name is one teams keep.
    Kept,
    Protected,
    /// The open pull request that merges into it.
    BaseOf(u64),
    /// GitHub doesn't let CoderHelm read what it is.
    Unread,
}

/// The refusal: nothing was written to `branch`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SharedBranch {
    pub branch: String,
    pub why: Why,
}

impl std::fmt::Display for SharedBranch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "`{}` is {}, and CoderHelm doesn't update a shared branch",
            self.branch, self.why
        )
    }
}

impl std::error::Error for SharedBranch {}

impl std::fmt::Display for Why {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Why::Default => "the repository's default branch",
            Why::Releases => "the branch the team releases from",
            Why::Kept => "a branch teams release or work from",
            Why::Protected => "protected on GitHub",
            Why::Unread => "a branch whose rules CoderHelm can't read",
            Why::BaseOf(n) => return write!(f, "the base of pull request #{n}"),
        })
    }
}

impl SharedBranch {
    /// With who brings `base` in instead.
    pub fn for_a_person(&self, base: &str) -> String {
        format!("{self}: a person merges `{base}` into it")
    }
}

/// Whether CoderHelm made the branch, by its own prefix.
fn own_name(branch: &str) -> bool {
    branch.starts_with(DEFAULT_BRANCH_PREFIX) || branch.starts_with("coderhelm-")
}

/// Refuses a branch that is shared, or that can't be told from one.
pub(crate) async fn check(
    state: &WorkerState,
    github: &GitHubClient,
    team: &str,
    owner: &str,
    repo: &str,
    branch: &str,
) -> Result<(), Error> {
    judge(state, github, (team, owner, repo), branch, own_name(branch)).await
}

/// [`check`] for a run's ticket: the branch the team's naming gives that
/// ticket is CoderHelm's before any run record names it.
pub(crate) async fn check_for(
    state: &WorkerState,
    github: &GitHubClient,
    msg: &TicketMessage,
    branch: &str,
) -> Result<(), Error> {
    let named = own_name(branch) || named_for(state, msg, branch).await;
    let at = (&*msg.team_id, &*msg.repo_owner, &*msg.repo_name);
    judge(state, github, at, branch, named).await
}

async fn judge(
    state: &WorkerState,
    github: &GitHubClient,
    at: (&str, &str, &str),
    branch: &str,
    named: bool,
) -> Result<(), Error> {
    let why = match why_shared(state, github, at, branch, named).await {
        // Asked again, GitHub would say the same.
        Err(e) if answered_no(&*e) => {
            tracing::warn!(branch, error = %e, "Whether the branch is shared can't be read");
            Some(Why::Unread)
        }
        other => other?,
    };
    match why {
        Some(why) => Err(Box::new(SharedBranch {
            branch: branch.into(),
            why,
        })),
        None => Ok(()),
    }
}

/// The default branch, the release branch and a kept name come first,
/// whoever made the branch. A branch CoderHelm made is then its own: it
/// stacks its work and keeps it up to date, also where a team protects every
/// branch or names CoderHelm's like a release. Only then the other signs.
async fn why_shared(
    state: &WorkerState,
    github: &GitHubClient,
    (team, owner, repo): (&str, &str, &str),
    branch: &str,
    named: bool,
) -> Result<Option<Why>, Error> {
    if branch.is_empty() {
        return Err("no branch to bring the base into".into());
    }
    if github.is_default_branch(owner, repo, branch).await? {
        return Ok(Some(Why::Default));
    }
    let settings = (&state.dynamo, &*state.config.settings_table_name);
    if released_from(settings, team, owner, repo).await?.as_deref() == Some(branch) {
        return Ok(Some(Why::Releases));
    }
    if shared_names::kept(branch) {
        return Ok(Some(Why::Kept));
    }
    if made_here(state, github, (team, owner, repo), branch, named).await? {
        return Ok(None);
    }
    if shared_names::of_a_kind(branch) {
        return Ok(Some(Why::Kept));
    }
    if protected_itself(github, owner, repo, branch).await? {
        return Ok(Some(Why::Protected));
    }
    let into = github.open_pull_into(owner, repo, branch).await?;
    Ok(into.map(Why::BaseOf))
}

/// A plain no from GitHub, which another try won't change.
fn answered_no(e: &(dyn std::error::Error + Send + Sync + 'static)) -> bool {
    let text = e.to_string();
    crate::clients::github::rate_limited(e).is_none()
        && ["(400 ", "(403 ", "(404 ", "(410 ", "(422 "]
            .iter()
            .any(|s| text.contains(s))
}

/// Whether the team's naming gives `branch` to this ticket (a retry or a
/// second repository adds an ending).
async fn named_for(state: &WorkerState, msg: &TicketMessage, branch: &str) -> bool {
    if msg.ticket_id.is_empty() {
        return false;
    }
    super::load_git_conventions(state, &msg.team_id, &msg.ticket_id)
        .await
        .branch_candidates(&super::ticket_tokens(msg), "")
        .iter()
        .any(|c| {
            branch
                .strip_prefix(c.as_str())
                .is_some_and(|end| end.is_empty() || end.starts_with('-'))
        })
}

/// Whether CoderHelm made the branch. Its open pull request decides: a run
/// can be told to work on a person's, and has that branch then. Without one,
/// its name does (`named`), or a run of the team that has it.
async fn made_here(
    state: &WorkerState,
    github: &GitHubClient,
    (team, owner, repo): (&str, &str, &str),
    branch: &str,
    named: bool,
) -> Result<bool, Error> {
    if let Some(open) = github.find_open_pr_for_branch(owner, repo, branch).await? {
        let who = &open["user"];
        return Ok(who["type"] == "Bot" && super::is_own_login(who["login"].as_str().unwrap_or("")));
    }
    Ok(named || made_by_a_run(state, team, owner, repo, branch).await?)
}

/// Whether a run of the team has `branch`, other than one that keeps a
/// person's pull request ready.
async fn made_by_a_run(
    state: &WorkerState,
    team: &str,
    owner: &str,
    repo: &str,
    branch: &str,
) -> Result<bool, Error> {
    let s = |v: &str| AttributeValue::S(v.to_string());
    let query = state
        .dynamo
        .query()
        .table_name(&state.config.runs_table_name)
        .index_name("repo-index")
        .key_condition_expression("team_repo = :tr")
        .filter_expression(format!(
            "(branch = :b OR local_branch = :b) AND {}",
            common::pr_care::NOT_KEPT
        ))
        .expression_attribute_values(":tr", s(&format!("{team}#{owner}/{repo}")))
        .expression_attribute_values(":b", s(branch))
        .scan_index_forward(false);
    let run = common::paged::query_first_match(query, common::paged::run_id_of).await;
    Ok(run.map_err(|e| e.to_string())?.is_some())
}

/// Whether the branch is protected as itself: by a rule that names it (or
/// some branches, not nearly every one), or by one that takes no push
/// without a pull request. A rule there whose reach can't be read counts.
async fn protected_itself(
    github: &GitHubClient,
    owner: &str,
    repo: &str,
    branch: &str,
) -> Result<bool, Error> {
    let rules = match github.branch_rules(owner, repo, branch).await {
        // The plan has no rules at all.
        Err(e) if e.to_string().contains("Upgrade to GitHub") => Value::Null,
        other => other?,
    };
    let mut sets = std::collections::BTreeSet::new();
    for rule in rules.as_array().into_iter().flatten() {
        if matches!(rule["type"].as_str(), Some("pull_request" | "update")) {
            return Ok(true);
        }
        match rule["ruleset_id"].as_u64() {
            Some(id) => sets.insert(id),
            None => return Ok(true),
        };
    }
    for id in sets {
        let set = match github.ruleset(owner, repo, id).await {
            Err(e) if answered_no(&*e) => return Ok(true),
            other => other?,
        };
        let names = set["conditions"]["ref_name"]["include"].as_array();
        let on = names
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .filter(|p| *p == "~ALL" || common::preview::glob(plain(p), branch));
        if !on.clone().any(catch_all) || !on.clone().all(catch_all) {
            return Ok(true);
        }
    }
    let Some(b) = github.branch_read(owner, repo, branch).await? else {
        return Ok(false);
    };
    // Off here, the protection is a ruleset's, read above.
    if b["protected"] != true || b["protection"]["enabled"] == false {
        return Ok(false);
    }
    let rule = match github.classic_rule(owner, repo, branch).await {
        // The app may not read it.
        Err(e) if e.to_string().contains("not accessible") || answered_no(&*e) => return Ok(true),
        other => other?,
    };
    let takes_pushes = ["requiresApprovingReviews", "restrictsPushes", "lockBranch"]
        .iter()
        .all(|k| rule[k] == false);
    Ok(!takes_pushes || !rule["pattern"].as_str().is_some_and(catch_all))
}

fn plain(pattern: &str) -> &str {
    pattern.strip_prefix("refs/heads/").unwrap_or(pattern)
}

/// Pure: whether a rule's pattern takes in nearly every branch: all of
/// them, or all of the kind work is done on (`feature/*`).
fn catch_all(pattern: &str) -> bool {
    let p = plain(pattern);
    let any = |p: &str| p.contains('*') && p.chars().all(|c| matches!(c, '*' | '/'));
    p == "~ALL"
        || any(p)
        || p.split_once('/').is_some_and(|(kind, rest)| {
            any(rest)
                && [
                    "feature", "features", "feat", "fix", "bugfix", "chore", "task",
                ]
                .contains(&kind)
        })
}

/// [`check`] on the head of a pull request. One from a fork is none of the
/// repository's branches.
pub(crate) async fn of_pull(
    state: &WorkerState,
    github: &GitHubClient,
    team: &str,
    pr: &Value,
) -> Result<(), Error> {
    let s = |p: &str| pr.pointer(p).and_then(Value::as_str).unwrap_or("");
    let (head, base) = (s("/head/repo/full_name"), s("/base/repo/full_name"));
    let Some((owner, repo)) = base.split_once('/') else {
        return Err("GitHub didn't say which repository the pull request is in".into());
    };
    if head != base {
        return Ok(());
    }
    check(state, github, team, owner, repo, s("/head/ref")).await
}

/// [`check`] on the branch of a run's pull request.
pub(crate) async fn of_run(
    state: &WorkerState,
    team: &str,
    installation: u64,
    run: &str,
) -> Result<(), Error> {
    let row = state
        .dynamo
        .get_item()
        .table_name(&state.config.runs_table_name)
        .key("team_id", AttributeValue::S(team.into()))
        .key("run_id", AttributeValue::S(run.into()))
        .send()
        .await
        .map_err(|e| aws_sdk_dynamodb::error::DisplayErrorContext(e).to_string())?
        .item
        .ok_or("the run is gone")?;
    let repo = row.get("repo").and_then(|v| v.as_s().ok());
    let number = row.get("pr_number").and_then(|v| v.as_n().ok());
    let number = number.and_then(|n| n.parse::<u64>().ok()).unwrap_or(0);
    let (owner, repo) = repo
        .and_then(|r| r.split_once('/'))
        .filter(|_| number > 0)
        .ok_or("the run names no pull request")?;
    let github = GitHubClient::new(
        &state.secrets.github_app_id,
        &state.secrets.github_private_key,
        installation,
        &state.http,
    )?;
    let pr = github.get_pull_request(owner, repo, number).await?;
    of_pull(state, &github, team, &pr).await
}

/// The reply to a person who asked for the update.
pub(crate) fn reply(e: &(dyn std::error::Error + Send + Sync + 'static), base: &str) -> String {
    match e.downcast_ref::<SharedBranch>() {
        Some(s) => format!("{}.", s.for_a_person(base)),
        None => format!(
            "CoderHelm couldn't read whether others work from this branch, so it didn't merge \
             `{base}` into it. Ask again in a moment."
        ),
    }
}

/// The branch the team's settings name for the repository's releases.
pub(crate) async fn released_from(
    (dynamo, settings): (&aws_sdk_dynamodb::Client, &str),
    team: &str,
    owner: &str,
    repo: &str,
) -> Result<Option<String>, Error> {
    let sk = format!("REVIEW_CONFIG#REPO#{owner}/{repo}");
    let row = dynamo
        .get_item()
        .table_name(settings)
        .key("pk", AttributeValue::S(team.into()))
        .key("sk", AttributeValue::S(sk))
        .projection_expression("#b")
        .expression_attribute_names("#b", "release_notes_branch")
        .send()
        .await
        .map_err(|e| aws_sdk_dynamodb::error::DisplayErrorContext(e).to_string())?;
    Ok(row
        .item
        .and_then(|i| {
            Some(
                i.get("release_notes_branch")?
                    .as_s()
                    .ok()?
                    .trim()
                    .to_string(),
            )
        })
        .filter(|b| !b.is_empty()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_rule_for_nearly_every_branch_is_told_from_one_by_name() {
        for p in [
            "~ALL",
            "*",
            "**",
            "**/*",
            "refs/heads/*",
            "refs/heads/**/*",
            "refs/heads/feature/*",
            "fix/**",
        ] {
            assert!(catch_all(p), "{p}");
        }
        for p in [
            "release-7",
            "refs/heads/release-*",
            "release/*",
            "team/*",
            "~DEFAULT_BRANCH",
            "",
        ] {
            assert!(!catch_all(p), "{p}");
        }
    }
}
