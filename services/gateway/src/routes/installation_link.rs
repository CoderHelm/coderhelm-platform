//! Linking a GitHub installation to a team: the one way it is written, for
//! every path that may do it.
//!
//! Who may is decided by GitHub, never by an id from the browser. Either
//! GitHub just listed the installation for the person's own token (the
//! sign-in, `routes::auth`), or GitHub's signed event says who installed the
//! app and that GitHub account was already verified on one team they run
//! ([`link_for_sender`]). The second needs nothing more from the person, so
//! installing the app is enough however they got to GitHub.
//!
//! Seeing an installation is not enough: GitHub lists one to anybody who can
//! read a single repository in it, an outside collaborator included. An
//! organization's is linked only for someone who is an admin of every
//! repository it holds, so no team ever gets a repository its person doesn't
//! already run.
//!
//! A team uses one installation and keeps it. Another account of the
//! person's gets a team of its own, which they are asked about
//! (`routes::second_team`). The same account installed again takes the old
//! installation's place while no repository is on; so does any other on a
//! self-hosted install, which is one organization.

use std::collections::{BTreeSet, HashMap};

use aws_sdk_dynamodb::types::{AttributeValue, TransactWriteItem, Update};
use serde_json::Value;
use tracing::{info, warn};

use crate::AppState;

type Item = HashMap<String, AttributeValue>;

fn s(v: &str) -> AttributeValue {
    AttributeValue::S(v.to_string())
}

fn text<'a>(i: &'a Item, k: &str) -> &'a str {
    i.get(k)
        .and_then(|v| v.as_s().ok())
        .map_or("", String::as_str)
}

fn number(i: &Item, k: &str) -> Option<u64> {
    match i.get(k)? {
        AttributeValue::N(n) => n.parse().ok(),
        AttributeValue::S(n) => n.parse().ok(),
        _ => None,
    }
}

/// What linking did, for the GitHub page to say.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Linked {
    /// The team has the installation. `repos` is how many GitHub listed;
    /// `None` when the list couldn't be read (Refresh from GitHub reads it).
    Yes { repos: Option<usize> },
    /// Another team has it.
    OtherTeam,
    /// Its GitHub account is on another team's Free plan.
    PlanTaken,
    /// The team is at work with another installation.
    OtherAccount,
    /// GitHub doesn't say the person runs everything the installation holds.
    NotTheirs,
    /// Our own records couldn't be read or written.
    Failed,
}

impl Linked {
    pub fn word(self) -> &'static str {
        match self {
            Linked::Yes { repos: Some(0) } => "linked_empty",
            Linked::Yes { .. } => "linked",
            Linked::OtherTeam | Linked::PlanTaken => "owned_elsewhere",
            Linked::OtherAccount => "other_account",
            Linked::NotTheirs => "not_yours",
            Linked::Failed => "server",
        }
    }
}

/// The installations to try, in order: the one the person just installed and
/// no other; else the one the team has; else the newest first (GitHub's ids
/// only go up).
pub fn to_try(
    visible: &[(u64, String)],
    wanted: Option<u64>,
    current: Option<u64>,
) -> Vec<(u64, String)> {
    if let Some(one) = wanted.or(current.filter(|c| visible.iter().any(|(id, _)| id == c))) {
        return visible
            .iter()
            .filter(|(id, _)| *id == one)
            .cloned()
            .collect();
    }
    let mut all = visible.to_vec();
    all.sort_by_key(|i| std::cmp::Reverse(i.0));
    all
}

/// The team's installation and its account, from its own record.
pub async fn current(state: &AppState, team: &str) -> Result<Option<(u64, String)>, String> {
    let r = state
        .dynamo
        .get_item()
        .table_name(&state.config.teams_table_name)
        .key("team_id", s(team))
        .key("sk", s("META"))
        .consistent_read(true)
        .send()
        .await
        .map_err(|e| common::run_fail::error_text(&e))?;
    Ok(r.item().and_then(|i| {
        Some((
            number(i, "github_installation_id")?,
            text(i, "github_org").to_string(),
        ))
    }))
}

/// Links the first of `visible` the team may have. `None`: GitHub showed none
/// to link.
pub async fn link_one_of(
    state: &AppState,
    team: &str,
    visible: &[(u64, String)],
    wanted: Option<u64>,
    who: GithubWho<'_>,
) -> Option<Linked> {
    let now = match current(state, team).await {
        Ok(c) => c.map(|(id, _)| id),
        Err(e) => {
            warn!(team_id = %team, error = %e, "The team's GitHub installation not read; not linking");
            return Some(Linked::Failed);
        }
    };
    let mut last = None;
    for (id, account) in to_try(visible, wanted, now) {
        // The one the team has was checked when it was linked.
        let r = if now == Some(id) || account.eq_ignore_ascii_case(who.login) {
            link(state, team, id, &account, who.id, true).await
        } else {
            match who.runs(state, id).await {
                Ok(true) => link(state, team, id, &account, who.id, true).await,
                Ok(false) => not_theirs(state, team, id).await,
                Err(e) => {
                    warn!(installation_id = id, team_id = %team, error = %e, "GitHub didn't say who runs the installation; not linking");
                    Linked::Failed
                }
            }
        };
        if matches!(r, Linked::Yes { .. }) {
            return Some(r);
        }
        last = Some(r);
    }
    last
}

/// The GitHub account that just signed in on GitHub.
#[derive(Clone, Copy)]
pub struct GithubWho<'a> {
    pub id: u64,
    pub login: &'a str,
    pub proof: Proof<'a>,
}

/// What GitHub is asked with whether the person runs an installation.
#[derive(Clone, Copy)]
pub enum Proof<'a> {
    /// Their own GitHub token.
    Token(&'a str),
    /// The installations they run, in tests.
    #[cfg(test)]
    Runs(&'a [u64]),
}

impl GithubWho<'_> {
    /// Whether they run everything installation `id` holds.
    pub(super) async fn runs(&self, state: &AppState, id: u64) -> Result<bool, String> {
        match self.proof {
            // A self-hosted install is one organization with an app of its own.
            Proof::Token(_) if super::setup_checks::self_hosted() => Ok(true),
            Proof::Token(token) => runs_all_of_it(state, id, self.id, token).await,
            #[cfg(test)]
            Proof::Runs(ids) => Ok(ids.contains(&id)),
        }
    }
}

/// How many repositories `body` lists, on this page and in all, and whether
/// the person is an admin of each on this page.
fn admin_page(body: &Value) -> Option<(u64, usize, bool)> {
    let listed = body["repositories"].as_array()?;
    let admin = |r: &Value| r["permissions"]["admin"].as_bool() == Some(true);
    Some((
        body["total_count"].as_u64()?,
        listed.len(),
        listed.iter().all(admin),
    ))
}

/// How many repositories the installation holds, when GitHub says.
pub(super) async fn holds(state: &AppState, id: u64) -> Option<u64> {
    let app = crate::auth::github_app::get_installation_token(state, id)
        .await
        .ok()?;
    let url = "https://api.github.com/installation/repositories?per_page=1";
    match super::merge_control::gh_get(state, &app, url).await {
        Ok((200, body)) => body["total_count"].as_u64(),
        _ => None,
    }
}

/// Whether the person behind `user_token` is an admin of every repository
/// installation `id` holds: GitHub lists them as many as it lists the app,
/// each with admin. Someone from outside the organization is an admin of what
/// they were given and never speaks for it, even when the app is on nothing
/// else. An empty installation is nobody's to claim here.
async fn runs_all_of_it(
    state: &AppState,
    id: u64,
    github_id: u64,
    user_token: &str,
) -> Result<bool, String> {
    let read = |token: String, url: String| async move {
        match super::merge_control::gh_get(state, &token, &url).await? {
            (200, body) => Ok(body),
            (code, _) => Err(format!("GitHub answered {code}")),
        }
    };
    let app = crate::auth::github_app::get_installation_token(state, id)
        .await
        .map_err(|e| format!("no installation token: {e}"))?;
    let all = read(
        app.clone(),
        "https://api.github.com/installation/repositories?per_page=1".into(),
    )
    .await?["total_count"]
        .as_u64()
        .ok_or("an answer without a count")?;
    let (mut seen, mut page) = (0u64, 1u32);
    let mut one = None;
    while seen < all {
        let body = read(
            user_token.to_string(),
            format!("https://api.github.com/user/installations/{id}/repositories?per_page=100&page={page}"),
        )
        .await?;
        let (total, listed, admin) = admin_page(&body).ok_or("an answer without repositories")?;
        if total < all || listed == 0 || !admin {
            return Ok(false);
        }
        one = one.or_else(|| {
            body["repositories"][0]["full_name"]
                .as_str()
                .map(String::from)
        });
        seen += listed as u64;
        page += 1;
    }
    let Some(repo) = one else { return Ok(false) };
    // An admin of every repository who is from outside is on each one's list.
    for page in 1..=OUTSIDE_PAGES {
        let url = format!("https://api.github.com/repos/{repo}/collaborators?affiliation=outside&per_page=100&page={page}");
        let (listed, theirs) = outsiders(&read(app.clone(), url).await?, github_id)
            .ok_or("an answer without people")?;
        if theirs || listed < 100 {
            return Ok(!theirs);
        }
    }
    Err("too many people from outside to look through".into())
}

/// The most pages of people from outside an organization looked through.
const OUTSIDE_PAGES: u32 = 20;

/// How many people `body` lists, and whether `github_id` is one of them.
fn outsiders(body: &Value, github_id: u64) -> Option<(usize, bool)> {
    let people = body.as_array()?;
    let them = |p: &Value| p["id"].as_u64() == Some(github_id);
    Some((people.len(), people.iter().any(them)))
}

/// Not the person's to link: whether another team has it, for the page.
async fn not_theirs(state: &AppState, team: &str, id: u64) -> Linked {
    warn!(installation_id = id, team_id = %team, "Not an admin of every repository the installation holds; not linking");
    match super::github_webhook::installation_owner_of(state, id).await {
        Ok(Some(other)) if other != team => Linked::OtherTeam,
        Ok(_) => Linked::NotTheirs,
        Err(_) => Linked::Failed,
    }
}

/// Whether a self-hosted install has the installation: its events go there.
pub(super) async fn on_an_install(state: &AppState, id: u64) -> bool {
    !super::setup_checks::self_hosted()
        && super::hybrid::install_for_installation(state, id)
            .await
            .is_some()
}

/// Links installation `id` of `account` to `team`, and lists its
/// repositories. The caller has GitHub's word that the person (`github_id`)
/// runs it, and has checked that they may link for the team.
/// `may_move`: a team with no repository on may leave the one it has, for the
/// same account's new one (on a self-hosted install, for any).
pub async fn link(
    state: &AppState,
    team: &str,
    id: u64,
    account: &str,
    github_id: u64,
    may_move: bool,
) -> Linked {
    let owner = match super::installation_owner::holder(state, id).await {
        Ok(o) => o,
        Err(e) => {
            warn!(installation_id = id, team_id = %team, error = %e, "The installation's team not read; not linking");
            return Linked::Failed;
        }
    };
    let elsewhere = owner.as_deref().is_some_and(|o| o != team);
    if owner.is_none() && on_an_install(state, id).await {
        warn!(installation_id = id, team_id = %team, "The installation belongs to a self-hosted install; not linking it here");
        return Linked::OtherTeam;
    }
    // What the team has is looked at before anything is changed for it.
    let (had, again) = match current(state, team).await {
        Ok(Some((now, _))) if now == id => (None, true),
        Ok(other) => (other, false),
        Err(e) => {
            warn!(installation_id = id, team_id = %team, error = %e, "The team's GitHub installation not read; not linking");
            return Linked::Failed;
        }
    };
    let mut left = Vec::new();
    if let Some((had_id, had_account)) = &had {
        let rows = match repo_rows(state, team).await {
            Ok(r) => r,
            Err(e) => {
                warn!(installation_id = id, team_id = %team, error = %e, "The team's repositories not read; not linking");
                return Linked::Failed;
            }
        };
        let same = had_account.eq_ignore_ascii_case(account);
        let allowed = may_move && (same || super::setup_checks::self_hosted());
        if !allowed || rows.iter().any(is_on) {
            info!(installation_id = id, team_id = %team, has = had_id, "The team already uses another GitHub installation; keeping it");
            return if elsewhere {
                Linked::OtherTeam
            } else {
                Linked::OtherAccount
            };
        }
        let of = format!("REPO#{had_account}/").to_lowercase();
        left = rows
            .iter()
            .map(|r| text(r, "sk").to_string())
            .filter(|sk| !same && !had_account.is_empty() && sk.to_lowercase().starts_with(&of))
            .collect();
    }
    if let Some(other) = owner.as_deref().filter(|o| *o != team) {
        match give_up_empty_team(state, other, id, github_id).await {
            Ok(true) => {
                info!(installation_id = id, team_id = %team, from = %other, "Installation moved from the person's own empty team")
            }
            Ok(false) => {
                warn!(installation_id = id, team_id = %team, owner = %other, "Installation already belongs to another team — not linking it here");
                return Linked::OtherTeam;
            }
            Err(e) => {
                warn!(installation_id = id, team_id = %team, owner = %other, error = %e, "The installation's team not read; not linking");
                return Linked::Failed;
            }
        }
    }
    // One Free team per GitHub account (hosted, while billing is enforced).
    if super::plan_gate::link_refused(state, team, id).await {
        warn!(installation_id = id, team_id = %team, "GitHub account already on the Free plan in another team; not linking it here");
        return Linked::PlanTaken;
    }
    let was = if again {
        Some(id)
    } else {
        had.as_ref().map(|(i, _)| *i)
    };
    if let Err(e) = write_link(state, team, id, account, was).await {
        // The same press twice: the other one linked it.
        let there = matches!(current(state, team).await, Ok(Some((now, _))) if now == id);
        if !there {
            warn!(installation_id = id, team_id = %team, error = %e, "GitHub installation not linked: the write failed");
            return Linked::Failed;
        }
    }
    info!(installation_id = id, org = %account, team_id = %team, "Linked GitHub installation to team");
    // Repositories of the account it left can't be reached any more.
    for sk in &left {
        let r = state
            .dynamo
            .delete_item()
            .table_name(&state.config.repos_table_name)
            .key("pk", s(team))
            .key("sk", s(sk))
            .condition_expression("attribute_not_exists(enabled) OR enabled = :off")
            .expression_attribute_values(":off", AttributeValue::Bool(false))
            .send()
            .await;
        if let Err(e) = r {
            warn!(team_id = %team, error = %common::run_fail::error_text(&e), "A repository of the account the team left stayed on its list");
        }
    }
    Linked::Yes {
        repos: list_repos(state, team, id).await,
    }
}

/// Puts the installation on both of the team's records and records the team
/// as its owner, in one write: it happens whole or not at all, and only while
/// the team has what it had (`was`) and nobody else claimed the installation.
async fn write_link(
    state: &AppState,
    team: &str,
    id: u64,
    account: &str,
    was: Option<u64>,
) -> Result<(), String> {
    let now = chrono::Utc::now().to_rfc3339();
    let iid = AttributeValue::N(id.to_string());
    let owner = super::installation_owner::claim(state, id, team, "linked").await?;
    // `github_org` on the worker's copy is the team's name: connecting the
    // same account again keeps the one the team chose.
    let name = if was == Some(id) {
        "github_org = if_not_exists(github_org, :org)"
    } else {
        "github_org = :org"
    };
    let copy = Update::builder()
        .table_name(&state.config.table_name)
        .key("pk", s(team))
        .key("sk", s("META"))
        .update_expression(format!(
            "SET github_install_id = :iid, {name}, updated_at = :now"
        ))
        .expression_attribute_values(":iid", iid.clone())
        .expression_attribute_values(":org", s(account))
        .expression_attribute_values(":now", s(&now))
        .build()
        .map_err(|e| e.to_string())?;
    let linked_at = if was.is_some_and(|w| w != id) {
        "installation_linked_at = :now"
    } else {
        "installation_linked_at = if_not_exists(installation_linked_at, :now)"
    };
    let own = Update::builder()
        .table_name(&state.config.teams_table_name)
        .key("team_id", s(team))
        .key("sk", s("META"))
        .update_expression(format!(
            "SET #iid = :iid, github_org = :org, updated_at = :now, {linked_at}"
        ))
        .expression_attribute_names("#iid", "github_installation_id")
        .expression_attribute_values(":iid", iid)
        .expression_attribute_values(":org", s(account))
        .expression_attribute_values(":now", s(&now));
    let own = match was {
        Some(w) => own
            .condition_expression("#iid = :was")
            .expression_attribute_values(":was", AttributeValue::N(w.to_string())),
        None => own.condition_expression("attribute_not_exists(#iid)"),
    }
    .build()
    .map_err(|e| e.to_string())?;
    state
        .dynamo
        .transact_write_items()
        .transact_items(TransactWriteItem::builder().put(owner).build())
        .transact_items(TransactWriteItem::builder().update(copy).build())
        .transact_items(TransactWriteItem::builder().update(own).build())
        .send()
        .await
        .map(|_| ())
        .map_err(|e| common::run_fail::error_text(&e))
}

/// Lists the installation's repositories on the team, off until someone turns
/// them on; one already there stays as it is.
pub(super) async fn list_repos(state: &AppState, team: &str, id: u64) -> Option<usize> {
    let repos = match super::github_webhook::read_installation_repos(state, id).await {
        Ok(r) => r,
        Err(e) => {
            warn!(installation_id = id, team_id = %team, error = %e, "Linked, but GitHub's list of repositories wasn't read");
            return None;
        }
    };
    let now = chrono::Utc::now().to_rfc3339();
    let mut failed = 0usize;
    for some in repos.chunks(10) {
        // Each write owns what it needs, so ten can run at once.
        let mut puts = Vec::with_capacity(some.len());
        for r in some {
            puts.push(list_repo(
                state,
                team,
                &format!("{}/{}", r.owner, r.name),
                &now,
            ));
        }
        let done = futures::future::join_all(puts).await;
        failed += done.iter().filter(|listed| !**listed).count();
    }
    info!(installation_id = id, team_id = %team, repos_synced = repos.len() - failed, "Synced repos for connected GitHub installation");
    (failed == 0).then_some(repos.len())
}

/// Lists one repository, off, unless it is there; whether it is listed now.
pub(super) fn list_repo(
    state: &AppState,
    team: &str,
    full: &str,
    now: &str,
) -> futures::future::BoxFuture<'static, bool> {
    let put = state
        .dynamo
        .put_item()
        .table_name(&state.config.repos_table_name)
        .item("pk", s(team))
        .item("sk", s(&format!("REPO#{full}")))
        .item("repo_name", s(full))
        .item("enabled", AttributeValue::Bool(false))
        .item("ticket_source", s("github"))
        .item("created_at", s(now))
        .condition_expression("attribute_not_exists(pk)");
    let full = full.to_string();
    Box::pin(async move {
        match put.send().await {
            Err(e) if !common::run_fail::is_condition_failed(&e) => {
                warn!(repo = %full, error = %common::run_fail::error_text(&e), "Repository not listed");
                false
            }
            _ => true,
        }
    })
}

fn is_on(row: &Item) -> bool {
    row.get("enabled")
        .and_then(|v| v.as_bool().ok())
        .copied()
        .unwrap_or(false)
}

/// Every row of `pk` in `table` whose sort key starts with `prefix`.
async fn rows(state: &AppState, table: &str, pk: &str, prefix: &str) -> Result<Vec<Item>, String> {
    let mut out = Vec::new();
    let mut start = None;
    loop {
        let r = state
            .dynamo
            .query()
            .table_name(table)
            .key_condition_expression("pk = :pk AND begins_with(sk, :p)")
            .expression_attribute_values(":pk", s(pk))
            .expression_attribute_values(":p", s(prefix))
            .set_exclusive_start_key(start.take())
            .send()
            .await
            .map_err(|e| common::run_fail::error_text(&e))?;
        out.extend(r.items().iter().cloned());
        match r.last_evaluated_key() {
            Some(k) if !k.is_empty() => start = Some(k.clone()),
            _ => return Ok(out),
        }
    }
}

async fn repo_rows(state: &AppState, team: &str) -> Result<Vec<Item>, String> {
    rows(state, &state.config.repos_table_name, team, "REPO#").await
}

async fn members(state: &AppState, team: &str) -> Result<Vec<Item>, String> {
    rows(state, &state.config.users_table_name, team, "USER#").await
}

/// Takes the installation off `team` when that team is only this person's own
/// and was never used: they are its one member, no repository is on and
/// nothing ever ran. A GitHub sign-in used to start such a team beside the
/// one the person was connecting. A team they made on purpose
/// (`routes::second_team`) and anything else stays with the team that has
/// it, and so does a team that can't be read.
async fn give_up_empty_team(
    state: &AppState,
    team: &str,
    id: u64,
    github_id: u64,
) -> Result<bool, String> {
    let own = state
        .dynamo
        .get_item()
        .table_name(&state.config.teams_table_name)
        .key("team_id", s(team))
        .key("sk", s("META"))
        .consistent_read(true)
        .send()
        .await
        .map_err(|e| common::run_fail::error_text(&e))?;
    if own.item().is_some_and(super::second_team::made_on_purpose) {
        return Ok(false);
    }
    let people = members(state, team).await?;
    let only_them =
        matches!(people.as_slice(), [one] if number(one, "github_id") == Some(github_id));
    if !only_them || repo_rows(state, team).await?.iter().any(is_on) {
        return Ok(false);
    }
    let ran = state
        .dynamo
        .query()
        .table_name(&state.config.runs_table_name)
        .key_condition_expression("team_id = :t")
        .expression_attribute_values(":t", s(team))
        .limit(1)
        .send()
        .await
        .map_err(|e| common::run_fail::error_text(&e))?;
    if !ran.items().is_empty() {
        return Ok(false);
    }
    let gave_up = super::installation_owner::unlink(state, team, id, false).await?;
    if gave_up && common::billing::gate::enforced_here().await {
        let account = super::plan_gate::installation_account(state, id).await;
        common::billing::gate::forget_account(team, account).await;
    }
    Ok(gave_up)
}

/// The teams a person is an owner or admin of, from their records.
fn teams_run(records: &[Item]) -> BTreeSet<&str> {
    records
        .iter()
        .filter(|i| text(i, "sk").starts_with("USER#"))
        .filter(|i| matches!(text(i, "status"), "" | "active"))
        .filter(|i| super::auth::may_link_for_role(text(i, "role")))
        .map(|i| text(i, "pk"))
        .filter(|t| !t.is_empty())
        .collect()
}

/// The one team a GitHub account runs: owner or admin of exactly one, by the
/// GitHub id verified on their record.
pub fn team_run_by(records: &[Item]) -> Option<String> {
    let teams = teams_run(records);
    match teams.len() {
        1 => teams.first().map(|t| t.to_string()),
        _ => None,
    }
}

/// The team that had `account` until the app was taken off it, among those
/// the person runs: installing the app again is that team's. The latest, when
/// there are several; `None` when none has room for it. With it, the team's
/// sign-in rule: a team that moved to its own install gets nothing here, and
/// one with its own identity provider nothing from another team's session.
pub(super) async fn team_that_had(
    state: &AppState,
    records: &[Item],
    account: &str,
) -> Result<Option<(String, super::sign_in::Rule)>, String> {
    let mut last: Option<(String, String)> = None;
    for team in teams_run(records) {
        let r = state
            .dynamo
            .get_item()
            .table_name(&state.config.teams_table_name)
            .key("team_id", s(team))
            .key("sk", s("META"))
            .consistent_read(true)
            .send()
            .await
            .map_err(|e| common::run_fail::error_text(&e))?;
        let Some(own) = r.item() else { continue };
        let had = text(own, "installation_released_org");
        if own.contains_key("github_installation_id")
            || had.is_empty()
            || !had.eq_ignore_ascii_case(account)
        {
            continue;
        }
        let at = text(own, "installation_released_at").to_string();
        if last.as_ref().is_none_or(|(then, _)| *then < at) {
            last = Some((at, team.to_string()));
        }
    }
    let Some((_, team)) = last else {
        return Ok(None);
    };
    let rule = super::sign_in::team_rule(state, &team)
        .await
        .map_err(|_| "the team's sign-in rule not read".to_string())?;
    Ok(Some((team, rule)))
}

/// Whether the event was made by a person giving the app access.
fn gave_access(event_type: &str, payload: &Value) -> bool {
    matches!(
        (event_type, payload["action"].as_str().unwrap_or("")),
        (
            "installation",
            "created" | "unsuspend" | "new_permissions_accepted"
        ) | ("installation_repositories", "added")
    ) && payload["sender"]["type"].as_str() == Some("User")
}

/// Whether the sender runs all the installation holds, from the event. Who
/// installs the app chose every repository in it, and only an owner of the
/// account restores it, accepts permissions or gives it every repository.
/// Adding some says nothing of those already there, unless the account is
/// the sender's own; they press Connect, which asks GitHub.
fn sender_runs_it(event_type: &str, payload: &Value) -> bool {
    event_type == "installation"
        || payload["installation"]["repository_selection"].as_str() == Some("all")
        || payload["installation"]["account"]["id"]
            .as_u64()
            .is_some_and(|a| payload["sender"]["id"].as_u64() == Some(a))
}

/// Someone gave the app access on GitHub and no team has the installation:
/// it joins the team they run, when CoderHelm already verified that GitHub
/// account and it runs exactly one. The event is GitHub's own (its signature
/// was checked), made by a person who runs everything in the installation.
/// Returns the team it joined.
pub async fn link_for_sender(
    state: &AppState,
    event_type: &str,
    payload: &Value,
    id: u64,
) -> Option<String> {
    // A hybrid install's installations join through CoderHelm's hosted link.
    if !gave_access(event_type, payload)
        || !sender_runs_it(event_type, payload)
        || common::hybrid::client::github_via_broker(&state.secrets.github_private_key)
    {
        return None;
    }
    let github_id = payload["sender"]["id"].as_u64()?;
    let records =
        super::auth::query_all(state, "gsi1", "gsi1pk", &format!("GHUSER#{github_id}")).await;
    let account = payload["installation"]["account"]["login"].as_str()?;
    let team = match team_run_by(&records) {
        Some(t) => t,
        None => match team_that_had(state, &records, account).await {
            Ok(Some((t, rule))) if rule.moved_to.is_none() => t,
            _ => return None,
        },
    };
    // Someone else on the team: which account it uses is theirs to choose in
    // the dashboard, never a side effect of one person's install.
    let alone = matches!(members(state, &team).await, Ok(m) if m.len() == 1);
    match link(state, &team, id, account, github_id, alone).await {
        Linked::Yes { .. } => Some(team),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn seen() -> Vec<(u64, String)> {
        vec![(10, "dana".into()), (30, "acme".into()), (20, "old".into())]
    }

    #[test]
    fn running_a_repository_takes_admin_on_every_one_listed() {
        let repo = |admin: bool| json!({"permissions": {"admin": admin, "push": true}});
        let page = |r: Vec<Value>| json!({"total_count": 2, "repositories": r});
        assert_eq!(
            admin_page(&page(vec![repo(true), repo(true)])),
            Some((2, 2, true))
        );
        assert_eq!(
            admin_page(&page(vec![repo(true), repo(false)])),
            Some((2, 2, false))
        );
        assert_eq!(admin_page(&page(vec![json!({})])), Some((2, 1, false)));
        assert_eq!(admin_page(&json!({"message": "Not Found"})), None);
    }

    #[test]
    fn someone_from_outside_is_found_on_the_list() {
        let list = json!([{"login": "a", "id": 1}, {"login": "b", "id": 2}]);
        assert_eq!(outsiders(&list, 2), Some((2, true)));
        assert_eq!(outsiders(&list, 3), Some((2, false)));
        assert_eq!(outsiders(&json!([]), 3), Some((0, false)));
        assert_eq!(outsiders(&json!({"message": "Forbidden"}), 3), None);
    }

    #[test]
    fn the_one_just_installed_then_the_teams_own_then_the_newest() {
        let ids = |w, c| -> Vec<u64> { to_try(&seen(), w, c).iter().map(|i| i.0).collect() };
        assert_eq!(ids(Some(20), Some(10)), [20]);
        assert_eq!(ids(None, Some(10)), [10]);
        assert_eq!(ids(None, None), [30, 20, 10]);
        // The team's own isn't among them: the newest.
        assert_eq!(ids(None, Some(99)), [30, 20, 10]);
        // An id GitHub didn't list for this person is never tried, and
        // nothing else is linked in its place.
        assert!(ids(Some(99), None).is_empty());
    }

    #[test]
    fn only_one_team_they_run_is_theirs_to_link() {
        let rec = |team: &str, role: &str, status: &str| -> Item {
            [
                ("pk", team),
                ("sk", "USER#x"),
                ("role", role),
                ("status", status),
            ]
            .into_iter()
            .map(|(k, v)| (k.to_string(), s(v)))
            .collect()
        };
        let own = rec("TEAM#a", "owner", "active");
        assert_eq!(
            team_run_by(std::slice::from_ref(&own)).as_deref(),
            Some("TEAM#a")
        );
        // A member elsewhere doesn't make it unclear; a second team they run does.
        let there = rec("TEAM#b", "member", "active");
        assert_eq!(
            team_run_by(&[own.clone(), there]).as_deref(),
            Some("TEAM#a")
        );
        assert_eq!(team_run_by(&[own, rec("TEAM#b", "admin", "")]), None);
        assert_eq!(team_run_by(&[rec("TEAM#a", "member", "active")]), None);
        assert_eq!(team_run_by(&[rec("TEAM#a", "owner", "invited")]), None);
        assert_eq!(team_run_by(&[rec("TEAM#a", "owner", "deactivated")]), None);
        assert_eq!(team_run_by(&[]), None);
    }
}
