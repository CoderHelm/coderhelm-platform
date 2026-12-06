//! The sync of every open pull request's record (`common::pr_record`):
//! one GraphQL search per organization of the team's repositories, under
//! the shared GitHub budget (`sweep:dashboard_prs`).
//!
//! The webhooks keep each record current; the sync reads what they don't
//! carry (the review decision, the branch's rules, conflicts, open
//! conversations), adds the pull requests opened before the install, and
//! removes the records of pull requests no longer open. It runs when the
//! app is installed or repositories are added (`PrRecordsSync`), and on the
//! sweep tick at most once an hour per team.
//!
//! Bounds: [`pr_record::MAX_PAGES`] pages of 30 per organization, each one
//! counted request, each asked of the budget first ([`SweepGate`]); a
//! record is removed only when the search was read to its end.

use std::collections::HashSet;

use common::github_budget::caller as who;
use common::pr_record;
use serde_json::json;
use tracing::{info, warn};

use crate::clients::github::GitHubClient;
use crate::clients::github_budget::SweepGate;
use crate::WorkerState;

/// What one sweep did.
#[derive(Debug, Default)]
pub struct SweepReport {
    pub teams: usize,
    pub written: usize,
    pub removed: usize,
    pub pages: u32,
    /// Closed and merged pull requests written to history.
    pub history: usize,
}

/// Pages of closed pull requests one sweep reads per organization: the
/// history backfill's share of the budget each hour.
pub const CLOSED_PAGES_PER_SWEEP: u32 = 5;

/// The sweep tick: each team at most once an hour.
pub async fn sweep(state: &WorkerState) -> SweepReport {
    let mut report = SweepReport::default();
    let mut gate = SweepGate::new(who::SWEEP_DASHBOARD_PRS);
    let hour = chrono::Utc::now().format("%Y%m%d%H").to_string();
    for team in super::learning_wait::teams(state).await {
        let Some(iid) = super::review_reminder::team_installation_id(state, &team).await else {
            continue;
        };
        let claim = format!("PRREC_SYNC#{hour}");
        if !super::review_pr::claim_once_ttl(state, &team, &claim, 2 * 3600).await {
            continue;
        }
        report.teams += 1;
        sync_team(state, &team, iid, &mut gate, &mut report).await;
    }
    report
}

/// The nightly snapshot of every org and repository of each team: counts
/// by stage and turn, arrivals, merges, reviews, and the percentiles the
/// thresholds come from (`common::pr_history::snapshots`). Once a day per
/// team, reading only the team's own records and history (bounded), and no
/// GitHub requests.
pub async fn nightly(state: &WorkerState) -> usize {
    use common::pr_history;
    let day = chrono::Utc::now().format("%Y%m%d").to_string();
    let table = &state.config.settings_table_name;
    let mut written = 0;
    for team in super::learning_wait::teams(state).await {
        let claim = format!("PRSNAP_JOB#{day}");
        if !super::review_pr::claim_once_ttl(state, &team, &claim, 2 * 86_400).await {
            continue;
        }
        let now = chrono::Utc::now().timestamp();
        let recs = match pr_record::all(&state.dynamo, table, &team).await {
            Ok(r) => r,
            Err(e) => {
                warn!(team_id = %team, error = %e, "Pull request snapshot: records not read");
                continue;
            }
        };
        let hist =
            match pr_history::all_since(&state.dynamo, table, &team, now - 120 * 86_400).await {
                Ok(h) => h,
                Err(e) => {
                    warn!(team_id = %team, error = %e, "Pull request snapshot: history not read");
                    continue;
                }
            };
        if recs.is_empty() && hist.is_empty() {
            continue;
        }
        let snaps = pr_history::snapshots(&pr_history::open_with_stage(recs), &hist, now);
        match pr_history::put_snapshots(&state.dynamo, table, &team, &snaps, now).await {
            Ok(n) => written += n,
            Err(e) => warn!(team_id = %team, error = %e, "Pull request snapshot not written"),
        }
        written += reconcile_runs(state, &team, &hist, now).await;
    }
    written
}

/// Rows whose runs ended after the pull request closed: how they ended and
/// what they cost, from the runs' own records (`pr_runs::outcome`). At most
/// 200 rows a night, closed in the last 30 days.
async fn reconcile_runs(
    state: &WorkerState,
    team: &str,
    hist: &[common::pr_history::History],
    now: i64,
) -> usize {
    use aws_sdk_dynamodb::types::AttributeValue;
    let table = &state.config.settings_table_name;
    let mut n = 0;
    for h in hist
        .iter()
        // A row with an outcome is settled for good: at close
        // (`record_history`, gateway prs.rs) an outcome and cost are written
        // only once every run was read and is over (`pr_runs::complete`),
        // so a row with a run unread or still working at close comes here.
        .filter(|h| !h.run_ids.is_empty() && h.run_outcome.is_empty())
        .filter(|h| h.closed_at > now - 30 * 86_400)
        .take(200)
    {
        // Every run, each read or `None`: one failed or missing read keeps
        // the row for a later night, never a partial cost.
        let mut reads = Vec::with_capacity(h.run_ids.len());
        for id in &h.run_ids {
            let got = state
                .dynamo
                .get_item()
                .table_name(&state.config.runs_table_name)
                .key("team_id", AttributeValue::S(team.to_string()))
                .key("run_id", AttributeValue::S(id.clone()))
                .send()
                .await;
            match got {
                Ok(o) => reads.push(o.item().map(common::pr_runs::facts_of)),
                Err(e) => {
                    warn!(team_id = %team, run_id = %id, error = %e, "Run outcome: run not read");
                    reads.push(None);
                }
            }
            if reads.last().is_some_and(Option::is_none) {
                break;
            }
        }
        let Some(facts) = common::pr_runs::complete(reads) else {
            continue;
        };
        let (ended, cost) = common::pr_runs::of_runs(&facts);
        let Some((outcome, reason)) = ended else {
            continue;
        };
        let mut row = h.clone();
        row.run_outcome = outcome.to_string();
        row.stop_reason = reason;
        row.cost_micro_usd = (cost * 1_000_000.0).round() as u64;
        match common::pr_history::put(&state.dynamo, table, team, &row, now).await {
            Ok(()) => n += 1,
            Err(e) => warn!(team_id = %team, error = %e, "Run outcome not written"),
        }
    }
    n
}

/// One team, now (the install's first read).
pub async fn sync_message(state: &WorkerState, msg: &common::messages::PrRecordsSyncMessage) {
    let mut gate = SweepGate::new(who::SWEEP_DASHBOARD_PRS);
    let mut report = SweepReport::default();
    crate::clients::github_budget::scoped(
        who::SWEEP_DASHBOARD_PRS,
        sync_team(
            state,
            &msg.team_id,
            msg.installation_id,
            &mut gate,
            &mut report,
        ),
    )
    .await;
    info!(
        team_id = %msg.team_id,
        written = report.written,
        removed = report.removed,
        pages = report.pages,
        "Pull request records read at install"
    );
}

/// Pure: the organizations to search, from the team's connected
/// repositories, and the repositories kept.
pub fn owners_of(repos: &[String]) -> (Vec<String>, HashSet<String>) {
    let keep: HashSet<String> = repos.iter().map(|r| r.to_ascii_lowercase()).collect();
    let mut owners: Vec<String> = repos
        .iter()
        .filter_map(|r| r.split_once('/').map(|(o, _)| o.to_string()))
        .collect();
    owners.sort();
    owners.dedup();
    (owners, keep)
}

async fn sync_team(
    state: &WorkerState,
    team_id: &str,
    installation_id: u64,
    gate: &mut SweepGate,
    report: &mut SweepReport,
) {
    let repos: Vec<String> = super::infra_repo::team_repos(state, team_id)
        .await
        .into_iter()
        .filter(|r| r.enabled)
        .map(|r| r.full_name)
        .collect();
    let (owners, keep) = owners_of(&repos);
    if owners.is_empty() {
        return;
    }
    let github = match GitHubClient::new(
        &state.secrets.github_app_id,
        &state.secrets.github_private_key,
        installation_id,
        &state.http,
    ) {
        Ok(g) => g,
        Err(e) => {
            warn!(team_id, error = %e, "Pull request sync: no GitHub client");
            return;
        }
    };
    let table = &state.config.settings_table_name;
    for owner in owners.clone() {
        let mut seen: HashSet<String> = HashSet::new();
        let mut complete = false;
        let mut after: Option<String> = None;
        let mut as_org = true;
        let mut page = 0;
        while page < pr_record::MAX_PAGES {
            if !gate.allows(state, installation_id, 1).await {
                break;
            }
            let vars = json!({"q": pr_record::search_text(&owner, as_org), "after": after});
            // Before the read: an event recorded after this moment is newer
            // than anything the page says.
            let read_at = chrono::Utc::now().timestamp();
            let data = match github.graphql_read(pr_record::SEARCH_QUERY, vars).await {
                Ok(d) => d,
                // A personal account's repositories are searched by user.
                Err(_) if as_org && page == 0 => {
                    as_org = false;
                    continue;
                }
                Err(e) => {
                    warn!(team_id, owner = %owner, error = %e, "Pull request sync: search failed");
                    break;
                }
            };
            page += 1;
            report.pages += 1;
            let now = chrono::Utc::now().timestamp();
            for node in data["search"]["nodes"].as_array().into_iter().flatten() {
                let repo = node["repository"]["nameWithOwner"].as_str().unwrap_or("");
                let Some(number) = node["number"].as_u64() else {
                    continue;
                };
                if !keep.contains(&repo.to_ascii_lowercase()) {
                    continue;
                }
                seen.insert(format!("{}#{number}", repo.to_ascii_lowercase()));
                let written =
                    pr_record::update(&state.dynamo, table, team_id, repo, number, now, |r| {
                        r.apply_node(node, read_at, now)
                    })
                    .await;
                match written {
                    Ok(Some(rec)) => {
                        report.written += 1;
                        let _ = pr_record::point(&state.dynamo, table, team_id, &rec, now).await;
                    }
                    Ok(None) => {}
                    Err(e) => {
                        warn!(team_id, repo, number, error = %e, "Pull request record not synced")
                    }
                }
            }
            let info = &data["search"]["pageInfo"];
            if info["hasNextPage"].as_bool() != Some(true) {
                complete = true;
                break;
            }
            after = info["endCursor"].as_str().map(str::to_string);
        }
        if !complete {
            continue;
        }
        // Read to its end: a record of this owner's still marked open that
        // the search no longer lists is no longer open.
        let items = match pr_record::all(&state.dynamo, table, team_id).await {
            Ok(i) => i,
            Err(e) => {
                warn!(team_id, error = %e, "Pull request sync: records not read");
                continue;
            }
        };
        // The search index trails GitHub by a little: a pull request an
        // event touched in the last hour is never taken off.
        let recent = chrono::Utc::now().timestamp() - 3600;
        for rec in items {
            if rec.event_at > recent {
                continue;
            }
            let key = format!("{}#{}", rec.repo.to_ascii_lowercase(), rec.number);
            if rec.org().eq_ignore_ascii_case(&owner) && rec.is_open() && !seen.contains(&key) {
                match pr_record::delete(&state.dynamo, table, team_id, &rec.repo, rec.number).await
                {
                    Ok(()) => report.removed += 1,
                    Err(e) => warn!(team_id, error = %e, "Pull request record not removed"),
                }
            }
        }
    }
    // Every closed and merged pull request of the last 14 months, people's,
    // bots' and CoderHelm's alike, into history: resumed where it stopped.
    for owner in owners {
        backfill_owner(
            state,
            team_id,
            installation_id,
            &github,
            &owner,
            &keep,
            gate,
            report,
        )
        .await;
    }
}

/// One organization's history backfill, a month at a time from the newest,
/// at most [`CLOSED_PAGES_PER_SWEEP`] pages per sweep, under the shared
/// budget: a held budget pauses it with the reason and the time, and the
/// next sweep resumes from the stored page cursor. Once all 14 months are
/// read, each sweep reads the closed pull requests since its last day.
#[allow(clippy::too_many_arguments)]
async fn backfill_owner(
    state: &WorkerState,
    team_id: &str,
    installation_id: u64,
    github: &GitHubClient,
    owner: &str,
    keep: &HashSet<String>,
    gate: &mut SweepGate,
    report: &mut SweepReport,
) {
    use common::pr_history::{self, Backfill, BACKFILL_MONTHS};
    let table = &state.config.settings_table_name;
    let now = chrono::Utc::now().timestamp();
    let mut b = match pr_history::load_backfill(&state.dynamo, table, team_id, owner).await {
        Ok(Some(b)) => b,
        Ok(None) => Backfill {
            owner: owner.to_string(),
            started_at: now,
            ..Default::default()
        },
        Err(e) => {
            warn!(team_id, owner, error = %e, "History backfill: progress not read");
            return;
        }
    };
    if b.paused_until > now {
        return;
    }
    b.paused_until = 0;
    b.paused_why.clear();
    let today = chrono::Utc::now().format("%Y-%m-%d").to_string();
    let mut as_org = true;
    let mut pages = 0;
    while pages < CLOSED_PAGES_PER_SWEEP {
        let (from, to) = if b.done {
            if b.reconciled_to == today && b.cursor.is_none() {
                break;
            }
            let from = if b.reconciled_to.is_empty() {
                Backfill::window(now, 0).0
            } else {
                b.reconciled_to.clone()
            };
            (from, today.clone())
        } else {
            Backfill::window(now, b.months_read)
        };
        if !gate.allows(state, installation_id, 1).await {
            b.paused_until = now + gate.retry_in().unwrap_or(3600) as i64;
            b.paused_why = "GitHub's hourly budget is kept for runs and people now".into();
            break;
        }
        let q = pr_record::closed_search_text(owner, as_org, &from, &to);
        let vars = json!({"q": q, "after": b.cursor});
        let data = match github.graphql_read(pr_record::SEARCH_QUERY, vars).await {
            Ok(d) => d,
            Err(_) if as_org && pages == 0 && b.cursor.is_none() => {
                as_org = false;
                continue;
            }
            Err(e) => {
                let why = e.to_string();
                b.paused_until = now + 3600;
                b.paused_why = if why.to_ascii_lowercase().contains("rate limit") {
                    "GitHub's rate limit was reached".into()
                } else {
                    "GitHub's search didn't answer".into()
                };
                warn!(team_id, owner, error = %why, "History backfill paused");
                break;
            }
        };
        pages += 1;
        b.pages += 1;
        report.pages += 1;
        for node in data["search"]["nodes"].as_array().into_iter().flatten() {
            let repo = node["repository"]["nameWithOwner"].as_str().unwrap_or("");
            if !keep.contains(&repo.to_ascii_lowercase()) {
                continue;
            }
            let Some(h) = pr_history::history_of_node(repo, node, now) else {
                continue;
            };
            match pr_history::put(&state.dynamo, table, team_id, &h, now).await {
                Ok(()) => {
                    report.history += 1;
                    *b.repos.entry(repo.to_string()).or_default() += 1;
                }
                Err(e) => warn!(team_id, repo, error = %e, "History row not written"),
            }
        }
        let info = &data["search"]["pageInfo"];
        if info["hasNextPage"].as_bool() == Some(true) {
            b.cursor = info["endCursor"].as_str().map(str::to_string);
            continue;
        }
        b.cursor = None;
        if b.done {
            b.reconciled_to = today.clone();
            break;
        }
        b.months_read += 1;
        if b.months_read >= BACKFILL_MONTHS {
            b.done = true;
            b.reconciled_to = today.clone();
        }
    }
    b.updated_at = now;
    if let Err(e) = pr_history::save_backfill(&state.dynamo, table, team_id, &b).await {
        warn!(team_id, owner, error = %e, "History backfill: progress not written");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn each_organization_is_searched_once_and_only_connected_repos_are_kept() {
        let (owners, keep) = owners_of(&[
            "acme/web".to_string(),
            "acme/api".to_string(),
            "octocat/bookstore".to_string(),
        ]);
        assert_eq!(owners, vec!["acme", "octocat"]);
        assert!(keep.contains("acme/web"));
        assert!(!keep.contains("acme/infra"));
    }
}
