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
}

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
    }
    written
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
    for owner in owners {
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
                        r.apply_node(node, now);
                        true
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
