//! The sync of every open pull request's record (`common::pr_record`):
//! one GraphQL search per organization of the team's repositories, under
//! the shared GitHub budget (`sweep:dashboard_prs`).
//!
//! The webhooks keep each record current; the sync reads what they don't
//! carry (the review decision, the branch's rules, conflicts, open
//! conversations), adds the pull requests opened before the install, and
//! removes the records of pull requests no longer open. It reads every
//! repository the installation can see (the team's repository rows, enabled
//! for CoderHelm's work or not; CoderHelm's own included), with no filter by
//! author or label. It runs when the app is installed or repositories are
//! added, when the pull requests page finds the team's first read never
//! finished (`PrRecordsSync`, claimed once per ten minutes), and on the
//! sweep tick at most once an hour per team.
//!
//! Bounds: [`pr_record::MAX_PAGES`] pages of 30 per organization, each one
//! counted request, each asked of the budget first ([`SweepGate`]); a
//! record is removed only when the search was read to its end.

use std::collections::HashSet;

use common::github_budget::caller as who;
use common::pr_record;
use serde_json::{json, Value};
use tracing::{info, warn};

use super::pr_rest_fill::Filler;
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
        let snaps = pr_history::snapshots(&pr_history::open_with_status(recs, now), &hist, now);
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
        row.tokens = common::pr_runs::tokens_of_runs(&facts);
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
        "Pull request records read (install or first read)"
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

/// Pure: how many of the kept repositories belong to `owner`.
pub fn repos_of(keep: &HashSet<String>, owner: &str) -> u32 {
    let prefix = format!("{}/", owner.to_ascii_lowercase());
    keep.iter().filter(|r| r.starts_with(&prefix)).count() as u32
}

async fn sync_team(
    state: &WorkerState,
    team_id: &str,
    installation_id: u64,
    gate: &mut SweepGate,
    report: &mut SweepReport,
) {
    // Every repository the installation can see, not only those enabled for
    // CoderHelm's work: the view is of the team's pull requests, all of them.
    let repos: Vec<String> = super::infra_repo::team_repos(state, team_id)
        .await
        .into_iter()
        .map(|r| r.full_name)
        .collect();
    let (owners, keep) = owners_of(&repos);
    let table = &state.config.settings_table_name;
    if owners.is_empty() {
        info!(
            team_id,
            repos = 0,
            "Pull request sync: team read (no repositories stored for the team)"
        );
        end_first_read(state, team_id, pr_record::NO_REPOSITORIES).await;
        return;
    }
    // The first read's progress, for the page: repositories read of all.
    let mut first = match pr_record::load_first_read(&state.dynamo, table, team_id).await {
        Ok(f) => f.unwrap_or_default(),
        Err(e) => {
            warn!(team_id, error = %e, "Pull request sync: first read not loaded");
            pr_record::FirstRead::default()
        }
    };
    // A read that ended with nothing to read starts again once there is.
    let tracking = !first.done || !first.outcome.is_empty();
    if tracking {
        first.done = false;
        first.outcome.clear();
        first.repos_total = keep.len() as u32;
        first.repos_read = 0;
        first.updated_at = chrono::Utc::now().timestamp();
        let _ = pr_record::save_first_read(&state.dynamo, table, team_id, &first).await;
    }
    let mut all_complete = true;
    // Fields GitHub refused this installation (its permissions), left out of
    // the following pages; logged once per team.
    let mut refused: std::collections::BTreeSet<String> = Default::default();
    let written_before = report.written;
    let github = match GitHubClient::new(
        &state.secrets.github_app_id,
        &state.secrets.github_private_key,
        installation_id,
        &state.http,
    ) {
        Ok(g) => g,
        Err(e) => {
            warn!(team_id, error = %e, "Pull request sync: no GitHub client");
            if tracking {
                end_first_read(state, team_id, pr_record::NOT_CONNECTED).await;
            }
            return;
        }
    };
    let mut filler = Filler::new(state, installation_id, &github);
    // The records held, so a pull request GitHub says did not change since
    // its reviews were read from REST is not read again.
    let held: std::collections::HashMap<String, pr_record::PrRecord> =
        match pr_record::all(&state.dynamo, table, team_id).await {
            Ok(v) => v
                .into_iter()
                .map(|r| (format!("{}#{}", r.repo.to_ascii_lowercase(), r.number), r))
                .collect(),
            Err(_) => Default::default(),
        };
    // Why GitHub's search left fields out: the first error of each, for the
    // log, so a permission is told from a read too heavy to finish.
    let mut why: std::collections::BTreeMap<String, String> = Default::default();
    // Organizations whose search GitHub refused for the app's permissions.
    let mut refused_owners = 0usize;
    for owner in owners.clone() {
        let mut owner_refused = false;
        let mut seen: HashSet<String> = HashSet::new();
        let mut page_size = 30u32;
        let mut complete = false;
        // Every page answered whole: only then may the listing prune.
        let mut whole = true;
        let mut after: Option<String> = None;
        let mut as_org = true;
        let mut page = 0;
        while page < pr_record::MAX_PAGES {
            if !gate.allows(state, installation_id, 1).await {
                break;
            }
            let vars = json!({"q": pr_record::search_text(&owner, as_org), "after": after, "first": page_size});
            // Before the read: an event recorded after this moment is newer
            // than anything the page says.
            let read_at = chrono::Utc::now().timestamp();
            let query = pr_record::search_query(&refused);
            let mut data = match github.graphql_read_partial(&query, vars).await {
                Ok((mut d, errors)) => {
                    note_errors(&errors, &mut why);
                    if errors.iter().any(|e| pr_record::error_kind(e) == "timeout") {
                        // Too heavy for GitHub to finish: smaller pages.
                        page_size = 10;
                    }
                    let lost = pr_record::strip_refused(&mut d, &errors);
                    let new: Vec<String> = lost.difference(&refused).cloned().collect();
                    let nulled = d["search"]["nodes"]
                        .as_array()
                        .is_some_and(|n| n.iter().any(Value::is_null));
                    refused.extend(lost);
                    // A refused field that nulled whole pull requests: the
                    // page is read again without it (once per new field).
                    if !new.is_empty() && nulled {
                        continue;
                    }
                    if !pr_record::page_whole(&d, &errors) {
                        whole = false;
                    }
                    d
                }
                // A personal account's repositories are searched by user.
                Err(_) if as_org && page == 0 => {
                    as_org = false;
                    continue;
                }
                Err(e) => {
                    let e = e.to_string();
                    if pr_record::is_refusal(&e) {
                        // The app's permission, not a failure: the first
                        // read says so on the page; nothing to warn about.
                        info!(team_id, owner = %owner, state = pr_record::NO_PERMISSION, "Pull request sync: GitHub refused the search");
                        owner_refused = true;
                    } else {
                        warn!(team_id, owner = %owner, error = %e, "Pull request sync: search failed");
                    }
                    break;
                }
            };
            page += 1;
            report.pages += 1;
            let now = chrono::Utc::now().timestamp();
            for node in data["search"]["nodes"].as_array_mut().into_iter().flatten() {
                let repo = node["repository"]["nameWithOwner"]
                    .as_str()
                    .unwrap_or("")
                    .to_string();
                let repo = repo.as_str();
                let Some(number) = node["number"].as_u64() else {
                    continue;
                };
                if !keep.contains(&repo.to_ascii_lowercase()) {
                    continue;
                }
                let held_key = format!("{}#{number}", repo.to_ascii_lowercase());
                // What the search left out, from REST.
                filler.fill(gate, node, held.get(&held_key), None).await;
                let node = &*node;
                seen.insert(held_key);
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
        if owner_refused {
            refused_owners += 1;
            all_complete = false;
            continue;
        }
        // Pull requests the search answered as null are read from GitHub's
        // REST list of each repository's open pull requests instead.
        if complete && !whole {
            whole = rest_fill(
                state,
                team_id,
                installation_id,
                &github,
                &owner,
                &keep,
                gate,
                &mut seen,
                report,
            )
            .await;
        }
        if !complete || !whole {
            warn!(
                team_id,
                owner = %owner,
                complete,
                whole,
                "Pull request sync: listing not whole, nothing removed"
            );
            all_complete = false;
            continue;
        }
        if tracking {
            first.repos_read += repos_of(&keep, &owner);
            first.updated_at = chrono::Utc::now().timestamp();
            let _ = pr_record::save_first_read(&state.dynamo, table, team_id, &first).await;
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
    info!(
        team_id,
        repos = keep.len(),
        organizations = owners.len(),
        written = report.written - written_before,
        complete = all_complete,
        fields_unavailable = %refused.iter().cloned().collect::<Vec<_>>().join(","),
        why = %why.iter().map(|(k, v)| format!("{k}: {v}")).collect::<Vec<_>>().join("; "),
        rest_calls = filler.done.calls,
        rest_refused = %filler.done.refused.iter().copied().collect::<Vec<_>>().join(","),
        token_lacks = %lacking_permissions(installation_id).join(","),
        "Pull request sync: team read"
    );
    if tracking && refused_owners > 0 && refused_owners == owners.len() {
        end_first_read(state, team_id, pr_record::NO_PERMISSION).await;
    }
    if tracking && all_complete {
        first.done = true;
        first.repos_read = first.repos_total;
        first.updated_at = chrono::Utc::now().timestamp();
        if let Err(e) = pr_record::save_first_read(&state.dynamo, table, team_id, &first).await {
            warn!(team_id, error = %e, "Pull request sync: first read not marked done");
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
            &mut filler,
        )
        .await;
    }
    // Reviews of the last eight weeks' closed pull requests never read.
    super::pr_rest_fill::repair_history(state, team_id, &mut filler, gate).await;
}

/// Pure: GitHub's errors for the search, each field once with its kind and
/// message (the first one read), for the log.
fn note_errors(errors: &[Value], why: &mut std::collections::BTreeMap<String, String>) {
    for e in errors {
        let path: Vec<String> = e["path"]
            .as_array()
            .map(|p| {
                p.iter()
                    .skip(3)
                    .filter(|x| x.is_string())
                    .filter_map(|x| x.as_str().map(str::to_string))
                    .collect()
            })
            .unwrap_or_default();
        let key = match path.as_slice() {
            [] => "search".to_string(),
            [f] => f.clone(),
            [f, .., leaf] => format!("{f}.{leaf}"),
        };
        why.entry(key).or_insert_with(|| {
            let msg: String = e["message"]
                .as_str()
                .unwrap_or("")
                .chars()
                .take(120)
                .collect();
            format!("{} ({msg})", pr_record::error_kind(e))
        });
    }
}

/// The permissions the installation's token lacks that the pull request
/// reads use, for the log: what the page tells an admin to add.
fn lacking_permissions(installation_id: u64) -> Vec<&'static str> {
    let Some(have) = common::github_grants::token_permissions(installation_id) else {
        return Vec::new();
    };
    [
        "pull_requests",
        "contents",
        "checks",
        "statuses",
        "administration",
    ]
    .into_iter()
    .filter(|p| !have.contains_key(*p))
    .collect()
}

/// The first read ended with nothing to read: done, with why, so the page
/// says it and stops asking.
async fn end_first_read(state: &WorkerState, team_id: &str, why: &str) {
    let table = &state.config.settings_table_name;
    let f = pr_record::FirstRead::ended(why, chrono::Utc::now().timestamp());
    if let Err(e) = pr_record::save_first_read(&state.dynamo, table, team_id, &f).await {
        warn!(team_id, error = %e, "Pull request sync: first read's end not written");
    }
}

/// Reads each of `owner`'s repositories' open pull requests from the REST
/// list (up to 300 each), for pull requests the search answered as null;
/// each one is applied like a page's node and counted as seen. True when
/// every repository was read in full, so the listing is whole.
#[allow(clippy::too_many_arguments)]
async fn rest_fill(
    state: &WorkerState,
    team_id: &str,
    installation_id: u64,
    github: &GitHubClient,
    owner: &str,
    keep: &HashSet<String>,
    gate: &mut SweepGate,
    seen: &mut HashSet<String>,
    report: &mut SweepReport,
) -> bool {
    let table = &state.config.settings_table_name;
    let prefix = format!("{}/", owner.to_ascii_lowercase());
    let mut all = true;
    for full in keep.iter().filter(|r| r.starts_with(&prefix)) {
        let Some((o, name)) = full.split_once('/') else {
            continue;
        };
        if !gate.allows(state, installation_id, 1).await {
            return false;
        }
        let read_at = chrono::Utc::now().timestamp();
        let prs = match github.list_open_pulls_all(o, name, 3).await {
            Ok(p) => p,
            Err(e) => {
                warn!(team_id, repo = %full, error = %e, "Pull request sync: REST list failed");
                all = false;
                continue;
            }
        };
        if prs.len() >= 300 {
            all = false;
        }
        let now = chrono::Utc::now().timestamp();
        for pr in &prs {
            let Some(number) = pr["number"].as_u64() else {
                continue;
            };
            let repo = pr["base"]["repo"]["full_name"].as_str().unwrap_or(full);
            seen.insert(format!("{}#{number}", repo.to_ascii_lowercase()));
            match pr_record::update(&state.dynamo, table, team_id, repo, number, now, |r| {
                r.apply_rest_pr(pr, read_at)
            })
            .await
            {
                Ok(Some(rec)) => {
                    report.written += 1;
                    let _ = pr_record::point(&state.dynamo, table, team_id, &rec, now).await;
                }
                Ok(None) => {}
                Err(e) => {
                    warn!(team_id, repo, number, error = %e, "Pull request record not filled")
                }
            }
        }
    }
    all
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
    filler: &mut Filler<'_>,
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
    let mut refused: std::collections::BTreeSet<String> = Default::default();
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
        let vars = json!({"q": q, "after": b.cursor, "first": 30});
        let mut data = match github
            .graphql_read_partial(&pr_record::search_query(&refused), vars)
            .await
        {
            Ok((mut d, errors)) => {
                let lost = pr_record::strip_refused(&mut d, &errors);
                let new = lost.iter().any(|f| !refused.contains(f));
                let nulled = d["search"]["nodes"]
                    .as_array()
                    .is_some_and(|n| n.iter().any(Value::is_null));
                refused.extend(lost);
                if new && nulled {
                    continue;
                }
                if !pr_record::page_whole(&d, &errors) {
                    // Pull requests may be missing from it: the window is
                    // read again next sweep, never passed over.
                    b.paused_until = now + 3600;
                    b.paused_why = "GitHub answered only part of a page".into();
                    warn!(
                        team_id,
                        owner, "History backfill paused: a page answered in part"
                    );
                    break;
                }
                d
            }
            Err(_) if as_org && pages == 0 && b.cursor.is_none() => {
                as_org = false;
                continue;
            }
            Err(e) => {
                let why = e.to_string();
                if pr_record::is_refusal(&why) {
                    // The app's permission: asked again in a day, not an
                    // error (the pull requests page says what to grant).
                    b.paused_until = now + 86_400;
                    b.paused_why = pr_record::NO_PERMISSION.into();
                    info!(
                        team_id,
                        owner, "History backfill waits: GitHub refused the search"
                    );
                    break;
                }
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
        for node in data["search"]["nodes"].as_array_mut().into_iter().flatten() {
            let repo = node["repository"]["nameWithOwner"]
                .as_str()
                .unwrap_or("")
                .to_string();
            let repo = repo.as_str();
            if !keep.contains(&repo.to_ascii_lowercase()) {
                continue;
            }
            // Reviews the search left out, from REST, unless the row already
            // holds them.
            if !pr_record::node_lacks(node).is_empty() {
                let known = match node["number"].as_u64() {
                    Some(n) => pr_history::load(&state.dynamo, table, team_id, repo, n)
                        .await
                        .ok()
                        .flatten(),
                    None => None,
                };
                filler.fill(gate, node, None, known.as_ref()).await;
            }
            let node = &*node;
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

    #[test]
    fn the_first_read_counts_repositories_by_organization() {
        let (_, keep) = owners_of(&[
            "CoderHelm/web".to_string(),
            "coderhelm/api".to_string(),
            "octocat/bookstore".to_string(),
        ]);
        assert_eq!(repos_of(&keep, "CoderHelm"), 2);
        assert_eq!(repos_of(&keep, "octocat"), 1);
        assert_eq!(repos_of(&keep, "octo"), 0, "a prefix of a name is not it");
    }
}
