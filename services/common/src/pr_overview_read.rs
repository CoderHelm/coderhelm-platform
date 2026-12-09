//! Everything the org overview reads, in one place, for the gateway's
//! `GET /api/prs/overview` and the worker's weekly digest alike: the team's
//! pull request records with their runs and reviewer joined, history,
//! snapshots, backfill progress, each default branch's CI, CoderHelm's
//! findings, the team's settings and its open security alerts. Every read is
//! keyed by the team.

use std::collections::{BTreeMap, HashMap};

use aws_sdk_dynamodb::types::{AttributeValue, KeysAndAttributes};
use aws_sdk_dynamodb::Client as DynamoClient;
use serde_json::{json, Value};
use tracing::warn;

use crate::pr_history::{self, Backfill, History, Snapshot};
use crate::pr_overview::{self, Input, Open, Sla};
use crate::pr_record::{self, Item};
use crate::pr_view::{self, Joins, ReviewJoin, RunJoin};

/// Most repositories whose own snapshots are read for sparklines and ranges.
pub const MAX_REPO_SNAPS: usize = 30;

type Err = Box<dyn std::error::Error + Send + Sync>;

/// The tables the overview reads.
pub struct Tables<'a> {
    pub dynamo: &'a DynamoClient,
    pub settings: &'a str,
    pub runs: &'a str,
}

fn s(item: &Item, k: &str) -> String {
    item.get(k)
        .and_then(|v| v.as_s().ok())
        .cloned()
        .unwrap_or_default()
}

fn n(item: &Item, k: &str) -> Option<i64> {
    item.get(k)?.as_n().ok()?.parse().ok()
}

/// Every settings-table item of the team under a sort-key prefix.
pub async fn items_under(t: &Tables<'_>, team_id: &str, prefix: &str) -> Result<Vec<Item>, Err> {
    let mut out = Vec::new();
    let mut start: Option<Item> = None;
    loop {
        let page = t
            .dynamo
            .query()
            .table_name(t.settings)
            .key_condition_expression("pk = :pk AND begins_with(sk, :p)")
            .expression_attribute_values(":pk", AttributeValue::S(team_id.into()))
            .expression_attribute_values(":p", AttributeValue::S(prefix.into()))
            .set_exclusive_start_key(start)
            .send()
            .await?;
        out.extend(page.items().iter().cloned());
        start = page.last_evaluated_key().cloned();
        if start.is_none() {
            return Ok(out);
        }
    }
}

/// The team's run records by id (batched; a row of another team is never
/// returned).
pub async fn run_items(t: &Tables<'_>, team_id: &str, ids: &[String]) -> Vec<Item> {
    let mut out = Vec::new();
    let table = t.runs.to_string();
    for chunk in ids.chunks(100) {
        let mut ka = KeysAndAttributes::builder();
        for id in chunk {
            ka = ka.keys(HashMap::from([
                (
                    "team_id".to_string(),
                    AttributeValue::S(team_id.to_string()),
                ),
                ("run_id".to_string(), AttributeValue::S(id.clone())),
            ]));
        }
        let Ok(ka) = ka.build() else { continue };
        let mut request = HashMap::from([(table.clone(), ka)]);
        for _ in 0..2 {
            match t
                .dynamo
                .batch_get_item()
                .set_request_items(Some(request.clone()))
                .send()
                .await
            {
                Ok(res) => {
                    for item in res
                        .responses()
                        .and_then(|r| r.get(&table))
                        .into_iter()
                        .flatten()
                    {
                        // The key names the team; a row of another team is
                        // never joined.
                        if s(item, "team_id") != team_id {
                            continue;
                        }
                        out.push(item.clone());
                    }
                    match res.unprocessed_keys().filter(|u| !u.is_empty()) {
                        Some(left) => request = left.clone(),
                        None => break,
                    }
                }
                Err(e) => {
                    warn!(team_id, error = %e, "Pull requests: runs not read");
                    break;
                }
            }
        }
    }
    out
}

/// Pure: a run record's facts for the view.
pub fn run_join(item: &Item) -> RunJoin {
    use crate::run_status::NEEDS_INPUT;
    let status = s(item, "status");
    let stop = (status == NEEDS_INPUT)
        .then(|| {
            let w: crate::run_wait::WaitingOn =
                serde_json::from_str(&s(item, "waiting_on")).ok()?;
            if w.pause.is_some() {
                return None;
            }
            let text = if w.detail.is_empty() {
                w.action.clone()
            } else {
                format!("{}: {}", w.action.trim_end_matches('.'), w.detail)
            };
            Some(pr_needs_stop(&w.handback, &text))
        })
        .flatten();
    let prs = crate::run_prs::from_item(item);
    let plan: Vec<String> = prs
        .iter()
        .filter(|p| p.pr_number > 0 && p.repo.contains('/'))
        .map(|p| format!("{}#{}", p.repo, p.pr_number))
        .collect();
    let mut after = Vec::new();
    if let Ok(ci) = serde_json::from_str::<Value>(&s(item, "repo_ci")) {
        // Each pull request's `after` names the repositories it merges
        // after: their pull requests in the same plan.
        for p in ci["prs"].as_array().into_iter().flatten() {
            for repo in p["after"].as_array().into_iter().flatten() {
                if let Some(k) = plan
                    .iter()
                    .find(|k| k.starts_with(&format!("{}#", repo.as_str().unwrap_or(""))))
                {
                    if !after.contains(k) {
                        after.push(k.clone());
                    }
                }
            }
        }
    }
    RunJoin {
        run_id: crate::paged::run_id_of(item).unwrap_or_default(),
        title: s(item, "title"),
        sender: s(item, "sender"),
        current_pass: s(item, "current_pass"),
        created_at: s(item, "created_at"),
        updated_at: s(item, "updated_at"),
        round: n(item, "review_cycle").unwrap_or(0).max(0) as u32,
        standing: crate::merge_standing::Standing::from_json(&s(
            item,
            crate::merge_standing::FIELD,
        )),
        stop,
        own_problem: None,
        plan,
        after,
        status,
    }
}

fn pr_needs_stop(code: &str, text: &str) -> crate::pr_needs::Stop {
    crate::pr_needs::Stop {
        code: code.to_string(),
        text: text.to_string(),
        person: String::new(),
    }
}

/// Pure: the reviewer's records by pull request.
pub fn review_joins(live: &[Item], gates: &[Item], now: i64) -> HashMap<String, ReviewJoin> {
    use crate::review_live as rl;
    let mut out: HashMap<String, ReviewJoin> = HashMap::new();
    let key = |sk: &str, prefix: &str| -> Option<String> {
        let (repo, pr) = sk.strip_prefix(prefix)?.rsplit_once('#')?;
        Some(format!("{repo}#{}", pr.parse::<u64>().ok()?))
    };
    for it in live {
        if let Some(k) = key(&s(it, "sk"), rl::SK_PREFIX) {
            let raw = s(it, "phase");
            let step = rl::effective_phase(&raw, n(it, "expires_at"), now);
            let e = out.entry(k).or_default();
            e.reviewing = rl::in_flight(step);
            e.session_id = s(it, "job");
        }
    }
    for it in gates {
        if let Some(k) = key(&s(it, "sk"), crate::merge_gate::SK_PREFIX) {
            let st = s(it, "state");
            let armed = matches!(
                st.as_str(),
                crate::merge_gate::STATE_WAITING_APPROVAL
                    | crate::merge_gate::STATE_WAITING_CI
                    | crate::merge_gate::STATE_HELD_DEPLOY_ORDER
            );
            out.entry(k).or_default().gate_armed = armed;
        }
    }
    out
}

/// The team's records and what is joined to them (its runs, its reviewer),
/// and how each source read.
pub async fn records_and_joins(
    t: &Tables<'_>,
    team_id: &str,
    now: i64,
) -> Result<(Vec<Item>, Joins, Vec<Value>), Err> {
    // The three reads don't depend on each other: made together.
    let (items, live, gates) = tokio::join!(
        items_under(t, team_id, pr_record::SK_PREFIX),
        items_under(t, team_id, crate::review_live::SK_PREFIX),
        items_under(t, team_id, crate::merge_gate::SK_PREFIX),
    );
    let items = items?;
    let mut sources = vec![json!({"name": "records", "read": "ok", "detail": ""})];
    let (live, gates) = match (live, gates) {
        (Ok(l), Ok(g)) => (l, g),
        (l, g) => {
            sources.push(json!({"name": "reviewer", "read": "failed", "detail": "the reviewer's records couldn't be read; its work isn't shown"}));
            (l.unwrap_or_default(), g.unwrap_or_default())
        }
    };
    let recs = pr_view::records_of(team_id, &items);
    let mut ids: Vec<String> = recs
        .iter()
        .map(|r| r.coderhelm.run_id.clone())
        .filter(|r| !r.is_empty())
        .collect();
    ids.sort();
    ids.dedup();
    let runs = run_items(t, team_id, &ids)
        .await
        .iter()
        .map(|item| {
            let j = run_join(item);
            (j.run_id.clone(), j)
        })
        .collect();
    let joins = Joins {
        runs,
        reviews: review_joins(&live, &gates, now),
    };
    Ok((items, joins, sources))
}

/// Pure: the open alerts among security finding items.
pub fn alerts_of(items: &[crate::pr_record::Item], now: i64) -> Vec<pr_overview::Alert> {
    use crate::security_fixes::{Finding, Status, Tier};
    items
        .iter()
        .filter_map(|i| i.get("finding").and_then(|v| v.as_s().ok()))
        .filter_map(|d| serde_json::from_str::<Finding>(d).ok())
        .filter(|f| matches!(f.status, Status::Open | Status::Fixing | Status::PrOpen))
        .map(|f| {
            let severity = if f.advisory.kev {
                "critical"
            } else {
                match f.tier {
                    Some(Tier::P0) => "critical",
                    Some(Tier::P1) => "high",
                    Some(Tier::P2) => "medium",
                    _ => "low",
                }
            };
            let seen = chrono::DateTime::parse_from_rfc3339(&f.first_seen_at)
                .map(|d| d.timestamp())
                .unwrap_or(now);
            pr_overview::Alert {
                repo: f.repo.clone(),
                id: f.id.clone(),
                severity: severity.into(),
                age_secs: (now - seen).max(0),
                has_pr: f.pr.is_some(),
            }
        })
        .collect()
}

/// The team's open security alerts and whether Dependabot can be read.
pub async fn security_alerts(t: &Tables<'_>, team_id: &str, now: i64) -> pr_overview::Alerts {
    use crate::security_fixes as sec;
    let mut out = pr_overview::Alerts::default();
    if let Ok(items) = items_under(t, team_id, sec::STATE_SK).await {
        if let Some(i) = items.first() {
            out.dependabot = s(i, "dependabot");
        }
    }
    match items_under(t, team_id, sec::FINDING_PREFIX).await {
        Ok(items) => out.open = alerts_of(&items, now),
        Err(e) => warn!(team_id, error = %e, "Overview: security findings not read"),
    }
    out
}

/// The whole overview for one scope, from the tables.
pub async fn read(
    t: &Tables<'_>,
    team_id: &str,
    org: Option<&str>,
    repo: Option<&str>,
    days: i64,
    now: i64,
    records: Option<(&[Item], &Joins, Vec<Value>)>,
) -> Result<Value, Err> {
    let owned;
    let (items, joins, mut sources) = match records {
        Some(r) => r,
        None => {
            owned = records_and_joins(t, team_id, now).await?;
            (owned.0.as_slice(), &owned.1, owned.2.clone())
        }
    };
    let recs = pr_view::records_of(team_id, items);
    let rows = pr_view::rows(team_id, items, joins, None, now);
    let open: Vec<Open> = recs
        .into_iter()
        .filter(|r| r.is_open())
        .filter_map(|rec| {
            let k = format!("{}#{}", rec.repo, rec.number);
            let row = rows
                .iter()
                .find(|r| r.key.eq_ignore_ascii_case(&k))?
                .clone();
            Some(Open { rec, row })
        })
        .collect();
    let org_scope = repo
        .and_then(|r| r.split('/').next())
        .map(str::to_string)
        .or(org.map(str::to_string))
        .or_else(|| open.first().map(|o| o.rec.org().to_string()))
        .unwrap_or_default();
    let scope = repo
        .map(str::to_string)
        .unwrap_or_else(|| org_scope.clone());
    let since_day = crate::pr_overview::day_of(now - 63 * 86_400);
    // Each repository's own snapshots, for its sparkline and 8-week range:
    // the busiest first, bounded.
    let mut busy: BTreeMap<String, usize> = BTreeMap::new();
    for o in &open {
        if repo.is_none_or(|r| o.rec.repo.eq_ignore_ascii_case(r))
            && (org_scope.is_empty() || o.rec.org().eq_ignore_ascii_case(&org_scope))
        {
            *busy.entry(o.rec.repo.clone()).or_default() += 1;
        }
    }
    let mut names: Vec<(String, usize)> = busy.into_iter().collect();
    names.sort_by_key(|b| std::cmp::Reverse(b.1));
    // None of these reads depends on another: they are made together, so the
    // overview waits for the slowest one, not for the sum of them all.
    let (hist, snaps, repo_snaps, backfill, main_ci, findings, settings, alerts) = tokio::join!(
        pr_history::all_since(
            t.dynamo,
            t.settings,
            team_id,
            now - pr_history::HISTORY_KEEP_SECS,
        ),
        async {
            if scope.is_empty() {
                Vec::new()
            } else {
                pr_history::snapshots_of(t.dynamo, t.settings, team_id, &scope, &since_day)
                    .await
                    .unwrap_or_else(|e| {
                        warn!(team_id, error = %e, "Overview: snapshots not read");
                        Vec::new()
                    })
            }
        },
        async {
            let reads = names.iter().take(MAX_REPO_SNAPS).map(|(n, _)| {
                let since = since_day.clone();
                async move {
                    let s = pr_history::snapshots_of(t.dynamo, t.settings, team_id, n, &since)
                        .await
                        .unwrap_or_default();
                    (n.clone(), s)
                }
            });
            futures::future::join_all(reads)
                .await
                .into_iter()
                .collect::<BTreeMap<String, Vec<Snapshot>>>()
        },
        items_under(t, team_id, pr_history::BACKFILL_PREFIX),
        items_under(t, team_id, crate::pr_ci::MAIN_PREFIX),
        items_under(t, team_id, crate::pr_findings::PREFIX),
        async {
            crate::pr_settings::load(t.dynamo, t.settings, team_id)
                .await
                .unwrap_or_default()
        },
        security_alerts(t, team_id, now),
    );
    let hist: Vec<History> = match hist {
        Ok(h) => h,
        Err(e) => {
            warn!(team_id, error = %e, "Overview: history not read");
            sources.push(json!({"name": "history", "read": "failed", "detail": "merged and closed pull requests couldn't be read; numbers that need them say so"}));
            Vec::new()
        }
    };
    let backfill: Vec<Backfill> = match backfill {
        Ok(items) => items
            .iter()
            .filter(|i| {
                i.get("pk").and_then(|v| v.as_s().ok()).map(String::as_str) == Some(team_id)
            })
            .filter_map(|i| i.get("doc").and_then(|v| v.as_s().ok()))
            .filter_map(|d| serde_json::from_str(d).ok())
            .collect(),
        Err(e) => {
            warn!(team_id, error = %e, "Overview: backfill progress not read");
            Vec::new()
        }
    };
    let main_ci = match main_ci {
        Ok(items) => crate::pr_ci::from_items(team_id, &items),
        Err(e) => {
            warn!(team_id, error = %e, "Overview: default-branch CI not read");
            Vec::new()
        }
    };
    let findings = match findings {
        Ok(items) => crate::pr_findings::from_items(team_id, &items),
        Err(e) => {
            warn!(team_id, error = %e, "Overview: findings not read");
            Vec::new()
        }
    };
    let mut out = pr_overview::build(&Input {
        open: &open,
        hist: &hist,
        snaps: &snaps,
        repo_snaps: &repo_snaps,
        backfill: &backfill,
        org: if org_scope.is_empty() {
            None
        } else {
            Some(org_scope.as_str())
        },
        repo,
        window_days: days,
        sla: Sla {
            critical: settings.sla.critical,
            high: settings.sla.high,
            medium: settings.sla.medium,
            low: settings.sla.low,
        },
        now,
        main_ci: &main_ci,
        findings: &findings,
        settings: &settings,
        alerts: &alerts,
    });
    let mut orgs: Vec<String> = open.iter().map(|o| o.rec.org().to_string()).collect();
    orgs.sort();
    orgs.dedup();
    out["scope"]["orgs"] = json!(orgs);
    out["synced_at"] = json!(open
        .iter()
        .map(|o| o.rec.synced_at.max(o.rec.event_at))
        .filter(|t| *t > 0)
        .min()
        .and_then(pr_view::rfc3339));
    out["sources"] = json!(sources);
    Ok(out)
}
