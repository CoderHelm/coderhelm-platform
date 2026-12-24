//! For you's signals, gateway side: what `common::foryou_signals` reads
//! (the default branches' red episodes, deploys, repository owners, what
//! changed since a review, what a person already asked CoderHelm to do), and
//! `POST /api/foryou/act`.
//!
//! - Everything gathered here is the team's own data. Who sees which item is
//!   decided afterwards, for the signed-in user, by `foryou_signals::compute`;
//!   nothing here is shaped for one person, so the short team cache is safe.
//! - `act` never trusts the request: it reads the item again from the
//!   person's own signals and does only what that item offers.
//!   - `fix` starts CoderHelm's fix: for a red main, a run on the default
//!     branch (the alert-run path, one per red head); for failing checks on
//!     CoderHelm's own pull request, a round on its run (the CI-feedback
//!     path).
//!   - `revert` asks the worker for CoderHelm's revert pull request
//!     (`deploy_revert`), which is never merged by CoderHelm.
//!   - `merge` re-arms CoderHelm's auto-merge for the pull request, the
//!     path the pull request page uses: the gate reads every condition again.
//! - A person's ask is kept six hours on the settings table
//!   (`FORYOU#ACT#<key>#<op>`), claimed with a conditional write, so two
//!   people never start the same fix twice, and every row says "someone's
//!   on it" meanwhile.

use std::collections::BTreeMap;
use std::sync::{Arc, LazyLock};
use std::time::{Duration, Instant};

use aws_sdk_dynamodb::types::AttributeValue;
use axum::{extract::State, http::StatusCode, Extension, Json};
use base64::Engine as _;
use common::after_deploy::Notice;
use common::foryou_signals::{
    self as sig, ActClaim, BlockedMerge, Changed, Deploy, HeldUpdate, RepoFacts,
};
use common::pr_ci::MainCi;
use common::pr_overview::Alert;
use common::pr_record::PrRecord;
use serde::Deserialize;
use serde_json::{json, Value};
use tracing::{info, warn};

use super::foryou_link::user_of;
use super::run_checks::{read_key, TtlCache};
use crate::models::Claims;
use crate::AppState;

type Item = std::collections::HashMap<String, AttributeValue>;

const KEEP: Duration = Duration::from_secs(600);
const KEEP_FAILED: Duration = Duration::from_secs(60);
const TEAM_KEEP: Duration = Duration::from_secs(30);
/// Repositories whose owners are read for one page, at most.
const REPOS_READ: usize = 6;
/// Pull requests whose changes since a review are read, at most.
const CHANGES_READ: usize = 5;

static OWNERS: LazyLock<TtlCache<Arc<Option<RepoFacts>>>> = LazyLock::new(TtlCache::new);
static CHANGED: LazyLock<TtlCache<Arc<Option<Changed>>>> = LazyLock::new(TtlCache::new);
static TEAM: LazyLock<TtlCache<Arc<TeamData>>> = LazyLock::new(TtlCache::new);

/// The team's side of the signals, the same for every viewer.
#[derive(Debug, Clone, Default)]
pub struct TeamData {
    pub mains: Vec<MainCi>,
    pub deploys: Vec<Deploy>,
    pub worse: Vec<Notice>,
    pub alerts: Vec<Alert>,
}

/// Everything `Ctx` reads besides the page's own rows, records and sprint.
#[derive(Debug, Clone, Default)]
pub struct Gathered {
    pub mains: Vec<MainCi>,
    pub repos: Vec<RepoFacts>,
    pub deploys: Vec<Deploy>,
    pub worse: Vec<Notice>,
    pub alerts: Vec<Alert>,
    pub claims: Vec<ActClaim>,
    pub changed: BTreeMap<String, Changed>,
    pub held: Option<HeldUpdate>,
    pub blocked: Vec<BlockedMerge>,
    pub is_admin: bool,
    /// Reads that didn't answer within the budget, by name (the page says so).
    pub late: Vec<&'static str>,
    /// Nothing was kept for this person yet: the page goes on without
    /// signals and a background read makes them (it asks again soon).
    pub pending: bool,
    /// When the kept signals were made (unix seconds), when there are some.
    pub as_of: Option<i64>,
}

/// The kept form of a person's signals (what [`gather`] reads; the blocked
/// merges are worked out from the page's own records on every load).
#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
struct KeptSignals {
    mains: Vec<MainCi>,
    repos: Vec<RepoFacts>,
    deploys: Vec<Deploy>,
    #[serde(default)]
    worse: Vec<Notice>,
    alerts: Vec<Alert>,
    claims: Vec<ActClaim>,
    changed: BTreeMap<String, Changed>,
    held: Option<HeldUpdate>,
    owners_late: bool,
    changes_late: bool,
}

impl KeptSignals {
    fn of(g: &Gathered) -> Self {
        Self {
            mains: g.mains.clone(),
            repos: g.repos.clone(),
            deploys: g.deploys.clone(),
            worse: g.worse.clone(),
            alerts: g.alerts.clone(),
            claims: g.claims.clone(),
            changed: g.changed.clone(),
            held: g.held.clone(),
            owners_late: g.late.contains(&"Repository owners"),
            changes_late: g.late.contains(&"Changes since your review"),
        }
    }
}

/// The kept signals of one person, in the settings table.
pub fn sig_name(claims: &Claims) -> String {
    user_of(claims)
}

/// A page load's signals: ONLY the kept read of this person, never a read
/// of GitHub or of the team's tables. A kept read that a webhook touched, or
/// that is old, is shown as it is (with its age) and made again in the
/// background; with none yet, the page goes on without and one is started.
pub async fn kept(
    state: &Arc<AppState>,
    claims: &Claims,
    recs: &[PrRecord],
    joins: &common::pr_view::Joins,
) -> Gathered {
    let team = claims.team_id.as_str();
    let name = sig_name(claims);
    let t = now();
    let is_admin = matches!(claims.role.as_str(), "admin" | "owner");
    let blocked = if is_admin {
        sig::blocked_merges(recs, &joins.runs)
    } else {
        Vec::new()
    };
    let hit = super::foryou_cache::get(state, team, super::foryou_cache::KIND_SIG, &name)
        .await
        .filter(|k| k.usable(t));
    let parsed = hit.as_ref().and_then(|k| {
        serde_json::from_value::<KeptSignals>(k.doc.clone())
            .ok()
            .map(|d| (k, d))
    });
    if parsed.as_ref().is_none_or(|(k, _)| !k.fresh(t)) {
        refresh_in_background(state, claims);
    }
    let Some((k, d)) = parsed else {
        return Gathered {
            blocked,
            is_admin,
            pending: true,
            ..Default::default()
        };
    };
    let mut late = Vec::new();
    if d.owners_late {
        late.push("Repository owners");
    }
    if d.changes_late {
        late.push("Changes since your review");
    }
    Gathered {
        mains: d.mains,
        repos: d.repos,
        deploys: d.deploys,
        worse: d.worse,
        alerts: d.alerts,
        claims: d.claims,
        changed: d.changed,
        held: d.held,
        blocked,
        is_admin,
        late,
        pending: false,
        as_of: Some(k.at),
    }
}

/// Makes this person's signals again, off the page's path.
pub fn refresh_in_background(state: &Arc<AppState>, claims: &Claims) {
    let (state, claims) = (state.clone(), claims.clone());
    let key = format!("sig#{}#{}", claims.team_id, sig_name(&claims));
    super::foryou_cache::spawn_once(key, async move {
        make_kept(&state, &claims).await;
    });
}

/// Reads everything the signals rest on and keeps it for the person.
pub async fn make_kept(state: &Arc<AppState>, claims: &Claims) {
    let Ok((data, _)) = super::prs::read_all(state, &claims.team_id).await else {
        return;
    };
    let records = common::pr_view::records_of(&claims.team_id, &data.0);
    let g = gather(state, claims, &records, &data.1, true).await;
    let doc = serde_json::to_value(KeptSignals::of(&g)).unwrap_or_default();
    super::foryou_cache::put(
        state,
        &claims.team_id,
        super::foryou_cache::KIND_SIG,
        &sig_name(claims),
        &doc,
    )
    .await;
    // The person's kept page was made without these signals (or with older
    // ones): it is made again by their next look.
    super::foryou_cache::touch(
        state,
        &claims.team_id,
        &[super::foryou_cache::KIND_PAGE],
        Some(&sig_name(claims)),
        false,
    )
    .await;
}

fn now() -> i64 {
    chrono::Utc::now().timestamp()
}

fn s(v: &str) -> AttributeValue {
    AttributeValue::S(v.to_string())
}

// ── Reads ───────────────────────────────────────────────────────────────────

async fn team_data(state: &AppState, team: &str, fresh: bool) -> Arc<TeamData> {
    let installation = super::api::get_team_installation_id(state, team)
        .await
        .unwrap_or(0);
    let key = read_key(installation, &format!("foryou-sig#{team}"));
    let at = Instant::now();
    if !fresh {
        if let Some(hit) = TEAM.get(&key, at) {
            return hit;
        }
    }
    let t = now();
    let tables = super::prs::tables(state);
    let (mains, deploys, worse, alerts) = tokio::join!(
        async {
            match super::prs::items_under(state, team, common::pr_ci::MAIN_PREFIX).await {
                Ok(items) => common::pr_ci::from_items(team, &items),
                Err(e) => {
                    warn!(error = %e, "For you: default branches not read");
                    Vec::new()
                }
            }
        },
        deploys_since(state, team, t - 4 * 86_400),
        async {
            common::after_deploy::notices(&state.dynamo, &state.config.settings_table_name, team, t)
                .await
                .unwrap_or_else(|e| {
                    warn!(error = %e, "For you: changes that got worse not read");
                    Vec::new()
                })
        },
        common::pr_overview_read::security_alerts(&tables, team, t),
    );
    let v = Arc::new(TeamData {
        mains,
        deploys,
        worse,
        alerts: alerts.open,
    });
    TEAM.put(key, v.clone(), TEAM_KEEP, at);
    v
}

/// The deploy runs recorded since `from` (`deploy_stats`: `DRUN#<created>#...`).
async fn deploys_since(state: &AppState, team: &str, from: i64) -> Vec<Deploy> {
    let Some(a) = common::pr_view::rfc3339(from) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    let mut start: Option<Item> = None;
    loop {
        let page = state
            .dynamo
            .query()
            .table_name(&state.config.settings_table_name)
            .key_condition_expression("pk = :pk AND sk BETWEEN :a AND :b")
            .expression_attribute_values(":pk", s(team))
            .expression_attribute_values(":a", s(&format!("{}{a}", common::deploy_stats::PREFIX)))
            .expression_attribute_values(":b", s(&format!("{}9", common::deploy_stats::PREFIX)))
            .set_exclusive_start_key(start)
            .send()
            .await;
        let Ok(page) = page else { return out };
        for i in page.items() {
            let st = |k: &str| {
                i.get(k)
                    .and_then(|v| v.as_s().ok())
                    .map(String::as_str)
                    .unwrap_or("")
            };
            let at = chrono::DateTime::parse_from_rfc3339(st("created_at"))
                .map(|d| d.timestamp())
                .unwrap_or(0);
            let outcome = match st("outcome") {
                "failed" => "failed",
                "succeeded" => "succeeded",
                _ => continue,
            };
            out.push(Deploy {
                repo: st("repo").to_string(),
                env: st("environment_name").to_string(),
                env_class: st("environment").to_string(),
                outcome: outcome.to_string(),
                head_sha: st("head_sha").to_string(),
                run_id: i
                    .get("run_id")
                    .and_then(|v| v.as_n().ok())
                    .and_then(|n| n.parse().ok())
                    .unwrap_or(0),
                at,
            });
        }
        start = page.last_evaluated_key().cloned();
        if start.is_none() {
            return out;
        }
    }
}

async fn get_json(state: &AppState, token: &str, url: &str) -> Option<Value> {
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

/// A repository's owners (people with admin rights) and its CODEOWNERS file.
/// A part GitHub won't give stays empty.
async fn read_facts(state: &AppState, token: &str, repo: &str) -> Option<RepoFacts> {
    let admins = get_json(
        state,
        token,
        &format!("https://api.github.com/repos/{repo}/collaborators?permission=admin&per_page=30"),
    )
    .await;
    let mut codeowners = None;
    for p in [".github/CODEOWNERS", "CODEOWNERS", "docs/CODEOWNERS"] {
        let Some(f) = get_json(
            state,
            token,
            &format!("https://api.github.com/repos/{repo}/contents/{p}"),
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
        if let Some(text) = base64::engine::general_purpose::STANDARD
            .decode(b64)
            .ok()
            .and_then(|b| String::from_utf8(b).ok())
        {
            codeowners = Some(text);
            break;
        }
    }
    if admins.is_none() && codeowners.is_none() {
        return None;
    }
    Some(RepoFacts {
        repo: repo.to_string(),
        owners: admins
            .as_ref()
            .and_then(Value::as_array)
            .map(|a| {
                a.iter()
                    .filter_map(|u| u["login"].as_str().map(str::to_string))
                    .collect()
            })
            .unwrap_or_default(),
        codeowners,
    })
}

async fn repo_facts(state: &AppState, team: &str, repos: &[String]) -> Vec<RepoFacts> {
    let mut out = Vec::new();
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
    for r in repos.iter().take(REPOS_READ) {
        let key = read_key(
            installation,
            &format!("foryou-owners#{}", r.to_ascii_lowercase()),
        );
        match OWNERS.get(&key, Instant::now()) {
            Some(hit) => out.extend(hit.as_ref().clone()),
            None => want.push(r),
        }
    }
    if want.is_empty() {
        return out;
    }
    let Some(token) = super::brain::github_token(state, team).await else {
        return out;
    };
    let reads = want.iter().map(|r| async {
        let got = read_facts(state, &token, r).await;
        (r.to_string(), got)
    });
    for (repo, got) in futures::future::join_all(reads).await {
        let key = read_key(
            installation,
            &format!("foryou-owners#{}", repo.to_ascii_lowercase()),
        );
        let keep = if got.is_some() { KEEP } else { KEEP_FAILED };
        OWNERS.put(key, Arc::new(got.clone()), keep, Instant::now());
        out.extend(got);
    }
    out
}

/// What changed on a pull request between the viewer's review and its head.
async fn changes_since(
    state: &AppState,
    team: &str,
    repo: &str,
    from: &str,
    to: &str,
) -> BTreeMap<String, Changed> {
    let installation = super::api::get_team_installation_id(state, team)
        .await
        .unwrap_or(0);
    let key = read_key(installation, &format!("foryou-changed#{repo}#{from}#{to}"));
    if let Some(hit) = CHANGED.get(&key, Instant::now()) {
        return hit
            .as_ref()
            .clone()
            .map(|c| BTreeMap::from([(repo.to_string(), c)]))
            .unwrap_or_default();
    }
    let got = async {
        let token = super::brain::github_token(state, team).await?;
        let r = get_json(
            state,
            &token,
            &format!("https://api.github.com/repos/{repo}/compare/{from}...{to}"),
        )
        .await?;
        Some(Changed {
            commits: r["total_commits"].as_u64().unwrap_or(0) as u32,
            files: r["files"]
                .as_array()
                .map(|f| {
                    f.iter()
                        .filter_map(|x| x["filename"].as_str().map(str::to_string))
                        .take(20)
                        .collect()
                })
                .unwrap_or_default(),
        })
    }
    .await;
    let keep = if got.is_some() { KEEP } else { KEEP_FAILED };
    CHANGED.put(key, Arc::new(got.clone()), keep, Instant::now());
    got.map(|c| BTreeMap::from([(repo.to_string(), c)]))
        .unwrap_or_default()
}

pub(crate) async fn claims_of(state: &AppState, team: &str, t: i64) -> Vec<ActClaim> {
    let Ok(r) = state
        .dynamo
        .query()
        .table_name(&state.config.settings_table_name)
        .key_condition_expression("pk = :pk AND begins_with(sk, :p)")
        .expression_attribute_values(":pk", s(team))
        .expression_attribute_values(":p", s(sig::CLAIM_PREFIX))
        .send()
        .await
    else {
        return Vec::new();
    };
    r.items()
        .iter()
        .filter_map(|i| sig::claim_from_item(i, t))
        .collect()
}

/// The install's held update, for an install admin on a self-hosted install.
async fn held_update(state: &AppState, claims: &Claims, t: i64) -> Option<HeldUpdate> {
    if !super::system::has_updater() || !super::api::is_platform_admin(claims) {
        return None;
    }
    let body = tokio::time::timeout(
        Duration::from_secs(3),
        super::system::call(state, json!({ "action": "status" })),
    )
    .await
    .ok()?
    .ok()?;
    sig::held_update_of(&body, t)
}

/// What the page needs for `claims`' signals.
pub async fn gather(
    state: &AppState,
    claims: &Claims,
    recs: &[PrRecord],
    joins: &common::pr_view::Joins,
    fresh: bool,
) -> Gathered {
    let team = claims.team_id.as_str();
    let t = now();
    let is_admin = matches!(claims.role.as_str(), "admin" | "owner");
    let data = team_data(state, team, fresh).await;
    let red: Vec<String> = data
        .mains
        .iter()
        .filter(|m| m.red_now().is_some())
        .map(|m| m.repo.clone())
        .chain(
            data.alerts
                .iter()
                .filter(|a| !a.has_pr)
                .map(|a| a.repo.clone()),
        )
        .chain(
            recs.iter()
                .filter(|r| r.is_open() && r.category == "security")
                .map(|r| r.repo.clone()),
        )
        .collect::<std::collections::BTreeSet<_>>()
        .into_iter()
        .collect();
    let login = claims.github_login.clone().unwrap_or_default();
    // Pull requests the viewer reviewed before the author pushed again.
    let stale: Vec<(String, String, String)> = recs
        .iter()
        .filter(|r| r.is_open() && !login.is_empty())
        .filter_map(|r| {
            let (_, v) = r
                .reviews
                .iter()
                .find(|(who, v)| who.eq_ignore_ascii_case(&login) && !v.sha.is_empty())?;
            (v.sha != r.head_sha && r.last_author_action_at > v.at)
                .then(|| (r.repo.clone(), v.sha.clone(), r.head_sha.clone()))
        })
        .take(CHANGES_READ)
        .collect();
    // GitHub is asked for the owners and the changes since a review; a read
    // that doesn't answer within the budget adds nothing (the signal is
    // built from the records without it) and the page goes on.
    let budget = super::foryou::FOR_YOU_BUDGET;
    let (repos, held, claim_list, changed_list) = tokio::join!(
        async {
            match tokio::time::timeout(budget, repo_facts(state, team, &red)).await {
                Ok(r) => (r, false),
                Err(_) => {
                    warn!("For you: repository owners not read in time");
                    (Vec::new(), true)
                }
            }
        },
        async {
            if is_admin {
                held_update(state, claims, t).await
            } else {
                None
            }
        },
        claims_of(state, team, t),
        // One at a time against the budget: a slow repository doesn't take
        // the answered ones with it.
        futures::future::join_all(stale.iter().map(|(repo, from, to)| async move {
            match tokio::time::timeout(budget, changes_since(state, team, repo, from, to)).await {
                Ok(c) => (c, false),
                Err(_) => {
                    warn!(repo, "For you: changes since a review not read in time");
                    (BTreeMap::new(), true)
                }
            }
        })),
    );
    let (repos, owners_late) = repos;
    let mut late: Vec<&'static str> = Vec::new();
    if owners_late {
        late.push("Repository owners");
    }
    if changed_list.iter().any(|(_, l)| *l) {
        late.push("Changes since your review");
    }
    let changed_list: Vec<_> = changed_list.into_iter().map(|(c, _)| c).collect();
    // `changes_since` answers by repository; the key the signals read is
    // `owner/name#number`.
    let mut changed = BTreeMap::new();
    for ((repo, from, _), list) in stale.iter().zip(changed_list) {
        for (_, c) in list {
            if let Some(r) = recs.iter().find(|r| {
                &r.repo == repo
                    && r.reviews
                        .iter()
                        .any(|(w, v)| w.eq_ignore_ascii_case(&login) && &v.sha == from)
            }) {
                changed.insert(format!("{}#{}", r.repo, r.number), c);
            }
        }
    }
    Gathered {
        blocked: if is_admin {
            sig::blocked_merges(recs, &joins.runs)
        } else {
            Vec::new()
        },
        mains: data.mains.clone(),
        repos,
        deploys: data.deploys.clone(),
        worse: data.worse.clone(),
        alerts: data.alerts.clone(),
        claims: claim_list,
        changed,
        held,
        is_admin,
        late,
        pending: false,
        as_of: None,
    }
}

// ── Claims ──────────────────────────────────────────────────────────────────

/// Writes the person's ask unless the same ask is live; `Err` carries who
/// asked first.
pub(crate) async fn claim(
    state: &AppState,
    team: &str,
    key: &str,
    op: &str,
    by: &str,
    what: &str,
    t: i64,
) -> Result<(), String> {
    match sig::take_claim(
        &state.dynamo,
        &state.config.settings_table_name,
        team,
        key,
        op,
        by,
        what,
        t,
    )
    .await
    {
        Ok(true) => {
            asks_moved(state, team).await;
            Ok(())
        }
        Ok(false) => Err("Someone already asked for this a moment ago.".into()),
        Err(e) => {
            warn!(error = %e, "For you: ask not recorded");
            Err("That couldn't be saved. Try again.".into())
        }
    }
}

pub(crate) async fn finish_claim(
    state: &AppState,
    team: &str,
    key: &str,
    op: &str,
    what: &str,
    href: &str,
) {
    let _ = state
        .dynamo
        .update_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", s(team))
        .key("sk", s(&sig::claim_sk(key, op)))
        .update_expression("SET what = :w, href = :h")
        .expression_attribute_values(":w", s(what))
        .expression_attribute_values(":h", s(href))
        .send()
        .await;
    asks_moved(state, team).await;
}

pub(crate) async fn release_claim(state: &AppState, team: &str, key: &str, op: &str) {
    let _ = state
        .dynamo
        .delete_item()
        .table_name(&state.config.settings_table_name)
        .key("pk", s(team))
        .key("sk", s(&sig::claim_sk(key, op)))
        .send()
        .await;
    asks_moved(state, team).await;
}

/// What people asked CoderHelm to do is part of everyone's kept signals and
/// pages: they are made again (shown meanwhile, with their age).
async fn asks_moved(state: &AppState, team: &str) {
    super::foryou_cache::touch(
        state,
        team,
        &[
            super::foryou_cache::KIND_SIG,
            super::foryou_cache::KIND_PAGE,
        ],
        None,
        false,
    )
    .await;
}

// ── POST /api/foryou/act ────────────────────────────────────────────────────

#[derive(Deserialize)]
pub struct ActBody {
    pub key: String,
    pub op: String,
    /// "Run on" for a fix: `cloud`, or `machine:<device id>` (an admin's
    /// pick, or the machine's owner's, where its owner allows the kind:
    /// alert fixes for a red main, CI fixes for failing checks). Left out:
    /// the team's "Where work runs".
    #[serde(default, rename = "where")]
    pub run_where: Option<String>,
}

pub(crate) type Refusal = (StatusCode, Json<Value>);

pub(crate) fn refuse(code: StatusCode, msg: &str) -> Refusal {
    (code, Json(json!({ "error": msg })))
}

/// The evidence lines of a red default branch.
fn red_evidence(m: &MainCi) -> Vec<String> {
    m.red_now()
        .map(|e| {
            e.checks
                .iter()
                .map(|c| format!("`{c}` is failing on the default branch"))
                .collect()
        })
        .unwrap_or_default()
}

/// What an op needs from the item it acts on, read from the item (the
/// server's own copy of it).
#[derive(Debug, PartialEq)]
pub enum Plan {
    /// Start a fix run for a red default branch.
    FixMain {
        repo: String,
    },
    /// A fix round on the run of CoderHelm's own pull request.
    FixChecks {
        repo: String,
        number: u64,
    },
    Revert {
        repo: String,
        number: u64,
        sha: String,
        cause: &'static str,
    },
    Merge {
        repo: String,
        number: u64,
    },
    /// A fix run or a revert for a change after which something got worse
    /// (`after_deploy::ask`).
    Worse {
        repo: String,
        number: u64,
    },
}

/// Pure: what `op` on `item` means. The repository, number and commit come
/// from the item and the team's own records, never from the request.
pub fn plan_of(
    item: &Value,
    op: &str,
    mains: &[MainCi],
    recs: &[PrRecord],
    deploys: &[Deploy],
) -> Option<Plan> {
    let kind = item["kind"].as_str()?;
    match (kind, op) {
        ("main_red", "fix") => Some(Plan::FixMain {
            repo: item["where"].as_str()?.to_string(),
        }),
        ("main_red", "revert") => {
            let repo = item["where"].as_str()?;
            let m = mains.iter().find(|m| m.repo.eq_ignore_ascii_case(repo))?;
            let c = sig::revert_target(recs, m)?;
            Some(Plan::Revert {
                repo: c.repo.clone(),
                number: c.number,
                sha: m.red_now()?.sha.clone(),
                cause: "main_red",
            })
        }
        ("deploy_failed", "revert") => {
            let repo = item["where"].as_str()?;
            let run: u64 = item["key"].as_str()?.rsplit(':').next()?.parse().ok()?;
            let number = item["pr"]["number"].as_u64()?;
            let d = deploys
                .iter()
                .find(|d| d.run_id == run && d.repo.eq_ignore_ascii_case(repo))?;
            // The deploy ran the commit that pull request made.
            let pr = recs
                .iter()
                .find(|r| r.repo.eq_ignore_ascii_case(repo) && r.number == number)?;
            sig::commit_is(pr, &d.head_sha).then(|| Plan::Revert {
                repo: repo.to_string(),
                number,
                sha: d.head_sha.clone(),
                cause: "deploy_failed",
            })
        }
        ("change_worse", "fix" | "revert") => {
            let (repo, number) = common::after_deploy::of_key(item["key"].as_str()?)?;
            Some(Plan::Worse { repo, number })
        }
        ("checks_failing", "fix") => Some(Plan::FixChecks {
            repo: item["pr"]["repo"].as_str()?.to_string(),
            number: item["pr"]["number"].as_u64()?,
        }),
        ("ready_to_merge", "merge") => Some(Plan::Merge {
            repo: item["pr"]["repo"].as_str()?.to_string(),
            number: item["pr"]["number"].as_u64()?,
        }),
        _ => None,
    }
}

fn member(claims: &Claims) -> Result<(), Refusal> {
    claims.require_role(1).map_err(|_| {
        refuse(
            StatusCode::FORBIDDEN,
            "Your role can't ask CoderHelm to do this.",
        )
    })
}

/// Starting work is for members and above, and for the roles that hold the
/// runs capability.
pub(crate) async fn may_start(state: &AppState, claims: &Claims) -> Result<(), Refusal> {
    member(claims)?;
    let holder = super::roles::holder_for(state, claims).await;
    if !holder.holds("runs") {
        return Err(refuse(
            StatusCode::FORBIDDEN,
            "Your role can't start runs. Ask an admin for member access.",
        ));
    }
    Ok(())
}

/// POST /api/foryou/act: one secondary action of one of your own items.
pub async fn act(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Json(body): Json<ActBody>,
) -> Result<Json<Value>, Refusal> {
    if !matches!(body.op.as_str(), "fix" | "revert" | "merge")
        || body.key.is_empty()
        || body.key.len() > 300
        || body.key.chars().any(char::is_control)
    {
        return Err(refuse(
            StatusCode::BAD_REQUEST,
            "That action isn't one CoderHelm offers.",
        ));
    }
    if body.op == "merge" {
        member(&claims)?;
    } else {
        may_start(&state, &claims).await?;
    }
    let login = claims
        .github_login
        .clone()
        .filter(|l| !l.trim().is_empty())
        .ok_or_else(|| refuse(StatusCode::CONFLICT, "Connect GitHub first."))?;
    // The item, read again from the person's own page.
    let (data, _) = super::prs::read_all(&state, &claims.team_id)
        .await
        .map_err(|c| refuse(c, "Pull requests couldn't be read."))?;
    let t = now();
    let rows = common::pr_view::rows(&claims.team_id, &data.0, &data.1, Some(&login), t);
    let recs = common::pr_view::records_of(&claims.team_id, &data.0);
    let g = gather(&state, &claims, &recs, &data.1, true).await;
    let none = BTreeMap::new();
    let signals = sig::compute(&sig::Ctx {
        login: &login,
        is_admin: g.is_admin,
        now: t,
        rows: &rows,
        records: &recs,
        mains: &g.mains,
        repos: &g.repos,
        deploys: &g.deploys,
        worse: &g.worse,
        alerts: &g.alerts,
        sla: common::pr_overview::Sla::default(),
        risk: &[],
        blocked: &g.blocked,
        held_update: g.held.as_ref(),
        claims: &g.claims,
        changed: &none,
    });
    let Some(item) = sig::find(&signals, &body.key) else {
        return Err(refuse(
            StatusCode::GONE,
            "That item isn't on your page any more. It may already be handled.",
        ));
    };
    if !sig::offers(item, &body.op) {
        return Err(refuse(
            StatusCode::CONFLICT,
            "Someone is already on it, or it can't be done from here now.",
        ));
    }
    let Some(plan) = plan_of(item, &body.op, &g.mains, &recs, &g.deploys) else {
        return Err(refuse(
            StatusCode::CONFLICT,
            "That can't be done from here.",
        ));
    };
    let by = format!("@{login}");
    // "Run on", checked before anything is claimed.
    let chosen = match (&plan, body.op.as_str()) {
        (Plan::FixMain { .. }, _) | (Plan::Worse { .. }, "fix") => {
            Some(runner_api::team_work::WorkKind::Alert)
        }
        (Plan::FixChecks { .. }, _) => Some(runner_api::team_work::WorkKind::CiAndReview),
        _ => None,
    };
    let chosen = match chosen {
        Some(kind) => {
            super::local_runs::route_of_where(&state, &claims, body.run_where.as_deref(), kind)
                .await
                .map_err(|e| super::security::refused_where(&e))?
        }
        None => None,
    };
    let installation = super::api::get_team_installation_id(&state, &claims.team_id)
        .await
        .map_err(|c| refuse(c, "The GitHub app isn't installed."))?;
    let team = claims.team_id.as_str();
    let key = body.key.as_str();
    let op = body.op.as_str();
    match plan {
        Plan::Worse { repo, number } => {
            super::after_deploy::ask(
                &state,
                &claims,
                &repo,
                number,
                op,
                chosen.as_ref().map(|c| c.route.clone()),
            )
            .await
        }
        Plan::Merge { repo, number } => {
            let (owner, name) = repo
                .split_once('/')
                .ok_or_else(|| refuse(StatusCode::BAD_REQUEST, "No such repository."))?;
            super::reviewer::authorize_gate_control(claims.role_level(), true)
                .map_err(|c| refuse(c, "Your role can't merge."))?;
            let actor = common::merge_gate::Actor {
                by: login.clone(),
                is_login: true,
                via: common::merge_gate::VIA_DASHBOARD,
            };
            let out = super::merge_control::apply(
                &state,
                team,
                installation,
                owner,
                name,
                number,
                common::merge_gate::Control::Rearm,
                &actor,
            )
            .await
            .map_err(|c| refuse(c, "CoderHelm couldn't reach GitHub."))?;
            if !out.ok {
                return Err(refuse(StatusCode::CONFLICT, &out.message));
            }
            info!(team, repo = %repo, number, "For you: merge asked for");
            Ok(Json(json!({ "effect": out.message })))
        }
        Plan::FixMain { repo } => {
            let (owner, name) = repo
                .split_once('/')
                .ok_or_else(|| refuse(StatusCode::BAD_REQUEST, "No such repository."))?;
            let m = g
                .mains
                .iter()
                .find(|m| m.repo.eq_ignore_ascii_case(&repo))
                .ok_or_else(|| refuse(StatusCode::GONE, "main isn't red any more."))?;
            let sha = m.red_now().map(|e| e.sha.clone()).unwrap_or_default();
            let ticket = format!(
                "mainred-{}-{}",
                repo.replace('/', "-"),
                sha.get(..7).unwrap_or(&sha)
            );
            claim(&state, team, key, op, &by, sig::claim_words("fix"), t)
                .await
                .map_err(|e| refuse(StatusCode::CONFLICT, &e))?;
            let started = start_main_fix(
                &state,
                &claims,
                installation,
                (owner, name),
                m,
                &ticket,
                chosen.as_ref().map(|c| c.route.clone()),
            )
            .await;
            match started {
                Ok(()) => {
                    finish_claim(&state, team, key, op, sig::claim_words("fix"), "/runs").await;
                    info!(team, repo = %repo, "For you: a fix of a red main was asked for");
                    Ok(Json(json!({
                        "effect": format!(
                            "CoderHelm is working on a fix{}. It opens a pull request for the team to review.",
                            super::local_runs::Chosen::on(chosen.as_ref())
                        ),
                        "href": "/runs",
                        "runs_on": chosen.as_ref().map(|c| c.label.clone()),
                    })))
                }
                Err(e) => {
                    release_claim(&state, team, key, op).await;
                    Err(e)
                }
            }
        }
        Plan::FixChecks { repo, number } => {
            let rec = recs
                .iter()
                .find(|r| r.repo.eq_ignore_ascii_case(&repo) && r.number == number)
                .ok_or_else(|| refuse(StatusCode::GONE, "That pull request isn't here."))?;
            let run_id = rec.coderhelm.run_id.clone();
            if run_id.is_empty() {
                return Err(refuse(
                    StatusCode::CONFLICT,
                    "CoderHelm has no run on that pull request.",
                ));
            }
            let (owner, name) = repo
                .split_once('/')
                .ok_or_else(|| refuse(StatusCode::BAD_REQUEST, "No such repository."))?;
            claim(&state, team, key, op, &by, sig::claim_words("fix"), t)
                .await
                .map_err(|e| refuse(StatusCode::CONFLICT, &e))?;
            let failing: Vec<String> = rec
                .checks
                .iter()
                .filter(|(_, c)| {
                    c.status == "completed"
                        && matches!(c.conclusion.as_str(), "failure" | "timed_out" | "error")
                })
                .map(|(n, _)| format!("- `{n}`"))
                .collect();
            // "Run on": the round goes where the person chose, once
            // (`local_run::fix_route` reads and clears it).
            if let Some(c) = &chosen {
                if let Err(e) = super::local_runs::tables(&state)
                    .set_run(
                        team,
                        &run_id,
                        &[(
                            "local_fix_pending",
                            aws_sdk_dynamodb::types::AttributeValue::S(c.route.clone()),
                        )],
                    )
                    .await
                {
                    warn!(error = %e, "For you: where the fix round runs wasn't saved");
                    release_claim(&state, team, key, op).await;
                    return Err(refuse(
                        StatusCode::BAD_GATEWAY,
                        "CoderHelm couldn't be reached. Try again.",
                    ));
                }
            }
            let msg = crate::models::WorkerMessage::Feedback(crate::models::FeedbackMessage {
                team_id: team.to_string(),
                installation_id: installation,
                run_id: run_id.clone(),
                repo_owner: owner.to_string(),
                repo_name: name.to_string(),
                pr_number: number,
                review_id: 0,
                review_body: format!(
                    "{by} asked CoderHelm to fix the failing checks on `{}`:\n\n{}\n\nFix the application code this pull request changed so they pass. Do not skip or loosen the checks.",
                    rec.head_sha.get(..7).unwrap_or(&rec.head_sha),
                    failing.join("\n")
                ),
                comments: Vec::new(),
                trigger_author: String::new(),
                ..Default::default()
            });
            let queue = if state.config.feedback_queue_url.is_empty() {
                &state.config.ticket_queue_url
            } else {
                &state.config.feedback_queue_url
            };
            if let Err(e) = super::github_webhook::send_to_queue(&state, queue, &msg).await {
                warn!(error = ?e, "For you: fix round not queued");
                release_claim(&state, team, key, op).await;
                return Err(refuse(
                    StatusCode::BAD_GATEWAY,
                    "CoderHelm couldn't be reached. Try again.",
                ));
            }
            let href = format!("/runs/detail?id={}", urlencoding::encode(&run_id));
            finish_claim(&state, team, key, op, sig::claim_words("fix"), &href).await;
            Ok(Json(json!({
                "effect": format!(
                    "CoderHelm is fixing the failing checks{}. The result shows here when they run again.",
                    super::local_runs::Chosen::on(chosen.as_ref())
                ),
                "href": href,
                "runs_on": chosen.as_ref().map(|c| c.label.clone()),
            })))
        }
        Plan::Revert {
            repo,
            number,
            sha,
            cause,
        } => {
            let (owner, name) = repo
                .split_once('/')
                .ok_or_else(|| refuse(StatusCode::BAD_REQUEST, "No such repository."))?;
            let base = g
                .mains
                .iter()
                .find(|m| m.repo.eq_ignore_ascii_case(&repo))
                .map(|m| m.branch.clone())
                .filter(|b| !b.is_empty())
                .unwrap_or_else(|| "main".to_string());
            let evidence = g
                .mains
                .iter()
                .find(|m| m.repo.eq_ignore_ascii_case(&repo))
                .map(red_evidence)
                .unwrap_or_default();
            claim(&state, team, key, op, &by, sig::claim_words("revert"), t)
                .await
                .map_err(|e| refuse(StatusCode::CONFLICT, &e))?;
            let msg =
                crate::models::WorkerMessage::ForYouRevert(common::messages::ForYouRevertMessage {
                    team_id: team.to_string(),
                    installation_id: installation,
                    repo_owner: owner.to_string(),
                    repo_name: name.to_string(),
                    pr_number: number,
                    merge_sha: sha,
                    base_branch: base,
                    cause: cause.to_string(),
                    evidence,
                    key: key.to_string(),
                });
            if let Err(e) =
                super::github_webhook::send_to_queue(&state, &state.config.ticket_queue_url, &msg)
                    .await
            {
                warn!(error = ?e, "For you: revert not queued");
                release_claim(&state, team, key, op).await;
                return Err(refuse(
                    StatusCode::BAD_GATEWAY,
                    "CoderHelm couldn't be reached. Try again.",
                ));
            }
            info!(team, repo = %repo, number, "For you: a revert was asked for");
            Ok(Json(json!({
                "effect": "CoderHelm is opening a revert pull request. It is not merged without your team's approval.",
            })))
        }
    }
}

/// The run that fixes a red default branch: the alert-run path, one per red
/// head (`trigger_gate` keeps a second ask from starting a second run).
async fn start_main_fix(
    state: &AppState,
    claims: &Claims,
    installation: u64,
    (owner, name): (&str, &str),
    m: &MainCi,
    ticket: &str,
    route: Option<String>,
) -> Result<(), Refusal> {
    use crate::models::{TicketMessage, TicketSource, WorkerMessage};
    if super::github_webhook::check_run_budget(state, &claims.team_id)
        .await
        .is_some()
    {
        return Err(refuse(
            StatusCode::TOO_MANY_REQUESTS,
            "The monthly token limit is reached, so no new work can start.",
        ));
    }
    let (content, reopened) = super::trigger_gate::alert_firing();
    match super::trigger_gate::gate_ticket_trigger(
        state,
        &claims.team_id,
        ticket,
        content,
        true,
        reopened,
        None,
        false,
    )
    .await
    {
        super::trigger_gate::TicketGate::Enqueue => {}
        _ => {
            return Err(refuse(
                StatusCode::CONFLICT,
                "A run is already working on this red main.",
            ))
        }
    }
    let ep = m.red_now();
    let checks = ep
        .map(|e| {
            e.checks
                .iter()
                .map(|c| format!("- `{c}`"))
                .collect::<Vec<_>>()
                .join("\n")
        })
        .unwrap_or_default();
    let sha = ep.map(|e| e.sha.clone()).unwrap_or_default();
    let body = format!(
        "The default branch `{branch}` of {owner}/{name} is red. These checks fail on {short}:\n\n{checks}\n\nFind why they fail and fix the cause in a pull request against `{branch}`. If a recent change broke them, fix forward; do not disable or loosen a check. Say what failed and why in the pull request.\n\nAsked for from For you.",
        branch = if m.branch.is_empty() { "main" } else { m.branch.as_str() },
        short = sha.get(..7).unwrap_or(&sha),
    );
    let message = WorkerMessage::Ticket(TicketMessage {
        team_id: claims.team_id.clone(),
        installation_id: installation,
        source: TicketSource::Alert,
        ticket_id: ticket.to_string(),
        title: format!("Fix the red default branch of {owner}/{name}"),
        body,
        repo_owner: owner.to_string(),
        repo_name: name.to_string(),
        issue_number: 0,
        sender: claims
            .github_login
            .clone()
            .unwrap_or_else(|| claims.email.clone()),
        requester: common::requester::Requester::member(
            claims.github_login.as_deref(),
            &claims.email,
        ),
        base_branch: if m.branch.is_empty() {
            "main".to_string()
        } else {
            m.branch.clone()
        },
        image_attachments: vec![],
        route_override: route,
        ..Default::default()
    });
    super::github_webhook::send_to_queue(state, &state.config.ticket_queue_url, &message)
        .await
        .map_err(|e| {
            warn!(error = ?e, user = %user_of(claims), "For you: fix run not queued");
            refuse(
                StatusCode::BAD_GATEWAY,
                "CoderHelm couldn't be reached. Try again.",
            )
        })?;
    Ok(())
}

#[cfg(test)]
mod tests;
