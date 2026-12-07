//! What the pull request search would not give, read from REST instead.
//!
//! GitHub's GraphQL answers some installations without a pull request's
//! reviews, its head's checks or its base branch's rule (a field refused for
//! want of a permission, or one too heavy for GitHub to finish). Each of
//! those has a REST read that a smaller permission covers:
//!
//! - the reviews: `GET /pulls/{n}/reviews` (Pull requests: read), each with
//!   the commit it was on;
//! - the head's checks: `GET /commits/{sha}/check-runs` (Checks: read) and
//!   `/commits/{sha}/status` (Commit statuses: read);
//! - the base branch's rule: `GET /branches/{b}/protection`
//!   (Administration: read), whose 404 "Branch not protected" is a real
//!   answer: no rule.
//!
//! The answers are put into the search node in the search's own shape
//! (`common::pr_record::rest_*`), so the record and the history row are
//! written by the one path. What REST would not give either stays unread on
//! the record, and the overview says "not available", never zero.
//!
//! Within the rate budget and incremental: a pull request's reviews are read
//! again only when GitHub says it changed since the last fill
//! (`PrRecord::rest_updated_at`), a head's checks only when the head moved
//! or a check was still running, a branch's rule once per sync.

use std::collections::{BTreeSet, HashMap};

use common::pr_history::{self, History};
use common::pr_record::{self, PrRecord};
use serde_json::Value;
use tracing::{info, warn};

use crate::clients::github::GitHubClient;
use crate::clients::github_budget::SweepGate;
use crate::WorkerState;

/// Most REST requests one team's sync makes for what the search left out:
/// the rest waits for the next sweep, which continues where this one ended.
pub const MAX_CALLS: u32 = 240;

/// What one sync filled and what REST refused too.
#[derive(Debug, Default)]
pub struct Filled {
    pub calls: u32,
    /// Kinds of data (`reviews`, `checks`, `rules`) GitHub's REST refused
    /// as well: the installation lacks the permission.
    pub refused: BTreeSet<&'static str>,
    /// The budget or the call cap ended the filling before all was read.
    pub stopped: bool,
}

pub struct Filler<'a> {
    state: &'a WorkerState,
    installation_id: u64,
    github: &'a GitHubClient,
    /// (repository, base branch) to its rule as the search's `baseRef`; None
    /// when it could not be read.
    rules: HashMap<(String, String), Option<Value>>,
    pub done: Filled,
}

fn ts(v: &Value) -> i64 {
    v.as_str()
        .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok())
        .map(|d| d.timestamp())
        .unwrap_or(0)
}

impl<'a> Filler<'a> {
    pub fn new(state: &'a WorkerState, installation_id: u64, github: &'a GitHubClient) -> Self {
        Filler {
            state,
            installation_id,
            github,
            rules: HashMap::new(),
            done: Filled::default(),
        }
    }

    /// One counted request, if the call cap and the shared budget allow it.
    async fn may(&mut self, gate: &mut SweepGate) -> bool {
        if self.done.stopped {
            return false;
        }
        if self.done.calls >= MAX_CALLS || !gate.allows(self.state, self.installation_id, 1).await {
            self.done.stopped = true;
            return false;
        }
        self.done.calls += 1;
        true
    }

    /// GET a path that needs `permission`: Some(body), or None when it could
    /// not be read (refused for want of the permission, noted in
    /// `done.refused` under `kind`, or failed).
    async fn read(
        &mut self,
        gate: &mut SweepGate,
        kind: &'static str,
        permission: &str,
        path: &str,
    ) -> Option<Value> {
        if !self.may(gate).await {
            return None;
        }
        match self.github.get_granted(permission, path).await {
            Ok(Some(v)) => Some(v),
            Ok(None) => {
                self.done.refused.insert(kind);
                None
            }
            Err(e) => {
                warn!(path, error = %e, "Pull request sync: REST read failed");
                None
            }
        }
    }

    /// The pull request's reviews, every page (up to 300).
    async fn reviews(
        &mut self,
        gate: &mut SweepGate,
        repo: &str,
        number: u64,
    ) -> Option<Vec<Value>> {
        let mut all = Vec::new();
        for page in 1..=3 {
            let path = format!("/repos/{repo}/pulls/{number}/reviews?per_page=100&page={page}");
            let v = self.read(gate, "reviews", "pull_requests", &path).await?;
            let batch = v.as_array().cloned()?;
            let full = batch.len() >= 100;
            all.extend(batch);
            if !full {
                break;
            }
        }
        Some(all)
    }

    /// Puts into `node` what it came without and REST gives. `existing` is
    /// the record already held (its reads are not repeated while GitHub says
    /// nothing changed), `open` whether the pull request is open (checks and
    /// the rule matter only then, and the commit each review was on).
    pub async fn fill(
        &mut self,
        gate: &mut SweepGate,
        node: &mut Value,
        existing: Option<&PrRecord>,
        known_history: Option<&History>,
    ) {
        let lacks = pr_record::node_lacks(node);
        if lacks.is_empty() {
            return;
        }
        let repo = node["repository"]["nameWithOwner"]
            .as_str()
            .unwrap_or("")
            .to_string();
        let Some(number) = node["number"].as_u64() else {
            return;
        };
        if repo.is_empty() {
            return;
        }
        let open = !matches!(node["state"].as_str(), Some("MERGED") | Some("CLOSED"));
        let updated = ts(&node["updatedAt"]);

        // Reviews: all of them when the search had none, the commit of each
        // when the search had the reviews but not their commits (open only:
        // a closed pull request's review commits are not read).
        let need_reviews = lacks.contains(&"reviews") || (open && lacks.contains(&"review_shas"));
        let fresh = existing.is_some_and(|r| {
            r.rest_updated_at >= updated && updated > 0 && !r.is_unread("reviews")
        });
        let settled = known_history.is_some_and(|h| h.reviews_checked && !h.reviews_unknown());
        if need_reviews && !fresh && !settled {
            if let Some(list) = self.reviews(gate, &repo, number).await {
                let (all, latest) = pr_record::rest_reviews_nodes(&list);
                node["reviews"] = all;
                node["latestOpinionatedReviews"] = latest;
                node["_rest"] = serde_json::json!({"reviews": true});
            }
        }

        if !open {
            return;
        }

        // The head's checks, again only when the head moved or one was still
        // running when last read.
        let head = node["headRefOid"].as_str().unwrap_or("").to_string();
        if lacks.contains(&"checks") && !head.is_empty() {
            let current = existing.is_some_and(|r| {
                r.checks_sha == head
                    && !r.checks.is_empty()
                    && r.checks.values().all(|c| c.status == "completed")
            });
            if !current {
                let runs = self
                    .read(
                        gate,
                        "checks",
                        "checks",
                        &format!("/repos/{repo}/commits/{head}/check-runs?per_page=100"),
                    )
                    .await;
                let status = self
                    .read(
                        gate,
                        "checks",
                        "statuses",
                        &format!("/repos/{repo}/commits/{head}/status"),
                    )
                    .await;
                if let Some(commits) = pr_record::rest_checks_node(runs.as_ref(), status.as_ref()) {
                    node["commits"] = commits;
                }
            }
        }

        // The base branch's rule, once per branch per sync.
        let base = node["baseRefName"].as_str().unwrap_or("").to_string();
        if lacks.contains(&"rules") && !base.is_empty() {
            let key = (repo.to_ascii_lowercase(), base.clone());
            if !self.rules.contains_key(&key) {
                let got = self.rule(gate, &repo, &base).await;
                self.rules.insert(key.clone(), got);
            }
            if let Some(Some(rule)) = self.rules.get(&key) {
                node["baseRef"] = rule.clone();
            }
        }
    }

    async fn rule(&mut self, gate: &mut SweepGate, repo: &str, base: &str) -> Option<Value> {
        if common::github_grants::lacks(self.installation_id, "administration") {
            self.done.refused.insert("rules");
            return None;
        }
        if !self.may(gate).await {
            return None;
        }
        let path = format!("/repos/{repo}/branches/{base}/protection");
        match self.github.get_granted("administration", &path).await {
            Ok(Some(v)) => Some(pr_record::rest_protection_node(&v)),
            Ok(None) => {
                self.done.refused.insert("rules");
                None
            }
            // GitHub's 404 "Branch not protected" is an answer: no rule.
            Err(e) if e.to_string().contains("404") && e.to_string().contains("not protected") => {
                Some(pr_record::rest_protection_node(&Value::Null))
            }
            Err(e) => {
                warn!(repo, base, error = %e, "Pull request sync: branch rule not read");
                None
            }
        }
    }
}

/// History rows of the last eight weeks whose reviews were never read, read
/// now from REST, newest first, as many as the budget and the call cap
/// allow; each sweep continues where the last one ended (a row read is no
/// longer unknown). Returns how many rows were repaired.
pub async fn repair_history(
    state: &WorkerState,
    team_id: &str,
    filler: &mut Filler<'_>,
    gate: &mut SweepGate,
) -> usize {
    let table = &state.config.settings_table_name;
    let now = chrono::Utc::now().timestamp();
    let rows = match pr_history::all_since(&state.dynamo, table, team_id, now - 56 * 86_400).await {
        Ok(r) => r,
        Err(e) => {
            warn!(team_id, error = %e, "History repair: rows not read");
            return 0;
        }
    };
    let mut todo: Vec<History> = rows.into_iter().filter(History::reviews_unknown).collect();
    todo.sort_by_key(|h| std::cmp::Reverse(h.closed_at));
    let mut repaired = 0;
    for mut h in todo {
        let Some(list) = filler.reviews(gate, &h.repo, h.number).await else {
            if filler.done.stopped || filler.done.refused.contains("reviews") {
                break;
            }
            continue;
        };
        let (all, _) = pr_record::rest_reviews_nodes(&list);
        let nodes: Vec<Value> = all["nodes"].as_array().cloned().unwrap_or_default();
        h.take_reviews(pr_record::review_events(&nodes, &h.author));
        match pr_history::put(&state.dynamo, table, team_id, &h, now).await {
            Ok(()) => repaired += 1,
            Err(e) => warn!(team_id, repo = %h.repo, error = %e, "History repair: row not written"),
        }
    }
    if repaired > 0 {
        info!(team_id, repaired, "History repair: reviews read from REST");
    }
    repaired
}
