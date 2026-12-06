//! Each repository's default branch, as CI sees it: when its checks turned
//! red and green again (the red-main episodes), which checks are failing on
//! it now, and how long jobs waited for a runner.
//!
//! - One settings-table item per repository (`pk` = team id, `sk` =
//!   [`main_sk`]), its body a JSON document ([`MainCi`]) written with a
//!   version check, from the `check_run`, `check_suite`, `status` and
//!   `workflow_job` events GitHub already sends for every repository the
//!   app is installed on. No GitHub read is spent.
//! - An episode starts when the default branch's newest head has a failing
//!   check and ends when a later head has its checks green again
//!   ([`MainCi::rollup`]). Episodes are kept [`EPISODE_KEEP_SECS`].
//! - Queue samples are job waits (queued to started) on any branch:
//!   capacity, never counted as a failure.
//!
//! The pure parts ([`MainCi::apply_event`], [`blocked_by_main`]) are what the
//! tests and the incident cases drive.

use std::collections::BTreeMap;

use aws_sdk_dynamodb::types::AttributeValue;
use aws_sdk_dynamodb::Client as DynamoClient;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::pr_record::PrRecord;

/// Sort-key prefix of the per-repository default-branch record.
pub const MAIN_PREFIX: &str = "PRMAINCI#";
/// How long an ended episode is kept.
pub const EPISODE_KEEP_SECS: i64 = 400 * 86_400;
/// Most episodes kept per repository (the newest).
pub const MAX_EPISODES: usize = 500;
/// Most queue samples kept per repository (the newest).
pub const MAX_QUEUE: usize = 2_000;
/// Most checks tracked for one head.
pub const MAX_CHECKS: usize = 200;

pub fn main_sk(repo: &str) -> String {
    format!("{MAIN_PREFIX}{repo}")
}

/// One check on the default branch's head.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct MainCheck {
    /// `queued`, `in_progress`, `completed`.
    pub status: String,
    pub conclusion: String,
    pub at: i64,
}

impl MainCheck {
    fn failing(&self) -> bool {
        self.status == "completed"
            && matches!(
                self.conclusion.as_str(),
                "failure" | "timed_out" | "startup_failure" | "error" | "action_required"
            )
    }
    fn done(&self) -> bool {
        self.status == "completed"
    }
}

/// The default branch was red from `from` until `to` (0 while still red).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Episode {
    pub from: i64,
    pub to: i64,
    /// The head that turned it red, and the checks failing on it.
    pub sha: String,
    pub checks: Vec<String>,
    /// The head that turned it green again.
    pub fixed_sha: String,
}

impl Episode {
    /// Seconds red, up to `now` while still open.
    pub fn secs(&self, now: i64) -> i64 {
        let end = if self.to > 0 { self.to } else { now };
        (end - self.from).max(0)
    }
    /// Seconds of the episode inside `[a, b]`.
    pub fn secs_within(&self, a: i64, b: i64) -> i64 {
        let end = if self.to > 0 { self.to } else { b };
        (end.min(b) - self.from.max(a)).max(0)
    }
}

/// One job's wait for a runner.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct QueueSample {
    pub at: i64,
    pub secs: i64,
    /// The runner label it asked for (`ubuntu-latest`, a self-hosted label).
    pub label: String,
}

/// A repository's default branch.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct MainCi {
    pub repo: String,
    pub branch: String,
    /// The newest head CI reported on, and its checks.
    pub sha: String,
    pub sha_at: i64,
    pub checks: BTreeMap<String, MainCheck>,
    pub episodes: Vec<Episode>,
    pub queue: Vec<QueueSample>,
    pub updated_at: i64,
}

fn ts(v: &Value) -> i64 {
    v.as_str()
        .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok())
        .map(|d| d.timestamp())
        .unwrap_or(0)
}

/// `red`, `green` or `pending` for a set of checks.
pub fn rollup(checks: &BTreeMap<String, MainCheck>) -> &'static str {
    if checks.values().any(MainCheck::failing) {
        "red"
    } else if !checks.is_empty() && checks.values().all(MainCheck::done) {
        "green"
    } else {
        "pending"
    }
}

impl MainCi {
    pub fn new(repo: &str) -> MainCi {
        MainCi {
            repo: repo.to_string(),
            ..Default::default()
        }
    }

    /// The open episode, if the default branch is red now.
    pub fn red_now(&self) -> Option<&Episode> {
        self.episodes.last().filter(|e| e.to == 0)
    }

    /// The checks failing on the default branch's head now.
    pub fn failing_now(&self) -> Vec<String> {
        self.checks
            .iter()
            .filter(|(_, c)| c.failing())
            .map(|(n, _)| n.clone())
            .collect()
    }

    fn note_check(&mut self, sha: &str, at: i64, name: &str, c: MainCheck) -> bool {
        if sha.is_empty() || name.is_empty() {
            return false;
        }
        if sha != self.sha {
            // An older head's late report changes nothing.
            if at > 0 && at < self.sha_at && !self.sha.is_empty() {
                return false;
            }
            self.sha = sha.to_string();
            self.sha_at = at;
            self.checks.clear();
        }
        if self.checks.get(name) == Some(&c) {
            return false;
        }
        if self.checks.len() >= MAX_CHECKS && !self.checks.contains_key(name) {
            return false;
        }
        self.checks.insert(name.to_string(), c);
        self.settle(at);
        true
    }

    /// Opens an episode when the head turns red, closes it when a head is
    /// green again.
    fn settle(&mut self, at: i64) {
        match rollup(&self.checks) {
            "red" => {
                let failing = self.failing_now();
                match self.episodes.last_mut().filter(|e| e.to == 0) {
                    Some(open) => {
                        for f in failing {
                            if !open.checks.contains(&f) {
                                open.checks.push(f);
                            }
                        }
                    }
                    None => self.episodes.push(Episode {
                        from: at,
                        to: 0,
                        sha: self.sha.clone(),
                        checks: failing,
                        fixed_sha: String::new(),
                    }),
                }
            }
            "green" => {
                if let Some(open) = self.episodes.last_mut().filter(|e| e.to == 0) {
                    open.to = at.max(open.from);
                    open.fixed_sha = self.sha.clone();
                }
            }
            _ => {}
        }
        if self.episodes.len() > MAX_EPISODES {
            let cut = self.episodes.len() - MAX_EPISODES;
            self.episodes.drain(..cut);
        }
        self.episodes
            .retain(|e| e.to == 0 || e.to > at - EPISODE_KEEP_SECS);
    }

    fn note_queue(&mut self, s: QueueSample) -> bool {
        if s.secs < 0 || s.at == 0 || self.queue.iter().any(|q| q == &s) {
            return false;
        }
        self.queue.push(s);
        if self.queue.len() > MAX_QUEUE {
            let cut = self.queue.len() - MAX_QUEUE;
            self.queue.drain(..cut);
        }
        true
    }

    /// One webhook. True when the record changed.
    pub fn apply_event(&mut self, event_type: &str, payload: &Value, now: i64) -> bool {
        let default = payload["repository"]["default_branch"]
            .as_str()
            .unwrap_or("");
        if !default.is_empty() {
            self.branch = default.to_string();
        }
        self.updated_at = now;
        let on_default = |b: &str| !b.is_empty() && b == default;
        match event_type {
            "check_run" => {
                let run = &payload["check_run"];
                let mut changed = false;
                // Capacity: queued (its suite created) to started, any branch.
                let started = ts(&run["started_at"]);
                let created = ts(&run["check_suite"]["created_at"]);
                if started > 0 && created > 0 && payload["action"] == "created" {
                    changed |= self.note_queue(QueueSample {
                        at: started,
                        secs: started - created,
                        label: String::new(),
                    });
                }
                if !on_default(run["check_suite"]["head_branch"].as_str().unwrap_or("")) {
                    return changed;
                }
                let at = [ts(&run["completed_at"]), started, now]
                    .into_iter()
                    .find(|t| *t > 0)
                    .unwrap_or(now);
                changed
                    | self.note_check(
                        run["head_sha"].as_str().unwrap_or(""),
                        at,
                        run["name"].as_str().unwrap_or(""),
                        MainCheck {
                            status: run["status"].as_str().unwrap_or("").to_string(),
                            conclusion: run["conclusion"].as_str().unwrap_or("").to_string(),
                            at,
                        },
                    )
            }
            "status" => {
                let on = payload["branches"].as_array().is_some_and(|b| {
                    b.iter()
                        .any(|x| on_default(x["name"].as_str().unwrap_or("")))
                });
                let sha = payload["sha"].as_str().unwrap_or("");
                if !on && sha != self.sha {
                    return false;
                }
                let state = payload["state"].as_str().unwrap_or("");
                let at = ts(&payload["updated_at"]).max(ts(&payload["created_at"]));
                let at = if at > 0 { at } else { now };
                let (status, conclusion) = match state {
                    "pending" => ("in_progress", ""),
                    "success" => ("completed", "success"),
                    "failure" => ("completed", "failure"),
                    _ => ("completed", "error"),
                };
                self.note_check(
                    sha,
                    at,
                    payload["context"].as_str().unwrap_or(""),
                    MainCheck {
                        status: status.into(),
                        conclusion: conclusion.into(),
                        at,
                    },
                )
            }
            "workflow_job" => {
                let job = &payload["workflow_job"];
                let created = ts(&job["created_at"]);
                let started = ts(&job["started_at"]);
                if payload["action"] != "in_progress" || created == 0 || started == 0 {
                    return false;
                }
                let label = job["labels"]
                    .as_array()
                    .and_then(|l| l.first())
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string();
                self.note_queue(QueueSample {
                    at: started,
                    secs: started - created,
                    label,
                })
            }
            _ => false,
        }
    }

    /// Seconds red inside `[a, b]`, and the episodes that overlap it.
    pub fn red_within(&self, a: i64, b: i64) -> (i64, Vec<&Episode>) {
        let eps: Vec<&Episode> = self
            .episodes
            .iter()
            .filter(|e| e.from <= b && (e.to == 0 || e.to >= a))
            .collect();
        (eps.iter().map(|e| e.secs_within(a, b)).sum(), eps)
    }
}

/// An open pull request whose failing checks include one failing on its
/// base branch's head now: main broke under it, it didn't break main.
pub fn blocked_by_main(rec: &PrRecord, main: &MainCi) -> bool {
    if main.red_now().is_none() || (!main.branch.is_empty() && rec.base_ref != main.branch) {
        return false;
    }
    let failing_main = main.failing_now();
    rec.checks.iter().any(|(name, c)| {
        c.status == "completed"
            && matches!(
                c.conclusion.as_str(),
                "failure" | "timed_out" | "startup_failure" | "error" | "action_required"
            )
            && failing_main.contains(name)
    })
}

// ─── Storage ────────────────────────────────────────────────────────────────

type Err = Box<dyn std::error::Error + Send + Sync>;

/// Read, change and write one repository's record under a version check;
/// two events at once never lose each other's change.
pub async fn update(
    dynamo: &DynamoClient,
    table: &str,
    team_id: &str,
    repo: &str,
    f: impl Fn(&mut MainCi) -> bool,
) -> Result<bool, Err> {
    for _ in 0..4 {
        let got = dynamo
            .get_item()
            .table_name(table)
            .key("pk", AttributeValue::S(team_id.into()))
            .key("sk", AttributeValue::S(main_sk(repo)))
            .consistent_read(true)
            .send()
            .await?;
        let item = got.item();
        let version: i64 = item
            .and_then(|i| i.get("version"))
            .and_then(|v| v.as_n().ok())
            .and_then(|n| n.parse().ok())
            .unwrap_or(0);
        let mut ci: MainCi = item
            .and_then(|i| i.get("doc"))
            .and_then(|v| v.as_s().ok())
            .and_then(|d| serde_json::from_str(d).ok())
            .unwrap_or_else(|| MainCi::new(repo));
        if !f(&mut ci) {
            return Ok(false);
        }
        let mut put = dynamo
            .put_item()
            .table_name(table)
            .item("pk", AttributeValue::S(team_id.into()))
            .item("sk", AttributeValue::S(main_sk(repo)))
            .item("doc", AttributeValue::S(serde_json::to_string(&ci)?))
            .item("version", AttributeValue::N((version + 1).to_string()));
        put = if version == 0 {
            put.condition_expression("attribute_not_exists(sk)")
        } else {
            put.condition_expression("version = :v")
                .expression_attribute_values(":v", AttributeValue::N(version.to_string()))
        };
        match put.send().await {
            Ok(_) => return Ok(true),
            Err(e) => {
                let conflict = e
                    .as_service_error()
                    .is_some_and(|s| s.is_conditional_check_failed_exception());
                if !conflict {
                    return Err(e.into());
                }
            }
        }
    }
    Err("default-branch record: too many concurrent writes".into())
}

/// Every repository's default-branch record of a team (the items read).
pub fn from_items(team_id: &str, items: &[crate::pr_record::Item]) -> Vec<MainCi> {
    items
        .iter()
        .filter(|i| i.get("pk").and_then(|v| v.as_s().ok()).map(String::as_str) == Some(team_id))
        .filter(|i| {
            i.get("sk")
                .and_then(|v| v.as_s().ok())
                .is_some_and(|s| s.starts_with(MAIN_PREFIX))
        })
        .filter_map(|i| i.get("doc").and_then(|v| v.as_s().ok()))
        .filter_map(|d| serde_json::from_str(d).ok())
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn run(sha: &str, name: &str, conclusion: Option<&str>, at: &str) -> Value {
        json!({
            "action": if conclusion.is_some() { "completed" } else { "created" },
            "repository": {"full_name": "acme/web", "default_branch": "main"},
            "check_run": {
                "name": name, "head_sha": sha,
                "status": if conclusion.is_some() { "completed" } else { "in_progress" },
                "conclusion": conclusion,
                "started_at": at, "completed_at": conclusion.map(|_| at),
                "check_suite": {"head_branch": "main", "created_at": "2026-01-05T10:00:00Z"}
            }
        })
    }

    #[test]
    fn a_red_head_opens_an_episode_and_a_green_head_closes_it() {
        let mut m = MainCi::new("acme/web");
        assert!(m.apply_event(
            "check_run",
            &run("a1", "test", Some("success"), "2026-01-05T10:05:00Z"),
            0
        ));
        assert!(m.red_now().is_none());
        m.apply_event(
            "check_run",
            &run("b2", "test", Some("failure"), "2026-01-05T11:00:00Z"),
            0,
        );
        let open = m.red_now().expect("red");
        assert_eq!(open.checks, vec!["test".to_string()]);
        assert_eq!(open.sha, "b2");
        // A later head goes green: the episode closes, with its fix.
        m.apply_event(
            "check_run",
            &run("c3", "test", Some("success"), "2026-01-05T14:10:00Z"),
            0,
        );
        assert!(m.red_now().is_none());
        let e = &m.episodes[0];
        assert_eq!(e.fixed_sha, "c3");
        assert_eq!(e.secs(0), 3 * 3600 + 600);
    }

    #[test]
    fn checks_on_other_branches_never_count_and_a_late_old_report_changes_nothing() {
        let mut m = MainCi::new("acme/web");
        let mut feature = run("f1", "test", Some("failure"), "2026-01-05T11:00:00Z");
        feature["check_run"]["check_suite"]["head_branch"] = json!("feature/cart");
        m.apply_event("check_run", &feature, 0);
        assert!(m.episodes.is_empty());
        m.apply_event(
            "check_run",
            &run("b2", "test", Some("success"), "2026-01-05T12:00:00Z"),
            0,
        );
        m.apply_event(
            "check_run",
            &run("a1", "test", Some("failure"), "2026-01-05T09:00:00Z"),
            0,
        );
        assert!(
            m.red_now().is_none(),
            "an older head's late failure doesn't turn main red"
        );
    }

    #[test]
    fn a_status_on_the_default_branch_counts_like_a_check() {
        let mut m = MainCi::new("acme/web");
        let p = json!({"repository": {"default_branch": "main"}, "sha": "d4", "state": "error", "context": "ci/legacy",
                       "branches": [{"name": "main"}], "updated_at": "2026-01-05T12:00:00Z"});
        m.apply_event("status", &p, 0);
        assert_eq!(m.failing_now(), vec!["ci/legacy".to_string()]);
    }

    #[test]
    fn a_job_wait_is_a_queue_sample_on_any_branch() {
        let mut m = MainCi::new("acme/web");
        let p = json!({"action": "in_progress", "repository": {"default_branch": "main"},
                       "workflow_job": {"created_at": "2026-01-05T10:00:00Z", "started_at": "2026-01-05T10:04:00Z",
                                         "labels": ["ubuntu-latest"], "head_branch": "feature/cart"}});
        assert!(m.apply_event("workflow_job", &p, 0));
        assert_eq!(m.queue[0].secs, 240);
        assert_eq!(m.queue[0].label, "ubuntu-latest");
        assert!(
            !m.apply_event("workflow_job", &p, 0),
            "a redelivery is the same sample"
        );
    }

    #[test]
    fn a_pull_request_failing_the_check_main_fails_is_blocked_by_main() {
        let mut m = MainCi::new("acme/web");
        m.apply_event(
            "check_run",
            &run(
                "b2",
                "payments_test",
                Some("failure"),
                "2026-01-05T11:00:00Z",
            ),
            0,
        );
        let mut r = PrRecord::new("acme/web", 7);
        r.base_ref = "main".into();
        r.checks.insert(
            "payments_test".into(),
            crate::pr_record::Check {
                status: "completed".into(),
                conclusion: "failure".into(),
                at: 1,
            },
        );
        assert!(blocked_by_main(&r, &m));
        r.checks.clear();
        r.checks.insert(
            "lint".into(),
            crate::pr_record::Check {
                status: "completed".into(),
                conclusion: "failure".into(),
                at: 1,
            },
        );
        assert!(!blocked_by_main(&r, &m), "its own failure, not main's");
    }
}
