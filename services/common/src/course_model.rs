//! The contract between Navigator's engine and its brain.
//!
//! The engine (order rules, gating, the routes, the Jira sprint read, deploy
//! tracking) gathers `CourseFacts` for one team and one sprint. The brain
//! (inference, stuck detection, suggestions) reads only those facts and
//! returns proposals. Nothing here talks to a database or a model, so each
//! side is tested alone.

use serde::{Deserialize, Serialize};

/// One line of proof for a rule, a stuck reason or a suggestion: what was
/// read, and where.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Evidence {
    pub text: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repo: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub line: Option<u32>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RuleKind {
    StartAfter,
    DeployAfter,
    ParallelWith,
    AfterSprintOut,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum Condition {
    Merged,
    OnStaging,
    InProduction,
}

/// A rule the brain proposes. It is not binding until a person accepts it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProposedRule {
    pub subject: String,
    pub kind: RuleKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub object: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub condition: Option<Condition>,
    #[serde(default)]
    pub evidence: Vec<Evidence>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SuggestedAction {
    /// give | plan | ask_review | add_rule | start | retry | answer | split | move_out
    pub kind: String,
    pub label: String,
    #[serde(default)]
    pub payload: serde_json::Value,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Stuck {
    pub key: String,
    pub kind: String,
    /// Unix seconds when the work began to be stuck.
    pub since: i64,
    pub reason: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub action: Option<SuggestedAction>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Suggestion {
    /// Stable: a hash of kind, keys and the facts fingerprint.
    pub id: String,
    pub kind: String,
    pub text: String,
    pub why: String,
    #[serde(default)]
    pub evidence: Vec<Evidence>,
    pub keys: Vec<String>,
    pub action: SuggestedAction,
    /// Changes when the facts behind the suggestion change; a dismissal
    /// holds only while it stays the same.
    pub fingerprint: String,
}

/// Derived stage of a work item.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Stage {
    ToPlan,
    Ready,
    Building,
    InReview,
    Merged,
    Deployed,
    /// Done in Jira with no code behind it.
    DoneNoCode,
}

impl Stage {
    pub fn as_str(self) -> &'static str {
        match self {
            Stage::ToPlan => "to_plan",
            Stage::Ready => "ready",
            Stage::Building => "building",
            Stage::InReview => "in_review",
            Stage::Merged => "merged",
            Stage::Deployed => "deployed",
            Stage::DoneNoCode => "done_no_code",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AssigneeKind {
    Coderhelm,
    Person,
    Nobody,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AssigneeFact {
    pub kind: AssigneeKind,
    #[serde(default)]
    pub name: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunFact {
    pub id: String,
    /// queued | running | needs_input | awaiting_change | waiting | failed | done
    pub state: String,
    #[serde(default)]
    pub step: u32,
    #[serde(default)]
    pub steps_total: u32,
    /// Unix seconds of the last progress event, 0 when unknown.
    #[serde(default)]
    pub last_event_at: i64,
    #[serde(default)]
    pub started_at: i64,
    /// Unix seconds since a question to a person has gone unanswered, 0 when none.
    #[serde(default)]
    pub asked_at: i64,
    /// Where it runs, once local runs applied to it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub runs_on: Option<RunsOn>,
    /// The same, with whose machine it is: made each viewer's own words
    /// before it is sent (`Placed::seen_by`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub placed: Option<crate::local_runs::place::Placed>,
}

/// Where a run runs: a person's machine or CoderHelm's cloud.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunsOn {
    /// `local` or `cloud`.
    pub executor: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub machine_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub person_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub of: Option<u32>,
    /// Waiting for a machine that is offline.
    #[serde(default)]
    pub offline: bool,
}

impl RunsOn {
    /// From a run record's local fields; `None` when local runs never
    /// applied to it.
    pub fn of_record(
        executor: &str,
        route_reason: &str,
        local_state: &str,
        machine: &str,
        person: &str,
        step: u32,
        steps_total: u32,
    ) -> Option<Self> {
        if executor.is_empty() && route_reason.is_empty() {
            return None;
        }
        let local = executor == "local";
        let some = |v: &str| (!v.is_empty()).then(|| v.to_string());
        Some(RunsOn {
            executor: if local {
                "local".into()
            } else {
                "cloud".into()
            },
            machine_name: if local { some(machine) } else { None },
            person_name: if local { some(person) } else { None },
            task: (local && steps_total > 0).then_some(step.max(1).min(steps_total)),
            of: (local && steps_total > 0).then_some(steps_total),
            offline: matches!(local_state, "waiting_for_machine" | "stopped_reporting"),
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PrFact {
    pub repo: String,
    pub number: u64,
    pub url: String,
    /// open | draft | merged | closed
    pub state: String,
    /// none | requested | approved | changes_requested
    pub review: String,
    /// pending | passing | failing | none
    pub checks: String,
    pub head_sha: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub merge_sha: Option<String>,
    #[serde(default)]
    pub opened_at: i64,
    #[serde(default)]
    pub review_requested_at: i64,
    #[serde(default)]
    pub approved_at: i64,
    /// When a person last reviewed it, whatever they said; 0 when no one has.
    #[serde(default)]
    pub reviewed_at: i64,
    #[serde(default)]
    pub checks_red_since: i64,
    #[serde(default)]
    pub last_push_at: i64,
    #[serde(default)]
    pub merged_at: i64,
    /// Files the pull request changes (path only), for overlap checks.
    #[serde(default)]
    pub files: Vec<String>,
    #[serde(default)]
    pub reviewers: Vec<String>,
}

/// Where one pull request is deployed. A missing environment is unknown, never
/// "not deployed".
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeployFact {
    pub repo: String,
    pub env: String,
    /// deployed | not_deployed | failed | unknown
    pub state: String,
    /// Why the state is unknown, when it is.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

/// The plan a run wrote, reduced to what inference needs. The brain reads the
/// plan text itself through `plan_ref`; the engine fills the cheap parts.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlanFact {
    #[serde(default)]
    pub run_id: String,
    #[serde(default)]
    pub head: String,
    #[serde(default)]
    pub repos: Vec<String>,
    #[serde(default)]
    pub files: Vec<String>,
    #[serde(default)]
    pub open_questions: u32,
    #[serde(default)]
    pub has_acceptance: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ItemFact {
    pub key: String,
    pub title: String,
    pub url: String,
    pub jira_status: String,
    /// Jira's status category: new | indeterminate | done.
    pub jira_category: String,
    pub stage: Stage,
    pub assignee: AssigneeFact,
    #[serde(default)]
    pub description_len: u32,
    /// Unix seconds when the issue entered its current status, 0 when unknown.
    #[serde(default)]
    pub status_since: i64,
    #[serde(default)]
    pub runs: Vec<RunFact>,
    #[serde(default)]
    pub prs: Vec<PrFact>,
    #[serde(default)]
    pub deploys: Vec<DeployFact>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub plan: Option<PlanFact>,
}

/// A rule as the brain sees it (a stored rule, reduced).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RuleFact {
    pub id: String,
    pub subject: String,
    pub kind: RuleKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub object: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub condition: Option<Condition>,
    /// person | coderhelm_suggested | jira_link | plan | change_wait
    pub source: String,
    /// A person added or accepted it. Only binding rules gate work.
    pub binding: bool,
    pub met: bool,
}

/// Everything the engine gathers for one team and one sprint (or kanban board).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct CourseFacts {
    pub team_id: String,
    pub board_id: String,
    /// scrum | kanban
    pub board_kind: String,
    #[serde(default)]
    pub sprint_start: Option<i64>,
    #[serde(default)]
    pub sprint_end: Option<i64>,
    #[serde(default)]
    pub items: Vec<ItemFact>,
    #[serde(default)]
    pub rules: Vec<RuleFact>,
    /// Historical stage cycle times for this team, in seconds, keyed by stage
    /// name (median and 85th percentile). Empty when there is no history.
    #[serde(default)]
    pub cycle_times: Vec<CycleTime>,
    /// Dismissed suggestion ids with the fingerprint they were dismissed at.
    #[serde(default)]
    pub dismissed: Vec<(String, String)>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CycleTime {
    pub stage: String,
    pub median_secs: i64,
    pub p85_secs: i64,
    pub samples: u32,
}

/// What reads the codebase and the facts and says what goes where. The engine
/// ships `NoBrain`; the smarts module supplies the real one.
pub trait CourseBrain {
    fn infer(&self, facts: &CourseFacts) -> Vec<ProposedRule>;
    fn stuck(&self, facts: &CourseFacts, now: i64) -> Vec<Stuck>;
    fn suggest(&self, facts: &CourseFacts, now: i64) -> Vec<Suggestion>;
}

/// The brain that knows nothing: no inferred order, nothing stuck, no
/// suggestions. The page still shows every fact and every binding rule.
#[derive(Debug, Clone, Copy, Default)]
pub struct NoBrain;

impl CourseBrain for NoBrain {
    fn infer(&self, _facts: &CourseFacts) -> Vec<ProposedRule> {
        Vec::new()
    }
    fn stuck(&self, _facts: &CourseFacts, _now: i64) -> Vec<Stuck> {
        Vec::new()
    }
    fn suggest(&self, _facts: &CourseFacts, _now: i64) -> Vec<Suggestion> {
        Vec::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn kinds_use_snake_case_on_the_wire() {
        assert_eq!(
            serde_json::to_string(&RuleKind::AfterSprintOut).unwrap(),
            "\"after_sprint_out\""
        );
        assert_eq!(
            serde_json::to_string(&Condition::OnStaging).unwrap(),
            "\"on_staging\""
        );
        assert_eq!(
            serde_json::to_string(&Stage::InReview).unwrap(),
            "\"in_review\""
        );
    }

    #[test]
    fn no_brain_proposes_nothing() {
        let facts = CourseFacts::default();
        assert!(NoBrain.infer(&facts).is_empty());
        assert!(NoBrain.stuck(&facts, 0).is_empty());
        assert!(NoBrain.suggest(&facts, 0).is_empty());
    }

    #[test]
    fn runs_on_is_filled_from_the_runs_local_state() {
        // Running on the assignee's machine: who, where, and the plan task.
        let r = RunsOn::of_record(
            "local",
            "assignee_runner",
            "running",
            "Priya's MacBook",
            "Priya Raman",
            2,
            5,
        )
        .unwrap();
        assert_eq!(r.executor, "local");
        assert_eq!(r.machine_name.as_deref(), Some("Priya's MacBook"));
        assert_eq!(r.person_name.as_deref(), Some("Priya Raman"));
        assert_eq!((r.task, r.of), (Some(2), Some(5)));
        assert!(!r.offline);
        // Waiting for a machine that stopped reporting: offline.
        let w = RunsOn::of_record(
            "local",
            "assignee_runner",
            "waiting_for_machine",
            "Priya's MacBook",
            "Priya Raman",
            0,
            0,
        )
        .unwrap();
        assert!(w.offline);
        assert_eq!((w.task, w.of), (None, None));
        // In the cloud: no machine or person named.
        let c = RunsOn::of_record(
            "cloud",
            "override_cloud",
            "",
            "Priya's MacBook",
            "Priya Raman",
            2,
            5,
        )
        .unwrap();
        assert_eq!(c.executor, "cloud");
        assert_eq!((c.machine_name, c.person_name, c.task), (None, None, None));
        // A run local runs never touched carries none.
        assert_eq!(RunsOn::of_record("", "", "", "", "", 0, 0), None);
        let v = serde_json::to_value(&r).unwrap();
        for k in [
            "executor",
            "machine_name",
            "person_name",
            "task",
            "of",
            "offline",
        ] {
            assert!(v.get(k).is_some(), "{k}");
        }
    }
}
