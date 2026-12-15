//! The gates of a voyage: plan approval and its shape, milestones and their
//! end checks, question defaults, and when an item is stuck.
//!
//! No timer ever approves a plan. A question can take its stated default
//! at `default_at`; a plan can't.

use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};

use super::Hold;
use crate::voyage::{
    EndCheckKind, Item, ItemState, Milestone, MilestoneState, PlanApproval, Settings, Voyage,
};

// ── Plan approval ───────────────────────────────────────────────────────────

/// What a plan looks like, for "keeps the shape".
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlanShape {
    /// Repositories it changes, lower case.
    pub repos: BTreeSet<String>,
    /// The folders its files live in.
    pub dirs: BTreeSet<String>,
    pub files: u32,
    pub steps: u32,
    /// Files under `.github/`, CODEOWNERS or `.claude/`: never in a shape
    /// a yes covers for later items.
    pub guarded: BTreeSet<String>,
}

/// Paths an item can't reach on a covering yes (spec 13.2).
pub fn guarded(path: &str) -> bool {
    let p = path.trim_start_matches("./").to_ascii_lowercase();
    p.starts_with(".github/")
        || p.starts_with(".claude/")
        || p == "codeowners"
        || p.ends_with("/codeowners")
}

fn dir_of(path: &str) -> String {
    match path.trim_start_matches("./").rsplit_once('/') {
        Some((d, _)) => d.to_string(),
        None => String::new(),
    }
}

impl PlanShape {
    /// From a plan: its steps and the files each names, in `repo`.
    pub fn of(repo: &str, steps: u32, files: &[String]) -> Self {
        let mut s = PlanShape {
            steps,
            ..Default::default()
        };
        if !repo.is_empty() {
            s.repos.insert(repo.to_ascii_lowercase());
        }
        let mut seen = BTreeSet::new();
        for f in files {
            if !seen.insert(f.clone()) {
                continue;
            }
            s.files += 1;
            s.dirs.insert(dir_of(f));
            if guarded(f) {
                s.guarded.insert(f.clone());
            }
        }
        s
    }

    /// Why `self` goes past `approved` for `item`; empty when it keeps the
    /// shape. A plan keeps it when it stays in the approved repositories,
    /// its folders are ones the approved plan or the item's own breakdown
    /// named (or inside them), it reaches no guarded path the yes didn't
    /// see, and it is not much bigger.
    pub fn drift(&self, approved: &PlanShape, item: &Item) -> Vec<String> {
        let mut out = Vec::new();
        let extra: Vec<&String> = self.repos.difference(&approved.repos).collect();
        if !extra.is_empty() {
            out.push(format!(
                "It changes {} too",
                extra
                    .iter()
                    .map(|s| s.as_str())
                    .collect::<Vec<_>>()
                    .join(", ")
            ));
        }
        let own: BTreeSet<String> = item.touches.iter().map(|f| dir_of(f)).collect();
        let inside = |d: &String| {
            approved
                .dirs
                .iter()
                .chain(own.iter())
                .any(|a| d == a || (!a.is_empty() && d.starts_with(&format!("{a}/"))))
        };
        let new_dirs: Vec<&String> = self.dirs.iter().filter(|d| !inside(d)).collect();
        if !new_dirs.is_empty() {
            out.push(format!(
                "It works in {} as well",
                new_dirs
                    .iter()
                    .map(|d| if d.is_empty() {
                        "the top folder"
                    } else {
                        d.as_str()
                    })
                    .collect::<Vec<_>>()
                    .join(", ")
            ));
        }
        let new_guarded: Vec<&String> = self.guarded.difference(&approved.guarded).collect();
        if !new_guarded.is_empty() {
            out.push(format!(
                "It changes {}, which needs its own yes",
                new_guarded
                    .iter()
                    .map(|s| s.as_str())
                    .collect::<Vec<_>>()
                    .join(", ")
            ));
        }
        let room = |n: u32| (n + n / 2).max(n + 2);
        if self.steps > room(approved.steps) {
            out.push(format!(
                "It has {} steps; the approved plan had {}",
                self.steps, approved.steps
            ));
        }
        if self.files > room(approved.files).max(item.touches.len() as u32 + 2) {
            out.push(format!(
                "It changes {} files; the approved plan changed {}",
                self.files, approved.files
            ));
        }
        out
    }
}

/// A yes on a plan, kept beside the voyage (`VOYAGE#<id>#APPROVAL#<scope>`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlanYes {
    /// The milestone id (a covering yes) or the item id (one item).
    pub scope: String,
    pub milestone: bool,
    /// The item whose plan was approved.
    pub item_id: String,
    pub shape: PlanShape,
    pub by: String,
    pub by_name: String,
    pub at: String,
    /// The approval card it answered (`agent_policy::approvals`).
    #[serde(default)]
    pub card_id: String,
}

/// What the plan gate says for a planned item.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PlanGate {
    /// Code: no approval asked, or a yes covers it (by whom).
    Go { covered_by: Option<String> },
    /// Ask a person. `covers` are later items one yes would cover too.
    Ask {
        covers: Vec<String>,
        covers_text: String,
        /// Why a covering yes didn't cover it (drift past the shape).
        drift: Vec<String>,
    },
}

fn milestone_of<'a>(v: &'a Voyage, it: &Item) -> Option<&'a Milestone> {
    v.milestones.iter().find(|m| m.id == it.milestone_id)
}

/// The later items of the item's milestone a covering yes on its plan
/// covers: not started, and not for a person.
pub fn later_in_milestone(v: &Voyage, it: &Item) -> Vec<String> {
    v.items
        .iter()
        .filter(|o| o.id != it.id && o.milestone_id == it.milestone_id)
        .filter(|o| {
            matches!(
                o.state,
                ItemState::Waiting | ItemState::Ready | ItemState::Draft
            )
        })
        .filter(|o| o.run_where != Some(crate::voyage::RunWhere::Person))
        .map(|o| o.id.clone())
        .collect()
}

/// Whether the planned item may code, or must wait for a person's yes.
pub fn plan_gate(v: &Voyage, it: &Item, shape: &PlanShape, yeses: &[PlanYes]) -> PlanGate {
    let own = yeses.iter().find(|y| !y.milestone && y.scope == it.id);
    if let Some(y) = own {
        return PlanGate::Go {
            covered_by: Some(y.by_name.clone()),
        };
    }
    match v.settings.plan_approval {
        PlanApproval::None => PlanGate::Go { covered_by: None },
        PlanApproval::Every => PlanGate::Ask {
            covers: Vec::new(),
            covers_text: "Your yes covers this item only.".into(),
            drift: Vec::new(),
        },
        PlanApproval::MilestoneFirst => {
            let ms = yeses
                .iter()
                .find(|y| y.milestone && y.scope == it.milestone_id);
            match ms {
                Some(y) => {
                    let drift = shape.drift(&y.shape, it);
                    if drift.is_empty() {
                        PlanGate::Go {
                            covered_by: Some(y.by_name.clone()),
                        }
                    } else {
                        PlanGate::Ask {
                            covers: Vec::new(),
                            covers_text: format!(
                                "This plan goes past the shape approved for its milestone, so it asks again. Your yes covers this item only. {}.",
                                drift.join(". ")
                            ),
                            drift,
                        }
                    }
                }
                None => {
                    let covers = later_in_milestone(v, it);
                    let n = milestone_of(v, it).map(|m| m.n).unwrap_or(0);
                    let covers_text = match covers.len() {
                        0 => "Your yes covers this item only.".to_string(),
                        1 => format!("Your yes covers the later item in milestone {n} too, as long as its plan keeps this shape."),
                        k => format!("Your yes covers the {k} later items in milestone {n} too, as long as their plans keep this shape."),
                    };
                    PlanGate::Ask {
                        covers,
                        covers_text,
                        drift: Vec::new(),
                    }
                }
            }
        }
    }
}

/// "first item of milestone 3", "item 2.4".
pub fn position_text(v: &Voyage, it: &Item) -> String {
    let n = milestone_of(v, it).map(|m| m.n).unwrap_or(0);
    let first = v
        .items
        .iter()
        .filter(|o| o.milestone_id == it.milestone_id)
        .min_by_key(|o| (o.order, o.n.clone()))
        .is_some_and(|o| o.id == it.id);
    if first && v.settings.plan_approval == PlanApproval::MilestoneFirst {
        format!("first item of milestone {n}")
    } else {
        format!("item {} of milestone {n}", it.n)
    }
}

/// The yes a person gives on `it`'s plan: covering its milestone under
/// "first item of each milestone" unless the plan drifted past a yes the
/// milestone already has.
pub fn yes_for(
    v: &Voyage,
    it: &Item,
    shape: &PlanShape,
    yeses: &[PlanYes],
    by: &str,
    by_name: &str,
    at: &str,
) -> PlanYes {
    let covering = v.settings.plan_approval == PlanApproval::MilestoneFirst
        && !yeses
            .iter()
            .any(|y| y.milestone && y.scope == it.milestone_id);
    PlanYes {
        scope: if covering {
            it.milestone_id.clone()
        } else {
            it.id.clone()
        },
        milestone: covering,
        item_id: it.id.clone(),
        shape: shape.clone(),
        by: by.to_string(),
        by_name: by_name.to_string(),
        at: at.to_string(),
        card_id: String::new(),
    }
}

// ── Milestones ──────────────────────────────────────────────────────────────

fn ms_done(v: &Voyage, m: &Milestone) -> bool {
    match m.state {
        MilestoneState::Checked => true,
        _ => {
            m.end_check.kind == EndCheckKind::None
                && v.items
                    .iter()
                    .filter(|i| i.milestone_id == m.id)
                    .all(|i| i.state.is_finished())
        }
    }
}

/// With "stop between milestones", an item waits until every earlier
/// milestone passed its end check. Under "first item of each milestone",
/// the later items wait for that first yes.
pub fn milestone_gate(v: &Voyage, it: &Item) -> Option<Hold> {
    let m = milestone_of(v, it)?;
    if v.settings.stop_between_milestones {
        if let Some(prev) = v
            .milestones
            .iter()
            .filter(|p| p.n < m.n)
            .filter(|p| !ms_done(v, p))
            .min_by_key(|p| p.n)
        {
            return Some(Hold::Milestone(prev.n));
        }
    }
    if v.settings.plan_approval == PlanApproval::MilestoneFirst
        && m.approved_by.is_empty()
        && v.items.iter().any(|o| {
            o.milestone_id == m.id
                && o.id != it.id
                && matches!(o.state, ItemState::AwaitingApproval | ItemState::Running)
        })
    {
        return Some(Hold::Approval);
    }
    None
}

/// What a milestone does next.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EndStep {
    /// Items still open, or the check already ran.
    Nothing,
    /// Every item merged or dropped: run its end check.
    RunCheck(EndCheckKind),
    /// No end check: it is done.
    Done,
}

pub fn end_step(v: &Voyage, m: &Milestone) -> EndStep {
    if matches!(
        m.state,
        MilestoneState::Checking | MilestoneState::Checked | MilestoneState::CheckFailed
    ) {
        return EndStep::Nothing;
    }
    let items: Vec<&Item> = v.items.iter().filter(|i| i.milestone_id == m.id).collect();
    if items.is_empty() || !items.iter().all(|i| i.state.is_finished()) {
        return EndStep::Nothing;
    }
    if items.iter().all(|i| i.state == ItemState::Dropped) {
        return EndStep::Done;
    }
    match m.end_check.kind {
        EndCheckKind::None => EndStep::Done,
        k => EndStep::RunCheck(k),
    }
}

/// After an end check fails: with "stop between milestones" the next
/// milestone doesn't start and a replan opens; without it, the voyage goes
/// on and the failure is a needs-you card.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AfterCheck {
    Passed,
    FailedReplan,
    FailedGoOn,
}

pub fn after_check(s: &Settings, passed: bool) -> AfterCheck {
    match (passed, s.stop_between_milestones) {
        (true, _) => AfterCheck::Passed,
        (false, true) => AfterCheck::FailedReplan,
        (false, false) => AfterCheck::FailedGoOn,
    }
}

/// Every item merged or dropped, and the last milestone checked.
pub fn voyage_done(v: &Voyage) -> bool {
    !v.items.is_empty()
        && v.items.iter().all(|i| i.state.is_finished())
        && v.milestones.iter().max_by_key(|m| m.n).is_none_or(|m| {
            m.state == MilestoneState::Checked
                || m.end_check.kind == EndCheckKind::None
                || v.items
                    .iter()
                    .filter(|i| i.milestone_id == m.id)
                    .all(|i| i.state == ItemState::Dropped)
        })
}

// ── Questions ───────────────────────────────────────────────────────────────

/// Questions whose stated default is due: `(question id, option id)`.
/// Taken and logged by the caller; a plan never has a default.
pub fn due_defaults(v: &Voyage, now: &str) -> Vec<(String, String)> {
    let Ok(now) = chrono::DateTime::parse_from_rfc3339(now) else {
        return Vec::new();
    };
    v.questions
        .iter()
        .filter(|q| q.answer.is_none())
        .filter_map(|q| {
            let opt = q.default_option.as_ref()?;
            let at = chrono::DateTime::parse_from_rfc3339(&q.default_at).ok()?;
            (at <= now && q.options.iter().any(|o| &o.id == opt))
                .then(|| (q.id.clone(), opt.clone()))
        })
        .collect()
}

/// The decision's words for a default taken.
pub fn default_text(v: &Voyage, qid: &str) -> String {
    let Some(q) = v.questions.iter().find(|q| q.id == qid) else {
        return String::new();
    };
    let label = q
        .default_option
        .as_ref()
        .and_then(|o| q.options.iter().find(|x| &x.id == o))
        .map(|o| o.label.as_str())
        .unwrap_or("");
    format!(
        "Nobody answered \"{}\" by the stated time, so CoderHelm took the stated default: {label}.",
        q.text
    )
}

// ── Stuck ───────────────────────────────────────────────────────────────────

fn ordinal(n: u8) -> String {
    match n {
        1 => "first".into(),
        2 => "second".into(),
        3 => "third".into(),
        4 => "fourth".into(),
        5 => "fifth".into(),
        n => format!("{n}th"),
    }
}

/// Why the item is stuck, when its failures reached the voyage's limits.
/// The run's own retries and fix rounds come first: they are counted here
/// only once they are spent.
pub fn stuck(s: &Settings, it: &Item) -> Option<String> {
    if it.failed_checks >= s.fail_checks.max(1) {
        return Some(format!(
            "CoderHelm stopped trying after the {} failed check, as the voyage's settings say.",
            ordinal(it.failed_checks)
        ));
    }
    if it.failed_runs >= s.fail_runs.max(1) {
        return Some(format!(
            "CoderHelm stopped trying after the {} failed run, as the voyage's settings say.",
            ordinal(it.failed_runs)
        ));
    }
    None
}

/// What one failure does to an item: its count goes up, and it is stuck
/// when the count reaches the limit; otherwise the run's own retry goes on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Failure {
    Check,
    Run,
}

pub fn record_failure(s: &Settings, it: &mut Item, f: Failure) -> Option<String> {
    match f {
        Failure::Check => it.failed_checks = it.failed_checks.saturating_add(1),
        Failure::Run => it.failed_runs = it.failed_runs.saturating_add(1),
    }
    let why = stuck(s, it);
    if why.is_some() {
        it.state = ItemState::Stuck;
    }
    why
}

/// A merged item was reverted: it reopens as `Reverted`, and the items that
/// waited on it and already merged are flagged for a look.
pub fn reverted(v: &mut Voyage, item_id: &str) -> Vec<String> {
    let deps = super::dependents(v, item_id);
    if let Some(it) = v.items.iter_mut().find(|i| i.id == item_id) {
        it.state = ItemState::Reverted;
        it.status_line = "Its change was reverted".into();
    }
    v.items
        .iter()
        .filter(|i| deps.contains(&i.id) && i.state == ItemState::Merged)
        .map(|i| i.id.clone())
        .collect()
}
