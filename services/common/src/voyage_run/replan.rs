//! What a person's press does to a voyage: pause, resume, a replan choice,
//! a one-click action, abandon. Each returns the change to the voyage and
//! the effects the caller carries out (runs to start or move, people to
//! tell, rules to drop), plus the decision to log.

use serde::{Deserialize, Serialize};

use crate::voyage::{
    Decision, DecisionKind, Item, ItemState, QuestionOption, RunWhere, Runner, Voyage, VoyageState,
};

/// The direction a "mark flaky" round follows: the failing test fails
/// without this change too, so it is skipped with a note and a follow-up to
/// fix it is filed (the run's own follow-up tickets), and the item goes on.
pub const FLAKY_DIRECTION: &str = "The failing check fails without this change too: it is flaky. \
    Mark that test as skipped with a one-line note saying why and when it was seen failing on the \
    default branch, file a follow-up to fix the test, and finish this item.";

/// What a person gets when an item is handed to them: the brief, the
/// branch and what failed.
pub fn handover_text(it: &Item, person: &str) -> String {
    let mut out = format!(
        "{} is yours now, {person}: CoderHelm stops working it.\n\n",
        it.key
    );
    if !it.brief.trim().is_empty() {
        out.push_str(&format!("What to do: {}\n", it.brief.trim()));
    }
    if !it.pr_url.is_empty() {
        out.push_str(&format!("The work so far: {}\n", it.pr_url));
    }
    if !it.status_line.trim().is_empty() {
        out.push_str(&format!("What failed: {}\n", it.status_line.trim()));
    }
    out.push_str("The voyage's order waits for your pull request.");
    out
}

/// Something the caller does after a press.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "do", rename_all = "snake_case")]
pub enum Effect {
    /// Run the auto-advance for this voyage now.
    Advance,
    /// Start this item now (it was chosen by a person).
    StartItem { item_id: String },
    /// A fix round in the cloud on the item's run (mechanical).
    FixRound {
        item_id: String,
        note: String,
        /// Who pressed ([`pressed_by`]).
        #[serde(default)]
        by: String,
        #[serde(default)]
        by_name: String,
    },
    /// Mark a failing test flaky, then a fix round, and a follow-up to fix
    /// the test.
    MarkFlaky { item_id: String },
    /// Ask the breakdown to split the item in two (a proposal, needs a yes).
    Split { item_id: String },
    /// A new plan on a different approach: it asks for a yes before code.
    NewApproach {
        item_id: String,
        note: String,
        #[serde(default)]
        by: String,
        #[serde(default)]
        by_name: String,
    },
    /// Tell the person their item is theirs: the brief, the branch, what failed.
    TellPerson { item_id: String, person: String },
    /// Move the item's run to the cloud now (its local round's lease ends).
    ToCloud { item_id: String },
    /// Drop the voyage's order rules that wait on this item.
    DropRulesOn { item_id: String },
    /// Tell the owner.
    TellOwner { text: String },
    /// A tracker conflict is settled this way (the sync builder writes it).
    SettleConflict { item_id: String, keep: String },
    /// A proposed scope change was accepted or refused.
    Scope { item_id: String, accept: bool },
    /// A person's look at a milestone's end check: it passed or failed.
    EndChecked {
        milestone_id: String,
        passed: bool,
        note: String,
    },
    /// Run a milestone's end check again.
    RerunCheck { milestone_id: String },
}

/// `effects` with who pressed, for the rounds that carry their note: another
/// press on the same item before the round starts isn't theirs.
pub fn pressed_by(effects: &[Effect], who: &str, name: &str) -> Vec<Effect> {
    let mut out = effects.to_vec();
    for e in &mut out {
        if let Effect::FixRound { by, by_name, .. } | Effect::NewApproach { by, by_name, .. } = e {
            (*by, *by_name) = (who.to_string(), name.to_string());
        }
    }
    out
}

/// The outcome of a press.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Applied {
    pub effects: Vec<Effect>,
    pub decision: Option<(DecisionKind, String, Vec<String>)>,
    /// An event for "since yesterday": `(kind, title, detail)`.
    pub event: Option<(String, String, String)>,
}

/// Why a press is refused, in words a person reads.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Refused {
    NotFound,
    Bad(String),
    Conflict(String),
}

fn find<'a>(v: &'a mut Voyage, id: &str) -> Result<&'a mut Item, Refused> {
    v.items
        .iter_mut()
        .find(|i| i.id == id || i.key.eq_ignore_ascii_case(id))
        .ok_or(Refused::NotFound)
}

// ── Start, pause, resume, budget ────────────────────────────────────────────

/// Starts a voyage that hasn't run yet (its breakdown reviewed, or a voyage
/// CoderHelm brought in from a Jira epic): it runs from now, in order. A
/// running voyage is left as it is.
pub fn start(v: &mut Voyage, note: &str, now: &str) -> Result<Applied, Refused> {
    match v.state {
        VoyageState::Breakdown | VoyageState::Creating => {}
        VoyageState::Running => return Ok(Applied::default()),
        VoyageState::Describing | VoyageState::Reading => {
            return Err(Refused::Conflict(
                "The breakdown isn't ready yet: start the voyage once its items are there.".into(),
            ))
        }
        _ => {
            return Err(Refused::Conflict(
                "Only a voyage that hasn't started can be started.".into(),
            ))
        }
    }
    if v.sync.epic_closed && v.settings.tracker.jira_epic.is_some() {
        return Err(Refused::Conflict(format!(
            "The epic {} is closed in Jira. Reopen it there, or stop syncing with it in the voyage's settings, to start the voyage.",
            v.sync.parent_key
        )));
    }
    let open = v
        .items
        .iter()
        .filter(|i| !matches!(i.state, ItemState::Draft | ItemState::Dropped))
        .filter(|i| !i.state.is_finished())
        .count();
    if open == 0 {
        return Err(Refused::Conflict(
            "Nothing to run: the voyage has no open items.".into(),
        ));
    }
    v.state = VoyageState::Running;
    if v.started_at.is_empty() {
        v.started_at = now.to_string();
    }
    let detail = if open == 1 {
        "1 item runs in order.".to_string()
    } else {
        format!("{open} items run in order.")
    };
    Ok(Applied {
        effects: vec![Effect::Advance],
        decision: Some((
            DecisionKind::Setting,
            with_note("Started the voyage", note),
            vec![],
        )),
        event: Some(("started".into(), "Voyage started".into(), detail)),
    })
}

pub fn pause(v: &mut Voyage, note: &str) -> Result<Applied, Refused> {
    match v.state {
        VoyageState::Running | VoyageState::OverBudget => {}
        VoyageState::Paused => return Ok(Applied::default()),
        _ => {
            return Err(Refused::Conflict(
                "Only a running voyage can be paused.".into(),
            ))
        }
    }
    v.state = VoyageState::Paused;
    let running = v
        .items
        .iter()
        .filter(|i| i.state == ItemState::Running)
        .count();
    let detail = match running {
        0 => "Nothing new starts.".to_string(),
        1 => "The running item finishes its round; nothing new starts.".to_string(),
        n => format!("The {n} running items finish their round; nothing new starts."),
    };
    Ok(Applied {
        effects: Vec::new(),
        decision: Some((
            DecisionKind::Setting,
            with_note("Paused the voyage", note),
            vec![],
        )),
        event: Some(("paused".into(), "Voyage paused".into(), detail)),
    })
}

pub fn resume(v: &mut Voyage, note: &str, over_budget: bool) -> Result<Applied, Refused> {
    match v.state {
        VoyageState::Paused | VoyageState::OverBudget => {}
        VoyageState::Running => return Ok(Applied::default()),
        _ => {
            return Err(Refused::Conflict(
                "Only a paused voyage can be resumed.".into(),
            ))
        }
    }
    if over_budget {
        return Err(Refused::Conflict(
            "The token budget is reached. Raise the budget in the voyage's settings to go on."
                .into(),
        ));
    }
    v.state = VoyageState::Running;
    Ok(Applied {
        effects: vec![Effect::Advance],
        decision: Some((
            DecisionKind::Setting,
            with_note("Resumed the voyage", note),
            vec![],
        )),
        event: Some((
            "resumed".into(),
            "Voyage resumed".into(),
            "Ready items start again within the limits.".into(),
        )),
    })
}

/// The budget was reached: nothing new starts, running items finish their
/// round, and the owner is told once.
pub fn budget_reached(v: &mut Voyage, used: u64, cap: u64) -> Applied {
    if v.state != VoyageState::Running {
        return Applied::default();
    }
    v.state = VoyageState::OverBudget;
    let text = format!(
        "{} reached its token budget ({} of {}). Nothing new starts; running items finish their round. Raise the budget in its settings to go on.",
        v.title,
        crate::token_limits::short_tokens(used),
        crate::token_limits::short_tokens(cap)
    );
    Applied {
        effects: vec![Effect::TellOwner { text: text.clone() }],
        decision: None,
        event: Some(("paused".into(), "Token budget reached".into(), text)),
    }
}

fn with_note(base: &str, note: &str) -> String {
    let n = note.trim();
    if n.is_empty() {
        format!("{base}.")
    } else {
        format!("{base}: {}", crate::truncate_str(n, 500))
    }
}

// ── Replan ──────────────────────────────────────────────────────────────────

/// Requirements only this item covers: what dropping it loses.
pub fn coverage_lost(v: &Voyage, item_id: &str) -> Vec<String> {
    let Some(it) = v.items.iter().find(|i| i.id == item_id) else {
        return Vec::new();
    };
    it.covers
        .iter()
        .filter(|r| {
            !v.items
                .iter()
                .any(|o| o.id != it.id && o.state != ItemState::Dropped && o.covers.contains(r))
        })
        .map(|r| {
            v.requirements
                .iter()
                .find(|q| &q.id == r)
                .map(|q| {
                    if q.anchor.is_empty() {
                        q.text.clone()
                    } else {
                        format!("{} ({})", q.text, q.anchor)
                    }
                })
                .unwrap_or_else(|| r.clone())
        })
        .collect()
}

/// The five ways on, the suggested one first.
pub fn choices(v: &Voyage, it: &Item, failure: &str) -> Vec<(String, String, String, bool)> {
    let waiting: Vec<String> = super::dependents(v, &it.id)
        .iter()
        .filter_map(|d| v.items.iter().find(|i| &i.id == d))
        .filter(|i| !i.state.is_finished())
        .map(|i| i.key.clone())
        .collect();
    let lost = coverage_lost(v, &it.id);
    let flaky = {
        let f = failure.to_ascii_lowercase();
        f.contains("flaky")
            || f.contains("on main")
            || f.contains("doesn't touch")
            || f.contains("does not touch")
    };
    let mut out = vec![
        (
            "fix".to_string(),
            if flaky {
                "Mark the failing test flaky and go on".to_string()
            } else {
                "Try a fix from what failed".to_string()
            },
            if flaky {
                "It fails without this change too. CoderHelm opens a follow-up to fix the test.".to_string()
            } else {
                "A fix round in the cloud, from the failing check's evidence.".to_string()
            },
            flaky,
        ),
        (
            "split".into(),
            "Split it in two".into(),
            "CoderHelm proposes two smaller items; nothing changes until you say yes.".into(),
            false,
        ),
        (
            "approach".into(),
            "Try again with a different approach".into(),
            "A new plan, which needs your yes before any code.".into(),
            !flaky,
        ),
        (
            "person".into(),
            "Give it to a person".into(),
            "They get the plan, the branch and what failed. The order waits for their pull request.".into(),
            false,
        ),
        (
            "drop".into(),
            "Drop it from the voyage".into(),
            match (waiting.is_empty(), lost.is_empty()) {
                (true, true) => "Nothing waits on it and every requirement stays covered.".to_string(),
                (false, true) => format!("{} lose their rule on it.", waiting.join(", ")),
                (true, false) => format!("Then not covered: {}.", lost.join("; ")),
                (false, false) => format!(
                    "{} lose their rule on it. Then not covered: {}.",
                    waiting.join(", "),
                    lost.join("; ")
                ),
            },
            false,
        ),
    ];
    out.sort_by_key(|c| !c.3);
    out
}

/// Apply a replan choice: `fix`, `split`, `approach`, `person` (with `to`),
/// `drop`. Each is logged.
pub fn replan(
    v: &mut Voyage,
    item_id: &str,
    choice: &str,
    to: Option<&str>,
    note: &str,
) -> Result<Applied, Refused> {
    let lost = coverage_lost(v, item_id);
    let it = find(v, item_id)?;
    if matches!(it.state, ItemState::Merged | ItemState::Dropped) {
        return Err(Refused::Conflict(format!(
            "{} is already {}.",
            it.key,
            if it.state == ItemState::Merged {
                "merged"
            } else {
                "dropped"
            }
        )));
    }
    let (id, key) = (it.id.clone(), it.key.clone());
    let mut fx = Vec::new();
    let text = match choice {
        "fix" => {
            it.failed_checks = 0;
            it.failed_runs = 0;
            it.state = ItemState::Running;
            it.status_line = "A fix round in the cloud".into();
            fx.push(Effect::FixRound {
                item_id: id.clone(),
                note: note.to_string(),
                by: String::new(),
                by_name: String::new(),
            });
            format!("{key}: try a fix from what failed")
        }
        "split" => {
            it.status_line = "A split is proposed; it waits for your yes".into();
            fx.push(Effect::Split {
                item_id: id.clone(),
            });
            format!("{key}: split it in two")
        }
        "approach" => {
            it.failed_checks = 0;
            it.failed_runs = 0;
            it.state = ItemState::Ready;
            it.status_line = "A new plan on a different approach, waiting for your yes".into();
            fx.push(Effect::NewApproach {
                item_id: id.clone(),
                note: note.to_string(),
                by: String::new(),
                by_name: String::new(),
            });
            format!("{key}: try a different approach")
        }
        "person" => {
            let who = to
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| Refused::Bad("Say who gets it.".into()))?;
            give_to_person(it, who);
            fx.push(Effect::TellPerson {
                item_id: id.clone(),
                person: who.to_string(),
            });
            format!("{key}: given to {who} by hand")
        }
        "drop" => {
            it.state = ItemState::Dropped;
            it.status_line = "Dropped".into();
            fx.push(Effect::DropRulesOn {
                item_id: id.clone(),
            });
            if lost.is_empty() {
                format!("{key}: dropped from the voyage")
            } else {
                format!(
                    "{key}: dropped from the voyage; then not covered: {}",
                    lost.join("; ")
                )
            }
        }
        _ => {
            return Err(Refused::Bad(
                "Choose fix, split, approach, person or drop.".into(),
            ))
        }
    };
    fx.push(Effect::Advance);
    let kind = if choice == "drop" {
        DecisionKind::Drop
    } else {
        DecisionKind::Replan
    };
    Ok(Applied {
        effects: fx,
        decision: Some((kind, with_note(&text, note), vec![id.clone()])),
        event: Some(("replanned".into(), text, String::new())),
    })
}

fn give_to_person(it: &mut Item, who: &str) {
    it.run_where = Some(RunWhere::Person);
    it.run_where_by = String::new();
    it.assignee = who.to_string();
    it.state = ItemState::NotStarted;
    it.status_line = format!("With {who}, by hand");
    it.runner = Some(Runner {
        kind: "person".into(),
        label: who.to_string(),
        user: String::new(),
        presence: String::new(),
    });
}

/// The one-click actions of a needs-you card or the item panel.
/// `by` is the caller's user id: only the assignee picks their own machine.
pub fn act(
    v: &mut Voyage,
    item_id: &str,
    action: &str,
    to: Option<&str>,
    note: &str,
) -> Result<Applied, Refused> {
    // A milestone's end check: `item_id` is the milestone.
    if matches!(action, "check_passed" | "check_failed" | "rerun_check") {
        let m = v
            .milestones
            .iter()
            .find(|m| m.id == item_id)
            .ok_or(Refused::NotFound)?;
        let (mid, n) = (m.id.clone(), m.n);
        let (fx, text) = match action {
            "rerun_check" => (
                Effect::RerunCheck {
                    milestone_id: mid.clone(),
                },
                format!("Milestone {n}: its end check runs again"),
            ),
            a => {
                let passed = a == "check_passed";
                (
                    Effect::EndChecked {
                        milestone_id: mid.clone(),
                        passed,
                        note: note.to_string(),
                    },
                    format!(
                        "Milestone {n}: {}",
                        if passed {
                            "its end check passed on a person's look"
                        } else {
                            "its end check failed on a person's look"
                        }
                    ),
                )
            }
        };
        return Ok(Applied {
            effects: vec![fx],
            decision: Some((DecisionKind::Approval, with_note(&text, note), vec![mid])),
            event: None,
        });
    }
    let it = find(v, item_id)?;
    let (id, key) = (it.id.clone(), it.key.clone());
    let mut fx = Vec::new();
    let (kind, text) = match action {
        "send_to_cloud" => {
            if !matches!(
                it.state,
                ItemState::Running | ItemState::Waiting | ItemState::Ready | ItemState::Stuck
            ) {
                return Err(Refused::Conflict(format!("{key} isn't waiting or running.")));
            }
            it.run_where = Some(RunWhere::Cloud);
            it.run_where_by = String::new();
            if it.state == ItemState::Running {
                fx.push(Effect::ToCloud { item_id: id.clone() });
            }
            (DecisionKind::Setting, format!("{key}: runs in the cloud"))
        }
        "mark_flaky" => {
            if it.state != ItemState::Stuck && it.failed_checks == 0 {
                return Err(Refused::Conflict(format!("{key} has no failing check.")));
            }
            it.failed_checks = 0;
            it.state = ItemState::Running;
            it.status_line = "The failing test is marked flaky; a fix round goes on".into();
            fx.push(Effect::MarkFlaky { item_id: id.clone() });
            (DecisionKind::Replan, format!("{key}: the failing test is marked flaky"))
        }
        "give" => {
            let who = to.map(str::trim).filter(|s| !s.is_empty()).ok_or_else(|| {
                Refused::Bad("Say who gets it.".into())
            })?;
            if it.state.is_finished() {
                return Err(Refused::Conflict(format!("{key} is finished.")));
            }
            give_to_person(it, who);
            fx.push(Effect::TellPerson {
                item_id: id.clone(),
                person: who.to_string(),
            });
            (DecisionKind::Replan, format!("{key}: given to {who} by hand"))
        }
        "start" => {
            if !matches!(it.state, ItemState::Waiting | ItemState::Ready | ItemState::NotStarted) {
                return Err(Refused::Conflict(format!("{key} can't start now.")));
            }
            if it.state == ItemState::NotStarted {
                // A person's item handed back to CoderHelm.
                it.run_where = None;
                it.runner = None;
                it.state = ItemState::Ready;
            }
            fx.push(Effect::StartItem { item_id: id.clone() });
            (DecisionKind::Setting, format!("{key}: started by hand"))
        }
        "accept_scope" | "reject_scope" => {
            let accept = action == "accept_scope";
            if it.state != ItemState::Draft {
                return Err(Refused::Conflict(format!("{key} isn't a proposed change.")));
            }
            it.state = if accept {
                ItemState::Waiting
            } else {
                ItemState::Dropped
            };
            fx.push(Effect::Scope {
                item_id: id.clone(),
                accept,
            });
            (
                DecisionKind::Scope,
                format!(
                    "{key}: the proposed change was {}",
                    if accept { "accepted" } else { "refused" }
                ),
            )
        }
        "keep_ours" | "keep_theirs" | "keep_coderhelm" | "keep_tracker" => {
            let keep = if matches!(action, "keep_ours" | "keep_coderhelm") { "coderhelm" } else { "tracker" };
            fx.push(Effect::SettleConflict {
                item_id: id.clone(),
                keep: keep.into(),
            });
            (
                DecisionKind::Tracker,
                format!(
                    "{key}: kept {} version",
                    if keep == "coderhelm" { "CoderHelm's" } else { "the tracker's" }
                ),
            )
        }
        _ => {
            return Err(Refused::Bad(
                "Unknown action. Use send_to_cloud, mark_flaky, give, start, accept_scope, reject_scope, keep_ours or keep_theirs.".into(),
            ))
        }
    };
    fx.push(Effect::Advance);
    Ok(Applied {
        effects: fx,
        decision: Some((kind, with_note(&text, note), vec![id])),
        event: None,
    })
}

/// The decisions log entry for an [`Applied`].
pub fn decision(a: &Applied, id: &str, by: &str, by_name: &str, at: &str) -> Option<Decision> {
    let (kind, text, affects) = a.decision.clone()?;
    Some(Decision {
        id: id.to_string(),
        kind,
        text,
        by: by.to_string(),
        by_name: by_name.to_string(),
        approved_by: String::new(),
        at: at.to_string(),
        affects,
    })
}

// ── Abandon ─────────────────────────────────────────────────────────────────

/// What abandoning undoes, per item.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Undo {
    /// Runs to stop at their next checkpoint.
    pub stop_runs: Vec<String>,
    /// Open pull requests to close with a comment: `(item id, pr url)`.
    pub close_prs: Vec<(String, String)>,
    /// Runs whose local worktrees the runners drop.
    pub drop_worktrees: Vec<String>,
    /// Tickets that get a comment (left open).
    pub comment_tickets: Vec<String>,
    /// Merged items: their code stays.
    pub kept_merged: Vec<String>,
}

pub fn undo_plan(v: &Voyage) -> Undo {
    let mut u = Undo::default();
    for it in &v.items {
        let open_run = !it.run_id.is_empty() && !it.state.is_finished();
        if open_run
            && matches!(
                it.state,
                ItemState::Running
                    | ItemState::AwaitingApproval
                    | ItemState::Stuck
                    | ItemState::InReview
            )
        {
            u.stop_runs.push(it.run_id.clone());
            if it.runner.as_ref().is_some_and(|r| r.kind == "machine") {
                u.drop_worktrees.push(it.run_id.clone());
            }
        }
        if !it.pr_url.is_empty() && it.state != ItemState::Merged {
            u.close_prs.push((it.id.clone(), it.pr_url.clone()));
        }
        if let Some(t) = &it.ticket {
            if it.state != ItemState::Merged {
                u.comment_tickets.push(t.key.clone());
            }
        }
        if it.state == ItemState::Merged {
            u.kept_merged.push(it.key.clone());
        }
    }
    u
}

/// The one summary of what abandoning undid.
pub fn undo_summary(u: &Undo, rules_removed: usize, branches_deleted: usize) -> Vec<String> {
    let n = |k: usize, one: &str, many: &str| {
        if k == 1 {
            format!("1 {one}")
        } else {
            format!("{k} {many}")
        }
    };
    let mut out = Vec::new();
    out.push(format!(
        "Stopped {} at their next checkpoint.",
        n(u.stop_runs.len(), "running item", "running items")
    ));
    out.push(format!(
        "Closed {} with a comment and deleted {}.",
        n(u.close_prs.len(), "open pull request", "open pull requests"),
        n(branches_deleted, "branch", "branches")
    ));
    if !u.drop_worktrees.is_empty() {
        out.push(format!(
            "Asked {} to delete their working copies.",
            n(u.drop_worktrees.len(), "machine", "machines")
        ));
    }
    out.push(format!(
        "Commented on {}; they stay open.",
        n(u.comment_tickets.len(), "ticket", "tickets")
    ));
    out.push(format!(
        "Removed {}.",
        n(rules_removed, "order rule", "order rules")
    ));
    if !u.kept_merged.is_empty() {
        out.push(format!("Merged code stays: {}.", u.kept_merged.join(", ")));
    }
    out
}

/// The comment on a closed pull request or a ticket.
pub fn abandon_comment(v: &Voyage) -> String {
    format!(
        "The project \"{}\" was stopped in CoderHelm, so this work stops here. Nothing that already merged changes.",
        v.title
    )
}

/// Needs-you actions for a stuck item, the suggested one first. The one
/// definition is the project manager's ([`crate::voyage_pm::stuck_actions`]);
/// this reads the item's own failure counts into its words.
pub fn stuck_actions(_v: &Voyage, it: &Item, failure: &str) -> Vec<QuestionOption> {
    let kind = if it.failed_checks > 0 {
        "failed_checks"
    } else {
        "failed_runs"
    };
    let r = crate::voyage_pm::ItemRun {
        failure: failure.to_string(),
        ..Default::default()
    };
    crate::voyage_pm::stuck_actions(it, kind, &r)
}
